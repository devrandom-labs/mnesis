//! Negative-control self-checks: deliberate broken doubles must trigger the
//! exact conformance failure they violate.

use core::num::{NonZeroU32, NonZeroU64};
use core::ops::Bound;
use core::pin::Pin;
use core::time::Duration;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bytes::Bytes;
use futures::StreamExt;
use mnesis::Id;
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::envelope::PersistedEnvelope;
use mnesis_store::store::{AllWatermarkStore, RawEventStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, EntryHead, ExpectedEntry,
    ExpiredCursor, ExpiredPage, ExpiryTick, ScanLimit, ScopedTableBatch, StateTableStore,
    TableBatch, TableBatchBuilder, TableBatchesError, TableEntry, TableError, TableKey,
    TableMutation, TablePage, TableRange, TableRejection, check_all,
};
use mnesis_store::{AppendError, PendingBatch, StreamKey, Version};
use mnesis_store_testing::{table, table_batches, table_conditions};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard};

#[derive(Clone, Copy)]
enum Fault {
    CountOverwriteAsDeleted,
    SpuriousNextAfterAtExactEnd,
    LeakStaleExpiry,
    SkipRebuildClearBeforePreconditions,
    HideReadableHead,
    PartialAtomicCommit,
    ReuseRevisionAfterDelete,
    IgnoreScanByteCap,
    TextSortedReadableHead,
    UnsettledConcurrentHead,
    UnsortedCrossTableLocks,
    BulkSkipsPerKeyExclusion,
    TablesOneByOne,
    ExclusiveExpiryBoundary,
    FirstConflictOnly,
    /// Leases on the store clock never hold.
    StoreClockRunsAhead,
    /// The adapter calls `check_all`, which has no clock.
    StoreClockNeverRead,
    RewriteCheckedRows,
}

/// `batch` as an adapter reads it when it takes a row to expire after its tick
/// instead of at it.
fn with_exclusive_boundary(batch: &TableBatch) -> TableBatch {
    let mut shifted = TableBatch::builder();
    for condition in batch.conditions() {
        let expected = match condition.expected {
            ExpectedEntry::AbsentOrExpired(as_of) => as_of
                .as_raw()
                .checked_sub(1)
                .map_or(ExpectedEntry::Absent, |before| {
                    ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(before))
                }),
            other => other,
        };
        shifted.expect(condition.key.clone(), expected);
    }
    copy_mutations(batch, &mut shifted);
    shifted.build().unwrap()
}

/// `batch` as an adapter reads it whose clock always says `store_now`.
fn with_store_clock(batch: &TableBatch, store_now: u64) -> TableBatch {
    let mut fixed = TableBatch::builder();
    for condition in batch.conditions() {
        let expected = match condition.expected {
            ExpectedEntry::AbsentOrStoreExpired => {
                ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(store_now))
            }
            other => other,
        };
        fixed.expect(condition.key.clone(), expected);
    }
    copy_mutations(batch, &mut fixed);
    fixed.build().unwrap()
}

fn copy_mutations(batch: &TableBatch, target: &mut TableBatchBuilder) {
    for mutation in batch.mutations() {
        match mutation {
            TableMutation::Put { key, value, expiry } => match expiry {
                Some(at) => target.put_expiring(key.clone(), Bytes::clone(value), *at),
                None => target.put(key.clone(), Bytes::clone(value), None),
            },
            TableMutation::Delete { key } => target.delete(key.clone()),
            TableMutation::DeleteRange { range } => target.delete_range(range.clone()),
        };
    }
}

type LockMap<K> = Mutex<HashMap<K, Arc<Mutex<()>>>>;

struct BrokenTableStore {
    inner: InMemoryStore,
    fault: Fault,
    saw_delete: AtomicBool,
    uncommitted_pos: AtomicU64,
    unsettled_head_observed: AtomicBool,
    release_uncommitted: Arc<Notify>,
    ckpt_locks: LockMap<Vec<u8>>,
    table_key_locks: LockMap<(Vec<u8>, Vec<u8>)>,
}

impl BrokenTableStore {
    fn new(fault: Fault) -> Self {
        Self {
            inner: InMemoryStore::new(),
            fault,
            saw_delete: AtomicBool::new(false),
            uncommitted_pos: AtomicU64::new(0),
            unsettled_head_observed: AtomicBool::new(false),
            release_uncommitted: Arc::new(Notify::new()),
            ckpt_locks: Mutex::new(HashMap::new()),
            table_key_locks: Mutex::new(HashMap::new()),
        }
    }

    async fn text_sorted_max_head(
        &self,
    ) -> Result<Option<InMemoryAllPos>, <InMemoryStore as RawEventStore>::Error> {
        let stream = self.inner.read_all(None).await?;
        futures::pin_mut!(stream);
        let mut best: Option<InMemoryAllPos> = None;
        while let Some(item) = stream.next().await {
            let (pos, _, _) = item?;
            let replace =
                best.is_none_or(|cur| pos.as_u64().to_string() > cur.as_u64().to_string());
            if replace {
                best = Some(pos);
            }
        }
        Ok(best)
    }

    async fn unsettled_concurrent_head(
        &self,
    ) -> Result<Option<InMemoryAllPos>, <InMemoryStore as RawEventStore>::Error> {
        for _ in 0..64 {
            let head = self.inner.await_readable_head().await?;
            if self.uncommitted_pos.load(Ordering::Acquire) == 5
                && head.is_some_and(|h| h.as_u64() >= 6)
            {
                self.unsettled_head_observed.store(true, Ordering::Release);
                return Ok(head);
            }
            tokio::task::yield_now().await;
        }
        self.inner.await_readable_head().await
    }

    async fn lock_unsorted_ckpt_and_table_keys(
        &self,
        ckpt_id: &[u8],
        tables: &[ScopedTableBatch<'_>],
    ) -> Vec<OwnedMutexGuard<()>> {
        let mut guards = Vec::new();
        let ckpt_lock = {
            let mut map = self.ckpt_locks.lock().await;
            Arc::clone(
                map.entry(ckpt_id.to_vec())
                    .or_insert_with(|| Arc::new(Mutex::new(()))),
            )
        };
        guards.push(ckpt_lock.lock_owned().await);

        for (idx, scoped) in tables.iter().enumerate() {
            let mut keys = BTreeSet::new();
            for cond in scoped.batch.conditions() {
                keys.insert(cond.key.as_bytes().to_vec());
            }
            for mutation in scoped.batch.mutations() {
                match mutation {
                    TableMutation::Put { key, .. } | TableMutation::Delete { key } => {
                        keys.insert(key.as_bytes().to_vec());
                    }
                    TableMutation::DeleteRange { .. } => {}
                }
            }
            for key_bytes in keys {
                let key_lock = {
                    let mut map = self.table_key_locks.lock().await;
                    Arc::clone(
                        map.entry((scoped.table.as_bytes().to_vec(), key_bytes))
                            .or_insert_with(|| Arc::new(Mutex::new(()))),
                    )
                };
                guards.push(key_lock.lock_owned().await);
            }
            if idx == 0 && tables.len() >= 2 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        guards
    }

    async fn non_isolated_bulk_commit(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<<InMemoryStore as StateTableStore>::Error>> {
        let mut current: HashMap<TableKey, EntryHead> = HashMap::new();
        for condition in batch.conditions() {
            if let Some(row) = self.inner.get_entry(table, &condition.key).await? {
                current.insert(condition.key.clone(), row.head());
            }
        }
        check_all(batch.conditions(), |key| {
            Ok::<_, TableRejection>(current.get(key).copied())
        })
        .map_err(TableError::Rejected)?;
        tokio::time::sleep(Duration::from_millis(2)).await;
        let mut unconditional = TableBatch::builder();
        copy_mutations(batch, &mut unconditional);
        self.inner
            .commit_table_batch(table, &unconditional.build().unwrap())
            .await
    }
}

type BoxedAllStream = Pin<
    Box<
        dyn futures::Stream<
                Item = Result<
                    (InMemoryAllPos, StreamKey, PersistedEnvelope),
                    <InMemoryStore as RawEventStore>::Error,
                >,
            > + Send,
    >,
>;

impl RawEventStore for BrokenTableStore {
    type Error = <InMemoryStore as RawEventStore>::Error;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllPosition = <InMemoryStore as RawEventStore>::AllPosition;
    type AllStream = BoxedAllStream;

    async fn append(
        &self,
        id: &StreamKey,
        expected: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        let pos = self.inner.append(id, expected, envelopes).await?;
        if matches!(self.fault, Fault::UnsettledConcurrentHead) && pos.as_u64() == 5 {
            let notified = self.release_uncommitted.notified();
            self.uncommitted_pos.store(5, Ordering::Release);
            let _ = tokio::time::timeout(Duration::from_secs(2), notified).await;
        }
        Ok(pos)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        self.inner.read_stream(id, from).await
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let hidden = self.uncommitted_pos.load(Ordering::Acquire);
        if hidden == 5 && self.unsettled_head_observed.swap(false, Ordering::AcqRel) {
            self.uncommitted_pos.store(0, Ordering::Release);
            self.release_uncommitted.notify_waiters();
        }
        let inner_stream = self.inner.read_all(from).await?;
        let filtered = inner_stream.filter(move |item| {
            let keep = match item {
                Ok((pos, _, _)) => hidden == 0 || pos.as_u64() != hidden,
                Err(_) => true,
            };
            core::future::ready(keep)
        });
        Ok(Box::pin(filtered))
    }
}

impl AllWatermarkStore for BrokenTableStore {
    async fn await_readable_head(&self) -> Result<Option<Self::AllPosition>, Self::Error> {
        match self.fault {
            Fault::HideReadableHead => Ok(None),
            Fault::TextSortedReadableHead => self.text_sorted_max_head().await,
            Fault::UnsettledConcurrentHead => self.unsettled_concurrent_head().await,
            _ => self.inner.await_readable_head().await,
        }
    }
}

impl StateTableStore for BrokenTableStore {
    type Error = <InMemoryStore as StateTableStore>::Error;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        let mut entry = self.inner.get_entry(table, key).await?;
        if matches!(self.fault, Fault::ReuseRevisionAfterDelete)
            && self.saw_delete.load(Ordering::Acquire)
            && let Some(ref mut e) = entry
        {
            e.revision = NonZeroU64::MIN;
        }
        Ok(entry)
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        let mut page = self.inner.scan_entries(table, range, limit).await?;
        if matches!(self.fault, Fault::SpuriousNextAfterAtExactEnd)
            && page.entries.len() == limit.get().get()
            && page.next_after.is_none()
        {
            page.next_after = page.entries.last().map(|e| e.key.clone());
        }
        if matches!(self.fault, Fault::IgnoreScanByteCap)
            && limit == ScanLimit::MAX
            && let Some(cursor) = page.next_after.take()
        {
            let rest_range = TableRange::new(Bound::Excluded(cursor), range.end().clone()).unwrap();
            let rest = self.inner.scan_entries(table, &rest_range, limit).await?;
            page.entries.extend(rest.entries);
            page.next_after = rest.next_after;
        }
        Ok(page)
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        let mut page = self
            .inner
            .scan_expired_entries(table, as_of, after, limit)
            .await?;
        if matches!(self.fault, Fault::LeakStaleExpiry) && page.entries.is_empty() {
            page.entries.push(TableEntry {
                key: TableKey::try_from_slice(b"ghost").unwrap(),
                revision: NonZeroU64::MIN,
                expires_at: Some(ExpiryTick::from_raw(1)),
                value: Bytes::from_static(b"ghost"),
            });
        }
        Ok(page)
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        if matches!(self.fault, Fault::BulkSkipsPerKeyExclusion) {
            if batch.conditions().len() >= 65
                && matches!(batch.conditions()[0].expected, ExpectedEntry::Revision(_))
            {
                return self.non_isolated_bulk_commit(table, batch).await;
            }
            if !batch.conditions().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        if matches!(self.fault, Fault::ExclusiveExpiryBoundary) {
            return self
                .inner
                .commit_table_batch(table, &with_exclusive_boundary(batch))
                .await;
        }
        let misread = match self.fault {
            Fault::StoreClockRunsAhead => Some(with_store_clock(batch, u64::MAX)),
            Fault::StoreClockNeverRead => Some(with_store_clock(batch, 0)),
            _ => None,
        };
        let mut committed = self
            .inner
            .commit_table_batch(table, misread.as_ref().unwrap_or(batch))
            .await
            .map_err(|error| match (self.fault, error) {
                (
                    Fault::FirstConflictOnly,
                    TableError::Rejected(TableRejection::Conflict { first, .. }),
                ) => TableError::Rejected(TableRejection::Conflict {
                    first,
                    rest: Vec::new(),
                }),
                (_, other) => other,
            })?;
        if matches!(self.fault, Fault::CountOverwriteAsDeleted) && committed.last_revision.is_some()
        {
            committed.deleted_entries += 1;
        }
        if matches!(self.fault, Fault::ReuseRevisionAfterDelete) {
            if committed.deleted_entries > 0 {
                self.saw_delete.store(true, Ordering::Release);
            } else if self.saw_delete.load(Ordering::Acquire) && committed.last_revision.is_some() {
                committed.last_revision = Some(NonZeroU64::MIN);
            }
        }
        Ok(committed)
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        if matches!(self.fault, Fault::RewriteCheckedRows) {
            let committed = self.inner.commit_table_batches(tables).await?;
            for scoped in tables {
                for condition in scoped.batch.conditions() {
                    let found = self.inner.get_entry(scoped.table, &condition.key).await;
                    let Some(row) = found.unwrap() else { continue };
                    let mut touch = TableBatch::builder();
                    touch.put(row.key, row.value, row.expires_at);
                    self.inner
                        .commit_table_batch(scoped.table, &touch.build().unwrap())
                        .await
                        .unwrap();
                }
            }
            return Ok(committed);
        }
        if !matches!(self.fault, Fault::TablesOneByOne) {
            return self.inner.commit_table_batches(tables).await;
        }
        let mut committed = Vec::new();
        for one in tables {
            committed.extend(self.inner.commit_table_batches(&[*one]).await?);
        }
        Ok(committed)
    }
}

impl CheckpointStore<Vec<u8>, InMemoryAllPos> for BrokenTableStore {
    type Error = <InMemoryStore as StateTableStore>::Error;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<Vec<u8>, InMemoryAllPos>, Self::Error> {
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(
            &self.inner,
            id,
            schema_version,
        )
        .await
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, InMemoryAllPos>,
    ) -> Result<NonZeroU64, CheckpointError<Self::Error>> {
        self.inner.commit_checkpoint(id, write).await
    }
}

impl AtomicProjectionStore<InMemoryAllPos> for BrokenTableStore {
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, InMemoryAllPos>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<<Self as StateTableStore>::Error>> {
        let _unsorted_guards = if matches!(self.fault, Fault::UnsortedCrossTableLocks) {
            self.lock_unsorted_ckpt_and_table_keys(checkpoint_id.as_ref(), tables)
                .await
        } else {
            Vec::new()
        };
        if matches!(self.fault, Fault::PartialAtomicCommit)
            && tables.len() >= 2
            && checkpoint.expected.is_some()
        {
            let _ = self
                .inner
                .commit_table_batch(tables[0].table, tables[0].batch)
                .await;
        }
        let effective_clears = if matches!(self.fault, Fault::SkipRebuildClearBeforePreconditions) {
            &[]
        } else {
            tables_to_clear
        };
        self.inner
            .commit_checkpoint_with_tables(checkpoint_id, checkpoint, effective_clears, tables)
            .await
    }
}

#[tokio::test]
#[should_panic(expected = "put must report zero deleted_entries")]
async fn rejects_adapter_counting_puts_as_deleted_entries() {
    table::put_get_delete_and_table_isolation(&|| async {
        (BrokenTableStore::new(Fault::CountOverwriteAsDeleted), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "exact limit at end of range must yield next_after == None")]
async fn rejects_spurious_next_after_on_exact_end_page() {
    table::lexicographic_range_prefix_and_paging(&|| async {
        (
            BrokenTableStore::new(Fault::SpuriousNextAfterAtExactEnd),
            (),
        )
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "page must never breach MAX_TABLE_SCAN_BYTES")]
async fn rejects_scan_page_breaching_max_table_scan_bytes() {
    table::lexicographic_range_prefix_and_paging(&|| async {
        (BrokenTableStore::new(Fault::IgnoreScanByteCap), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "recreated row revision")]
async fn rejects_reused_or_reset_revision_after_delete() {
    table::aba_monotonic_revisions_across_delete_and_tables(&|| async {
        (BrokenTableStore::new(Fault::ReuseRevisionAfterDelete), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "stale expiry entries must be cleaned up")]
async fn rejects_leaked_stale_expiry_entries() {
    table::expiry_index_ordering_cursor_and_cleanup(&|| async {
        (BrokenTableStore::new(Fault::LeakStaleExpiry), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "rejected atomic commit must not mutate earlier ScopedTableBatch tables")]
async fn rejects_partial_atomic_commit_when_later_batch_or_checkpoint_fails() {
    table::atomic_commit_and_rollback_on_checkpoint_or_table_rejection(
        &|| async { (BrokenTableStore::new(Fault::PartialAtomicCommit), ()) },
        InMemoryAllPos::new(5).unwrap(),
        InMemoryAllPos::new(9).unwrap(),
    )
    .await;
}

#[tokio::test]
#[should_panic(
    expected = "Present precondition on a cleared table must conflict with actual: None"
)]
async fn rejects_rebuild_that_checks_preconditions_before_clearing() {
    table::rebuild_clears_tables_before_evaluating_preconditions(
        &|| async {
            (
                BrokenTableStore::new(Fault::SkipRebuildClearBeforePreconditions),
                (),
            )
        },
        InMemoryAllPos::new(5).unwrap(),
        InMemoryAllPos::new(9).unwrap(),
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "non-empty store must report Some(head)")]
async fn rejects_missing_readable_head_after_append() {
    table::empty_and_monotonic_readable_head(&|| async {
        (BrokenTableStore::new(Fault::HideReadableHead), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "readable head after 12-event batch")]
async fn rejects_text_sorted_digit_boundary_readable_head() {
    table::empty_and_monotonic_readable_head(&|| async {
        (BrokenTableStore::new(Fault::TextSortedReadableHead), ())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[should_panic(expected = "an event appeared at or below settled head")]
async fn rejects_unsettled_concurrent_readable_head() {
    table::concurrent_appends_never_appear_at_or_below_settled_head(&|| async {
        (BrokenTableStore::new(Fault::UnsettledConcurrentHead), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "post-reopen revision")]
async fn rejects_reopen_that_resets_revision_counter_to_brand_new_store() {
    table::reopen_preserves_revision_watermark_after_delete(
        &|| async { (InMemoryStore::new(), ()) },
        &|_dropped: InMemoryStore, (): ()| async { (InMemoryStore::new(), ()) },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejects_unsorted_cross_table_key_locks_via_deadlock() {
    let outcome = tokio::time::timeout(
        Duration::from_millis(500),
        table::concurrent_atomic_checkpoint_and_table_readers(
            &|| async { (BrokenTableStore::new(Fault::UnsortedCrossTableLocks), ()) },
            InMemoryAllPos::new(5).unwrap(),
            InMemoryAllPos::new(9).unwrap(),
        ),
    )
    .await;
    assert!(
        outcome.is_err(),
        "unsorted cross-table per-key locks must deadlock on contended shared-slot"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[should_panic(expected = "bulk-65 and small-2 Revision CAS batches must be mutually exclusive")]
async fn rejects_bulk_65_batch_that_skips_per_key_exclusion() {
    table::concurrent_absent_and_cas_linearizability(&|| async {
        (BrokenTableStore::new(Fault::BulkSkipsPerKeyExclusion), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "a rejected table must leave every table unchanged")]
async fn rejects_tables_committed_one_by_one() {
    table_batches::batches_commit_atomically_across_tables(&|| async {
        (BrokenTableStore::new(Fault::TablesOneByOne), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "AbsentOrExpired(0) must admit a row expiring at 0")]
async fn rejects_an_exclusive_expiry_boundary() {
    table_conditions::absent_or_expired_boundary(&|| async {
        (BrokenTableStore::new(Fault::ExclusiveExpiryBoundary), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "a conflict must report every failed precondition in condition order")]
async fn rejects_a_conflict_that_reports_only_its_first_key() {
    table_conditions::every_failed_precondition_is_reported(&|| async {
        (BrokenTableStore::new(Fault::FirstConflictOnly), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "a failed precondition must be a conflict")]
async fn rejects_a_store_clock_that_frees_live_leases() {
    table_conditions::store_clock_lease_is_held_until_it_expires(&|| async {
        (BrokenTableStore::new(Fault::StoreClockRunsAhead), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "every precondition holds")]
async fn rejects_an_adapter_that_never_reads_a_store_clock() {
    table_conditions::condition_only_keys_are_never_written(&|| async {
        (BrokenTableStore::new(Fault::StoreClockNeverRead), ())
    })
    .await;
}

#[tokio::test]
#[should_panic(expected = "must not write the row it checks")]
async fn rejects_an_adapter_that_rewrites_checked_rows() {
    table_batches::a_table_only_checked_guards_the_commit_and_stays_unchanged(&|| async {
        (BrokenTableStore::new(Fault::RewriteCheckedRows), ())
    })
    .await;
}
