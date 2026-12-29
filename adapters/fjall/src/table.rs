//! State-table operations on the blocking worker.
//!
//! Every commit stages into one writer transaction, and a rejection drops that
//! transaction uncommitted. Checks can therefore run between staged writes
//! without a rejected batch leaving anything behind.

use crate::FjallError;
#[cfg(feature = "projection")]
use crate::checkpoint::{Position, prepare};
use crate::partition::TableScope;
use crate::store::Storage;
use core::num::NonZeroU64;
use fjall::SingleWriterWriteTx;
#[cfg(feature = "projection")]
use mnesis::Id;
use mnesis_store::StreamKey;
#[cfg(feature = "projection")]
use mnesis_store::checkpoint::{CheckpointMode, CheckpointRejection, CheckpointWrite};
#[cfg(feature = "projection")]
use mnesis_store::table::{AtomicCheckpointError, ScopedTableBatch};
use mnesis_store::table::{
    CommittedBatch, ExpiredCursor, ExpiredPage, ExpiryTick, MAX_TABLE_SCAN_BYTES, ScanLimit,
    TableBatch, TableBatchesError, TableEntry, TableError, TableKey, TableMutation, TablePage,
    TableRange, TableRejection, check_all_at, validate_table_id,
};
use std::collections::HashSet;

/// Why a batch could not be staged. Single-table and multi-table commits report
/// the same two causes through different public errors.
#[derive(Debug, thiserror::Error)]
pub enum StageError {
    #[error(transparent)]
    Store(#[from] FjallError),
    #[error(transparent)]
    Rejected(#[from] TableRejection),
}

impl From<StageError> for TableError<FjallError> {
    fn from(error: StageError) -> Self {
        match error {
            StageError::Store(source) => Self::from_store(source),
            StageError::Rejected(rejection) => Self::Rejected(rejection),
        }
    }
}

#[cfg(feature = "projection")]
type AtomicError = AtomicCheckpointError<FjallError>;

type BatchesError = TableBatchesError<FjallError>;

fn scoped(table: &StreamKey, error: StageError) -> BatchesError {
    match error {
        StageError::Store(source) => TableBatchesError::from_store(source),
        StageError::Rejected(rejection) => TableBatchesError::TableRejected {
            table: table.clone(),
            rejection,
        },
    }
}

fn check_size(mutation: &TableMutation) -> Result<(), TableRejection> {
    let TableMutation::Put { key, value, .. } = mutation else {
        return Ok(());
    };
    let actual = key.as_bytes().len().checked_add(value.len());
    if actual.is_some_and(|bytes| bytes <= MAX_TABLE_SCAN_BYTES) {
        return Ok(());
    }
    // A sum too large for `usize` is reported as the largest size there is.
    Err(TableRejection::EntryTooLarge {
        actual: actual.unwrap_or(usize::MAX),
        limit: MAX_TABLE_SCAN_BYTES,
    })
}

/// Take one page from `matches`, and report whether more rows remain.
fn page(
    matches: impl Iterator<Item = Result<TableEntry, FjallError>>,
    limit: ScanLimit,
) -> Result<(Vec<TableEntry>, bool), FjallError> {
    let mut entries: Vec<TableEntry> = Vec::new();
    let mut used = 0_usize;
    for row in matches {
        let entry = row?;
        let total = entry
            .key
            .as_bytes()
            .len()
            .checked_add(entry.value.len())
            .and_then(|bytes| used.checked_add(bytes))
            .filter(|bytes| *bytes <= MAX_TABLE_SCAN_BYTES || entries.is_empty())
            .filter(|_| entries.len() < limit.get().get());
        let Some(bytes) = total else {
            return Ok((entries, true));
        };
        used = bytes;
        entries.push(entry);
    }
    Ok((entries, false))
}

impl Storage {
    pub(crate) fn get_entry(
        &self,
        scope: &TableScope,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, FjallError> {
        self.partitions.table_row(&self.db.read_tx(), scope, key)
    }

    pub(crate) fn scan_entries(
        &self,
        scope: &TableScope,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, FjallError> {
        let snapshot = self.db.read_tx();
        let (entries, more) = page(self.partitions.table_rows(&snapshot, scope, range), limit)?;
        let next_after = entries
            .last()
            .filter(|_| more)
            .map(|entry| entry.key.clone());
        Ok(TablePage {
            entries,
            next_after,
        })
    }

    pub(crate) fn scan_expired_entries(
        &self,
        scope: &TableScope,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, FjallError> {
        let snapshot = self.db.read_tx();
        let (entries, more) = page(
            self.partitions.expired_rows(&snapshot, scope, as_of, after),
            limit,
        )?;
        let next_after = entries.last().filter(|_| more).and_then(|entry| {
            Some(ExpiredCursor {
                expires_at: entry.expires_at?,
                key: entry.key.clone(),
            })
        });
        Ok(ExpiredPage {
            entries,
            next_after,
        })
    }

    pub(crate) fn commit_table_batch(
        &self,
        scope: &TableScope,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, StageError> {
        let mut tx = self.write_tx();
        let committed = self.stage_batch(&mut tx, scope, self.clock.now_tick(), batch)?;
        tx.commit()
            .map(|()| committed)
            .map_err(|error| FjallError::Io(error).into())
    }

    /// Commit every batch in one transaction. The list must have passed
    /// [`validate_distinct`], so each batch sees its table as it was before.
    pub(crate) fn commit_table_batches(
        &self,
        tables: &[(StreamKey, TableBatch)],
    ) -> Result<Vec<CommittedBatch>, BatchesError> {
        let mut tx = self.write_tx();
        let committed = self.stage_batches(&mut tx, self.clock.now_tick(), tables)?;
        tx.commit()
            .map(|()| committed)
            .map_err(|error| TableBatchesError::from_store(FjallError::Io(error)))
    }

    fn stage_batches(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        store_now: ExpiryTick,
        tables: &[(StreamKey, TableBatch)],
    ) -> Result<Vec<CommittedBatch>, BatchesError> {
        tables
            .iter()
            .map(|(table, batch)| {
                TableScope::new(table)
                    .map_err(StageError::from)
                    .and_then(|scope| self.stage_batch(tx, &scope, store_now, batch))
                    .map_err(|error| scoped(table, error))
            })
            .collect()
    }

    /// Check a batch against the table as staged so far, then stage it.
    /// `store_now` is the commit's one clock reading, taken once `tx` was the
    /// only writer.
    fn stage_batch(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        scope: &TableScope,
        store_now: ExpiryTick,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, StageError> {
        check_all_at(batch.conditions(), store_now, |key| {
            let row = self.partitions.table_row(tx, scope, key)?;
            Ok::<_, StageError>(row.as_ref().map(TableEntry::head))
        })?;
        batch.mutations().iter().try_for_each(check_size)?;

        let mut revision = self.partitions.state_revision(tx)?;
        let mut committed = CommittedBatch {
            deleted_entries: 0,
            last_revision: None,
        };
        for mutation in batch.mutations() {
            let deleted = match mutation {
                TableMutation::Put { key, value, expiry } => {
                    let next = revision
                        .checked_add(1)
                        .and_then(NonZeroU64::new)
                        .ok_or(TableRejection::RevisionOverflow)?;
                    let entry = TableEntry {
                        key: key.clone(),
                        revision: next,
                        expires_at: expiry.map(|e| e.resolve(store_now)).transpose()?,
                        value: value.clone(),
                    };
                    self.partitions.put_row(tx, scope, &entry)?;
                    revision = next.get();
                    committed.last_revision = Some(next);
                    0
                }
                TableMutation::Delete { key } => self.partitions.delete_row(tx, scope, key)?,
                TableMutation::DeleteRange { range } => {
                    self.partitions.delete_rows(tx, scope, range)?
                }
            };
            // Every removed row held its own revision, so this count can only
            // overflow once revisions are exhausted.
            committed.deleted_entries = u64::try_from(deleted)
                .ok()
                .and_then(|rows| committed.deleted_entries.checked_add(rows))
                .ok_or(TableRejection::RevisionOverflow)?;
        }
        if let Some(last) = committed.last_revision {
            self.partitions.set_state_revision(tx, last);
        }
        Ok(committed)
    }
}

/// Reject a malformed table list before any storage work or input copies.
#[cfg(feature = "projection")]
pub fn validate_tables(
    mode: CheckpointMode,
    tables_to_clear: &[&StreamKey],
    tables: &[ScopedTableBatch<'_>],
) -> Result<(), AtomicError> {
    if mode == CheckpointMode::Advance && !tables_to_clear.is_empty() {
        return Err(CheckpointRejection::InvalidRebuild.into());
    }
    validate_distinct(tables_to_clear.iter().copied())?;
    validate_distinct(tables.iter().map(|batch| batch.table))?;
    Ok(())
}

/// Reject a malformed id and a table named twice.
pub fn validate_distinct<'a>(
    mut tables: impl Iterator<Item = &'a StreamKey>,
) -> Result<(), BatchesError> {
    let mut seen = HashSet::new();
    tables.try_for_each(|table| {
        validate_table_id(table)
            .map_err(TableRejection::from)
            .map_err(|rejection| scoped(table, rejection.into()))?;
        if seen.insert(table) {
            return Ok(());
        }
        Err(TableBatchesError::DuplicateTable {
            table: table.clone(),
        })
    })
}

#[cfg(feature = "projection")]
impl Storage {
    /// Commit a checkpoint with its tables. The lists must have passed
    /// [`validate_tables`].
    pub(crate) fn commit_projection<P: Position>(
        &self,
        id: &impl Id,
        write: &CheckpointWrite<'_, Vec<u8>, P>,
        tables_to_clear: &[StreamKey],
        tables: &[(StreamKey, TableBatch)],
    ) -> Result<NonZeroU64, AtomicError> {
        let record = prepare(id, write).map_err(TableBatchesError::from_store)?;
        let mut tx = self.write_tx();
        let store_now = self.clock.now_tick();
        let metadata = self
            .checkpoint_metadata(&tx, id)
            .map_err(TableBatchesError::from_store)?;
        let revision = write.next_revision(metadata)?;
        for table in tables_to_clear {
            self.stage_clear(&mut tx, table)
                .map_err(|error| scoped(table, error))?;
        }
        self.stage_batches(&mut tx, store_now, tables)?;
        self.stage_checkpoint::<P>(&mut tx, id, revision, record);
        tx.commit()
            .map(|()| revision)
            .map_err(|error| TableBatchesError::from_store(FjallError::Io(error)).into())
    }

    fn stage_clear(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        table: &StreamKey,
    ) -> Result<(), StageError> {
        let scope = TableScope::new(table)?;
        Ok(self.partitions.clear_table(tx, &scope)?)
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "state-table corruption and ceiling assertions"
)]
mod tests {
    use crate::{AllIndex, FjallError, FjallStore};
    use bytes::Bytes;
    use mnesis_store::StreamKey;
    use mnesis_store::store::AllWatermarkStore;
    use mnesis_store::table::{
        CommittedBatch, ExpectedEntry, ExpiryTick, ScanLimit, StateTableStore, TableBatch,
        TableError, TableKey, TableRange, TableRejection,
    };
    use std::num::NonZeroU64;

    fn key(bytes: &[u8]) -> TableKey {
        TableKey::try_from_slice(bytes).unwrap()
    }

    fn table(id: &[u8]) -> StreamKey {
        StreamKey::from_slice(id)
    }

    fn put(row: &[u8], expires_at: Option<u64>) -> TableBatch {
        let mut batch = TableBatch::builder();
        batch.put(
            key(row),
            Bytes::from_static(b"v"),
            expires_at.map(ExpiryTick::from_raw),
        );
        batch.build().unwrap()
    }

    fn delete(row: &[u8]) -> TableBatch {
        let mut batch = TableBatch::builder();
        batch.delete(key(row));
        batch.build().unwrap()
    }

    /// `[len = 1]["t"][rest]`, the physical prefix of table `t`.
    fn raw_key(rest: &[u8]) -> Vec<u8> {
        [&[0, 1, b't'], rest].concat()
    }

    fn set_counter(store: &FjallStore, name: &str, stored: &[u8]) {
        let global = store.storage.partitions.global();
        global.insert(name, stored).unwrap();
    }

    fn is_corrupt_value<T>(result: &Result<T, TableError<FjallError>>) -> bool {
        matches!(
            result,
            Err(TableError::Store(FjallError::CorruptValue { .. }))
        )
    }

    #[tokio::test]
    async fn revision_ceiling_rejects_whole_batches_and_survives_deletes_and_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(directory.path()).open().unwrap();
        let id = table(b"t");
        store
            .commit_table_batch(&id, &put(b"seed", Some(5)))
            .await
            .unwrap();
        set_counter(&store, "state_rev", &(u64::MAX - 1).to_be_bytes());

        let mut two_puts = TableBatch::builder();
        two_puts
            .delete(key(b"seed"))
            .put(key(b"a"), Bytes::new(), Some(ExpiryTick::from_raw(1)))
            .put(key(b"b"), Bytes::new(), None);
        assert!(matches!(
            store
                .commit_table_batch(&id, &two_puts.build().unwrap())
                .await,
            Err(TableError::Rejected(TableRejection::RevisionOverflow))
        ));
        let rows = store
            .scan_entries(&id, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap();
        assert_eq!(rows.entries.len(), 1);
        assert_eq!(rows.entries[0].revision, NonZeroU64::MIN);
        let due = store
            .scan_expired_entries(&id, ExpiryTick::from_raw(u64::MAX), None, ScanLimit::MAX)
            .await
            .unwrap();
        assert_eq!(due.entries, rows.entries);

        let last = store
            .commit_table_batch(&id, &put(b"last", None))
            .await
            .unwrap();
        assert_eq!(last.last_revision, Some(NonZeroU64::MAX));
        for row in [b"last".as_slice(), b"seed"] {
            assert_eq!(
                store.commit_table_batch(&id, &delete(row)).await.unwrap(),
                CommittedBatch {
                    deleted_entries: 1,
                    last_revision: None
                }
            );
        }
        store.close().await.unwrap();

        let reopened = FjallStore::builder(directory.path()).open().unwrap();
        for target in [&id, &table(b"never-written")] {
            assert!(matches!(
                reopened
                    .commit_table_batch(target, &put(b"after", None))
                    .await,
                Err(TableError::Rejected(TableRejection::RevisionOverflow))
            ));
        }
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn malformed_revision_counter_is_reported_and_kept() {
        for stored in [&[][..], &[1; 7], &[1; 9], &[0; 8]] {
            let directory = tempfile::tempdir().unwrap();
            let store = FjallStore::builder(directory.path()).open().unwrap();
            set_counter(&store, "state_rev", stored);
            assert_malformed_revision_counter(&store, stored).await;
            store.flush().await.unwrap();
            store.close().await.unwrap();

            let reopened = FjallStore::builder(directory.path()).open().unwrap();
            assert_malformed_revision_counter(&reopened, stored).await;
            reopened.close().await.unwrap();
        }
    }

    async fn assert_malformed_revision_counter(store: &FjallStore, expected: &[u8]) {
        assert!(matches!(
            store.commit_table_batch(&table(b"t"), &put(b"k", None)).await,
            Err(TableError::Store(FjallError::CorruptMeta { stream_id }))
                if stream_id.as_str() == "state_rev"
        ));
        let kept = store.storage.partitions.global().get("state_rev").unwrap();
        assert_eq!(kept.unwrap().as_ref(), expected);
    }

    #[tokio::test]
    async fn malformed_rows_fail_reads_and_writes_without_being_overwritten() {
        let revision = 1_u64.to_be_bytes();
        let malformed = [
            Vec::new(),
            vec![0; 7],
            revision.to_vec(),
            [&[0; 8][..], &[0], b"zero revision"].concat(),
            [&revision[..], &[2], &[0; 8]].concat(),
            [&revision[..], &[1], &[0; 7]].concat(),
        ];
        let mut guarded = TableBatch::builder();
        guarded.expect(key(b"k"), ExpectedEntry::Present);
        let mut ranged = TableBatch::builder();
        ranged.delete_range(TableRange::all());
        let writes = [
            put(b"k", None),
            delete(b"k"),
            guarded.build().unwrap(),
            ranged.build().unwrap(),
        ];
        for stored in malformed {
            let directory = tempfile::tempdir().unwrap();
            let store = FjallStore::builder(directory.path()).open().unwrap();
            store
                .storage
                .partitions
                .state_entries()
                .insert(raw_key(b"k"), stored.as_slice())
                .unwrap();
            assert_malformed_row(&store, &writes, &stored).await;
            store.flush().await.unwrap();
            store.close().await.unwrap();

            let reopened = FjallStore::builder(directory.path()).open().unwrap();
            assert_malformed_row(&reopened, &writes, &stored).await;
            reopened.close().await.unwrap();
        }
    }

    async fn assert_malformed_row(store: &FjallStore, writes: &[TableBatch], expected: &[u8]) {
        let id = table(b"t");
        assert!(is_corrupt_value(&store.get_entry(&id, &key(b"k")).await));
        assert!(is_corrupt_value(
            &store
                .scan_entries(&id, &TableRange::all(), ScanLimit::MAX)
                .await
        ));
        for write in writes {
            assert!(is_corrupt_value(
                &store.commit_table_batch(&id, write).await
            ));
        }
        let kept = store
            .storage
            .partitions
            .state_entries()
            .get(raw_key(b"k"))
            .unwrap()
            .unwrap();
        assert_eq!(kept.as_ref(), expected);
    }

    #[tokio::test]
    async fn expiry_index_disagreeing_with_its_row_is_corruption() {
        let tick = 5_u64.to_be_bytes();
        let disagreements = [
            [&tick[..], b"missing"].concat(),
            [&tick[..], b"later"].concat(),
            [&tick[..], b"immortal"].concat(),
            tick.to_vec(),
        ];
        for index in disagreements {
            let directory = tempfile::tempdir().unwrap();
            let store = FjallStore::builder(directory.path()).open().unwrap();
            let id = table(b"t");
            for (row, expires_at) in [(b"later".as_slice(), Some(6)), (b"immortal", None)] {
                store
                    .commit_table_batch(&id, &put(row, expires_at))
                    .await
                    .unwrap();
            }
            store
                .storage
                .partitions
                .state_expiry()
                .insert(raw_key(&index), [])
                .unwrap();
            let due = store
                .scan_expired_entries(&id, ExpiryTick::from_raw(5), None, ScanLimit::MAX)
                .await;
            assert!(is_corrupt_value(&due), "{index:?}: {due:?}");
            store.flush().await.unwrap();
            store.close().await.unwrap();

            let reopened = FjallStore::builder(directory.path()).open().unwrap();
            let reopened_due = reopened
                .scan_expired_entries(&id, ExpiryTick::from_raw(5), None, ScanLimit::MAX)
                .await;
            assert!(
                is_corrupt_value(&reopened_due),
                "{index:?} after reopen: {reopened_due:?}"
            );
            reopened.close().await.unwrap();
        }
    }

    /// A 255-byte id of `0xFF` makes all but the first prefix byte `0xFF`, so
    /// the table's upper bound carries into its length bytes.
    #[tokio::test]
    async fn upper_bound_carries_into_the_length_prefix() {
        let directory = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(directory.path()).open().unwrap();
        let ids = [
            table(&[0xFF; 254]),
            table(&[0xFF; 255]),
            table(&[0x00; 256]),
        ];
        for id in &ids {
            store
                .commit_table_batch(id, &put(&[0xFF], Some(u64::MAX)))
                .await
                .unwrap();
        }
        let mut clear = TableBatch::builder();
        clear.delete_range(TableRange::all());
        let committed = store
            .commit_table_batch(&ids[1], &clear.build().unwrap())
            .await
            .unwrap();
        assert_eq!(committed.deleted_entries, 1);
        let mut remaining = Vec::new();
        for id in &ids {
            let due = store
                .scan_expired_entries(id, ExpiryTick::from_raw(u64::MAX), None, ScanLimit::MAX)
                .await
                .unwrap();
            remaining.push(due.entries.len());
        }
        assert_eq!(remaining, [1, 0, 1]);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn readable_head_rejects_a_malformed_counter_and_a_disabled_index() {
        let directory = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(directory.path()).open().unwrap();
        for stored in [&[][..], &[1; 7], &[1; 9], &[0; 8]] {
            set_counter(&store, "global_seq", stored);
            assert!(matches!(
                store.await_readable_head().await,
                Err(FjallError::CorruptMeta { .. })
            ));
        }
        store.close().await.unwrap();

        let unindexed = tempfile::tempdir().unwrap();
        let disabled = FjallStore::builder(unindexed.path())
            .all_index(AllIndex::Disabled)
            .open()
            .unwrap();
        assert!(matches!(
            disabled.await_readable_head().await,
            Err(FjallError::AllIndexDisabled)
        ));
        disabled.close().await.unwrap();
    }

    #[cfg(feature = "projection")]
    #[tokio::test]
    async fn rebuild_clear_discards_undecodable_rows_and_orphaned_index_entries() {
        use mnesis::Version;
        use mnesis_store::checkpoint::{CheckpointMode, CheckpointStore, CheckpointWrite};
        use mnesis_store::table::{AtomicProjectionStore, ScopedTableBatch};
        use std::num::NonZeroU32;

        let directory = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(directory.path()).open().unwrap();
        let projection = table(b"projection");
        let id = table(b"t");
        let state = Vec::new();
        let write = |expected, schema, mode| CheckpointWrite {
            expected,
            schema_version: NonZeroU32::new(schema).unwrap(),
            position: Version::INITIAL,
            state: &state,
            mode,
        };
        let first = store
            .commit_checkpoint(&projection, write(None, 1, CheckpointMode::Advance))
            .await
            .unwrap();
        let partitions = &store.storage.partitions;
        partitions
            .state_entries()
            .insert(raw_key(b"bad"), b"undecodable")
            .unwrap();
        partitions
            .state_expiry()
            .insert(raw_key(b"short"), [])
            .unwrap();

        let batch = put(b"bad", Some(3));
        store
            .commit_checkpoint_with_tables(
                &projection,
                write(Some(first), 2, CheckpointMode::Rebuild),
                &[&id],
                &[ScopedTableBatch {
                    table: &id,
                    batch: &batch,
                }],
            )
            .await
            .unwrap();
        let rows = store
            .scan_entries(&id, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap();
        assert_eq!(rows.entries.len(), 1);
        assert_eq!(rows.entries[0].expires_at, Some(ExpiryTick::from_raw(3)));
        assert_eq!(
            partitions
                .state_expiry()
                .get(raw_key(b"short"))
                .unwrap()
                .as_deref(),
            None
        );
        store.close().await.unwrap();
    }
}
