//! State tables on [`InMemoryStore`]: revisioned rows, their expiry index, and
//! atomic commits with a projection checkpoint.
//!
//! A commit has two phases under one lock. Staging performs every check and
//! assigns every revision without touching a table; publishing the staged steps
//! cannot fail. A rejection therefore leaves nothing half-applied.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Bound;

use mnesis::{Id, Version};
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{CheckpointMode, CheckpointRejection, CheckpointWrite};
use mnesis_store::store::AllWatermarkStore;
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpiredCursor, ExpiredPage,
    ExpiryTick, MAX_TABLE_SCAN_BYTES, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchesError, TableEntry, TableError, TableKey, TableMutation, TablePage, TableRange,
    TableRejection, check_all_at, validate_table_id,
};

use crate::{InMemoryAllPos, InMemoryCheckpointStore, InMemoryStore, InMemoryStoreError};

/// Every table, plus the revision counter they share.
#[derive(Default)]
pub struct Tables {
    /// Last assigned revision; `0` before the first put. Deletes never lower it.
    revision: u64,
    /// Non-empty tables by id bytes. A table is dropped with its last row.
    tables: HashMap<Vec<u8>, Table>,
}

/// One table's rows and the `(expires_at, key)` index over those that expire.
#[derive(Default)]
struct Table {
    rows: BTreeMap<TableKey, TableEntry>,
    expiry: BTreeSet<ExpiredCursor>,
}

/// A mutation whose checks have passed and whose revision is assigned.
enum Step<'a> {
    Put(TableEntry),
    Delete(&'a TableKey),
    DeleteRange(&'a TableRange),
}

/// A checked batch and the store-wide revision once it is published.
struct Staged<'a> {
    steps: Vec<Step<'a>>,
    revision: u64,
}

fn expiry_cursor(entry: &TableEntry) -> Option<ExpiredCursor> {
    entry.expires_at.map(|expires_at| ExpiredCursor {
        expires_at,
        key: entry.key.clone(),
    })
}

impl Table {
    fn put(&mut self, entry: TableEntry) {
        self.remove(&entry.key);
        self.expiry.extend(expiry_cursor(&entry));
        self.rows.insert(entry.key.clone(), entry);
    }

    /// Remove a row and its index entry; `false` when there was no row.
    fn remove(&mut self, key: &TableKey) -> bool {
        let Some(old) = self.rows.remove(key) else {
            return false;
        };
        if let Some(cursor) = expiry_cursor(&old) {
            self.expiry.remove(&cursor);
        }
        true
    }

    fn rows_in<'a>(&'a self, range: &'a TableRange) -> impl Iterator<Item = &'a TableEntry> {
        self.rows
            .range::<TableKey, _>((range.start().as_ref(), range.end().as_ref()))
            .map(|(_, entry)| entry)
    }

    fn expired<'a>(
        &'a self,
        as_of: ExpiryTick,
        after: Option<&'a ExpiredCursor>,
    ) -> impl Iterator<Item = &'a TableEntry> {
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        self.expiry
            .range::<ExpiredCursor, _>((start, Bound::Unbounded))
            .take_while(move |cursor| cursor.expires_at <= as_of)
            .filter_map(|cursor| self.rows.get(&cursor.key))
    }

    fn apply(&mut self, steps: Vec<Step<'_>>) -> CommittedBatch {
        let mut deleted_entries = 0_u64;
        let mut last_revision = None;
        for step in steps {
            let doomed = match step {
                Step::Put(entry) => {
                    last_revision = Some(entry.revision);
                    self.put(entry);
                    continue;
                }
                Step::Delete(key) => vec![key.clone()],
                Step::DeleteRange(range) => self.rows_in(range).map(|e| e.key.clone()).collect(),
            };
            for key in doomed {
                // Cannot overflow: each removed row held its own distinct
                // `u64` revision, so there are at most `u64::MAX` of them.
                if self.remove(&key)
                    && let Some(next) = deleted_entries.checked_add(1)
                {
                    deleted_entries = next;
                }
            }
        }
        CommittedBatch {
            deleted_entries,
            last_revision,
        }
    }
}

impl Tables {
    /// Publish a staged batch. Infallible, so several can be published as one.
    fn publish(&mut self, id: &[u8], staged: Staged<'_>) -> CommittedBatch {
        self.revision = staged.revision;
        if let Some(table) = self.tables.get_mut(id) {
            let committed = table.apply(staged.steps);
            if table.rows.is_empty() {
                self.tables.remove(id);
            }
            return committed;
        }
        let mut table = Table::default();
        let committed = table.apply(staged.steps);
        if !table.rows.is_empty() {
            self.tables.insert(id.to_vec(), table);
        }
        committed
    }
}

/// Combined key and value bytes, or `None` on arithmetic overflow.
const fn entry_bytes(key_len: usize, value_len: usize) -> Option<usize> {
    key_len.checked_add(value_len)
}

fn check_size(mutation: &TableMutation) -> Result<(), TableRejection> {
    let TableMutation::Put { key, value, .. } = mutation else {
        return Ok(());
    };
    let actual =
        entry_bytes(key.as_bytes().len(), value.len()).ok_or(TableRejection::EntryTooLarge {
            actual: usize::MAX,
            limit: MAX_TABLE_SCAN_BYTES,
        })?;
    if actual > MAX_TABLE_SCAN_BYTES {
        return Err(TableRejection::EntryTooLarge {
            actual,
            limit: MAX_TABLE_SCAN_BYTES,
        });
    }
    Ok(())
}

/// Run every check against `table` (the pre-batch state) and assign revisions
/// after `last`, changing nothing. `store_now` is the commit's one clock reading.
fn stage<'a>(
    table: Option<&Table>,
    last: u64,
    store_now: ExpiryTick,
    batch: &'a TableBatch,
) -> Result<Staged<'a>, TableRejection> {
    check_all_at(batch.conditions(), store_now, |key| {
        Ok::<_, TableRejection>(table.and_then(|t| t.rows.get(key)).map(TableEntry::head))
    })?;
    batch.mutations().iter().try_for_each(check_size)?;

    let mut revision = last;
    let steps = batch
        .mutations()
        .iter()
        .map(|mutation| {
            Ok(match mutation {
                TableMutation::Put { key, value, expiry } => {
                    let next = revision
                        .checked_add(1)
                        .and_then(NonZeroU64::new)
                        .ok_or(TableRejection::RevisionOverflow)?;
                    revision = next.get();
                    Step::Put(TableEntry {
                        key: key.clone(),
                        revision: next,
                        expires_at: expiry.map(|e| e.resolve(store_now)).transpose()?,
                        value: value.clone(),
                    })
                }
                TableMutation::Delete { key } => Step::Delete(key),
                TableMutation::DeleteRange { range } => Step::DeleteRange(range),
            })
        })
        .collect::<Result<_, TableRejection>>()?;
    Ok(Staged { steps, revision })
}

/// Take one page from `matches`, and report whether more rows remain.
fn page<'a>(
    matches: impl Iterator<Item = &'a TableEntry>,
    limit: ScanLimit,
) -> (Vec<TableEntry>, bool) {
    let mut entries: Vec<TableEntry> = Vec::new();
    let mut used = 0_usize;
    for entry in matches {
        let total = entry_bytes(entry.key.as_bytes().len(), entry.value.len())
            .and_then(|row| used.checked_add(row))
            .filter(|bytes| *bytes <= MAX_TABLE_SCAN_BYTES)
            .filter(|_| entries.len() < limit.get().get());
        let Some(bytes) = total else {
            return (entries, true);
        };
        used = bytes;
        entries.push(entry.clone());
    }
    (entries, false)
}

fn table_id(table: &impl Id) -> Result<&[u8], TableRejection> {
    Ok(validate_table_id(table)?)
}

impl StateTableStore for InMemoryStore {
    type Error = InMemoryStoreError;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        let id = table_id(table)?;
        let guard = self.tables.lock().await;
        Ok(guard.tables.get(id).and_then(|t| t.rows.get(key)).cloned())
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        let id = table_id(table)?;
        let guard = self.tables.lock().await;
        let rows = guard.tables.get(id).into_iter();
        let (entries, more) = page(rows.flat_map(|t| t.rows_in(range)), limit);
        drop(guard);
        let next_after = entries.last().filter(|_| more).map(|e| e.key.clone());
        Ok(TablePage {
            entries,
            next_after,
        })
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        let id = table_id(table)?;
        let guard = self.tables.lock().await;
        let rows = guard.tables.get(id).into_iter();
        let (entries, more) = page(rows.flat_map(|t| t.expired(as_of, after)), limit);
        drop(guard);
        let next_after = entries.last().filter(|_| more).and_then(expiry_cursor);
        Ok(ExpiredPage {
            entries,
            next_after,
        })
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        let id = table_id(table)?;
        let mut guard = self.tables.lock().await;
        let store_now = self.clock.now_tick();
        let staged = stage(guard.tables.get(id), guard.revision, store_now, batch)?;
        Ok(guard.publish(id, staged))
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, BatchesError> {
        distinct(tables.iter().map(|scoped| scoped.table))?;
        let mut guard = self.tables.lock().await;
        guard.commit_scoped(&HashSet::new(), tables, self.clock.now_tick())
    }

    /// One lock covers every table, so no batch is ever large enough to
    /// coarsen it.
    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        Some(NonZeroUsize::MAX)
    }

    fn current_store_tick(&self) -> Option<ExpiryTick> {
        Some(self.clock.now_tick())
    }
}

/// Appends publish under one lock, so the last indexed position is settled.
impl AllWatermarkStore for InMemoryStore {
    async fn await_readable_head(&self) -> Result<Option<InMemoryAllPos>, InMemoryStoreError> {
        let guard = self.inner.lock().await;
        Ok(guard.global_index.last_key_value().map(|(head, _)| *head))
    }
}

type AtomicError = AtomicCheckpointError<InMemoryStoreError>;
type BatchesError = TableBatchesError<InMemoryStoreError>;

fn table_rejected(table: &StreamKey, rejection: TableRejection) -> BatchesError {
    TableBatchesError::TableRejected {
        table: table.clone(),
        rejection,
    }
}

/// Validate every id and reject repeats.
fn distinct<'a>(
    tables: impl Iterator<Item = &'a StreamKey>,
) -> Result<HashSet<&'a StreamKey>, BatchesError> {
    let mut seen = HashSet::new();
    for table in tables {
        table_id(table).map_err(|rejection| table_rejected(table, rejection))?;
        if !seen.insert(table) {
            return Err(TableBatchesError::DuplicateTable {
                table: table.clone(),
            });
        }
    }
    Ok(seen)
}

impl Tables {
    /// Stage every batch against the cleared state, then clear and publish.
    /// Returns one result per batch, in order.
    fn commit_scoped(
        &mut self,
        cleared: &HashSet<&StreamKey>,
        batches: &[ScopedTableBatch<'_>],
        store_now: ExpiryTick,
    ) -> Result<Vec<CommittedBatch>, BatchesError> {
        let mut revision = self.revision;
        let mut staged = Vec::with_capacity(batches.len());
        for scoped in batches {
            let id = scoped.table.as_bytes();
            let current = self
                .tables
                .get(id)
                .filter(|_| !cleared.contains(scoped.table));
            let batch = stage(current, revision, store_now, scoped.batch)
                .map_err(|rejection| table_rejected(scoped.table, rejection))?;
            revision = batch.revision;
            staged.push((id, batch));
        }
        for table in cleared {
            self.tables.remove(table.as_bytes());
        }
        Ok(staged
            .into_iter()
            .map(|(id, batch)| self.publish(id, batch))
            .collect())
    }
}

impl InMemoryStore {
    async fn commit_atomic<P: Copy + Ord + Send + Sync + 'static>(
        &self,
        checkpoints: &InMemoryCheckpointStore<Vec<u8>, P>,
        (id, write): (&impl Id, CheckpointWrite<'_, Vec<u8>, P>),
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicError> {
        if write.mode == CheckpointMode::Advance && !tables_to_clear.is_empty() {
            return Err(CheckpointRejection::InvalidRebuild.into());
        }
        let cleared = distinct(tables_to_clear.iter().copied())?;
        distinct(tables.iter().map(|scoped| scoped.table))?;
        // Polled only once the checkpoint lock is held, so the lock order is
        // always checkpoints, then tables.
        let commit_tables = async {
            let mut guard = self.tables.lock().await;
            guard.commit_scoped(&cleared, tables, self.clock.now_tick())?;
            drop(guard);
            Ok::<_, AtomicError>(())
        };
        checkpoints.replace_with(id, write, commit_tables).await
    }
}

impl AtomicProjectionStore<Version> for InMemoryStore {
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, Version>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicError> {
        let write = (checkpoint_id, checkpoint);
        self.commit_atomic(&self.version_checkpoints, write, tables_to_clear, tables)
            .await
    }
}

impl AtomicProjectionStore<InMemoryAllPos> for InMemoryStore {
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, InMemoryAllPos>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicError> {
        let write = (checkpoint_id, checkpoint);
        self.commit_atomic(&self.all_checkpoints, write, tables_to_clear, tables)
            .await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "white-box revision ceiling test")]
mod tests {
    use core::num::NonZeroU32;

    use bytes::Bytes;
    use mnesis_store::checkpoint::{
        CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
    };

    use super::*;

    #[tokio::test]
    async fn revision_overflow_never_wraps_or_applies_earlier_mutations_or_checkpoint() {
        let store = InMemoryStore::new();
        let table = StreamKey::from_slice(b"ceiling-table");
        let existing = TableKey::try_from_slice(b"existing").unwrap();
        let mut seed = TableBatch::builder();
        seed.put(existing.clone(), Bytes::from_static(b"keep"), None);
        store
            .commit_table_batch(&table, &seed.build().unwrap())
            .await
            .unwrap();

        store.tables.lock().await.revision = u64::MAX - 1;

        let fresh = TableKey::try_from_slice(b"fresh").unwrap();
        let last_valid = TableKey::try_from_slice(b"last-valid").unwrap();
        let mut two_puts = TableBatch::builder();
        two_puts
            .put(last_valid.clone(), Bytes::from_static(b"one"), None)
            .put(fresh.clone(), Bytes::from_static(b"two"), None);
        let two_err = store
            .commit_table_batch(&table, &two_puts.build().unwrap())
            .await
            .unwrap_err();
        assert!(matches!(
            two_err,
            TableError::Rejected(TableRejection::RevisionOverflow)
        ));
        assert_eq!(store.get_entry(&table, &last_valid).await.unwrap(), None);
        assert_eq!(store.get_entry(&table, &fresh).await.unwrap(), None);
        assert_eq!(store.tables.lock().await.revision, u64::MAX - 1);

        let mut final_put = TableBatch::builder();
        final_put.put(last_valid.clone(), Bytes::from_static(b"max"), None);
        let final_committed = store
            .commit_table_batch(&table, &final_put.build().unwrap())
            .await
            .unwrap();
        assert_eq!(final_committed.last_revision, Some(NonZeroU64::MAX));
        assert_eq!(store.tables.lock().await.revision, u64::MAX);

        let mut overflow_batch = TableBatch::builder();
        overflow_batch.delete(existing.clone()).put(
            fresh.clone(),
            Bytes::from_static(b"nope"),
            None,
        );
        let built_overflow = overflow_batch.build().unwrap();
        let err = store
            .commit_table_batch(&table, &built_overflow)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            TableError::Rejected(TableRejection::RevisionOverflow)
        ));
        assert!(store.get_entry(&table, &existing).await.unwrap().is_some());
        assert_eq!(store.get_entry(&table, &fresh).await.unwrap(), None);
        assert_eq!(store.tables.lock().await.revision, u64::MAX);

        assert_atomic_overflow_rolls_back_checkpoint(&store, &table, &built_overflow).await;

        let mut delete_only = TableBatch::builder();
        delete_only.delete(existing).delete(last_valid);
        let deleted = store
            .commit_table_batch(&table, &delete_only.build().unwrap())
            .await
            .unwrap();
        assert_eq!(deleted.deleted_entries, 2);
        assert_eq!(deleted.last_revision, None);
        assert!(store.tables.lock().await.tables.is_empty());
        assert_eq!(store.tables.lock().await.revision, u64::MAX);
    }

    async fn assert_atomic_overflow_rolls_back_checkpoint(
        store: &InMemoryStore,
        table: &StreamKey,
        built_overflow: &TableBatch,
    ) {
        let ckpt = StreamKey::from_slice(b"ceiling-ckpt");
        let state = b"s".to_vec();
        let atomic_err = store
            .commit_checkpoint_with_tables(
                &ckpt,
                CheckpointWrite {
                    expected: None,
                    schema_version: NonZeroU32::MIN,
                    position: Version::INITIAL,
                    state: &state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[ScopedTableBatch {
                    table,
                    batch: built_overflow,
                }],
            )
            .await
            .unwrap_err();
        assert!(matches!(
            atomic_err,
            AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
                table: ref tbl,
                rejection: TableRejection::RevisionOverflow,
            }) if tbl == table
        ));
        assert_eq!(
            CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(store, &ckpt, NonZeroU32::MIN,)
                .await
                .unwrap(),
            CheckpointHydrated::Absent
        );
    }
}
