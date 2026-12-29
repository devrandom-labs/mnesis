//! Clean-room red-team adversarial verification suite for `mnesis-fjall` v0.9.0
//! (`StateTableStore`, `AtomicProjectionStore`, crash-reopen & secondary-index
//! consistency, and `ErrorProvenance` contracts).
#![allow(
    clippy::too_many_lines,
    clippy::significant_drop_tightening,
    reason = "integration red-team test suite prioritizes thoroughness and direct model assertions"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::ops::Bound;
use std::path::Path;

use bytes::Bytes;
use mnesis::Version;
use mnesis_fjall::{Durability, FjallError, FjallStore, GlobalSeq, StateTableMemory};
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointStore, CheckpointWrite,
};
use mnesis_store::{
    AppendError, AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, EntryExpiry,
    EntryHead, ErrorProvenance, ExpectedEntry, ExpiredCursor, ExpiryTick, KeyCondition,
    KeyConflict, MAX_TABLE_BATCH_CONDITIONS, MAX_TABLE_BATCH_MUTATIONS, MAX_TABLE_ID_LEN,
    MAX_TABLE_KEY_LEN, MAX_TABLE_SCAN_BYTES, MAX_TABLE_SCAN_LIMIT, ScanLimit, ScanLimitError,
    ScopedTableBatch, StateTableStore, StoreError, StreamKey, TableBatch, TableBatchBuildError,
    TableBatchesError, TableEntry, TableError, TableIdError, TableKey, TableKeyError,
    TableMutation, TableRange, TableRangeError, TableRejection,
};
use proptest::prelude::*;
use tempfile::TempDir;

// ═══════════════════════════════════════════════════════════════════════════
// Helpers
// ═══════════════════════════════════════════════════════════════════════════

fn tk(bytes: &[u8]) -> TableKey {
    match TableKey::try_from_slice(bytes) {
        Ok(key) => key,
        Err(err) => unreachable!("valid test key failed: {err}"),
    }
}

/// The model's batches never use the store clock.
fn at_tick(expiry: EntryExpiry) -> u64 {
    match expiry {
        EntryExpiry::AtTick(tick) => tick.as_raw(),
        EntryExpiry::AfterMs(ttl) => unreachable!("the model never puts AfterMs({ttl})"),
    }
}

fn sk(bytes: &[u8]) -> StreamKey {
    StreamKey::from_slice(bytes)
}

fn lim(n: usize) -> ScanLimit {
    match ScanLimit::new(n) {
        Ok(limit) => limit,
        Err(err) => unreachable!("valid test limit failed: {err}"),
    }
}

fn nz64(v: u64) -> NonZeroU64 {
    NonZeroU64::new(v).unwrap_or_else(|| unreachable!("nonzero literal"))
}

fn nz32(v: u32) -> NonZeroU32 {
    NonZeroU32::new(v).unwrap_or_else(|| unreachable!("nonzero literal"))
}

fn assert_ok<T, E: fmt::Debug>(res: Result<T, E>, ctx: &str) -> T {
    match res {
        Ok(val) => val,
        Err(err) => unreachable!("{ctx}: unexpected Err({err:?})"),
    }
}

fn assert_err<T: fmt::Debug, E>(res: Result<T, E>, ctx: &str) -> E {
    match res {
        Ok(val) => unreachable!("{ctx}: expected Err, got Ok({val:?})"),
        Err(err) => err,
    }
}

fn open_fjall(path: &Path, durability: Durability, memory: StateTableMemory) -> FjallStore {
    assert_ok(
        FjallStore::builder(path)
            .durability(durability)
            .state_table_memory(memory)
            .open(),
        "open FjallStore",
    )
}

async fn scan_all_entries(
    store: &FjallStore,
    table: &StreamKey,
    range: &TableRange,
    limit: ScanLimit,
) -> Vec<TableEntry> {
    let mut collected = Vec::new();
    let mut cur_range = range.clone();
    loop {
        let page = assert_ok(
            store.scan_entries(table, &cur_range, limit).await,
            "scan_entries page",
        );
        assert!(
            page.entries.len() <= limit.get().get(),
            "page exceeded requested row limit"
        );
        if page.entries.len() > 1 {
            let total_bytes: usize = page
                .entries
                .iter()
                .map(|entry| entry.key.as_bytes().len() + entry.value.len())
                .sum();
            assert!(
                total_bytes <= MAX_TABLE_SCAN_BYTES,
                "multi-row page exceeded MAX_TABLE_SCAN_BYTES: {total_bytes}"
            );
        }
        let last_key = page.entries.last().map(|entry| entry.key.clone());
        collected.extend(page.entries);
        match page.next_after {
            None => break,
            Some(next) => {
                assert_eq!(
                    Some(&next),
                    last_key.as_ref(),
                    "next_after must equal the last returned key"
                );
                cur_range = assert_ok(
                    TableRange::new(Bound::Excluded(next), range.end().clone()),
                    "advance scan_entries range",
                );
            }
        }
    }
    collected
}

async fn scan_all_expired(
    store: &FjallStore,
    table: &StreamKey,
    as_of: ExpiryTick,
    initial_after: Option<&ExpiredCursor>,
    limit: ScanLimit,
) -> Vec<TableEntry> {
    let mut collected = Vec::new();
    let mut cursor = initial_after.cloned();
    loop {
        let page = assert_ok(
            store
                .scan_expired_entries(table, as_of, cursor.as_ref(), limit)
                .await,
            "scan_expired_entries page",
        );
        assert!(
            page.entries.len() <= limit.get().get(),
            "expired page exceeded requested row limit"
        );
        if page.entries.len() > 1 {
            let total_bytes: usize = page
                .entries
                .iter()
                .map(|entry| entry.key.as_bytes().len() + entry.value.len())
                .sum();
            assert!(
                total_bytes <= MAX_TABLE_SCAN_BYTES,
                "multi-row expired page exceeded MAX_TABLE_SCAN_BYTES: {total_bytes}"
            );
        }
        let last_cursor = page.entries.last().map(|entry| {
            let Some(exp) = entry.expires_at else {
                unreachable!("scan_expired_entries returned row with expires_at = None");
            };
            assert!(
                exp <= as_of,
                "scan_expired_entries returned non-expired row: {exp:?} > {as_of:?}"
            );
            ExpiredCursor {
                expires_at: exp,
                key: entry.key.clone(),
            }
        });
        collected.extend(page.entries);
        match page.next_after {
            None => break,
            Some(next) => {
                assert_eq!(
                    Some(&next),
                    last_cursor.as_ref(),
                    "expired next_after must equal last returned (expires_at, key)"
                );
                cursor = Some(next);
            }
        }
    }
    collected
}

// ═══════════════════════════════════════════════════════════════════════════
// Zero-Shared-Code Multi-Table Reference Model
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Clone, Debug, PartialEq, Eq)]
struct RefRow {
    revision: NonZeroU64,
    expires_at: Option<u64>,
    value: Vec<u8>,
}

type WorkingRow = (Option<NonZeroU64>, Option<u64>, Vec<u8>);
type WorkingTable = BTreeMap<Vec<u8>, WorkingRow>;

#[derive(Default, Debug)]
struct RefModel {
    rows: BTreeMap<(Vec<u8>, Vec<u8>), RefRow>,
    max_revision: u64,
    all_seen_revisions: BTreeSet<NonZeroU64>,
}

impl RefModel {
    fn get(&self, table: &[u8], key: &[u8]) -> Option<TableEntry> {
        self.rows
            .get(&(table.to_vec(), key.to_vec()))
            .map(|row| TableEntry {
                key: tk(key),
                revision: row.revision,
                expires_at: row.expires_at.map(ExpiryTick::from_raw),
                value: Bytes::copy_from_slice(&row.value),
            })
    }

    fn scan(&self, table: &[u8], range: &TableRange) -> Vec<TableEntry> {
        let mut out = Vec::new();
        for ((tbl, key), row) in &self.rows {
            if tbl.as_slice() != table {
                continue;
            }
            let key_val = tk(key);
            if range.contains(&key_val) {
                out.push(TableEntry {
                    key: key_val,
                    revision: row.revision,
                    expires_at: row.expires_at.map(ExpiryTick::from_raw),
                    value: Bytes::copy_from_slice(&row.value),
                });
            }
        }
        out
    }

    fn scan_expired(
        &self,
        table: &[u8],
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
    ) -> Vec<TableEntry> {
        let mut items: Vec<(u64, Vec<u8>, &RefRow)> = Vec::new();
        for ((tbl, key), row) in &self.rows {
            if tbl.as_slice() != table {
                continue;
            }
            if let Some(exp) = row.expires_at
                && exp <= as_of.as_raw()
            {
                let after_ok = after.is_none_or(|cur| {
                    (exp, key.as_slice()) > (cur.expires_at.as_raw(), cur.key.as_bytes())
                });
                if after_ok {
                    items.push((exp, key.clone(), row));
                }
            }
        }
        items.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
        items
            .into_iter()
            .map(|(exp, key, row)| TableEntry {
                key: tk(&key),
                revision: row.revision,
                expires_at: Some(ExpiryTick::from_raw(exp)),
                value: Bytes::copy_from_slice(&row.value),
            })
            .collect()
    }

    fn check_conditions(&self, table: &[u8], conditions: &[KeyCondition]) -> Vec<KeyConflict> {
        let mut conflicts = Vec::new();
        for cond in conditions {
            let actual = self
                .rows
                .get(&(table.to_vec(), cond.key.as_bytes().to_vec()))
                .map(|row| EntryHead {
                    revision: row.revision,
                    expires_at: row.expires_at.map(ExpiryTick::from_raw),
                });
            if let Err(conflict) = cond.check(actual) {
                conflicts.push(conflict);
            }
        }
        conflicts
    }

    fn simulate_mutations(
        &self,
        table: &[u8],
        mutations: &[TableMutation],
    ) -> (u64, usize, WorkingTable) {
        let mut working: WorkingTable = BTreeMap::new();
        for ((tbl, key), row) in &self.rows {
            if tbl.as_slice() == table {
                working.insert(
                    key.clone(),
                    (Some(row.revision), row.expires_at, row.value.clone()),
                );
            }
        }
        let mut deleted = 0_u64;
        let mut put_count = 0_usize;
        for mutation in mutations {
            match mutation {
                TableMutation::Put { key, value, expiry } => {
                    put_count += 1;
                    working.insert(
                        key.as_bytes().to_vec(),
                        (None, expiry.map(at_tick), value.to_vec()),
                    );
                }
                TableMutation::Delete { key } => {
                    if working.remove(key.as_bytes()).is_some() {
                        deleted += 1;
                    }
                }
                TableMutation::DeleteRange { range } => {
                    let to_remove: Vec<Vec<u8>> = working
                        .keys()
                        .filter(|raw_key| range.contains(&tk(raw_key)))
                        .cloned()
                        .collect();
                    for raw_key in to_remove {
                        if working.remove(&raw_key).is_some() {
                            deleted += 1;
                        }
                    }
                }
            }
        }
        (deleted, put_count, working)
    }

    async fn apply_and_verify_single(
        &mut self,
        store: &FjallStore,
        table: &StreamKey,
        batch: &TableBatch,
    ) {
        let expected_conflicts = self.check_conditions(table.as_bytes(), batch.conditions());
        let res = store.commit_table_batch(table, batch).await;
        if !expected_conflicts.is_empty() {
            let err = assert_err(res, "expected single-batch conflict");
            match err {
                TableError::Rejected(TableRejection::Conflict { first, rest }) => {
                    let mut actual_conflicts = Vec::with_capacity(1 + rest.len());
                    actual_conflicts.push(first);
                    actual_conflicts.extend(rest);
                    assert_eq!(
                        actual_conflicts, expected_conflicts,
                        "conflict list or declaration order mismatch"
                    );
                }
                other => unreachable!("expected Rejected(Conflict), got {other:?}"),
            }
            return;
        }

        let committed = assert_ok(res, "expected single-batch commit to succeed");
        self.reconcile_committed_table(store, table, batch, committed)
            .await;
    }

    async fn apply_and_verify_multi(
        &mut self,
        store: &FjallStore,
        specs: &[(StreamKey, TableBatch)],
    ) {
        let scoped: Vec<ScopedTableBatch<'_>> = specs
            .iter()
            .map(|(table, batch)| ScopedTableBatch { table, batch })
            .collect();

        let mut seen_tables = BTreeSet::new();
        let mut duplicate_table = None;
        for (table, _) in specs {
            if !seen_tables.insert(table.as_bytes().to_vec()) {
                duplicate_table = Some(table.clone());
                break;
            }
        }

        let failing_tables: BTreeMap<Vec<u8>, Vec<KeyConflict>> = specs
            .iter()
            .filter_map(|(table, batch)| {
                let conflicts = self.check_conditions(table.as_bytes(), batch.conditions());
                if conflicts.is_empty() {
                    None
                } else {
                    Some((table.as_bytes().to_vec(), conflicts))
                }
            })
            .collect();

        let res = store.commit_table_batches(&scoped).await;

        if let Some(dup) = duplicate_table {
            let err = assert_err(res, "expected duplicate table rejection");
            match err {
                TableBatchesError::DuplicateTable { table } => {
                    assert_eq!(table, dup, "duplicate table identity mismatch");
                }
                other => unreachable!("expected DuplicateTable, got {other:?}"),
            }
            return;
        }

        if !failing_tables.is_empty() {
            let err = assert_err(res, "expected multi-table conflict rejection");
            match err {
                TableBatchesError::TableRejected {
                    table,
                    rejection: TableRejection::Conflict { first, rest },
                } => {
                    let Some(expected_conflicts) = failing_tables.get(table.as_bytes()) else {
                        unreachable!("rejected table {table:?} had no conflict in model");
                    };
                    let mut actual_conflicts = Vec::with_capacity(1 + rest.len());
                    actual_conflicts.push(first);
                    actual_conflicts.extend(rest);
                    assert_eq!(
                        &actual_conflicts, expected_conflicts,
                        "multi-table conflict list mismatch on {table:?}"
                    );
                }
                other => unreachable!("expected TableRejected(Conflict), got {other:?}"),
            }
            return;
        }

        let committed_vec = assert_ok(res, "expected multi-table commit to succeed");
        assert_eq!(
            committed_vec.len(),
            specs.len(),
            "commit_table_batches must return one CommittedBatch per input"
        );

        let mut prev_batch_last_rev: Option<NonZeroU64> = None;
        for ((table, batch), committed) in specs.iter().zip(committed_vec) {
            if let (Some(prev), Some(curr)) = (prev_batch_last_rev, committed.last_revision) {
                assert!(
                    curr > prev,
                    "later batch revision {curr} must exceed earlier batch revision {prev}"
                );
            }
            self.reconcile_committed_table(store, table, batch, committed)
                .await;
            if let Some(curr) = committed.last_revision {
                prev_batch_last_rev = Some(curr);
            }
        }
    }

    async fn reconcile_committed_table(
        &mut self,
        store: &FjallStore,
        table: &StreamKey,
        batch: &TableBatch,
        committed: CommittedBatch,
    ) {
        let (expected_deleted, put_count, working) =
            self.simulate_mutations(table.as_bytes(), batch.mutations());
        assert_eq!(
            committed.deleted_entries, expected_deleted,
            "deleted_entries mismatch on table {table:?}"
        );
        if put_count == 0 {
            assert_eq!(
                committed.last_revision, None,
                "batch with zero puts must report last_revision = None"
            );
        } else {
            let Some(last_rev) = committed.last_revision else {
                unreachable!("batch with {put_count} puts reported last_revision = None");
            };
            assert!(
                last_rev.get() > self.max_revision,
                "last_revision {last_rev} did not exceed previous max {}",
                self.max_revision
            );
            assert!(
                self.all_seen_revisions.insert(last_rev),
                "revision {last_rev} was reused!"
            );
        }

        let prev_max = self.max_revision;
        let actual_rows = scan_all_entries(store, table, &TableRange::all(), lim(64)).await;
        assert_eq!(
            actual_rows.len(),
            working.len(),
            "post-commit row count mismatch on table {table:?}"
        );

        self.rows
            .retain(|(tbl, _), _| tbl.as_slice() != table.as_bytes());

        let mut new_max = committed
            .last_revision
            .map_or(prev_max, |rev| prev_max.max(rev.get()));

        for (actual, (expected_key, (maybe_old_rev, expected_exp, expected_val))) in
            actual_rows.into_iter().zip(working)
        {
            assert_eq!(actual.key.as_bytes(), expected_key.as_slice());
            assert_eq!(actual.value.as_ref(), expected_val.as_slice());
            assert_eq!(actual.expires_at.map(ExpiryTick::as_raw), expected_exp);
            if let Some(old_rev) = maybe_old_rev {
                assert_eq!(
                    actual.revision, old_rev,
                    "untouched row revision changed from {old_rev} to {}",
                    actual.revision
                );
            } else {
                assert!(
                    actual.revision.get() > prev_max,
                    "newly put row revision {} must exceed previous max {prev_max}",
                    actual.revision
                );
                if let Some(last_rev) = committed.last_revision {
                    assert!(
                        actual.revision <= last_rev,
                        "newly put row revision {} exceeded batch last_revision {last_rev}",
                        actual.revision
                    );
                    if actual.revision != last_rev {
                        assert!(
                            self.all_seen_revisions.insert(actual.revision),
                            "revision {} was reused!",
                            actual.revision
                        );
                    }
                }
                new_max = new_max.max(actual.revision.get());
            }
            self.rows.insert(
                (table.as_bytes().to_vec(), expected_key),
                RefRow {
                    revision: actual.revision,
                    expires_at: expected_exp,
                    value: expected_val,
                },
            );
        }
        self.max_revision = new_max;
    }

    async fn audit_all_tables(&self, store: &FjallStore, tables: &[&[u8]]) {
        for raw_table in tables {
            let table = sk(raw_table);
            let actual_entries = scan_all_entries(store, &table, &TableRange::all(), lim(7)).await;
            let expected_entries = self.scan(raw_table, &TableRange::all());
            assert_eq!(
                actual_entries, expected_entries,
                "full scan_entries audit mismatch on table {raw_table:?}"
            );

            let actual_expired =
                scan_all_expired(store, &table, ExpiryTick::from_raw(u64::MAX), None, lim(7)).await;
            let expected_expired =
                self.scan_expired(raw_table, ExpiryTick::from_raw(u64::MAX), None);
            assert_eq!(
                actual_expired, expected_expired,
                "full scan_expired_entries audit mismatch on table {raw_table:?}"
            );
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Proptest Operation Generator (with Crash-Reopen!)
// ═══════════════════════════════════════════════════════════════════════════

const TABLES: [&[u8]; 5] = [b"t", b"t\x00", b"t\x00a", b"ta", b"\xff"];
const KEYS: [&[u8]; 11] = [
    b"a",
    b"a\x00",
    b"a\x00\x00",
    b"a\x01",
    b"a\xff",
    b"b",
    b"\x00",
    b"\x00\xff",
    b"\xff",
    b"\xff\x00",
    b"\xff\xff",
];
const TICKS: [u64; 8] = [0, 1, 2, 10, 11, 12, u64::MAX - 1, u64::MAX];

#[derive(Clone, Debug)]
enum RangeSpec {
    All,
    Prefix(usize),
    PrefixRaw(Vec<u8>),
    Bounds {
        start: Option<(bool, usize)>,
        end: Option<(bool, usize)>,
    },
}

impl RangeSpec {
    fn to_table_range(&self) -> TableRange {
        match self {
            Self::All => TableRange::all(),
            Self::Prefix(idx) => assert_ok(TableRange::prefix(KEYS[*idx]), "prefix"),
            Self::PrefixRaw(raw) => assert_ok(TableRange::prefix(raw), "raw prefix"),
            Self::Bounds { start, end } => {
                let start_bound = match start {
                    None => Bound::Unbounded,
                    Some((true, idx)) => Bound::Included(tk(KEYS[*idx])),
                    Some((false, idx)) => Bound::Excluded(tk(KEYS[*idx])),
                };
                let end_bound = match end {
                    None => Bound::Unbounded,
                    Some((true, idx)) => Bound::Included(tk(KEYS[*idx])),
                    Some((false, idx)) => Bound::Excluded(tk(KEYS[*idx])),
                };
                TableRange::new(start_bound, end_bound).unwrap_or_else(|_| TableRange::all())
            }
        }
    }
}

#[derive(Clone, Debug)]
enum CondSpec {
    Absent(usize),
    Present(usize),
    CurrentRev(usize),
    StaleRev(usize, u64),
    AbsentOrExpired(usize, usize),
}

#[derive(Clone, Debug)]
enum MutSpec {
    Put {
        key_idx: usize,
        val: Vec<u8>,
        expiry_idx: Option<usize>,
    },
    Delete(usize),
    DeleteRange(RangeSpec),
}

#[derive(Clone, Debug)]
struct BatchSpec {
    table_idx: usize,
    conds: Vec<CondSpec>,
    muts: Vec<MutSpec>,
}

impl BatchSpec {
    fn build(&self, model: &RefModel) -> (StreamKey, TableBatch) {
        let table = sk(TABLES[self.table_idx]);
        let mut builder = TableBatch::builder();
        let mut used_cond_keys = BTreeSet::new();
        for cond in &self.conds {
            let (key_idx, expected) = match *cond {
                CondSpec::Absent(idx) => (idx, ExpectedEntry::Absent),
                CondSpec::Present(idx) => (idx, ExpectedEntry::Present),
                CondSpec::CurrentRev(idx) => {
                    let rev = model
                        .get(TABLES[self.table_idx], KEYS[idx])
                        .map_or_else(|| nz64(1), |entry| entry.revision);
                    (idx, ExpectedEntry::Revision(rev))
                }
                CondSpec::StaleRev(idx, raw) => {
                    let rev = nz64(raw.max(1));
                    (idx, ExpectedEntry::Revision(rev))
                }
                CondSpec::AbsentOrExpired(idx, tick_idx) => (
                    idx,
                    ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(TICKS[tick_idx])),
                ),
            };
            if used_cond_keys.insert(key_idx) {
                builder.expect(tk(KEYS[key_idx]), expected);
            }
        }
        for mutation in &self.muts {
            match mutation {
                MutSpec::Put {
                    key_idx,
                    val,
                    expiry_idx,
                } => {
                    builder.put(
                        tk(KEYS[*key_idx]),
                        Bytes::copy_from_slice(val),
                        expiry_idx.map(|t_idx| ExpiryTick::from_raw(TICKS[t_idx])),
                    );
                }
                MutSpec::Delete(key_idx) => {
                    builder.delete(tk(KEYS[*key_idx]));
                }
                MutSpec::DeleteRange(range_spec) => {
                    builder.delete_range(range_spec.to_table_range());
                }
            }
        }
        (table, assert_ok(builder.build(), "build generated batch"))
    }
}

#[derive(Clone, Debug)]
enum Op {
    Get {
        table_idx: usize,
        key_idx: usize,
    },
    Scan {
        table_idx: usize,
        range: RangeSpec,
        limit: usize,
    },
    ScanExpired {
        table_idx: usize,
        as_of_idx: usize,
        after: Option<(usize, usize)>,
        limit: usize,
    },
    CommitSingle(BatchSpec),
    CommitMulti(Vec<BatchSpec>),
    CrashReopen {
        graceful_close: bool,
    },
}

fn arb_range_spec() -> impl Strategy<Value = RangeSpec> {
    prop_oneof![
        Just(RangeSpec::All),
        (0..KEYS.len()).prop_map(RangeSpec::Prefix),
        prop_oneof![
            Just(b"".to_vec()),
            Just(b"a".to_vec()),
            Just(b"a\xff".to_vec()),
            Just(b"\x00\xff".to_vec()),
            Just(b"\xff".to_vec()),
            Just(b"\xff\xff".to_vec()),
        ]
        .prop_map(RangeSpec::PrefixRaw),
        (
            prop::option::of((any::<bool>(), 0..KEYS.len())),
            prop::option::of((any::<bool>(), 0..KEYS.len())),
        )
            .prop_map(|(start, end)| RangeSpec::Bounds { start, end }),
    ]
}

fn arb_cond_spec() -> impl Strategy<Value = CondSpec> {
    prop_oneof![
        (0..KEYS.len()).prop_map(CondSpec::Absent),
        (0..KEYS.len()).prop_map(CondSpec::Present),
        (0..KEYS.len()).prop_map(CondSpec::CurrentRev),
        (0..KEYS.len(), 1_u64..15_u64).prop_map(|(idx, rev)| CondSpec::StaleRev(idx, rev)),
        (0..KEYS.len(), 0..TICKS.len())
            .prop_map(|(idx, tick_idx)| CondSpec::AbsentOrExpired(idx, tick_idx)),
    ]
}

fn arb_mut_spec() -> impl Strategy<Value = MutSpec> {
    prop_oneof![
        3 => (
            0..KEYS.len(),
            prop::collection::vec(any::<u8>(), 0..16),
            prop::option::of(0..TICKS.len()),
        ).prop_map(|(key_idx, val, expiry_idx)| MutSpec::Put { key_idx, val, expiry_idx }),
        2 => (0..KEYS.len()).prop_map(MutSpec::Delete),
        1 => arb_range_spec().prop_map(MutSpec::DeleteRange),
    ]
}

fn arb_batch_spec() -> impl Strategy<Value = BatchSpec> {
    (
        0..TABLES.len(),
        prop::collection::vec(arb_cond_spec(), 0..=3),
        prop::collection::vec(arb_mut_spec(), 0..=4),
    )
        .prop_map(|(table_idx, conds, muts)| BatchSpec {
            table_idx,
            conds,
            muts,
        })
}

fn arb_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        2 => (0..TABLES.len(), 0..KEYS.len())
            .prop_map(|(table_idx, key_idx)| Op::Get { table_idx, key_idx }),
        2 => (0..TABLES.len(), arb_range_spec(), 1_usize..=5_usize)
            .prop_map(|(table_idx, range, limit)| Op::Scan { table_idx, range, limit }),
        2 => (
            0..TABLES.len(),
            0..TICKS.len(),
            prop::option::of((0..TICKS.len(), 0..KEYS.len())),
            1_usize..=4_usize,
        )
            .prop_map(|(table_idx, as_of_idx, after, limit)| Op::ScanExpired {
                table_idx,
                as_of_idx,
                after,
                limit,
            }),
        5 => arb_batch_spec().prop_map(Op::CommitSingle),
        3 => prop::collection::vec(arb_batch_spec(), 0..=4).prop_map(Op::CommitMulti),
        1 => any::<bool>().prop_map(|graceful_close| Op::CrashReopen { graceful_close }),
    ]
}

#[test]
fn proptest_fjall_multi_table_reference_model_with_crash_reopen() {
    let runtime = assert_ok(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build(),
        "build tokio runtime",
    );
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases: 64,
        ..ProptestConfig::default()
    });
    let strategy = prop::collection::vec(arb_op(), 12..30);
    assert_ok(
        runner.run(&strategy, |ops| {
            runtime.block_on(async {
                let dir = assert_ok(TempDir::new(), "tempdir");
                let mut store =
                    open_fjall(dir.path(), Durability::SyncData, StateTableMemory::churn());
                let mut model = RefModel::default();
                for op in ops {
                    match op {
                        Op::Get { table_idx, key_idx } => {
                            let actual = assert_ok(
                                store
                                    .get_entry(&sk(TABLES[table_idx]), &tk(KEYS[key_idx]))
                                    .await,
                                "get_entry",
                            );
                            let expected = model.get(TABLES[table_idx], KEYS[key_idx]);
                            assert_eq!(actual, expected, "get_entry mismatch");
                        }
                        Op::Scan {
                            table_idx,
                            range,
                            limit,
                        } => {
                            let tr = range.to_table_range();
                            let actual =
                                scan_all_entries(&store, &sk(TABLES[table_idx]), &tr, lim(limit))
                                    .await;
                            let expected = model.scan(TABLES[table_idx], &tr);
                            assert_eq!(actual, expected, "scan_entries mismatch");
                        }
                        Op::ScanExpired {
                            table_idx,
                            as_of_idx,
                            after,
                            limit,
                        } => {
                            let as_of = ExpiryTick::from_raw(TICKS[as_of_idx]);
                            let cursor = after.map(|(tick_idx, key_idx)| ExpiredCursor {
                                expires_at: ExpiryTick::from_raw(TICKS[tick_idx]),
                                key: tk(KEYS[key_idx]),
                            });
                            let actual = scan_all_expired(
                                &store,
                                &sk(TABLES[table_idx]),
                                as_of,
                                cursor.as_ref(),
                                lim(limit),
                            )
                            .await;
                            let expected =
                                model.scan_expired(TABLES[table_idx], as_of, cursor.as_ref());
                            assert_eq!(actual, expected, "scan_expired_entries mismatch");
                        }
                        Op::CommitSingle(spec) => {
                            let (table, batch) = spec.build(&model);
                            model.apply_and_verify_single(&store, &table, &batch).await;
                        }
                        Op::CommitMulti(specs) => {
                            let built: Vec<(StreamKey, TableBatch)> =
                                specs.iter().map(|spec| spec.build(&model)).collect();
                            model.apply_and_verify_multi(&store, &built).await;
                        }
                        Op::CrashReopen { graceful_close } => {
                            if graceful_close {
                                assert_ok(store.close().await, "close FjallStore");
                            } else {
                                drop(store);
                            }
                            store = open_fjall(
                                dir.path(),
                                Durability::SyncData,
                                StateTableMemory::churn(),
                            );
                            model.audit_all_tables(&store, &TABLES).await;
                        }
                    }
                }
                // Mandatory final ungraceful drop + reopen audit
                drop(store);
                let reopened = open_fjall(
                    dir.path(),
                    Durability::SyncData,
                    StateTableMemory::standard(),
                );
                model.audit_all_tables(&reopened, &TABLES).await;
                assert_ok(reopened.close().await, "final close");
            });
            Ok(())
        }),
        "proptest_fjall_multi_table_reference_model_with_crash_reopen",
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// L2 Fjall Secondary-Index Corruption & Crash-Reopen Hunt
// ═══════════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn fjall_secondary_index_orphan_and_crash_reopen_hunt() {
    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(dir.path(), Durability::SyncAll, StateTableMemory::churn());
    let table = sk(b"l2_expiry_orphans");

    // 1. Cross-batch overwrite chain: Some(100) -> Some(500) -> None
    let mut step1 = TableBatch::builder();
    step1.put(
        tk(b"k_chain"),
        Bytes::from_static(b"v1"),
        Some(ExpiryTick::from_raw(100)),
    );
    step1.put(
        tk(b"k_del"),
        Bytes::from_static(b"d1"),
        Some(ExpiryTick::from_raw(150)),
    );
    step1.put(
        tk(b"k_same_tick"),
        Bytes::from_static(b"s1"),
        Some(ExpiryTick::from_raw(200)),
    );
    for idx in 0_u8..30 {
        let k = [b'r', idx];
        step1.put(
            tk(&k),
            Bytes::from_static(b"rng"),
            Some(ExpiryTick::from_raw(100 + u64::from(idx))),
        );
    }
    assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(step1.build(), "step1"))
            .await,
        "commit step1",
    );

    // Overwrite k_chain to Some(500)
    let mut step2 = TableBatch::builder();
    step2.put(
        tk(b"k_chain"),
        Bytes::from_static(b"v2"),
        Some(ExpiryTick::from_raw(500)),
    );
    assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(step2.build(), "step2"))
            .await,
        "commit step2",
    );
    // Must have ZERO entry for k_chain at tick 100
    let before_500 =
        scan_all_expired(&store, &table, ExpiryTick::from_raw(499), None, lim(100)).await;
    assert!(
        !before_500.iter().any(|entry| entry.key == tk(b"k_chain")),
        "phantom stale expiry index entry left for k_chain at tick 100"
    );

    // Overwrite k_chain to None, delete k_del, overwrite k_same_tick at SAME tick 200 with new value
    let mut step3 = TableBatch::builder();
    step3.put(tk(b"k_chain"), Bytes::from_static(b"v3"), None);
    step3.delete(tk(b"k_del"));
    step3.put(
        tk(b"k_same_tick"),
        Bytes::from_static(b"s2_updated"),
        Some(ExpiryTick::from_raw(200)),
    );
    // DeleteRange over r[5..=24]
    let subrange = assert_ok(
        TableRange::new(
            Bound::Included(tk(&[b'r', 5])),
            Bound::Included(tk(&[b'r', 24])),
        ),
        "subrange",
    );
    step3.delete_range(subrange);
    let c3 = assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(step3.build(), "step3"))
            .await,
        "commit step3",
    );
    assert_eq!(c3.deleted_entries, 21); // k_del + 20 keys in r[5..=24]

    // 2. Within-single-batch secondary-index traps:
    //    - Put(Some(10)) -> Put(Some(900))
    //    - Put(Some(10)) -> Put(None)
    //    - Put(Some(10)) -> Delete
    //    - Put(Some(10)) -> DeleteRange(prefix)
    //    - Existing r[0](Some(100)) -> DeleteRange(point r[0]) -> Put(r[0], Some(777))
    //    - Existing r[1](Some(101)) -> DeleteRange(point r[1]) -> Put(r[1], None)
    let mut step4 = TableBatch::builder();
    step4.put(
        tk(b"ib_change"),
        Bytes::from_static(b"a"),
        Some(ExpiryTick::from_raw(10)),
    );
    step4.put(
        tk(b"ib_change"),
        Bytes::from_static(b"b"),
        Some(ExpiryTick::from_raw(900)),
    );

    step4.put(
        tk(b"ib_clear"),
        Bytes::from_static(b"a"),
        Some(ExpiryTick::from_raw(10)),
    );
    step4.put(tk(b"ib_clear"), Bytes::from_static(b"b"), None);

    step4.put(
        tk(b"ib_del"),
        Bytes::from_static(b"a"),
        Some(ExpiryTick::from_raw(10)),
    );
    step4.delete(tk(b"ib_del"));

    step4.put(
        tk(b"ib_rng_1"),
        Bytes::from_static(b"a"),
        Some(ExpiryTick::from_raw(10)),
    );
    step4.delete_range(assert_ok(TableRange::prefix(b"ib_rng_"), "ib_rng_"));

    step4.delete_range(assert_ok(
        TableRange::new(
            Bound::Included(tk(&[b'r', 0])),
            Bound::Included(tk(&[b'r', 0])),
        ),
        "point r0",
    ));
    step4.put(
        tk(&[b'r', 0]),
        Bytes::from_static(b"r0_new"),
        Some(ExpiryTick::from_raw(777)),
    );

    step4.delete_range(assert_ok(
        TableRange::new(
            Bound::Included(tk(&[b'r', 1])),
            Bound::Included(tk(&[b'r', 1])),
        ),
        "point r1",
    ));
    step4.put(tk(&[b'r', 1]), Bytes::from_static(b"r1_live"), None);

    let c4 = assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(step4.build(), "step4"))
            .await,
        "commit step4",
    );
    assert_eq!(c4.deleted_entries, 4); // ib_del + ib_rng_1 + r0 + r1
    let Some(last_rev_before_crash) = c4.last_revision else {
        unreachable!("step4 had puts");
    };

    // Drop without flush (crash simulation) and reopen from disk!
    drop(store);
    let reopened = open_fjall(
        dir.path(),
        Durability::SyncAll,
        StateTableMemory::standard(),
    );

    let expired =
        scan_all_expired(&reopened, &table, ExpiryTick::from_raw(1000), None, lim(5)).await;
    // Expected survivors with expiries:
    // r[2..=4] (ticks 102, 103, 104), r[25..=29] (ticks 125..=129),
    // k_same_tick (tick 200, val "s2_updated"), r[0] (tick 777), ib_change (tick 900)
    let expected_pairs: Vec<(Vec<u8>, u64)> = vec![
        (vec![b'r', 2], 102),
        (vec![b'r', 3], 103),
        (vec![b'r', 4], 104),
        (vec![b'r', 25], 125),
        (vec![b'r', 26], 126),
        (vec![b'r', 27], 127),
        (vec![b'r', 28], 128),
        (vec![b'r', 29], 129),
        (b"k_same_tick".to_vec(), 200),
        (vec![b'r', 0], 777),
        (b"ib_change".to_vec(), 900),
    ];
    let actual_pairs: Vec<(Vec<u8>, u64)> = expired
        .iter()
        .map(|entry| {
            let Some(tick) = entry.expires_at else {
                unreachable!("expired row must have expires_at");
            };
            (entry.key.as_bytes().to_vec(), tick.as_raw())
        })
        .collect();
    assert_eq!(
        actual_pairs, expected_pairs,
        "phantom stale or missing secondary-index entries after crash-reopen!"
    );

    // Check k_same_tick value/revision matches main entry (no stale copy in index)
    let Some(same_tick_exp) = expired.iter().find(|entry| entry.key == tk(b"k_same_tick")) else {
        unreachable!("k_same_tick missing from expired");
    };
    assert_eq!(same_tick_exp.value.as_ref(), b"s2_updated");
    assert_eq!(
        assert_ok(
            reopened.get_entry(&table, &tk(b"k_same_tick")).await,
            "get same tick"
        ),
        Some(same_tick_exp.clone())
    );

    // Delete EVERY row, drop & reopen, verify scan_expired_entries is empty AND revision never resets!
    let mut wipe = TableBatch::builder();
    wipe.delete_range(TableRange::all());
    assert_ok(
        reopened
            .commit_table_batch(&table, &assert_ok(wipe.build(), "wipe"))
            .await,
        "wipe table",
    );
    drop(reopened);

    let reopened2 = open_fjall(dir.path(), Durability::SyncAll, StateTableMemory::compact());
    assert!(
        scan_all_expired(
            &reopened2,
            &table,
            ExpiryTick::from_raw(u64::MAX),
            None,
            lim(10)
        )
        .await
        .is_empty(),
        "stale expiry entries remained after DeleteRange(all) + reopen"
    );

    let mut post_wipe_put = TableBatch::builder();
    post_wipe_put.put(tk(b"after_wipe"), Bytes::from_static(b"ok"), None);
    let post_committed = assert_ok(
        reopened2
            .commit_table_batch(&table, &assert_ok(post_wipe_put.build(), "post_wipe_put"))
            .await,
        "commit after wipe+reopen",
    );
    let Some(rev_after_restart) = post_committed.last_revision else {
        unreachable!("put must assign revision");
    };
    assert!(
        rev_after_restart > last_rev_before_crash,
        "revision counter regressed after wipe + crash-reopen: {rev_after_restart} <= {last_rev_before_crash}"
    );
    assert_ok(reopened2.close().await, "close reopened2");
}

// ═══════════════════════════════════════════════════════════════════════════
// Deterministic Contract & Edge-Case Tests on Fjall
// ═══════════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn fjall_table_id_key_limit_range_and_batch_builder_boundaries() {
    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(
        dir.path(),
        Durability::SyncData,
        StateTableMemory::standard(),
    );
    let empty_table = sk(b"");
    let max_table = sk(&vec![b't'; MAX_TABLE_ID_LEN]);
    let too_long_table = sk(&vec![b't'; MAX_TABLE_ID_LEN + 1]);
    let max_key = tk(&vec![0xAB; MAX_TABLE_KEY_LEN]);
    let empty_batch = assert_ok(TableBatch::builder().build(), "empty batch");

    assert_eq!(TableKey::try_from_slice(b""), Err(TableKeyError::Empty));
    assert_eq!(
        ScanLimit::new(MAX_TABLE_SCAN_LIMIT + 1),
        Err(ScanLimitError::TooLarge {
            requested: MAX_TABLE_SCAN_LIMIT + 1
        })
    );
    assert_eq!(
        TableRange::new(Bound::Included(tk(b"b")), Bound::Included(tk(b"a"))),
        Err(TableRangeError)
    );
    assert_eq!(
        TableBatch::builder()
            .expect(tk(b"k"), ExpectedEntry::Absent)
            .expect(tk(b"k"), ExpectedEntry::Present)
            .clone()
            .build(),
        Err(TableBatchBuildError::DuplicateConditionKey { key: tk(b"k") })
    );

    // Max 512 conditions + 512 mutations on Fjall
    let mut max_batch = TableBatch::builder();
    for idx in 0..MAX_TABLE_BATCH_CONDITIONS {
        max_batch.expect(tk(&idx.to_be_bytes()), ExpectedEntry::Absent);
    }
    for idx in 0..MAX_TABLE_BATCH_MUTATIONS {
        max_batch.put(
            tk(&idx.to_be_bytes()),
            Bytes::from_static(b"v"),
            Some(ExpiryTick::from_raw(u64::try_from(idx).unwrap_or(0))),
        );
    }
    assert_ok(
        store
            .commit_table_batch(&max_table, &assert_ok(max_batch.build(), "max 512/512"))
            .await,
        "commit 512 conds + 512 muts on Fjall",
    );

    // Invalid table IDs rejected on ALL 5 StateTableStore methods
    for (bad_table, expected_err) in [
        (&empty_table, TableIdError::Empty),
        (
            &too_long_table,
            TableIdError::TooLong {
                actual: MAX_TABLE_ID_LEN + 1,
            },
        ),
    ] {
        assert!(matches!(
            store.get_entry(bad_table, &max_key).await,
            Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected_err
        ));
        assert!(matches!(
            store.scan_entries(bad_table, &TableRange::all(), lim(10)).await,
            Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected_err
        ));
        assert!(matches!(
            store
                .scan_expired_entries(bad_table, ExpiryTick::from_raw(10), None, lim(10))
                .await,
            Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected_err
        ));
        assert!(matches!(
            store.commit_table_batch(bad_table, &empty_batch).await,
            Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected_err
        ));
        assert!(matches!(
            store
                .commit_table_batches(&[ScopedTableBatch {
                    table: bad_table,
                    batch: &empty_batch,
                }])
                .await,
            Err(TableBatchesError::TableRejected {
                table,
                rejection: TableRejection::InvalidTableId(err),
            }) if table == *bad_table && err == expected_err
        ));
    }

    // Exact MAX_TABLE_ID_LEN (4096) + MAX_TABLE_KEY_LEN (1024) on Fjall across all 5 methods!
    let mut put_max = TableBatch::builder();
    put_max.put(
        max_key.clone(),
        Bytes::from_static(b"max_payload"),
        Some(ExpiryTick::from_raw(77)),
    );
    assert_ok(
        store
            .commit_table_batch(&max_table, &assert_ok(put_max.build(), "put_max"))
            .await,
        "commit max table (4096) + max key (1024)",
    );
    assert!(assert_ok(store.get_entry(&max_table, &max_key).await, "get max").is_some());
    let exp_max = scan_all_expired(
        &store,
        &max_table,
        ExpiryTick::from_raw(77),
        Some(&ExpiredCursor {
            expires_at: ExpiryTick::from_raw(76),
            key: tk(&vec![0xFF; MAX_TABLE_KEY_LEN]),
        }),
        lim(10),
    )
    .await;
    assert!(exp_max.iter().any(|entry| entry.key == max_key));
    assert_ok(store.close().await, "close");
}

#[tokio::test]
async fn fjall_binary_prefix_table_isolation_and_0xff_ranges() {
    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(
        dir.path(),
        Durability::SyncData,
        StateTableMemory::standard(),
    );
    let t_a = sk(b"a");
    let t_a_nul = sk(b"a\x00");
    let t_a_nul_b = sk(b"a\x00b");
    let t_alpha_b = sk(b"ab");
    let t_ff = sk(b"\xff");
    let t_ffff = sk(b"\xff\xff");

    for (tbl, key, val) in [
        (&t_a, b"b\x00c".as_slice(), b"from_a".as_slice()),
        (&t_a_nul, b"b\x00c", b"from_a0"),
        (&t_a_nul_b, b"c", b"from_a0b"),
        (&t_alpha_b, b"c", b"from_ab"),
        (&t_ff, b"\xff", b"from_ff"),
        (&t_ffff, b"\x00", b"from_ffff"),
    ] {
        let mut b = TableBatch::builder();
        b.put(
            tk(key),
            Bytes::copy_from_slice(val),
            Some(ExpiryTick::from_raw(10)),
        );
        assert_ok(
            store
                .commit_table_batch(tbl, &assert_ok(b.build(), "b"))
                .await,
            "seed",
        );
    }

    let mut del_a = TableBatch::builder();
    del_a.delete_range(TableRange::all());
    assert_ok(
        store
            .commit_table_batch(&t_a, &assert_ok(del_a.build(), "del_a"))
            .await,
        "delete all t_a",
    );
    assert_eq!(
        scan_all_entries(&store, &t_a, &TableRange::all(), lim(10)).await,
        Vec::new()
    );
    assert_eq!(
        scan_all_expired(&store, &t_a, ExpiryTick::from_raw(100), None, lim(10)).await,
        Vec::new()
    );

    for (tbl, key, expected_val) in [
        (&t_a_nul, b"b\x00c".as_slice(), b"from_a0".as_slice()),
        (&t_a_nul_b, b"c", b"from_a0b"),
        (&t_alpha_b, b"c", b"from_ab"),
        (&t_ff, b"\xff", b"from_ff"),
        (&t_ffff, b"\x00", b"from_ffff"),
    ] {
        let row = assert_ok(store.get_entry(tbl, &tk(key)).await, "check survivor");
        let Some(entry) = row else {
            unreachable!("table {tbl:?} lost row");
        };
        assert_eq!(entry.value.as_ref(), expected_val);
        let exp = scan_all_expired(&store, tbl, ExpiryTick::from_raw(100), None, lim(10)).await;
        assert_eq!(exp.len(), 1);
    }

    // Range precision with NUL neighbors & 0xFF prefixes
    let t_rng = sk(b"fjall_range_precision");
    let max_ff = vec![0xFF; MAX_TABLE_KEY_LEN];
    let mut seed = TableBatch::builder();
    for raw in [
        b"a".as_slice(),
        b"a\x00",
        b"a\x01",
        b"b",
        b"\x01\xfe",
        b"\x01\xff",
        b"\x01\xff\x00",
        b"\x01\xff\xff",
        b"\x02",
        b"\xff",
        b"\xff\x00",
        b"\xff\xff",
        max_ff.as_slice(),
    ] {
        seed.put(tk(raw), Bytes::from_static(b"x"), None);
    }
    assert_ok(
        store
            .commit_table_batch(&t_rng, &assert_ok(seed.build(), "seed"))
            .await,
        "seed range",
    );

    // Point range [Included(b"a"), Included(b"a")] must exclude b"a\x00"
    let point_a = assert_ok(
        TableRange::new(Bound::Included(tk(b"a")), Bound::Included(tk(b"a"))),
        "point_a",
    );
    let page_a = assert_ok(store.scan_entries(&t_rng, &point_a, lim(1)).await, "scan a");
    assert_eq!(page_a.entries.len(), 1);
    assert_eq!(page_a.entries[0].key, tk(b"a"));
    assert_eq!(page_a.next_after, None);

    // Point range on 0xFF and max_ff
    let point_ff = assert_ok(
        TableRange::new(Bound::Included(tk(b"\xff")), Bound::Included(tk(b"\xff"))),
        "point_ff",
    );
    let got_point_ff = scan_all_entries(&store, &t_rng, &point_ff, lim(1)).await;
    assert_eq!(got_point_ff.len(), 1);
    assert_eq!(got_point_ff[0].key, tk(b"\xff"));

    let point_max_ff = assert_ok(
        TableRange::new(Bound::Included(tk(&max_ff)), Bound::Included(tk(&max_ff))),
        "point_max_ff",
    );
    let got_max_ff = scan_all_entries(&store, &t_rng, &point_max_ff, lim(1)).await;
    assert_eq!(got_max_ff.len(), 1);
    assert_eq!(got_max_ff[0].key, tk(&max_ff));

    // Prefix 0x01 0xFF and 0xFF
    let p_01ff = assert_ok(TableRange::prefix(b"\x01\xff"), "p_01ff");
    let got_01ff: Vec<Vec<u8>> = scan_all_entries(&store, &t_rng, &p_01ff, lim(2))
        .await
        .into_iter()
        .map(|entry| entry.key.as_bytes().to_vec())
        .collect();
    assert_eq!(
        got_01ff,
        vec![
            b"\x01\xff".to_vec(),
            b"\x01\xff\x00".to_vec(),
            b"\x01\xff\xff".to_vec()
        ]
    );
    let exact_p_01ff = assert_ok(
        store.scan_entries(&t_rng, &p_01ff, lim(3)).await,
        "exact limit p_01ff",
    );
    assert_eq!(exact_p_01ff.entries.len(), 3);
    assert_eq!(exact_p_01ff.next_after, None);

    let p_ff = assert_ok(TableRange::prefix(b"\xff"), "p_ff");
    let got_ff: Vec<Vec<u8>> = scan_all_entries(&store, &t_rng, &p_ff, lim(2))
        .await
        .into_iter()
        .map(|entry| entry.key.as_bytes().to_vec())
        .collect();
    assert_eq!(
        got_ff,
        vec![
            b"\xff".to_vec(),
            b"\xff\x00".to_vec(),
            b"\xff\xff".to_vec(),
            max_ff,
        ]
    );
    assert_ok(store.close().await, "close");
}

#[tokio::test]
async fn fjall_scan_bytes_ceiling_and_entry_too_large() {
    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(
        dir.path(),
        Durability::SyncData,
        StateTableMemory::standard(),
    );
    let t1 = sk(b"fjall_big_1");
    let t2 = sk(b"fjall_big_2");
    let t3 = sk(b"fjall_big_3");

    let mut too_big = TableBatch::builder();
    too_big.put(
        tk(b"k"),
        Bytes::from(vec![0_u8; MAX_TABLE_SCAN_BYTES]),
        None,
    );
    assert!(matches!(
        store
            .commit_table_batch(&t1, &assert_ok(too_big.build(), "too_big"))
            .await,
        Err(TableError::Rejected(TableRejection::EntryTooLarge { actual, limit }))
            if actual == MAX_TABLE_SCAN_BYTES + 1 && limit == MAX_TABLE_SCAN_BYTES
    ));

    // Exact MAX_TABLE_SCAN_BYTES row commits and scans cleanly
    let mut exact_max = TableBatch::builder();
    exact_max.put(
        tk(b"m"),
        Bytes::from(vec![7_u8; MAX_TABLE_SCAN_BYTES - 1]),
        Some(ExpiryTick::from_raw(5)),
    );
    assert_ok(
        store
            .commit_table_batch(&t1, &assert_ok(exact_max.build(), "exact_max"))
            .await,
        "commit max-size row",
    );
    let page_one = assert_ok(
        store
            .scan_entries(&t1, &TableRange::all(), ScanLimit::MAX)
            .await,
        "scan single max-size row",
    );
    assert_eq!(page_one.entries.len(), 1);
    assert_eq!(page_one.next_after, None);

    // Two rows totaling MAX_TABLE_SCAN_BYTES + 1 split across 2 pages in BOTH scan_entries AND scan_expired_entries
    let half = MAX_TABLE_SCAN_BYTES / 2;
    let mut split = TableBatch::builder();
    split.put(
        tk(b"k1"),
        Bytes::from(vec![2_u8; half - 2]),
        Some(ExpiryTick::from_raw(10)),
    );
    split.put(
        tk(b"k2"),
        Bytes::from(vec![3_u8; half - 1]),
        Some(ExpiryTick::from_raw(10)),
    );
    assert_ok(
        store
            .commit_table_batch(&t2, &assert_ok(split.build(), "split"))
            .await,
        "commit split rows",
    );
    let sp1 = assert_ok(
        store
            .scan_entries(&t2, &TableRange::all(), ScanLimit::MAX)
            .await,
        "scan_entries split p1",
    );
    assert_eq!(sp1.entries.len(), 1);
    assert_eq!(sp1.next_after, Some(tk(b"k1")));

    let ep1 = assert_ok(
        store
            .scan_expired_entries(&t2, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
            .await,
        "scan_expired_entries split p1",
    );
    assert_eq!(ep1.entries.len(), 1);
    assert_eq!(
        ep1.next_after,
        Some(ExpiredCursor {
            expires_at: ExpiryTick::from_raw(10),
            key: tk(b"k1"),
        })
    );
    let ep2 = assert_ok(
        store
            .scan_expired_entries(
                &t2,
                ExpiryTick::from_raw(10),
                ep1.next_after.as_ref(),
                ScanLimit::MAX,
            )
            .await,
        "scan_expired_entries split p2",
    );
    assert_eq!(ep2.entries.len(), 1);
    assert_eq!(ep2.entries[0].key, tk(b"k2"));
    assert_eq!(ep2.next_after, None);

    // Two rows totaling EXACTLY MAX_TABLE_SCAN_BYTES fit in ONE page
    let mut exact_two = TableBatch::builder();
    exact_two.put(
        tk(b"k1"),
        Bytes::from(vec![4_u8; half - 2]),
        Some(ExpiryTick::from_raw(10)),
    );
    exact_two.put(
        tk(b"k2"),
        Bytes::from(vec![5_u8; half - 2]),
        Some(ExpiryTick::from_raw(10)),
    );
    assert_ok(
        store
            .commit_table_batch(&t3, &assert_ok(exact_two.build(), "exact_two"))
            .await,
        "commit exact two",
    );
    let ex_scan = assert_ok(
        store
            .scan_entries(&t3, &TableRange::all(), ScanLimit::MAX)
            .await,
        "scan exact two",
    );
    assert_eq!(ex_scan.entries.len(), 2);
    assert_eq!(ex_scan.next_after, None);
    let ex_exp = assert_ok(
        store
            .scan_expired_entries(&t3, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
            .await,
        "scan expired exact two",
    );
    assert_eq!(ex_exp.entries.len(), 2);
    assert_eq!(ex_exp.next_after, None);
    assert_ok(store.close().await, "close");
}

#[tokio::test]
async fn fjall_expiry_same_tick_ties_and_tombstone_churn_across_reopen() {
    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(dir.path(), Durability::SyncData, StateTableMemory::churn());
    let table = sk(b"fjall_expiry_ties");

    let mut b0 = TableBatch::builder();
    b0.put(
        tk(b"zero"),
        Bytes::from_static(b"0"),
        Some(ExpiryTick::from_raw(0)),
    );
    b0.put(
        tk(b"max"),
        Bytes::from_static(b"m"),
        Some(ExpiryTick::from_raw(u64::MAX)),
    );
    b0.put(tk(b"none"), Bytes::from_static(b"n"), None);
    b0.put(
        tk(b"live43"),
        Bytes::from_static(b"l"),
        Some(ExpiryTick::from_raw(43)),
    );
    for idx in 0_u32..300 {
        let key = format!("tie-{idx:04}");
        b0.put(
            tk(key.as_bytes()),
            Bytes::from(idx.to_be_bytes().to_vec()),
            Some(ExpiryTick::from_raw(42)),
        );
    }
    assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(b0.build(), "b0"))
            .await,
        "seed ties",
    );

    // Cursor with after.expires_at > as_of MUST return empty page without panic
    let beyond = assert_ok(
        store
            .scan_expired_entries(
                &table,
                ExpiryTick::from_raw(42),
                Some(&ExpiredCursor {
                    expires_at: ExpiryTick::from_raw(100),
                    key: tk(b"a"),
                }),
                lim(10),
            )
            .await,
        "after > as_of",
    );
    assert_eq!(beyond.entries, Vec::new());
    assert_eq!(beyond.next_after, None);

    // Exact boundary at as_of = 42, limit = 301 -> next_after == None
    let exact_page = assert_ok(
        store
            .scan_expired_entries(&table, ExpiryTick::from_raw(42), None, lim(301))
            .await,
        "exact limit 301",
    );
    assert_eq!(exact_page.entries.len(), 301);
    assert_eq!(exact_page.next_after, None);

    // Paginate with limit = 13 and check u64::MAX boundary
    let paged = scan_all_expired(&store, &table, ExpiryTick::from_raw(42), None, lim(13)).await;
    assert_eq!(paged.len(), 301);
    assert_eq!(paged[0].key, tk(b"zero"));

    let before_max = scan_all_expired(
        &store,
        &table,
        ExpiryTick::from_raw(u64::MAX - 1),
        None,
        lim(500),
    )
    .await;
    assert_eq!(before_max.len(), 302);
    let at_max = scan_all_expired(
        &store,
        &table,
        ExpiryTick::from_raw(u64::MAX),
        None,
        lim(500),
    )
    .await;
    assert_eq!(at_max.len(), 303);

    // Leading-edge tombstone churn + reopen
    let churn = sk(b"fjall_churn");
    let mut seed_churn = TableBatch::builder();
    for tick in 1_u64..=400 {
        let key = format!("k-{tick:04}");
        seed_churn.put(
            tk(key.as_bytes()),
            Bytes::from_static(b"v"),
            Some(ExpiryTick::from_raw(tick)),
        );
    }
    assert_ok(
        store
            .commit_table_batch(&churn, &assert_ok(seed_churn.build(), "seed churn"))
            .await,
        "commit churn",
    );
    for chunk_start in (1_u64..=350).step_by(50) {
        let mut del = TableBatch::builder();
        for tick in chunk_start..(chunk_start + 50) {
            let key = format!("k-{tick:04}");
            del.delete(tk(key.as_bytes()));
        }
        assert_ok(
            store
                .commit_table_batch(&churn, &assert_ok(del.build(), "del"))
                .await,
            "del chunk",
        );
    }
    drop(store);
    let reopened = open_fjall(dir.path(), Durability::SyncData, StateTableMemory::churn());
    let survivors =
        scan_all_expired(&reopened, &churn, ExpiryTick::from_raw(1000), None, lim(9)).await;
    assert_eq!(survivors.len(), 50);
    for (offset, entry) in survivors.iter().enumerate() {
        let tick = 351_u64 + u64::try_from(offset).unwrap_or(0);
        assert_eq!(entry.expires_at, Some(ExpiryTick::from_raw(tick)));
    }
    assert_ok(reopened.close().await, "close");
}

#[tokio::test]
async fn fjall_preconditions_multi_conflict_order_multi_table_and_atomic_projection() {
    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(
        dir.path(),
        Durability::SyncData,
        StateTableMemory::standard(),
    );
    let t1 = sk(b"f_t1");
    let t2 = sk(b"f_t2");
    let t3 = sk(b"f_t3");

    // Seed t1 with [z, a, m, b, c]
    let mut seed = TableBatch::builder();
    seed.put(
        tk(b"z"),
        Bytes::from_static(b"v"),
        Some(ExpiryTick::from_raw(10)),
    );
    seed.put(
        tk(b"a"),
        Bytes::from_static(b"v"),
        Some(ExpiryTick::from_raw(10)),
    );
    seed.put(tk(b"m"), Bytes::from_static(b"v"), None);
    seed.put(
        tk(b"b"),
        Bytes::from_static(b"v"),
        Some(ExpiryTick::from_raw(20)),
    );
    seed.put(
        tk(b"c"),
        Bytes::from_static(b"v"),
        Some(ExpiryTick::from_raw(10)),
    );
    assert_ok(
        store
            .commit_table_batch(&t1, &assert_ok(seed.build(), "seed"))
            .await,
        "seed t1",
    );

    let Some(entry_z) = assert_ok(store.get_entry(&t1, &tk(b"z")).await, "z") else {
        unreachable!("z");
    };
    let Some(entry_m) = assert_ok(store.get_entry(&t1, &tk(b"m")).await, "m") else {
        unreachable!("m");
    };
    let Some(entry_c) = assert_ok(store.get_entry(&t1, &tk(b"c")).await, "c") else {
        unreachable!("c");
    };

    // Non-mutating preconditions keep revisions unchanged
    let mut ro = TableBatch::builder();
    ro.expect(tk(b"z"), ExpectedEntry::Revision(entry_z.revision));
    ro.expect(
        tk(b"a"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(10)),
    );
    ro.expect(tk(b"k"), ExpectedEntry::Absent);
    let ro_out = assert_ok(
        store
            .commit_table_batch(&t1, &assert_ok(ro.build(), "ro"))
            .await,
        "non-mutating batch",
    );
    assert_eq!(ro_out.deleted_entries, 0);
    assert_eq!(ro_out.last_revision, None);
    assert_eq!(
        assert_ok(store.get_entry(&t1, &tk(b"z")).await, "z unchanged"),
        Some(entry_z.clone())
    );

    // Multi-failure declaration order: [z, m, k, c]
    let mut mf = TableBatch::builder();
    mf.expect(tk(b"z"), ExpectedEntry::Absent);
    mf.expect(
        tk(b"a"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(10)),
    );
    mf.expect(
        tk(b"m"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(u64::MAX)),
    );
    mf.expect(tk(b"b"), ExpectedEntry::Present);
    mf.expect(tk(b"k"), ExpectedEntry::Present);
    mf.expect(
        tk(b"c"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(9)),
    );
    let err = assert_err(
        store
            .commit_table_batch(&t1, &assert_ok(mf.build(), "mf"))
            .await,
        "multi conflict",
    );
    match err {
        TableError::Rejected(TableRejection::Conflict { first, rest }) => {
            let mut got = vec![first];
            got.extend(rest);
            assert_eq!(
                got,
                vec![
                    KeyConflict {
                        key: tk(b"z"),
                        expected: ExpectedEntry::Absent,
                        actual: Some(entry_z.revision),
                    },
                    KeyConflict {
                        key: tk(b"m"),
                        expected: ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(u64::MAX)),
                        actual: Some(entry_m.revision),
                    },
                    KeyConflict {
                        key: tk(b"k"),
                        expected: ExpectedEntry::Present,
                        actual: None,
                    },
                    KeyConflict {
                        key: tk(b"c"),
                        expected: ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(9)),
                        actual: Some(entry_c.revision),
                    },
                ]
            );
        }
        other => unreachable!("expected Conflict, got {other:?}"),
    }

    // Multi-table rollback atomicity across 3 tables + reopen check
    let mut s2 = TableBatch::builder();
    s2.put(
        tk(b"guard"),
        Bytes::from_static(b"orig"),
        Some(ExpiryTick::from_raw(15)),
    );
    assert_ok(
        store
            .commit_table_batch(&t2, &assert_ok(s2.build(), "s2"))
            .await,
        "seed t2",
    );

    let mut m1 = TableBatch::builder();
    m1.delete_range(TableRange::all());
    m1.put(
        tk(b"dirty1"),
        Bytes::from_static(b"x"),
        Some(ExpiryTick::from_raw(1)),
    );
    let mut m2 = TableBatch::builder();
    m2.expect(tk(b"guard"), ExpectedEntry::Absent);
    let mut m3 = TableBatch::builder();
    m3.put(
        tk(b"dirty3"),
        Bytes::from_static(b"z"),
        Some(ExpiryTick::from_raw(1)),
    );
    let (m1_b, m2_b, m3_b) = (
        assert_ok(m1.build(), "m1"),
        assert_ok(m2.build(), "m2"),
        assert_ok(m3.build(), "m3"),
    );
    assert!(matches!(
        store
            .commit_table_batches(&[
                ScopedTableBatch { table: &t1, batch: &m1_b },
                ScopedTableBatch { table: &t2, batch: &m2_b },
                ScopedTableBatch { table: &t3, batch: &m3_b },
            ])
            .await,
        Err(TableBatchesError::TableRejected {
            table,
            rejection: TableRejection::Conflict { .. }
        }) if table == t2
    ));

    // AtomicProjectionStore: seed initial checkpoint at schema 1 via Advance
    let cp_id = sk(b"fjall_proj");
    let cp_state0 = b"cp0".to_vec();
    let cp_rev0 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: GlobalSeq::INITIAL,
                    state: &cp_state0,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "seed initial fjall checkpoint",
    );

    let cp_state = b"cp1".to_vec();
    let adv_err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: Version::INITIAL,
                    state: &cp_state,
                    mode: CheckpointMode::Advance,
                },
                &[&t1],
                &[],
            )
            .await,
        "Advance with clear must reject",
    );
    assert!(matches!(
        adv_err,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::InvalidRebuild)
    ));

    let mut rebuild_t1 = TableBatch::builder();
    rebuild_t1.expect(tk(b"z"), ExpectedEntry::Absent);
    rebuild_t1.put(
        tk(b"fresh"),
        Bytes::from_static(b"ok"),
        Some(ExpiryTick::from_raw(88)),
    );
    let rebuild_t1_b = assert_ok(rebuild_t1.build(), "rebuild_t1");
    let cp_rev1 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev0),
                    schema_version: nz32(2),
                    position: GlobalSeq::INITIAL,
                    state: &cp_state,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1],
                &[ScopedTableBatch {
                    table: &t1,
                    batch: &rebuild_t1_b,
                }],
            )
            .await,
        "Rebuild clearing t1",
    );

    // Table conflict inside Rebuild (schema 2 -> 3) must NOT clear t1 or move checkpoint
    let cp_state2 = b"cp2".to_vec();
    let rb_err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev1),
                    schema_version: nz32(3),
                    position: GlobalSeq::INITIAL,
                    state: &cp_state2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1],
                &[ScopedTableBatch {
                    table: &t2,
                    batch: &m2_b,
                }],
            )
            .await,
        "Rebuild with table conflict must roll back",
    );
    assert!(matches!(
        rb_err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected { .. })
    ));

    // Duplicate clear table rejects with DuplicateTable
    let dup_clear = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev1),
                    schema_version: nz32(3),
                    position: GlobalSeq::INITIAL,
                    state: &cp_state2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1, &t1],
                &[],
            )
            .await,
        "duplicate table in tables_to_clear must reject",
    );
    assert!(matches!(
        dup_clear,
        AtomicCheckpointError::Tables(TableBatchesError::DuplicateTable { table }) if table == t1
    ));

    drop(store);
    let reopened = open_fjall(
        dir.path(),
        Durability::SyncData,
        StateTableMemory::standard(),
    );
    let t1_exp = scan_all_expired(&reopened, &t1, ExpiryTick::from_raw(1000), None, lim(20)).await;
    assert_eq!(
        t1_exp.len(),
        1,
        "old t1 expiries must be completely gone after Rebuild + reopen"
    );
    assert_eq!(t1_exp[0].key, tk(b"fresh"));
    assert_eq!(t1_exp[0].expires_at, Some(ExpiryTick::from_raw(88)));
    assert_eq!(
        scan_all_entries(&reopened, &t3, &TableRange::all(), lim(10)).await,
        Vec::new()
    );
    let hydrated = assert_ok(
        CheckpointStore::<Vec<u8>, GlobalSeq>::hydrate_checkpoint(&reopened, &cp_id, nz32(2)).await,
        "hydrate checkpoint",
    );
    assert_eq!(
        hydrated,
        CheckpointHydrated::Found {
            revision: cp_rev1,
            position: GlobalSeq::INITIAL,
            state: cp_state,
        }
    );
    assert_ok(reopened.close().await, "close");
}

#[derive(Debug)]
struct SyntheticStoreError(ErrorProvenance);

impl fmt::Display for SyntheticStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "synthetic({:?})", self.0)
    }
}

impl std::error::Error for SyntheticStoreError {}

impl StoreError for SyntheticStoreError {
    fn provenance(&self) -> ErrorProvenance {
        self.0
    }
}

#[test]
fn fjall_error_provenance_contract_verification() {
    assert!(matches!(
        TableError::from_store(SyntheticStoreError(ErrorProvenance::NotApplied)),
        TableError::NotApplied(_)
    ));
    assert!(matches!(
        TableError::from_store(SyntheticStoreError(ErrorProvenance::Store)),
        TableError::Store(_)
    ));
    assert!(matches!(
        TableBatchesError::from_store(SyntheticStoreError(ErrorProvenance::NotApplied)),
        TableBatchesError::NotApplied(_)
    ));
    assert!(matches!(
        TableBatchesError::from_store(SyntheticStoreError(ErrorProvenance::Store)),
        TableBatchesError::Store(_)
    ));
    assert!(matches!(
        AppendError::from_store(SyntheticStoreError(ErrorProvenance::NotApplied)),
        AppendError::NotApplied(_)
    ));
    assert!(matches!(
        AppendError::from_store(SyntheticStoreError(ErrorProvenance::Store)),
        AppendError::Store(_)
    ));

    // Inspect every constructible FjallError variant's StoreError::provenance()
    assert_eq!(
        FjallError::InvalidInput {
            stream_id: mnesis::ErrorId::from_display(&"s"),
            version: 1,
            reason: mnesis::ErrorId::from_display(&"bad"),
        }
        .provenance(),
        ErrorProvenance::Store
    );
    assert_eq!(
        FjallError::AllIndexDisabled.provenance(),
        ErrorProvenance::Store
    );
    assert_eq!(
        FjallError::UnmarkedDatabase.provenance(),
        ErrorProvenance::Store
    );
    assert_eq!(
        FjallError::InvalidManifest.provenance(),
        ErrorProvenance::Store
    );
    assert_eq!(
        FjallError::VersionOverflow.provenance(),
        ErrorProvenance::Store
    );
    assert_eq!(
        FjallError::GlobalSeqOverflow.provenance(),
        ErrorProvenance::Store
    );
}

#[tokio::test]
async fn fjall_round2_adversarial_edge_cases_and_concurrency() {
    use std::sync::Arc;

    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(dir.path(), Durability::SyncData, StateTableMemory::churn());
    let table = sk(b"fjall_edge_ops");

    // 1. Empty value Bytes::new() + Put(k1)+Put(k2)+Delete(k2) last_revision > k1.revision
    let mut b_rev = TableBatch::builder();
    b_rev.put(tk(b"k1"), Bytes::new(), Some(ExpiryTick::from_raw(0)));
    b_rev.put(
        tk(b"k2"),
        Bytes::from_static(b"ephemeral"),
        Some(ExpiryTick::from_raw(0)),
    );
    b_rev.delete(tk(b"k2"));
    let c_rev = assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(b_rev.build(), "b_rev"))
            .await,
        "commit Put(k1)+Put(k2)+Delete(k2)",
    );
    assert_eq!(c_rev.deleted_entries, 1);
    let Some(k1_entry) = assert_ok(store.get_entry(&table, &tk(b"k1")).await, "get k1") else {
        unreachable!("k1 with empty value must exist");
    };
    assert!(k1_entry.value.is_empty());
    let Some(batch_last_rev) = c_rev.last_revision else {
        unreachable!("batch with 2 puts must have last_revision");
    };
    assert!(
        batch_last_rev > k1_entry.revision,
        "last_revision ({batch_last_rev}) must reflect deleted k2's put, strictly greater than k1's revision ({})",
        k1_entry.revision
    );
    let exp_zero = scan_all_expired(&store, &table, ExpiryTick::from_raw(0), None, lim(10)).await;
    assert_eq!(exp_zero.len(), 1);
    assert_eq!(exp_zero[0].key, tk(b"k1"));
    assert!(exp_zero[0].value.is_empty());

    // 2. Extreme bounds: Excluded(max_ff)..Unbounded and Unbounded..Excluded(0x00)
    let max_ff = tk(&vec![0xFF; MAX_TABLE_KEY_LEN]);
    let after_max = assert_ok(
        TableRange::new(Bound::Excluded(max_ff), Bound::Unbounded),
        "after max_ff",
    );
    assert_eq!(
        scan_all_entries(&store, &table, &after_max, lim(10)).await,
        Vec::new()
    );
    let before_zero = assert_ok(
        TableRange::new(Bound::Unbounded, Bound::Excluded(tk(b"\x00"))),
        "before 0x00",
    );
    assert_eq!(
        scan_all_entries(&store, &table, &before_zero, lim(10)).await,
        Vec::new()
    );
    let mut extreme_del = TableBatch::builder();
    extreme_del.delete_range(after_max);
    extreme_del.delete_range(before_zero);
    let c_ext = assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(extreme_del.build(), "extreme_del"))
            .await,
        "extreme delete ranges",
    );
    assert_eq!(c_ext.deleted_entries, 0);
    assert_eq!(c_ext.last_revision, None);

    // 3. Partial DeleteRange bounds with expiries + reopen
    let t_bnd = sk(b"fjall_bound_del");
    let mut seed_bnd = TableBatch::builder();
    for raw in [b"a".as_slice(), b"a\x00", b"b", b"b\x00", b"c"] {
        seed_bnd.put(
            tk(raw),
            Bytes::from_static(b"v"),
            Some(ExpiryTick::from_raw(5)),
        );
    }
    assert_ok(
        store
            .commit_table_batch(&t_bnd, &assert_ok(seed_bnd.build(), "seed_bnd"))
            .await,
        "seed bound_del",
    );
    let mut del_mid = TableBatch::builder();
    del_mid.delete_range(assert_ok(
        TableRange::new(Bound::Excluded(tk(b"a")), Bound::Excluded(tk(b"b\x00"))),
        "del (a, b\\0)",
    ));
    let c_mid = assert_ok(
        store
            .commit_table_batch(&t_bnd, &assert_ok(del_mid.build(), "del_mid"))
            .await,
        "delete (a, b\\0)",
    );
    assert_eq!(c_mid.deleted_entries, 2);

    // 4. AtomicProjectionStore Rebuild: Present precondition on cleared table MUST fail & roll back clear + expiries!
    let cp_id = sk(b"fjall_cp_clear_precond");
    let st1 = b"s1".to_vec();
    let rev1 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: GlobalSeq::INITIAL,
                    state: &st1,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "init cp",
    );
    let mut expect_present = TableBatch::builder();
    expect_present.expect(tk(b"a"), ExpectedEntry::Present);
    let ep_b = assert_ok(expect_present.build(), "ep_b");
    let clear_fail = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: nz32(2),
                    position: GlobalSeq::INITIAL,
                    state: &st1,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t_bnd],
                &[ScopedTableBatch {
                    table: &t_bnd,
                    batch: &ep_b,
                }],
            )
            .await,
        "Present precondition on cleared table must fail",
    );
    assert!(matches!(
        clear_fail,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            table: rej_table,
            rejection: TableRejection::Conflict { first, rest },
        }) if rej_table == t_bnd && rest.is_empty() && first.actual.is_none()
    ));

    // Invalid table ID in tables_to_clear rejects without touching checkpoint
    let bad_clear = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: nz32(2),
                    position: GlobalSeq::INITIAL,
                    state: &st1,
                    mode: CheckpointMode::Rebuild,
                },
                &[&sk(b"")],
                &[],
            )
            .await,
        "empty table in tables_to_clear must reject",
    );
    assert!(matches!(
        bad_clear,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            rejection: TableRejection::InvalidTableId(TableIdError::Empty),
            ..
        })
    ));

    // Drop & reopen and verify t_bnd and its 3 expiries survived the rolled-back Rebuild!
    drop(store);
    let reopened = open_fjall(
        dir.path(),
        Durability::SyncData,
        StateTableMemory::standard(),
    );
    let rem_keys: Vec<Vec<u8>> = scan_all_entries(&reopened, &t_bnd, &TableRange::all(), lim(10))
        .await
        .into_iter()
        .map(|entry| entry.key.as_bytes().to_vec())
        .collect();
    assert_eq!(
        rem_keys,
        vec![b"a".to_vec(), b"b\x00".to_vec(), b"c".to_vec()]
    );
    assert_eq!(
        scan_all_expired(&reopened, &t_bnd, ExpiryTick::from_raw(10), None, lim(10))
            .await
            .len(),
        3
    );

    // 5. Concurrent multi-table CAS conservation test on Fjall (6 tasks x 15 transfers)
    let conc_store = Arc::new(reopened);
    assert_eq!(
        conc_store.point_lock_keys(),
        Some(std::num::NonZeroUsize::MAX)
    );
    let acct_a = sk(b"fjall_acct_a");
    let acct_b = sk(b"fjall_acct_b");
    let mut init_a = TableBatch::builder();
    init_a.put(
        tk(b"bal"),
        Bytes::from(1000_u64.to_be_bytes().to_vec()),
        None,
    );
    let mut init_b = TableBatch::builder();
    init_b.put(
        tk(b"bal"),
        Bytes::from(1000_u64.to_be_bytes().to_vec()),
        None,
    );
    let init_left = assert_ok(init_a.build(), "ia");
    let init_right = assert_ok(init_b.build(), "ib");
    assert_ok(
        conc_store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &acct_a,
                    batch: &init_left,
                },
                ScopedTableBatch {
                    table: &acct_b,
                    batch: &init_right,
                },
            ])
            .await,
        "init balances",
    );

    let mut handles = Vec::new();
    for worker in 0_u64..6 {
        let st = Arc::clone(&conc_store);
        let ta = acct_a.clone();
        let tb = acct_b.clone();
        handles.push(tokio::spawn(async move {
            let mut completed = 0_u64;
            while completed < 15 {
                let Some(ea) = assert_ok(st.get_entry(&ta, &tk(b"bal")).await, "read a") else {
                    unreachable!("a exists");
                };
                let Some(eb) = assert_ok(st.get_entry(&tb, &tk(b"bal")).await, "read b") else {
                    unreachable!("b exists");
                };
                let bal_a =
                    u64::from_be_bytes(assert_ok(<[u8; 8]>::try_from(ea.value.as_ref()), "u64 a"));
                let bal_b =
                    u64::from_be_bytes(assert_ok(<[u8; 8]>::try_from(eb.value.as_ref()), "u64 b"));
                let (na, nb) = if worker % 2 == 0 {
                    (bal_a - 1, bal_b + 1)
                } else {
                    (bal_a + 1, bal_b - 1)
                };
                let mut builder_a = TableBatch::builder();
                builder_a.expect(tk(b"bal"), ExpectedEntry::Revision(ea.revision));
                builder_a.put(tk(b"bal"), Bytes::from(na.to_be_bytes().to_vec()), None);
                let mut builder_b = TableBatch::builder();
                builder_b.expect(tk(b"bal"), ExpectedEntry::Revision(eb.revision));
                builder_b.put(tk(b"bal"), Bytes::from(nb.to_be_bytes().to_vec()), None);
                let batch_left = assert_ok(builder_a.build(), "ba");
                let batch_right = assert_ok(builder_b.build(), "bb");
                match st
                    .commit_table_batches(&[
                        ScopedTableBatch {
                            table: &ta,
                            batch: &batch_left,
                        },
                        ScopedTableBatch {
                            table: &tb,
                            batch: &batch_right,
                        },
                    ])
                    .await
                {
                    Ok(_) => completed += 1,
                    Err(TableBatchesError::TableRejected {
                        rejection: TableRejection::Conflict { .. },
                        ..
                    }) => {}
                    Err(other) => unreachable!("unexpected error in Fjall CAS loop: {other:?}"),
                }
            }
        }));
    }
    for handle in handles {
        assert_ok(handle.await, "join worker");
    }
    let Some(final_a) = assert_ok(conc_store.get_entry(&acct_a, &tk(b"bal")).await, "fa") else {
        unreachable!("fa");
    };
    let Some(final_b) = assert_ok(conc_store.get_entry(&acct_b, &tk(b"bal")).await, "fb") else {
        unreachable!("fb");
    };
    let va = u64::from_be_bytes(assert_ok(<[u8; 8]>::try_from(final_a.value.as_ref()), "va"));
    let vb = u64::from_be_bytes(assert_ok(<[u8; 8]>::try_from(final_b.value.as_ref()), "vb"));
    assert_eq!(va, 1000, "3 inc x 15 and 3 dec x 15 must net to 1000");
    assert_eq!(vb, 1000, "conservation invariant violated on Fjall");
}

/// `RED_WITNESS`: `ErrorProvenance::NotApplied` promises that repeating the exact
/// same call can succeed once a transient cause passes (`StoreAnswer::Repeat`).
/// Lasting caller-input bounds refusals (`FjallError::InvalidInput`,
/// `FjallError::InvalidKey`, `FjallError::StateTooLarge`) will fail forever if
/// repeated, so all three must uniformly report `ErrorProvenance::Store` (preventing
/// infinite projection/saga retry loops when an invalid key or oversized payload is offered).
#[tokio::test]
async fn red_witness_fjall_refused_input_provenance_is_lasting_store() {
    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(
        dir.path(),
        Durability::SyncData,
        StateTableMemory::standard(),
    );

    let empty_cp_id = sk(b"");
    let state = b"payload".to_vec();
    let cp_tables_err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &empty_cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: GlobalSeq::INITIAL,
                    state: &state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "empty checkpoint_id must fail",
    );
    let cp_err = assert_err(
        CheckpointStore::<Vec<u8>, GlobalSeq>::commit_checkpoint(
            &store,
            &empty_cp_id,
            CheckpointWrite {
                expected: None,
                schema_version: nz32(1),
                position: GlobalSeq::INITIAL,
                state: &state,
                mode: CheckpointMode::Advance,
            },
        )
        .await,
        "empty checkpoint_id in commit_checkpoint must fail",
    );
    assert_ok(store.close().await, "close");

    let invalid_input_prov = FjallError::InvalidInput {
        stream_id: mnesis::ErrorId::from_display(&"s"),
        version: 1,
        reason: mnesis::ErrorId::from_display(&"bad"),
    }
    .provenance();
    let invalid_key_prov = FjallError::InvalidKey { len: 0, max: 1024 }.provenance();
    let state_too_large_prov = FjallError::StateTooLarge {
        payload: 100,
        header: 8,
    }
    .provenance();

    assert!(
        matches!(
            cp_tables_err,
            AtomicCheckpointError::Tables(TableBatchesError::Store(FjallError::InvalidKey { .. }))
        ) && matches!(
            cp_err,
            mnesis_store::checkpoint::CheckpointError::Store(FjallError::InvalidKey { .. })
        ) && invalid_input_prov == ErrorProvenance::Store
            && invalid_key_prov == ErrorProvenance::Store
            && state_too_large_prov == ErrorProvenance::Store,
        "RED_WITNESS: Fjall lasting caller-input bounds violations must report ErrorProvenance::Store!\n\
         - commit_checkpoint_with_tables(empty_id) returned: {cp_tables_err:?}\n\
         - commit_checkpoint(empty_id) returned: {cp_err:?}\n\
         - InvalidInput.provenance() = {invalid_input_prov:?}\n\
         - InvalidKey.provenance() = {invalid_key_prov:?}\n\
         - StateTooLarge.provenance() = {state_too_large_prov:?}"
    );
}

#[tokio::test]
async fn loop2_fjall_provenance_and_rebuild_clear_absent_or_expired_crash_reopen() {
    use mnesis_store::{PendingBatch, RawEventStore, pending_envelope};

    let dir = assert_ok(TempDir::new(), "tempdir");
    let store = open_fjall(dir.path(), Durability::SyncAll, StateTableMemory::churn());

    // 1. End-to-end lasting caller-input provenance & exact key-ceiling checks
    let exact_max_stream_id = sk(&vec![b's'; mnesis_fjall::MAX_STREAM_ID_LEN]);
    assert!(
        exact_max_stream_id.as_bytes().len() >= 65_000,
        "MAX_STREAM_ID_LEN must remain MAX_KEY_LEN minus small fixed framing overhead"
    );
    let oversized_id = sk(&vec![b'x'; mnesis_fjall::MAX_STREAM_ID_LEN + 1]);
    let env = assert_ok(
        pending_envelope(Version::INITIAL)
            .event_type("Evt")
            .payload(b"p".as_slice())
            .build(),
        "pending_envelope",
    );
    assert_ok(
        store
            .append(&exact_max_stream_id, None, PendingBatch::of(&env))
            .await,
        "exact MAX_STREAM_ID_LEN append must succeed",
    );
    assert!(matches!(
        store.append(&sk(b""), None, PendingBatch::of(&env)).await,
        Err(AppendError::Store(FjallError::InvalidKey { len: 0, .. }))
    ));
    assert!(matches!(
        store
            .append(&oversized_id, None, PendingBatch::of(&env))
            .await,
        Err(AppendError::Store(FjallError::InvalidKey { .. }))
    ));
    let exact_max_cp_id = sk(&vec![b'c'; mnesis_fjall::MAX_KEY_LEN]);
    let oversized_cp_id = sk(&vec![b'x'; mnesis_fjall::MAX_KEY_LEN + 1]);
    let dummy_state = b"st".to_vec();
    assert_ok(
        store
            .commit_checkpoint_with_tables(
                &exact_max_cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: GlobalSeq::INITIAL,
                    state: &dummy_state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "exact MAX_KEY_LEN checkpoint must succeed",
    );
    assert!(matches!(
        store
            .commit_checkpoint_with_tables(
                &oversized_cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: GlobalSeq::INITIAL,
                    state: &dummy_state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        Err(AtomicCheckpointError::Tables(TableBatchesError::Store(
            FjallError::InvalidKey { .. },
        )))
    ));
    assert!(matches!(
        TableError::from_store(FjallError::InvalidInput {
            stream_id: mnesis::ErrorId::from_display(&"s"),
            version: 1,
            reason: mnesis::ErrorId::from_display(&"bad"),
        }),
        TableError::Store(FjallError::InvalidInput { .. })
    ));
    assert!(matches!(
        TableError::from_store(FjallError::StateTooLarge {
            payload: 100,
            header: 8,
        }),
        TableError::Store(FjallError::StateTooLarge { .. })
    ));

    // 2. Multi-table commit_checkpoint_with_tables Rebuild + tables_to_clear + AbsentOrExpired
    //    at exact boundaries (t-1 rollback vs t commit) with ungraceful drop + reopen verification!
    let t1 = sk(b"fjall_l2_rb_t1");
    let t2 = sk(b"fjall_l2_rb_t2");
    let cp_id = sk(b"fjall_l2_rb_cp");

    let mut seed_t1 = TableBatch::builder();
    seed_t1.put(tk(b"k_live"), Bytes::from_static(b"never"), None);
    seed_t1.put(
        tk(b"k_future"),
        Bytes::from_static(b"future"),
        Some(ExpiryTick::from_raw(50)),
    );
    seed_t1.put(
        tk(b"k_expired"),
        Bytes::from_static(b"past"),
        Some(ExpiryTick::from_raw(10)),
    );
    let mut seed_t2 = TableBatch::builder();
    seed_t2.put(
        tk(b"k_gate"),
        Bytes::from_static(b"orig_gate"),
        Some(ExpiryTick::from_raw(20)),
    );
    let seed_t1_b = assert_ok(seed_t1.build(), "seed_t1");
    let seed_t2_b = assert_ok(seed_t2.build(), "seed_t2");
    assert_ok(
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &t1,
                    batch: &seed_t1_b,
                },
                ScopedTableBatch {
                    table: &t2,
                    batch: &seed_t2_b,
                },
            ])
            .await,
        "seed fjall l2 rebuild tables",
    );
    let Some(gate_entry) = assert_ok(store.get_entry(&t2, &tk(b"k_gate")).await, "gate") else {
        unreachable!("k_gate must exist");
    };

    let cp_s1 = b"schema1".to_vec();
    let cp_rev1 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: GlobalSeq::INITIAL,
                    state: &cp_s1,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "seed schema 1 checkpoint",
    );

    let mut rb_t1 = TableBatch::builder();
    rb_t1.expect(
        tk(b"k_live"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(0)),
    );
    rb_t1.expect(
        tk(b"k_future"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(0)),
    );
    rb_t1.expect(tk(b"k_expired"), ExpectedEntry::Absent);
    rb_t1.put(
        tk(b"k_rebuilt"),
        Bytes::from_static(b"fresh"),
        Some(ExpiryTick::from_raw(99)),
    );
    let rb_t1_b = assert_ok(rb_t1.build(), "rb_t1");

    let mut rb_t2_fail = TableBatch::builder();
    rb_t2_fail.expect(
        tk(b"k_gate"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(19)),
    );
    rb_t2_fail.put(tk(b"k_gate"), Bytes::from_static(b"mutated"), None);
    let rb_t2_fail_b = assert_ok(rb_t2_fail.build(), "rb_t2_fail");

    let cp_s2 = b"schema2".to_vec();
    let fail_res = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev1),
                    schema_version: nz32(2),
                    position: GlobalSeq::INITIAL,
                    state: &cp_s2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1],
                &[
                    ScopedTableBatch {
                        table: &t1,
                        batch: &rb_t1_b,
                    },
                    ScopedTableBatch {
                        table: &t2,
                        batch: &rb_t2_fail_b,
                    },
                ],
            )
            .await,
        "AbsentOrExpired(19) must fail and roll back t1 clear",
    );
    assert!(matches!(
        fail_res,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            table,
            rejection: TableRejection::Conflict { first, rest },
        }) if table == t2
            && rest.is_empty()
            && first.key == tk(b"k_gate")
            && first.expected == ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(19))
            && first.actual == Some(gate_entry.revision)
    ));

    // Crash-reopen after rolled-back Rebuild: verify t1 rows + expiries & checkpoint are intact!
    drop(store);
    let reopened1 = open_fjall(dir.path(), Durability::SyncAll, StateTableMemory::churn());
    assert_eq!(
        scan_all_entries(&reopened1, &t1, &TableRange::all(), lim(10))
            .await
            .len(),
        3
    );
    assert_eq!(
        scan_all_expired(&reopened1, &t1, ExpiryTick::from_raw(100), None, lim(10))
            .await
            .len(),
        2
    );
    assert_eq!(
        assert_ok(
            CheckpointStore::<Vec<u8>, GlobalSeq>::hydrate_checkpoint(&reopened1, &cp_id, nz32(1))
                .await,
            "hydrate schema 1 after crash-reopen",
        ),
        CheckpointHydrated::Found {
            revision: cp_rev1,
            position: GlobalSeq::INITIAL,
            state: cp_s1,
        }
    );

    // Exact boundary AbsentOrExpired(20) succeeds; crash-reopen & verify zero stale expiries!
    let mut rb_t2_ok = TableBatch::builder();
    rb_t2_ok.expect(
        tk(b"k_gate"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(20)),
    );
    rb_t2_ok.put(tk(b"k_gate"), Bytes::from_static(b"updated_gate"), None);
    let rb_t2_ok_b = assert_ok(rb_t2_ok.build(), "rb_t2_ok");

    let cp_rev2 = assert_ok(
        reopened1
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev1),
                    schema_version: nz32(2),
                    position: GlobalSeq::INITIAL,
                    state: &cp_s2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1],
                &[
                    ScopedTableBatch {
                        table: &t1,
                        batch: &rb_t1_b,
                    },
                    ScopedTableBatch {
                        table: &t2,
                        batch: &rb_t2_ok_b,
                    },
                ],
            )
            .await,
        "AbsentOrExpired(20) rebuild must succeed",
    );
    assert!(cp_rev2 > cp_rev1);

    drop(reopened1);
    let reopened2 = open_fjall(
        dir.path(),
        Durability::SyncAll,
        StateTableMemory::standard(),
    );
    let t1_exp_after = scan_all_expired(
        &reopened2,
        &t1,
        ExpiryTick::from_raw(u64::MAX),
        None,
        lim(10),
    )
    .await;
    assert_eq!(t1_exp_after.len(), 1);
    assert_eq!(t1_exp_after[0].key, tk(b"k_rebuilt"));
    assert_eq!(t1_exp_after[0].expires_at, Some(ExpiryTick::from_raw(99)));
    assert_eq!(
        scan_all_expired(
            &reopened2,
            &t2,
            ExpiryTick::from_raw(u64::MAX),
            None,
            lim(10)
        )
        .await,
        Vec::new(),
        "t2 expiry must be cleared on disk after Put(..., None) + crash-reopen"
    );
    assert_ok(reopened2.close().await, "close reopened2");
}
