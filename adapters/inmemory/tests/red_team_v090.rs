//! Clean-room red-team adversarial verification suite for `mnesis-inmemory` v0.9.0
//! (`StateTableStore`, `AtomicProjectionStore`, and `ErrorProvenance` contracts).
#![allow(
    clippy::too_many_lines,
    clippy::significant_drop_tightening,
    reason = "integration red-team test suite prioritizes thoroughness and direct model assertions"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::ops::Bound;

use bytes::Bytes;
use mnesis::Version;
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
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

async fn scan_all_entries(
    store: &InMemoryStore,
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
    store: &InMemoryStore,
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

    /// Simulates one batch's mutations against a working table copy, returning
    /// expected `deleted_entries`, whether any `Put` occurred, and the final
    /// keys/values/expiries (with placeholder revisions that are filled in from
    /// the store after verifying strict monotonicity and uniqueness).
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
        store: &InMemoryStore,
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
        store: &InMemoryStore,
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
        store: &InMemoryStore,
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

        // Remove old rows for this table and replace with verified rows.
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

    async fn audit_all_tables(&self, store: &InMemoryStore, tables: &[&[u8]]) {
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
// Proptest Operation Generator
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
    ]
}

#[test]
fn proptest_inmemory_multi_table_reference_model() {
    let runtime = assert_ok(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build(),
        "build tokio runtime",
    );
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    });
    let strategy = prop::collection::vec(arb_op(), 20..50);
    assert_ok(
        runner.run(&strategy, |ops| {
            runtime.block_on(async {
                let store = InMemoryStore::new();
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
                    }
                }
                model.audit_all_tables(&store, &TABLES).await;
            });
            Ok(())
        }),
        "proptest_inmemory_multi_table_reference_model",
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// Deterministic Clean-Room Adversarial Tests
// ═══════════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn table_id_key_limit_range_and_batch_builder_boundaries() {
    let store = InMemoryStore::new();
    let empty_table = sk(b"");
    let max_table = sk(&vec![b't'; MAX_TABLE_ID_LEN]);
    let too_long_table = sk(&vec![b't'; MAX_TABLE_ID_LEN + 1]);
    let max_key = tk(&vec![0xAB; MAX_TABLE_KEY_LEN]);
    let empty_batch = assert_ok(TableBatch::builder().build(), "empty batch");

    // TableKey boundaries
    assert_eq!(TableKey::try_from_slice(b""), Err(TableKeyError::Empty));
    assert_eq!(
        TableKey::try_from_slice(&vec![0xFF; MAX_TABLE_KEY_LEN + 1]),
        Err(TableKeyError::TooLong {
            actual: MAX_TABLE_KEY_LEN + 1
        })
    );
    assert!(TableKey::try_from_slice(&vec![0xFF; MAX_TABLE_KEY_LEN]).is_ok());

    // ScanLimit boundaries
    assert_eq!(ScanLimit::new(0), Err(ScanLimitError::Zero));
    assert_eq!(
        ScanLimit::new(MAX_TABLE_SCAN_LIMIT + 1),
        Err(ScanLimitError::TooLarge {
            requested: MAX_TABLE_SCAN_LIMIT + 1
        })
    );
    assert_eq!(ScanLimit::new(MAX_TABLE_SCAN_LIMIT), Ok(ScanLimit::MAX));

    // TableRange invalid bounds
    assert_eq!(
        TableRange::new(Bound::Included(tk(b"b")), Bound::Included(tk(b"a"))),
        Err(TableRangeError)
    );
    assert_eq!(
        TableRange::new(Bound::Included(tk(b"a")), Bound::Excluded(tk(b"a"))),
        Err(TableRangeError)
    );
    assert_eq!(
        TableRange::new(Bound::Excluded(tk(b"a")), Bound::Included(tk(b"a"))),
        Err(TableRangeError)
    );
    assert_eq!(
        TableRange::new(Bound::Excluded(tk(b"a")), Bound::Excluded(tk(b"a"))),
        Err(TableRangeError)
    );
    assert!(TableRange::new(Bound::Included(tk(b"a")), Bound::Included(tk(b"a"))).is_ok());
    assert_eq!(
        TableRange::prefix(&vec![0x01; MAX_TABLE_KEY_LEN + 1]),
        Err(TableKeyError::TooLong {
            actual: MAX_TABLE_KEY_LEN + 1
        })
    );

    // TableBatchBuilder limits & duplicates
    let mut dup_builder = TableBatch::builder();
    dup_builder.expect(tk(b"k"), ExpectedEntry::Absent);
    dup_builder.expect(tk(b"k"), ExpectedEntry::Present);
    assert_eq!(
        dup_builder.build(),
        Err(TableBatchBuildError::DuplicateConditionKey { key: tk(b"k") })
    );

    let mut max_cond_builder = TableBatch::builder();
    for idx in 0..MAX_TABLE_BATCH_CONDITIONS {
        let bytes = idx.to_be_bytes();
        max_cond_builder.expect(tk(&bytes), ExpectedEntry::Absent);
    }
    assert_eq!(
        max_cond_builder.conditions_len(),
        MAX_TABLE_BATCH_CONDITIONS
    );
    let max_cond_batch = assert_ok(max_cond_builder.clone().build(), "512 conditions");
    assert_ok(
        store.commit_table_batch(&max_table, &max_cond_batch).await,
        "commit 512 conditions",
    );
    max_cond_builder.expect(tk(b"extra"), ExpectedEntry::Absent);
    assert_eq!(
        max_cond_builder.build(),
        Err(TableBatchBuildError::TooManyConditions {
            count: MAX_TABLE_BATCH_CONDITIONS + 1
        })
    );

    let mut max_mut_builder = TableBatch::builder();
    for idx in 0..MAX_TABLE_BATCH_MUTATIONS {
        let bytes = idx.to_be_bytes();
        max_mut_builder.put(tk(&bytes), Bytes::from_static(b"v"), None);
    }
    assert_eq!(max_mut_builder.mutations_len(), MAX_TABLE_BATCH_MUTATIONS);
    let max_mut_batch = assert_ok(max_mut_builder.clone().build(), "512 mutations");
    assert_ok(
        store.commit_table_batch(&max_table, &max_mut_batch).await,
        "commit 512 mutations",
    );
    max_mut_builder.delete(tk(b"extra"));
    assert_eq!(
        max_mut_builder.build(),
        Err(TableBatchBuildError::TooManyMutations {
            count: MAX_TABLE_BATCH_MUTATIONS + 1
        })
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

    // Exact MAX_TABLE_ID_LEN + MAX_TABLE_KEY_LEN succeeds across all 5 methods
    let mut put_max = TableBatch::builder();
    put_max.put(
        max_key.clone(),
        Bytes::from_static(b"payload"),
        Some(ExpiryTick::from_raw(77)),
    );
    let put_max_batch = assert_ok(put_max.build(), "put max key");
    assert_ok(
        store.commit_table_batch(&max_table, &put_max_batch).await,
        "commit max table + max key",
    );
    let got = assert_ok(store.get_entry(&max_table, &max_key).await, "get max");
    assert!(got.is_some());
    let exp_page = assert_ok(
        store
            .scan_expired_entries(&max_table, ExpiryTick::from_raw(77), None, lim(10))
            .await,
        "scan expired max table",
    );
    assert_eq!(exp_page.entries.len(), 1);
    assert_eq!(exp_page.entries[0].key, max_key);
}

#[tokio::test]
async fn binary_and_prefix_table_isolation_and_0xff_ranges() {
    let store = InMemoryStore::new();
    let t_a = sk(b"a");
    let t_a_nul = sk(b"a\x00");
    let t_a_nul_b = sk(b"a\x00b");
    let t_alpha_b = sk(b"ab");
    let t_ff = sk(b"\xff");
    let t_ffff = sk(b"\xff\xff");

    // Populate colliding table/key combinations
    for (tbl, key, val, exp) in [
        (&t_a, b"b\x00c".as_slice(), b"from_a".as_slice(), 10_u64),
        (&t_a_nul, b"b\x00c", b"from_a0", 10),
        (&t_a_nul_b, b"c", b"from_a0b", 10),
        (&t_alpha_b, b"c", b"from_ab", 10),
        (&t_ff, b"\xff", b"from_ff", 10),
        (&t_ffff, b"\x00", b"from_ffff", 10),
    ] {
        let mut b = TableBatch::builder();
        b.put(
            tk(key),
            Bytes::copy_from_slice(val),
            Some(ExpiryTick::from_raw(exp)),
        );
        assert_ok(
            store
                .commit_table_batch(tbl, &assert_ok(b.build(), "b"))
                .await,
            "seed table",
        );
    }

    // DeleteRange(all) on t_a must NOT affect t_a_nul, t_a_nul_b, t_alpha_b, t_ff, t_ffff
    let mut del_a = TableBatch::builder();
    del_a.delete_range(TableRange::all());
    let committed = assert_ok(
        store
            .commit_table_batch(&t_a, &assert_ok(del_a.build(), "del_a"))
            .await,
        "delete all t_a",
    );
    assert_eq!(committed.deleted_entries, 1);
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
            unreachable!("table {tbl:?} lost row during delete_range on t_a");
        };
        assert_eq!(entry.value.as_ref(), expected_val);
        let expired = scan_all_expired(&store, tbl, ExpiryTick::from_raw(100), None, lim(10)).await;
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].key, tk(key));
    }

    // Range precision: prefix 0xFF, point ranges with NUL suffix neighbors, exact-limit next_after
    let t_rng = sk(b"range_precision");
    let max_ff = vec![0xFF; MAX_TABLE_KEY_LEN];
    let raw_keys: Vec<&[u8]> = vec![
        b"a",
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
    ];
    let mut seed = TableBatch::builder();
    for raw in &raw_keys {
        seed.put(tk(raw), Bytes::from_static(b"x"), None);
    }
    assert_ok(
        store
            .commit_table_batch(&t_rng, &assert_ok(seed.build(), "seed range"))
            .await,
        "commit range keys",
    );

    // Point range [Included(b"a"), Included(b"a")] must exclude b"a\x00"
    let point_a = assert_ok(
        TableRange::new(Bound::Included(tk(b"a")), Bound::Included(tk(b"a"))),
        "point_a",
    );
    let page_a = assert_ok(store.scan_entries(&t_rng, &point_a, lim(1)).await, "scan a");
    assert_eq!(page_a.entries.len(), 1);
    assert_eq!(page_a.entries[0].key, tk(b"a"));
    assert_eq!(
        page_a.next_after, None,
        "exact-limit scan with keys outside range must return next_after = None"
    );

    // Point range on 0xFF must exclude 0xFF 0x00
    let point_ff = assert_ok(
        TableRange::new(Bound::Included(tk(b"\xff")), Bound::Included(tk(b"\xff"))),
        "point_ff",
    );
    let rows_ff = scan_all_entries(&store, &t_rng, &point_ff, lim(1)).await;
    assert_eq!(rows_ff.len(), 1);
    assert_eq!(rows_ff[0].key, tk(b"\xff"));

    // Point range on max-length all-0xFF key
    let point_max_ff = assert_ok(
        TableRange::new(Bound::Included(tk(&max_ff)), Bound::Included(tk(&max_ff))),
        "point_max_ff",
    );
    let rows_max_ff = scan_all_entries(&store, &t_rng, &point_max_ff, lim(1)).await;
    assert_eq!(rows_max_ff.len(), 1);
    assert_eq!(rows_max_ff[0].key, tk(&max_ff));

    // TableRange::prefix with trailing 0xFF bytes
    let p_01ff = assert_ok(TableRange::prefix(b"\x01\xff"), "prefix 01ff");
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

    let p_ff = assert_ok(TableRange::prefix(b"\xff"), "prefix ff");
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
            max_ff.clone(),
        ]
    );

    // Exact-limit scan at end of prefix range has next_after = None even though b"\x02" follows
    let exact_page = assert_ok(
        store.scan_entries(&t_rng, &p_01ff, lim(3)).await,
        "exact limit prefix scan",
    );
    assert_eq!(exact_page.entries.len(), 3);
    assert_eq!(exact_page.next_after, None);
}

#[tokio::test]
async fn scan_bytes_ceiling_and_entry_too_large() {
    let store = InMemoryStore::new();
    let t1 = sk(b"big_1");
    let t2 = sk(b"big_2");

    // Key (1 byte) + value (MAX_TABLE_SCAN_BYTES bytes) = MAX_TABLE_SCAN_BYTES + 1 -> EntryTooLarge
    let mut too_big = TableBatch::builder();
    too_big.put(
        tk(b"k"),
        Bytes::from(vec![0_u8; MAX_TABLE_SCAN_BYTES]),
        None,
    );
    let err = assert_err(
        store
            .commit_table_batch(&t1, &assert_ok(too_big.build(), "too_big"))
            .await,
        "expected EntryTooLarge",
    );
    assert!(matches!(
        err,
        TableError::Rejected(TableRejection::EntryTooLarge { actual, limit })
            if actual == MAX_TABLE_SCAN_BYTES + 1 && limit == MAX_TABLE_SCAN_BYTES
    ));

    // Rollback atomicity when valid Put precedes EntryTooLarge in same batch & in multi-table batch
    let mut partial = TableBatch::builder();
    partial.put(tk(b"good"), Bytes::from_static(b"ok"), None);
    partial.put(
        tk(b"bad"),
        Bytes::from(vec![0_u8; MAX_TABLE_SCAN_BYTES]),
        None,
    );
    assert!(matches!(
        store
            .commit_table_batch(&t1, &assert_ok(partial.build(), "partial"))
            .await,
        Err(TableError::Rejected(TableRejection::EntryTooLarge { .. }))
    ));
    assert_eq!(
        assert_ok(store.get_entry(&t1, &tk(b"good")).await, "g"),
        None
    );

    let mut b_ok = TableBatch::builder();
    b_ok.put(tk(b"good"), Bytes::from_static(b"ok"), None);
    let mut b_big = TableBatch::builder();
    b_big.put(
        tk(b"bad"),
        Bytes::from(vec![0_u8; MAX_TABLE_SCAN_BYTES]),
        None,
    );
    let b_ok_built = assert_ok(b_ok.build(), "b_ok");
    let b_big_built = assert_ok(b_big.build(), "b_big");
    assert!(matches!(
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &t1,
                    batch: &b_ok_built,
                },
                ScopedTableBatch {
                    table: &t2,
                    batch: &b_big_built,
                },
            ])
            .await,
        Err(TableBatchesError::TableRejected {
            table,
            rejection: TableRejection::EntryTooLarge { .. },
        }) if table == t2
    ));
    assert_eq!(
        assert_ok(store.get_entry(&t1, &tk(b"good")).await, "g"),
        None
    );

    // Exact ceiling row (key.len() + value.len() == MAX_TABLE_SCAN_BYTES) succeeds and returns in 1 page
    let mut exact_max = TableBatch::builder();
    exact_max.put(
        tk(b"m"),
        Bytes::from(vec![1_u8; MAX_TABLE_SCAN_BYTES - 1]),
        Some(ExpiryTick::from_raw(5)),
    );
    assert_ok(
        store
            .commit_table_batch(&t1, &assert_ok(exact_max.build(), "exact_max"))
            .await,
        "commit exact MAX_TABLE_SCAN_BYTES",
    );
    let page_one = assert_ok(
        store
            .scan_entries(&t1, &TableRange::all(), ScanLimit::MAX)
            .await,
        "scan single max-size row",
    );
    assert_eq!(page_one.entries.len(), 1);
    assert_eq!(page_one.next_after, None);

    // Two rows totaling MAX_TABLE_SCAN_BYTES + 1 must split into 2 pages in BOTH scan_entries AND scan_expired_entries!
    let half = MAX_TABLE_SCAN_BYTES / 2;
    let mut split_batch = TableBatch::builder();
    split_batch.put(
        tk(b"k1"),
        Bytes::from(vec![2_u8; half - 2]),
        Some(ExpiryTick::from_raw(10)),
    );
    split_batch.put(
        tk(b"k2"),
        Bytes::from(vec![3_u8; half - 1]),
        Some(ExpiryTick::from_raw(10)),
    );
    assert_ok(
        store
            .commit_table_batch(&t2, &assert_ok(split_batch.build(), "split"))
            .await,
        "commit 2 half+1 rows",
    );
    let scan_p1 = assert_ok(
        store
            .scan_entries(&t2, &TableRange::all(), ScanLimit::MAX)
            .await,
        "scan_entries byte cap p1",
    );
    assert_eq!(
        scan_p1.entries.len(),
        1,
        "must stop before exceeding MAX_TABLE_SCAN_BYTES"
    );
    assert_eq!(scan_p1.next_after, Some(tk(b"k1")));

    let exp_p1 = assert_ok(
        store
            .scan_expired_entries(&t2, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
            .await,
        "scan_expired_entries byte cap p1",
    );
    assert_eq!(
        exp_p1.entries.len(),
        1,
        "scan_expired_entries must also stop before exceeding MAX_TABLE_SCAN_BYTES"
    );
    assert_eq!(
        exp_p1.next_after,
        Some(ExpiredCursor {
            expires_at: ExpiryTick::from_raw(10),
            key: tk(b"k1"),
        })
    );
    let exp_p2 = assert_ok(
        store
            .scan_expired_entries(
                &t2,
                ExpiryTick::from_raw(10),
                exp_p1.next_after.as_ref(),
                ScanLimit::MAX,
            )
            .await,
        "scan_expired_entries byte cap p2",
    );
    assert_eq!(exp_p2.entries.len(), 1);
    assert_eq!(exp_p2.entries[0].key, tk(b"k2"));
    assert_eq!(exp_p2.next_after, None);

    // Two rows totaling EXACTLY MAX_TABLE_SCAN_BYTES must fit on ONE page!
    let t3 = sk(b"exact_two");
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
    let exact_scan = assert_ok(
        store
            .scan_entries(&t3, &TableRange::all(), ScanLimit::MAX)
            .await,
        "scan exact two",
    );
    assert_eq!(exact_scan.entries.len(), 2);
    assert_eq!(exact_scan.next_after, None);
    let exact_exp = assert_ok(
        store
            .scan_expired_entries(&t3, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
            .await,
        "scan expired exact two",
    );
    assert_eq!(exact_exp.entries.len(), 2);
    assert_eq!(exact_exp.next_after, None);
}

#[tokio::test]
async fn expiry_boundaries_same_tick_pagination_and_tombstone_churn() {
    let store = InMemoryStore::new();
    let table = sk(b"expiry_torture");

    // Boundary ticks: 0, 42 (300 keys!), 43 (live at 42), u64::MAX, None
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
    assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(b0.build(), "b0"))
            .await,
        "seed boundary ticks",
    );

    // 300 keys sharing expires_at = 42
    let mut b_ties = TableBatch::builder();
    for idx in 0_u32..300 {
        let key = format!("tie-{idx:04}");
        b_ties.put(
            tk(key.as_bytes()),
            Bytes::from(idx.to_be_bytes().to_vec()),
            Some(ExpiryTick::from_raw(42)),
        );
    }
    assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(b_ties.build(), "b_ties"))
            .await,
        "seed 300 ties",
    );

    // Exact boundary at as_of = 0: only "zero"
    let at_zero = scan_all_expired(&store, &table, ExpiryTick::from_raw(0), None, lim(1)).await;
    assert_eq!(at_zero.len(), 1);
    assert_eq!(at_zero[0].key, tk(b"zero"));

    // Exact boundary at as_of = 42 with exact limit = 301: next_after MUST be None even though live43 & max exist!
    let page_301 = assert_ok(
        store
            .scan_expired_entries(&table, ExpiryTick::from_raw(42), None, lim(301))
            .await,
        "exact limit 301",
    );
    assert_eq!(page_301.entries.len(), 301);
    assert_eq!(
        page_301.next_after, None,
        "must not set next_after when remaining rows have expires_at > as_of"
    );

    // Paginate those 301 rows with limit = 13 and verify exact (expires_at, key) order
    let paged = scan_all_expired(&store, &table, ExpiryTick::from_raw(42), None, lim(13)).await;
    assert_eq!(paged.len(), 301);
    assert_eq!(paged[0].key, tk(b"zero"));
    for (offset, entry) in paged.iter().skip(1).enumerate() {
        let expected_key = format!("tie-{offset:04}");
        assert_eq!(entry.key, tk(expected_key.as_bytes()));
        assert_eq!(entry.expires_at, Some(ExpiryTick::from_raw(42)));
    }

    // u64::MAX boundary: absent at u64::MAX - 1, present at u64::MAX
    let before_max = scan_all_expired(
        &store,
        &table,
        ExpiryTick::from_raw(u64::MAX - 1),
        None,
        lim(500),
    )
    .await;
    assert_eq!(before_max.len(), 302); // zero + 300 ties + live43
    let at_max = scan_all_expired(
        &store,
        &table,
        ExpiryTick::from_raw(u64::MAX),
        None,
        lim(500),
    )
    .await;
    assert_eq!(at_max.len(), 303); // + max
    assert_eq!(at_max.last().map(|entry| &entry.key), Some(&tk(b"max")));

    // Cursor with after.expires_at > as_of MUST return empty page cleanly (no panic!)
    let beyond_cursor = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(100),
        key: tk(b"a"),
    };
    let empty_beyond = assert_ok(
        store
            .scan_expired_entries(
                &table,
                ExpiryTick::from_raw(42),
                Some(&beyond_cursor),
                lim(10),
            )
            .await,
        "after.expires_at > as_of",
    );
    assert_eq!(empty_beyond.entries, Vec::new());
    assert_eq!(empty_beyond.next_after, None);

    // Cursor at as_of == u64::MAX with max-len 0xFF key MUST return empty cleanly (no overflow/panic!)
    let max_cursor = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(u64::MAX),
        key: tk(&vec![0xFF; MAX_TABLE_KEY_LEN]),
    };
    let empty_max = assert_ok(
        store
            .scan_expired_entries(
                &table,
                ExpiryTick::from_raw(u64::MAX),
                Some(&max_cursor),
                lim(10),
            )
            .await,
        "max cursor",
    );
    assert_eq!(empty_max.entries, Vec::new());
    assert_eq!(empty_max.next_after, None);

    // Leading-edge tombstone churn
    let churn_table = sk(b"tombstone_churn");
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
            .commit_table_batch(&churn_table, &assert_ok(seed_churn.build(), "seed churn"))
            .await,
        "commit churn seed",
    );

    // Delete first 350 entries in chunks, then overwrite 351..=360 to None, leaving 361..=400
    for chunk_start in (1_u64..=350).step_by(50) {
        let mut del = TableBatch::builder();
        for tick in chunk_start..(chunk_start + 50) {
            let key = format!("k-{tick:04}");
            del.delete(tk(key.as_bytes()));
        }
        let committed = assert_ok(
            store
                .commit_table_batch(&churn_table, &assert_ok(del.build(), "del chunk"))
                .await,
            "commit del chunk",
        );
        assert_eq!(committed.deleted_entries, 50);
    }
    let mut clear_exp = TableBatch::builder();
    for tick in 351_u64..=360 {
        let key = format!("k-{tick:04}");
        clear_exp.put(tk(key.as_bytes()), Bytes::from_static(b"live"), None);
    }
    assert_ok(
        store
            .commit_table_batch(&churn_table, &assert_ok(clear_exp.build(), "clear exp"))
            .await,
        "clear expiries",
    );

    let survivors = scan_all_expired(
        &store,
        &churn_table,
        ExpiryTick::from_raw(1000),
        None,
        lim(7),
    )
    .await;
    assert_eq!(survivors.len(), 40);
    for (offset, entry) in survivors.iter().enumerate() {
        let tick = 361_u64 + u64::try_from(offset).unwrap_or(0);
        assert_eq!(entry.expires_at, Some(ExpiryTick::from_raw(tick)));
    }
}

#[tokio::test]
async fn preconditions_non_mutating_multi_conflict_order_and_sequential_mutations() {
    let store = InMemoryStore::new();
    let table = sk(b"conds_and_muts");

    // Seed rows for precondition checks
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
            .commit_table_batch(&table, &assert_ok(seed.build(), "seed"))
            .await,
        "seed",
    );

    let e_z = assert_ok(store.get_entry(&table, &tk(b"z")).await, "z");
    let Some(entry_z) = e_z else {
        unreachable!("z must exist");
    };
    let e_m = assert_ok(store.get_entry(&table, &tk(b"m")).await, "m");
    let Some(entry_m) = e_m else {
        unreachable!("m must exist");
    };
    let e_c = assert_ok(store.get_entry(&table, &tk(b"c")).await, "c");
    let Some(entry_c) = e_c else {
        unreachable!("c must exist");
    };

    // Non-mutating preconditions: exact boundaries of AbsentOrExpired(t-1, t, t+1)
    let mut read_only = TableBatch::builder();
    read_only.expect(tk(b"z"), ExpectedEntry::Revision(entry_z.revision));
    read_only.expect(
        tk(b"a"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(10)),
    );
    read_only.expect(tk(b"b"), ExpectedEntry::Present);
    read_only.expect(tk(b"k"), ExpectedEntry::Absent);
    read_only.expect(
        tk(b"c"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(11)),
    );
    let ro_committed = assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(read_only.build(), "ro"))
            .await,
        "non-mutating batch should succeed",
    );
    assert_eq!(ro_committed.deleted_entries, 0);
    assert_eq!(ro_committed.last_revision, None);
    assert_eq!(
        assert_ok(store.get_entry(&table, &tk(b"z")).await, "z after ro"),
        Some(entry_z.clone())
    );

    // Multi-failure declaration order: keys [z, a, m, b, k, c] where [z, m, k, c] fail
    let mut multi_fail = TableBatch::builder();
    multi_fail.expect(tk(b"z"), ExpectedEntry::Absent); // FAILS (present, even if expired)
    multi_fail.expect(
        tk(b"a"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(10)),
    ); // PASSES
    multi_fail.expect(
        tk(b"m"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(u64::MAX)),
    ); // FAILS (expires_at = None)
    multi_fail.expect(tk(b"b"), ExpectedEntry::Present); // PASSES
    multi_fail.expect(tk(b"k"), ExpectedEntry::Present); // FAILS (absent)
    multi_fail.expect(
        tk(b"c"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(9)),
    ); // FAILS (as_of = t - 1)
    multi_fail.put(tk(b"should_not_write"), Bytes::from_static(b"nope"), None);

    let err = assert_err(
        store
            .commit_table_batch(&table, &assert_ok(multi_fail.build(), "multi_fail"))
            .await,
        "expected multi conflict",
    );
    match err {
        TableError::Rejected(
            ref rej @ TableRejection::Conflict {
                ref first,
                ref rest,
            },
        ) => {
            let expected = vec![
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
            ];
            let mut got = vec![first.clone()];
            got.extend(rest.iter().cloned());
            assert_eq!(got, expected, "multi-conflict declaration order mismatch");
            let via_iter: Vec<KeyConflict> = rej.conflicts().cloned().collect();
            assert_eq!(via_iter, expected);
        }
        other => unreachable!("expected Rejected(Conflict), got {other:?}"),
    }
    assert_eq!(
        assert_ok(
            store.get_entry(&table, &tk(b"should_not_write")).await,
            "nope"
        ),
        None
    );

    // ABA protection: delete z, recreate z, verify old revision fails
    let mut del_recreate = TableBatch::builder();
    del_recreate.delete(tk(b"z"));
    del_recreate.put(tk(b"z"), Bytes::from_static(b"recreated"), None);
    let dr_res = assert_ok(
        store
            .commit_table_batch(&table, &assert_ok(del_recreate.build(), "dr"))
            .await,
        "delete and recreate",
    );
    assert_eq!(dr_res.deleted_entries, 1);
    let Some(new_rev) = dr_res.last_revision else {
        unreachable!("put must yield revision");
    };
    assert!(new_rev > entry_z.revision);
    let mut aba_check = TableBatch::builder();
    aba_check.expect(tk(b"z"), ExpectedEntry::Revision(entry_z.revision));
    assert!(matches!(
        store
            .commit_table_batch(&table, &assert_ok(aba_check.build(), "aba"))
            .await,
        Err(TableError::Rejected(TableRejection::Conflict { first, rest }))
            if rest.is_empty() && first.actual == Some(new_rev)
    ));

    // Within-batch sequential mutations: Put->Delete, Put->DeleteRange, Delete->DeleteRange, DeleteRange->Put
    let t_seq = sk(b"sequential");
    let mut b1 = TableBatch::builder();
    b1.put(
        tk(b"k1"),
        Bytes::from_static(b"v1"),
        Some(ExpiryTick::from_raw(10)),
    );
    b1.delete(tk(b"k1"));
    b1.put(
        tk(b"k2"),
        Bytes::from_static(b"v2"),
        Some(ExpiryTick::from_raw(20)),
    );
    b1.delete_range(TableRange::all());
    b1.put(
        tk(b"k3"),
        Bytes::from_static(b"v3"),
        Some(ExpiryTick::from_raw(30)),
    );
    let c1 = assert_ok(
        store
            .commit_table_batch(&t_seq, &assert_ok(b1.build(), "b1"))
            .await,
        "commit b1",
    );
    assert_eq!(c1.deleted_entries, 2);
    assert!(c1.last_revision.is_some());
    assert_eq!(
        scan_all_entries(&store, &t_seq, &TableRange::all(), lim(10))
            .await
            .len(),
        1
    );
    let exp1 = scan_all_expired(&store, &t_seq, ExpiryTick::from_raw(100), None, lim(10)).await;
    assert_eq!(exp1.len(), 1);
    assert_eq!(exp1[0].key, tk(b"k3"));
    assert_eq!(exp1[0].expires_at, Some(ExpiryTick::from_raw(30)));

    // Existing k3(exp=30): DeleteRange(all) -> Delete(k3) -> DeleteRange(all) -> Put(k3, exp=99)
    let mut b2 = TableBatch::builder();
    b2.delete_range(TableRange::all());
    b2.delete(tk(b"k3"));
    b2.delete_range(TableRange::all());
    b2.put(
        tk(b"k3"),
        Bytes::from_static(b"v3_new"),
        Some(ExpiryTick::from_raw(99)),
    );
    let c2 = assert_ok(
        store
            .commit_table_batch(&t_seq, &assert_ok(b2.build(), "b2"))
            .await,
        "commit b2",
    );
    assert_eq!(c2.deleted_entries, 1, "must not double-count deleted rows");
    let exp2 = scan_all_expired(&store, &t_seq, ExpiryTick::from_raw(100), None, lim(10)).await;
    assert_eq!(exp2.len(), 1);
    assert_eq!(exp2[0].expires_at, Some(ExpiryTick::from_raw(99)));
    assert_eq!(exp2[0].value.as_ref(), b"v3_new");
}

#[tokio::test]
async fn multi_table_rollback_and_atomic_projection_store() {
    let store = InMemoryStore::new();
    let t1 = sk(b"mt_1");
    let t2 = sk(b"mt_2");
    let t3 = sk(b"mt_3");

    // Empty slice is a no-op
    let empty_res = assert_ok(store.commit_table_batches(&[]).await, "empty multi");
    assert_eq!(empty_res, Vec::new());

    // Seed t1 and t2
    let mut s1 = TableBatch::builder();
    s1.put(
        tk(b"keep"),
        Bytes::from_static(b"orig1"),
        Some(ExpiryTick::from_raw(10)),
    );
    let mut s2 = TableBatch::builder();
    s2.put(
        tk(b"guard"),
        Bytes::from_static(b"orig2"),
        Some(ExpiryTick::from_raw(20)),
    );
    let s1_b = assert_ok(s1.build(), "s1");
    let s2_b = assert_ok(s2.build(), "s2");
    let seed_out = assert_ok(
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &t1,
                    batch: &s1_b,
                },
                ScopedTableBatch {
                    table: &t2,
                    batch: &s2_b,
                },
            ])
            .await,
        "seed multi",
    );
    assert_eq!(seed_out.len(), 2);
    assert!(seed_out[1].last_revision > seed_out[0].last_revision);

    // Table 2 of 3 fails precondition -> Table 1 and Table 3 have ZERO mutations
    let mut m1 = TableBatch::builder();
    m1.delete_range(TableRange::all());
    m1.put(
        tk(b"dirty1"),
        Bytes::from_static(b"x"),
        Some(ExpiryTick::from_raw(5)),
    );
    let mut m2 = TableBatch::builder();
    m2.expect(tk(b"guard"), ExpectedEntry::Absent); // FAILS
    let mut m3 = TableBatch::builder();
    m3.put(
        tk(b"dirty3"),
        Bytes::from_static(b"z"),
        Some(ExpiryTick::from_raw(5)),
    );
    let (m1_b, m2_b, m3_b) = (
        assert_ok(m1.build(), "m1"),
        assert_ok(m2.build(), "m2"),
        assert_ok(m3.build(), "m3"),
    );
    let err = assert_err(
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &t1,
                    batch: &m1_b,
                },
                ScopedTableBatch {
                    table: &t2,
                    batch: &m2_b,
                },
                ScopedTableBatch {
                    table: &t3,
                    batch: &m3_b,
                },
            ])
            .await,
        "expected table 2 conflict",
    );
    assert!(matches!(
        err,
        TableBatchesError::TableRejected {
            table,
            rejection: TableRejection::Conflict { .. }
        } if table == t2
    ));
    let t1_after = scan_all_entries(&store, &t1, &TableRange::all(), lim(10)).await;
    assert_eq!(t1_after.len(), 1);
    assert_eq!(t1_after[0].key, tk(b"keep"));
    assert_eq!(t1_after[0].value.as_ref(), b"orig1");
    assert_eq!(
        scan_all_entries(&store, &t3, &TableRange::all(), lim(10)).await,
        Vec::new()
    );

    // Duplicate table rejects with zero mutations
    let dup_err = assert_err(
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &t3,
                    batch: &m3_b,
                },
                ScopedTableBatch {
                    table: &t3,
                    batch: &m3_b,
                },
            ])
            .await,
        "expected duplicate table",
    );
    assert!(matches!(dup_err, TableBatchesError::DuplicateTable { table } if table == t3));
    assert_eq!(
        scan_all_entries(&store, &t3, &TableRange::all(), lim(10)).await,
        Vec::new()
    );

    // AtomicProjectionStore: seed initial checkpoint at schema 1 via Advance
    let cp_id = sk(b"proj_1");
    let cp_state0 = b"state0".to_vec();
    let cp_rev0 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: InMemoryAllPos::INITIAL,
                    state: &cp_state0,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "seed initial checkpoint",
    );

    // AtomicProjectionStore: Advance with non-empty clears -> InvalidRebuild, zero changes
    let cp_state = b"state1".to_vec();
    let pos2 = InMemoryAllPos::new(2).unwrap_or_else(|| unreachable!("2 is nonzero"));
    let adv_err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev0),
                    schema_version: nz32(1),
                    position: pos2,
                    state: &cp_state,
                    mode: CheckpointMode::Advance,
                },
                &[&t1],
                &[ScopedTableBatch {
                    table: &t3,
                    batch: &m3_b,
                }],
            )
            .await,
        "Advance with clear must fail",
    );
    assert!(matches!(
        adv_err,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::InvalidRebuild)
    ));
    assert_eq!(
        scan_all_entries(&store, &t1, &TableRange::all(), lim(10))
            .await
            .len(),
        1
    );
    assert_eq!(
        scan_all_entries(&store, &t3, &TableRange::all(), lim(10)).await,
        Vec::new()
    );

    // AtomicProjectionStore: Rebuild (schema 1 -> 2) clearing t1 + batch on t1 expecting "keep" Absent -> succeeds & clears old expiry
    let mut rebuild_t1 = TableBatch::builder();
    rebuild_t1.expect(tk(b"keep"), ExpectedEntry::Absent);
    rebuild_t1.put(
        tk(b"rebuilt"),
        Bytes::from_static(b"fresh"),
        Some(ExpiryTick::from_raw(50)),
    );
    let rebuild_t1_b = assert_ok(rebuild_t1.build(), "rebuild_t1");
    let cp_rev1 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev0),
                    schema_version: nz32(2),
                    position: InMemoryAllPos::INITIAL,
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
        "Rebuild clearing t1 + batch on t1",
    );
    let t1_exp = scan_all_expired(&store, &t1, ExpiryTick::from_raw(100), None, lim(10)).await;
    assert_eq!(t1_exp.len(), 1);
    assert_eq!(t1_exp[0].key, tk(b"rebuilt"));
    assert_eq!(t1_exp[0].expires_at, Some(ExpiryTick::from_raw(50)));

    // AtomicProjectionStore: table conflict rolls back BOTH checkpoint AND tables_to_clear!
    let cp_state2 = b"state2".to_vec();
    let rollback_err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev1),
                    schema_version: nz32(3),
                    position: InMemoryAllPos::INITIAL,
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
        "table conflict must roll back rebuild clear and checkpoint",
    );
    assert!(matches!(
        rollback_err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected { .. })
    ));
    let hydrated = assert_ok(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(&store, &cp_id, nz32(2))
            .await,
        "hydrate checkpoint after rollback",
    );
    assert_eq!(
        hydrated,
        CheckpointHydrated::Found {
            revision: cp_rev1,
            position: InMemoryAllPos::INITIAL,
            state: cp_state,
        }
    );
    assert_eq!(
        scan_all_entries(&store, &t1, &TableRange::all(), lim(10))
            .await
            .len(),
        1,
        "t1 must NOT be cleared when table batch fails"
    );

    // Checkpoint conflict (stale expected) rolls back clears and batches
    let cp_conflict = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev0),
                    schema_version: nz32(3),
                    position: InMemoryAllPos::INITIAL,
                    state: &cp_state2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1],
                &[ScopedTableBatch {
                    table: &t3,
                    batch: &m3_b,
                }],
            )
            .await,
        "stale checkpoint expected must fail",
    );
    assert!(matches!(
        cp_conflict,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::Conflict { .. })
    ));
    assert_eq!(
        scan_all_entries(&store, &t1, &TableRange::all(), lim(10))
            .await
            .len(),
        1
    );
    assert_eq!(
        scan_all_entries(&store, &t3, &TableRange::all(), lim(10)).await,
        Vec::new()
    );

    // Duplicate table in tables_to_clear -> DuplicateTable
    let dup_clear_err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev1),
                    schema_version: nz32(3),
                    position: InMemoryAllPos::INITIAL,
                    state: &cp_state2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1, &t1],
                &[],
            )
            .await,
        "duplicate table in tables_to_clear must fail",
    );
    assert!(matches!(
        dup_clear_err,
        AtomicCheckpointError::Tables(TableBatchesError::DuplicateTable { table }) if table == t1
    ));

    // Also test Version-indexed Advance with non-empty clears rejects
    let ver_cp = sk(b"proj_ver");
    let ver_adv_err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &ver_cp,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: Version::INITIAL,
                    state: &cp_state2,
                    mode: CheckpointMode::Advance,
                },
                &[&t1],
                &[],
            )
            .await,
        "Version Advance with clear must reject",
    );
    assert!(matches!(
        ver_adv_err,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::InvalidRebuild)
    ));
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

struct DefaultPointLockStub;

impl StateTableStore for DefaultPointLockStub {
    type Error = SyntheticStoreError;

    async fn get_entry(
        &self,
        _table: &impl mnesis::Id,
        _key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        Ok(None)
    }

    async fn scan_entries(
        &self,
        _table: &impl mnesis::Id,
        _range: &TableRange,
        _limit: ScanLimit,
    ) -> Result<mnesis_store::TablePage, TableError<Self::Error>> {
        Ok(mnesis_store::TablePage {
            entries: Vec::new(),
            next_after: None,
        })
    }

    async fn scan_expired_entries(
        &self,
        _table: &impl mnesis::Id,
        _as_of: ExpiryTick,
        _after: Option<&ExpiredCursor>,
        _limit: ScanLimit,
    ) -> Result<mnesis_store::ExpiredPage, TableError<Self::Error>> {
        Ok(mnesis_store::ExpiredPage {
            entries: Vec::new(),
            next_after: None,
        })
    }

    async fn commit_table_batch(
        &self,
        _table: &impl mnesis::Id,
        _batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        Ok(CommittedBatch {
            deleted_entries: 0,
            last_revision: None,
        })
    }

    async fn commit_table_batches(
        &self,
        _tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        Ok(Vec::new())
    }
}

#[test]
fn error_provenance_contract_verification() {
    assert_eq!(
        DefaultPointLockStub.point_lock_keys(),
        None,
        "StateTableStore::point_lock_keys default implementation must return None"
    );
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

    // Concrete InMemoryStoreError variants: corrupt/overflow are Store provenance (lasting)
    assert_eq!(
        InMemoryStoreError::CorruptVersion.provenance(),
        ErrorProvenance::Store
    );
    assert_eq!(
        InMemoryStoreError::VersionOverflow.provenance(),
        ErrorProvenance::Store
    );
    assert_eq!(
        InMemoryStoreError::GlobalSeqOverflow.provenance(),
        ErrorProvenance::Store
    );
}

#[tokio::test]
async fn round2_adversarial_edge_cases_and_store_contract_surface() {
    use std::sync::Arc;

    // 1. TableKey Debug redaction/truncation, conversions, validate_table_id, check_all, TableEntry helpers
    let short_key = assert_ok(
        TableKey::try_from(Bytes::from_static(b"\x00\x0a\xff")),
        "short",
    );
    let short_dbg = format!("{short_key:?}");
    assert_eq!(short_dbg, "TableKey(len=3, 0x000aff)");
    assert_eq!(short_key.as_ref(), b"\x00\x0a\xff");
    assert_eq!(short_key.clone().into_bytes().as_ref(), b"\x00\x0a\xff");

    let long_key = assert_ok(
        TableKey::try_from(vec![0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09]),
        "long",
    );
    let long_dbg = format!("{long_key:?}");
    assert_eq!(long_dbg, "TableKey(len=9, 0x0102030405060708…)");

    let slice_key = assert_ok(TableKey::try_from(b"hi".as_slice()), "slice");
    assert_eq!(slice_key.as_bytes(), b"hi");

    assert_eq!(
        mnesis_store::validate_table_id(&sk(b"")),
        Err(TableIdError::Empty)
    );
    assert_eq!(
        mnesis_store::validate_table_id(&sk(b"ok")),
        Ok(b"ok".as_slice())
    );
    assert_eq!(
        mnesis_store::validate_table_id(&sk(&vec![b'x'; MAX_TABLE_ID_LEN])),
        Ok(vec![b'x'; MAX_TABLE_ID_LEN].as_slice())
    );
    assert_eq!(
        mnesis_store::validate_table_id(&sk(&vec![b'x'; MAX_TABLE_ID_LEN + 1])),
        Err(TableIdError::TooLong {
            actual: MAX_TABLE_ID_LEN + 1
        })
    );

    let entry_exp = TableEntry {
        key: tk(b"e"),
        revision: nz64(5),
        expires_at: Some(ExpiryTick::from_raw(10)),
        value: Bytes::new(),
    };
    assert!(!entry_exp.is_expired_at(ExpiryTick::from_raw(9)));
    assert!(entry_exp.is_expired_at(ExpiryTick::from_raw(10)));
    assert!(entry_exp.is_expired_at(ExpiryTick::from_raw(11)));
    assert_eq!(
        entry_exp.head(),
        EntryHead {
            revision: nz64(5),
            expires_at: Some(ExpiryTick::from_raw(10)),
        }
    );
    let entry_no_exp = TableEntry {
        expires_at: None,
        ..entry_exp
    };
    assert!(!entry_no_exp.is_expired_at(ExpiryTick::from_raw(u64::MAX)));

    // TableRejection::conflicts() is empty on non-Conflict variants
    assert_eq!(
        TableRejection::InvalidTableId(TableIdError::Empty)
            .conflicts()
            .count(),
        0
    );
    assert_eq!(
        TableRejection::EntryTooLarge {
            actual: 2,
            limit: 1,
        }
        .conflicts()
        .count(),
        0
    );
    assert_eq!(TableRejection::RevisionOverflow.conflicts().count(), 0);

    // TableRange::start / end / contains / prefix edge cases
    assert_eq!(
        assert_ok(TableRange::prefix(b""), "empty prefix"),
        TableRange::all()
    );
    let p_feff = assert_ok(TableRange::prefix(b"\xfe\xff\xff"), "feffff");
    assert_eq!(p_feff.start(), &Bound::Included(tk(b"\xfe\xff\xff")));
    assert_eq!(p_feff.end(), &Bound::Excluded(tk(b"\xff")));
    assert!(p_feff.contains(&tk(b"\xfe\xff\xff\x00")));
    assert!(!p_feff.contains(&tk(b"\xff")));
    assert!(!p_feff.contains(&tk(b"\xfe\xff\xfe")));

    let p_all_ff = assert_ok(TableRange::prefix(b"\xff\xff"), "ffff");
    assert_eq!(p_all_ff.start(), &Bound::Included(tk(b"\xff\xff")));
    assert_eq!(p_all_ff.end(), &Bound::Unbounded);

    // check_all lookup error short-circuit
    let err_lookup: Result<(), TableError<SyntheticStoreError>> = mnesis_store::check_all(
        &[KeyCondition {
            key: tk(b"k"),
            expected: ExpectedEntry::Absent,
        }],
        |_| {
            Err(TableError::NotApplied(SyntheticStoreError(
                ErrorProvenance::NotApplied,
            )))
        },
    );
    assert!(matches!(err_lookup, Err(TableError::NotApplied(_))));

    // 2. Empty value Bytes::new(), Put->Put->Delete last_revision > surviving k1.revision, extreme range bounds
    let store = InMemoryStore::new();
    let table = sk(b"edge_ops");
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

    // Extreme range bounds: Excluded(max_ff)..Unbounded and Unbounded..Excluded(0x00)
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

    // DeleteRange partial bounds: Unbounded..Included(b), Unbounded..Excluded(b), Excluded(a)..Unbounded, Included(a)..Unbounded
    let t_bnd = sk(b"bound_del");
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
    assert_eq!(c_mid.deleted_entries, 2); // a\0 and b
    let rem_keys: Vec<Vec<u8>> = scan_all_entries(&store, &t_bnd, &TableRange::all(), lim(10))
        .await
        .into_iter()
        .map(|entry| entry.key.as_bytes().to_vec())
        .collect();
    assert_eq!(
        rem_keys,
        vec![b"a".to_vec(), b"b\x00".to_vec(), b"c".to_vec()]
    );
    assert_eq!(
        scan_all_expired(&store, &t_bnd, ExpiryTick::from_raw(10), None, lim(10))
            .await
            .len(),
        3
    );

    // 3. AtomicProjectionStore Rebuild: clearing a table then expecting previously-present key to be Present MUST fail & roll back clear!
    let cp_id = sk(b"cp_clear_precond");
    let st1 = b"s1".to_vec();
    let rev1 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: InMemoryAllPos::INITIAL,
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
                    position: InMemoryAllPos::INITIAL,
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
    // And rollback restored t_bnd completely!
    assert_eq!(
        scan_all_entries(&store, &t_bnd, &TableRange::all(), lim(10))
            .await
            .len(),
        3,
        "failed Rebuild clear must roll back cleared table"
    );

    // Invalid table ID in tables_to_clear rejects without touching checkpoint
    let bad_clear = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: nz32(2),
                    position: InMemoryAllPos::INITIAL,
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

    // 4. Forwarding impls (&S, Arc<S>, Store<S>) and point_lock_keys()
    let expected_plk = Some(std::num::NonZeroUsize::MAX);
    assert_eq!(store.point_lock_keys(), expected_plk);
    let ref_store: &InMemoryStore = &store;
    assert_eq!(ref_store.point_lock_keys(), expected_plk);
    assert!(assert_ok(ref_store.get_entry(&table, &tk(b"k1")).await, "&S get").is_some());
    assert_eq!(
        assert_ok(
            ref_store
                .scan_entries(&table, &TableRange::all(), lim(10))
                .await,
            "&S scan"
        )
        .entries
        .len(),
        1
    );
    assert_eq!(
        assert_ok(
            ref_store
                .scan_expired_entries(&table, ExpiryTick::from_raw(0), None, lim(10))
                .await,
            "&S exp"
        )
        .entries
        .len(),
        1
    );
    assert_ok(ref_store.commit_table_batches(&[]).await, "&S multi");

    let arc_store = Arc::new(InMemoryStore::new());
    assert_eq!(arc_store.point_lock_keys(), expected_plk);
    let mut ab = TableBatch::builder();
    ab.put(
        tk(b"arc"),
        Bytes::from_static(b"1"),
        Some(ExpiryTick::from_raw(1)),
    );
    assert_ok(
        arc_store
            .commit_table_batch(&table, &assert_ok(ab.build(), "ab"))
            .await,
        "Arc<S> commit",
    );
    assert!(assert_ok(arc_store.get_entry(&table, &tk(b"arc")).await, "Arc<S> get").is_some());
    assert_eq!(
        assert_ok(
            arc_store
                .scan_entries(&table, &TableRange::all(), lim(10))
                .await,
            "Arc<S> scan"
        )
        .entries
        .len(),
        1
    );
    assert_eq!(
        assert_ok(
            arc_store
                .scan_expired_entries(&table, ExpiryTick::from_raw(1), None, lim(10))
                .await,
            "Arc<S> exp"
        )
        .entries
        .len(),
        1
    );
    assert_ok(arc_store.commit_table_batches(&[]).await, "Arc<S> multi");
    assert_ok(
        arc_store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: InMemoryAllPos::INITIAL,
                    state: &st1,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "Arc<S> atomic cp",
    );

    let wrapped = mnesis_store::Store::new(InMemoryStore::new());
    assert_eq!(wrapped.point_lock_keys(), expected_plk);
    let mut wb = TableBatch::builder();
    wb.put(
        tk(b"wrap"),
        Bytes::from_static(b"1"),
        Some(ExpiryTick::from_raw(1)),
    );
    assert_ok(
        wrapped
            .commit_table_batch(&table, &assert_ok(wb.build(), "wb"))
            .await,
        "Store<S> commit",
    );
    assert!(
        assert_ok(
            wrapped.get_entry(&table, &tk(b"wrap")).await,
            "Store<S> get"
        )
        .is_some()
    );
    assert_eq!(
        assert_ok(
            wrapped
                .scan_entries(&table, &TableRange::all(), lim(10))
                .await,
            "Store<S> scan"
        )
        .entries
        .len(),
        1
    );
    assert_eq!(
        assert_ok(
            wrapped
                .scan_expired_entries(&table, ExpiryTick::from_raw(1), None, lim(10))
                .await,
            "Store<S> exp"
        )
        .entries
        .len(),
        1
    );
    assert_ok(wrapped.commit_table_batches(&[]).await, "Store<S> multi");
    assert_ok(
        wrapped
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(1),
                    position: InMemoryAllPos::INITIAL,
                    state: &st1,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "Store<S> atomic cp",
    );

    // 5. Concurrent multi-table CAS conservation test (8 tasks x 25 transfers)
    let conc_store = Arc::new(InMemoryStore::new());
    let acct_a = sk(b"acct_a");
    let acct_b = sk(b"acct_b");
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
    for worker in 0_u64..8 {
        let st = Arc::clone(&conc_store);
        let ta = acct_a.clone();
        let tb = acct_b.clone();
        handles.push(tokio::spawn(async move {
            let mut completed = 0_u64;
            while completed < 25 {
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
                    Err(other) => unreachable!("unexpected error in CAS loop: {other:?}"),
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
    assert_eq!(
        va, 1000,
        "4 increments x 25 and 4 decrements x 25 must net to 1000"
    );
    assert_eq!(vb, 1000, "conservation invariant violated");
}

#[tokio::test]
async fn loop2_wire_error_provenance_and_rebuild_absent_or_expired() {
    // 1. Retry-safe ErrorProvenance unification: lasting WireError input/framing errors
    //    must report ErrorProvenance::Store and route to ::Store(...) across all error wrappers.
    let wire_err = InMemoryStoreError::Wire(mnesis_store::wire::WireError::FrameLengthOverflow {
        header: 16,
        padding: 0,
        payload: usize::MAX,
    });
    assert_eq!(wire_err.provenance(), ErrorProvenance::Store);
    assert!(matches!(
        TableError::from_store(InMemoryStoreError::Wire(
            mnesis_store::wire::WireError::FrameLengthOverflow {
                header: 16,
                padding: 0,
                payload: usize::MAX,
            },
        )),
        TableError::Store(InMemoryStoreError::Wire(_))
    ));
    assert!(matches!(
        TableBatchesError::from_store(InMemoryStoreError::Wire(
            mnesis_store::wire::WireError::FrameLengthOverflow {
                header: 16,
                padding: 0,
                payload: usize::MAX,
            },
        )),
        TableBatchesError::Store(InMemoryStoreError::Wire(_))
    ));
    assert!(matches!(
        AppendError::from_store(InMemoryStoreError::Wire(
            mnesis_store::wire::WireError::FrameLengthOverflow {
                header: 16,
                padding: 0,
                payload: usize::MAX,
            },
        )),
        AppendError::Store(InMemoryStoreError::Wire(_))
    ));
    assert!(matches!(
        mnesis_store::checkpoint::CheckpointError::from_store(InMemoryStoreError::Wire(
            mnesis_store::wire::WireError::FrameLengthOverflow {
                header: 16,
                padding: 0,
                payload: usize::MAX,
            },
        )),
        mnesis_store::checkpoint::CheckpointError::Store(InMemoryStoreError::Wire(_))
    ));

    // 2. Multi-table commit_checkpoint_with_tables Rebuild + tables_to_clear + AbsentOrExpired
    let store = InMemoryStore::new();
    let t1 = sk(b"l2_rebuild_t1");
    let t2 = sk(b"l2_rebuild_t2");
    let cp_id = sk(b"l2_rebuild_cp");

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
        "seed l2 rebuild tables",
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
                    position: InMemoryAllPos::INITIAL,
                    state: &cp_s1,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "seed schema 1 checkpoint",
    );

    // Case A: Rebuild clears t1 (so AbsentOrExpired(0) on formerly-live k_live passes),
    // but t2 fails AbsentOrExpired(19) (expires_at == 20 > 19) -> FULL atomic rollback!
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
                    position: InMemoryAllPos::INITIAL,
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
        "AbsentOrExpired(t-1) on t2 must fail and roll back t1 clear + checkpoint",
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
    // Verify zero partial mutations: checkpoint still at rev1, t1 still has all 3 rows + 2 expiries
    assert_eq!(
        assert_ok(
            CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(&store, &cp_id, nz32(1))
                .await,
            "hydrate schema 1 after rollback",
        ),
        CheckpointHydrated::Found {
            revision: cp_rev1,
            position: InMemoryAllPos::INITIAL,
            state: cp_s1,
        }
    );
    assert_eq!(
        scan_all_entries(&store, &t1, &TableRange::all(), lim(10))
            .await
            .len(),
        3
    );
    assert_eq!(
        scan_all_expired(&store, &t1, ExpiryTick::from_raw(100), None, lim(10))
            .await
            .len(),
        2
    );
    assert_eq!(
        assert_ok(store.get_entry(&t1, &tk(b"k_rebuilt")).await, "no rebuilt"),
        None
    );

    // Case B: Exact boundary AbsentOrExpired(20) succeeds, commits schema 2, clears old t1 expiries & clears t2 expiry!
    let mut rb_t2_ok = TableBatch::builder();
    rb_t2_ok.expect(
        tk(b"k_gate"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(20)),
    );
    rb_t2_ok.put(tk(b"k_gate"), Bytes::from_static(b"updated_gate"), None);
    let rb_t2_ok_b = assert_ok(rb_t2_ok.build(), "rb_t2_ok");

    let cp_rev2 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(cp_rev1),
                    schema_version: nz32(2),
                    position: InMemoryAllPos::INITIAL,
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
        "AbsentOrExpired(t) rebuild must succeed",
    );
    assert!(cp_rev2 > cp_rev1);
    let t1_exp_after =
        scan_all_expired(&store, &t1, ExpiryTick::from_raw(u64::MAX), None, lim(10)).await;
    assert_eq!(t1_exp_after.len(), 1);
    assert_eq!(t1_exp_after[0].key, tk(b"k_rebuilt"));
    assert_eq!(t1_exp_after[0].expires_at, Some(ExpiryTick::from_raw(99)));
    assert_eq!(
        scan_all_expired(&store, &t2, ExpiryTick::from_raw(u64::MAX), None, lim(10)).await,
        Vec::new(),
        "t2 expiry must be cleared after Put(..., None)"
    );
}
