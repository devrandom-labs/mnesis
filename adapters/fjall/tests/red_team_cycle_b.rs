//! Clean-room Red-Team Cycle B adversarial suite for `mnesis-fjall`:
//! - Zero-shared-code `BTreeMap` + virtual-clock reference model (`proptest`, 256 cases × 40 steps)
//!   exercising `ExpectedEntry::{Absent, Present, Revision, AbsentOrExpired, AbsentOrStoreExpired}`
//!   (condition-only and combined with mutations on same/different keys), `EntryExpiry::{AtTick, AfterMs}`,
//!   multi-table `commit_table_batches`, `commit_checkpoint_with_tables`, `scan_entries`,
//!   `scan_expired_entries`, `ManualClock::advance_ms`, AND `FjallStore` `close()` + reopen!
//! - Hostile edge, backward wall-clock / reopen clock clamp & zombie-lease revival probe,
//!   multi-table `ExpiryOverflow` atomicity, projection rebuild rollback/commit, and concurrency attacks.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::cognitive_complexity,
    reason = "adversarial red-team property, persistence, and concurrency test assertions"
)]

use core::num::{NonZeroU32, NonZeroU64};
use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use mnesis::Version;
use mnesis_fjall::{Durability, FjallStore, GlobalSeq, StateTableMemory};
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, EntryExpiry, ExpectedEntry,
    ExpiredCursor, ExpiryTick, KeyConflict, ManualClock, ScanLimit, ScopedTableBatch,
    StateTableStore, TableBatch, TableBatchesError, TableEntry, TableError, TableKey,
    TableMutation, TableRange, TableRejection,
};
use proptest::prelude::*;
use tempfile::TempDir;
use tokio::sync::Barrier;

const TABLES: [&[u8]; 4] = [b"f0", b"f0\x00", b"f1", b"\xff\x00"];
const KEYS: [&[u8]; 9] = [
    b"a",
    b"a\x00",
    b"a\x01",
    b"a\xff",
    b"b",
    b"\x00",
    b"\x00\xff",
    b"\xff",
    b"\xff\xff",
];
const RAW_TICKS: [u64; 10] = [0, 1, 5, 10, 50, 100, 1_000, 10_000, u64::MAX - 1, u64::MAX];
const TTLS: [u64; 8] = [1, 5, 10, 50, 100, 1_000, u64::MAX - 1, u64::MAX];

fn tk(raw: &[u8]) -> TableKey {
    TableKey::try_from_slice(raw).unwrap()
}

fn sk(raw: &[u8]) -> StreamKey {
    StreamKey::from_slice(raw)
}

fn lim(rows: usize) -> ScanLimit {
    ScanLimit::new(rows).unwrap()
}

const fn nz64(raw: u64) -> NonZeroU64 {
    NonZeroU64::new(raw).unwrap()
}

const fn nz32(raw: u32) -> NonZeroU32 {
    NonZeroU32::new(raw).unwrap()
}

fn open_fast_fjall(path: &Path, clock: &Arc<ManualClock>) -> FjallStore {
    FjallStore::builder(path)
        .durability(Durability::Buffered)
        .state_table_memory(StateTableMemory::compact())
        .with_clock(Arc::<ManualClock>::clone(clock))
        .open()
        .unwrap()
}

// ═══════════════════════════════════════════════════════════════════════════
// Zero-Shared-Code Dumb BTreeMap + Virtual Clock Reference Model
// ═══════════════════════════════════════════════════════════════════════════

type DumbRow = (Vec<u8>, u64, Option<u64>);
type DumbTable = BTreeMap<Vec<u8>, DumbRow>;

#[derive(Clone, Debug, Default)]
struct DumbOracle {
    tables: BTreeMap<Vec<u8>, DumbTable>,
    revision: u64,
    now_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum DumbBatchError {
    Conflicts(Vec<KeyConflict>),
    ExpiryOverflow {
        store_now: ExpiryTick,
        ttl_ms: NonZeroU64,
    },
}

fn dumb_key_in_range(key: &[u8], start: &Bound<Vec<u8>>, end: &Bound<Vec<u8>>) -> bool {
    let lo_ok = match start {
        Bound::Unbounded => true,
        Bound::Included(lo) => key >= lo.as_slice(),
        Bound::Excluded(lo) => key > lo.as_slice(),
    };
    let hi_ok = match end {
        Bound::Unbounded => true,
        Bound::Included(hi) => key <= hi.as_slice(),
        Bound::Excluded(hi) => key < hi.as_slice(),
    };
    lo_ok && hi_ok
}

fn range_raw_bounds(range: &TableRange) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let map_bound = |bound: &Bound<TableKey>| match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(k) => Bound::Included(k.as_bytes().to_vec()),
        Bound::Excluded(k) => Bound::Excluded(k.as_bytes().to_vec()),
    };
    (map_bound(range.start()), map_bound(range.end()))
}

fn dumb_eval_condition(
    row: Option<&DumbRow>,
    key: &TableKey,
    expected: ExpectedEntry,
    now_ms: u64,
) -> Option<KeyConflict> {
    let passed = match expected {
        ExpectedEntry::Absent => row.is_none(),
        ExpectedEntry::Present => row.is_some(),
        ExpectedEntry::Revision(req) => row.is_some_and(|(_, rev, _)| *rev == req.get()),
        ExpectedEntry::AbsentOrExpired(as_of) => {
            row.is_none_or(|(_, _, exp)| exp.is_some_and(|at| at <= as_of.as_raw()))
        }
        ExpectedEntry::AbsentOrStoreExpired => {
            row.is_none_or(|(_, _, exp)| exp.is_some_and(|at| at <= now_ms))
        }
        _ => unreachable!("unexpected ExpectedEntry variant"),
    };
    if passed {
        None
    } else {
        Some(KeyConflict {
            key: key.clone(),
            expected,
            actual: row.map(|(_, rev, _)| nz64(*rev)),
        })
    }
}

fn dumb_resolve_expiry(
    expiry: Option<EntryExpiry>,
    now_ms: u64,
) -> Result<Option<u64>, DumbBatchError> {
    let Some(spec) = expiry else {
        return Ok(None);
    };
    match spec {
        EntryExpiry::AtTick(tick) => Ok(Some(tick.as_raw())),
        EntryExpiry::AfterMs(ttl_ms) => {
            now_ms
                .checked_add(ttl_ms.get())
                .map(Some)
                .ok_or(DumbBatchError::ExpiryOverflow {
                    store_now: ExpiryTick::from_raw(now_ms),
                    ttl_ms,
                })
        }
    }
}

impl DumbOracle {
    const fn advance_clock(&mut self, delta_ms: u64) {
        self.now_ms = self.now_ms.saturating_add(delta_ms);
    }

    fn expected_entry(&self, table: &[u8], key: &[u8]) -> Option<TableEntry> {
        self.tables
            .get(table)
            .and_then(|rows| rows.get(key))
            .map(|(val, rev, exp)| TableEntry {
                key: tk(key),
                revision: nz64(*rev),
                expires_at: exp.map(ExpiryTick::from_raw),
                value: Bytes::copy_from_slice(val),
            })
    }

    fn expected_scan(&self, table: &[u8], range: &TableRange) -> Vec<TableEntry> {
        let (start, end) = range_raw_bounds(range);
        let Some(rows) = self.tables.get(table) else {
            return Vec::new();
        };
        rows.iter()
            .filter(|(k, _)| dumb_key_in_range(k.as_slice(), &start, &end))
            .map(|(k, (val, rev, exp))| TableEntry {
                key: tk(k),
                revision: nz64(*rev),
                expires_at: exp.map(ExpiryTick::from_raw),
                value: Bytes::copy_from_slice(val),
            })
            .collect()
    }

    fn expected_expired(
        &self,
        table: &[u8],
        as_of: u64,
        after: Option<&ExpiredCursor>,
    ) -> Vec<TableEntry> {
        let Some(rows) = self.tables.get(table) else {
            return Vec::new();
        };
        let mut matching: Vec<(u64, Vec<u8>, &DumbRow)> = rows
            .iter()
            .filter_map(|(k, row)| {
                let exp = row.2?;
                if exp > as_of {
                    return None;
                }
                let strictly_after = after.is_none_or(|cur| {
                    (exp, k.as_slice()) > (cur.expires_at.as_raw(), cur.key.as_bytes())
                });
                strictly_after.then(|| (exp, k.clone(), row))
            })
            .collect();
        matching.sort_by(|lhs, rhs| lhs.0.cmp(&rhs.0).then_with(|| lhs.1.cmp(&rhs.1)));
        matching
            .into_iter()
            .map(|(exp, k, (val, rev, _))| TableEntry {
                key: tk(&k),
                revision: nz64(*rev),
                expires_at: Some(ExpiryTick::from_raw(exp)),
                value: Bytes::copy_from_slice(val),
            })
            .collect()
    }

    fn stage_one_table(
        table_before: Option<&DumbTable>,
        start_rev: u64,
        now_ms: u64,
        batch: &TableBatch,
    ) -> Result<(DumbTable, u64, CommittedBatch), DumbBatchError> {
        let mut conflicts = Vec::new();
        for cond in batch.conditions() {
            let found = table_before.and_then(|rows| rows.get(cond.key.as_bytes()));
            if let Some(conflict) = dumb_eval_condition(found, &cond.key, cond.expected, now_ms) {
                conflicts.push(conflict);
            }
        }
        if !conflicts.is_empty() {
            return Err(DumbBatchError::Conflicts(conflicts));
        }

        let mut working = table_before.cloned().unwrap_or_default();
        let mut rev = start_rev;
        let mut deleted_entries = 0_u64;
        let mut last_revision = None;

        for mutation in batch.mutations() {
            match mutation {
                TableMutation::Put { key, value, expiry } => {
                    rev = rev.checked_add(1).unwrap();
                    let resolved = dumb_resolve_expiry(*expiry, now_ms)?;
                    working.insert(key.as_bytes().to_vec(), (value.to_vec(), rev, resolved));
                    last_revision = Some(nz64(rev));
                }
                TableMutation::Delete { key } => {
                    if working.remove(key.as_bytes()).is_some() {
                        deleted_entries += 1;
                    }
                }
                TableMutation::DeleteRange { range } => {
                    let (start, end) = range_raw_bounds(range);
                    let doomed: Vec<Vec<u8>> = working
                        .keys()
                        .filter(|k| dumb_key_in_range(k.as_slice(), &start, &end))
                        .cloned()
                        .collect();
                    for k in doomed {
                        if working.remove(&k).is_some() {
                            deleted_entries += 1;
                        }
                    }
                }
            }
        }

        Ok((
            working,
            rev,
            CommittedBatch {
                deleted_entries,
                last_revision,
            },
        ))
    }

    fn apply_single(
        &mut self,
        table: &[u8],
        batch: &TableBatch,
    ) -> Result<CommittedBatch, DumbBatchError> {
        let (updated, next_rev, committed) =
            Self::stage_one_table(self.tables.get(table), self.revision, self.now_ms, batch)?;
        self.revision = next_rev;
        if updated.is_empty() {
            self.tables.remove(table);
        } else {
            self.tables.insert(table.to_vec(), updated);
        }
        Ok(committed)
    }

    fn apply_scoped(
        &mut self,
        cleared: &[Vec<u8>],
        batches: &[(StreamKey, TableBatch)],
    ) -> Result<Vec<CommittedBatch>, (StreamKey, DumbBatchError)> {
        let cleared_set: BTreeSet<&[u8]> = cleared.iter().map(Vec::as_slice).collect();
        let mut next_rev = self.revision;
        let mut staged: Vec<(Vec<u8>, DumbTable, CommittedBatch)> =
            Vec::with_capacity(batches.len());

        for (tbl, batch) in batches {
            let tbl_bytes = tbl.as_bytes();
            let base = if cleared_set.contains(tbl_bytes) {
                None
            } else {
                self.tables.get(tbl_bytes)
            };
            match Self::stage_one_table(base, next_rev, self.now_ms, batch) {
                Ok((updated, after_rev, committed)) => {
                    next_rev = after_rev;
                    staged.push((tbl_bytes.to_vec(), updated, committed));
                }
                Err(err) => return Err((tbl.clone(), err)),
            }
        }

        for tbl in cleared {
            self.tables.remove(tbl.as_slice());
        }
        self.revision = next_rev;
        let mut results = Vec::with_capacity(staged.len());
        for (tbl_bytes, updated, committed) in staged {
            if updated.is_empty() {
                self.tables.remove(&tbl_bytes);
            } else {
                self.tables.insert(tbl_bytes, updated);
            }
            results.push(committed);
        }
        Ok(results)
    }
}

async fn collect_paged_entries(
    store: &FjallStore,
    table: &StreamKey,
    range: &TableRange,
    limit: ScanLimit,
) -> Vec<TableEntry> {
    let mut all = Vec::new();
    let mut current_range = range.clone();
    loop {
        let page = store
            .scan_entries(table, &current_range, limit)
            .await
            .unwrap();
        assert!(page.entries.len() <= limit.get().get());
        let last_key = page.entries.last().map(|e| e.key.clone());
        all.extend(page.entries);
        match page.next_after {
            None => break,
            Some(cursor_key) => {
                assert_eq!(Some(&cursor_key), last_key.as_ref());
                let Ok(next_range) =
                    TableRange::new(Bound::Excluded(cursor_key), range.end().clone())
                else {
                    break;
                };
                current_range = next_range;
            }
        }
    }
    all
}

async fn collect_paged_expired(
    store: &FjallStore,
    table: &StreamKey,
    as_of: ExpiryTick,
    initial_after: Option<&ExpiredCursor>,
    limit: ScanLimit,
) -> Vec<TableEntry> {
    let mut all = Vec::new();
    let mut after = initial_after.cloned();
    loop {
        let page = store
            .scan_expired_entries(table, as_of, after.as_ref(), limit)
            .await
            .unwrap();
        assert!(page.entries.len() <= limit.get().get());
        let last_cursor = page.entries.last().map(|entry| ExpiredCursor {
            expires_at: entry.expires_at.unwrap(),
            key: entry.key.clone(),
        });
        all.extend(page.entries);
        match page.next_after {
            None => break,
            Some(next_cur) => {
                assert_eq!(Some(&next_cur), last_cursor.as_ref());
                after = Some(next_cur);
            }
        }
    }
    all
}

#[derive(Clone, Debug)]
enum RangeChoice {
    All,
    Prefix(usize),
    Bounds {
        lo: Option<(bool, usize)>,
        hi: Option<(bool, usize)>,
    },
}

impl RangeChoice {
    fn build(&self) -> TableRange {
        match self {
            Self::All => TableRange::all(),
            Self::Prefix(idx) => TableRange::prefix(KEYS[*idx]).unwrap(),
            Self::Bounds { lo, hi } => {
                let start = match lo {
                    None => Bound::Unbounded,
                    Some((true, idx)) => Bound::Included(tk(KEYS[*idx])),
                    Some((false, idx)) => Bound::Excluded(tk(KEYS[*idx])),
                };
                let end = match hi {
                    None => Bound::Unbounded,
                    Some((true, idx)) => Bound::Included(tk(KEYS[*idx])),
                    Some((false, idx)) => Bound::Excluded(tk(KEYS[*idx])),
                };
                TableRange::new(start, end).unwrap_or_else(|_| TableRange::all())
            }
        }
    }
}

#[derive(Clone, Debug)]
enum CondChoice {
    Absent(usize),
    Present(usize),
    LiveRevision(usize),
    ArbitraryRevision(usize, u64),
    AbsentOrExpiredTick(usize, usize),
    AbsentOrExpiredNearClock(usize, i8),
    AbsentOrStoreExpired(usize),
}

#[derive(Clone, Debug)]
enum ExpiryChoice {
    Never,
    AtTickIdx(usize),
    AtClockOffset(i8),
    AfterMsIdx(usize),
}

#[derive(Clone, Debug)]
enum MutChoice {
    Put {
        key_idx: usize,
        val: Vec<u8>,
        expiry: ExpiryChoice,
    },
    Delete(usize),
    DeleteRange(RangeChoice),
}

#[derive(Clone, Debug)]
struct BatchChoice {
    table_idx: usize,
    conds: Vec<CondChoice>,
    muts: Vec<MutChoice>,
}

impl BatchChoice {
    fn materialize(&self, oracle: &DumbOracle, cleared: bool) -> (StreamKey, TableBatch) {
        let raw_table = TABLES[self.table_idx];
        let mut builder = TableBatch::builder();
        let mut seen_keys = BTreeSet::new();
        for cond in &self.conds {
            let (key_idx, expected) = match *cond {
                CondChoice::Absent(k) => (k, ExpectedEntry::Absent),
                CondChoice::Present(k) => (k, ExpectedEntry::Present),
                CondChoice::LiveRevision(k) => {
                    let rev = if cleared {
                        nz64(1)
                    } else {
                        oracle
                            .expected_entry(raw_table, KEYS[k])
                            .map_or_else(|| nz64(1), |e| e.revision)
                    };
                    (k, ExpectedEntry::Revision(rev))
                }
                CondChoice::ArbitraryRevision(k, raw) => {
                    (k, ExpectedEntry::Revision(nz64(raw.max(1))))
                }
                CondChoice::AbsentOrExpiredTick(k, t_idx) => (
                    k,
                    ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(RAW_TICKS[t_idx])),
                ),
                CondChoice::AbsentOrExpiredNearClock(k, delta) => {
                    let tick = if delta >= 0 {
                        oracle.now_ms.saturating_add(u64::try_from(delta).unwrap())
                    } else {
                        oracle
                            .now_ms
                            .saturating_sub(u64::from(i16::from(delta).unsigned_abs()))
                    };
                    (
                        k,
                        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(tick)),
                    )
                }
                CondChoice::AbsentOrStoreExpired(k) => (k, ExpectedEntry::AbsentOrStoreExpired),
            };
            if seen_keys.insert(key_idx) {
                builder.expect(tk(KEYS[key_idx]), expected);
            }
        }
        for mutation in &self.muts {
            match mutation {
                MutChoice::Put {
                    key_idx,
                    val,
                    expiry,
                } => {
                    let key = tk(KEYS[*key_idx]);
                    let payload = Bytes::copy_from_slice(val);
                    match *expiry {
                        ExpiryChoice::Never => {
                            builder.put(key, payload, None);
                        }
                        ExpiryChoice::AtTickIdx(t_idx) => {
                            builder.put_expiring(
                                key,
                                payload,
                                EntryExpiry::AtTick(ExpiryTick::from_raw(RAW_TICKS[t_idx])),
                            );
                        }
                        ExpiryChoice::AtClockOffset(delta) => {
                            let tick = if delta >= 0 {
                                oracle.now_ms.saturating_add(u64::try_from(delta).unwrap())
                            } else {
                                oracle
                                    .now_ms
                                    .saturating_sub(u64::from(i16::from(delta).unsigned_abs()))
                            };
                            builder.put(key, payload, Some(ExpiryTick::from_raw(tick)));
                        }
                        ExpiryChoice::AfterMsIdx(ttl_idx) => {
                            builder.put_expiring(
                                key,
                                payload,
                                EntryExpiry::AfterMs(nz64(TTLS[ttl_idx])),
                            );
                        }
                    }
                }
                MutChoice::Delete(key_idx) => {
                    builder.delete(tk(KEYS[*key_idx]));
                }
                MutChoice::DeleteRange(range_choice) => {
                    builder.delete_range(range_choice.build());
                }
            }
        }
        (sk(raw_table), builder.build().unwrap())
    }
}

#[derive(Clone, Debug)]
enum StepCmd {
    AdvanceClock(u64),
    SingleBatch(BatchChoice),
    MultiBatches(Vec<BatchChoice>),
    ProjectionRebuild {
        clear_table_idx: usize,
        batches: Vec<BatchChoice>,
    },
    ScanEntries {
        table_idx: usize,
        range: RangeChoice,
        page_limit: usize,
    },
    ScanExpired {
        table_idx: usize,
        use_clock_tick: bool,
        tick_idx: usize,
        page_limit: usize,
    },
    CloseAndReopen,
}

fn arb_range_choice() -> impl Strategy<Value = RangeChoice> {
    prop_oneof![
        Just(RangeChoice::All),
        (0..KEYS.len()).prop_map(RangeChoice::Prefix),
        (
            prop::option::of((any::<bool>(), 0..KEYS.len())),
            prop::option::of((any::<bool>(), 0..KEYS.len())),
        )
            .prop_map(|(lo, hi)| RangeChoice::Bounds { lo, hi }),
    ]
}

fn arb_cond_choice() -> impl Strategy<Value = CondChoice> {
    prop_oneof![
        2 => (0..KEYS.len()).prop_map(CondChoice::Absent),
        2 => (0..KEYS.len()).prop_map(CondChoice::Present),
        3 => (0..KEYS.len()).prop_map(CondChoice::LiveRevision),
        1 => (0..KEYS.len(), 1_u64..20_u64)
            .prop_map(|(k, r)| CondChoice::ArbitraryRevision(k, r)),
        2 => (0..KEYS.len(), 0..RAW_TICKS.len())
            .prop_map(|(k, t)| CondChoice::AbsentOrExpiredTick(k, t)),
        2 => (0..KEYS.len(), -5_i8..=5_i8)
            .prop_map(|(k, d)| CondChoice::AbsentOrExpiredNearClock(k, d)),
        4 => (0..KEYS.len()).prop_map(CondChoice::AbsentOrStoreExpired),
    ]
}

fn arb_expiry_choice() -> impl Strategy<Value = ExpiryChoice> {
    prop_oneof![
        2 => Just(ExpiryChoice::Never),
        2 => (0..RAW_TICKS.len()).prop_map(ExpiryChoice::AtTickIdx),
        2 => (-5_i8..=25_i8).prop_map(ExpiryChoice::AtClockOffset),
        4 => (0..TTLS.len()).prop_map(ExpiryChoice::AfterMsIdx),
    ]
}

fn arb_mut_choice() -> impl Strategy<Value = MutChoice> {
    prop_oneof![
        4 => (
            0..KEYS.len(),
            prop::collection::vec(any::<u8>(), 0..12),
            arb_expiry_choice(),
        )
            .prop_map(|(key_idx, val, expiry)| MutChoice::Put {
                key_idx,
                val,
                expiry,
            }),
        2 => (0..KEYS.len()).prop_map(MutChoice::Delete),
        1 => arb_range_choice().prop_map(MutChoice::DeleteRange),
    ]
}

fn arb_batch_choice() -> impl Strategy<Value = BatchChoice> {
    prop_oneof![
        2 => (
            0..TABLES.len(),
            prop::collection::vec(arb_cond_choice(), 1..=4),
        )
            .prop_map(|(table_idx, conds)| BatchChoice {
                table_idx,
                conds,
                muts: Vec::new(),
            }),
        5 => (
            0..TABLES.len(),
            prop::collection::vec(arb_cond_choice(), 0..=4),
            prop::collection::vec(arb_mut_choice(), 1..=4),
        )
            .prop_map(|(table_idx, conds, muts)| BatchChoice {
                table_idx,
                conds,
                muts,
            }),
    ]
}

fn arb_step_cmd() -> impl Strategy<Value = StepCmd> {
    prop_oneof![
        6 => prop_oneof![
            Just(0_u64),
            Just(1_u64),
            Just(5_u64),
            Just(10_u64),
            Just(50_u64),
            Just(250_u64),
        ]
        .prop_map(StepCmd::AdvanceClock),
        10 => arb_batch_choice().prop_map(StepCmd::SingleBatch),
        8 => prop::collection::vec(arb_batch_choice(), 0..=3).prop_map(StepCmd::MultiBatches),
        4 => (
            0..TABLES.len(),
            prop::collection::vec(arb_batch_choice(), 1..=3),
        )
            .prop_map(|(clear_table_idx, batches)| StepCmd::ProjectionRebuild {
                clear_table_idx,
                batches,
            }),
        4 => (0..TABLES.len(), arb_range_choice(), 1_usize..=4_usize).prop_map(
            |(table_idx, range, page_limit)| StepCmd::ScanEntries {
                table_idx,
                range,
                page_limit,
            },
        ),
        4 => (
            0..TABLES.len(),
            any::<bool>(),
            0..RAW_TICKS.len(),
            1_usize..=4_usize,
        )
            .prop_map(|(table_idx, use_clock_tick, tick_idx, page_limit)| {
                StepCmd::ScanExpired {
                    table_idx,
                    use_clock_tick,
                    tick_idx,
                    page_limit,
                }
            }),
        1 => Just(StepCmd::CloseAndReopen),
    ]
}

fn assert_rejection_matches(actual: &TableRejection, expected: &DumbBatchError) {
    match expected {
        DumbBatchError::Conflicts(expected_conflicts) => {
            let actual_conflicts: Vec<KeyConflict> = actual.conflicts().cloned().collect();
            assert_eq!(&actual_conflicts, expected_conflicts);
        }
        DumbBatchError::ExpiryOverflow { store_now, ttl_ms } => {
            assert_eq!(
                actual,
                &TableRejection::ExpiryOverflow {
                    store_now: *store_now,
                    ttl_ms: *ttl_ms,
                }
            );
            assert_eq!(actual.conflicts().count(), 0);
        }
    }
}

async fn verify_full_oracle_parity(store: &FjallStore, oracle: &DumbOracle) {
    for raw_table in TABLES {
        let tbl = sk(raw_table);
        for raw_key in KEYS {
            let got = store.get_entry(&tbl, &tk(raw_key)).await.unwrap();
            assert_eq!(got, oracle.expected_entry(raw_table, raw_key));
        }
        let scanned = collect_paged_entries(store, &tbl, &TableRange::all(), lim(2)).await;
        assert_eq!(scanned, oracle.expected_scan(raw_table, &TableRange::all()));

        for check_tick in [0, oracle.now_ms, u64::MAX] {
            let expired =
                collect_paged_expired(store, &tbl, ExpiryTick::from_raw(check_tick), None, lim(2))
                    .await;
            assert_eq!(
                expired,
                oracle.expected_expired(raw_table, check_tick, None)
            );
        }
    }
}

struct FjallTraceHarness {
    dir: TempDir,
    db_path: std::path::PathBuf,
    clock: Arc<ManualClock>,
    store: Option<FjallStore>,
    oracle: DumbOracle,
    ckpt_id: StreamKey,
    ckpt_rev: Option<NonZeroU64>,
    ckpt_schema: u32,
    cases_on_db: usize,
}

impl FjallTraceHarness {
    async fn fresh() -> Self {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("db");
        let clock = Arc::new(ManualClock::new(100));
        let store = open_fast_fjall(&db_path, &clock);
        let ckpt_id = sk(b"fjall-prop-ckpt");
        let ckpt_schema: u32 = 1;
        let init_state = ckpt_schema.to_be_bytes().to_vec();
        let ckpt_rev = Some(
            CheckpointStore::<Vec<u8>, GlobalSeq>::commit_checkpoint(
                &store,
                &ckpt_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: nz32(ckpt_schema),
                    position: GlobalSeq::INITIAL,
                    state: &init_state,
                    mode: CheckpointMode::Advance,
                },
            )
            .await
            .unwrap(),
        );
        Self {
            dir,
            db_path,
            clock,
            store: Some(store),
            oracle: DumbOracle {
                tables: BTreeMap::new(),
                revision: 0,
                now_ms: 100,
            },
            ckpt_id,
            ckpt_rev,
            ckpt_schema,
            cases_on_db: 0,
        }
    }

    async fn prepare_case(&mut self) {
        if self.store.is_none() || self.cases_on_db >= 32 {
            if let Some(prev) = self.store.take() {
                let _ = prev.close().await;
            }
            *self = Self::fresh().await;
            return;
        }
        let store = self.store.as_ref().unwrap();
        let mut clear_builder = TableBatch::builder();
        clear_builder.delete_range(TableRange::all());
        let clear_batch = clear_builder.build().unwrap();
        let table_keys = TABLES.map(sk);
        let scoped: Vec<ScopedTableBatch<'_>> = table_keys
            .iter()
            .map(|table| ScopedTableBatch {
                table,
                batch: &clear_batch,
            })
            .collect();
        store.commit_table_batches(&scoped).await.unwrap();
        self.oracle.tables.clear();
        self.oracle.now_ms = 100;
        self.clock.set_ms(100);
    }

    async fn run_case(&mut self, steps: &[StepCmd]) {
        self.prepare_case().await;
        self.cases_on_db += 1;

        for step in steps {
            match step {
                StepCmd::AdvanceClock(delta) => {
                    self.oracle.advance_clock(*delta);
                    assert_eq!(self.clock.advance_ms(*delta).as_raw(), self.oracle.now_ms);
                }
                StepCmd::SingleBatch(spec) => {
                    let store = self.store.as_ref().unwrap();
                    let (tbl, batch) = spec.materialize(&self.oracle, false);
                    let actual = store.commit_table_batch(&tbl, &batch).await;
                    let expected = self.oracle.apply_single(tbl.as_bytes(), &batch);
                    match (actual, expected) {
                        (Ok(act_c), Ok(exp_c)) => assert_eq!(act_c, exp_c),
                        (Err(TableError::Rejected(rej)), Err(exp_e)) => {
                            assert_rejection_matches(&rej, &exp_e);
                        }
                        (act, exp) => {
                            panic!("single batch mismatch: actual={act:?}, expected={exp:?}")
                        }
                    }
                }
                StepCmd::MultiBatches(specs) => {
                    let store = self.store.as_ref().unwrap();
                    let materialized: Vec<(StreamKey, TableBatch)> = specs
                        .iter()
                        .map(|s| s.materialize(&self.oracle, false))
                        .collect();
                    let scoped: Vec<ScopedTableBatch<'_>> = materialized
                        .iter()
                        .map(|(table, batch)| ScopedTableBatch { table, batch })
                        .collect();

                    let mut seen = BTreeSet::new();
                    let duplicate = materialized
                        .iter()
                        .find(|(t, _)| !seen.insert(t.as_bytes().to_vec()))
                        .map(|(t, _)| t.clone());

                    let actual = store.commit_table_batches(&scoped).await;
                    if let Some(dup_tbl) = duplicate {
                        assert!(matches!(
                            actual,
                            Err(TableBatchesError::DuplicateTable { table }) if table == dup_tbl
                        ));
                    } else {
                        let expected = self.oracle.apply_scoped(&[], &materialized);
                        match (actual, expected) {
                            (Ok(act_vec), Ok(exp_vec)) => assert_eq!(act_vec, exp_vec),
                            (
                                Err(TableBatchesError::TableRejected { table, rejection }),
                                Err((exp_tbl, exp_err)),
                            ) => {
                                assert_eq!(table, exp_tbl);
                                assert_rejection_matches(&rejection, &exp_err);
                            }
                            (act, exp) => {
                                panic!("multi batch mismatch: actual={act:?}, expected={exp:?}")
                            }
                        }
                    }
                }
                StepCmd::ProjectionRebuild {
                    clear_table_idx,
                    batches,
                } => {
                    let store = self.store.as_ref().unwrap();
                    let clear_raw = TABLES[*clear_table_idx].to_vec();
                    let clear_sk = sk(&clear_raw);
                    let mut distinct_specs = Vec::new();
                    let mut used_tables = BTreeSet::new();
                    for b in batches {
                        if used_tables.insert(b.table_idx) {
                            distinct_specs
                                .push(b.materialize(&self.oracle, b.table_idx == *clear_table_idx));
                        }
                    }
                    let scoped: Vec<ScopedTableBatch<'_>> = distinct_specs
                        .iter()
                        .map(|(table, batch)| ScopedTableBatch { table, batch })
                        .collect();
                    let next_schema = self.ckpt_schema.saturating_add(1);
                    let state = next_schema.to_be_bytes().to_vec();
                    let actual = AtomicProjectionStore::<GlobalSeq>::commit_checkpoint_with_tables(
                        store,
                        &self.ckpt_id,
                        CheckpointWrite {
                            expected: self.ckpt_rev,
                            schema_version: nz32(next_schema),
                            position: GlobalSeq::INITIAL,
                            state: &state,
                            mode: CheckpointMode::Rebuild,
                        },
                        &[&clear_sk],
                        &scoped,
                    )
                    .await;
                    let expected = self
                        .oracle
                        .apply_scoped(std::slice::from_ref(&clear_raw), &distinct_specs);
                    match (actual, expected) {
                        (Ok(new_ckpt_rev), Ok(_)) => {
                            self.ckpt_rev = Some(new_ckpt_rev);
                            self.ckpt_schema = next_schema;
                        }
                        (
                            Err(AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
                                table,
                                rejection,
                            })),
                            Err((exp_tbl, exp_err)),
                        ) => {
                            assert_eq!(table, exp_tbl);
                            assert_rejection_matches(&rejection, &exp_err);
                        }
                        (act, exp) => {
                            panic!("projection rebuild mismatch: actual={act:?}, expected={exp:?}")
                        }
                    }
                }
                StepCmd::ScanEntries {
                    table_idx,
                    range,
                    page_limit,
                } => {
                    let store = self.store.as_ref().unwrap();
                    let raw_tbl = TABLES[*table_idx];
                    let built_range = range.build();
                    let got =
                        collect_paged_entries(store, &sk(raw_tbl), &built_range, lim(*page_limit))
                            .await;
                    assert_eq!(got, self.oracle.expected_scan(raw_tbl, &built_range));
                }
                StepCmd::ScanExpired {
                    table_idx,
                    use_clock_tick,
                    tick_idx,
                    page_limit,
                } => {
                    let store = self.store.as_ref().unwrap();
                    let raw_tbl = TABLES[*table_idx];
                    let cutoff = if *use_clock_tick {
                        self.oracle.now_ms
                    } else {
                        RAW_TICKS[*tick_idx]
                    };
                    let got = collect_paged_expired(
                        store,
                        &sk(raw_tbl),
                        ExpiryTick::from_raw(cutoff),
                        None,
                        lim(*page_limit),
                    )
                    .await;
                    assert_eq!(got, self.oracle.expected_expired(raw_tbl, cutoff, None));
                }
                StepCmd::CloseAndReopen => {
                    let prev = self.store.take().unwrap();
                    prev.close().await.unwrap();
                    let reopened = open_fast_fjall(&self.db_path, &self.clock);
                    verify_full_oracle_parity(&reopened, &self.oracle).await;
                    self.store = Some(reopened);
                }
            }
        }

        verify_full_oracle_parity(self.store.as_ref().unwrap(), &self.oracle).await;
        assert!(self.dir.path().exists());
    }

    async fn finish(mut self) {
        if let Some(store) = self.store.take() {
            store.close().await.unwrap();
        }
    }
}

#[test]
fn prop_cycle_b_fjall_zero_shared_code_oracle_40_steps_with_reopen() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
        cases: 256,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let strategy = proptest::collection::vec(arb_step_cmd(), 40..=40);
    let harness = core::cell::RefCell::new(rt.block_on(FjallTraceHarness::fresh()));
    let run_res = runner.run(&strategy, |steps| {
        rt.block_on(harness.borrow_mut().run_case(&steps));
        Ok(())
    });
    rt.block_on(harness.into_inner().finish());
    run_res.unwrap();
}

// ═══════════════════════════════════════════════════════════════════════════
// Hostile Edge, Backward Clock Reopen, Overflow Atomicity, & Rebuild Attacks
// ═══════════════════════════════════════════════════════════════════════════

/// Backward wall-clock / reopen clock clamp check:
/// Writes a row with `EntryExpiry::AfterMs(60_000)` at `t = 1_000_000` (`expires_at = 1_060_000`),
/// plus a shorter lease `EntryExpiry::AfterMs(10_000)` (`expires_at = 1_010_000`) that is ALREADY
/// observed expired at `t = 1_020_000` before close, then closes and reopens `FjallStore` with a
/// fresh `ClockSource` starting at `t = 500_000` (simulating NTP backward jump across restart).
#[tokio::test]
async fn backward_wall_clock_across_reopen_preserves_index_integrity_and_exposes_unclamped_lease_stretch()
 {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("db");
    let leases = sk(b"ntp-leases");
    let guarded = sk(b"ntp-guarded");

    let clock_before = Arc::new(ManualClock::new(1_000_000));
    let store = FjallStore::builder(&db_path)
        .durability(Durability::SyncAll)
        .with_clock(Arc::<ManualClock>::clone(&clock_before))
        .open()
        .unwrap();

    let mut write_leases = TableBatch::builder();
    write_leases
        .put_expiring(
            tk(b"active-60s"),
            Bytes::from_static(b"holder-1"),
            EntryExpiry::AfterMs(nz64(60_000)),
        )
        .put_expiring(
            tk(b"short-10s"),
            Bytes::from_static(b"holder-short"),
            EntryExpiry::AfterMs(nz64(10_000)),
        );
    let committed_initial = store
        .commit_table_batch(&leases, &write_leases.build().unwrap())
        .await
        .unwrap();
    assert_eq!(committed_initial.last_revision, Some(nz64(2)));

    // Advance to t = 1_020_000 before restart: `short-10s` (expires_at = 1_010_000) is EXPIRED
    // and admits a condition-only `AbsentOrStoreExpired` guard without being overwritten.
    clock_before.set_ms(1_020_000);
    let mut check_expired = TableBatch::builder();
    check_expired.expect(tk(b"short-10s"), ExpectedEntry::AbsentOrStoreExpired);
    let mut mark_observed = TableBatch::builder();
    mark_observed.put(
        tk(b"observed"),
        Bytes::from_static(b"expired-before-reboot"),
        None,
    );
    let (chk_b, mark_b) = (
        check_expired.build().unwrap(),
        mark_observed.build().unwrap(),
    );
    store
        .commit_table_batches(&[
            ScopedTableBatch {
                table: &leases,
                batch: &chk_b,
            },
            ScopedTableBatch {
                table: &guarded,
                batch: &mark_b,
            },
        ])
        .await
        .unwrap();
    store.close().await.unwrap();

    // Reopen with a new ClockSource starting at t = 500_000 (NTP backward jump across restart).
    let clock_after = Arc::new(ManualClock::new(500_000));
    let reopened = FjallStore::builder(&db_path)
        .durability(Durability::SyncAll)
        .with_clock(Arc::<ManualClock>::clone(&clock_after))
        .open()
        .unwrap();

    // 1. Stored absolute expiry ticks are intact (1_060_000 and 1_010_000), zero corruption.
    let active_row = reopened
        .get_entry(&leases, &tk(b"active-60s"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active_row.expires_at, Some(ExpiryTick::from_raw(1_060_000)));
    assert_eq!(active_row.revision, nz64(1));

    // 2. Because FjallStore saves NO clock high-water mark on disk (`builder.rs` / `README.md`),
    //    `store_now` is unclamped at 500_000:
    //    - `active-60s` refuses `AbsentOrStoreExpired` even after 60_000 ms of post-restart time
    //      (`t = 560_000`), stretching a 60s lease to 560_000 ms remaining!
    //    - `short-10s` (already observed expired at t = 1_020_000 before restart!) revives and
    //      refuses `AbsentOrStoreExpired` with `KeyConflict` at t = 500_000!
    let mut claim_active = TableBatch::builder();
    claim_active
        .expect(tk(b"active-60s"), ExpectedEntry::AbsentOrStoreExpired)
        .put_expiring(
            tk(b"active-60s"),
            Bytes::from_static(b"holder-2"),
            EntryExpiry::AfterMs(nz64(60_000)),
        );
    let claim_active_built = claim_active.build().unwrap();

    for post_reboot_now in [500_000_u64, 560_000_u64, 1_059_999_u64] {
        clock_after.set_ms(post_reboot_now);
        let refused = reopened
            .commit_table_batch(&leases, &claim_active_built)
            .await
            .unwrap_err();
        assert!(matches!(
            refused,
            TableError::Rejected(TableRejection::Conflict {
                first: KeyConflict {
                    expected: ExpectedEntry::AbsentOrStoreExpired,
                    actual: Some(rev),
                    ..
                },
                ref rest,
            }) if rev == nz64(1) && rest.is_empty()
        ));
    }

    clock_after.set_ms(500_000);
    let revived_refusal = reopened
        .commit_table_batch(&leases, &chk_b)
        .await
        .unwrap_err();
    assert!(matches!(
        revived_refusal,
        TableError::Rejected(TableRejection::Conflict {
            first: KeyConflict {
                expected: ExpectedEntry::AbsentOrStoreExpired,
                actual: Some(rev),
                ..
            },
            ..
        }) if rev == nz64(2)
    ));

    // 3. Writing a new `AfterMs(60_000)` row at `t = 500_000` stores `expires_at = 560_000`
    //    with monotonic revision 4 (> 3), and overwriting `active-60s` cleanly updates
    //    `state_expiry` without leaving an orphaned `1_060_000` index entry.
    let mut post_reboot_put = TableBatch::builder();
    post_reboot_put
        .put_expiring(
            tk(b"new-at-500k"),
            Bytes::from_static(b"fresh"),
            EntryExpiry::AfterMs(nz64(60_000)),
        )
        .put_expiring(
            tk(b"active-60s"),
            Bytes::from_static(b"overwritten"),
            EntryExpiry::AfterMs(nz64(30_000)),
        );
    let post_committed = reopened
        .commit_table_batch(&leases, &post_reboot_put.build().unwrap())
        .await
        .unwrap();
    assert_eq!(post_committed.last_revision, Some(nz64(5)));
    reopened.close().await.unwrap();

    // Verify `state_expiry` index consistency across another reopen.
    let verified = FjallStore::builder(&db_path)
        .durability(Durability::SyncAll)
        .with_clock(clock_after)
        .open()
        .unwrap();
    let due_all = verified
        .scan_expired_entries(
            &leases,
            ExpiryTick::from_raw(u64::MAX),
            None,
            ScanLimit::MAX,
        )
        .await
        .unwrap();
    let expiries: Vec<(Vec<u8>, Option<u64>)> = due_all
        .entries
        .iter()
        .map(|e| {
            (
                e.key.as_bytes().to_vec(),
                e.expires_at.map(ExpiryTick::as_raw),
            )
        })
        .collect();
    assert_eq!(
        expiries,
        vec![
            (b"active-60s".to_vec(), Some(530_000)),
            (b"new-at-500k".to_vec(), Some(560_000)),
            (b"short-10s".to_vec(), Some(1_010_000)),
        ]
    );
    verified.close().await.unwrap();
}

#[tokio::test]
async fn same_batch_double_put_expiring_same_tick_keeps_expiry_index_intact_across_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("db");
    let clock = Arc::new(ManualClock::new(5_000));
    let store = FjallStore::builder(&db_path)
        .with_clock(Arc::<ManualClock>::clone(&clock))
        .open()
        .unwrap();
    let table = sk(b"double-put-same-expiry");

    // Both puts in one batch resolve against the single `store_now = 5_000` reading to `5_100`,
    // exercising `tx.remove(state_expiry, (5_100, k))` immediately followed by
    // `tx.insert(state_expiry, (5_100, k), [])` in the same Fjall write transaction!
    let mut batch = TableBatch::builder();
    batch
        .put_expiring(
            tk(b"k"),
            Bytes::from_static(b"first"),
            EntryExpiry::AfterMs(nz64(100)),
        )
        .put_expiring(
            tk(b"k"),
            Bytes::from_static(b"second"),
            EntryExpiry::AfterMs(nz64(100)),
        );
    let committed = store
        .commit_table_batch(&table, &batch.build().unwrap())
        .await
        .unwrap();
    assert_eq!(committed.last_revision, Some(nz64(2)));
    store.flush().await.unwrap();
    store.close().await.unwrap();

    let reopened = FjallStore::builder(&db_path)
        .with_clock(clock)
        .open()
        .unwrap();
    let expired = reopened
        .scan_expired_entries(&table, ExpiryTick::from_raw(5_100), None, ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(expired.entries.len(), 1);
    assert_eq!(expired.entries[0].value.as_ref(), b"second");
    assert_eq!(expired.entries[0].revision, nz64(2));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn multi_table_expiry_overflow_and_rebuild_rollback_persist_cleanly_across_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("db");
    let clock = Arc::new(ManualClock::new(2_000));
    let store = FjallStore::builder(&db_path)
        .durability(Durability::SyncAll)
        .with_clock(Arc::<ManualClock>::clone(&clock))
        .open()
        .unwrap();

    let t1 = sk(b"fjall-t1");
    let t2 = sk(b"fjall-t2");
    let ckpt = sk(b"fjall-ckpt");

    let mut seed1 = TableBatch::builder();
    seed1.put_expiring(
        tk(b"keep"),
        Bytes::from_static(b"orig"),
        EntryExpiry::AfterMs(nz64(500)),
    );
    let mut seed2 = TableBatch::builder();
    seed2.put_expiring(
        tk(b"guard"),
        Bytes::from_static(b"held"),
        EntryExpiry::AfterMs(nz64(100)),
    );
    let (s1_b, s2_b) = (seed1.build().unwrap(), seed2.build().unwrap());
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
        .await
        .unwrap();

    let state_v1 = b"s1".to_vec();
    let ckpt_rev1 = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: None,
            schema_version: nz32(1),
            position: Version::INITIAL,
            state: &state_v1,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[],
    )
    .await
    .unwrap();

    // 1. Multi-table `AfterMs(NonZeroU64::MAX)` on Table 2 rolls back Table 1 AND revision counter!
    let mut b1 = TableBatch::builder();
    b1.delete(tk(b"keep"))
        .put(tk(b"leaked"), Bytes::from_static(b"no"), None);
    let mut b2 = TableBatch::builder();
    b2.put_expiring(
        tk(b"ov"),
        Bytes::from_static(b"boom"),
        EntryExpiry::AfterMs(NonZeroU64::MAX),
    );
    let (b1_b, b2_b) = (b1.build().unwrap(), b2.build().unwrap());
    let err = store
        .commit_table_batches(&[
            ScopedTableBatch {
                table: &t1,
                batch: &b1_b,
            },
            ScopedTableBatch {
                table: &t2,
                batch: &b2_b,
            },
        ])
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::ExpiryOverflow {
                ttl_ms: NonZeroU64::MAX,
                ..
            },
        } if *table == t2
    ));

    // 2. Projection rebuild clearing T1 while T2's read-only `AbsentOrStoreExpired` fails at t = 2_099
    //    rolls back the clear of T1!
    clock.set_ms(2_099);
    let mut rb_t1 = TableBatch::builder();
    rb_t1
        .expect(tk(b"keep"), ExpectedEntry::Absent)
        .put_expiring(
            tk(b"rebuilt"),
            Bytes::from_static(b"v2"),
            EntryExpiry::AfterMs(nz64(1_000)),
        );
    let mut chk_t2 = TableBatch::builder();
    chk_t2.expect(tk(b"guard"), ExpectedEntry::AbsentOrStoreExpired);
    let (rb_t1_b, chk_t2_b) = (rb_t1.build().unwrap(), chk_t2.build().unwrap());
    let state_v2 = b"s2".to_vec();

    let rb_err = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: Some(ckpt_rev1),
            schema_version: nz32(2),
            position: Version::new(2).unwrap(),
            state: &state_v2,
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
                batch: &chk_t2_b,
            },
        ],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        rb_err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::Conflict { .. },
        }) if *table == t2
    ));
    store.close().await.unwrap();

    // Reopen and verify Table 1 still holds `keep` at revision 1, checkpoint still at schema 1,
    // and once clock reaches 2_100, rebuild commits with exact next revision 3!
    clock.set_ms(2_100);
    let reopened = FjallStore::builder(&db_path)
        .durability(Durability::SyncAll)
        .with_clock(Arc::<ManualClock>::clone(&clock))
        .open()
        .unwrap();
    let kept = reopened
        .get_entry(&t1, &tk(b"keep"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.revision, nz64(1));
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(&reopened, &ckpt, nz32(1))
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: ckpt_rev1,
            position: Version::INITIAL,
            state: state_v1,
        }
    );

    let ckpt_rev2 = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &reopened,
        &ckpt,
        CheckpointWrite {
            expected: Some(ckpt_rev1),
            schema_version: nz32(2),
            position: Version::new(2).unwrap(),
            state: &state_v2,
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
                batch: &chk_t2_b,
            },
        ],
    )
    .await
    .unwrap();
    assert!(ckpt_rev2 > ckpt_rev1);
    let rebuilt_row = reopened
        .get_entry(&t1, &tk(b"rebuilt"))
        .await
        .unwrap()
        .unwrap();
    // Seed assigned revisions 1 and 2; neither rejected commit burned a revision, so rebuilt gets 3!
    assert_eq!(rebuilt_row.revision, nz64(3));
    assert_eq!(rebuilt_row.expires_at, Some(ExpiryTick::from_raw(3_100)));
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_fjall_write_skew_and_same_key_upgrade_vs_condition_only() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("db");
    let clock = Arc::new(ManualClock::new(500));
    let store = Arc::new(
        FjallStore::builder(&db_path)
            .durability(Durability::Buffered)
            .with_clock(Arc::<ManualClock>::clone(&clock))
            .open()
            .unwrap(),
    );

    for round in 0_u8..12_u8 {
        let t1 = sk(&[b'w', b'1', round]);
        let t2 = sk(&[b'w', b'2', round]);
        let barrier = Arc::new(Barrier::new(2));

        let s1 = Arc::clone(&store);
        let b1 = Arc::clone(&barrier);
        let (t1_a, t2_a) = (t1.clone(), t2.clone());
        let tx1 = tokio::spawn(async move {
            let mut c = TableBatch::builder();
            c.expect(tk(b"slot"), ExpectedEntry::AbsentOrStoreExpired);
            let mut w = TableBatch::builder();
            w.put_expiring(
                tk(b"slot"),
                Bytes::from_static(b"a"),
                EntryExpiry::AfterMs(nz64(1_000)),
            );
            let (cb, wb) = (c.build().unwrap(), w.build().unwrap());
            b1.wait().await;
            s1.commit_table_batches(&[
                ScopedTableBatch {
                    table: &t1_a,
                    batch: &cb,
                },
                ScopedTableBatch {
                    table: &t2_a,
                    batch: &wb,
                },
            ])
            .await
        });

        let s2 = Arc::clone(&store);
        let b2 = Arc::clone(&barrier);
        let (t1_b, t2_b) = (t1.clone(), t2.clone());
        let tx2 = tokio::spawn(async move {
            let mut c = TableBatch::builder();
            c.expect(tk(b"slot"), ExpectedEntry::AbsentOrStoreExpired);
            let mut w = TableBatch::builder();
            w.put_expiring(
                tk(b"slot"),
                Bytes::from_static(b"b"),
                EntryExpiry::AfterMs(nz64(1_000)),
            );
            let (cb, wb) = (c.build().unwrap(), w.build().unwrap());
            b2.wait().await;
            s2.commit_table_batches(&[
                ScopedTableBatch {
                    table: &t2_b,
                    batch: &cb,
                },
                ScopedTableBatch {
                    table: &t1_b,
                    batch: &wb,
                },
            ])
            .await
        });

        let r1 = tx1.await.unwrap();
        let r2 = tx2.await.unwrap();
        assert_eq!(usize::from(r1.is_ok()) + usize::from(r2.is_ok()), 1);
    }

    let owned = Arc::try_unwrap(store).ok().unwrap();
    owned.close().await.unwrap();
}

/// LOOP 2 RE-ATTACK (`mnesis-fjall`):
/// Verifies `FjallStoreBuilder::with_clock` survives type-changing `.streams_config(...)` and
/// `.events_config(...)` transitions across `EntryExpiry::AfterMs` + `ExpectedEntry::AbsentOrStoreExpired`
/// boundaries and `close()` + reopen!
#[tokio::test]
async fn loop2_fjall_builder_streams_and_events_config_preserve_custom_clock_across_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("db");
    let clock = Arc::new(ManualClock::new(5_000));

    let store = FjallStore::builder(&db_path)
        .durability(Durability::Buffered)
        .with_clock(Arc::<ManualClock>::clone(&clock))
        .streams_config(|opts| opts)
        .events_config(|opts| opts)
        .open()
        .unwrap();

    let tbl = sk(b"loop2-fjall-builder-clock");
    let mut seed = TableBatch::builder();
    seed.put_expiring(
        tk(b"lease"),
        Bytes::from_static(b"owner-1"),
        EntryExpiry::AfterMs(nz64(250)),
    );
    store
        .commit_table_batch(&tbl, &seed.build().unwrap())
        .await
        .unwrap();

    let seeded = store.get_entry(&tbl, &tk(b"lease")).await.unwrap().unwrap();
    assert_eq!(seeded.expires_at, Some(ExpiryTick::from_raw(5_250)));

    // At 5_249, `AbsentOrStoreExpired` MUST still reject!
    clock.set_ms(5_249);
    let mut takeover = TableBatch::builder();
    takeover
        .expect(tk(b"lease"), ExpectedEntry::AbsentOrStoreExpired)
        .put_expiring(
            tk(b"lease"),
            Bytes::from_static(b"owner-2"),
            EntryExpiry::AfterMs(nz64(300)),
        );
    let takeover_b = takeover.build().unwrap();
    assert!(matches!(
        store.commit_table_batch(&tbl, &takeover_b).await,
        Err(TableError::Rejected(TableRejection::Conflict { .. }))
    ));
    store.close().await.unwrap();

    // Reopen through `.streams_config(...).events_config(...)` at exact boundary 5_250 -> takeover commits!
    clock.set_ms(5_250);
    let reopened = FjallStore::builder(&db_path)
        .durability(Durability::Buffered)
        .with_clock(Arc::<ManualClock>::clone(&clock))
        .streams_config(|opts| opts)
        .events_config(|opts| opts)
        .open()
        .unwrap();
    let committed = reopened
        .commit_table_batch(&tbl, &takeover_b)
        .await
        .unwrap();
    assert_eq!(committed.last_revision, Some(nz64(2)));
    let updated = reopened
        .get_entry(&tbl, &tk(b"lease"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.value.as_ref(), b"owner-2");
    assert_eq!(updated.expires_at, Some(ExpiryTick::from_raw(5_550)));
    reopened.close().await.unwrap();
}
