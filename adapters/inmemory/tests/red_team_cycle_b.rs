//! Clean-room Red-Team Cycle B adversarial suite for `mnesis-inmemory`:
//! - Zero-shared-code `BTreeMap` + virtual-clock reference model (`proptest`, 256 cases × 40 steps)
//!   exercising `ExpectedEntry::{Absent, Present, Revision, AbsentOrExpired, AbsentOrStoreExpired}`
//!   (condition-only and combined with mutations on same/different keys), `EntryExpiry::{AtTick, AfterMs}`,
//!   multi-table `commit_table_batches`, `commit_checkpoint_with_tables`, `scan_entries`,
//!   `scan_expired_entries`, and `ManualClock::advance_ms`.
//! - Hostile edge, overflow atomicity, projection rebuild rollback/commit, and concurrency attacks.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::cognitive_complexity,
    reason = "adversarial red-team property and concurrency test assertions"
)]

use core::num::{NonZeroU32, NonZeroU64};
use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use mnesis::Version;
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore};
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointStore, CheckpointWrite,
};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, EntryExpiry, EntryHead,
    ExpectedEntry, ExpiredCursor, ExpiryTick, KeyCondition, KeyConflict, MAX_TABLE_SCAN_BYTES,
    ManualClock, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError,
    TableEntry, TableError, TableKey, TableMutation, TableRange, TableRejection, check_all,
    check_all_at,
};
use proptest::prelude::*;
use tokio::sync::Barrier;

const TABLES: [&[u8]; 4] = [b"t0", b"t0\x00", b"t1", b"\xff\x00"];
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

// ═══════════════════════════════════════════════════════════════════════════
// Zero-Shared-Code Dumb BTreeMap + Virtual Clock Reference Model
// ═══════════════════════════════════════════════════════════════════════════

type DumbRow = (Vec<u8>, u64, Option<u64>);
type DumbTable = BTreeMap<Vec<u8>, DumbRow>;

#[derive(Clone, Debug, Default)]
struct DumbOracle {
    /// `table_bytes -> key_bytes -> (value_bytes, revision_u64, expires_at_u64)`
    tables: BTreeMap<Vec<u8>, DumbTable>,
    /// Store-wide monotonic revision counter (`0` before any put).
    revision: u64,
    /// Virtual clock reading in milliseconds.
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

// ═══════════════════════════════════════════════════════════════════════════
// Paged Scan Helpers & Proptest Command Generator (40 Steps × 256 Cases)
// ═══════════════════════════════════════════════════════════════════════════

async fn collect_paged_entries(
    store: &InMemoryStore,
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
    store: &InMemoryStore,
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
        // Condition-only batches (0 mutations, 1..=4 conditions)
        2 => (
            0..TABLES.len(),
            prop::collection::vec(arb_cond_choice(), 1..=4),
        )
            .prop_map(|(table_idx, conds)| BatchChoice {
                table_idx,
                conds,
                muts: Vec::new(),
            }),
        // Combined condition + mutation batches (including same-key condition + mutation)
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
        3 => prop_oneof![
            Just(0_u64),
            Just(1_u64),
            Just(5_u64),
            Just(10_u64),
            Just(50_u64),
            Just(250_u64),
        ]
        .prop_map(StepCmd::AdvanceClock),
        5 => arb_batch_choice().prop_map(StepCmd::SingleBatch),
        4 => prop::collection::vec(arb_batch_choice(), 0..=3).prop_map(StepCmd::MultiBatches),
        2 => (
            0..TABLES.len(),
            prop::collection::vec(arb_batch_choice(), 1..=3),
        )
            .prop_map(|(clear_table_idx, batches)| StepCmd::ProjectionRebuild {
                clear_table_idx,
                batches,
            }),
        2 => (0..TABLES.len(), arb_range_choice(), 1_usize..=4_usize).prop_map(
            |(table_idx, range, page_limit)| StepCmd::ScanEntries {
                table_idx,
                range,
                page_limit,
            },
        ),
        2 => (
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

async fn verify_full_oracle_parity(store: &InMemoryStore, oracle: &DumbOracle) {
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

async fn execute_trace(steps: &[StepCmd]) {
    let clock = Arc::new(ManualClock::new(100));
    let store = InMemoryStore::new().with_clock(Arc::<ManualClock>::clone(&clock));
    let mut oracle = DumbOracle {
        tables: BTreeMap::new(),
        revision: 0,
        now_ms: 100,
    };
    let ckpt_id = sk(b"prop-ckpt");
    let mut ckpt_schema: u32 = 1;
    let init_state = ckpt_schema.to_be_bytes().to_vec();
    let mut ckpt_rev = Some(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::commit_checkpoint(
            &store,
            &ckpt_id,
            CheckpointWrite {
                expected: None,
                schema_version: nz32(ckpt_schema),
                position: InMemoryAllPos::INITIAL,
                state: &init_state,
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap(),
    );

    for step in steps {
        match step {
            StepCmd::AdvanceClock(delta) => {
                oracle.advance_clock(*delta);
                assert_eq!(clock.advance_ms(*delta).as_raw(), oracle.now_ms);
            }
            StepCmd::SingleBatch(spec) => {
                let (tbl, batch) = spec.materialize(&oracle, false);
                let actual = store.commit_table_batch(&tbl, &batch).await;
                let expected = oracle.apply_single(tbl.as_bytes(), &batch);
                match (actual, expected) {
                    (Ok(act_c), Ok(exp_c)) => assert_eq!(act_c, exp_c),
                    (Err(TableError::Rejected(rej)), Err(exp_e)) => {
                        assert_rejection_matches(&rej, &exp_e);
                    }
                    (act, exp) => panic!("single batch mismatch: actual={act:?}, expected={exp:?}"),
                }
            }
            StepCmd::MultiBatches(specs) => {
                let materialized: Vec<(StreamKey, TableBatch)> = specs
                    .iter()
                    .map(|s| s.materialize(&oracle, false))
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
                    let expected = oracle.apply_scoped(&[], &materialized);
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
                let clear_raw = TABLES[*clear_table_idx].to_vec();
                let clear_sk = sk(&clear_raw);
                let mut distinct_specs = Vec::new();
                let mut used_tables = BTreeSet::new();
                for b in batches {
                    if used_tables.insert(b.table_idx) {
                        distinct_specs
                            .push(b.materialize(&oracle, b.table_idx == *clear_table_idx));
                    }
                }
                let scoped: Vec<ScopedTableBatch<'_>> = distinct_specs
                    .iter()
                    .map(|(table, batch)| ScopedTableBatch { table, batch })
                    .collect();
                let next_schema = ckpt_schema.saturating_add(1);
                let state = next_schema.to_be_bytes().to_vec();
                let actual =
                    AtomicProjectionStore::<InMemoryAllPos>::commit_checkpoint_with_tables(
                        &store,
                        &ckpt_id,
                        CheckpointWrite {
                            expected: ckpt_rev,
                            schema_version: nz32(next_schema),
                            position: InMemoryAllPos::INITIAL,
                            state: &state,
                            mode: CheckpointMode::Rebuild,
                        },
                        &[&clear_sk],
                        &scoped,
                    )
                    .await;
                let expected =
                    oracle.apply_scoped(std::slice::from_ref(&clear_raw), &distinct_specs);
                match (actual, expected) {
                    (Ok(new_ckpt_rev), Ok(_)) => {
                        ckpt_rev = Some(new_ckpt_rev);
                        ckpt_schema = next_schema;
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
                let raw_tbl = TABLES[*table_idx];
                let built_range = range.build();
                let got =
                    collect_paged_entries(&store, &sk(raw_tbl), &built_range, lim(*page_limit))
                        .await;
                assert_eq!(got, oracle.expected_scan(raw_tbl, &built_range));
            }
            StepCmd::ScanExpired {
                table_idx,
                use_clock_tick,
                tick_idx,
                page_limit,
            } => {
                let raw_tbl = TABLES[*table_idx];
                let cutoff = if *use_clock_tick {
                    oracle.now_ms
                } else {
                    RAW_TICKS[*tick_idx]
                };
                let got = collect_paged_expired(
                    &store,
                    &sk(raw_tbl),
                    ExpiryTick::from_raw(cutoff),
                    None,
                    lim(*page_limit),
                )
                .await;
                assert_eq!(got, oracle.expected_expired(raw_tbl, cutoff, None));
            }
        }
    }

    verify_full_oracle_parity(&store, &oracle).await;
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn prop_cycle_b_inmemory_zero_shared_code_oracle_40_steps(
        steps in proptest::collection::vec(arb_step_cmd(), 40..=40)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(execute_trace(&steps));
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Hostile Edge, Overflow Atomicity, Rebuild Atomicity, & Concurrency Attacks
// ═══════════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn multi_table_expiry_overflow_leaves_table1_uncommitted_and_revision_uncorrupted() {
    let clock = Arc::new(ManualClock::new(500));
    let store = InMemoryStore::new().with_clock(Arc::<ManualClock>::clone(&clock));
    let t1 = sk(b"overflow-t1");
    let t2 = sk(b"overflow-t2");

    let mut seed = TableBatch::builder();
    seed.put(
        tk(b"existing"),
        Bytes::from_static(b"keep"),
        Some(ExpiryTick::from_raw(900)),
    );
    let seeded = store
        .commit_table_batch(&t1, &seed.build().unwrap())
        .await
        .unwrap();
    assert_eq!(seeded.last_revision, Some(nz64(1)));

    let mut b1 = TableBatch::builder();
    b1.delete(tk(b"existing"))
        .put(tk(b"sneaky"), Bytes::from_static(b"must-not-land"), None);
    let b1_built = b1.build().unwrap();

    let mut b2 = TableBatch::builder();
    b2.put_expiring(
        tk(b"overflow-key"),
        Bytes::from_static(b"boom"),
        EntryExpiry::AfterMs(NonZeroU64::MAX),
    );
    let b2_built = b2.build().unwrap();

    let err = store
        .commit_table_batches(&[
            ScopedTableBatch {
                table: &t1,
                batch: &b1_built,
            },
            ScopedTableBatch {
                table: &t2,
                batch: &b2_built,
            },
        ])
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::ExpiryOverflow {
                store_now,
                ttl_ms: NonZeroU64::MAX,
            },
        } if *table == t2 && store_now == ExpiryTick::from_raw(500)
    ));

    // Table 1 must still have `existing` at revision 1 and must NOT have `sneaky`.
    let kept = store
        .get_entry(&t1, &tk(b"existing"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.revision, nz64(1));
    assert_eq!(kept.value.as_ref(), b"keep");
    assert_eq!(store.get_entry(&t1, &tk(b"sneaky")).await.unwrap(), None);
    assert_eq!(
        store.get_entry(&t2, &tk(b"overflow-key")).await.unwrap(),
        None
    );

    // Revision counter must be completely uncorrupted (next put receives exact revision 2).
    let mut probe = TableBatch::builder();
    probe.put(tk(b"probe"), Bytes::from_static(b"ok"), None);
    let after = store
        .commit_table_batch(&t2, &probe.build().unwrap())
        .await
        .unwrap();
    assert_eq!(after.last_revision, Some(nz64(2)));
}

#[tokio::test]
async fn checkpoint_rebuild_clear_t1_expect_t2_and_after_ms_on_t1_rollback_and_commit() {
    let clock = Arc::new(ManualClock::new(10_000));
    let store = InMemoryStore::new().with_clock(Arc::<ManualClock>::clone(&clock));
    let t1 = sk(b"proj-t1");
    let t2 = sk(b"proj-t2");
    let ckpt = sk(b"proj-ckpt");
    let s1 = nz32(1);
    let s2 = nz32(2);

    let mut seed1 = TableBatch::builder();
    seed1
        .put(tk(b"old-row"), Bytes::from_static(b"v1"), None)
        .put_expiring(
            tk(b"old-ttl"),
            Bytes::from_static(b"v1-ttl"),
            EntryExpiry::AfterMs(nz64(500)),
        );
    let mut seed2 = TableBatch::builder();
    seed2.put_expiring(
        tk(b"lease-guard"),
        Bytes::from_static(b"owner-a"),
        EntryExpiry::AfterMs(nz64(200)),
    );
    let s1_b = seed1.build().unwrap();
    let s2_b = seed2.build().unwrap();
    let seeded = store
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
    let guard_rev = seeded[1].last_revision.unwrap();
    assert_eq!(guard_rev, nz64(3));

    let state_v1 = b"ckpt-s1".to_vec();
    let ckpt_rev1 = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: None,
            schema_version: s1,
            position: Version::INITIAL,
            state: &state_v1,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[],
    )
    .await
    .unwrap();

    // 1. Rollback: T2 read-only `AbsentOrStoreExpired` fails at t = 10_199 (lease expires at 10_200).
    clock.set_ms(10_199);
    let mut rebuild_t1 = TableBatch::builder();
    rebuild_t1
        .expect(tk(b"old-row"), ExpectedEntry::Absent)
        .put_expiring(
            tk(b"rebuilt"),
            Bytes::from_static(b"v2"),
            EntryExpiry::AfterMs(nz64(1_000)),
        );
    let rb_t1 = rebuild_t1.build().unwrap();

    let mut guard_t2_expired = TableBatch::builder();
    guard_t2_expired.expect(tk(b"lease-guard"), ExpectedEntry::AbsentOrStoreExpired);
    let g_t2_exp = guard_t2_expired.build().unwrap();

    let state_v2 = b"ckpt-s2".to_vec();
    let failed = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: Some(ckpt_rev1),
            schema_version: s2,
            position: Version::new(2).unwrap(),
            state: &state_v2,
            mode: CheckpointMode::Rebuild,
        },
        &[&t1],
        &[
            ScopedTableBatch {
                table: &t1,
                batch: &rb_t1,
            },
            ScopedTableBatch {
                table: &t2,
                batch: &g_t2_exp,
            },
        ],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        failed,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::Conflict { ref first, ref rest },
        }) if *table == t2 && first.actual == Some(guard_rev) && rest.is_empty()
    ));

    // T1 must NOT have been cleared, expiry index intact, checkpoint still at schema 1.
    assert_eq!(
        store
            .scan_entries(&t1, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(&store, &ckpt, s1)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: ckpt_rev1,
            position: Version::INITIAL,
            state: state_v1,
        }
    );

    // 2. Rollback: T1 hits ExpiryOverflow while T2 read-only Revision(guard_rev) holds!
    let mut overflow_t1 = TableBatch::builder();
    overflow_t1.put_expiring(
        tk(b"rebuilt"),
        Bytes::from_static(b"v2"),
        EntryExpiry::AfterMs(NonZeroU64::MAX),
    );
    let ov_t1 = overflow_t1.build().unwrap();
    let mut guard_t2_rev = TableBatch::builder();
    guard_t2_rev.expect(tk(b"lease-guard"), ExpectedEntry::Revision(guard_rev));
    let g_t2_rev = guard_t2_rev.build().unwrap();

    let ov_err = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: Some(ckpt_rev1),
            schema_version: s2,
            position: Version::new(2).unwrap(),
            state: &state_v2,
            mode: CheckpointMode::Rebuild,
        },
        &[&t1],
        &[
            ScopedTableBatch {
                table: &t1,
                batch: &ov_t1,
            },
            ScopedTableBatch {
                table: &t2,
                batch: &g_t2_rev,
            },
        ],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        ov_err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::ExpiryOverflow { .. },
        }) if *table == t1
    ));
    assert_eq!(
        store
            .scan_entries(&t1, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );

    // 3. Commit at exact expiry boundary t = 10_200: T1 cleared, AfterMs resolved to 11_200,
    //    T2 checked-only row retains exact revision 3!
    clock.advance_ms(1);
    let ckpt_rev2 = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: Some(ckpt_rev1),
            schema_version: s2,
            position: Version::new(2).unwrap(),
            state: &state_v2,
            mode: CheckpointMode::Rebuild,
        },
        &[&t1],
        &[
            ScopedTableBatch {
                table: &t1,
                batch: &rb_t1,
            },
            ScopedTableBatch {
                table: &t2,
                batch: &g_t2_exp,
            },
        ],
    )
    .await
    .unwrap();
    assert!(ckpt_rev2 > ckpt_rev1);

    let t1_rows = store
        .scan_entries(&t1, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap()
        .entries;
    assert_eq!(t1_rows.len(), 1);
    assert_eq!(t1_rows[0].key, tk(b"rebuilt"));
    assert_eq!(t1_rows[0].revision, nz64(4));
    assert_eq!(t1_rows[0].expires_at, Some(ExpiryTick::from_raw(11_200)));

    let t2_guard_after = store
        .get_entry(&t2, &tk(b"lease-guard"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t2_guard_after.revision, guard_rev);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_two_table_write_skew_and_delete_range_vs_condition_only() {
    let clock = Arc::new(ManualClock::new(1_000));
    let store = Arc::new(InMemoryStore::new().with_clock(Arc::<ManualClock>::clone(&clock)));

    // 1. Cross-order two-table write skew on absent rows AND just-expired rows
    for round in 0_u8..16_u8 {
        let t1 = sk(&[b's', b'1', round]);
        let t2 = sk(&[b's', b'2', round]);
        if round % 2 == 1 {
            let mut expire_seed = TableBatch::builder();
            expire_seed.put_expiring(
                tk(b"k"),
                Bytes::from_static(b"old"),
                EntryExpiry::AtTick(ExpiryTick::from_raw(1_000)),
            );
            let sb = expire_seed.build().unwrap();
            store
                .commit_table_batches(&[
                    ScopedTableBatch {
                        table: &t1,
                        batch: &sb,
                    },
                    ScopedTableBatch {
                        table: &t2,
                        batch: &sb,
                    },
                ])
                .await
                .unwrap();
        }

        let barrier = Arc::new(Barrier::new(2));
        let s_a = Arc::clone(&store);
        let b_a = Arc::clone(&barrier);
        let (t1_a, t2_a) = (t1.clone(), t2.clone());
        let tx1 = tokio::spawn(async move {
            let mut chk = TableBatch::builder();
            chk.expect(tk(b"k"), ExpectedEntry::AbsentOrStoreExpired);
            let mut wr = TableBatch::builder();
            wr.put_expiring(
                tk(b"k"),
                Bytes::from_static(b"tx1"),
                EntryExpiry::AfterMs(nz64(5_000)),
            );
            let (cb, wb) = (chk.build().unwrap(), wr.build().unwrap());
            b_a.wait().await;
            s_a.commit_table_batches(&[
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

        let s_b = Arc::clone(&store);
        let b_b = Arc::clone(&barrier);
        let (t1_b, t2_b) = (t1.clone(), t2.clone());
        let tx2 = tokio::spawn(async move {
            let mut chk = TableBatch::builder();
            chk.expect(tk(b"k"), ExpectedEntry::AbsentOrStoreExpired);
            let mut wr = TableBatch::builder();
            wr.put_expiring(
                tk(b"k"),
                Bytes::from_static(b"tx2"),
                EntryExpiry::AfterMs(nz64(5_000)),
            );
            let (cb, wb) = (chk.build().unwrap(), wr.build().unwrap());
            b_b.wait().await;
            s_b.commit_table_batches(&[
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
        assert_eq!(
            usize::from(r1.is_ok()) + usize::from(r2.is_ok()),
            1,
            "write skew violated in round {round}: r1={r1:?}, r2={r2:?}"
        );
    }

    // 2. DeleteRange racing against condition-only `expect(k_inside_range, Revision(r))`
    for round in 0_u8..16_u8 {
        let t_range = sk(&[b'd', b'r', round]);
        let t_side = sk(&[b'd', b's', round]);
        let mut seed = TableBatch::builder();
        seed.put(tk(b"p/item"), Bytes::from_static(b"v"), None);
        let rev = store
            .commit_table_batch(&t_range, &seed.build().unwrap())
            .await
            .unwrap()
            .last_revision
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let s_del = Arc::clone(&store);
        let b_del = Arc::clone(&barrier);
        let tr_del = t_range.clone();
        let deleter = tokio::spawn(async move {
            let mut dr = TableBatch::builder();
            dr.delete_range(TableRange::prefix(b"p/").unwrap());
            let built = dr.build().unwrap();
            b_del.wait().await;
            s_del.commit_table_batch(&tr_del, &built).await
        });

        let s_chk = Arc::clone(&store);
        let b_chk = Arc::clone(&barrier);
        let (range_for_chk, side_for_chk) = (t_range.clone(), t_side.clone());
        let checker = tokio::spawn(async move {
            let mut c = TableBatch::builder();
            c.expect(tk(b"p/item"), ExpectedEntry::Revision(rev));
            let mut w = TableBatch::builder();
            w.put(tk(b"witness"), Bytes::from_static(b"ok"), None);
            let (cb, wb) = (c.build().unwrap(), w.build().unwrap());
            b_chk.wait().await;
            s_chk
                .commit_table_batches(&[
                    ScopedTableBatch {
                        table: &range_for_chk,
                        batch: &cb,
                    },
                    ScopedTableBatch {
                        table: &side_for_chk,
                        batch: &wb,
                    },
                ])
                .await
        });

        let del_res = deleter.await.unwrap().unwrap();
        assert_eq!(del_res.deleted_entries, 1);
        let chk_res = checker.await.unwrap();
        let witness = store.get_entry(&t_side, &tk(b"witness")).await.unwrap();
        if chk_res.is_ok() {
            assert!(witness.is_some());
        } else {
            assert!(witness.is_none());
            assert!(matches!(
                chk_res,
                Err(TableBatchesError::TableRejected {
                    rejection: TableRejection::Conflict {
                        first: KeyConflict { actual: None, .. },
                        ..
                    },
                    ..
                })
            ));
        }
    }
}

#[tokio::test]
async fn scan_byte_budget_and_rejection_boundaries_kill_arithmetic_mutants() {
    let store = InMemoryStore::new();
    let table = sk(b"byte-budget");

    // 1. Entry size right at MAX_TABLE_SCAN_BYTES succeeds; + 1 byte rejects EntryTooLarge.
    let key_4 = tk(b"four");
    let exact_val_len = MAX_TABLE_SCAN_BYTES - key_4.as_bytes().len();
    let mut ok_max = TableBatch::builder();
    ok_max.put(key_4.clone(), Bytes::from(vec![b'x'; exact_val_len]), None);
    store
        .commit_table_batch(&table, &ok_max.build().unwrap())
        .await
        .unwrap();

    let mut over_max = TableBatch::builder();
    over_max.put(
        key_4.clone(),
        Bytes::from(vec![b'x'; exact_val_len + 1]),
        None,
    );
    let err = store
        .commit_table_batch(&table, &over_max.build().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        TableError::Rejected(TableRejection::EntryTooLarge {
            actual,
            limit: MAX_TABLE_SCAN_BYTES,
        }) if actual == MAX_TABLE_SCAN_BYTES + 1
    ));

    // 2. Two half-budget rows whose combined key+value == MAX_TABLE_SCAN_BYTES fit in 1 page,
    //    while a 3rd 2-byte row spills to page 2.
    let t_two = sk(b"exact-two-rows");
    let k1 = tk(b"1");
    let k2 = tk(b"2");
    let k3 = tk(b"3");
    let half_val = (MAX_TABLE_SCAN_BYTES / 2) - 1;
    for k in [&k1, &k2] {
        let mut b = TableBatch::builder();
        b.put(k.clone(), Bytes::from(vec![b'a'; half_val]), None);
        store
            .commit_table_batch(&t_two, &b.build().unwrap())
            .await
            .unwrap();
    }
    let two_fit = store
        .scan_entries(&t_two, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(two_fit.entries.len(), 2);
    assert_eq!(two_fit.next_after, None);

    let mut b3 = TableBatch::builder();
    b3.put(k3.clone(), Bytes::from_static(b"z"), None);
    store
        .commit_table_batch(&t_two, &b3.build().unwrap())
        .await
        .unwrap();
    let spilled = store
        .scan_entries(&t_two, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(spilled.entries.len(), 2);
    assert_eq!(spilled.next_after, Some(k2));

    // 3. Advance checkpoint mode with non-empty `tables_to_clear` rejects InvalidRebuild.
    let state = Vec::new();
    let inv_rb = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &sk(b"c"),
        CheckpointWrite {
            expected: None,
            schema_version: nz32(1),
            position: Version::INITIAL,
            state: &state,
            mode: CheckpointMode::Advance,
        },
        &[&t_two],
        &[],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        inv_rb,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::InvalidRebuild)
    ));

    // 4. `check_all` / `check_all_at` zero-clock vs custom-clock & `conflicts()` non-conflict variants.
    let cond = KeyCondition {
        key: tk(b"k"),
        expected: ExpectedEntry::AbsentOrStoreExpired,
    };
    let head_zero = Some(EntryHead {
        revision: nz64(1),
        expires_at: Some(ExpiryTick::from_raw(0)),
    });
    let head_one = Some(EntryHead {
        revision: nz64(1),
        expires_at: Some(ExpiryTick::from_raw(1)),
    });
    assert!(
        check_all(std::slice::from_ref(&cond), |_| Ok::<_, TableRejection>(
            head_zero
        ))
        .is_ok()
    );
    assert!(
        check_all(std::slice::from_ref(&cond), |_| Ok::<_, TableRejection>(
            head_one
        ))
        .is_err()
    );
    assert!(
        check_all_at(
            std::slice::from_ref(&cond),
            ExpiryTick::from_raw(1),
            |_| Ok::<_, TableRejection>(head_one),
        )
        .is_ok()
    );
    assert_eq!(TableRejection::RevisionOverflow.conflicts().count(), 0);
}

#[test]
fn table_rejection_conflicts_yields_all_conflicts_in_order_and_empty_otherwise() {
    let c1 = KeyConflict {
        key: tk(b"z-first"),
        expected: ExpectedEntry::Absent,
        actual: Some(nz64(1)),
    };
    let c2 = KeyConflict {
        key: tk(b"a-second"),
        expected: ExpectedEntry::Present,
        actual: None,
    };
    let c3 = KeyConflict {
        key: tk(b"m-third"),
        expected: ExpectedEntry::AbsentOrStoreExpired,
        actual: Some(nz64(9)),
    };
    let multi = TableRejection::Conflict {
        first: c1.clone(),
        rest: vec![c2.clone(), c3.clone()],
    };
    let listed: Vec<&KeyConflict> = multi.conflicts().collect();
    assert_eq!(listed, vec![&c1, &c2, &c3]);

    let single = TableRejection::Conflict {
        first: c2.clone(),
        rest: Vec::new(),
    };
    assert_eq!(single.conflicts().collect::<Vec<_>>(), vec![&c2]);

    for non_conflict in [
        TableRejection::RevisionOverflow,
        TableRejection::EntryTooLarge {
            actual: 17,
            limit: 16,
        },
        TableRejection::ExpiryOverflow {
            store_now: ExpiryTick::from_raw(5),
            ttl_ms: nz64(u64::MAX),
        },
    ] {
        assert_eq!(non_conflict.conflicts().count(), 0);
    }
}

/// `[TRAP-10]` 64-operation mixed batch locking exact declaration-order semantics across
/// contiguous `Put` runs (reverse-lexicographic keys + adjacent same-key overwrites),
/// contiguous `Delete` runs (duplicate + absent keys), `DeleteRange` barriers, and
/// `Put -> Delete -> Put -> Delete` same-key cycles.
#[tokio::test]
async fn trap10_64_op_mixed_contiguous_puts_deletes_and_delete_range_ordering() {
    let clock = Arc::new(ManualClock::new(10_000));
    let store = InMemoryStore::new().with_clock(Arc::<ManualClock>::clone(&clock));
    let table = sk(b"trap10-64-ops");

    let mut seed = TableBatch::builder();
    seed.put(tk(b"pfx/seed-1"), Bytes::from_static(b"s1"), None)
        .put(tk(b"pfx/seed-2"), Bytes::from_static(b"s2"), None)
        .put(tk(b"pre-del"), Bytes::from_static(b"pd"), None);
    store
        .commit_table_batch(&table, &seed.build().unwrap())
        .await
        .unwrap();

    let mut builder = TableBatch::builder();
    // Ops 1..=20: 20 contiguous puts in reverse lexicographic order ("rev/19" .. "rev/00").
    for idx in (0_u8..20_u8).rev() {
        let key = TableKey::try_from(format!("rev/{idx:02}").into_bytes()).unwrap();
        builder.put(key, Bytes::copy_from_slice(&[idx]), None);
    }
    // Ops 21..=26: 6 contiguous puts with adjacent same-key overwrites + prefix victims.
    builder
        .put(
            tk(b"dup/a"),
            Bytes::from_static(b"v1"),
            Some(ExpiryTick::from_raw(10)),
        )
        .put(tk(b"dup/a"), Bytes::from_static(b"v2"), None)
        .put_expiring(
            tk(b"dup/b"),
            Bytes::from_static(b"b1"),
            EntryExpiry::AfterMs(nz64(10_000)),
        )
        .put_expiring(
            tk(b"dup/b"),
            Bytes::from_static(b"b2"),
            EntryExpiry::AtTick(ExpiryTick::from_raw(777)),
        )
        .put(
            tk(b"pfx/temp-1"),
            Bytes::from_static(b"t1"),
            Some(ExpiryTick::from_raw(5)),
        )
        .put(tk(b"pfx/temp-2"), Bytes::from_static(b"t2"), None);
    // Ops 27..=32: 6 contiguous deletes (duplicate delete, newly-put keys, absent keys).
    builder
        .delete(tk(b"pre-del"))
        .delete(tk(b"pre-del"))
        .delete(tk(b"rev/05"))
        .delete(tk(b"rev/15"))
        .delete(tk(b"never-existed-1"))
        .delete(tk(b"never-existed-2"));
    // Op 33: DeleteRange barrier removing 4 `"pfx/*"` rows (2 seeded + 2 in-batch).
    builder.delete_range(TableRange::prefix(b"pfx/").unwrap());
    // Ops 34..=37: 4 interleaved Put -> Delete -> Put -> Delete on `"cycle/k"`.
    builder
        .put(tk(b"cycle/k"), Bytes::from_static(b"c1"), None)
        .delete(tk(b"cycle/k"))
        .put(
            tk(b"cycle/k"),
            Bytes::from_static(b"c2"),
            Some(ExpiryTick::from_raw(50)),
        )
        .delete(tk(b"cycle/k"));
    // Ops 38..=57: 20 contiguous puts after DeleteRange, recreating `"pfx/temp-1"` & `"rev/05"`.
    builder
        .put(
            tk(b"pfx/temp-1"),
            Bytes::from_static(b"reborn"),
            Some(ExpiryTick::from_raw(999)),
        )
        .put(tk(b"rev/05"), Bytes::from_static(b"reborn-05"), None);
    for idx in 0_u8..18_u8 {
        let key = TableKey::try_from(format!("post/{idx:02}").into_bytes()).unwrap();
        let val = Bytes::copy_from_slice(&[100 + idx]);
        match idx % 4 {
            0 => builder.put(key, val, None),
            1 => builder.put(key, val, Some(ExpiryTick::from_raw(0))),
            2 => builder.put(key, val, Some(ExpiryTick::from_raw(u64::MAX))),
            _ => builder.put_expiring(key, val, EntryExpiry::AfterMs(nz64(60_000))),
        };
    }
    // Ops 58..=64: 7 trailing contiguous deletes so final op is a Delete, not a Put.
    builder
        .delete(tk(b"post/00"))
        .delete(tk(b"post/01"))
        .delete(tk(b"post/02"))
        .delete(tk(b"post/02"))
        .delete(tk(b"dup/a"))
        .delete(tk(b"absent-tail-1"))
        .delete(tk(b"absent-tail-2"));

    let batch = builder.build().unwrap();
    assert_eq!(batch.mutations().len(), 64);

    let committed = store.commit_table_batch(&table, &batch).await.unwrap();
    assert_eq!(committed.deleted_entries, 13);

    let rows = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap()
        .entries;
    assert_eq!(rows.len(), 36);

    let post_17 = store
        .get_entry(&table, &tk(b"post/17"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.last_revision, Some(post_17.revision));

    let dup_b = store
        .get_entry(&table, &tk(b"dup/b"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dup_b.value.as_ref(), b"b2");
    assert_eq!(dup_b.expires_at, Some(ExpiryTick::from_raw(777)));
    assert_eq!(store.get_entry(&table, &tk(b"dup/a")).await.unwrap(), None);
    assert_eq!(
        store.get_entry(&table, &tk(b"cycle/k")).await.unwrap(),
        None
    );

    let reborn_pfx = store
        .get_entry(&table, &tk(b"pfx/temp-1"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reborn_pfx.value.as_ref(), b"reborn");
    assert_eq!(reborn_pfx.expires_at, Some(ExpiryTick::from_raw(999)));

    let rev_19 = store
        .get_entry(&table, &tk(b"rev/19"))
        .await
        .unwrap()
        .unwrap();
    let rev_00 = store
        .get_entry(&table, &tk(b"rev/00"))
        .await
        .unwrap()
        .unwrap();
    let rev_05 = store
        .get_entry(&table, &tk(b"rev/05"))
        .await
        .unwrap()
        .unwrap();
    assert!(rev_19.revision < rev_00.revision);
    assert!(rev_00.revision < reborn_pfx.revision);
    assert!(reborn_pfx.revision < rev_05.revision);
    assert!(rev_05.revision < post_17.revision);
}

/// LOOP 2 RE-ATTACK (`mnesis-inmemory`):
/// Exact inclusive store-clock expiry boundary (`expires_at == store_now` passes
/// `AbsentOrStoreExpired`; `expires_at == store_now + 1` rejects) inside atomic
/// `commit_checkpoint_with_tables`, plus `ExpiryOverflow` preserving the store-wide revision
/// counter across multi-table and projection commits.
#[tokio::test]
async fn loop2_inmemory_atomic_projection_store_clock_boundary_and_expiry_overflow_revision_conservation()
 {
    let clock = Arc::new(ManualClock::new(1_000));
    let store = InMemoryStore::new().with_clock(Arc::<ManualClock>::clone(&clock));
    let t_lease = sk(b"loop2-im-lease");
    let t_out = sk(b"loop2-im-out");
    let ckpt = sk(b"loop2-im-ckpt");

    let mut seed = TableBatch::builder();
    seed.put_expiring(
        tk(b"gate"),
        Bytes::from_static(b"held"),
        EntryExpiry::AfterMs(nz64(500)),
    );
    let r1 = store
        .commit_table_batch(&t_lease, &seed.build().unwrap())
        .await
        .unwrap()
        .last_revision
        .unwrap();
    assert_eq!(r1, nz64(1));

    // At t = 1_499 (`expires_at = 1_500 > 1_499`), atomic projection commit MUST reject!
    clock.set_ms(1_499);
    let mut chk = TableBatch::builder();
    chk.expect(tk(b"gate"), ExpectedEntry::AbsentOrStoreExpired);
    let mut overflow_batch = TableBatch::builder();
    overflow_batch.put_expiring(
        tk(b"row"),
        Bytes::from_static(b"v"),
        EntryExpiry::AfterMs(NonZeroU64::MAX),
    );
    let (chk_b, overflow_built) = (chk.build().unwrap(), overflow_batch.build().unwrap());
    let state1 = b"s1".to_vec();

    let conflict_err = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: None,
            schema_version: nz32(1),
            position: Version::INITIAL,
            state: &state1,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[
            ScopedTableBatch {
                table: &t_lease,
                batch: &chk_b,
            },
            ScopedTableBatch {
                table: &t_out,
                batch: &overflow_built,
            },
        ],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        conflict_err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::Conflict { .. },
        }) if *table == t_lease
    ));

    // At exact boundary t = 1_500 (`expires_at == store_now`), `chk` passes and `wr_ov` hits
    // `ExpiryOverflow` without burning revision 2 or writing checkpoint!
    clock.set_ms(1_500);
    let ov_err = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: None,
            schema_version: nz32(1),
            position: Version::INITIAL,
            state: &state1,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[
            ScopedTableBatch {
                table: &t_lease,
                batch: &chk_b,
            },
            ScopedTableBatch {
                table: &t_out,
                batch: &overflow_built,
            },
        ],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        ov_err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::ExpiryOverflow {
                store_now,
                ttl_ms: NonZeroU64::MAX,
            },
        }) if *table == t_out && store_now == ExpiryTick::from_raw(1_500)
    ));
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(&store, &ckpt, nz32(1))
            .await
            .unwrap(),
        CheckpointHydrated::Absent
    );

    // Valid projection commit at t = 1_500 MUST receive revision 2 (no burned revision!).
    let mut valid_batch = TableBatch::builder();
    valid_batch.put_expiring(
        tk(b"row"),
        Bytes::from_static(b"v-ok"),
        EntryExpiry::AfterMs(nz64(250)),
    );
    let valid_built = valid_batch.build().unwrap();
    AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        &store,
        &ckpt,
        CheckpointWrite {
            expected: None,
            schema_version: nz32(1),
            position: Version::INITIAL,
            state: &state1,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[
            ScopedTableBatch {
                table: &t_lease,
                batch: &chk_b,
            },
            ScopedTableBatch {
                table: &t_out,
                batch: &valid_built,
            },
        ],
    )
    .await
    .unwrap();

    let out_entry = store.get_entry(&t_out, &tk(b"row")).await.unwrap().unwrap();
    assert_eq!(out_entry.revision, nz64(2));
    assert_eq!(out_entry.expires_at, Some(ExpiryTick::from_raw(1_750)));
}
