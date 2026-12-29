//! Clean-room Red-Team Cycle B adversarial verification suite for `mnesis-postgres` (PostgreSQL 18.6):
//! - Zero-shared-code dumb `BTreeMap` reference model running deterministic 40-step multi-table
//!   command sequences against live PostgreSQL 18.6.
//! - Hostile live `READ COMMITTED` concurrency & forced-schedule lock attacks:
//!   1. Same-batch condition + mutation lock upgrade (`expect(k, Revision(r))` + `put(k, ...)`)
//!      racing against condition-only `expect(k, Revision(r))` (forced schedule + multi-round).
//!   2. Two-table cross-order write skew (`AbsentOrStoreExpired` on BOTH absent rows AND
//!      just-expired rows under live PostgreSQL `READ COMMITTED`).
//!   3. `DeleteRange` racing against condition-only `expect(k_inside_range, Revision(r))` under
//!      live PostgreSQL `READ COMMITTED`.
//!   4. Multi-table `EntryExpiry::AfterMs(NonZeroU64::MAX)` `TableRejection::ExpiryOverflow`
//!      atomicity & revision sequence preservation (`red_witness_*` when sequence burned!).
//!   5. `commit_checkpoint_with_tables` (`CheckpointMode::Rebuild` clearing `T1` while checking
//!      read-only `expect` on `T2` and writing `EntryExpiry::AfterMs` on `T1`) rollback & commit,
//!      plus `red_witness_*` for stale pre-lock-wait server clock in `projection.rs`!

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::cognitive_complexity,
    reason = "adversarial red-team live PostgreSQL integration test assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

#[allow(
    dead_code,
    reason = "shared scratch helper exposes options for secondary pools"
)]
#[path = "support/scratch.rs"]
mod scratch;

#[path = "support/table_lock.rs"]
mod table_lock;

#[cfg(feature = "projection")]
use core::num::NonZeroU32;
use core::num::NonZeroU64;
use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
#[cfg(feature = "projection")]
use mnesis_postgres::PgAllPos;
use mnesis_postgres::{PostgresSessionLimits, PostgresStore};
use mnesis_store::StreamKey;
#[cfg(feature = "projection")]
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
#[cfg(feature = "projection")]
use mnesis_store::table::{AtomicCheckpointError, AtomicProjectionStore};
use mnesis_store::table::{
    CommittedBatch, EntryExpiry, ExpectedEntry, ExpiryTick, KeyConflict, ScanLimit,
    ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError, TableError, TableKey,
    TableMutation, TableRange, TableRejection,
};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Barrier;
use tokio::time::{sleep, timeout};

const PG_TABLES: [&[u8]; 4] = [b"pg0", b"pg0\x00", b"pg1", b"\xff\x01"];
const PG_KEYS: [&[u8]; 8] = [
    b"a",
    b"a\x00",
    b"a\x01",
    b"a\xff",
    b"b",
    b"\x00\xff",
    b"\xff",
    b"\xff\xff",
];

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

#[cfg(feature = "projection")]
const fn nz32(raw: u32) -> NonZeroU32 {
    NonZeroU32::new(raw).unwrap()
}

async fn patient_pool(scratch: &scratch::Scratch, max_conns: u32, app_name: &str) -> PgPool {
    let session = PostgresSessionLimits::new(
        Duration::from_secs(10),
        Duration::from_secs(20),
        Duration::from_secs(30),
        Duration::from_secs(1),
    )
    .unwrap();
    PgPoolOptions::new()
        .max_connections(max_conns)
        .after_connect(move |conn, _| Box::pin(session.apply(conn)))
        .connect_with(scratch.options.clone().application_name(app_name))
        .await
        .unwrap()
}

async fn server_now_ms(pool: &PgPool) -> u64 {
    let raw: i64 =
        sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(pool)
            .await
            .unwrap();
    u64::try_from(raw).unwrap()
}

async fn wait_for_advisory_waiters(pool: &PgPool, expected_waiters: i64) {
    timeout(Duration::from_secs(5), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
                 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting == expected_waiters {
                return;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("expected sessions must block on advisory lock");
}

async fn wait_for_app_lock_wait(pool: &PgPool, app_name: &str, expected: i64) {
    timeout(Duration::from_secs(5), async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 \
                 AND datname = current_database() AND wait_event_type = 'Lock'",
            )
            .bind(app_name)
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting == expected {
                return;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("expected application session to block on lock");
}

// ═══════════════════════════════════════════════════════════════════════════
// 1. Zero-Shared-Code Dumb BTreeMap Reference Model on Live PostgreSQL 18.6
// ═══════════════════════════════════════════════════════════════════════════

struct SplitMix64(u64);

impl SplitMix64 {
    const fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn choose(&mut self, upper: usize) -> usize {
        usize::try_from(self.next_u64() % u64::try_from(upper).unwrap()).unwrap()
    }
}

type PgDumbRow = (Vec<u8>, NonZeroU64, Option<u64>);
type PgDumbTable = BTreeMap<Vec<u8>, PgDumbRow>;

#[derive(Default)]
struct PgDumbOracle {
    tables: BTreeMap<Vec<u8>, PgDumbTable>,
    max_rev: u64,
    seen_revs: BTreeSet<NonZeroU64>,
}

fn pg_dumb_in_range(key: &[u8], range: &TableRange) -> bool {
    let lo_ok = match range.start() {
        Bound::Unbounded => true,
        Bound::Included(lo) => key >= lo.as_bytes(),
        Bound::Excluded(lo) => key > lo.as_bytes(),
    };
    let hi_ok = match range.end() {
        Bound::Unbounded => true,
        Bound::Included(hi) => key <= hi.as_bytes(),
        Bound::Excluded(hi) => key < hi.as_bytes(),
    };
    lo_ok && hi_ok
}

impl PgDumbOracle {
    /// Evaluates conditions where `AbsentOrStoreExpired` only targets rows whose expiry
    /// is strictly outside `[now_floor, now_ceil]` (`<= 1_000` clearly expired, or `>= 9_000_000_000_000`
    /// clearly live against 2026 UNIX ms ~`1_766_000_000_000`), so the oracle is 100% deterministic
    /// with zero shared code!
    fn eval_conditions(
        &self,
        table: &[u8],
        batch: &TableBatch,
        approx_server_ms: u64,
    ) -> Vec<KeyConflict> {
        let rows = self.tables.get(table);
        let mut conflicts = Vec::new();
        for cond in batch.conditions() {
            let found = rows.and_then(|m| m.get(cond.key.as_bytes()));
            let ok = match cond.expected {
                ExpectedEntry::Absent => found.is_none(),
                ExpectedEntry::Present => found.is_some(),
                ExpectedEntry::Revision(r) => found.is_some_and(|(_, rev, _)| *rev == r),
                ExpectedEntry::AbsentOrExpired(as_of) => {
                    found.is_none_or(|(_, _, exp)| exp.is_some_and(|at| at <= as_of.as_raw()))
                }
                ExpectedEntry::AbsentOrStoreExpired => {
                    found.is_none_or(|(_, _, exp)| exp.is_some_and(|at| at <= approx_server_ms))
                }
                _ => unreachable!("unexpected ExpectedEntry"),
            };
            if !ok {
                conflicts.push(KeyConflict {
                    key: cond.key.clone(),
                    expected: cond.expected,
                    actual: found.map(|(_, rev, _)| *rev),
                });
            }
        }
        conflicts
    }

    async fn reconcile_table(
        &mut self,
        store: &PostgresStore,
        (table, batch): (&StreamKey, &TableBatch),
        committed: CommittedBatch,
        (before_ms, after_ms): (u64, u64),
    ) {
        let mut working = self
            .tables
            .get(table.as_bytes())
            .cloned()
            .unwrap_or_default();
        let mut expected_deleted = 0_u64;
        let mut expected_expiries: BTreeMap<Vec<u8>, Option<EntryExpiry>> = BTreeMap::new();
        let mut touched_puts: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut put_count = 0_usize;

        for mutation in batch.mutations() {
            match mutation {
                TableMutation::Put { key, value, expiry } => {
                    put_count += 1;
                    let k = key.as_bytes().to_vec();
                    touched_puts.insert(k.clone());
                    expected_expiries.insert(k.clone(), *expiry);
                    working.insert(k, (value.to_vec(), nz64(1), None));
                }
                TableMutation::Delete { key } => {
                    let k = key.as_bytes().to_vec();
                    touched_puts.remove(&k);
                    expected_expiries.remove(&k);
                    if working.remove(&k).is_some() {
                        expected_deleted += 1;
                    }
                }
                TableMutation::DeleteRange { range } => {
                    let doomed: Vec<Vec<u8>> = working
                        .keys()
                        .filter(|k| pg_dumb_in_range(k, range))
                        .cloned()
                        .collect();
                    for k in doomed {
                        touched_puts.remove(&k);
                        expected_expiries.remove(&k);
                        if working.remove(&k).is_some() {
                            expected_deleted += 1;
                        }
                    }
                }
            }
        }

        assert_eq!(committed.deleted_entries, expected_deleted);
        if put_count == 0 {
            assert_eq!(committed.last_revision, None);
        } else {
            let last_rev = committed.last_revision.unwrap();
            assert!(last_rev.get() > self.max_rev);
        }

        let prev_max = self.max_rev;
        let page = store
            .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), working.len());

        let mut synced = PgDumbTable::new();
        for entry in page.entries {
            let k = entry.key.as_bytes().to_vec();
            let (expected_val, old_rev, old_exp) = working.remove(&k).unwrap();
            assert_eq!(entry.value.as_ref(), expected_val.as_slice());
            if touched_puts.contains(&k) {
                assert!(entry.revision.get() > prev_max);
                assert!(self.seen_revs.insert(entry.revision));
                self.max_rev = self.max_rev.max(entry.revision.get());
                match expected_expiries.get(&k).copied().flatten() {
                    None => assert_eq!(entry.expires_at, None),
                    Some(EntryExpiry::AtTick(t)) => assert_eq!(entry.expires_at, Some(t)),
                    Some(EntryExpiry::AfterMs(ttl)) => {
                        let actual_raw = entry.expires_at.unwrap().as_raw();
                        assert!(
                            actual_raw >= before_ms + ttl.get()
                                && actual_raw <= after_ms + ttl.get(),
                            "AfterMs({ttl}) stored {actual_raw} outside [{}, {}]",
                            before_ms + ttl.get(),
                            after_ms + ttl.get()
                        );
                    }
                }
            } else {
                // Condition-only or untouched rows MUST keep their exact revision & expiry!
                assert_eq!(entry.revision, old_rev);
                assert_eq!(entry.expires_at.map(ExpiryTick::as_raw), old_exp);
            }
            synced.insert(
                k,
                (
                    expected_val,
                    entry.revision,
                    entry.expires_at.map(ExpiryTick::as_raw),
                ),
            );
        }
        if let Some(last_rev) = committed.last_revision {
            self.max_rev = self.max_rev.max(last_rev.get());
            self.seen_revs.insert(last_rev);
        }
        if synced.is_empty() {
            self.tables.remove(table.as_bytes());
        } else {
            self.tables.insert(table.as_bytes().to_vec(), synced);
        }
    }
}

fn gen_pg_batch(rng: &mut SplitMix64, oracle: &PgDumbOracle, tbl_idx: usize) -> TableBatch {
    let raw_tbl = PG_TABLES[tbl_idx];
    let mut builder = TableBatch::builder();
    let cond_count = rng.choose(4);
    let mut used = BTreeSet::new();
    for _ in 0..cond_count {
        let k_idx = rng.choose(PG_KEYS.len());
        if !used.insert(k_idx) {
            continue;
        }
        let existing = oracle
            .tables
            .get(raw_tbl)
            .and_then(|m| m.get(PG_KEYS[k_idx]));
        let expected = match rng.choose(6) {
            0 => ExpectedEntry::Absent,
            1 => ExpectedEntry::Present,
            2 => ExpectedEntry::Revision(existing.map_or_else(|| nz64(999_999), |r| r.1)),
            3 => ExpectedEntry::Revision(nz64(1 + (rng.next_u64() % 10))),
            4 => ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(500)),
            _ => {
                // Only emit `AbsentOrStoreExpired` when the row is absent, unexpiring,
                // clearly past (`<= 1_000`), or far-future (`>= 1_000_000_000_000` + 1 hr).
                ExpectedEntry::AbsentOrStoreExpired
            }
        };
        builder.expect(tk(PG_KEYS[k_idx]), expected);
    }

    let mut_count = if cond_count > 0 && rng.choose(4) == 0 {
        0
    } else {
        1 + rng.choose(3)
    };
    for _ in 0..mut_count {
        match rng.choose(5) {
            0..=2 => {
                let k_idx = rng.choose(PG_KEYS.len());
                let val_len = rng.choose(8);
                let val: Vec<u8> = (0..val_len)
                    .map(|_| u8::try_from(rng.next_u64() & 0xFF).unwrap())
                    .collect();
                match rng.choose(4) {
                    0 => {
                        builder.put(tk(PG_KEYS[k_idx]), Bytes::from(val), None);
                    }
                    1 => {
                        // Clearly-expired tick (<= 500) so `AbsentOrStoreExpired` sees it expired.
                        let tick = ExpiryTick::from_raw(rng.next_u64() % 501);
                        builder.put(tk(PG_KEYS[k_idx]), Bytes::from(val), Some(tick));
                    }
                    2 => {
                        let tick = ExpiryTick::from_raw(9_000_000_000_000);
                        builder.put_expiring(
                            tk(PG_KEYS[k_idx]),
                            Bytes::from(val),
                            EntryExpiry::AtTick(tick),
                        );
                    }
                    _ => {
                        // 1 hour AfterMs -> guaranteed live during test run.
                        builder.put_expiring(
                            tk(PG_KEYS[k_idx]),
                            Bytes::from(val),
                            EntryExpiry::AfterMs(nz64(3_600_000)),
                        );
                    }
                }
            }
            3 => {
                let k_idx = rng.choose(PG_KEYS.len());
                builder.delete(tk(PG_KEYS[k_idx]));
            }
            _ => {
                let p_idx = rng.choose(PG_KEYS.len());
                let range = TableRange::prefix(PG_KEYS[p_idx]).unwrap();
                builder.delete_range(range);
            }
        }
    }
    builder.build().unwrap()
}

#[tokio::test]
async fn pg_live_zero_shared_code_reference_model_40_step_sequences() {
    let Some(scratch) = scratch::Scratch::create("red_cycle_b_oracle").await else {
        return;
    };
    let store = PostgresStore::from_pool(scratch.control.clone())
        .await
        .unwrap();

    for seed in 0_u64..8_u64 {
        sqlx::raw_sql("TRUNCATE mnesis.state_entries")
            .execute(&scratch.control)
            .await
            .unwrap();
        let mut rng = SplitMix64(0xC0FF_EE00_0000_0000 ^ seed);
        let mut oracle = PgDumbOracle {
            tables: BTreeMap::new(),
            max_rev: oracle_current_seq(&scratch.control).await,
            seen_revs: BTreeSet::new(),
        };

        for _step in 0..40 {
            let before_ms = server_now_ms(&scratch.control).await;
            if rng.choose(2) == 0 {
                let t_idx = rng.choose(PG_TABLES.len());
                let tbl = sk(PG_TABLES[t_idx]);
                let batch = gen_pg_batch(&mut rng, &oracle, t_idx);
                let expected_conflicts = oracle.eval_conditions(tbl.as_bytes(), &batch, before_ms);
                let res = store.commit_table_batch(&tbl, &batch).await;
                let after_ms = server_now_ms(&scratch.control).await;
                if expected_conflicts.is_empty() {
                    let committed = res.unwrap();
                    oracle
                        .reconcile_table(&store, (&tbl, &batch), committed, (before_ms, after_ms))
                        .await;
                } else {
                    let Err(TableError::Rejected(rej)) = res else {
                        panic!("expected single-table conflict");
                    };
                    let got: Vec<KeyConflict> = rej.conflicts().cloned().collect();
                    assert_eq!(got, expected_conflicts);
                }
            } else {
                let count = 1 + rng.choose(3);
                let mut specs = Vec::new();
                let mut used_t = BTreeSet::new();
                for _ in 0..count {
                    let t_idx = rng.choose(PG_TABLES.len());
                    if used_t.insert(t_idx) {
                        let batch = gen_pg_batch(&mut rng, &oracle, t_idx);
                        specs.push((sk(PG_TABLES[t_idx]), batch));
                    }
                }
                let first_conflict = specs.iter().find_map(|(tbl, batch)| {
                    let c = oracle.eval_conditions(tbl.as_bytes(), batch, before_ms);
                    (!c.is_empty()).then(|| (tbl.clone(), c))
                });
                let scoped: Vec<ScopedTableBatch<'_>> = specs
                    .iter()
                    .map(|(table, batch)| ScopedTableBatch { table, batch })
                    .collect();
                let res = store.commit_table_batches(&scoped).await;
                let after_ms = server_now_ms(&scratch.control).await;
                if let Some((exp_tbl, exp_conflicts)) = first_conflict {
                    let Err(TableBatchesError::TableRejected { table, rejection }) = res else {
                        panic!("expected multi-table conflict");
                    };
                    assert_eq!(table, exp_tbl);
                    let got: Vec<KeyConflict> = rejection.conflicts().cloned().collect();
                    assert_eq!(got, exp_conflicts);
                } else {
                    let committed_vec = res.unwrap();
                    assert_eq!(committed_vec.len(), specs.len());
                    for ((tbl, batch), committed) in specs.iter().zip(committed_vec) {
                        oracle
                            .reconcile_table(&store, (tbl, batch), committed, (before_ms, after_ms))
                            .await;
                    }
                }
            }
        }

        // Verify full scan + expired scan parity across all tables at end of 40-step trace.
        for raw_tbl in PG_TABLES {
            let tbl = sk(raw_tbl);
            let page = store
                .scan_entries(&tbl, &TableRange::all(), ScanLimit::MAX)
                .await
                .unwrap();
            let expected_len = oracle.tables.get(raw_tbl).map_or(0, BTreeMap::len);
            assert_eq!(page.entries.len(), expected_len);

            let exp_page = store
                .scan_expired_entries(&tbl, ExpiryTick::from_raw(1_000), None, lim(2))
                .await
                .unwrap();
            for entry in &exp_page.entries {
                assert!(entry.expires_at.unwrap().as_raw() <= 1_000);
            }
            if let Some(cursor) = exp_page.next_after {
                let next_page = store
                    .scan_expired_entries(
                        &tbl,
                        ExpiryTick::from_raw(1_000),
                        Some(&cursor),
                        ScanLimit::MAX,
                    )
                    .await
                    .unwrap();
                if let Some(first) = next_page.entries.first() {
                    assert!(
                        (first.expires_at.unwrap(), &first.key) > (cursor.expires_at, &cursor.key)
                    );
                }
            }
        }
    }

    drop(store);
    scratch.remove().await;
}

async fn oracle_current_seq(pool: &PgPool) -> u64 {
    let (last_val, is_called): (i64, bool) =
        sqlx::query_as("SELECT last_value, is_called FROM mnesis.state_revision_seq")
            .fetch_one(pool)
            .await
            .unwrap();
    if is_called {
        u64::try_from(last_val).unwrap()
    } else {
        0
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 2. Hostile Live PostgreSQL `READ COMMITTED` Concurrency Attacks
// ═══════════════════════════════════════════════════════════════════════════

/// Same-batch condition + mutation lock upgrade (`expect(k, Revision(r))` + `put(k, ...)`)
/// racing against condition-only `expect(k, Revision(r))` on a second concurrent transaction:
/// proves zero deadlock, zero `xmax` row-lock dirtiness from condition-only reader, and exact conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_live_same_batch_condition_plus_put_vs_condition_only_no_deadlock_and_exact_conflict() {
    let Some(scratch) = scratch::Scratch::create("red_cycle_b_lock_upgrade").await else {
        return;
    };
    let pool = patient_pool(&scratch, 8, "red-upgrade").await;
    let store = Arc::new(PostgresStore::from_pool(pool.clone()).await.unwrap());

    for round in 0_u8..10_u8 {
        let tbl = sk(format!("upgrade-tbl-{round}").as_bytes());
        let side_tbl = sk(format!("upgrade-side-{round}").as_bytes());
        let mut seed = TableBatch::builder();
        seed.put(tk(b"hot"), Bytes::from_static(b"v0"), None);
        let r0 = store
            .commit_table_batch(&tbl, &seed.build().unwrap())
            .await
            .unwrap()
            .last_revision
            .unwrap();

        // Force both transactions open in READ COMMITTED before either acquires `hot` lock
        // by holding the table-level exclusive advisory lock until both wait in `pg_locks`.
        let mut gate = scratch.control.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(table_lock::lock_id(tbl.as_bytes(), None))
            .execute(&mut *gate)
            .await
            .unwrap();

        let s_mut = Arc::clone(&store);
        let t_mut = tbl.clone();
        let mutator = tokio::spawn(async move {
            let mut b = TableBatch::builder();
            b.expect(tk(b"hot"), ExpectedEntry::Revision(r0)).put(
                tk(b"hot"),
                Bytes::from_static(b"v1"),
                None,
            );
            s_mut.commit_table_batch(&t_mut, &b.build().unwrap()).await
        });

        let s_ro = Arc::clone(&store);
        let (t_ro, side_ro) = (tbl.clone(), side_tbl.clone());
        let reader = tokio::spawn(async move {
            let mut chk = TableBatch::builder();
            chk.expect(tk(b"hot"), ExpectedEntry::Revision(r0));
            let mut wr = TableBatch::builder();
            wr.put(tk(b"side"), Bytes::from_static(b"seen-r0"), None);
            let (cb, wb) = (chk.build().unwrap(), wr.build().unwrap());
            s_ro.commit_table_batches(&[
                ScopedTableBatch {
                    table: &t_ro,
                    batch: &cb,
                },
                ScopedTableBatch {
                    table: &side_ro,
                    batch: &wb,
                },
            ])
            .await
        });

        wait_for_advisory_waiters(&scratch.control, 2).await;
        gate.rollback().await.unwrap();

        let mut_res = timeout(Duration::from_secs(10), mutator)
            .await
            .expect("must not deadlock")
            .unwrap();
        let ro_res = timeout(Duration::from_secs(10), reader)
            .await
            .expect("must not deadlock")
            .unwrap();

        // The mutator MUST always succeed (condition-only reader never changes `hot`'s revision!).
        let r1 = mut_res
            .expect("mutator must succeed regardless of order")
            .last_revision
            .unwrap();
        assert!(r1 > r0);

        // If mutator went first, condition-only reader MUST fail with exact `KeyConflict(actual: Some(r1))`;
        // if condition-only reader went first, both succeeded cleanly.
        match ro_res {
            Ok(_) => {
                assert!(
                    store
                        .get_entry(&side_tbl, &tk(b"side"))
                        .await
                        .unwrap()
                        .is_some()
                );
            }
            Err(TableBatchesError::TableRejected { table, rejection }) => {
                assert_eq!(table, tbl);
                assert_eq!(
                    rejection.conflicts().cloned().collect::<Vec<_>>(),
                    vec![KeyConflict {
                        key: tk(b"hot"),
                        expected: ExpectedEntry::Revision(r0),
                        actual: Some(r1),
                    }]
                );
                assert_eq!(
                    store.get_entry(&side_tbl, &tk(b"side")).await.unwrap(),
                    None
                );
            }
            Err(other) => panic!("unexpected error (e.g. deadlock): {other:?}"),
        }
    }

    drop(store);
    pool.close().await;
    scratch.remove().await;
}

/// Two-table cross-order write skew (`Tx1`: `expect(T1:k1, AbsentOrStoreExpired)` + `put(T2:k2)`;
/// `Tx2`: `expect(T2:k2, AbsentOrStoreExpired)` + `put(T1:k1)`) on BOTH absent rows AND
/// just-expired rows under live PostgreSQL `READ COMMITTED`!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_live_two_table_cross_order_write_skew_on_absent_and_just_expired_rows() {
    let Some(scratch) = scratch::Scratch::create("red_cycle_b_write_skew").await else {
        return;
    };
    let pool = patient_pool(&scratch, 8, "red-skew").await;
    let store = Arc::new(PostgresStore::from_pool(pool.clone()).await.unwrap());

    for round in 0_u8..12_u8 {
        let t1 = sk(format!("skew-t1-{round}").as_bytes());
        let t2 = sk(format!("skew-t2-{round}").as_bytes());
        let just_expired_mode = round % 2 == 1;

        if just_expired_mode {
            // Seed short 35 ms server-clock leases on BOTH tables, then wait until server clock passes expiry!
            let mut short = TableBatch::builder();
            short.put_expiring(
                tk(b"slot"),
                Bytes::from_static(b"expiring"),
                EntryExpiry::AfterMs(nz64(35)),
            );
            let sb = short.build().unwrap();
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
            let e1 = store
                .get_entry(&t1, &tk(b"slot"))
                .await
                .unwrap()
                .unwrap()
                .expires_at
                .unwrap()
                .as_raw();
            let e2 = store
                .get_entry(&t2, &tk(b"slot"))
                .await
                .unwrap()
                .unwrap()
                .expires_at
                .unwrap()
                .as_raw();
            let target_ms = e1.max(e2);
            while server_now_ms(&scratch.control).await <= target_ms {
                sleep(Duration::from_millis(5)).await;
            }
        }

        // Hold whole-table exclusive lock on `t1` so BOTH transactions open their READ COMMITTED
        // session and enter lock acquisition simultaneously before either reads `t1` or `t2`!
        let mut gate = scratch.control.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(table_lock::lock_id(t1.as_bytes(), None))
            .execute(&mut *gate)
            .await
            .unwrap();

        let s1 = Arc::clone(&store);
        let (t1_a, t2_a) = (t1.clone(), t2.clone());
        let tx1 = tokio::spawn(async move {
            let mut c = TableBatch::builder();
            c.expect(tk(b"slot"), ExpectedEntry::AbsentOrStoreExpired);
            let mut w = TableBatch::builder();
            w.put_expiring(
                tk(b"slot"),
                Bytes::from_static(b"from-tx1"),
                EntryExpiry::AfterMs(nz64(3_600_000)),
            );
            let (cb, wb) = (c.build().unwrap(), w.build().unwrap());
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
        let (t1_b, t2_b) = (t1.clone(), t2.clone());
        let tx2 = tokio::spawn(async move {
            let mut c = TableBatch::builder();
            c.expect(tk(b"slot"), ExpectedEntry::AbsentOrStoreExpired);
            let mut w = TableBatch::builder();
            w.put_expiring(
                tk(b"slot"),
                Bytes::from_static(b"from-tx2"),
                EntryExpiry::AfterMs(nz64(3_600_000)),
            );
            let (cb, wb) = (c.build().unwrap(), w.build().unwrap());
            // Opposite table order: `[T2, T1]`!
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

        wait_for_advisory_waiters(&scratch.control, 2).await;
        gate.rollback().await.unwrap();

        let r1 = timeout(Duration::from_secs(10), tx1)
            .await
            .expect("cross-order tables must never deadlock")
            .unwrap();
        let r2 = timeout(Duration::from_secs(10), tx2)
            .await
            .expect("cross-order tables must never deadlock")
            .unwrap();

        assert_eq!(
            usize::from(r1.is_ok()) + usize::from(r2.is_ok()),
            1,
            "READ COMMITTED two-table write skew occurred in round {round} (expired={just_expired_mode}): r1={r1:?}, r2={r2:?}"
        );
        for loser in [r1, r2].into_iter().filter(Result::is_err) {
            assert!(matches!(
                loser,
                Err(TableBatchesError::TableRejected {
                    rejection: TableRejection::Conflict {
                        first: KeyConflict {
                            expected: ExpectedEntry::AbsentOrStoreExpired,
                            actual: Some(_),
                            ..
                        },
                        ref rest,
                    },
                    ..
                }) if rest.is_empty()
            ));
        }
    }

    drop(store);
    pool.close().await;
    scratch.remove().await;
}

/// `DeleteRange` racing against condition-only `expect(k_inside_range, Revision(r))` under
/// live PostgreSQL `READ COMMITTED`:
/// 1) Forced schedule proving `DeleteRange` blocks on the table-level shared advisory lock
///    held by an in-flight condition-only reader, and
/// 2) Concurrent overlap rounds proving linearizability (no phantom read / write skew).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_live_delete_range_vs_condition_only_expect_inside_range() {
    let Some(scratch) = scratch::Scratch::create("red_cycle_b_del_range").await else {
        return;
    };
    let pool = patient_pool(&scratch, 8, "red-del-range").await;
    let store = Arc::new(PostgresStore::from_pool(pool.clone()).await.unwrap());

    // Part 1: Forced schedule — hold row lock on `t_side:pause` so condition-only reader holds
    // shared locks on `(t_main, None)` and `(t_main, "pfx/k")`; prove `DeleteRange` on `t_main`
    // blocks in `pg_locks` until the reader finishes!
    let t_main = sk(b"dr-main");
    let t_side = sk(b"dr-side");
    let mut seed_main = TableBatch::builder();
    seed_main.put(tk(b"pfx/k"), Bytes::from_static(b"v"), None);
    let r_seed = store
        .commit_table_batch(&t_main, &seed_main.build().unwrap())
        .await
        .unwrap()
        .last_revision
        .unwrap();
    let mut seed_side = TableBatch::builder();
    seed_side.put(tk(b"pause"), Bytes::from_static(b"0"), None);
    store
        .commit_table_batch(&t_side, &seed_side.build().unwrap())
        .await
        .unwrap();

    let mut row_holder = scratch.control.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM mnesis.state_entries WHERE entry_key = 'pause' FOR UPDATE")
        .execute(&mut *row_holder)
        .await
        .unwrap();

    let s_reader = Arc::clone(&store);
    let (main_for_reader, side_for_reader) = (t_main.clone(), t_side.clone());
    let paused_reader = tokio::spawn(async move {
        let mut c = TableBatch::builder();
        c.expect(tk(b"pfx/k"), ExpectedEntry::Revision(r_seed));
        let mut w = TableBatch::builder();
        w.put(tk(b"pause"), Bytes::from_static(b"1"), None);
        let (cb, wb) = (c.build().unwrap(), w.build().unwrap());
        s_reader
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &main_for_reader,
                    batch: &cb,
                },
                ScopedTableBatch {
                    table: &side_for_reader,
                    batch: &wb,
                },
            ])
            .await
    });

    // Wait for `paused_reader` to block on the `pause` row lock (holding shared advisory lock on `t_main`).
    wait_for_app_lock_wait(&scratch.control, "red-del-range", 1).await;

    let s_del = Arc::clone(&store);
    let main_for_deleter = t_main.clone();
    let range_deleter = tokio::spawn(async move {
        let mut dr = TableBatch::builder();
        dr.delete_range(TableRange::prefix(b"pfx/").unwrap());
        s_del
            .commit_table_batch(&main_for_deleter, &dr.build().unwrap())
            .await
    });

    // `range_deleter` MUST block on `t_main` whole-table advisory lock!
    wait_for_advisory_waiters(&scratch.control, 1).await;
    assert!(!range_deleter.is_finished());

    row_holder.rollback().await.unwrap();
    paused_reader.await.unwrap().unwrap();
    let del_committed = range_deleter.await.unwrap().unwrap();
    assert_eq!(del_committed.deleted_entries, 1);

    // Part 2: 10 rounds of barrier-synchronized racing between `DeleteRange` and condition-only `expect`.
    for round in 0_u8..10_u8 {
        let tr = sk(format!("dr-race-{round}").as_bytes());
        let ts = sk(format!("dr-witness-{round}").as_bytes());
        let mut sm = TableBatch::builder();
        sm.put(tk(b"pfx/target"), Bytes::from_static(b"alive"), None);
        let rev = store
            .commit_table_batch(&tr, &sm.build().unwrap())
            .await
            .unwrap()
            .last_revision
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let sd = Arc::clone(&store);
        let bd = Arc::clone(&barrier);
        let race_tbl_del = tr.clone();
        let d_task = tokio::spawn(async move {
            let mut dr = TableBatch::builder();
            dr.delete_range(TableRange::prefix(b"pfx/").unwrap());
            let built = dr.build().unwrap();
            bd.wait().await;
            sd.commit_table_batch(&race_tbl_del, &built).await
        });

        let sc = Arc::clone(&store);
        let bc = Arc::clone(&barrier);
        let (race_tbl_chk, witness_tbl_chk) = (tr.clone(), ts.clone());
        let c_task = tokio::spawn(async move {
            let mut c = TableBatch::builder();
            c.expect(tk(b"pfx/target"), ExpectedEntry::Revision(rev));
            let mut w = TableBatch::builder();
            w.put(tk(b"ok"), Bytes::from_static(b"yes"), None);
            let (cb, wb) = (c.build().unwrap(), w.build().unwrap());
            bc.wait().await;
            sc.commit_table_batches(&[
                ScopedTableBatch {
                    table: &race_tbl_chk,
                    batch: &cb,
                },
                ScopedTableBatch {
                    table: &witness_tbl_chk,
                    batch: &wb,
                },
            ])
            .await
        });

        assert_eq!(d_task.await.unwrap().unwrap().deleted_entries, 1);
        let c_res = c_task.await.unwrap();
        let witness = store.get_entry(&ts, &tk(b"ok")).await.unwrap();
        match c_res {
            Ok(_) => assert!(witness.is_some()),
            Err(TableBatchesError::TableRejected { table, rejection }) => {
                assert_eq!(table, tr);
                assert_eq!(witness, None);
                assert_eq!(
                    rejection.conflicts().cloned().collect::<Vec<_>>(),
                    vec![KeyConflict {
                        key: tk(b"pfx/target"),
                        expected: ExpectedEntry::Revision(rev),
                        actual: None,
                    }]
                );
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }

    drop(store);
    pool.close().await;
    scratch.remove().await;
}

// ═══════════════════════════════════════════════════════════════════════════
// 3. Projection Rebuild (`CheckpointMode::Rebuild` clearing T1, read-only expect
//    on T2, `AfterMs` on T1) Rollback & Commit Atomicity on Live Postgres
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(feature = "projection")]
#[tokio::test]
async fn pg_live_checkpoint_rebuild_clear_t1_expect_t2_and_after_ms_on_t1_rollback_and_commit() {
    let Some(scratch) = scratch::Scratch::create("red_cycle_b_rebuild").await else {
        return;
    };
    let store = PostgresStore::from_pool(scratch.control.clone())
        .await
        .unwrap();
    let t1 = sk(b"pg-rb-t1");
    let t2 = sk(b"pg-rb-t2");
    let ckpt = sk(b"pg-rb-ckpt");

    let mut seed1 = TableBatch::builder();
    seed1
        .put(tk(b"old-durable"), Bytes::from_static(b"keep"), None)
        .put_expiring(
            tk(b"old-ttl"),
            Bytes::from_static(b"keep-ttl"),
            EntryExpiry::AfterMs(nz64(60_000)),
        );
    let mut seed2 = TableBatch::builder();
    seed2.put_expiring(
        tk(b"lease-guard"),
        Bytes::from_static(b"live"),
        EntryExpiry::AfterMs(nz64(60_000)),
    );
    let (s1_b, s2_b) = (seed1.build().unwrap(), seed2.build().unwrap());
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

    let pos1 = PgAllPos::new(store.history(), 1, 1);
    let pos2 = PgAllPos::new(store.history(), 2, 2);
    let state_v1 = b"state-v1".to_vec();
    let rev1 = store
        .commit_checkpoint_with_tables(
            &ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: nz32(1),
                position: pos1,
                state: &state_v1,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[],
        )
        .await
        .unwrap();

    // 1. Rollback when T2 read-only `AbsentOrStoreExpired` conflicts on the 60s live lease!
    let mut rb_t1 = TableBatch::builder();
    rb_t1
        .expect(tk(b"old-durable"), ExpectedEntry::Absent)
        .put_expiring(
            tk(b"fresh-after-ms"),
            Bytes::from_static(b"rebuilt"),
            EntryExpiry::AfterMs(nz64(30_000)),
        );
    let rb_t1_b = rb_t1.build().unwrap();

    let mut fail_t2 = TableBatch::builder();
    fail_t2.expect(tk(b"lease-guard"), ExpectedEntry::AbsentOrStoreExpired);
    let fail_t2_b = fail_t2.build().unwrap();

    let state_v2 = b"state-v2".to_vec();
    let err = store
        .commit_checkpoint_with_tables(
            &ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: nz32(2),
                position: pos2,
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
                    batch: &fail_t2_b,
                },
            ],
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::Conflict { ref first, ref rest },
        }) if *table == t2 && first.actual == Some(guard_rev) && rest.is_empty()
    ));

    // T1's pre-clear rows and checkpoint v1 MUST remain untouched!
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
        CheckpointStore::<Vec<u8>, PgAllPos>::hydrate_checkpoint(&store, &ckpt, nz32(1))
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: rev1,
            position: pos1,
            state: state_v1,
        }
    );

    // 2. Commit when T2 read-only `Revision(guard_rev)` holds: T1 is cleared, `AfterMs(30_000)`
    //    resolves against server clock, and T2's checked row stays untouched (`xmax = 0`, same rev).
    let mut ok_t2 = TableBatch::builder();
    ok_t2.expect(tk(b"lease-guard"), ExpectedEntry::Revision(guard_rev));
    let ok_t2_b = ok_t2.build().unwrap();

    let before_ms = server_now_ms(&scratch.control).await;
    let rev2 = store
        .commit_checkpoint_with_tables(
            &ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: nz32(2),
                position: pos2,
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
                    batch: &ok_t2_b,
                },
            ],
        )
        .await
        .unwrap();
    let after_ms = server_now_ms(&scratch.control).await;
    assert!(rev2 > rev1);

    let t1_after = store
        .scan_entries(&t1, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap()
        .entries;
    assert_eq!(t1_after.len(), 1);
    assert_eq!(t1_after[0].key, tk(b"fresh-after-ms"));
    let exp_raw = t1_after[0].expires_at.unwrap().as_raw();
    assert!(exp_raw >= before_ms + 30_000 && exp_raw <= after_ms + 30_000);

    let t2_guard = store
        .get_entry(&t2, &tk(b"lease-guard"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t2_guard.revision, guard_rev);
    let xmax: String =
        sqlx::query_scalar("SELECT xmax::text FROM mnesis.state_entries WHERE entry_key = $1")
            .bind(b"lease-guard".as_slice())
            .fetch_one(&scratch.control)
            .await
            .unwrap();
    assert_eq!(xmax, "0");

    drop(store);
    scratch.remove().await;
}

// ═══════════════════════════════════════════════════════════════════════════
// 4. RED WITNESSES — Genuine Production Bugs Discovered in `mnesis-postgres`
// ═══════════════════════════════════════════════════════════════════════════

/// Multi-table `EntryExpiry::AfterMs(NonZeroU64::MAX)` `TableRejection::ExpiryOverflow` atomicity:
/// proves Table 1's mutations and unwritten `mnesis.keys` row roll back completely when Table 2
/// overflows `ExpiryOverflow`.
#[tokio::test]
async fn pg_live_multi_table_expiry_overflow_rolls_back_table1_rows_and_keys() {
    let Some(scratch) = scratch::Scratch::create("red_cycle_b_expiry_rollback").await else {
        return;
    };
    let store = PostgresStore::from_pool(scratch.control.clone())
        .await
        .unwrap();
    let t_seeded = sk(b"ov-seeded-t1");
    let t_fresh = sk(b"ov-fresh-t1");
    let t_over = sk(b"ov-target-t2");

    let mut seed = TableBatch::builder();
    seed.put(tk(b"kept"), Bytes::from_static(b"orig"), None);
    let r_seed = store
        .commit_table_batch(&t_seeded, &seed.build().unwrap())
        .await
        .unwrap()
        .last_revision
        .unwrap();

    let mut b_seeded = TableBatch::builder();
    b_seeded
        .delete(tk(b"kept"))
        .put(tk(b"added"), Bytes::from_static(b"no"), None);
    let mut b_fresh = TableBatch::builder();
    b_fresh.put(tk(b"k1"), Bytes::from_static(b"no"), None);
    let mut b_over = TableBatch::builder();
    b_over.put_expiring(
        tk(b"k2"),
        Bytes::from_static(b"boom"),
        EntryExpiry::AfterMs(NonZeroU64::MAX),
    );
    let (seeded_built, fresh_built, over_built) = (
        b_seeded.build().unwrap(),
        b_fresh.build().unwrap(),
        b_over.build().unwrap(),
    );

    let err = store
        .commit_table_batches(&[
            ScopedTableBatch {
                table: &t_seeded,
                batch: &seeded_built,
            },
            ScopedTableBatch {
                table: &t_fresh,
                batch: &fresh_built,
            },
            ScopedTableBatch {
                table: &t_over,
                batch: &over_built,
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
        } if *table == t_over
    ));

    let kept = store
        .get_entry(&t_seeded, &tk(b"kept"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(kept.revision, r_seed);
    assert_eq!(kept.value.as_ref(), b"orig");
    assert_eq!(
        store.get_entry(&t_seeded, &tk(b"added")).await.unwrap(),
        None
    );
    assert_eq!(store.get_entry(&t_fresh, &tk(b"k1")).await.unwrap(), None);
    assert_eq!(store.get_entry(&t_over, &tk(b"k2")).await.unwrap(), None);

    let orphan_keys: i64 =
        sqlx::query_scalar("SELECT count(*) FROM mnesis.keys WHERE value = ANY($1)")
            .bind(vec![t_fresh.as_bytes(), t_over.as_bytes()])
            .fetch_one(&scratch.control)
            .await
            .unwrap();
    assert_eq!(orphan_keys, 0);

    drop(store);
    scratch.remove().await;
}

/// RED WITNESS 1 (`adapters/postgres/src/store/table.rs:483`):
/// Multi-table `commit_table_batches` where Table 1 performs a `Put` and Table 2 fails
/// `EntryExpiry::AfterMs(NonZeroU64::MAX)` (`TableRejection::ExpiryOverflow`):
/// - Table 1's rows and `mnesis.keys` entry roll back,
/// - **BUG**: `PostgresStore` executes `INSERT ... nextval('mnesis.state_revision_seq')` on Table 1
///   BEFORE validating `EntryExpiry::resolve(store_now)` on Table 2! Because PostgreSQL sequences
///   are non-transactional, a rejected `ExpiryOverflow` batch mutates `mnesis.state_revision_seq`
///   and, at `i64::MAX - 1`, permanently burns the database's final revision `i64::MAX` so the very
///   next valid `Put` falsely fails with `TableRejection::RevisionOverflow`!
#[tokio::test]
async fn red_witness_pg_multi_table_expiry_overflow_leaves_table1_uncommitted_and_revision_uncorrupted()
 {
    let Some(scratch) = scratch::Scratch::create("red_witness_expiry_overflow").await else {
        return;
    };
    let store = PostgresStore::from_pool(scratch.control.clone())
        .await
        .unwrap();
    let t1 = sk(b"ov-unwritten-t1");
    let t2 = sk(b"ov-unwritten-t2");

    // Position the store-wide revision sequence with ONE valid revision left (`i64::MAX`).
    sqlx::query("SELECT pg_catalog.setval('mnesis.state_revision_seq', 9223372036854775806, true)")
        .execute(&scratch.control)
        .await
        .unwrap();

    let mut b1 = TableBatch::builder();
    b1.put(tk(b"k1"), Bytes::from_static(b"must-not-land"), None);
    let mut b2 = TableBatch::builder();
    b2.put_expiring(
        tk(b"k2"),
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

    // Table 1 must be completely uncommitted and have zero orphan `mnesis.keys` rows.
    assert_eq!(store.get_entry(&t1, &tk(b"k1")).await.unwrap(), None);
    assert_eq!(store.get_entry(&t2, &tk(b"k2")).await.unwrap(), None);
    let key_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM mnesis.keys WHERE value = ANY($1)")
            .bind(vec![t1.as_bytes(), t2.as_bytes()])
            .fetch_one(&scratch.control)
            .await
            .unwrap();
    assert_eq!(key_rows, 0);

    // And the revision counter must NOT have been corrupted / exhausted by the rejected batch:
    // the remaining valid revision `i64::MAX` (`9_223_372_036_854_775_807`) must still commit!
    let mut valid = TableBatch::builder();
    valid.put(tk(b"last-valid"), Bytes::from_static(b"ok"), None);
    let committed = store
        .commit_table_batch(&t1, &valid.build().unwrap())
        .await
        .expect(
            "a rejected ExpiryOverflow batch must not burn state_revision_seq or brick i64::MAX",
        );
    assert_eq!(
        committed.last_revision,
        NonZeroU64::new(9_223_372_036_854_775_807)
    );

    drop(store);
    scratch.remove().await;
}

/// RED WITNESS 2 (`adapters/postgres/src/store/table/projection.rs:53-54`):
/// Documented contract (`adapters/postgres/README.md:528-530`):
/// "`EntryExpiry::AfterMs` and `ExpectedEntry::AbsentOrStoreExpired` use the server's
/// `clock_timestamp()` in UNIX milliseconds. Each commit reads it once, after its last lock is
/// granted, so writers on different machines agree on when a lease ends."
///
/// **BUG**: `commit_checkpoint_with_tables` calls `self.begin_locked(locks)` (which acquires ONLY
/// table advisory locks and snapshots `store_now` immediately) BEFORE `Claim::acquire` acquires the
/// blocking `SELECT ... FROM mnesis.checkpoints WHERE key = $1 FOR UPDATE` lock! When `Claim::acquire`
/// waits for a concurrent transaction holding that checkpoint row lock:
/// 1) `AbsentOrStoreExpired` falsely rejects a lease that ALREADY expired before `Claim::acquire`
///    finished acquiring its lock, and
/// 2) `EntryExpiry::AfterMs(ttl)` computes `expires_at` from the stale pre-wait `store_now`
///    (`< released_at + ttl`).
#[cfg(feature = "projection")]
#[tokio::test]
async fn red_witness_pg_projection_commit_reads_stale_clock_before_checkpoint_lock_wait() {
    const TTL_MS: u64 = 60_000;
    let Some(scratch) = scratch::Scratch::create("red_witness_proj_clock").await else {
        return;
    };
    let pool = patient_pool(&scratch, 6, "red-proj-waiter").await;
    let store = Arc::new(PostgresStore::from_pool(pool.clone()).await.unwrap());

    let ckpt = sk(b"contended-ckpt");
    let leases = sk(b"proj-leases");
    let out_tbl = sk(b"proj-out");
    let pos1 = PgAllPos::new(store.history(), 1, 1);
    let pos2 = PgAllPos::new(store.history(), 2, 2);

    let s1 = b"v1".to_vec();
    let rev1 = store
        .commit_checkpoint(
            &ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: nz32(1),
                position: pos1,
                state: &s1,
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap();

    // Seed a 40 ms lease that will expire while `commit_checkpoint_with_tables` waits on `mnesis.checkpoints`.
    let mut short_lease = TableBatch::builder();
    short_lease.put_expiring(
        tk(b"gate"),
        Bytes::from_static(b"expiring-soon"),
        EntryExpiry::AfterMs(nz64(40)),
    );
    store
        .commit_table_batch(&leases, &short_lease.build().unwrap())
        .await
        .unwrap();
    let gate_expires_at = store
        .get_entry(&leases, &tk(b"gate"))
        .await
        .unwrap()
        .unwrap()
        .expires_at
        .unwrap()
        .as_raw();

    // Hold the checkpoint row lock (`FOR UPDATE`) on `scratch.control` (simulating a slow/aborted
    // competing projection transaction on `contended-ckpt`).
    let mut holder = scratch.control.begin().await.unwrap();
    let locked_rows = sqlx::query(
        "SELECT 1 FROM mnesis.checkpoints c JOIN mnesis.keys k ON k.number = c.key \
         WHERE k.value = $1 FOR UPDATE OF c",
    )
    .bind(ckpt.as_bytes())
    .execute(&mut *holder)
    .await
    .unwrap()
    .rows_affected();
    assert_eq!(locked_rows, 1);

    let s_proj = Arc::clone(&store);
    let (ckpt_c, leases_c, out_c) = (ckpt.clone(), leases.clone(), out_tbl.clone());
    let waiting_proj = tokio::spawn(async move {
        let mut check_gate = TableBatch::builder();
        check_gate.expect(tk(b"gate"), ExpectedEntry::AbsentOrStoreExpired);
        let mut write_out = TableBatch::builder();
        write_out.put_expiring(
            tk(b"projected"),
            Bytes::from_static(b"v2"),
            EntryExpiry::AfterMs(nz64(TTL_MS)),
        );
        let (cb, wb) = (check_gate.build().unwrap(), write_out.build().unwrap());
        let s2 = b"v2".to_vec();
        s_proj
            .commit_checkpoint_with_tables(
                &ckpt_c,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: nz32(1),
                    position: pos2,
                    state: &s2,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[
                    ScopedTableBatch {
                        table: &leases_c,
                        batch: &cb,
                    },
                    ScopedTableBatch {
                        table: &out_c,
                        batch: &wb,
                    },
                ],
            )
            .await
    });

    // Deterministically prove `waiting_proj` is blocked on the checkpoint `FOR UPDATE` lock!
    wait_for_app_lock_wait(&scratch.control, "red-proj-waiter", 1).await;

    // Wait until server `clock_timestamp()` is strictly past `gate_expires_at + 30` ms!
    loop {
        let now: i64 =
            sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
                .fetch_one(&mut *holder)
                .await
                .unwrap();
        if u64::try_from(now).unwrap() >= gate_expires_at + 30 {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }

    let released_at_raw: i64 =
        sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(&mut *holder)
            .await
            .unwrap();
    let released_at = u64::try_from(released_at_raw).unwrap();
    holder.rollback().await.unwrap();

    let proj_outcome = waiting_proj.await.unwrap();
    let rev2 = proj_outcome.expect(
        "projection commit waited until after `gate` expired before acquiring checkpoint lock, \
         so post-lock server clock must see `gate` as expired instead of using pre-wait stale clock",
    );
    assert!(rev2 > rev1);

    let out_row = store
        .get_entry(&out_tbl, &tk(b"projected"))
        .await
        .unwrap()
        .unwrap();
    let committed_at = out_row.expires_at.unwrap().as_raw() - TTL_MS;
    assert!(
        committed_at >= released_at,
        "commit_checkpoint_with_tables read server clock at {committed_at}, BEFORE checkpoint lock released at {released_at}"
    );

    drop(store);
    pool.close().await;
    scratch.remove().await;
}

/// RED WITNESS 3 (`[TRAP-B1]`, `adapters/postgres/src/store/table.rs:46,232-246`):
/// Rolling `0.8.4 -> 0.9.0` advisory-lock ID split-brain on schema version 9!
/// `mnesis-postgres 0.8.4` locked `(table_bytes, key_bytes)` on schema 9 using PostgreSQL's
/// `pg_catalog.hash_record_extended(ROW(table_bytes), 727)` (shared) and
/// `pg_catalog.hash_record_extended(ROW(table_bytes, key_bytes), 719)` (exclusive), whereas
/// `0.9.0` opens the SAME schema version 9 and hashes `blake3("mnesis.state_entries.lock.v1")`.
///
/// While Transaction A (`0.8.4` writer) holds its exact `0.8.4` transaction advisory locks on
/// `(table, key)`, `0.9.0`'s `commit_table_batch` MUST be excluded (blocking until `lock_timeout`
/// `55P03` `TableError::NotApplied` rather than bypassing the lock and committing a split-brain
/// `expect(key, Absent)` + `put` write!).
#[tokio::test]
async fn red_witness_pg_rolling_upgrade_v084_advisory_lock_excludes_v090_commit() {
    let Some(scratch) = scratch::Scratch::create("red_witness_v084_lock_split_brain").await else {
        return;
    };

    let short_limits = PostgresSessionLimits::new(
        Duration::from_millis(250),
        Duration::from_millis(1_500),
        Duration::from_secs(10),
        Duration::from_millis(500),
    )
    .unwrap();
    let v090_pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| Box::pin(short_limits.apply(conn)))
        .connect_with(scratch.options.clone().application_name("v090-writer"))
        .await
        .unwrap();
    let v090_store = PostgresStore::from_pool(v090_pool.clone()).await.unwrap();

    let table = sk(b"rolling-upgrade-leases");
    let key = tk(b"shard-0");

    // Transaction A (`mnesis-postgres 0.8.4` writer on schema 9) acquires the exact `0.8.4`
    // advisory locks for mutating `(table, key)` before inserting its absent-key lease row.
    let mut tx_v084 = scratch.control.begin().await.unwrap();
    sqlx::query(
        "SELECT CASE WHEN exclusive \
             THEN pg_catalog.pg_advisory_xact_lock(lock_id) \
             ELSE pg_catalog.pg_advisory_xact_lock_shared(lock_id) END \
         FROM (SELECT lock_id, pg_catalog.bool_or(exclusive) AS exclusive \
             FROM (SELECT CASE WHEN key_bytes IS NULL \
                     THEN pg_catalog.hash_record_extended(ROW(table_bytes), 727) \
                     ELSE pg_catalog.hash_record_extended(ROW(table_bytes, key_bytes), 719) \
                 END AS lock_id, exclusive \
                 FROM ROWS FROM (pg_catalog.unnest($1::pg_catalog.bytea[]), \
                     pg_catalog.unnest($2::pg_catalog.bytea[]), \
                     pg_catalog.unnest($3::pg_catalog.bool[])) \
                     AS raw(table_bytes, key_bytes, exclusive)) hashed \
             GROUP BY lock_id ORDER BY lock_id ASC) ordered",
    )
    .bind(vec![table.as_bytes(), table.as_bytes()])
    .bind(vec![None::<&[u8]>, Some(key.as_bytes())])
    .bind(vec![false, true])
    .execute(&mut *tx_v084)
    .await
    .unwrap();

    // While `tx_v084` holds the `0.8.4` locks open, `v090_store` attempts a conflicting
    // `expect(key, Absent)` + `put(key, ...)` on the same schema-9 database!
    let mut conflicting_claim = TableBatch::builder();
    conflicting_claim
        .expect(key.clone(), ExpectedEntry::Absent)
        .put(key.clone(), Bytes::from_static(b"split-brain-v090"), None);
    let outcome = timeout(
        Duration::from_secs(2),
        v090_store.commit_table_batch(&table, &conflicting_claim.build().unwrap()),
    )
    .await
    .expect("250ms lock_timeout must bound the wait");

    tx_v084.rollback().await.unwrap();

    assert!(
        matches!(outcome, Err(TableError::NotApplied(_))),
        "v0.9.0 bypassed v0.8.4's held schema-9 advisory lock and committed split-brain write: {outcome:?}"
    );
    assert_eq!(v090_store.get_entry(&table, &key).await.unwrap(), None);

    drop(v090_store);
    v090_pool.close().await;
    scratch.remove().await;
}

/// `[TRAP-10]` Passing 64-operation mixed batch regression test on live PostgreSQL 18.6 locking
/// declaration-order semantics across contiguous `Put` runs (reverse-lexicographic keys +
/// adjacent same-key overwrites that would trigger SQLSTATE `21000` under naive `UNNEST`),
/// contiguous `Delete` runs (duplicate + absent keys), `DeleteRange` barriers, and
/// `Put -> Delete -> Put -> Delete` same-key cycles.
#[tokio::test]
async fn pg_live_trap10_64_op_mixed_contiguous_puts_deletes_and_delete_range_ordering() {
    let Some(scratch) = scratch::Scratch::create("red_cycle_b_trap10_64ops").await else {
        return;
    };
    let store = PostgresStore::from_pool(scratch.control.clone())
        .await
        .unwrap();
    let table = sk(b"pg-trap10-64-ops");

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

    let before_ms = server_now_ms(&scratch.control).await;
    let committed = store.commit_table_batch(&table, &batch).await.unwrap();
    let after_ms = server_now_ms(&scratch.control).await;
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

    let post_15 = store
        .get_entry(&table, &tk(b"post/15"))
        .await
        .unwrap()
        .unwrap();
    let post_15_exp = post_15.expires_at.unwrap().as_raw();
    assert!(post_15_exp >= before_ms + 60_000 && post_15_exp <= after_ms + 60_000);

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

    drop(store);
    scratch.remove().await;
}

// ═══════════════════════════════════════════════════════════════════════════
// 5. LOOP 2 RE-ATTACK — Dual-Version Rolling-Upgrade Symmetry, Multi-Key
//    0.8.4 vs 0.9.0 Contention, and 16 MiB UNNEST Chunk-Split Boundaries
// ═══════════════════════════════════════════════════════════════════════════

async fn acquire_v084_advisory_locks(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tables: Vec<&[u8]>,
    keys: Vec<Option<&[u8]>>,
    exclusive: Vec<bool>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "SELECT CASE WHEN exclusive \
             THEN pg_catalog.pg_advisory_xact_lock(lock_id) \
             ELSE pg_catalog.pg_advisory_xact_lock_shared(lock_id) END \
         FROM (SELECT lock_id, pg_catalog.bool_or(exclusive) AS exclusive \
             FROM (SELECT CASE WHEN key_bytes IS NULL \
                     THEN pg_catalog.hash_record_extended(ROW(table_bytes), 727) \
                     ELSE pg_catalog.hash_record_extended(ROW(table_bytes, key_bytes), 719) \
                 END AS lock_id, exclusive \
                 FROM ROWS FROM (pg_catalog.unnest($1::pg_catalog.bytea[]), \
                     pg_catalog.unnest($2::pg_catalog.bytea[]), \
                     pg_catalog.unnest($3::pg_catalog.bool[])) \
                     AS raw(table_bytes, key_bytes, exclusive)) hashed \
             GROUP BY lock_id ORDER BY lock_id ASC) ordered",
    )
    .bind(tables)
    .bind(keys)
    .bind(exclusive)
    .execute(&mut **tx)
    .await
    .map(drop)
}

/// LOOP 2 ATTACK 1.1:
/// Asymmetric `0.9.0` `TableBatch::expect` (both `ExpectedEntry::Absent` on an unwritten key and
/// `ExpectedEntry::Revision(r)` on a seeded key, plus >64-key whole-table coarsening) vs `0.8.4`
/// exclusive SQL writer acquiring ONLY legacy `hash_record_extended(..., 727)` shared +
/// `hash_record_extended(..., 719)` exclusive!
///
/// Proves on live PostgreSQL 18.6 that:
/// 1) `0.9.0`'s non-mutating `expect(K, ...)` holds `ShareLock` in `pg_locks` on BOTH `0.9.0`'s
///    BLAKE3 lock ID AND `0.8.4`'s legacy `719` & `727` lock IDs,
/// 2) a concurrent `0.8.4` shared-only reader (`727` shared + `719` shared) is NOT blocked,
/// 3) a concurrent `0.8.4` exclusive writer (`727` shared + `719` exclusive) IS blocked (`55P03`)
///    and cannot slip past `0.9.0`'s read preconditions, and
/// 4) `0.9.0`'s 65-key whole-table coarsening (`> 64` `expect` keys) takes `727` exclusively and
///    excludes `0.8.4` point-key writers too!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loop2_pg_live_v090_expect_read_precondition_acquires_legacy_719_shared_and_excludes_v084_writes()
 {
    let Some(scratch) = scratch::Scratch::create("loop2_v090_expect_vs_v084_write").await else {
        return;
    };
    let v090_pool = patient_pool(&scratch, 6, "loop2-v090-expect").await;
    let store = Arc::new(PostgresStore::from_pool(v090_pool.clone()).await.unwrap());

    let t_pause = sk(b"loop2-pause-tbl");
    let mut seed_pause = TableBatch::builder();
    seed_pause.put(tk(b"pause-row"), Bytes::from_static(b"0"), None);
    store
        .commit_table_batch(&t_pause, &seed_pause.build().unwrap())
        .await
        .unwrap();

    // Sub-attacks A (Absent on unwritten key) and B (Revision(r) on existing key):
    for seeded_mode in [false, true] {
        let t_target = sk(if seeded_mode {
            b"loop2-sym-seeded"
        } else {
            b"loop2-sym-absent"
        });
        let key = tk(b"guarded-key");
        let expected = if seeded_mode {
            let mut seed_t = TableBatch::builder();
            seed_t.put(key.clone(), Bytes::from_static(b"v0"), None);
            let rev0 = store
                .commit_table_batch(&t_target, &seed_t.build().unwrap())
                .await
                .unwrap()
                .last_revision
                .unwrap();
            ExpectedEntry::Revision(rev0)
        } else {
            ExpectedEntry::Absent
        };

        // Hold `FOR UPDATE` on `t_pause:pause-row` so `tx_a` (`0.9.0`) pauses mid-transaction
        // right AFTER acquiring all advisory locks and checking `expect(key, expected)`!
        let mut row_gate = scratch.control.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM mnesis.state_entries WHERE entry_key = $1 FOR UPDATE")
            .bind(b"pause-row".as_slice())
            .execute(&mut *row_gate)
            .await
            .unwrap();

        let store_a = Arc::clone(&store);
        let (target_a, pause_a, key_a) = (t_target.clone(), t_pause.clone(), key.clone());
        let tx_a = tokio::spawn(async move {
            let mut chk = TableBatch::builder();
            chk.expect(key_a, expected);
            let mut wr = TableBatch::builder();
            wr.put(tk(b"pause-row"), Bytes::from_static(b"1"), None);
            let (cb, wb) = (chk.build().unwrap(), wr.build().unwrap());
            store_a
                .commit_table_batches(&[
                    ScopedTableBatch {
                        table: &target_a,
                        batch: &cb,
                    },
                    ScopedTableBatch {
                        table: &pause_a,
                        batch: &wb,
                    },
                ])
                .await
        });

        wait_for_app_lock_wait(&scratch.control, "loop2-v090-expect", 1).await;

        // 1. Verify directly in `pg_locks` that `0.9.0` holds `ShareLock` on BOTH the BLAKE3
        //    point lock AND `0.8.4`'s legacy `719` point lock + `727` table lock!
        let blake3_point_id = table_lock::lock_id(t_target.as_bytes(), Some(key.as_bytes()));
        let (legacy_727, legacy_719): (i64, i64) = sqlx::query_as(
            "SELECT pg_catalog.hash_record_extended(ROW($1::bytea), 727), \
                    pg_catalog.hash_record_extended(ROW($1::bytea, $2::bytea), 719)",
        )
        .bind(t_target.as_bytes())
        .bind(key.as_bytes())
        .fetch_one(&scratch.control)
        .await
        .unwrap();

        for required_id in [blake3_point_id, legacy_727, legacy_719] {
            let share_granted: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
                 WHERE a.application_name = 'loop2-v090-expect' AND l.locktype = 'advisory' \
                 AND l.granted AND l.mode = 'ShareLock' \
                 AND ((l.classid::bigint << 32) | (l.objid::bigint & 4294967295)) = $1",
            )
            .bind(required_id)
            .fetch_one(&scratch.control)
            .await
            .unwrap();
            assert_eq!(
                share_granted, 1,
                "0.9.0 expect must hold granted ShareLock on advisory lock {required_id} (seeded={seeded_mode})"
            );
        }

        // 2. Shared-shared compatibility: a `0.8.4` read-only condition (`727` shared + `719` shared)
        //    must NOT block on `0.9.0`'s shared read precondition!
        let mut tx_v084_reader = scratch.control.begin().await.unwrap();
        sqlx::raw_sql("SET LOCAL lock_timeout = '150ms'")
            .execute(&mut *tx_v084_reader)
            .await
            .unwrap();
        acquire_v084_advisory_locks(
            &mut tx_v084_reader,
            vec![t_target.as_bytes(), t_target.as_bytes()],
            vec![None, Some(key.as_bytes())],
            vec![false, false],
        )
        .await
        .expect("0.8.4 shared reader must coexist with 0.9.0 shared expect");
        tx_v084_reader.rollback().await.unwrap();

        // 3. Exclusive exclusion: Transaction B (`0.8.4` exclusive writer acquiring ONLY `727`
        //    shared + `719` exclusive) MUST block and time out with SQLSTATE `55P03`!
        let mut tx_v084_writer = scratch.control.begin().await.unwrap();
        sqlx::raw_sql("SET LOCAL lock_timeout = '150ms'")
            .execute(&mut *tx_v084_writer)
            .await
            .unwrap();
        let writer_err = acquire_v084_advisory_locks(
            &mut tx_v084_writer,
            vec![t_target.as_bytes(), t_target.as_bytes()],
            vec![None, Some(key.as_bytes())],
            vec![false, true],
        )
        .await
        .expect_err("0.8.4 exclusive writer must NOT bypass 0.9.0 shared expect");
        let sqlstate = writer_err
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::code);
        assert_eq!(sqlstate.as_deref(), Some("55P03"));
        tx_v084_writer.rollback().await.unwrap();

        row_gate.rollback().await.unwrap();
        tx_a.await.unwrap().unwrap();
    }

    // Sub-attack C: >64 `expect` keys in `0.9.0` coarsens to whole-table exclusive `727` lock,
    // excluding `0.8.4` point-key writers (`727` shared + `719` exclusive)!
    let t_coarse = sk(b"loop2-sym-coarse-65");
    let mut row_gate_c = scratch.control.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM mnesis.state_entries WHERE entry_key = $1 FOR UPDATE")
        .bind(b"pause-row".as_slice())
        .execute(&mut *row_gate_c)
        .await
        .unwrap();

    let store_c = Arc::clone(&store);
    let (coarse_c, pause_c) = (t_coarse.clone(), t_pause.clone());
    let coarse_writer = tokio::spawn(async move {
        let mut chk65 = TableBatch::builder();
        for idx in 0_u8..65_u8 {
            chk65.expect(tk(&[b'k', idx]), ExpectedEntry::Absent);
        }
        let mut wr = TableBatch::builder();
        wr.put(tk(b"pause-row"), Bytes::from_static(b"2"), None);
        let (cb, wb) = (chk65.build().unwrap(), wr.build().unwrap());
        store_c
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &coarse_c,
                    batch: &cb,
                },
                ScopedTableBatch {
                    table: &pause_c,
                    batch: &wb,
                },
            ])
            .await
    });

    wait_for_app_lock_wait(&scratch.control, "loop2-v090-expect", 1).await;

    let mut tx_v084_point = scratch.control.begin().await.unwrap();
    sqlx::raw_sql("SET LOCAL lock_timeout = '150ms'")
        .execute(&mut *tx_v084_point)
        .await
        .unwrap();
    let point_err = acquire_v084_advisory_locks(
        &mut tx_v084_point,
        vec![t_coarse.as_bytes(), t_coarse.as_bytes()],
        vec![None, Some(&[b'k', 0])],
        vec![false, true],
    )
    .await
    .expect_err("0.8.4 point write must be excluded by 0.9.0 whole-table coarsened 727 lock");
    assert_eq!(
        point_err
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::code)
            .as_deref(),
        Some("55P03")
    );
    tx_v084_point.rollback().await.unwrap();

    row_gate_c.rollback().await.unwrap();
    coarse_writer.await.unwrap().unwrap();

    drop(store);
    v090_pool.close().await;
    scratch.remove().await;
}

/// LOOP 2 ATTACK 1.2:
/// Multi-key opposite-order `0.8.4` SQL transactions (`[T_a, T_b]` / `[K1..K8]` and
/// `[T_b, T_a]` / `[K8..K1]` locking via `0.8.4`'s `GROUP BY lock_id ORDER BY lock_id ASC`)
/// racing concurrently against `0.9.0` `commit_table_batches` tasks across **240** committed
/// multi-key counter updates on live PostgreSQL 18.6!
///
/// Asserts **zero PostgreSQL deadlocks (`40P01` and `pg_stat_database.deadlocks`)** and
/// **100% conserved counter updates** across every key!
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn loop2_pg_live_multi_key_opposite_order_v084_vs_v090_240_commits_zero_deadlocks_and_conserved_counters()
 {
    const COMMITS_PER_WORKER: u64 = 30;
    const V084_WORKERS: usize = 4;
    const V090_WORKERS: usize = 4;

    let Some(scratch) = scratch::Scratch::create("loop2_dual_ver_240_commits").await else {
        return;
    };
    let pool = patient_pool(&scratch, 16, "loop2-dual-race").await;
    let store = Arc::new(PostgresStore::from_pool(pool.clone()).await.unwrap());

    let t_a = sk(b"dual-tbl-alpha");
    let t_b = sk(b"dual-tbl-beta");
    let keys: Vec<TableKey> = (1_u8..=8_u8)
        .map(|i| TableKey::try_from(format!("ctr-{i}").into_bytes()).unwrap())
        .collect();

    let mut init_batch = TableBatch::builder();
    for key in &keys {
        init_batch.put(
            key.clone(),
            Bytes::copy_from_slice(&0_u64.to_le_bytes()),
            None,
        );
    }
    let init_built = init_batch.build().unwrap();
    store
        .commit_table_batches(&[
            ScopedTableBatch {
                table: &t_a,
                batch: &init_built,
            },
            ScopedTableBatch {
                table: &t_b,
                batch: &init_built,
            },
        ])
        .await
        .unwrap();

    let (alpha_num, beta_num): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT number FROM mnesis.keys WHERE value = $1), \
                (SELECT number FROM mnesis.keys WHERE value = $2)",
    )
    .bind(t_a.as_bytes())
    .bind(t_b.as_bytes())
    .fetch_one(&scratch.control)
    .await
    .unwrap();

    let deadlocks_before: i64 = sqlx::query_scalar(
        "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_one(&scratch.control)
    .await
    .unwrap();

    let barrier = Arc::new(Barrier::new(V084_WORKERS + V090_WORKERS));
    let mut handles = Vec::with_capacity(V084_WORKERS + V090_WORKERS);

    // Spawn 4 simulated `0.8.4` SQL workers (even workers: `[T_a, T_b]` + `K1..K8`;
    // odd workers: `[T_b, T_a]` + `K8..K1`; keys `0..6` mutated exclusively, `6..8` shared-checked!).
    for worker_idx in 0..V084_WORKERS {
        let worker_pool = pool.clone();
        let worker_barrier = Arc::clone(&barrier);
        let (alpha_raw, beta_raw) = (t_a.as_bytes().to_vec(), t_b.as_bytes().to_vec());
        let raw_keys: Vec<Vec<u8>> = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
        let reverse = worker_idx % 2 == 1;

        handles.push(tokio::spawn(async move {
            worker_barrier.wait().await;
            for _step in 0..COMMITS_PER_WORKER {
                let mut tx = worker_pool
                    .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE")
                    .await
                    .unwrap();

                let tbl_pair = if reverse {
                    [(&beta_raw, beta_num), (&alpha_raw, alpha_num)]
                } else {
                    [(&alpha_raw, alpha_num), (&beta_raw, beta_num)]
                };
                let key_indices: Vec<usize> = if reverse {
                    (0..8).rev().collect()
                } else {
                    (0..8).collect()
                };

                let mut lock_tables: Vec<&[u8]> = Vec::with_capacity(18);
                let mut lock_keys: Vec<Option<&[u8]>> = Vec::with_capacity(18);
                let mut lock_excl: Vec<bool> = Vec::with_capacity(18);
                for (tbl_bytes, _) in tbl_pair {
                    lock_tables.push(tbl_bytes.as_slice());
                    lock_keys.push(None);
                    lock_excl.push(false);
                    for &k_idx in &key_indices {
                        lock_tables.push(tbl_bytes.as_slice());
                        lock_keys.push(Some(raw_keys[k_idx].as_slice()));
                        lock_excl.push(k_idx < 6);
                    }
                }
                acquire_v084_advisory_locks(&mut tx, lock_tables, lock_keys, lock_excl)
                    .await
                    .expect("0.8.4 SQL lock acquisition must never deadlock (40P01)");

                for (_, tbl_num) in tbl_pair {
                    // Shared read check on K7 & K8 (indices 6, 7), exclusive increment on K1..K6 (0..6).
                    let checked_count: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM mnesis.state_entries \
                         WHERE table_id = $1 AND entry_key = ANY($2)",
                    )
                    .bind(tbl_num)
                    .bind(vec![raw_keys[6].as_slice(), raw_keys[7].as_slice()])
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                    assert_eq!(checked_count, 2);

                    for &k_idx in &key_indices {
                        if k_idx >= 6 {
                            continue;
                        }
                        let cur_bytes: Vec<u8> = sqlx::query_scalar(
                            "SELECT value FROM mnesis.state_entries \
                             WHERE table_id = $1 AND entry_key = $2",
                        )
                        .bind(tbl_num)
                        .bind(raw_keys[k_idx].as_slice())
                        .fetch_one(&mut *tx)
                        .await
                        .unwrap();
                        let cur_val = u64::from_le_bytes(cur_bytes.try_into().unwrap());
                        let next_bytes = (cur_val + 1).to_le_bytes();
                        sqlx::query(
                            "UPDATE mnesis.state_entries \
                             SET value = $3, revision = pg_catalog.nextval('mnesis.state_revision_seq') \
                             WHERE table_id = $1 AND entry_key = $2",
                        )
                        .bind(tbl_num)
                        .bind(raw_keys[k_idx].as_slice())
                        .bind(next_bytes.as_slice())
                        .execute(&mut *tx)
                        .await
                        .expect("0.8.4 SQL update must never deadlock");
                    }
                }
                tx.commit().await.expect("0.8.4 commit must succeed");
            }
        }));
    }

    // Spawn 4 `0.9.0` `commit_table_batches` workers (even: `[T_a, T_b]` + `K1..K8`;
    // odd: `[T_b, T_a]` + `K8..K1`; keys `0..6` CAS-incremented, `6..8` read-only `expect(Revision)`!).
    for worker_idx in 0..V090_WORKERS {
        let worker_store = Arc::clone(&store);
        let worker_barrier = Arc::clone(&barrier);
        let (alpha_tbl, beta_tbl) = (t_a.clone(), t_b.clone());
        let worker_keys = keys.clone();
        let reverse = worker_idx % 2 == 1;

        handles.push(tokio::spawn(async move {
            worker_barrier.wait().await;
            for _step in 0..COMMITS_PER_WORKER {
                loop {
                    let page_a = worker_store
                        .scan_entries(&alpha_tbl, &TableRange::all(), ScanLimit::MAX)
                        .await
                        .unwrap();
                    let page_b = worker_store
                        .scan_entries(&beta_tbl, &TableRange::all(), ScanLimit::MAX)
                        .await
                        .unwrap();
                    let map_a: BTreeMap<TableKey, _> =
                        page_a.entries.into_iter().map(|e| (e.key.clone(), e)).collect();
                    let map_b: BTreeMap<TableKey, _> =
                        page_b.entries.into_iter().map(|e| (e.key.clone(), e)).collect();

                    let key_indices: Vec<usize> = if reverse {
                        (0..8).rev().collect()
                    } else {
                        (0..8).collect()
                    };

                    let build_for = |entries: &BTreeMap<TableKey, mnesis_store::table::TableEntry>| {
                        let mut b = TableBatch::builder();
                        for &k_idx in &key_indices {
                            let k = &worker_keys[k_idx];
                            let row = entries.get(k).unwrap();
                            b.expect(k.clone(), ExpectedEntry::Revision(row.revision));
                            if k_idx < 6 {
                                let cur =
                                    u64::from_le_bytes(row.value.as_ref().try_into().unwrap());
                                b.put(
                                    k.clone(),
                                    Bytes::copy_from_slice(&(cur + 1).to_le_bytes()),
                                    None,
                                );
                            }
                        }
                        b.build().unwrap()
                    };

                    let batch_a = build_for(&map_a);
                    let batch_b = build_for(&map_b);
                    let outcome = if reverse {
                        worker_store
                            .commit_table_batches(&[
                                ScopedTableBatch {
                                    table: &beta_tbl,
                                    batch: &batch_b,
                                },
                                ScopedTableBatch {
                                    table: &alpha_tbl,
                                    batch: &batch_a,
                                },
                            ])
                            .await
                    } else {
                        worker_store
                            .commit_table_batches(&[
                                ScopedTableBatch {
                                    table: &alpha_tbl,
                                    batch: &batch_a,
                                },
                                ScopedTableBatch {
                                    table: &beta_tbl,
                                    batch: &batch_b,
                                },
                            ])
                            .await
                    };

                    match outcome {
                        Ok(_) => break,
                        Err(TableBatchesError::TableRejected {
                            rejection: TableRejection::Conflict { .. },
                            ..
                        }) => {}
                        Err(other) => {
                            panic!("0.9.0 commit_table_batches hit unexpected failure (e.g. 40P01 deadlock): {other:?}");
                        }
                    }
                }
            }
        }));
    }

    for handle in handles {
        timeout(Duration::from_secs(30), handle)
            .await
            .expect("240 racing 0.8.4 + 0.9.0 multi-key commits must complete without deadlock")
            .unwrap();
    }

    let expected_mutated_total =
        COMMITS_PER_WORKER * u64::try_from(V084_WORKERS + V090_WORKERS).unwrap();
    assert_eq!(expected_mutated_total, 240);

    for tbl in [&t_a, &t_b] {
        for (idx, key) in keys.iter().enumerate() {
            let entry = store.get_entry(tbl, key).await.unwrap().unwrap();
            let final_count = u64::from_le_bytes(entry.value.as_ref().try_into().unwrap());
            if idx < 6 {
                assert_eq!(
                    final_count, expected_mutated_total,
                    "lost update on {tbl:?}:{key:?}"
                );
            } else {
                assert_eq!(final_count, 0, "read-only key {key:?} must stay 0");
            }
        }
    }

    let deadlocks_after: i64 = sqlx::query_scalar(
        "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_one(&scratch.control)
    .await
    .unwrap();
    assert_eq!(
        deadlocks_after, deadlocks_before,
        "PostgreSQL recorded engine deadlocks during 0.8.4 vs 0.9.0 opposite-order multi-key race"
    );

    drop(store);
    pool.close().await;
    scratch.remove().await;
}

/// LOOP 2 ATTACK 2:
/// Live PostgreSQL 18.6 `UNNEST` `16 MiB` (`PUT_STATEMENT_BYTES`) chunk-split boundary with:
/// 1) Same-chunk duplicate key overwrites + cross-chunk duplicate key overwrites clearing
///    `AfterMs` -> `None` and preserving `ExpiryTick(u64::MAX)` (`18446744073709551615`), plus a
///    trailing `Delete` of a chunk-3 put verifying `last_revision` & `deleted_entries`!
/// 2) Mid-batch `RevisionOverflow` (`SQLSTATE 2200H`) occurring in `UNNEST` chunk 2 AFTER chunk 1
///    already executed `INSERT ... nextval('mnesis.state_revision_seq')` up to `i64::MAX`, proving
///    full PostgreSQL transaction rollback of chunk 1's rows and earlier deletes!
#[tokio::test]
async fn loop2_pg_live_unnest_16mib_chunk_split_straddling_duplicate_keys_u64_max_expiry_and_mid_split_revision_overflow()
 {
    const MIB: usize = 1024 * 1024;
    const SIXTEEN_MIB: usize = 16 * MIB;

    let Some(scratch) = scratch::Scratch::create("loop2_unnest_16mib_split").await else {
        return;
    };
    let store = PostgresStore::from_pool(scratch.control.clone())
        .await
        .unwrap();
    let table = sk(b"loop2-16mib-split");

    let k_straddle = tk(b"straddle"); // 8 bytes
    let k_exact = tk(b"exact-max!"); // 10 bytes
    let k_victim = tk(b"victim-c3"); // 9 bytes

    let val_8m = Bytes::from(vec![0x11; 8 * MIB]);
    let val_4m = Bytes::from(vec![0x22; 4 * MIB]);
    // Chunk 1 bytes after Put 1 + Put 2 = (8 + 8 MiB) + (8 + 4 MiB) = 12 MiB + 16.
    // Fill Chunk 1 to EXACTLY 16 MiB (`SIXTEEN_MIB`) with Put 3 (`10` key bytes + `4 MiB - 26` value bytes):
    let val_exact_fill = Bytes::from(vec![0x33; (4 * MIB) - 26]);
    assert_eq!(
        (k_straddle.as_bytes().len() + val_8m.len())
            + (k_straddle.as_bytes().len() + val_4m.len())
            + (k_exact.as_bytes().len() + val_exact_fill.len()),
        SIXTEEN_MIB
    );
    // Put 4 straddles into Chunk 2 (`5 MiB`), overwriting `"straddle"` and clearing expiry to `None`!
    let val_5m = Bytes::from(vec![0x44; 5 * MIB]);
    // Put 5 spills into Chunk 3 (`12 MiB`, since `5 MiB + 12 MiB > 16 MiB`), then Op 6 deletes it!
    let val_12m = Bytes::from(vec![0x55; 12 * MIB]);

    let seq_before = oracle_current_seq(&scratch.control).await;
    let mut split_batch = TableBatch::builder();
    split_batch
        .put(
            k_straddle.clone(),
            val_8m,
            Some(ExpiryTick::from_raw(u64::MAX)),
        )
        .put_expiring(
            k_straddle.clone(),
            val_4m,
            EntryExpiry::AfterMs(nz64(60_000)),
        )
        .put(
            k_exact.clone(),
            val_exact_fill.clone(),
            Some(ExpiryTick::from_raw(u64::MAX)),
        )
        .put(k_straddle.clone(), val_5m.clone(), None)
        .put(k_victim.clone(), val_12m, Some(ExpiryTick::from_raw(0)))
        .delete(k_victim.clone());

    let committed = store
        .commit_table_batch(&table, &split_batch.build().unwrap())
        .await
        .unwrap();
    assert_eq!(committed.deleted_entries, 1);
    // 5 puts ran across 3 UNNEST chunks; Put 5's revision is `seq_before + 5` even though Op 6 deleted it!
    assert_eq!(committed.last_revision, Some(nz64(seq_before + 5)));

    let got_exact = store.get_entry(&table, &k_exact).await.unwrap().unwrap();
    assert_eq!(got_exact.revision, nz64(seq_before + 3));
    assert_eq!(got_exact.expires_at, Some(ExpiryTick::from_raw(u64::MAX)));
    assert_eq!(got_exact.value.len(), val_exact_fill.len());

    let got_straddle = store.get_entry(&table, &k_straddle).await.unwrap().unwrap();
    assert_eq!(got_straddle.revision, nz64(seq_before + 4));
    assert_eq!(got_straddle.expires_at, None);
    assert_eq!(got_straddle.value, val_5m);
    assert_eq!(store.get_entry(&table, &k_victim).await.unwrap(), None);

    // Part B: Position `state_revision_seq` at `i64::MAX - 2` (2 valid revisions left:
    // `i64::MAX - 1` and `i64::MAX`). A 3-put batch split across TWO `16 MiB` `UNNEST` chunks
    // succeeds on Chunk 1 (puts 1 & 2) and hits `2200H` `RevisionOverflow` on Chunk 2 (put 3):
    // prove Chunk 1's rows and the batch's leading `Delete` roll back completely!
    sqlx::query("SELECT pg_catalog.setval('mnesis.state_revision_seq', 9223372036854775805, true)")
        .execute(&scratch.control)
        .await
        .unwrap();

    let chunk_7m = Bytes::from(vec![0x77; 7 * MIB]);
    let chunk_10m = Bytes::from(vec![0x88; 10 * MIB]);
    let mut overflow_split = TableBatch::builder();
    overflow_split
        .delete(k_straddle.clone())
        .put(tk(b"c1-a"), chunk_7m.clone(), None)
        .put(tk(b"c1-b"), chunk_7m, None)
        .put(tk(b"c2-overflow"), chunk_10m, None);

    let ov_err = store
        .commit_table_batch(&table, &overflow_split.build().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        ov_err,
        TableError::Rejected(TableRejection::RevisionOverflow)
    ));

    // Leading delete of `k_straddle` AND Chunk 1's `c1-a` / `c1-b` MUST have rolled back!
    let still_there = store.get_entry(&table, &k_straddle).await.unwrap().unwrap();
    assert_eq!(still_there.revision, nz64(seq_before + 4));
    assert_eq!(store.get_entry(&table, &tk(b"c1-a")).await.unwrap(), None);
    assert_eq!(store.get_entry(&table, &tk(b"c1-b")).await.unwrap(), None);
    assert_eq!(
        store.get_entry(&table, &tk(b"c2-overflow")).await.unwrap(),
        None
    );

    // Delete-only batches still succeed cleanly when the sequence is exhausted at `i64::MAX`.
    let mut cleanup_del = TableBatch::builder();
    cleanup_del.delete(k_straddle).delete(k_exact);
    let del_res = store
        .commit_table_batch(&table, &cleanup_del.build().unwrap())
        .await
        .unwrap();
    assert_eq!(del_res.deleted_entries, 2);
    assert_eq!(del_res.last_revision, None);

    drop(store);
    scratch.remove().await;
}
