//! Loop 2 clean-room red-team verification suite for `mnesis-postgres` v0.9.0:
//! `TRAP-14` timeout ladder invariants, `PostgresSessionLimits` boundary validation,
//! retry-safe `ErrorProvenance` unification, and live `StateTableStore` /
//! `AtomicProjectionStore` edge-case probes.
#![allow(
    clippy::too_many_lines,
    reason = "integration red-team test suite prioritizes thoroughness and direct contract assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

#[allow(
    dead_code,
    clippy::unwrap_used,
    reason = "shared test harness helper uses unwrap and exposes options for tests that open secondary pools"
)]
#[path = "support/scratch.rs"]
mod scratch;

use std::fmt;
#[cfg(feature = "projection")]
use std::num::NonZeroU32;
use std::time::Duration;

use bytes::Bytes;
use mnesis_postgres::{
    PostgresError, PostgresPoolConfig, PostgresSessionLimits, PostgresSessionLimitsError,
    PostgresStore,
};
#[cfg(feature = "projection")]
use mnesis_store::TableRange;
use mnesis_store::{
    AppendError, ErrorProvenance, ExpectedEntry, ExpiryTick, ScanLimit, ScopedTableBatch,
    StateTableStore, StoreError, StreamKey, TableBatch, TableBatchesError, TableError, TableKey,
    TableRejection,
};

fn tk(bytes: &[u8]) -> TableKey {
    match TableKey::try_from_slice(bytes) {
        Ok(key) => key,
        Err(err) => unreachable!("valid test key failed: {err}"),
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

#[test]
fn loop2_trap14_timeout_ladder_and_session_limits_validation() {
    // 1. TRAP-14 pool & session standard ladder invariants
    let pool = PostgresPoolConfig::standard();
    assert_eq!(pool.acquire_timeout, Duration::from_millis(1_500));
    assert_eq!(pool, PostgresPoolConfig::default());

    let standard = PostgresSessionLimits::standard();
    assert_eq!(standard, PostgresSessionLimits::default());
    assert_eq!(pool.session, standard);
    assert_eq!(
        standard,
        assert_ok(
            PostgresSessionLimits::new(
                Duration::from_millis(1_000),
                Duration::from_millis(2_500),
                Duration::from_secs(30),
                Duration::from_millis(1_000),
            ),
            "exact standard limits must construct identically",
        )
    );
    // Serial worst-case budget: acquire (1.5s) + statement (2.5s) = 4.0s < 5.0s caller deadline
    assert!(pool.acquire_timeout + Duration::from_millis(2_500) < Duration::from_secs(5));

    // 2. Zero duration rejected for EVERY setting
    let one_s = Duration::from_secs(1);
    let two_s = Duration::from_secs(2);
    assert!(matches!(
        PostgresSessionLimits::new(Duration::ZERO, two_s, two_s, one_s),
        Err(PostgresSessionLimitsError::Zero { setting }) if setting == "lock_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, Duration::ZERO, two_s, one_s),
        Err(PostgresSessionLimitsError::Zero { setting }) if setting == "statement_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, two_s, Duration::ZERO, one_s),
        Err(PostgresSessionLimitsError::Zero { setting }) if setting == "idle_in_transaction_session_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, two_s, two_s, Duration::ZERO),
        Err(PostgresSessionLimitsError::Zero { setting }) if setting == "client_connection_check_interval"
    ));

    // 3. Fractional millisecond rejected for EVERY setting (including sub-ms and ms + 1ns)
    let frac = Duration::from_nanos(1_000_001);
    assert!(matches!(
        PostgresSessionLimits::new(frac, two_s, two_s, one_s),
        Err(PostgresSessionLimitsError::FractionalMillisecond { setting }) if setting == "lock_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, frac, two_s, one_s),
        Err(PostgresSessionLimitsError::FractionalMillisecond { setting }) if setting == "statement_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, two_s, frac, one_s),
        Err(PostgresSessionLimitsError::FractionalMillisecond { setting }) if setting == "idle_in_transaction_session_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, two_s, two_s, frac),
        Err(PostgresSessionLimitsError::FractionalMillisecond { setting }) if setting == "client_connection_check_interval"
    ));

    // 4. TooLong (> i32::MAX ms) rejected for EVERY setting; exact i32::MAX ms boundary accepted
    let max_ok_ms = Duration::from_millis(u64::try_from(i32::MAX).unwrap_or(0));
    let just_below_max = Duration::from_millis(u64::try_from(i32::MAX - 1).unwrap_or(0));
    let too_long = Duration::from_millis(u64::try_from(i32::MAX).unwrap_or(0) + 1);
    assert!(PostgresSessionLimits::new(just_below_max, max_ok_ms, max_ok_ms, max_ok_ms).is_ok());
    assert!(matches!(
        PostgresSessionLimits::new(too_long, too_long, two_s, one_s),
        Err(PostgresSessionLimitsError::TooLong { setting, .. }) if setting == "lock_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, too_long, two_s, one_s),
        Err(PostgresSessionLimitsError::TooLong { setting, .. }) if setting == "statement_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, two_s, too_long, one_s),
        Err(PostgresSessionLimitsError::TooLong { setting, .. }) if setting == "idle_in_transaction_session_timeout"
    ));
    assert!(matches!(
        PostgresSessionLimits::new(one_s, two_s, two_s, too_long),
        Err(PostgresSessionLimitsError::TooLong { setting, .. }) if setting == "client_connection_check_interval"
    ));

    // 5. lock_timeout must be strictly shorter than statement_timeout (equal and greater both rejected!)
    assert_eq!(
        PostgresSessionLimits::new(two_s, two_s, two_s, one_s),
        Err(PostgresSessionLimitsError::LockNotShorterThanStatement {
            lock_timeout: two_s,
            statement_timeout: two_s,
        })
    );
    assert_eq!(
        PostgresSessionLimits::new(Duration::from_millis(2_001), two_s, two_s, one_s),
        Err(PostgresSessionLimitsError::LockNotShorterThanStatement {
            lock_timeout: Duration::from_millis(2_001),
            statement_timeout: two_s,
        })
    );
    assert!(PostgresSessionLimits::new(Duration::from_millis(1_999), two_s, two_s, one_s).is_ok());

    // 6. Retry-safe ErrorProvenance unification: PostgresError::SizeOverflow is lasting Store
    assert_eq!(
        PostgresError::SizeOverflow { source: None }.provenance(),
        ErrorProvenance::Store
    );
    assert!(matches!(
        TableError::from_store(PostgresError::SizeOverflow { source: None }),
        TableError::Store(PostgresError::SizeOverflow { .. })
    ));
    assert!(matches!(
        TableBatchesError::from_store(PostgresError::SizeOverflow { source: None }),
        TableBatchesError::Store(PostgresError::SizeOverflow { .. })
    ));
    assert!(matches!(
        AppendError::from_store(PostgresError::SizeOverflow { source: None }),
        AppendError::Store(PostgresError::SizeOverflow { .. })
    ));
}

#[tokio::test]
async fn loop2_pg_live_session_limits_expiry_u64_max_and_multi_table_rollback() {
    let Some(db) = scratch::Scratch::create("red_team_v090_live").await else {
        return;
    };

    // 1. Verify live PostgreSQL 18 session GUC values set by PostgresSessionLimits::standard()
    let mut conn = assert_ok(db.control.acquire().await, "acquire control conn");
    let lock_t: String = assert_ok(
        sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(&mut *conn)
            .await,
        "SHOW lock_timeout",
    );
    let stmt_t: String = assert_ok(
        sqlx::query_scalar("SHOW statement_timeout")
            .fetch_one(&mut *conn)
            .await,
        "SHOW statement_timeout",
    );
    let idle_t: String = assert_ok(
        sqlx::query_scalar("SHOW idle_in_transaction_session_timeout")
            .fetch_one(&mut *conn)
            .await,
        "SHOW idle_in_transaction_session_timeout",
    );
    let check_t: String = assert_ok(
        sqlx::query_scalar("SHOW client_connection_check_interval")
            .fetch_one(&mut *conn)
            .await,
        "SHOW client_connection_check_interval",
    );
    drop(conn);
    assert_eq!(lock_t, "1s");
    assert_eq!(stmt_t, "2500ms");
    assert_eq!(idle_t, "30s");
    assert_eq!(check_t, "1s");

    let store = assert_ok(PostgresStore::from_pool(db.control.clone()).await, "store");

    // 2. Probe u64 ExpiryTick ordering across signed/unsigned i64 boundary on live Postgres!
    let t_exp = sk(b"pg_u64_expiry");
    let i64_max_u64 = u64::try_from(i64::MAX).unwrap_or(0);
    let mut seed = TableBatch::builder();
    seed.put(
        tk(b"t0"),
        Bytes::from_static(b"0"),
        Some(ExpiryTick::from_raw(0)),
    );
    seed.put(
        tk(b"t_i64_max"),
        Bytes::from_static(b"m"),
        Some(ExpiryTick::from_raw(i64_max_u64)),
    );
    seed.put(
        tk(b"t_above_i64"),
        Bytes::from_static(b"a"),
        Some(ExpiryTick::from_raw(i64_max_u64 + 1)),
    );
    seed.put(
        tk(b"t_u64_max"),
        Bytes::from_static(b"u"),
        Some(ExpiryTick::from_raw(u64::MAX)),
    );
    assert_ok(
        store
            .commit_table_batch(&t_exp, &assert_ok(seed.build(), "seed"))
            .await,
        "commit extreme u64 expiry ticks",
    );

    let page_signed_max = assert_ok(
        store
            .scan_expired_entries(&t_exp, ExpiryTick::from_raw(i64_max_u64), None, lim(10))
            .await,
        "scan at i64::MAX",
    );
    let keys_signed_max: Vec<Vec<u8>> = page_signed_max
        .entries
        .iter()
        .map(|entry| entry.key.as_bytes().to_vec())
        .collect();
    assert_eq!(
        keys_signed_max,
        vec![b"t0".to_vec(), b"t_i64_max".to_vec()],
        "u64 ticks > i64::MAX must NOT wrap negative or sort before 0/i64::MAX!"
    );

    let page_unsigned_max = assert_ok(
        store
            .scan_expired_entries(&t_exp, ExpiryTick::from_raw(u64::MAX), None, lim(10))
            .await,
        "scan at u64::MAX",
    );
    let keys_unsigned_max: Vec<Vec<u8>> = page_unsigned_max
        .entries
        .iter()
        .map(|entry| entry.key.as_bytes().to_vec())
        .collect();
    assert_eq!(
        keys_unsigned_max,
        vec![
            b"t0".to_vec(),
            b"t_i64_max".to_vec(),
            b"t_above_i64".to_vec(),
            b"t_u64_max".to_vec(),
        ]
    );

    // 3. Multi-table rollback atomicity + declaration-order conflict reporting on live Postgres
    let t1 = sk(b"pg_mt_1");
    let t2 = sk(b"pg_mt_2");
    let mut b1 = TableBatch::builder();
    b1.put(tk(b"dirty"), Bytes::from_static(b"x"), None);
    let mut b2 = TableBatch::builder();
    b2.expect(tk(b"z"), ExpectedEntry::Present);
    b2.expect(tk(b"a"), ExpectedEntry::Present);
    let b1_built = assert_ok(b1.build(), "b1");
    let b2_built = assert_ok(b2.build(), "b2");
    let err = assert_err(
        store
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
            .await,
        "t2 conflicts must roll back t1",
    );
    assert!(matches!(
        err,
        TableBatchesError::TableRejected {
            table,
            rejection: TableRejection::Conflict { first, rest },
        } if table == t2 && first.key == tk(b"z") && rest.len() == 1 && rest[0].key == tk(b"a")
    ));
    assert_eq!(
        assert_ok(store.get_entry(&t1, &tk(b"dirty")).await, "check t1 clean"),
        None
    );

    drop(store);

    // 4. Owned-pool PostgresStore::connect applies SessionProfile limits on default server sessions
    let scratch_url = sqlx::ConnectOptions::to_url_lossy(&db.options);
    let owned = assert_ok(
        PostgresStore::connect(scratch_url.as_str()).await,
        "PostgresStore::connect must apply SessionProfile limits to pass validation",
    );
    assert_ok(owned.close().await, "close owned PostgresStore");

    db.remove().await;
}

#[cfg(feature = "projection")]
#[tokio::test]
async fn loop2_pg_live_rebuild_clear_absent_or_expired_rollback_and_commit() {
    use mnesis::Version;
    use mnesis_postgres::PgAllPos;
    use mnesis_store::checkpoint::{
        CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
    };
    use mnesis_store::{
        AtomicCheckpointError, AtomicProjectionStore, PendingBatch, RawEventStore, pending_envelope,
    };

    let Some(db) = scratch::Scratch::create("red_team_v090_proj").await else {
        return;
    };
    let store = assert_ok(PostgresStore::from_pool(db.control.clone()).await, "store");
    let t1 = sk(b"pg_rb_t1");
    let t2 = sk(b"pg_rb_t2");
    let cp_id = sk(b"pg_rb_cp");
    let s1 = NonZeroU32::new(1).unwrap_or_else(|| unreachable!("1"));
    let s2 = NonZeroU32::new(2).unwrap_or_else(|| unreachable!("2"));

    let mut seed1 = TableBatch::builder();
    seed1.put(tk(b"k_live"), Bytes::from_static(b"never"), None);
    seed1.put(
        tk(b"k_exp"),
        Bytes::from_static(b"exp"),
        Some(ExpiryTick::from_raw(10)),
    );
    let mut seed2 = TableBatch::builder();
    seed2.put(
        tk(b"k_gate"),
        Bytes::from_static(b"gate"),
        Some(ExpiryTick::from_raw(20)),
    );
    let seed1_b = assert_ok(seed1.build(), "seed1");
    let seed2_b = assert_ok(seed2.build(), "seed2");
    assert_ok(
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &t1,
                    batch: &seed1_b,
                },
                ScopedTableBatch {
                    table: &t2,
                    batch: &seed2_b,
                },
            ])
            .await,
        "seed pg rebuild tables",
    );

    let seed_env = assert_ok(
        pending_envelope(Version::INITIAL)
            .event_type("Seed")
            .payload(b"seed".as_slice())
            .build(),
        "seed_env",
    );
    let pos1 = assert_ok(
        store
            .append(&sk(b"pg_rb_stream"), None, PendingBatch::of(&seed_env))
            .await,
        "append seed event for real PgAllPos",
    );
    let st1 = b"state1".to_vec();
    let rev1 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: None,
                    schema_version: s1,
                    position: pos1,
                    state: &st1,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await,
        "seed pg checkpoint",
    );

    let mut rb1 = TableBatch::builder();
    rb1.expect(
        tk(b"k_live"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(0)),
    );
    rb1.put(
        tk(b"k_fresh"),
        Bytes::from_static(b"ok"),
        Some(ExpiryTick::from_raw(99)),
    );
    let rb1_b = assert_ok(rb1.build(), "rb1");

    let mut rb2_fail = TableBatch::builder();
    rb2_fail.expect(
        tk(b"k_gate"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(19)),
    );
    let rb2_fail_b = assert_ok(rb2_fail.build(), "rb2_fail");

    let st2 = b"state2".to_vec();
    let err = assert_err(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: s2,
                    position: pos1,
                    state: &st2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1],
                &[
                    ScopedTableBatch {
                        table: &t1,
                        batch: &rb1_b,
                    },
                    ScopedTableBatch {
                        table: &t2,
                        batch: &rb2_fail_b,
                    },
                ],
            )
            .await,
        "AbsentOrExpired(19) must roll back clear + checkpoint on Postgres",
    );
    assert!(matches!(
        err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            table,
            rejection: TableRejection::Conflict { .. },
        }) if table == t2
    ));
    assert_eq!(
        assert_ok(
            store.scan_entries(&t1, &TableRange::all(), lim(10)).await,
            "t1 intact after rollback",
        )
        .entries
        .len(),
        2
    );

    // Exact boundary AbsentOrExpired(20) commits cleanly
    let mut rb2_ok = TableBatch::builder();
    rb2_ok.expect(
        tk(b"k_gate"),
        ExpectedEntry::AbsentOrExpired(ExpiryTick::from_raw(20)),
    );
    rb2_ok.put(tk(b"k_gate"), Bytes::from_static(b"updated"), None);
    let rb2_ok_b = assert_ok(rb2_ok.build(), "rb2_ok");

    let rev2 = assert_ok(
        store
            .commit_checkpoint_with_tables(
                &cp_id,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: s2,
                    position: pos1,
                    state: &st2,
                    mode: CheckpointMode::Rebuild,
                },
                &[&t1],
                &[
                    ScopedTableBatch {
                        table: &t1,
                        batch: &rb1_b,
                    },
                    ScopedTableBatch {
                        table: &t2,
                        batch: &rb2_ok_b,
                    },
                ],
            )
            .await,
        "AbsentOrExpired(20) rebuild must commit on Postgres",
    );
    assert!(rev2 > rev1);
    assert_eq!(
        assert_ok(
            CheckpointStore::<Vec<u8>, PgAllPos>::hydrate_checkpoint(&store, &cp_id, s2).await,
            "hydrate schema 2",
        ),
        CheckpointHydrated::Found {
            revision: rev2,
            position: pos1,
            state: st2,
        }
    );
    let t1_exp = assert_ok(
        store
            .scan_expired_entries(&t1, ExpiryTick::from_raw(u64::MAX), None, lim(10))
            .await,
        "t1 expired after rebuild",
    );
    assert_eq!(t1_exp.entries.len(), 1);
    assert_eq!(t1_exp.entries[0].key, tk(b"k_fresh"));
    assert_eq!(
        assert_ok(
            store
                .scan_expired_entries(&t2, ExpiryTick::from_raw(u64::MAX), None, lim(10))
                .await,
            "t2 expired after rebuild",
        )
        .entries,
        Vec::new()
    );

    drop(store);
    db.remove().await;
}
