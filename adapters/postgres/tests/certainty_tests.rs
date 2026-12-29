//! What a failed store call proves, with the server's own errors: `NotApplied`
//! only where nothing was written and the cause can pass by itself.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "native database test assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

#[path = "support/scratch.rs"]
mod scratch;

#[path = "support/table_lock.rs"]
mod table_lock;

#[cfg(feature = "projection")]
use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use bytes::Bytes;
#[cfg(feature = "projection")]
use mnesis_postgres::PgAllPos;
use mnesis_postgres::{PostgresError, PostgresSessionLimits, PostgresStore};
#[cfg(feature = "projection")]
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::table::{
    CommittedBatch, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError,
    TableError, TableKey, TableRange,
};
use mnesis_store::{ErrorProvenance, StoreError, StreamKey};
use sqlx::error::DatabaseError;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Error as SqlxError, PgPool};
use tokio::task::{JoinSet, yield_now};
use tokio::time::timeout;

use scratch::Scratch;

const DEADLINE: Duration = Duration::from_secs(10);
const SUT: &str = "mnesis-certainty";

const LOCK_TABLE: &str = "SELECT pg_advisory_xact_lock($1)";

/// A store on its own pool, whose sessions carry the name [`SUT`].
struct Sut {
    store: PostgresStore,
    pool: PgPool,
}

impl Sut {
    async fn open(scratch: &Scratch, settings: &[(&str, &str)]) -> Self {
        let pool = limits::pool_options()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(3))
            .connect_with(
                scratch
                    .options
                    .clone()
                    .application_name(SUT)
                    .options(settings.iter().copied()),
            )
            .await
            .unwrap();
        Self::over(pool).await
    }

    async fn over(pool: PgPool) -> Self {
        let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
        Self { store, pool }
    }

    async fn close(self) {
        drop(self.store);
        timeout(DEADLINE, self.pool.close()).await.unwrap();
    }
}

fn table(name: &'static str) -> StreamKey {
    StreamKey::from_bytes(name)
}

fn put(value: &'static [u8]) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch.put(
        TableKey::try_from_slice(b"row").unwrap(),
        Bytes::from_static(value),
        None,
    );
    batch.build().unwrap()
}

async fn values(control: &PgPool, table: &StreamKey) -> Vec<Vec<u8>> {
    sqlx::query_scalar(
        "SELECT e.value FROM mnesis.state_entries e JOIN mnesis.keys k ON k.number = e.table_id \
         WHERE k.value = $1 ORDER BY e.entry_key",
    )
    .bind(table.as_bytes())
    .fetch_all(control)
    .await
    .unwrap()
}

fn code(error: &PostgresError) -> Option<String> {
    let PostgresError::Sqlx(source) = error else {
        return None;
    };
    source
        .as_database_error()
        .and_then(DatabaseError::code)
        .map(std::borrow::Cow::into_owned)
}

type Outcome = Result<CommittedBatch, TableError<PostgresError>>;

fn assert_not_applied(outcome: &Outcome, sqlstate: &str) {
    assert!(
        matches!(outcome, Err(TableError::NotApplied(error)) if code(error).as_deref() == Some(sqlstate)),
        "expected NotApplied with {sqlstate}: {outcome:?}"
    );
}

fn assert_store(outcome: &Outcome, sqlstate: &str) {
    assert!(
        matches!(outcome, Err(TableError::Store(error)) if code(error).as_deref() == Some(sqlstate)),
        "expected Store with {sqlstate}: {outcome:?}"
    );
}

/// The backend of a [`Sut`] session that waits for a lock.
async fn blocked_backend(control: &PgPool) -> i32 {
    timeout(DEADLINE, async {
        loop {
            let waiting: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE application_name = $1 \
                 AND datname = current_database() AND wait_event_type = 'Lock' LIMIT 1",
            )
            .bind(SUT)
            .fetch_optional(control)
            .await
            .unwrap();
            if let Some(pid) = waiting {
                break pid;
            }
            yield_now().await;
        }
    })
    .await
    .expect("the store call must reach the held lock")
}

#[tokio::test]
async fn pool_timeout_is_not_applied() {
    let Some(scratch) = Scratch::create("pool_timeout").await else {
        return;
    };
    let pool = limits::pool_options()
        .max_connections(2)
        .acquire_timeout(Duration::from_millis(50))
        .connect_with(scratch.options.clone())
        .await
        .unwrap();
    let sut = Sut::over(pool).await;
    // The listener holds one connection once both can no longer be taken.
    let held = timeout(DEADLINE, async {
        loop {
            let first = sut.pool.acquire().await.unwrap();
            if sut.pool.acquire().await.is_err() {
                break first;
            }
        }
    })
    .await
    .unwrap();
    let rows = table("rows");
    let outcome = sut.store.commit_table_batch(&rows, &put(b"v")).await;
    assert!(
        matches!(
            outcome,
            Err(TableError::NotApplied(PostgresError::Sqlx(
                SqlxError::PoolTimedOut
            )))
        ),
        "{outcome:?}"
    );
    assert_eq!(values(&scratch.control, &rows).await, Vec::<Vec<u8>>::new());
    drop(held);
    sut.store
        .commit_table_batch(&rows, &put(b"v"))
        .await
        .expect("the same batch commits once a connection is free");
    assert_eq!(values(&scratch.control, &rows).await, [b"v".to_vec()]);
    sut.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn closed_pool_is_not_applied() {
    let Some(scratch) = Scratch::create("closed_pool").await else {
        return;
    };
    let sut = Sut::open(&scratch, &[]).await;
    sut.pool.close().await;
    let rows = table("rows");
    let outcome = sut.store.commit_table_batch(&rows, &put(b"v")).await;
    assert!(
        matches!(
            outcome,
            Err(TableError::NotApplied(PostgresError::Sqlx(
                SqlxError::PoolClosed
            )))
        ),
        "{outcome:?}"
    );
    assert_eq!(values(&scratch.control, &rows).await, Vec::<Vec<u8>>::new());
    sut.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn lock_timeout_is_not_applied() {
    let Some(scratch) = Scratch::create("lock_timeout").await else {
        return;
    };
    let sut = Sut::open(&scratch, &[("lock_timeout", "200ms")]).await;
    let rows = table("rows");
    let mut holder = scratch.control.begin().await.unwrap();
    sqlx::query(LOCK_TABLE)
        .bind(table_lock::lock_id(rows.as_bytes(), None))
        .execute(&mut *holder)
        .await
        .unwrap();
    let started = Instant::now();
    let outcome = timeout(
        Duration::from_secs(3),
        sut.store.commit_table_batch(&rows, &put(b"v")),
    )
    .await
    .expect("lock_timeout must end the wait");
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert_not_applied(&outcome, "55P03");
    holder.rollback().await.unwrap();
    assert_eq!(values(&scratch.control, &rows).await, Vec::<Vec<u8>>::new());
    sut.store
        .commit_table_batch(&rows, &put(b"v"))
        .await
        .expect("the same batch commits once the lock is free");
    sut.close().await;
    scratch.remove().await;
}

/// The server's documentation names "a table, index, row, or other database
/// object"; this pins that an advisory lock is one of them.
#[tokio::test]
async fn advisory_lock_wait_honors_lock_timeout() {
    let Some(scratch) = Scratch::create("advisory_wait").await else {
        return;
    };
    let mut holder = scratch.control.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(1)")
        .execute(&mut *holder)
        .await
        .unwrap();
    let mut waiter = scratch.control.begin().await.unwrap();
    sqlx::query("SET LOCAL lock_timeout = '100ms'")
        .execute(&mut *waiter)
        .await
        .unwrap();
    let refused = timeout(
        Duration::from_secs(3),
        sqlx::query("SELECT pg_advisory_xact_lock(1)").execute(&mut *waiter),
    )
    .await
    .expect("lock_timeout must end the wait")
    .unwrap_err();
    assert_eq!(
        refused
            .as_database_error()
            .and_then(DatabaseError::code)
            .as_deref(),
        Some("55P03")
    );
    waiter.rollback().await.unwrap();
    holder.rollback().await.unwrap();
    scratch.remove().await;
}

#[tokio::test]
async fn idle_transaction_releases_its_locks() {
    let Some(scratch) = Scratch::create("idle_holder").await else {
        return;
    };
    let brief = PostgresSessionLimits::new(
        Duration::from_secs(5),
        Duration::from_secs(15),
        Duration::from_millis(200),
        Duration::from_secs(1),
    )
    .unwrap();
    let silent = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(move |connection, _| Box::pin(brief.apply(connection)))
        .connect_with(scratch.options.clone())
        .await
        .unwrap();
    let sut = Sut::open(&scratch, &[]).await;
    let rows = table("rows");
    let mut holder = silent.begin().await.unwrap();
    sqlx::query(LOCK_TABLE)
        .bind(table_lock::lock_id(rows.as_bytes(), None))
        .execute(&mut *holder)
        .await
        .unwrap();
    // The holder sends nothing more; only the server can release its lock.
    timeout(
        Duration::from_secs(4),
        sut.store.commit_table_batch(&rows, &put(b"v")),
    )
    .await
    .expect("the server must end the silent transaction")
    .unwrap();
    sqlx::query("SELECT 1")
        .execute(&mut *holder)
        .await
        .expect_err("the holder's session was terminated");
    drop(holder);
    sut.close().await;
    silent.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn caller_pool_without_limits_is_refused() {
    let Some(scratch) = Scratch::create("no_limits").await else {
        return;
    };
    let settings = [
        "lock_timeout",
        "statement_timeout",
        "idle_in_transaction_session_timeout",
        "client_connection_check_interval",
    ];
    for missing in settings {
        let pool =
            PgPoolOptions::new()
                .max_connections(2)
                .connect_with(scratch.options.clone().options(
                    settings.map(|name| (name, if name == missing { "0" } else { "1000" })),
                ))
                .await
                .unwrap();
        let refused = PostgresStore::from_pool(pool.clone()).await.err();
        assert!(
            matches!(refused, Some(PostgresError::SessionLimits { setting }) if setting == missing),
            "{missing}: {refused:?}"
        );
        pool.close().await;
    }
    scratch.remove().await;
}

/// Commit two tables while a control transaction holds the second one's row, so
/// the first is already staged; then end the store's session.
async fn terminate_between_tables(
    scratch: &Scratch,
    sut: &Sut,
    first: &StreamKey,
    second: &StreamKey,
) -> TableBatchesError<PostgresError> {
    let mut holder = scratch.control.begin().await.unwrap();
    let locked = sqlx::query(
        "SELECT FROM mnesis.state_entries e JOIN mnesis.keys k ON k.number = e.table_id \
         WHERE k.value = $1 FOR UPDATE OF e",
    )
    .bind(second.as_bytes())
    .execute(&mut *holder)
    .await
    .unwrap();
    assert_eq!(locked.rows_affected(), 1);
    let mut pending = JoinSet::new();
    let (store, one, two) = (sut.store.clone(), first.clone(), second.clone());
    pending.spawn(async move {
        let batch = put(b"after");
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &one,
                    batch: &batch,
                },
                ScopedTableBatch {
                    table: &two,
                    batch: &batch,
                },
            ])
            .await
    });
    let backend = blocked_backend(&scratch.control).await;
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(backend)
        .fetch_one(&scratch.control)
        .await
        .unwrap();
    assert!(terminated);
    let outcome = timeout(DEADLINE, pending.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    holder.rollback().await.unwrap();
    outcome.expect_err("the session ended before COMMIT")
}

#[tokio::test]
async fn crash_between_tables_leaves_neither() {
    let Some(scratch) = Scratch::create("crash_between").await else {
        return;
    };
    let sut = Sut::open(&scratch, &[]).await;
    let [first, second] = ["first", "second"].map(table);
    for each in [&first, &second] {
        sut.store
            .commit_table_batch(each, &put(b"before"))
            .await
            .unwrap();
    }
    terminate_between_tables(&scratch, &sut, &first, &second).await;
    sut.close().await;

    let reopened = Sut::open(&scratch, &[]).await;
    for each in [&first, &second] {
        let page = reopened
            .store
            .scan_entries(each, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap();
        let found: Vec<&[u8]> = page.entries.iter().map(|row| row.value.as_ref()).collect();
        assert_eq!(found, [b"before".as_slice()]);
    }
    reopened.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn terminated_backend_is_not_applied() {
    let Some(scratch) = Scratch::create("terminated").await else {
        return;
    };
    let sut = Sut::open(&scratch, &[]).await;
    let [first, second] = ["first", "second"].map(table);
    for each in [&first, &second] {
        sut.store
            .commit_table_batch(each, &put(b"before"))
            .await
            .unwrap();
    }
    let outcome = terminate_between_tables(&scratch, &sut, &first, &second).await;
    assert!(
        matches!(&outcome, TableBatchesError::NotApplied(error)
            if code(error).as_deref() == Some("57P01")),
        "{outcome:?}"
    );
    for each in [&first, &second] {
        assert_eq!(values(&scratch.control, each).await, [b"before".to_vec()]);
    }
    sut.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn deadlock_is_not_applied() {
    let Some(scratch) = Scratch::create("deadlock").await else {
        return;
    };
    // Shorter than `lock_timeout` (1 s) and `other`'s 30 s detector so the store
    // session always breaks the cycle with `40P01` before `lock_timeout` fires.
    let sut = Sut::open(&scratch, &[("deadlock_timeout", "200ms")]).await;
    let [first, second] = ["first", "second"].map(table);
    for each in [&first, &second] {
        sut.store
            .commit_table_batch(each, &put(b"before"))
            .await
            .unwrap();
    }
    let take = "UPDATE mnesis.state_entries e SET value = 'control' FROM mnesis.keys k \
                WHERE k.number = e.table_id AND k.value = $1";
    let mut other = scratch.control.begin().await.unwrap();
    // The store's session must be the one that detects the cycle.
    sqlx::raw_sql("SET LOCAL deadlock_timeout = '30s'; SET LOCAL lock_timeout = '30s'")
        .execute(&mut *other)
        .await
        .unwrap();
    sqlx::query(take)
        .bind(second.as_bytes())
        .execute(&mut *other)
        .await
        .unwrap();
    let mut pending = JoinSet::new();
    let (store, one, two) = (sut.store.clone(), first.clone(), second.clone());
    pending.spawn(async move {
        let batch = put(b"store");
        store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &one,
                    batch: &batch,
                },
                ScopedTableBatch {
                    table: &two,
                    batch: &batch,
                },
            ])
            .await
    });
    blocked_backend(&scratch.control).await;
    timeout(
        DEADLINE,
        sqlx::query(take)
            .bind(first.as_bytes())
            .execute(&mut *other),
    )
    .await
    .expect("the server must break the cycle")
    .unwrap();
    other.commit().await.unwrap();
    let outcome = pending.join_next().await.unwrap().unwrap();
    assert!(
        matches!(&outcome, Err(TableBatchesError::NotApplied(error))
            if code(error).as_deref() == Some("40P01")),
        "{outcome:?}"
    );
    for each in [&first, &second] {
        assert_eq!(values(&scratch.control, each).await, [b"control".to_vec()]);
    }
    sut.close().await;
    scratch.remove().await;
}

/// State tables always run at READ COMMITTED. A checkpoint uses the session's
/// default, so a stricter one makes the server refuse a concurrent update.
#[cfg(feature = "projection")]
#[tokio::test]
async fn serialization_failure_is_not_applied() {
    let Some(scratch) = Scratch::create("serialization").await else {
        return;
    };
    let sut = Sut::open(
        &scratch,
        &[("default_transaction_isolation", "serializable")],
    )
    .await;
    let id = table("checkpoint");
    let history = sut.store.history();
    let first = sut
        .store
        .commit_checkpoint(
            &id,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: PgAllPos::new(history, 1, 1),
                state: &b"before".to_vec(),
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap();
    let mut other = scratch.control.begin().await.unwrap();
    sqlx::query("UPDATE mnesis.checkpoints SET state = 'control'")
        .execute(&mut *other)
        .await
        .unwrap();
    let mut pending = JoinSet::new();
    let (store, target) = (sut.store.clone(), id.clone());
    pending.spawn(async move {
        store
            .commit_checkpoint(
                &target,
                CheckpointWrite {
                    expected: Some(first),
                    schema_version: NonZeroU32::MIN,
                    position: PgAllPos::new(history, 1, 2),
                    state: &b"store".to_vec(),
                    mode: CheckpointMode::Advance,
                },
            )
            .await
    });
    blocked_backend(&scratch.control).await;
    other.commit().await.unwrap();
    let outcome = pending.join_next().await.unwrap().unwrap();
    assert!(
        matches!(&outcome, Err(CheckpointError::NotApplied(error))
            if code(error).as_deref() == Some("40001")),
        "{outcome:?}"
    );
    assert_eq!(
        sut.store
            .hydrate_checkpoint(&id, NonZeroU32::MIN)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: first,
            position: PgAllPos::new(history, 1, 1),
            state: b"control".to_vec(),
        }
    );
    sut.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn revoked_privilege_is_store() {
    let Some(scratch) = Scratch::create("revoked").await else {
        return;
    };
    // Roles belong to the whole server; an interrupted run may have left this one.
    sqlx::raw_sql(
        "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'mnesis_certainty_role') \
         THEN CREATE ROLE mnesis_certainty_role; END IF; END $$; \
         GRANT USAGE ON SCHEMA mnesis TO mnesis_certainty_role; \
         GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA mnesis TO mnesis_certainty_role; \
         GRANT USAGE ON ALL SEQUENCES IN SCHEMA mnesis TO mnesis_certainty_role",
    )
    .execute(&scratch.control)
    .await
    .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|connection, _| {
            Box::pin(async move {
                PostgresSessionLimits::standard()
                    .apply(&mut *connection)
                    .await?;
                sqlx::query("SET ROLE mnesis_certainty_role")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(scratch.options.clone())
        .await
        .unwrap();
    let sut = Sut::over(pool).await;
    let rows = table("rows");
    sut.store
        .commit_table_batch(&rows, &put(b"v"))
        .await
        .unwrap();
    sqlx::query("REVOKE INSERT ON mnesis.state_entries FROM mnesis_certainty_role")
        .execute(&scratch.control)
        .await
        .unwrap();
    let outcome = sut.store.commit_table_batch(&rows, &put(b"w")).await;
    sut.close().await;
    sqlx::raw_sql("DROP OWNED BY mnesis_certainty_role; DROP ROLE mnesis_certainty_role")
        .execute(&scratch.control)
        .await
        .unwrap();
    assert_store(&outcome, "42501");
    assert_eq!(values(&scratch.control, &rows).await, [b"v".to_vec()]);
    scratch.remove().await;
}

#[tokio::test]
async fn missing_table_is_store() {
    let Some(scratch) = Scratch::create("missing_table").await else {
        return;
    };
    let sut = Sut::open(&scratch, &[]).await;
    sqlx::query("DROP TABLE mnesis.state_entries")
        .execute(&scratch.control)
        .await
        .unwrap();
    let outcome = sut
        .store
        .commit_table_batch(&table("rows"), &put(b"v"))
        .await;
    assert_store(&outcome, "42P01");
    sut.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn constraint_violation_is_store() {
    let Some(scratch) = Scratch::create("constraint").await else {
        return;
    };
    let sut = Sut::open(&scratch, &[]).await;
    sqlx::query("ALTER TABLE mnesis.state_entries ADD CHECK (octet_length(value) < 4)")
        .execute(&scratch.control)
        .await
        .unwrap();
    let rows = table("rows");
    let outcome = sut.store.commit_table_batch(&rows, &put(b"long")).await;
    assert_store(&outcome, "23514");
    assert_eq!(values(&scratch.control, &rows).await, Vec::<Vec<u8>>::new());
    sut.close().await;
    scratch.remove().await;
}

#[tokio::test]
async fn undecodable_column_is_store() {
    let Some(scratch) = Scratch::create("undecodable").await else {
        return;
    };
    let sut = Sut::open(&scratch, &[]).await;
    let rows = table("rows");
    sut.store
        .commit_table_batch(&rows, &put(b"v"))
        .await
        .unwrap();
    sqlx::raw_sql(
        "ALTER TABLE mnesis.state_entries DROP CONSTRAINT state_entries_revision_check; \
         ALTER TABLE mnesis.state_entries ALTER COLUMN revision TYPE text",
    )
    .execute(&scratch.control)
    .await
    .unwrap();
    let outcome = sut
        .store
        .get_entry(&rows, &TableKey::try_from_slice(b"row").unwrap())
        .await;
    assert!(
        matches!(&outcome, Err(TableError::Store(error @ PostgresError::Sqlx(SqlxError::ColumnDecode { .. })))
            if error.provenance() == ErrorProvenance::Store),
        "{outcome:?}"
    );
    sut.close().await;
    scratch.remove().await;
}
