//! The operator's autovacuum script, applied to a live server.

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

#[cfg(feature = "projection")]
use std::num::NonZeroU32;

#[cfg(feature = "projection")]
use mnesis_postgres::PgAllPos;
use mnesis_postgres::{PostgresError, PostgresStore};
#[cfg(feature = "projection")]
use mnesis_store::StreamKey;
#[cfg(feature = "projection")]
use mnesis_store::checkpoint::{CheckpointMode, CheckpointStore, CheckpointWrite};
use sqlx::PgPool;

use scratch::Scratch;

/// Versions and SHA-384 checksums of the migrations published in 0.8.4.
const PUBLISHED_SCHEMA: [(i64, &str); 9] = [
    (
        1,
        "601068893e48814fe04130dc9a6c488ebe67578eb909b3e62d475d246627b1727c9ca123401d7eefa5ed660b7751a4d1",
    ),
    (
        2,
        "9d84465d329c165015362c3e337d696f69e330a61f6dc5801f18a7bb331c9b924b709424c396d5ced217b08837cc66e2",
    ),
    (
        3,
        "5981417fbad9fa1da7054cc080d01632014716b8ce75dffff0d9d88f07a7e975e754516d5db952c8e3b769a81df9e10a",
    ),
    (
        4,
        "452518f779c9aefa8f775366b6a2e5dc67a519e396071dacc3cb63aae1c2eaabb873e98881d943ae21b5875334246f36",
    ),
    (
        5,
        "d8c9be553e132cdcc31c11d4dd8b3f80686ddfa4446e5e5103f043a754186cda4c257cb6f7208b37fbdab74093c08df2",
    ),
    (
        6,
        "ce463ecda9fd53b2cb3bfe4428e096e5335d41f1975e437aa778ff66ad23d17d2c2356c696ae52a40f21ae065a9a09a3",
    ),
    (
        7,
        "801e06abd05cf5a1ce71cd2a680cb46270286005264503da7b8eb62729a7c452f741f2004b32711b9927eae349dfe8df",
    ),
    (
        8,
        "556c7037fc1d39ae3b8e6285e88b0ce561fc92f79190a8bf6a731997a1527bd3d2cdac00680aa14c21edea07b9818877",
    ),
    (
        9,
        "02db4704873ed4152bbf6a7e1b2c2f399fda452113cd049a6a2e238bd572e70c37952ae6b8a96fc5844388e864747a48",
    ),
];

async fn reloptions(control: &PgPool, table: &str) -> Vec<String> {
    let stored: Option<Vec<String>> = sqlx::query_scalar(
        "SELECT reloptions FROM pg_catalog.pg_class WHERE oid = pg_catalog.to_regclass($1)",
    )
    .bind(table)
    .fetch_one(control)
    .await
    .unwrap();
    stored.unwrap_or_default()
}

async fn assert_tuned(control: &PgPool) {
    assert_eq!(
        reloptions(control, "mnesis.checkpoints").await,
        [
            "autovacuum_vacuum_scale_factor=0.0",
            "autovacuum_vacuum_threshold=50",
            "autovacuum_analyze_scale_factor=0.0",
            "autovacuum_analyze_threshold=50",
            "fillfactor=70",
        ]
    );
    for table in ["mnesis.authorities", "mnesis.inbox_policies"] {
        assert_eq!(
            reloptions(control, table).await,
            [
                "autovacuum_vacuum_scale_factor=0.0",
                "autovacuum_vacuum_threshold=500",
                "fillfactor=80",
            ],
            "{table}"
        );
    }
    assert_eq!(
        reloptions(control, "mnesis.snapshots").await,
        [
            "autovacuum_vacuum_scale_factor=0.02",
            "autovacuum_vacuum_threshold=200",
        ]
    );
}

#[tokio::test]
async fn tuning_sets_exact_reloptions() {
    let Some(scratch) = Scratch::create("tuning_exact").await else {
        return;
    };
    assert_eq!(
        reloptions(&scratch.control, "mnesis.checkpoints").await,
        Vec::<String>::new()
    );
    PostgresStore::tune_autovacuum(&scratch.control)
        .await
        .unwrap();
    assert_tuned(&scratch.control).await;
    scratch.remove().await;
}

#[tokio::test]
async fn tuning_twice_is_identical() {
    let Some(scratch) = Scratch::create("tuning_twice").await else {
        return;
    };
    for _ in 0..2 {
        PostgresStore::tune_autovacuum(&scratch.control)
            .await
            .unwrap();
        assert_tuned(&scratch.control).await;
    }
    scratch.remove().await;
}

/// Open and close a store as a new client would.
async fn open_once(scratch: &Scratch) {
    let pool = limits::pool_options()
        .max_connections(2)
        .connect_with(scratch.options.clone())
        .await
        .unwrap();
    drop(PostgresStore::from_pool(pool.clone()).await.unwrap());
    pool.close().await;
}

#[tokio::test]
async fn tuned_database_still_opens() {
    let Some(scratch) = Scratch::create("tuning_open").await else {
        return;
    };
    open_once(&scratch).await;
    PostgresStore::tune_autovacuum(&scratch.control)
        .await
        .unwrap();
    open_once(&scratch).await;
    // An already current database is migrated without losing the settings.
    PostgresStore::migrate(&scratch.control).await.unwrap();
    assert_tuned(&scratch.control).await;
    scratch.remove().await;
}

#[tokio::test]
async fn schema_is_still_nine() {
    let Some(scratch) = Scratch::create("tuning_schema").await else {
        return;
    };
    PostgresStore::tune_autovacuum(&scratch.control)
        .await
        .unwrap();
    let installed: Vec<(i64, String)> = sqlx::query_as(
        "SELECT version, pg_catalog.encode(checksum, 'hex') FROM mnesis._sqlx_migrations \
         WHERE success ORDER BY version",
    )
    .fetch_all(&scratch.control)
    .await
    .unwrap();
    assert_eq!(
        installed,
        PUBLISHED_SCHEMA.map(|(version, checksum)| (version, checksum.to_owned()))
    );
    scratch.remove().await;
}

#[tokio::test]
async fn tuning_leaves_state_entries_alone() {
    let Some(scratch) = Scratch::create("tuning_entries").await else {
        return;
    };
    let before = reloptions(&scratch.control, "mnesis.state_entries").await;
    assert_ne!(
        before,
        Vec::<String>::new(),
        "migration 9 sets these options"
    );
    PostgresStore::tune_autovacuum(&scratch.control)
        .await
        .unwrap();
    assert_eq!(
        reloptions(&scratch.control, "mnesis.state_entries").await,
        before
    );
    scratch.remove().await;
}

#[tokio::test]
async fn failed_tuning_changes_nothing() {
    let Some(scratch) = Scratch::create("tuning_failed").await else {
        return;
    };
    // The script's last statement names this table.
    sqlx::query("DROP TABLE mnesis.snapshots")
        .execute(&scratch.control)
        .await
        .unwrap();
    let refused = PostgresStore::tune_autovacuum(&scratch.control).await;
    assert!(
        matches!(&refused, Err(PostgresError::Sqlx(source))
            if source.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref()
                == Some("42P01")),
        "{refused:?}"
    );
    for table in [
        "mnesis.checkpoints",
        "mnesis.authorities",
        "mnesis.inbox_policies",
    ] {
        assert_eq!(
            reloptions(&scratch.control, table).await,
            Vec::<String>::new(),
            "{table}"
        );
    }
    scratch.remove().await;
}

/// Both orders of a writer and the script, each held open while the other runs.
/// Sessions wait at most `lock_timeout`, so a blocked one fails.
#[cfg(feature = "projection")]
#[tokio::test]
async fn tuning_under_write_load_blocks_no_writer() {
    let Some(scratch) = Scratch::create("tuning_load").await else {
        return;
    };
    let store = PostgresStore::from_pool(scratch.control.clone())
        .await
        .unwrap();
    let id = StreamKey::from_bytes("tuned-under-load");
    let write = |expected, seq| CheckpointWrite {
        expected,
        schema_version: NonZeroU32::MIN,
        position: PgAllPos::new(store.history(), 1, seq),
        state: const { &Vec::new() },
        mode: CheckpointMode::Advance,
    };
    let first = store.commit_checkpoint(&id, write(None, 1)).await.unwrap();

    // `INSERT`, `UPDATE` and `DELETE` take ROW EXCLUSIVE on their table.
    let mut writer = scratch.control.begin().await.unwrap();
    sqlx::raw_sql(
        "UPDATE mnesis.checkpoints SET schema_version = schema_version; \
         LOCK TABLE mnesis.checkpoints, mnesis.authorities, mnesis.inbox_policies, \
         mnesis.snapshots IN ROW EXCLUSIVE MODE",
    )
    .execute(&mut *writer)
    .await
    .unwrap();
    PostgresStore::tune_autovacuum(&scratch.control)
        .await
        .expect("the script must not wait for an open writer");
    writer.commit().await.unwrap();

    let mut tuning = scratch.control.begin().await.unwrap();
    sqlx::raw_sql(PostgresStore::AUTOVACUUM_SQL)
        .execute(&mut *tuning)
        .await
        .unwrap();
    store
        .commit_checkpoint(&id, write(Some(first), 2))
        .await
        .expect("a writer must not wait for an open script");
    let mut other = scratch.control.begin().await.unwrap();
    sqlx::query(
        "LOCK TABLE mnesis.authorities, mnesis.inbox_policies, mnesis.snapshots \
         IN ROW EXCLUSIVE MODE NOWAIT",
    )
    .execute(&mut *other)
    .await
    .expect("every tuned table must accept writers");
    other.rollback().await.unwrap();
    tuning.commit().await.unwrap();
    assert_tuned(&scratch.control).await;
    drop(store);
    scratch.remove().await;
}
