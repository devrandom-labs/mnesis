//! `PostgresStore` conformance against the executable store contract (#281).
//!
//! Skips (passes vacuously) when `DATABASE_URL` is unset — the native test hook
//! supplies a real URL in CI and runs serially (`--test-threads=1`), so each
//! test's fresh-store factory TRUNCATEs for isolation.

#![allow(clippy::unwrap_used, reason = "tests")]
#![allow(clippy::expect_used, reason = "tests")]
#![allow(clippy::missing_panics_doc, reason = "tests")]

use mnesis_postgres::{History, PgAllPos, PostgresStore};

fn have_db() -> bool {
    std::env::var("DATABASE_URL").is_ok()
}

/// Fresh store over truncated tables. Only called when `have_db()`.
async fn open_fresh() -> (PostgresStore, ()) {
    let url = std::env::var("DATABASE_URL").expect("guarded by skip_unless");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(12)
        .connect(&url)
        .await
        .expect("connect pool");
    // Migrate explicitly FIRST, then validate and truncate: on a fresh
    // database the `events` table does
    // not exist yet, so truncating before creation would fail. Tests run
    // serially (the native hook invokes nextest with `--test-threads=1`), so
    // TRUNCATE gives each test a clean, isolated slate against the shared
    // table.
    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool.clone())
        .await
        .expect("from_pool");
    sqlx::raw_sql(
        "TRUNCATE mnesis.state_entries, mnesis.inbox_policies, mnesis.commands, \
         mnesis.authorities, mnesis.events, mnesis.snapshots, mnesis.checkpoints, \
         mnesis.keys RESTART IDENTITY; \
         ALTER SEQUENCE mnesis.state_revision_seq RESTART WITH 1",
    )
    .execute(&pool)
    .await
    .expect("truncate store tables");
    (store, ())
}

async fn reopen_existing(store: PostgresStore, (): ()) -> (PostgresStore, ()) {
    drop(store);
    let url = std::env::var("DATABASE_URL").expect("guarded by skip_unless");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(12)
        .connect(&url)
        .await
        .expect("reconnect pool");
    let reopened = PostgresStore::from_pool(pool).await.expect("from_pool");
    (reopened, ())
}

#[cfg(feature = "projection")]
async fn sample_position(txid: u64, seq: u64) -> PgAllPos {
    let url = std::env::var("DATABASE_URL").expect("guarded by skip_unless");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect pool");
    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool.clone())
        .await
        .expect("from_pool");
    let history = store.history();
    drop(store);
    pool.close().await;
    PgAllPos::new(history, txid, seq)
}

mnesis_store_testing::conformance_command_inbox! {
    factory: open_fresh,
    skip_unless: have_db,
}

// Optional atomic laws live in atomic_tests.rs with the import feature.
mnesis_store_testing::conformance! {
    factory: open_fresh,
    skip_unless: have_db,
}

// "Reopen" = a brand-new pool + store over the same database (no truncate!).
mnesis_store_testing::conformance_lifecycle! {
    open: open_fresh,
    reopen: reopen_existing,
    skip_unless: have_db,
}

mnesis_store_testing::conformance_state_table! {
    factory: open_fresh,
    skip_unless: have_db,
}

mnesis_store_testing::conformance_all_watermark! {
    factory: open_fresh,
    skip_unless: have_db,
}

mnesis_store_testing::conformance_state_table_lifecycle! {
    open: open_fresh,
    reopen: reopen_existing,
    skip_unless: have_db,
}

#[cfg(feature = "projection")]
mnesis_store_testing::conformance_atomic_projection! {
    factory: open_fresh,
    positions: (sample_position(1, 5).await, sample_position(2, 1).await),
    skip_unless: have_db,
}

// ---------------------------------------------------------------------------
// `PgAllPos` ordering: locked by a compile-time test in `position.rs`, also
// verified here against the public API.
// ---------------------------------------------------------------------------

/// `PgAllPos` ord: lower `txid` wins regardless of `seq`.
/// Mirrors the lock test in `position.rs` but exercises the public API.
#[test]
fn pg_all_pos_ord_txid_first() {
    let history = History::new([1; 16]);
    assert!(PgAllPos::new(history, 1, 9) < PgAllPos::new(history, 2, 0));
    assert!(PgAllPos::new(history, 3, 1) < PgAllPos::new(history, 3, 2));
    assert_eq!(PgAllPos::new(history, 5, 5), PgAllPos::new(history, 5, 5));
}

mnesis_store_testing::conformance_policy_inbox! {
    factory: open_fresh,
    skip_unless: have_db,
}
