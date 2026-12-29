//! Versioned representation upgrade: existing positions and failed-step recovery.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "native test assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

use bytes::Bytes;
use futures::TryStreamExt;
use mnesis::Version;
use mnesis_postgres::{PgAllPos, PostgresError, PostgresStore};
#[cfg(feature = "projection")]
use mnesis_store::checkpoint::{CheckpointHydrated, CheckpointStore};
use mnesis_store::envelope::pending_envelope;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    PolicyChange, PolicyInbox, PolicyRevision, PolicyValue, Recording,
};
use mnesis_store::store::AllWatermarkStore;
use mnesis_store::table::{
    ExpiryTick, ScanLimit, StateTableStore, TableBatch, TableKey, TableRange,
};
use mnesis_store::{PendingBatch, RawEventStore, StreamKey};
use sqlx::migrate::{MigrateError, Migrator};
use sqlx::{AssertSqlSafe, PgPool};
#[cfg(feature = "projection")]
use std::num::NonZeroU32;
use std::num::NonZeroU64;

async fn previous(version: i64) -> Option<PgPool> {
    let url = database::url()?;
    let pool = limits::pool_options().connect(&url).await.unwrap();
    sqlx::raw_sql("DROP SCHEMA IF EXISTS mnesis CASCADE; DROP VIEW IF EXISTS public.events")
        .execute(&pool)
        .await
        .unwrap();
    let embedded = sqlx::migrate!("./migrations");
    let mut first = Migrator::with_migrations(
        embedded
            .iter()
            .filter(|m| m.version <= version)
            .cloned()
            .collect(),
    );
    first.create_schema("mnesis");
    first.dangerous_set_table_name("mnesis._sqlx_migrations");
    let mut connection = pool.acquire().await.unwrap();
    connection.close_on_drop();
    first
        .run_direct(None, &mut *connection, false)
        .await
        .unwrap();
    drop(connection);
    Some(pool)
}

async fn populate_policy_predecessor(
    pool: &PgPool,
    id: &StreamKey,
    key: CommandKey,
) -> (i64, String, i64) {
    let mut tx = pool.begin().await.unwrap();
    let number: i64 =
        sqlx::query_scalar("INSERT INTO mnesis.keys (value) VALUES ($1) RETURNING number")
            .bind(id.as_bytes())
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    sqlx::query("INSERT INTO mnesis.authorities (stream,epoch) VALUES ($1,7)")
        .bind(number)
        .execute(&mut *tx)
        .await
        .unwrap();
    let (txid, sequence): (String, i64) = sqlx::query_as(
        "INSERT INTO mnesis.events (stream_id,version,event_type,schema_version,payload) \
         VALUES ($1,1,'old',1,'event'::bytea) RETURNING txid::text,global_seq",
    )
    .bind(number)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO mnesis.commands (stream,id,fingerprint,schema_version,payload,version,txid,global_seq,history) \
         SELECT $1,$2,$3,17,'old result'::bytea,1,$4::text::xid8,$5,value FROM mnesis.history",
    ).bind(number).bind(key.id.as_slice()).bind(key.fingerprint.as_slice()).bind(&txid).bind(sequence)
        .execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    (number, txid, sequence)
}

#[tokio::test]
async fn migration_seven_retries_on_populated_schema_six_without_changing_receipts() {
    let Some(pool) = previous(6).await else {
        return;
    };
    let id = StreamKey::from_slice(b"schema-six\x00\xff");
    let key = CommandKey {
        id: [2; 32],
        fingerprint: [3; 32],
    };
    let (number, txid, sequence) = populate_policy_predecessor(&pool, &id, key).await;
    assert!(matches!(
        PostgresStore::from_pool(pool.clone()).await,
        Err(PostgresError::Schema { .. })
    ));

    let checksums =
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations ORDER BY version";
    let applied: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE mnesis.inbox_policies (foreign_value text); \
                   INSERT INTO mnesis.inbox_policies VALUES ('keep')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let failed = PostgresStore::migrate(&pool).await;
    assert!(
        matches!(failed, Err(PostgresError::Migration(MigrateError::ExecuteMigration(ref source, 7)))
        if source.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("42P07"))
    );
    let after_failure: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    assert_eq!(after_failure, applied);
    let retained: (Vec<u8>, String, i64) = sqlx::query_as(
        "SELECT payload, txid::text, global_seq FROM mnesis.commands WHERE stream=$1",
    )
    .bind(number)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(retained, (b"old result".to_vec(), txid.clone(), sequence));
    sqlx::query("ALTER TABLE mnesis.inbox_policies RENAME TO saved_policy_collision")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let after: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    assert_eq!(&after[..applied.len()], applied.as_slice());
    let upgraded: Vec<(i64, bool)> = after[applied.len()..]
        .iter()
        .map(|row| (row.0, row.1))
        .collect();
    assert_eq!(upgraded, [(7, true), (8, true), (9, true)]);
    let foreign: String =
        sqlx::query_scalar("SELECT foreign_value FROM mnesis.saved_policy_collision")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(foreign, "keep");

    assert_policy_upgrade(pool, &id, key, (&txid, sequence)).await;
}

async fn assert_policy_upgrade(
    pool: PgPool,
    id: &StreamKey,
    key: CommandKey,
    (txid, sequence): (&str, i64),
) {
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let observed = store.read_policy(id, Some(key)).await.unwrap();
    assert!(observed.policy.is_none());
    assert_eq!(observed.epoch, NonZeroU64::new(7));
    assert_eq!(observed.head, Some(Version::INITIAL));
    let position = PgAllPos::new(
        store.history(),
        txid.parse().unwrap(),
        u64::try_from(sequence).unwrap(),
    );
    assert!(
        matches!(observed.command, Some(CommandLookup::Recorded(record))
        if record.receipt.position == Some(position) && record.receipt.version == Some(Version::INITIAL)
        && record.outcome.schema.get() == 17 && record.outcome.payload.as_slice() == b"old result")
    );
    let value = PolicyValue::from_slice(b"new policy").unwrap();
    let first = PolicyRevision::new(NonZeroU64::MIN);
    assert_eq!(
        store.compare_policy(id, None, value).await.unwrap(),
        PolicyChange::Applied(first)
    );
    drop(store);
    let reopened = PostgresStore::from_pool(pool).await.unwrap();
    let policy = reopened
        .read_policy(id, None)
        .await
        .unwrap()
        .policy
        .unwrap();
    assert_eq!(policy.revision, first);
    assert_eq!(policy.value.as_slice(), b"new policy");
}

#[tokio::test]
async fn migration_seven_rejects_command_key_drift_before_installing_policy() {
    let Some(pool) = previous(6).await else {
        return;
    };
    let id = StreamKey::from_bytes("schema-six-drift");
    let key = CommandKey {
        id: [2; 32],
        fingerprint: [3; 32],
    };
    let (_, txid, sequence) = populate_policy_predecessor(&pool, &id, key).await;
    let checksums =
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations ORDER BY version";
    let before: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    sqlx::query("ALTER TABLE mnesis.commands DROP CONSTRAINT commands_pkey")
        .execute(&pool)
        .await
        .unwrap();

    let failed = PostgresStore::migrate(&pool).await;
    let after: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    let policy_table: bool =
        sqlx::query_scalar("SELECT pg_catalog.to_regclass('mnesis.inbox_policies') IS NOT NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    let versions: Vec<_> = after.iter().map(|row| row.0).collect();
    assert!(
        matches!(failed, Err(PostgresError::Schema { .. })),
        "{failed:?}"
    );
    assert!(
        !policy_table && after == before,
        "{failed:?} left versions {versions:?}, policy table present: {policy_table}"
    );

    sqlx::query("ALTER TABLE mnesis.commands ADD PRIMARY KEY (stream, id)")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    assert_policy_upgrade(pool, &id, key, (&txid, sequence)).await;
}

#[tokio::test]
async fn migration_seven_rolls_back_failed_final_validation_and_keeps_step_six() {
    let Some(pool) = previous(5).await else {
        return;
    };
    sqlx::raw_sql(
        "CREATE FUNCTION mnesis.add_policy_note() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             ALTER TABLE mnesis.inbox_policies ADD COLUMN note text;
             RETURN NEW;
         END;
         $$;
         CREATE CONSTRAINT TRIGGER add_policy_note AFTER INSERT ON mnesis._sqlx_migrations
         DEFERRABLE INITIALLY DEFERRED
         FOR EACH ROW WHEN (NEW.version = 7) EXECUTE FUNCTION mnesis.add_policy_note()",
    )
    .execute(&pool)
    .await
    .unwrap();

    let failed = PostgresStore::migrate(&pool).await;
    let applied: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM mnesis._sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    let tables: (bool, bool) = sqlx::query_as(
        "SELECT pg_catalog.to_regclass('mnesis.commands') IS NOT NULL, \
                pg_catalog.to_regclass('mnesis.inbox_policies') IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        matches!(failed, Err(PostgresError::Schema { .. })),
        "{failed:?}; applied versions: {applied:?}; tables present: {tables:?}"
    );
    assert_eq!(applied, [1, 2, 3, 4, 5, 6]);
    assert_eq!(tables, (true, false));

    sqlx::query("DROP TRIGGER add_policy_note ON mnesis._sqlx_migrations")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    PostgresStore::from_pool(pool).await.unwrap();
}

#[tokio::test]
async fn policy_validation_keeps_ordinary_indexes_and_rejects_extra_uniqueness() {
    let Some(pool) = previous(9).await else {
        return;
    };
    sqlx::query("CREATE UNIQUE INDEX policy_value_uq ON mnesis.inbox_policies (value)")
        .execute(&pool)
        .await
        .unwrap();
    let first = StreamKey::from_bytes("policy-first");
    let second = StreamKey::from_bytes("policy-second");
    let revision = PolicyRevision::new(NonZeroU64::MIN);
    let value = PolicyValue::from_slice(b"").unwrap();
    match PostgresStore::from_pool(pool.clone()).await {
        Err(PostgresError::Schema { .. }) => (),
        Err(other) => panic!("expected policy schema rejection, got {other:?}"),
        Ok(store) => {
            assert_eq!(
                store
                    .compare_policy(&first, None, value.clone())
                    .await
                    .unwrap(),
                PolicyChange::Applied(revision)
            );
            let result = store.compare_policy(&second, None, value.clone()).await;
            panic!("startup accepted the extra unique index; second stream CAS: {result:?}");
        }
    }

    sqlx::raw_sql("DROP INDEX mnesis.policy_value_uq; CREATE INDEX policy_value_idx ON mnesis.inbox_policies (value)")
        .execute(&pool)
        .await
        .unwrap();
    let store = PostgresStore::from_pool(pool).await.unwrap();
    for stream in [&first, &second] {
        assert_eq!(
            store
                .compare_policy(stream, None, value.clone())
                .await
                .unwrap(),
            PolicyChange::Applied(revision)
        );
    }
}

#[cfg(feature = "projection")]
#[tokio::test]
async fn populated_version_four_history_upgrade_preserves_state_and_rolls_back_collision() {
    let Some(pool) = previous(4).await else {
        return;
    };
    let id = StreamKey::from_slice(b"legacy-history");
    let key: i64 =
        sqlx::query_scalar("INSERT INTO mnesis.keys (value) VALUES ($1) RETURNING number")
            .bind(id.as_bytes())
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("INSERT INTO mnesis.checkpoints (key, revision, schema_version, txid, global_seq, state) VALUES ($1, 18446744073709551615, 4294967295, 18446744073709551615, 18446744073709551615, $2)")
        .bind(key).bind([0_u8, 255, 1].as_slice()).execute(&pool).await.unwrap();
    let before: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version, checksum FROM mnesis._sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    sqlx::raw_sql("CREATE TABLE mnesis.history (foreign_value text); INSERT INTO mnesis.history VALUES ('keep')").execute(&pool).await.unwrap();
    let failed = PostgresStore::migrate(&pool).await;
    let after: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version, checksum FROM mnesis._sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    let columns: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = 'mnesis.checkpoints'::regclass AND attname = 'history'")
        .fetch_one(&pool).await.unwrap();
    let untouched: Vec<u8> = sqlx::query_scalar("SELECT state FROM mnesis.checkpoints")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        matches!(failed, Err(PostgresError::Migration(MigrateError::ExecuteMigration(ref source, 5)))
        if source.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("42P07"))
    );
    assert_eq!(after, before);
    assert_eq!(columns, 0);
    assert_eq!(untouched, [0, 255, 1]);
    sqlx::query("ALTER TABLE mnesis.history RENAME TO saved_history")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let old_checksums: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT version, checksum FROM mnesis._sqlx_migrations WHERE version <= 4 ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(old_checksums, before);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT foreign_value FROM mnesis.saved_history")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "keep"
    );
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let expected = CheckpointHydrated::Found {
        revision: NonZeroU64::new(u64::MAX).unwrap(),
        position: PgAllPos::new(store.history(), u64::MAX, u64::MAX),
        state: vec![0, 255, 1],
    };
    assert_eq!(
        store
            .hydrate_checkpoint(&id, NonZeroU32::new(u32::MAX).unwrap())
            .await
            .unwrap(),
        expected
    );
    let history = store.history();
    drop(store);
    let reopened = PostgresStore::from_pool(pool).await.unwrap();
    assert_eq!(reopened.history(), history);
    assert_eq!(
        reopened
            .hydrate_checkpoint(&id, NonZeroU32::new(u32::MAX).unwrap())
            .await
            .unwrap(),
        expected
    );
}

#[tokio::test]
async fn checkpoint_upgrade_preserves_history_cache_checksums_and_foreign_data() {
    let Some(pool) = previous(3).await else {
        return;
    };
    let id = StreamKey::from_slice(b"checkpoint-upgrade\0");
    let key: i64 =
        sqlx::query_scalar("INSERT INTO mnesis.keys (value) VALUES ($1) RETURNING number")
            .bind(id.as_bytes())
            .fetch_one(&pool)
            .await
            .unwrap();
    let event: (i64, String) = sqlx::query_as("INSERT INTO mnesis.events (stream_id, version, event_type, schema_version, payload) VALUES ($1, 1, 'Old', 1, 'old'::bytea) RETURNING global_seq, txid::text")
        .bind(key).fetch_one(&pool).await.unwrap();
    let legacy = (event.1.parse().unwrap(), u64::try_from(event.0).unwrap());
    sqlx::query("INSERT INTO mnesis.snapshots (key, schema_version, version, state) VALUES ($1, 4294967295, 18446744073709551615, $2)")
        .bind(key).bind(b"saved\0cache".as_slice()).execute(&pool).await.unwrap();
    let before: Vec<(i64, bool, Vec<u8>)> = sqlx::query_as(
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    sqlx::raw_sql("CREATE TABLE mnesis.checkpoints (foreign_value text); INSERT INTO mnesis.checkpoints VALUES ('keep')")
        .execute(&pool).await.unwrap();
    let failure = PostgresStore::migrate(&pool).await;
    let after: Vec<(i64, bool, Vec<u8>)> = sqlx::query_as(
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let foreign: Vec<String> = sqlx::query_scalar("SELECT foreign_value FROM mnesis.checkpoints")
        .fetch_all(&pool)
        .await
        .unwrap();
    let failed_cache: (i64, i64, String, Vec<u8>) =
        sqlx::query_as("SELECT key, schema_version, version::text, state FROM mnesis.snapshots")
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query("ALTER TABLE mnesis.checkpoints RENAME TO saved_checkpoints")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let repaired: Vec<(i64, bool, Vec<u8>)> = sqlx::query_as(
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations WHERE version <= 3 ORDER BY version",
    ).fetch_all(&pool).await.unwrap();
    let cache: (i64, i64, String, Vec<u8>) =
        sqlx::query_as("SELECT key, schema_version, version::text, state FROM mnesis.snapshots")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        matches!(failure, Err(PostgresError::Migration(MigrateError::ExecuteMigration(ref source, 4)))
        if source.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("42P07"))
    );
    let versions: Vec<_> = before.iter().map(|row| row.0).collect();
    assert_eq!(versions, [1, 2, 3]);
    assert_eq!(after, before);
    assert_eq!(repaired, before);
    assert_eq!(foreign, ["keep".to_owned()]);
    assert_eq!(failed_cache, cache);
    assert_eq!(
        cache,
        (
            key,
            i64::from(u32::MAX),
            u64::MAX.to_string(),
            b"saved\0cache".to_vec()
        )
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT foreign_value FROM mnesis.saved_checkpoints")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "keep"
    );
    checkpoint_upgrade_history(pool, &id, legacy).await;
}

async fn checkpoint_upgrade_history(pool: PgPool, id: &StreamKey, legacy: (u64, u64)) {
    let store = PostgresStore::from_pool(pool).await.unwrap();
    let old = PgAllPos::new(store.history(), legacy.0, legacy.1);
    let restored: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].0, old);
    assert_eq!(&restored[0].1, id);
    assert_eq!(restored[0].2.payload(), b"old");
    let pending = pending_envelope(Version::new(2).unwrap())
        .event_type("New")
        .payload(b"new".as_slice())
        .build()
        .unwrap();
    let next = store
        .append(id, Some(Version::INITIAL), PendingBatch::of(&pending))
        .await
        .unwrap();
    assert!(next > old);
    assert_eq!(next.seq(), old.seq().checked_add(1).unwrap());
    let resumed: Vec<_> = store
        .read_all(Some(old))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].0, next);
    assert_eq!(resumed[0].2.version(), Version::new(2).unwrap());
}

#[tokio::test]
async fn snapshot_upgrade_preserves_positions_and_repairs_a_foreign_table_collision() {
    let Some(pool) = previous(2).await else {
        return;
    };
    let id = StreamKey::from_bytes("snapshot-upgrade");
    let number: i64 =
        sqlx::query_scalar("INSERT INTO mnesis.keys (value) VALUES ($1) RETURNING number")
            .bind(id.as_bytes())
            .fetch_one(&pool)
            .await
            .unwrap();
    let original: (i64, String) = sqlx::query_as("INSERT INTO mnesis.events (stream_id, version, event_type, schema_version, payload) VALUES ($1, 1, 'Old', 1, 'old'::bytea) RETURNING global_seq, txid::text")
        .bind(number).fetch_one(&pool).await.unwrap();
    let legacy = (
        original.1.parse().unwrap(),
        u64::try_from(original.0).unwrap(),
    );
    sqlx::raw_sql("CREATE TABLE mnesis.snapshots (foreign_value text); INSERT INTO mnesis.snapshots VALUES ('keep')")
        .execute(&pool).await.unwrap();
    let rejected = PostgresStore::migrate(&pool).await;
    let applied: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM mnesis._sqlx_migrations ORDER BY version")
            .fetch_all(&pool)
            .await
            .unwrap();
    let foreign: Vec<String> = sqlx::query_scalar("SELECT foreign_value FROM mnesis.snapshots")
        .fetch_all(&pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE mnesis.snapshots RENAME TO saved_snapshots")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    assert!(
        matches!(rejected, Err(PostgresError::Migration(MigrateError::ExecuteMigration(ref source, 3)))
        if source.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("42P07"))
    );
    assert_eq!(applied, [1, 2]);
    assert_eq!(foreign, ["keep".to_owned()]);
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let old = PgAllPos::new(store.history(), legacy.0, legacy.1);
    let restored: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].0, old);
    assert_eq!(restored[0].1, id);
    assert_eq!(restored[0].2.payload(), b"old");
    let event = pending_envelope(Version::new(2).unwrap())
        .event_type("New")
        .payload(b"new".as_slice())
        .build()
        .unwrap();
    let next = store
        .append(&id, Some(Version::INITIAL), PendingBatch::of(&event))
        .await
        .unwrap();
    assert!(next > old);
    assert_eq!(next.seq(), old.seq().checked_add(1).unwrap());
    let after: Vec<_> = store
        .read_all(Some(old))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].0, next);
    assert_eq!(after[0].2.version(), Version::new(2).unwrap());
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT foreign_value FROM mnesis.saved_snapshots")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "keep"
    );
}

async fn old_row(pool: &PgPool, version: i64) -> (i64, String) {
    sqlx::query_as("INSERT INTO mnesis.events (stream_id, version, event_type, schema_version, payload, metadata) VALUES ('upgrade'::bytea, $1, 'Old', 4294967295, 'old'::bytea, 'meta'::bytea) RETURNING global_seq, txid::text")
        .bind(version).fetch_one(pool).await.unwrap()
}

#[tokio::test]
async fn populated_version_one_preserves_position_and_next_identity() {
    let Some(pool) = previous(1).await else {
        return;
    };
    let before = old_row(&pool, 1).await;
    PostgresStore::migrate(&pool).await.unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let existing: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(existing.len(), 1);
    let position = PgAllPos::new(
        store.history(),
        before.1.parse().unwrap(),
        u64::try_from(before.0).unwrap(),
    );
    assert_eq!(existing[0].0, position);
    assert_eq!(existing[0].1, StreamKey::from_bytes("upgrade"));
    assert_eq!(existing[0].2.event_type(), "Old");
    assert_eq!(existing[0].2.payload(), b"old");
    assert_eq!(existing[0].2.metadata(), Some(b"meta".as_slice()));
    assert_eq!(existing[0].2.schema_version(), u32::MAX);
    let event = pending_envelope(Version::new(2).unwrap())
        .event_type("New\0Type")
        .payload(b"new".as_slice())
        .build()
        .unwrap();
    let next = store
        .append(
            &existing[0].1,
            Some(Version::INITIAL),
            PendingBatch::new(&[event]).unwrap(),
        )
        .await
        .unwrap();
    assert!(next > position);
    assert!(next.seq() > position.seq());
    let resumed: Vec<_> = store
        .read_all(Some(position))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].0, next);
    assert_eq!(resumed[0].2.version().as_u64(), 2);
    assert_eq!(resumed[0].2.event_type(), "New\0Type");
    let redundant: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_indexes WHERE schemaname = 'mnesis' AND indexname = 'events_stream_idx'").fetch_one(&pool).await.unwrap();
    assert_eq!(redundant, 0);
}

#[tokio::test]
async fn rejected_version_two_rolls_back_and_preserves_repairable_version_one() {
    let Some(pool) = previous(1).await else {
        return;
    };
    let before = old_row(&pool, -1).await;
    let failure = PostgresStore::migrate(&pool).await.unwrap_err();
    assert!(
        matches!(failure, PostgresError::Migration(MigrateError::ExecuteMigration(ref source, 2)) if source.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("23514"))
    );
    let unchanged: (Vec<u8>, i64, i64, String) =
        sqlx::query_as("SELECT stream_id, version, global_seq, txid::text FROM mnesis.events")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        unchanged,
        (b"upgrade".to_vec(), -1, before.0, before.1.clone())
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM mnesis._sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, Option<String>>("SELECT to_regclass('mnesis.keys')::text")
            .fetch_one(&pool)
            .await
            .unwrap(),
        None
    );
    sqlx::query("UPDATE mnesis.events SET version = 1")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool).await.unwrap();
    let repaired: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(repaired.len(), 1);
    assert_eq!(
        repaired[0].0,
        PgAllPos::new(
            store.history(),
            before.1.parse().unwrap(),
            u64::try_from(before.0).unwrap()
        )
    );
    assert_eq!(repaired[0].2.version(), Version::INITIAL);
    assert_eq!(repaired[0].2.payload(), b"old");
}

#[tokio::test]
async fn foreign_public_view_is_rejected_without_replacement() {
    let Some(pool) = previous(1).await else {
        return;
    };
    old_row(&pool, 1).await;
    sqlx::query("CREATE VIEW public.events AS SELECT 'foreign'::text AS owner")
        .execute(&pool)
        .await
        .unwrap();
    let result = PostgresStore::migrate(&pool).await;
    assert!(
        matches!(result, Err(PostgresError::Migration(_))),
        "foreign view must not be dropped: {result:?}"
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT owner FROM public.events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "foreign"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM mnesis._sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    sqlx::query("DROP VIEW public.events")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
}

/// A populated V5 event keeps the same position when its stream acquires an
/// owner and starts recording command outcomes under V6.
#[tokio::test]
async fn version_five_stream_acquires_authority_at_its_existing_head() {
    let Some(pool) = previous(5).await else {
        return;
    };
    let id = StreamKey::from_slice(b"prior-history");
    let number: i64 =
        sqlx::query_scalar("INSERT INTO mnesis.keys(value) VALUES($1) RETURNING number")
            .bind(id.as_bytes())
            .fetch_one(&pool)
            .await
            .unwrap();
    let (sequence, transaction): (i64, String) = sqlx::query_as(
        "INSERT INTO mnesis.events(stream_id,version,event_type,schema_version,payload) \
         VALUES($1,1,'Original',1,'before') RETURNING global_seq,txid::text",
    )
    .bind(number)
    .fetch_one(&pool)
    .await
    .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool).await.unwrap();
    let epoch = std::num::NonZeroU64::MIN;
    assert_eq!(
        store.transfer_authority(&id, None).await.unwrap(),
        AuthorityChange::Advanced(epoch)
    );
    let mut all = store.read_all(None).await.unwrap();
    let (position, origin, event) = all.try_next().await.unwrap().unwrap();
    assert_eq!(
        position,
        PgAllPos::new(
            store.history(),
            transaction.parse().unwrap(),
            u64::try_from(sequence).unwrap()
        )
    );
    assert_eq!(origin, id);
    assert_eq!(event.payload(), b"before");
    let command = CommandWrite {
        epoch,
        expected: Some(Version::INITIAL),
        events: None,
        recording: Recording::Omit,
    };
    let CommandCommit::Committed(result) = store.commit_command(&id, command).await.unwrap() else {
        panic!("upgraded head must accept command")
    };
    assert_eq!(result.version, Some(Version::INITIAL));
    assert_eq!(result.position, None);
    assert!(all.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn migration_eight_upgrades_populated_schema_seven_and_retries_after_collision() {
    let Some(pool) = previous(7).await else {
        return;
    };
    let id = StreamKey::from_slice(b"schema-seven\x00\xff");
    let cmd_key = CommandKey {
        id: [4; 32],
        fingerprint: [5; 32],
    };
    let (number, txid, sequence) = populate_policy_predecessor(&pool, &id, cmd_key).await;
    sqlx::query("INSERT INTO mnesis.inbox_policies (stream, revision, value) VALUES ($1, 3, 'saved-policy'::bytea)")
        .bind(number)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        PostgresStore::from_pool(pool.clone()).await,
        Err(PostgresError::Schema { .. })
    ));

    let checksums =
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations ORDER BY version";
    let applied: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    assert_eq!(
        applied.iter().map(|row| row.0).collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6, 7]
    );
    sqlx::raw_sql(
        "CREATE TABLE mnesis.state_entries (foreign_value text); \
         INSERT INTO mnesis.state_entries VALUES ('keep')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let failed = PostgresStore::migrate(&pool).await;
    assert!(
        matches!(failed, Err(PostgresError::Migration(MigrateError::ExecuteMigration(ref source, 8)))
        if source.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("42P07"))
    );
    let after_failure: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    assert_eq!(after_failure, applied);

    sqlx::query("ALTER TABLE mnesis.state_entries RENAME TO saved_state_collision")
        .execute(&pool)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    let after: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    assert_eq!(&after[..applied.len()], applied.as_slice());
    let upgraded: Vec<(i64, bool)> = after[applied.len()..]
        .iter()
        .map(|row| (row.0, row.1))
        .collect();
    assert_eq!(upgraded, [(8, true), (9, true)]);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT foreign_value FROM mnesis.saved_state_collision")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "keep"
    );

    assert_state_table_upgrade(pool, &id, cmd_key, (&txid, sequence)).await;
}

async fn assert_state_table_upgrade(
    pool: PgPool,
    id: &StreamKey,
    cmd_key: CommandKey,
    (txid, sequence): (&str, i64),
) {
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let expected_pos = PgAllPos::new(
        store.history(),
        txid.parse().unwrap(),
        u64::try_from(sequence).unwrap(),
    );
    assert_eq!(
        store.await_readable_head().await.unwrap(),
        Some(expected_pos)
    );
    let observed = store.read_policy(id, Some(cmd_key)).await.unwrap();
    let saved_policy = observed.policy.unwrap();
    assert_eq!(
        saved_policy.revision,
        PolicyRevision::new(NonZeroU64::new(3).unwrap())
    );
    assert_eq!(saved_policy.value.as_slice(), b"saved-policy");

    let table_id = StreamKey::from_bytes("upgraded-table");
    let row_key = TableKey::try_from_slice(b"k1").unwrap();
    let mut batch = TableBatch::builder();
    batch.put(
        row_key.clone(),
        Bytes::from_static(b"v1"),
        Some(ExpiryTick::from_raw(42)),
    );
    let committed = store
        .commit_table_batch(&table_id, &batch.build().unwrap())
        .await
        .unwrap();
    assert_eq!(committed.last_revision, Some(NonZeroU64::MIN));
    drop(store);

    let reopened = PostgresStore::from_pool(pool).await.unwrap();
    let loaded = reopened
        .get_entry(&table_id, &row_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.value.as_ref(), b"v1");
    assert_eq!(loaded.expires_at, Some(ExpiryTick::from_raw(42)));
    assert_eq!(
        reopened
            .scan_entries(&table_id, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
}

#[tokio::test]
async fn migration_eight_rejects_applied_policy_drift_before_running_step_eight() {
    let Some(pool) = previous(7).await else {
        return;
    };
    let id = StreamKey::from_bytes("schema-seven-policy-drift");
    let cmd_key = CommandKey {
        id: [6; 32],
        fingerprint: [7; 32],
    };
    let (number, txid, sequence) = populate_policy_predecessor(&pool, &id, cmd_key).await;
    sqlx::query("INSERT INTO mnesis.inbox_policies (stream, revision, value) VALUES ($1, 3, 'saved-policy'::bytea)")
        .bind(number)
        .execute(&pool)
        .await
        .unwrap();
    let checksums =
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations ORDER BY version";
    let before: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();

    // Drift `inbox_policies` AND plant a colliding `mnesis.state_entries` relation:
    // if `validate_applied_policy` failed to reject BEFORE step 8 executes, SQLx
    // would hit `42P07` (`PostgresError::Migration`) instead of `PostgresError::Schema`.
    sqlx::raw_sql(
        "ALTER TABLE mnesis.inbox_policies DROP CONSTRAINT inbox_policies_value_check; \
         CREATE TABLE mnesis.state_entries (collision text)",
    )
    .execute(&pool)
    .await
    .unwrap();

    let failed = PostgresStore::migrate(&pool).await;
    let after: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    let revision_seq: bool = sqlx::query_scalar(
        "SELECT pg_catalog.to_regclass('mnesis.state_revision_seq') IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        matches!(failed, Err(PostgresError::Schema { .. })),
        "policy drift must reject before step 8 runs, got {failed:?}"
    );
    assert_eq!(after, before);
    assert!(!revision_seq);

    sqlx::raw_sql(
        "DROP TABLE mnesis.state_entries; \
         ALTER TABLE mnesis.inbox_policies ADD CONSTRAINT inbox_policies_value_check CHECK (octet_length(value) <= 4096)",
    )
    .execute(&pool)
    .await
    .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    assert_state_table_upgrade(pool, &id, cmd_key, (&txid, sequence)).await;
}

#[tokio::test]
async fn migration_nine_upgrades_populated_schema_eight_and_rejects_autovacuum_weakening() {
    let Some(pool) = previous(8).await else {
        return;
    };
    let table_id = StreamKey::from_bytes("schema-eight-table");
    let number: i64 =
        sqlx::query_scalar("INSERT INTO mnesis.keys (value) VALUES ($1) RETURNING number")
            .bind(table_id.as_bytes())
            .fetch_one(&pool)
            .await
            .unwrap();
    sqlx::query(
        "INSERT INTO mnesis.state_entries (table_id, entry_key, revision, expires_at, value) \
         VALUES ($1, 'legacy-row'::bytea, nextval('mnesis.state_revision_seq'), 99, 'legacy-val'::bytea)",
    )
    .bind(number)
    .execute(&pool)
    .await
    .unwrap();

    // Schema 8 lacks migration 9 and autovacuum options: runtime open fails closed.
    assert!(matches!(
        PostgresStore::from_pool(pool.clone()).await,
        Err(PostgresError::Schema { .. })
    ));

    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let loaded = store
        .get_entry(&table_id, &TableKey::try_from_slice(b"legacy-row").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.revision, NonZeroU64::MIN);
    assert_eq!(loaded.expires_at, Some(ExpiryTick::from_raw(99)));
    assert_eq!(loaded.value.as_ref(), b"legacy-val");
    drop(store);

    assert_autovacuum_validation_boundaries(&pool).await;
}

async fn assert_autovacuum_validation_boundaries(pool: &PgPool) {
    let invalid_mutations = [
        "ALTER TABLE mnesis.state_entries RESET (autovacuum_vacuum_scale_factor)",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_vacuum_scale_factor = 0.2)",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_vacuum_threshold = 500)",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_analyze_scale_factor = 0.1)",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_analyze_threshold = 500)",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_enabled = false)",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_enabled = f)",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_vacuum_threshold = 5e2)",
        // Octal 256 and the first integer above the bound.
        "ALTER TABLE mnesis.state_entries SET (autovacuum_vacuum_threshold = '0400')",
        "ALTER TABLE mnesis.state_entries SET (autovacuum_analyze_threshold = '0xc9')",
        // DDL rejects `-1`, which autovacuum reads as "use the server default".
        "UPDATE pg_catalog.pg_class SET reloptions = pg_catalog.array_replace( \
             reloptions, 'autovacuum_vacuum_threshold=200', 'autovacuum_vacuum_threshold=-1') \
         WHERE oid = 'mnesis.state_entries'::pg_catalog.regclass",
    ];
    // Every `SET` revalidates the stored options, so remove an injected value first.
    let restore = "ALTER TABLE mnesis.state_entries \
                       RESET (autovacuum_enabled, autovacuum_vacuum_threshold); \
                   ALTER TABLE mnesis.state_entries SET ( \
                       autovacuum_vacuum_scale_factor = 0.01, \
                       autovacuum_vacuum_threshold = 200, \
                       autovacuum_analyze_scale_factor = 0.02, \
                       autovacuum_analyze_threshold = 200 \
                   )";

    for mutation in invalid_mutations {
        sqlx::raw_sql(mutation).execute(pool).await.unwrap();
        let rejected = PostgresStore::from_pool(pool.clone()).await;
        sqlx::raw_sql(restore).execute(pool).await.unwrap();
        assert!(
            matches!(rejected, Err(PostgresError::Schema { .. })),
            "expected Schema rejection for `{mutation}`, got {rejected:?}"
        );
    }

    // Every spelling PostgreSQL stores for an equivalent or stricter value opens.
    for accepted_option in [
        "autovacuum_enabled = t",
        "autovacuum_enabled = y",
        "autovacuum_vacuum_threshold = 100.0",
        "autovacuum_vacuum_threshold = 1e2",
        "autovacuum_vacuum_threshold = 0",
        "autovacuum_vacuum_threshold = '0300'",
        "autovacuum_vacuum_threshold = '0xc8'",
        "autovacuum_analyze_threshold = '0310'",
        "autovacuum_vacuum_scale_factor = 1e-2",
    ] {
        let applied = format!("ALTER TABLE mnesis.state_entries SET ({accepted_option})");
        sqlx::raw_sql(AssertSqlSafe(applied))
            .execute(pool)
            .await
            .unwrap();
        let opened = PostgresStore::from_pool(pool.clone()).await;
        sqlx::raw_sql(restore).execute(pool).await.unwrap();
        assert!(
            opened.is_ok(),
            "expected `{accepted_option}` to open, got {opened:?}"
        );
    }

    // Stricter operator autovacuum tuning and extra operational reloptions remain accepted.
    sqlx::raw_sql(
        "ALTER TABLE mnesis.state_entries SET ( \
             autovacuum_vacuum_scale_factor = 0.005, \
             autovacuum_vacuum_threshold = 50, \
             autovacuum_vacuum_cost_limit = 1000 \
         )",
    )
    .execute(pool)
    .await
    .unwrap();
    let stricter = PostgresStore::from_pool(pool.clone()).await;
    sqlx::raw_sql("ALTER TABLE mnesis.state_entries RESET (autovacuum_vacuum_cost_limit)")
        .execute(pool)
        .await
        .unwrap();
    sqlx::raw_sql(restore).execute(pool).await.unwrap();
    let accepted = stricter.expect("stricter autovacuum options must be accepted");
    drop(accepted);
}

#[tokio::test]
async fn migration_nine_rejects_applied_state_table_drift_before_running_step_nine() {
    let Some(pool) = previous(8).await else {
        return;
    };
    let checksums =
        "SELECT version, success, checksum FROM mnesis._sqlx_migrations ORDER BY version";
    let before: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();

    // Step 9 cannot run on a view, so reaching it would report `Migration` instead.
    sqlx::raw_sql(
        "ALTER TABLE mnesis.state_entries RENAME TO saved_state_entries; \
         CREATE VIEW mnesis.state_entries AS SELECT 1 AS table_id",
    )
    .execute(&pool)
    .await
    .unwrap();
    let replaced = PostgresStore::migrate(&pool).await;
    let kept: Vec<(i64, bool, Vec<u8>)> = sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    assert!(
        matches!(replaced, Err(PostgresError::Schema { .. })),
        "a replaced state table must reject before step 9 runs, got {replaced:?}"
    );
    assert_eq!(kept, before);
    sqlx::raw_sql(
        "DROP VIEW mnesis.state_entries; \
         ALTER TABLE mnesis.saved_state_entries RENAME TO state_entries",
    )
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query("ALTER TABLE mnesis.state_entries DROP CONSTRAINT state_entries_revision_check")
        .execute(&pool)
        .await
        .unwrap();

    let failed = PostgresStore::migrate(&pool).await;
    let after: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(checksums).fetch_all(&pool).await.unwrap();
    let reloptions: Option<Vec<String>> = sqlx::query_scalar(
        "SELECT reloptions FROM pg_catalog.pg_class \
         WHERE oid = pg_catalog.to_regclass('mnesis.state_entries')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        matches!(failed, Err(PostgresError::Schema { .. })),
        "state_entries drift must reject before step 9 runs, got {failed:?}"
    );
    assert_eq!(after, before);
    assert_eq!(reloptions, None);

    sqlx::query(
        "ALTER TABLE mnesis.state_entries \
         ADD CONSTRAINT state_entries_revision_check CHECK (revision > 0)",
    )
    .execute(&pool)
    .await
    .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    drop(PostgresStore::from_pool(pool).await.unwrap());
}
