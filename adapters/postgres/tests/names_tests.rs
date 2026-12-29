//! Application schemas cannot replace PostgreSQL's query operations.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "native query-name assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

use std::num::NonZeroU32;
use std::ops::Bound;
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt;
use mnesis::Version;
#[cfg(feature = "projection")]
use mnesis_postgres::PgAllPos;
use mnesis_postgres::{Limits, PostgresError, PostgresStore};
#[cfg(feature = "projection")]
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::error::AppendError;
#[cfg(feature = "export")]
use mnesis_store::export::StreamLister;
#[cfg(feature = "snapshot")]
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::store::AllWatermarkStore;
#[cfg(feature = "projection")]
use mnesis_store::table::{AtomicProjectionStore, ScopedTableBatch};
use mnesis_store::table::{
    ExpectedEntry, ExpiredCursor, ExpiryTick, ScanLimit, StateTableStore, TableBatch, TableError,
    TableKey, TableRange,
};
use mnesis_store::{PendingBatch, RawEventStore, StreamKey, pending_envelope};
use sqlx::PgPool;
use sqlx::postgres::PgConnectOptions;
use tokio::task::yield_now;
use tokio::time::timeout;

async fn fixture() -> Option<(PostgresStore, PgPool, PgPool)> {
    fixture_with_limits(Limits::default()).await
}

async fn fixture_with_limits(limits: Limits) -> Option<(PostgresStore, PgPool, PgPool)> {
    let address = database::url()?;
    let name = format!("pg9-query-names-{}", std::process::id());
    let options = address.parse::<PgConnectOptions>().unwrap();
    let admin = limits::pool_options()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap();
    PostgresStore::migrate(&admin).await.unwrap();
    sqlx::raw_sql("TRUNCATE mnesis.state_entries, mnesis.events, mnesis.snapshots, mnesis.checkpoints, mnesis.commands, mnesis.authorities, mnesis.inbox_policies, mnesis.keys RESTART IDENTITY; ALTER SEQUENCE mnesis.state_revision_seq RESTART WITH 1")
        .execute(&admin).await.unwrap();
    let pool = limits::pool_options()
        .max_connections(2)
        .connect_with(options.application_name(&name))
        .await
        .unwrap();
    let store = PostgresStore::from_pool_with_limits(pool.clone(), limits)
        .await
        .unwrap();
    for (key, body) in [("first", "first-body"), ("second", "second-body")] {
        let event = pending_envelope(Version::INITIAL)
            .event_type("Private")
            .payload(body.as_bytes())
            .build()
            .unwrap();
        store
            .append(&StreamKey::from_bytes(key), None, PendingBatch::of(&event))
            .await
            .unwrap();
    }
    timeout(Duration::from_secs(3), async {
        loop {
            let ready: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE application_name = $1 AND state = 'idle' AND query LIKE 'LISTEN %mnesis_events%')")
                .bind(&name).fetch_one(&admin).await.unwrap();
            if ready { break; }
            yield_now().await;
        }
    }).await.unwrap();
    Some((store, pool, admin))
}

async fn remove_probe(pool: &PgPool, admin: &PgPool) {
    let path: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(pool)
        .await
        .unwrap();
    sqlx::raw_sql("DROP SCHEMA mnesis_name_probe CASCADE")
        .execute(admin)
        .await
        .unwrap();
    assert_eq!(path, "mnesis_name_probe, pg_catalog");
}

async fn shadow_lengths(pool: &PgPool, admin: &PgPool) -> (i32, i32) {
    sqlx::raw_sql("CREATE SCHEMA mnesis_name_probe; CREATE FUNCTION mnesis_name_probe.octet_length(bytea) RETURNS integer LANGUAGE sql IMMUTABLE AS $$ SELECT 0 $$")
        .execute(admin).await.unwrap();
    sqlx::raw_sql("SET search_path TO mnesis_name_probe, pg_catalog")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query_as("SELECT octet_length(pg_catalog.decode('01', 'hex')), pg_catalog.octet_length(pg_catalog.decode('01', 'hex'))")
        .fetch_one(pool).await.unwrap()
}

#[tokio::test]
async fn application_lengths_cannot_bypass_event_byte_limits() {
    let limits = Limits {
        bytes: NonZeroU32::new(64).unwrap(),
        ..Limits::default()
    };
    let Some((store, pool, admin)) = fixture_with_limits(limits).await else {
        return;
    };
    let writer = PostgresStore::from_pool(admin.clone()).await.unwrap();
    let id = StreamKey::from_bytes("first");
    let event = pending_envelope(Version::new(2).unwrap())
        .event_type("Private")
        .payload(vec![b'x'; 256])
        .build()
        .unwrap();
    writer
        .append(&id, Some(Version::INITIAL), PendingBatch::of(&event))
        .await
        .unwrap();
    drop(writer);
    let healthy = store
        .read_stream(&id, Version::INITIAL)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    assert!(matches!(
        healthy,
        Err(PostgresError::RowLimit {
            actual: 300,
            limit: 64
        })
    ));
    let lengths = shadow_lengths(&pool, &admin).await;
    let stream = store
        .read_stream(&id, Version::INITIAL)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    let all = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    remove_probe(&pool, &admin).await;
    assert_eq!(lengths, (0, 1));
    assert!(
        matches!(
            stream,
            Err(PostgresError::RowLimit {
                actual: 300,
                limit: 64
            })
        ),
        "{stream:?}"
    );
    assert!(
        matches!(
            all,
            Err(PostgresError::RowLimit {
                actual: 300,
                limit: 64
            })
        ),
        "{all:?}"
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[cfg(feature = "snapshot")]
#[tokio::test]
async fn application_lengths_cannot_bypass_snapshot_byte_limits() {
    let limits = Limits {
        bytes: NonZeroU32::new(64).unwrap(),
        ..Limits::default()
    };
    let Some((store, pool, admin)) = fixture_with_limits(limits).await else {
        return;
    };
    let writer = PostgresStore::from_pool(admin.clone()).await.unwrap();
    let id = StreamKey::from_bytes("first");
    writer
        .commit(&id, NonZeroU32::MIN, Version::INITIAL, &vec![b'x'; 256])
        .await
        .unwrap();
    drop(writer);
    let healthy = store.hydrate(&id, NonZeroU32::MIN).await;
    assert!(matches!(
        healthy,
        Err(PostgresError::RowLimit {
            actual: 293,
            limit: 64
        })
    ));
    let lengths = shadow_lengths(&pool, &admin).await;
    let result = store.hydrate(&id, NonZeroU32::MIN).await;
    remove_probe(&pool, &admin).await;
    assert_eq!(lengths, (0, 1));
    assert!(
        matches!(
            result,
            Err(PostgresError::RowLimit {
                actual: 293,
                limit: 64
            })
        ),
        "{result:?}"
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[cfg(feature = "projection")]
#[tokio::test]
async fn application_lengths_cannot_bypass_checkpoint_byte_limits() {
    let limits = Limits {
        bytes: NonZeroU32::new(64).unwrap(),
        ..Limits::default()
    };
    let Some((store, pool, admin)) = fixture_with_limits(limits).await else {
        return;
    };
    let position = store
        .read_all(None)
        .await
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .unwrap()
        .0;
    let writer = PostgresStore::from_pool(admin.clone()).await.unwrap();
    let id = StreamKey::from_bytes("first");
    writer
        .commit_checkpoint(
            &id,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position,
                state: &vec![b'x'; 256],
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap();
    drop(writer);
    let healthy = store.hydrate_checkpoint(&id, NonZeroU32::MIN).await;
    assert!(matches!(
        healthy,
        Err(PostgresError::RowLimit {
            actual: 309,
            limit: 64
        })
    ));
    let lengths = shadow_lengths(&pool, &admin).await;
    let result = store.hydrate_checkpoint(&id, NonZeroU32::MIN).await;
    remove_probe(&pool, &admin).await;
    assert_eq!(lengths, (0, 1));
    assert!(
        matches!(
            result,
            Err(PostgresError::RowLimit {
                actual: 309,
                limit: 64
            })
        ),
        "{result:?}"
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[cfg(feature = "export")]
#[tokio::test]
async fn application_lengths_cannot_bypass_listing_byte_limits() {
    let limits = Limits {
        bytes: NonZeroU32::new(64).unwrap(),
        ..Limits::default()
    };
    let Some((store, pool, admin)) = fixture_with_limits(limits).await else {
        return;
    };
    let writer = PostgresStore::from_pool(admin.clone()).await.unwrap();
    let id = StreamKey::from_slice(&[b'k'; 128]);
    let event = pending_envelope(Version::INITIAL)
        .event_type("Private")
        .payload(b"x".as_slice())
        .build()
        .unwrap();
    writer
        .append(&id, None, PendingBatch::of(&event))
        .await
        .unwrap();
    drop(writer);
    let healthy = store
        .list_streams()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    assert!(matches!(
        healthy,
        Err(PostgresError::RowLimit {
            actual: 160,
            limit: 64
        })
    ));
    let lengths = shadow_lengths(&pool, &admin).await;
    let result = store
        .list_streams()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    remove_probe(&pool, &admin).await;
    assert_eq!(lengths, (0, 1));
    assert!(
        matches!(
            result,
            Err(PostgresError::RowLimit {
                actual: 160,
                limit: 64
            })
        ),
        "{result:?}"
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[tokio::test]
async fn application_byte_equality_cannot_return_another_streams_events() {
    let Some((store, pool, admin)) = fixture().await else {
        return;
    };
    let id = StreamKey::from_bytes("second");
    let healthy: Vec<_> = store
        .read_stream(&id, Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(healthy.len(), 1);
    assert_eq!(healthy[0].payload(), b"second-body");
    sqlx::raw_sql("CREATE SCHEMA mnesis_name_probe; CREATE FUNCTION mnesis_name_probe.equal_bytes(bytea, bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$; CREATE OPERATOR mnesis_name_probe.= (LEFTARG = bytea, RIGHTARG = bytea, FUNCTION = mnesis_name_probe.equal_bytes)")
        .execute(&admin).await.unwrap();
    sqlx::raw_sql("SET search_path TO mnesis_name_probe, pg_catalog")
        .execute(&pool)
        .await
        .unwrap();
    let (redirected, native): (bool, bool) = sqlx::query_as("SELECT pg_catalog.decode('01', 'hex') = pg_catalog.decode('02', 'hex'), pg_catalog.decode('01', 'hex') OPERATOR(pg_catalog.=) pg_catalog.decode('02', 'hex')")
        .fetch_one(&pool).await.unwrap();
    assert!(redirected);
    assert!(!native);
    let result = store
        .read_stream(&id, Version::INITIAL)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    remove_probe(&pool, &admin).await;
    let rows = result.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].version(), Version::INITIAL);
    assert_eq!(rows[0].payload(), b"second-body");
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[tokio::test]
async fn application_maximum_cannot_forge_a_committed_head() {
    let Some((store, pool, admin)) = fixture().await else {
        return;
    };
    sqlx::raw_sql("CREATE SCHEMA mnesis_name_probe; CREATE FUNCTION mnesis_name_probe.forge_max(numeric, numeric) RETURNS numeric LANGUAGE sql IMMUTABLE AS $$ SELECT 999::numeric $$; CREATE AGGREGATE mnesis_name_probe.max(numeric) (SFUNC = mnesis_name_probe.forge_max, STYPE = numeric, INITCOND = '999')")
        .execute(&admin).await.unwrap();
    sqlx::raw_sql("SET search_path TO mnesis_name_probe, pg_catalog")
        .execute(&pool)
        .await
        .unwrap();
    let selected: (String, String) = sqlx::query_as(
        "SELECT max(version)::text, pg_catalog.max(version)::text FROM mnesis.events",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(selected, ("999".to_owned(), "1".to_owned()));
    let expected = Version::new(999).unwrap();
    let event = pending_envelope(Version::new(1000).unwrap())
        .event_type("Forged")
        .payload("must-not-land")
        .build()
        .unwrap();
    let result = store
        .append(
            &StreamKey::from_bytes("second"),
            Some(expected),
            PendingBatch::of(&event),
        )
        .await;
    remove_probe(&pool, &admin).await;
    let rows: Vec<(String, Vec<u8>)> =
        sqlx::query_as("SELECT version::text, payload FROM mnesis.events ORDER BY global_seq")
            .fetch_all(&admin)
            .await
            .unwrap();
    assert_eq!(
        rows,
        vec![
            ("1".to_owned(), b"first-body".to_vec()),
            ("1".to_owned(), b"second-body".to_vec())
        ]
    );
    assert!(
        matches!(result, Err(AppendError::Conflict { expected: Some(value), actual: Some(head), .. }) if value == expected && head == Version::INITIAL),
        "{result:?}"
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[cfg(feature = "snapshot")]
#[tokio::test]
async fn application_byte_equality_cannot_redirect_a_snapshot_write() {
    let Some((store, pool, admin)) = fixture().await else {
        return;
    };
    let schema = NonZeroU32::new(1).unwrap();
    store
        .commit(
            &StreamKey::from_bytes("first"),
            schema,
            Version::INITIAL,
            &b"first-state".to_vec(),
        )
        .await
        .unwrap();
    sqlx::raw_sql("CREATE SCHEMA mnesis_name_probe; CREATE FUNCTION mnesis_name_probe.equal_bytes(bytea, bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$; CREATE OPERATOR mnesis_name_probe.= (LEFTARG = bytea, RIGHTARG = bytea, FUNCTION = mnesis_name_probe.equal_bytes)")
        .execute(&admin).await.unwrap();
    sqlx::raw_sql("SET search_path TO mnesis_name_probe, pg_catalog")
        .execute(&pool)
        .await
        .unwrap();
    let result = store
        .commit(
            &StreamKey::from_bytes("second"),
            schema,
            Version::INITIAL,
            &b"second-state".to_vec(),
        )
        .await;
    remove_probe(&pool, &admin).await;
    let rows: Vec<(Vec<u8>, Vec<u8>)> = sqlx::query_as("SELECT k.value, s.state FROM mnesis.snapshots s JOIN mnesis.keys k ON k.number = s.key ORDER BY k.number")
        .fetch_all(&admin).await.unwrap();
    result.unwrap();
    assert_eq!(
        rows,
        vec![
            (b"first".to_vec(), b"first-state".to_vec()),
            (b"second".to_vec(), b"second-state".to_vec())
        ]
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[cfg(feature = "snapshot")]
#[tokio::test]
async fn application_byte_equality_cannot_read_another_snapshots_state() {
    let Some((store, pool, admin)) = fixture().await else {
        return;
    };
    let schema = NonZeroU32::new(1).unwrap();
    for (key, body) in [("first", "first-state"), ("second", "second-state")] {
        store
            .commit(
                &StreamKey::from_bytes(key),
                schema,
                Version::INITIAL,
                &body.as_bytes().to_vec(),
            )
            .await
            .unwrap();
    }
    sqlx::raw_sql("CREATE SCHEMA mnesis_name_probe; CREATE FUNCTION mnesis_name_probe.equal_bytes(bytea, bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$; CREATE OPERATOR mnesis_name_probe.= (LEFTARG = bytea, RIGHTARG = bytea, FUNCTION = mnesis_name_probe.equal_bytes)")
        .execute(&admin).await.unwrap();
    sqlx::raw_sql("SET search_path TO mnesis_name_probe, pg_catalog")
        .execute(&pool)
        .await
        .unwrap();
    let result = store
        .hydrate(&StreamKey::from_bytes("second"), schema)
        .await;
    remove_probe(&pool, &admin).await;
    assert_eq!(
        result.unwrap(),
        Hydrated::Found {
            position: Version::INITIAL,
            state: b"second-state".to_vec()
        }
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[cfg(feature = "projection")]
#[tokio::test]
async fn application_byte_equality_cannot_read_another_checkpoints_pair() {
    let Some((store, pool, admin)) = fixture().await else {
        return;
    };
    let schema = NonZeroU32::new(1).unwrap();
    let events = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(events.len(), 2);
    for ((key, body), event) in [("first", "first-state"), ("second", "second-state")]
        .into_iter()
        .zip(&events)
    {
        store
            .commit_checkpoint(
                &StreamKey::from_bytes(key),
                CheckpointWrite {
                    expected: None,
                    schema_version: schema,
                    position: event.0,
                    state: &body.as_bytes().to_vec(),
                    mode: CheckpointMode::Advance,
                },
            )
            .await
            .unwrap();
    }
    sqlx::raw_sql("CREATE SCHEMA mnesis_name_probe; CREATE FUNCTION mnesis_name_probe.equal_bytes(bytea, bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$; CREATE OPERATOR mnesis_name_probe.= (LEFTARG = bytea, RIGHTARG = bytea, FUNCTION = mnesis_name_probe.equal_bytes)")
        .execute(&admin).await.unwrap();
    sqlx::raw_sql("SET search_path TO mnesis_name_probe, pg_catalog")
        .execute(&pool)
        .await
        .unwrap();
    let result = store
        .hydrate_checkpoint(&StreamKey::from_bytes("second"), schema)
        .await;
    remove_probe(&pool, &admin).await;
    assert_eq!(
        result.unwrap(),
        CheckpointHydrated::Found {
            revision: std::num::NonZeroU64::MIN,
            position: events[1].0,
            state: b"second-state".to_vec(),
        }
    );
    drop(store);
    pool.close().await;
    admin.close().await;
}

#[tokio::test]
async fn application_lengths_cannot_bypass_state_table_byte_limits() {
    let limits = Limits {
        bytes: NonZeroU32::new(64).unwrap(),
        ..Limits::default()
    };
    let Some((store, pool, admin)) = fixture_with_limits(limits).await else {
        return;
    };
    let writer = PostgresStore::from_pool(admin.clone()).await.unwrap();
    let table = StreamKey::from_bytes("state-limits");
    let key = TableKey::try_from_slice(b"overs").unwrap();
    let mut batch = TableBatch::builder();
    batch.put(
        key.clone(),
        Bytes::from(vec![b'x'; 256]),
        Some(ExpiryTick::from_raw(10)),
    );
    writer
        .commit_table_batch(&table, &batch.build().unwrap())
        .await
        .unwrap();
    drop(writer);

    let healthy = store.get_entry(&table, &key).await;
    assert!(matches!(
        healthy,
        Err(TableError::Store(PostgresError::RowLimit {
            actual: 261,
            limit: 64,
        }))
    ));

    let lengths = shadow_lengths(&pool, &admin).await;
    let point = store.get_entry(&table, &key).await;
    let scan = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await;
    let expired = store
        .scan_expired_entries(&table, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
        .await;
    remove_probe(&pool, &admin).await;
    assert_eq!(lengths, (0, 1));
    for result in [point.map(|_| ()), scan.map(|_| ()), expired.map(|_| ())] {
        assert!(
            matches!(
                result,
                Err(TableError::Store(PostgresError::RowLimit {
                    actual: 261,
                    limit: 64,
                }))
            ),
            "{result:?}"
        );
    }
    drop(store);
    pool.close().await;
    admin.close().await;
}

async fn install_hostile_table_and_watermark_probe(pool: &PgPool, admin: &PgPool) {
    sqlx::raw_sql(
        "CREATE SCHEMA mnesis_name_probe; \
         CREATE FUNCTION mnesis_name_probe.equal_bytes(bytea, bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT true $$; \
         CREATE OPERATOR mnesis_name_probe.= (LEFTARG = bytea, RIGHTARG = bytea, FUNCTION = mnesis_name_probe.equal_bytes); \
         CREATE FUNCTION mnesis_name_probe.never_bytes(bytea, bytea) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$ SELECT false $$; \
         CREATE OPERATOR mnesis_name_probe.>= (LEFTARG = bytea, RIGHTARG = bytea, FUNCTION = mnesis_name_probe.never_bytes); \
         CREATE OPERATOR mnesis_name_probe.<= (LEFTARG = bytea, RIGHTARG = bytea, FUNCTION = mnesis_name_probe.never_bytes); \
         CREATE FUNCTION mnesis_name_probe.nextval(regclass) RETURNS bigint LANGUAGE sql IMMUTABLE AS $$ SELECT 1::bigint $$; \
         CREATE FUNCTION mnesis_name_probe.pg_current_snapshot() RETURNS pg_snapshot LANGUAGE sql STABLE AS $$ SELECT '1:1:'::pg_snapshot $$; \
         CREATE FUNCTION mnesis_name_probe.pg_snapshot_xmin(pg_snapshot) RETURNS xid8 LANGUAGE sql IMMUTABLE AS $$ SELECT '0'::xid8 $$; \
         CREATE FUNCTION mnesis_name_probe.pg_snapshot_xmax(pg_snapshot) RETURNS xid8 LANGUAGE sql IMMUTABLE AS $$ SELECT '1'::xid8 $$",
    )
    .execute(admin)
    .await
    .unwrap();
    sqlx::raw_sql("SET search_path TO mnesis_name_probe, pg_catalog")
        .execute(pool)
        .await
        .unwrap();
    let (hijacked_eq, hijacked_xmax): (bool, String) = sqlx::query_as(
        "SELECT pg_catalog.decode('01', 'hex') = pg_catalog.decode('02', 'hex'), \
                pg_snapshot_xmax(pg_current_snapshot())::pg_catalog.text",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(hijacked_eq);
    assert_eq!(hijacked_xmax, "1");
}

#[cfg(feature = "projection")]
async fn exercise_hostile_atomic_projection(
    store: &PostgresStore,
    second_table: &StreamKey,
    k_a: &TableKey,
    positions: (PgAllPos, PgAllPos),
) -> (std::num::NonZeroU64, CheckpointHydrated<Vec<u8>, PgAllPos>) {
    let ckpt_id = StreamKey::from_bytes("second-ckpt");
    let s1 = b"s1".to_vec();
    let r1 = store
        .commit_checkpoint_with_tables(
            &ckpt_id,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: positions.0,
                state: &s1,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[],
        )
        .await
        .unwrap();
    let mut rebuilt = TableBatch::builder();
    rebuilt.expect(k_a.clone(), ExpectedEntry::Absent).put(
        k_a.clone(),
        Bytes::from_static(b"rebuilt-second"),
        None,
    );
    let built = rebuilt.build().unwrap();
    let s2 = b"s2".to_vec();
    let schema_2 = NonZeroU32::new(2).unwrap();
    let r2 = store
        .commit_checkpoint_with_tables(
            &ckpt_id,
            CheckpointWrite {
                expected: Some(r1),
                schema_version: schema_2,
                position: positions.1,
                state: &s2,
                mode: CheckpointMode::Rebuild,
            },
            &[second_table],
            &[ScopedTableBatch {
                table: second_table,
                batch: &built,
            }],
        )
        .await
        .unwrap();
    let hydrated = store.hydrate_checkpoint(&ckpt_id, schema_2).await.unwrap();
    (r2, hydrated)
}

async fn exercise_hostile_state_tables(
    store: &PostgresStore,
    second_table: &StreamKey,
    (k_a, k_b): (&TableKey, &TableKey),
    r_first: std::num::NonZeroU64,
) -> Result<(), Box<TableError<PostgresError>>> {
    let mut second_batch = TableBatch::builder();
    second_batch
        .expect(k_a.clone(), ExpectedEntry::Absent)
        .put(
            k_a.clone(),
            Bytes::from_static(b"second-a"),
            Some(ExpiryTick::from_raw(10)),
        )
        .put(
            k_b.clone(),
            Bytes::from_static(b"second-b"),
            Some(ExpiryTick::from_raw(15)),
        );
    let committed = store
        .commit_table_batch(second_table, &second_batch.build().unwrap())
        .await
        .map_err(Box::new)?;
    assert!(committed.last_revision.unwrap() > r_first);
    let got_second = store.get_entry(second_table, k_a).await.map_err(Box::new)?;
    assert_eq!(got_second.unwrap().value.as_ref(), b"second-a");
    let bounded_range =
        TableRange::new(Bound::Included(k_a.clone()), Bound::Included(k_b.clone())).unwrap();
    let scanned = store
        .scan_entries(second_table, &bounded_range, ScanLimit::MAX)
        .await
        .map_err(Box::new)?;
    assert_eq!(scanned.entries.len(), 2);
    let cursor = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(10),
        key: k_a.clone(),
    };
    let exp_page = store
        .scan_expired_entries(
            second_table,
            ExpiryTick::from_raw(20),
            Some(&cursor),
            ScanLimit::MAX,
        )
        .await
        .map_err(Box::new)?;
    assert_eq!(exp_page.entries.len(), 1);
    assert_eq!(&exp_page.entries[0].key, k_b);
    Ok(())
}

#[tokio::test]
async fn application_operators_and_functions_cannot_hijack_state_tables_projection_or_watermark() {
    let Some((store, pool, admin)) = fixture().await else {
        return;
    };
    let events: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(events.len(), 2);

    let first_table = StreamKey::from_bytes("first-table");
    let second_table = StreamKey::from_bytes("second-table");
    let k_a = TableKey::try_from_slice(b"a").unwrap();
    let k_b = TableKey::try_from_slice(b"b").unwrap();
    let mut seed_first = TableBatch::builder();
    seed_first.put(
        k_a.clone(),
        Bytes::from_static(b"first-row"),
        Some(ExpiryTick::from_raw(5)),
    );
    let r_first = store
        .commit_table_batch(&first_table, &seed_first.build().unwrap())
        .await
        .unwrap()
        .last_revision
        .unwrap();

    install_hostile_table_and_watermark_probe(&pool, &admin).await;
    let table_res =
        exercise_hostile_state_tables(&store, &second_table, (&k_a, &k_b), r_first).await;
    let watermark = store.await_readable_head().await;
    #[cfg(feature = "projection")]
    let proj_outcome =
        exercise_hostile_atomic_projection(&store, &second_table, &k_a, (events[0].0, events[1].0))
            .await;
    let intact_first = store.get_entry(&first_table, &k_a).await;
    remove_probe(&pool, &admin).await;

    table_res.unwrap();
    assert_eq!(watermark.unwrap(), Some(events[1].0));
    let first_row = intact_first.unwrap().unwrap();
    assert_eq!(first_row.value.as_ref(), b"first-row");
    assert_eq!(first_row.revision, r_first);

    #[cfg(feature = "projection")]
    {
        let (r2, hydrated) = proj_outcome;
        assert_eq!(
            hydrated,
            CheckpointHydrated::Found {
                revision: r2,
                position: events[1].0,
                state: b"s2".to_vec(),
            }
        );
        assert_eq!(
            store
                .get_entry(&second_table, &k_a)
                .await
                .unwrap()
                .unwrap()
                .value
                .as_ref(),
            b"rebuilt-second"
        );
        assert_eq!(store.get_entry(&second_table, &k_b).await.unwrap(), None);
    }

    drop(store);
    pool.close().await;
    admin.close().await;
}
