//! Adversarial Rule-7 tests for `PostgresPoolSize`, `PostgresPoolConfig`,
//! `PostgresStore::migrate_url`, `connect`, `connect_with`, and `close`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "adversarial native PostgreSQL lifecycle assertions"
)]

#[path = "support/cluster.rs"]
mod cluster;

use std::collections::{BTreeSet, HashSet};
#[cfg(all(feature = "snapshot", feature = "projection"))]
use std::num::{NonZeroU32, NonZeroU64};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use futures::TryStreamExt;
use mnesis::Version;
use mnesis_postgres::{
    Limits, PgAllPos, PostgresError, PostgresPoolConfig, PostgresPoolSize, PostgresStore,
};
#[cfg(all(feature = "snapshot", feature = "projection"))]
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
#[cfg(all(feature = "snapshot", feature = "projection"))]
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::{
    AppendError, PendingBatch, PendingEnvelope, RawEventStore, StreamKey, pending_envelope,
};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Barrier;
use tokio::task::yield_now;
use tokio::time::timeout;

use cluster::Cluster;

const SOCKET_PORT: u16 = 55436;
const MIN_CHECK: Option<PostgresPoolSize> = PostgresPoolSize::new(2);
const DEFAULT_CFG_CHECK: PostgresPoolConfig = PostgresPoolConfig::standard();

// ── helpers ─────────────────────────────────────────────────────────────────

fn native_postgres_available() -> bool {
    let has_tools = Command::new("initdb")
        .arg("--version")
        .output()
        .is_ok_and(|out| out.status.success())
        && Command::new("pg_ctl")
            .arg("--version")
            .output()
            .is_ok_and(|out| out.status.success());
    if !has_tools {
        assert!(
            std::env::var_os("DATABASE_URL").is_none(),
            "DATABASE_URL is set, so native PostgreSQL tools (initdb/pg_ctl) must be on PATH"
        );
    }
    has_tools
}

impl Cluster {
    fn start_with_flags(extra_flags: &str) -> Self {
        let cluster = Self::initialize();
        cluster.boot_with_flags(extra_flags);
        cluster
    }

    fn boot_with_flags(&self, extra_flags: &str) {
        let options = if extra_flags.is_empty() {
            format!("-h '' -k {} -p {SOCKET_PORT}", self.socket().display())
        } else {
            format!(
                "-h '' -k {} -p {SOCKET_PORT} {extra_flags}",
                self.socket().display()
            )
        };
        self.launch(&options);
    }

    fn halt(&self) {
        let stopped = self.stop().unwrap();
        assert!(stopped.status.success(), "{stopped:?}");
    }

    fn socket_url(&self) -> String {
        format!(
            "postgres:///postgres?host={}&port={SOCKET_PORT}&user=mnesis",
            self.socket().display()
        )
    }
}

async fn observer_pool(cluster: &Cluster) -> PgPool {
    PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&cluster.socket_url())
        .await
        .unwrap()
}

/// Wait until zero non-observer client backends remain in `pg_stat_activity`.
async fn assert_zero_other_backends(observer: &PgPool) {
    timeout(Duration::from_secs(5), async {
        loop {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity \
                 WHERE backend_type = 'client backend' \
                 AND pid <> pg_catalog.pg_backend_pid()",
            )
            .fetch_one(observer)
            .await
            .unwrap();
            if count == 0 {
                break;
            }
            yield_now().await;
        }
    })
    .await
    .expect("all non-observer client connections must close");
}

/// Wait until the store's `LISTEN` session is active in `pg_stat_activity`.
async fn await_active_listener(observer: &PgPool) {
    timeout(Duration::from_secs(5), async {
        loop {
            let active: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity \
                 WHERE backend_type = 'client backend' \
                 AND pid <> pg_catalog.pg_backend_pid() \
                 AND state = 'idle' \
                 AND query LIKE 'LISTEN %mnesis_events%'",
            )
            .fetch_one(observer)
            .await
            .unwrap();
            if active == 1 {
                break;
            }
            yield_now().await;
        }
    })
    .await
    .expect("store must establish its dedicated LISTEN session");
}

/// Wait until zero `LISTEN mnesis_events` sessions remain in `pg_stat_activity`.
async fn assert_no_active_listener(observer: &PgPool) {
    timeout(Duration::from_secs(5), async {
        loop {
            let active: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_catalog.pg_stat_activity \
                 WHERE backend_type = 'client backend' \
                 AND query LIKE 'LISTEN %mnesis_events%'",
            )
            .fetch_one(observer)
            .await
            .unwrap();
            if active == 0 {
                break;
            }
            yield_now().await;
        }
    })
    .await
    .expect("store close must stop its LISTEN session");
}

fn make_event(
    version: Version,
    event_type: &'static str,
    payload: &'static [u8],
) -> PendingEnvelope {
    pending_envelope(version)
        .event_type(event_type)
        .payload(payload)
        .build()
        .unwrap()
}

async fn read_all_rows(
    store: &PostgresStore,
) -> Vec<(PgAllPos, StreamKey, mnesis_store::PersistedEnvelope)> {
    store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

async fn install_sync_commit_probe(observer: &PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE public.observed_sync_commit (mode text NOT NULL); \
         CREATE FUNCTION public.capture_sync_commit() RETURNS trigger \
         LANGUAGE plpgsql AS $$ \
         BEGIN \
             INSERT INTO public.observed_sync_commit (mode) \
             VALUES (pg_catalog.current_setting('synchronous_commit')); \
             RETURN NEW; \
         END $$; \
         CREATE TRIGGER capture_sync_commit_trigger \
         AFTER INSERT ON mnesis.events \
         FOR EACH ROW EXECUTE FUNCTION public.capture_sync_commit();",
    )
    .execute(observer)
    .await
    .unwrap();
}

#[cfg(all(feature = "snapshot", feature = "projection"))]
async fn assert_snapshot_and_checkpoint_round_trip(store: &PostgresStore, pos: PgAllPos) {
    let key = StreamKey::from_bytes("durable-aux");
    let snap_bytes = b"snapshot-payload".to_vec();
    store
        .commit(&key, NonZeroU32::MIN, Version::INITIAL, &snap_bytes)
        .await
        .unwrap();
    assert_eq!(
        store.hydrate(&key, NonZeroU32::MIN).await.unwrap(),
        Hydrated::Found {
            position: Version::INITIAL,
            state: snap_bytes,
        }
    );

    let cp_bytes = b"checkpoint-payload".to_vec();
    let rev = store
        .commit_checkpoint(
            &key,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: pos,
                state: &cp_bytes,
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap();
    assert_eq!(rev, NonZeroU64::MIN);
    assert_eq!(
        store
            .hydrate_checkpoint(&key, NonZeroU32::MIN)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: NonZeroU64::MIN,
            position: pos,
            state: cp_bytes,
        }
    );
}

// ── 1. Value Types & Defensive Boundaries (`PostgresPoolSize`, `PostgresPoolConfig`) ─

#[test]
fn postgres_pool_size_enforces_minimum_two_connections_and_value_traits() {
    assert_eq!(PostgresPoolSize::new(0), None);
    assert_eq!(PostgresPoolSize::new(1), None);
    assert_eq!(MIN_CHECK, Some(PostgresPoolSize::MIN));
    assert_eq!(PostgresPoolSize::new(2), Some(PostgresPoolSize::MIN));
    assert_eq!(PostgresPoolSize::MIN.get(), 2);

    assert_eq!(PostgresPoolSize::new(10), Some(PostgresPoolSize::DEFAULT));
    assert_eq!(PostgresPoolSize::DEFAULT.get(), 10);
    assert_eq!(PostgresPoolSize::default(), PostgresPoolSize::DEFAULT);

    for raw in [2_u32, 3, 10, 64, u32::MAX] {
        let parsed = PostgresPoolSize::new(raw).unwrap();
        assert_eq!(parsed.get(), raw);
    }

    let mid = PostgresPoolSize::new(5).unwrap();
    let max = PostgresPoolSize::new(u32::MAX).unwrap();
    assert!(PostgresPoolSize::MIN < mid);
    assert!(mid < PostgresPoolSize::DEFAULT);
    assert!(PostgresPoolSize::DEFAULT < max);

    let ordered: Vec<_> = BTreeSet::from([
        PostgresPoolSize::DEFAULT,
        PostgresPoolSize::MIN,
        max,
        mid,
        PostgresPoolSize::MIN,
    ])
    .into_iter()
    .collect();
    assert_eq!(
        ordered,
        vec![PostgresPoolSize::MIN, mid, PostgresPoolSize::DEFAULT, max]
    );

    let mut hashed = HashSet::new();
    assert!(hashed.insert(PostgresPoolSize::MIN));
    assert!(!hashed.insert(PostgresPoolSize::new(2).unwrap()));
    assert!(hashed.insert(PostgresPoolSize::DEFAULT));
    assert_eq!(hashed.len(), 2);
}

#[test]
fn postgres_pool_config_standard_and_default_match_expected_contract() {
    let standard = PostgresPoolConfig::standard();
    assert_eq!(standard, DEFAULT_CFG_CHECK);
    assert_eq!(standard.max_connections, PostgresPoolSize::DEFAULT);
    assert_eq!(standard.acquire_timeout, Duration::from_secs(30));
    assert_eq!(PostgresPoolConfig::default(), standard);

    let custom = PostgresPoolConfig {
        max_connections: PostgresPoolSize::MIN,
        acquire_timeout: Duration::from_secs(5),
    };
    assert_ne!(custom, standard);
    assert_eq!(custom.max_connections.get(), 2);
    assert_eq!(custom.acquire_timeout, Duration::from_secs(5));
}

// ── 2. Sequence/Protocol + Lifecycle: full sqlx-free URL lifecycle ──────────

#[tokio::test]
async fn migrate_url_connect_close_and_connect_with_round_trip_without_caller_sqlx() {
    if !native_postgres_available() {
        return;
    }
    let cluster = Cluster::start_with_flags("");
    let url = cluster.socket_url();
    let observer = observer_pool(&cluster).await;

    // `migrate_url` installs schema, is idempotent, and closes its admin pool before returning.
    PostgresStore::migrate_url(&url).await.unwrap();
    assert_zero_other_backends(&observer).await;
    PostgresStore::migrate_url(&url).await.unwrap();
    assert_zero_other_backends(&observer).await;

    // `connect(&url)` opens, establishes `LISTEN`, appends, reads `$all`, and closes cleanly.
    let store = PostgresStore::connect(&url).await.unwrap();
    let rendered = format!("{store:?}");
    assert!(rendered.contains("PostgresStore") && rendered.contains("history"));
    assert!(
        !rendered.contains("postgres://") && !rendered.contains(cluster.socket().to_str().unwrap())
    );
    await_active_listener(&observer).await;
    let first_history = store.history();

    let stream = StreamKey::from_bytes("orders/1");
    let ev1 = make_event(Version::INITIAL, "Created", b"first-order");
    let pos1 = store
        .append(&stream, None, PendingBatch::of(&ev1))
        .await
        .unwrap();

    let rows = read_all_rows(&store).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, pos1);
    assert_eq!(rows[0].1, stream);
    assert_eq!(rows[0].2.payload(), b"first-order");

    store.close().await.unwrap();
    assert_zero_other_backends(&observer).await;

    // Verify `Duration::MAX` acquire_timeout opens and closes without `Instant` overflow panic.
    let max_timeout_cfg = PostgresPoolConfig {
        max_connections: PostgresPoolSize::MIN,
        acquire_timeout: Duration::MAX,
    };
    PostgresStore::connect_with(&url, max_timeout_cfg, Limits::default())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    assert_zero_other_backends(&observer).await;

    // Reopen via `connect_with(&url, config, limits)` and verify durable state + continued appends.
    let custom_cfg = PostgresPoolConfig {
        max_connections: PostgresPoolSize::new(3).unwrap(),
        acquire_timeout: Duration::from_secs(5),
    };
    let reopened = PostgresStore::connect_with(&url, custom_cfg, Limits::default())
        .await
        .unwrap();
    await_active_listener(&observer).await;
    assert_eq!(reopened.history(), first_history);

    let ev2 = make_event(Version::new(2).unwrap(), "Shipped", b"second-order");
    let pos2 = reopened
        .append(&stream, Some(Version::INITIAL), PendingBatch::of(&ev2))
        .await
        .unwrap();
    assert!(pos2 > pos1);

    let all_rows = read_all_rows(&reopened).await;
    assert_eq!(all_rows.len(), 2);
    assert_eq!(all_rows[0].0, pos1);
    assert_eq!(all_rows[0].2.payload(), b"first-order");
    assert_eq!(all_rows[1].0, pos2);
    assert_eq!(all_rows[1].2.payload(), b"second-order");

    reopened.close().await.unwrap();
    assert_zero_other_backends(&observer).await;
    observer.close().await;
}

// ── 3. Durability Upgrade & Non-Weakening Defensive Boundaries ──────────────

#[tokio::test]
async fn server_synchronous_commit_off_is_upgraded_to_on_across_migrate_connect_and_connect_with() {
    if !native_postgres_available() {
        return;
    }
    let cluster = Cluster::start_with_flags("-c synchronous_commit=off");
    let url = cluster.socket_url();
    let observer = observer_pool(&cluster).await;

    let server_default: String = sqlx::query_scalar("SHOW synchronous_commit")
        .fetch_one(&observer)
        .await
        .unwrap();
    assert_eq!(server_default, "off");

    // `migrate_url` upgrades `'off'` -> `'on'` on its single admin session and closes it.
    PostgresStore::migrate_url(&url).await.unwrap();
    assert_zero_other_backends(&observer).await;
    install_sync_commit_probe(&observer).await;

    // `connect(&url)` upgrades every pooled session from `'off'` to `'on'`.
    let store = PostgresStore::connect(&url).await.unwrap();
    await_active_listener(&observer).await;
    let stream = StreamKey::from_bytes("upgraded-stream");
    let ev1 = make_event(Version::INITIAL, "Recorded", b"durable-1");
    let pos1 = store
        .append(&stream, None, PendingBatch::of(&ev1))
        .await
        .unwrap();

    #[cfg(all(feature = "snapshot", feature = "projection"))]
    assert_snapshot_and_checkpoint_round_trip(&store, pos1).await;

    store.close().await.unwrap();
    assert_zero_other_backends(&observer).await;

    // `connect_with(&url, ...)` with MIN pool size (1 listener + 1 query session) also upgrades `'off'` -> `'on'`.
    let min_cfg = PostgresPoolConfig {
        max_connections: PostgresPoolSize::MIN,
        acquire_timeout: Duration::from_secs(10),
    };
    let reopened = PostgresStore::connect_with(&url, min_cfg, Limits::default())
        .await
        .unwrap();
    await_active_listener(&observer).await;
    let ev2 = make_event(Version::new(2).unwrap(), "Recorded", b"durable-2");
    let pos2 = reopened
        .append(&stream, Some(Version::INITIAL), PendingBatch::of(&ev2))
        .await
        .unwrap();
    assert!(pos2 > pos1);
    reopened.close().await.unwrap();
    assert_zero_other_backends(&observer).await;

    let observed_modes: Vec<String> =
        sqlx::query_scalar("SELECT mode FROM public.observed_sync_commit")
            .fetch_all(&observer)
            .await
            .unwrap();
    assert_eq!(observed_modes, vec!["on".to_owned(), "on".to_owned()]);
    observer.close().await;
}

#[tokio::test]
async fn server_non_off_synchronous_commit_modes_are_preserved_and_never_overwritten_to_on() {
    if !native_postgres_available() {
        return;
    }
    for expected_mode in ["local", "remote_write", "remote_apply"] {
        let flag = format!("-c synchronous_commit={expected_mode}");
        let cluster = Cluster::start_with_flags(&flag);
        let url = cluster.socket_url();
        let observer = observer_pool(&cluster).await;

        let server_default: String = sqlx::query_scalar("SHOW synchronous_commit")
            .fetch_one(&observer)
            .await
            .unwrap();
        assert_eq!(server_default, expected_mode);

        PostgresStore::migrate_url(&url).await.unwrap();
        assert_zero_other_backends(&observer).await;
        install_sync_commit_probe(&observer).await;

        let store = PostgresStore::connect(&url).await.unwrap();
        await_active_listener(&observer).await;
        let ev = make_event(Version::INITIAL, "NonOffMode", b"preserved-mode");
        store
            .append(
                &StreamKey::from_bytes("non-off-mode-stream"),
                None,
                PendingBatch::of(&ev),
            )
            .await
            .unwrap();
        store.close().await.unwrap();
        assert_zero_other_backends(&observer).await;

        let observed_modes: Vec<String> =
            sqlx::query_scalar("SELECT mode FROM public.observed_sync_commit")
                .fetch_all(&observer)
                .await
                .unwrap();
        assert_eq!(observed_modes, vec![expected_mode.to_owned()]);
        observer.close().await;
    }
}

#[tokio::test]
async fn unmigrated_and_fsync_off_clusters_fail_closed_without_leaking_pool_connections() {
    if !native_postgres_available() {
        return;
    }
    let cluster = Cluster::start_with_flags("");
    let url = cluster.socket_url();
    let observer = observer_pool(&cluster).await;

    // 1) Unmigrated database: `connect_with` and `connect` fail closed with `Schema` and close the pool.
    let unmigrated =
        PostgresStore::connect_with(&url, PostgresPoolConfig::standard(), Limits::default()).await;
    assert!(
        matches!(unmigrated, Err(PostgresError::Schema { .. })),
        "expected Schema rejection, got {unmigrated:?}"
    );
    assert_zero_other_backends(&observer).await;

    // 2) Migrate cleanly, then restart the cluster with `-c fsync=off`.
    PostgresStore::migrate_url(&url).await.unwrap();
    assert_zero_other_backends(&observer).await;
    observer.close().await;
    cluster.halt();

    cluster.boot_with_flags("-c fsync=off");
    let fsync_observer = observer_pool(&cluster).await;

    let migrate_err = PostgresStore::migrate_url(&url).await.unwrap_err();
    assert!(
        matches!(&migrate_err, PostgresError::Durability { setting } if setting.as_str() == "fsync"),
        "expected Durability(fsync) on migrate_url, got {migrate_err:?}"
    );
    assert_zero_other_backends(&fsync_observer).await;

    let connect_err =
        PostgresStore::connect_with(&url, PostgresPoolConfig::standard(), Limits::default())
            .await
            .unwrap_err();
    assert!(
        matches!(&connect_err, PostgresError::Durability { setting } if setting.as_str() == "fsync"),
        "expected Durability(fsync) on connect_with, got {connect_err:?}"
    );
    assert_zero_other_backends(&fsync_observer).await;
    fsync_observer.close().await;
}

// ── 4. `PostgresStore::close` Ownership & Outstanding-Handles Contracts ─────

#[tokio::test]
async fn close_rejects_outstanding_handles_then_closes_owned_pool_when_sole_handle() {
    if !native_postgres_available() {
        return;
    }
    let cluster = Cluster::start_with_flags("");
    let url = cluster.socket_url();
    let observer = observer_pool(&cluster).await;
    PostgresStore::migrate_url(&url).await.unwrap();

    let primary = PostgresStore::connect(&url).await.unwrap();
    await_active_listener(&observer).await;

    let second = primary.clone();
    let third = second.clone();
    let err_three = primary.close().await.unwrap_err();
    assert!(
        matches!(err_three, PostgresError::OutstandingHandles { count: 3 }),
        "expected OutstandingHandles {{ count: 3 }}, got {err_three:?}"
    );

    let err_two = third.close().await.unwrap_err();
    assert!(
        matches!(err_two, PostgresError::OutstandingHandles { count: 2 }),
        "expected OutstandingHandles {{ count: 2 }}, got {err_two:?}"
    );

    // Surviving handle remains fully operational after rejected `close` calls.
    await_active_listener(&observer).await;
    let ev = make_event(Version::INITIAL, "StillAlive", b"after-rejected-close");
    second
        .append(
            &StreamKey::from_bytes("surviving-handle"),
            None,
            PendingBatch::of(&ev),
        )
        .await
        .unwrap();

    // Sole remaining handle closes cleanly and shuts down the owned pool + listener.
    second.close().await.unwrap();
    assert_no_active_listener(&observer).await;
    assert_zero_other_backends(&observer).await;
    observer.close().await;
}

#[tokio::test]
async fn close_on_from_pool_stops_listener_without_closing_caller_owned_pool() {
    if !native_postgres_available() {
        return;
    }
    let cluster = Cluster::start_with_flags("");
    let url = cluster.socket_url();
    let observer = observer_pool(&cluster).await;
    PostgresStore::migrate_url(&url).await.unwrap();

    let caller_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let store = PostgresStore::from_pool(caller_pool.clone()).await.unwrap();
    await_active_listener(&observer).await;

    let ev = make_event(Version::INITIAL, "BorrowedPool", b"borrowed-payload");
    store
        .append(
            &StreamKey::from_bytes("borrowed"),
            None,
            PendingBatch::of(&ev),
        )
        .await
        .unwrap();

    // Outstanding clone on borrowed-pool store still fails closed with count 2.
    let extra = store.clone();
    let busy = store.close().await.unwrap_err();
    assert!(matches!(
        busy,
        PostgresError::OutstandingHandles { count: 2 }
    ));
    assert!(!caller_pool.is_closed());

    // Sole handle closes its listener task while preserving `caller_pool`.
    extra.close().await.unwrap();
    assert!(!caller_pool.is_closed());
    assert_no_active_listener(&observer).await;

    let persisted_count: i64 = sqlx::query_scalar("SELECT count(*) FROM mnesis.events")
        .fetch_one(&caller_pool)
        .await
        .unwrap();
    assert_eq!(persisted_count, 1);

    caller_pool.close().await;
    assert_zero_other_backends(&observer).await;
    observer.close().await;
}

// ── 5. Linearizability/Isolation: concurrent writers + readers + clean close ─

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_appends_and_reads_on_connect_with_linearize_and_close_cleanly() {
    if !native_postgres_available() {
        return;
    }
    let cluster = Cluster::start_with_flags("-c synchronous_commit=off");
    let url = cluster.socket_url();
    let observer = observer_pool(&cluster).await;
    PostgresStore::migrate_url(&url).await.unwrap();

    let cfg = PostgresPoolConfig {
        max_connections: PostgresPoolSize::new(6).unwrap(),
        acquire_timeout: Duration::from_secs(10),
    };
    let store = PostgresStore::connect_with(&url, cfg, Limits::default())
        .await
        .unwrap();
    await_active_listener(&observer).await;

    let barrier = Arc::new(Barrier::new(4));
    let contended_stream = StreamKey::from_bytes("contended-stream");

    let [writer_a, writer_b] = [b"winner-a".as_slice(), b"winner-b".as_slice()].map(|payload| {
        let handle = store.clone();
        let gate = Arc::clone(&barrier);
        let target = contended_stream.clone();
        tokio::spawn(async move {
            let ev = make_event(Version::INITIAL, "Raced", payload);
            gate.wait().await;
            handle.append(&target, None, PendingBatch::of(&ev)).await
        })
    });

    let reader_handle = store.clone();
    let reader_gate = Arc::clone(&barrier);
    let reader_task = tokio::spawn(async move {
        reader_gate.wait().await;
        for _ in 0..8 {
            let snap: Vec<_> = reader_handle
                .read_all(None)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert!(snap.len() <= 1, "at most one v1 event may commit: {snap:?}");
            yield_now().await;
        }
    });

    barrier.wait().await;
    let (res_a, res_b, res_reader) = tokio::join!(writer_a, writer_b, reader_task);
    res_reader.unwrap();

    let write_outcomes = [res_a.unwrap(), res_b.unwrap()];
    assert_eq!(write_outcomes.iter().filter(|res| res.is_ok()).count(), 1);
    assert_eq!(
        write_outcomes
            .iter()
            .filter(|res| matches!(res, Err(AppendError::Conflict { .. })))
            .count(),
        1
    );

    // All spawned clones have dropped; `store` is again the sole handle and closes cleanly.
    store.close().await.unwrap();
    assert_zero_other_backends(&observer).await;
    observer.close().await;
}

async fn install_idle_tx_timeout_probe(observer: &PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE public.observed_idle_tx_timeout (timeout text NOT NULL); \
         CREATE FUNCTION public.capture_idle_tx_timeout() RETURNS trigger \
         LANGUAGE plpgsql AS $$ \
         BEGIN \
             INSERT INTO public.observed_idle_tx_timeout (timeout) \
             VALUES (pg_catalog.current_setting('idle_in_transaction_session_timeout')); \
             RETURN NEW; \
         END $$; \
         CREATE TRIGGER capture_idle_tx_timeout_trigger \
         AFTER INSERT ON mnesis.events \
         FOR EACH ROW EXECUTE FUNCTION public.capture_idle_tx_timeout();",
    )
    .execute(observer)
    .await
    .unwrap();
}

#[tokio::test]
async fn server_zero_idle_in_transaction_timeout_is_upgraded_to_30s_while_nonzero_is_preserved() {
    if !native_postgres_available() {
        return;
    }

    // 1. Default server (`idle_in_transaction_session_timeout = 0`): upgraded to `30s` on owned sessions.
    let zero_cluster = Cluster::start_with_flags("-c idle_in_transaction_session_timeout=0");
    let zero_url = zero_cluster.socket_url();
    let zero_observer = observer_pool(&zero_cluster).await;
    let zero_default: String = sqlx::query_scalar("SHOW idle_in_transaction_session_timeout")
        .fetch_one(&zero_observer)
        .await
        .unwrap();
    assert_eq!(zero_default, "0");

    PostgresStore::migrate_url(&zero_url).await.unwrap();
    assert_zero_other_backends(&zero_observer).await;
    install_idle_tx_timeout_probe(&zero_observer).await;

    let connected = PostgresStore::connect(&zero_url).await.unwrap();
    await_active_listener(&zero_observer).await;
    let stream = StreamKey::from_bytes("idle-tx-guard");
    let ev1 = make_event(Version::INITIAL, "Guarded", b"v1");
    connected
        .append(&stream, None, PendingBatch::of(&ev1))
        .await
        .unwrap();
    connected.close().await.unwrap();
    assert_zero_other_backends(&zero_observer).await;

    let min_cfg = PostgresPoolConfig {
        max_connections: PostgresPoolSize::MIN,
        acquire_timeout: Duration::from_secs(10),
    };
    let reconnected = PostgresStore::connect_with(&zero_url, min_cfg, Limits::default())
        .await
        .unwrap();
    await_active_listener(&zero_observer).await;
    let ev2 = make_event(Version::new(2).unwrap(), "Guarded", b"v2");
    reconnected
        .append(&stream, Some(Version::INITIAL), PendingBatch::of(&ev2))
        .await
        .unwrap();
    reconnected.close().await.unwrap();
    assert_zero_other_backends(&zero_observer).await;

    let upgraded_timeouts: Vec<String> =
        sqlx::query_scalar("SELECT timeout FROM public.observed_idle_tx_timeout")
            .fetch_all(&zero_observer)
            .await
            .unwrap();
    assert_eq!(upgraded_timeouts, vec!["30s".to_owned(), "30s".to_owned()]);
    zero_observer.close().await;

    // 2. Explicit non-zero server setting (`7s` and `2min`): preserved verbatim, never overwritten to `30s`.
    for explicit in ["7s", "2min"] {
        let flag = format!("-c idle_in_transaction_session_timeout={explicit}");
        let cluster = Cluster::start_with_flags(&flag);
        let url = cluster.socket_url();
        let observer = observer_pool(&cluster).await;

        PostgresStore::migrate_url(&url).await.unwrap();
        assert_zero_other_backends(&observer).await;
        install_idle_tx_timeout_probe(&observer).await;

        let store = PostgresStore::connect(&url).await.unwrap();
        await_active_listener(&observer).await;
        let ev = make_event(Version::INITIAL, "Explicit", b"kept");
        store
            .append(
                &StreamKey::from_bytes("explicit-idle-tx"),
                None,
                PendingBatch::of(&ev),
            )
            .await
            .unwrap();
        store.close().await.unwrap();
        assert_zero_other_backends(&observer).await;

        let recorded_timeouts: Vec<String> =
            sqlx::query_scalar("SELECT timeout FROM public.observed_idle_tx_timeout")
                .fetch_all(&observer)
                .await
                .unwrap();
        assert_eq!(recorded_timeouts, vec![explicit.to_owned()]);
        observer.close().await;
    }
}
