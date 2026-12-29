//! Ordinary appends and imports must wait for a guarded command on the same
//! stream. Pause a real command between its version check and receipt write.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "database test assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

use bytes::Bytes;
use mnesis::Version;
use mnesis_postgres::{History, PgAllPos, PostgresStore};
use mnesis_store::envelope::pending_envelope;
#[cfg(feature = "import")]
use mnesis_store::import::{AtomicAppend, PlannedAppend};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandWrite, GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox, PolicyRevision,
    PolicyValue, Recording,
};
use mnesis_store::{Payload, PendingBatch, RawEventStore, SchemaVersion, StreamKey};
use sqlx::postgres::PgConnectOptions;
use sqlx::{PgConnection, PgPool};
use std::num::NonZeroU64;
use tokio::time::{Duration, timeout};

#[derive(Debug)]
enum Writer {
    Raw,
    #[cfg(feature = "import")]
    Atomic,
}

impl Writer {
    async fn append(self, store: &PostgresStore, stream: &StreamKey) {
        let event = pending_envelope(Version::INITIAL)
            .event_type("created")
            .payload(Bytes::new())
            .build()
            .unwrap();
        match self {
            Self::Raw => {
                store
                    .append(stream, None, PendingBatch::of(&event))
                    .await
                    .expect("raw append");
            }
            #[cfg(feature = "import")]
            Self::Atomic => {
                // Guard the second target. Every target must participate.
                let first = StreamKey::from_bytes([b"other/", stream.as_bytes()].concat());
                let writes = [
                    PlannedAppend {
                        target: first,
                        expected_version: None,
                        head: event.clone(),
                        tail: vec![],
                    },
                    PlannedAppend {
                        target: stream.clone(),
                        expected_version: None,
                        head: event,
                        tail: vec![],
                    },
                ];
                store
                    .atomic_append_many(&writes)
                    .await
                    .expect("atomic append");
            }
        }
    }
}

/// Observe a specific wait edge in PostgreSQL itself. The deadline only fails
/// the test; it never serves as evidence that an operation is blocked.
async fn waiter(pool: &PgPool, blocker: i32, event: &str) -> i32 {
    timeout(Duration::from_secs(5), async {
        loop {
            let pid: Option<i32> = sqlx::query_scalar(
                "SELECT a.pid FROM pg_catalog.pg_stat_activity a WHERE a.datname = current_database() \
                 AND $1 = ANY(pg_catalog.pg_blocking_pids(a.pid)) AND a.wait_event_type = 'Lock' \
                 AND a.wait_event = $2 AND a.application_name = pg_catalog.current_setting('application_name')",
            ).bind(blocker).bind(event).fetch_optional(pool).await.unwrap();
            if let Some(waiting_pid) = pid {
                return waiting_pid;
            }
            tokio::task::yield_now().await;
        }
    }).await.expect("database must show the expected blocking transaction")
}

async fn session(options: PgConnectOptions, search_path: &str) -> PgPool {
    let pool = limits::pool_options()
        .connect_with(options.options([("search_path", search_path)]))
        .await
        .unwrap();
    let configured: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(configured, search_path);
    pool
}

async fn assert_guard(writer: Writer) {
    let Some(url) = database::url() else {
        return;
    };
    let application = format!("mnesis-guard-{}-{writer:?}", std::process::id());
    let options: PgConnectOptions = url.parse().unwrap();
    let tagged = options.application_name(&application);
    let pool = session(tagged.clone(), "pg_catalog,mnesis").await;
    PostgresStore::migrate(&pool).await.unwrap();
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let writer_pool = session(tagged, "mnesis,pg_catalog").await;
    let append_store = PostgresStore::from_pool(writer_pool).await.unwrap();
    let id: String = sqlx::query_scalar("SELECT pg_catalog.gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let stream = StreamKey::from_bytes(id);
    let change = store.transfer_authority(&stream, None).await.unwrap();
    assert_eq!(change, AuthorityChange::Advanced(NonZeroU64::MIN));

    let mut pin = pool.begin().await.unwrap();
    // Share allows the initial receipt lookup, and blocks the later INSERT.
    sqlx::query("LOCK TABLE mnesis.commands IN SHARE MODE")
        .execute(&mut *pin)
        .await
        .unwrap();
    let holder: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
        .fetch_one(&mut *pin)
        .await
        .unwrap();
    let command = store.commit_command(
        &stream,
        CommandWrite {
            epoch: NonZeroU64::MIN,
            expected: None,
            events: None,
            recording: Recording::Record {
                key: CommandKey {
                    id: [2; 32],
                    fingerprint: [3; 32],
                },
                outcome: CommandOutcome {
                    schema: SchemaVersion::INITIAL,
                    payload: Payload::from_bytes(Bytes::new()).unwrap(),
                },
            },
        },
    );
    tokio::pin!(command);
    let blocked = tokio::select! {
        pid = waiter(&pool, holder, "relation") => Some(pid),
        _ = &mut command => None,
    }
    .expect("command must retain its guard while recording");

    let append = writer.append(&append_store, &stream);
    tokio::pin!(append);
    let waiting = tokio::select! {
        _ = waiter(&pool, blocked, "advisory") => true,
        () = &mut append => false,
    };
    assert!(
        waiting,
        "append bypassed the stream guard held by the command"
    );
    pin.rollback().await.unwrap();
    timeout(Duration::from_secs(5), async {
        let (recorded, ()) = tokio::join!(&mut command, &mut append);
        assert!(matches!(recorded.unwrap(), CommandCommit::Committed(receipt) if receipt.version.is_none() && receipt.position.is_none()));
    }).await.expect("both writes complete after release");
}

#[tokio::test]
async fn raw_append_waits_for_the_eventless_command_to_record() {
    Box::pin(assert_guard(Writer::Raw)).await;
}

#[cfg(feature = "import")]
#[tokio::test]
async fn atomic_append_waits_for_the_command_on_its_second_target() {
    Box::pin(assert_guard(Writer::Atomic)).await;
}

const KEY: CommandKey = CommandKey {
    id: [20; 32],
    fingerprint: [21; 32],
};

async fn policy_stores(label: &str) -> Option<(PgPool, PostgresStore, PostgresStore)> {
    let url = database::url()?;
    let options: PgConnectOptions = url.parse().unwrap();
    let tagged = options.application_name(&format!("mnesis-policy-{label}-{}", std::process::id()));
    let pool = session(tagged.clone(), "pg_catalog,mnesis").await;
    PostgresStore::migrate(&pool).await.unwrap();
    let first = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let second = PostgresStore::from_pool(session(tagged, "mnesis,pg_catalog").await)
        .await
        .unwrap();
    Some((pool, first, second))
}

fn policy(bytes: &[u8]) -> PolicyValue {
    PolicyValue::from_slice(bytes).unwrap()
}

async fn initial_policy(store: &PostgresStore, id: &StreamKey) -> PolicyRevision {
    let first = PolicyRevision::new(NonZeroU64::MIN);
    assert_eq!(
        store
            .compare_policy(id, None, policy(b"prior"))
            .await
            .unwrap(),
        PolicyChange::Applied(first)
    );
    assert_eq!(
        store.transfer_authority(id, None).await.unwrap(),
        AuthorityChange::Advanced(NonZeroU64::MIN)
    );
    first
}

#[tokio::test]
async fn policy_read_uses_one_snapshot_across_policy_authority_head_and_receipt() {
    let Some((pool, store, reader)) = policy_stores("snapshot").await else {
        return;
    };
    let id = StreamKey::from_slice(b"policy-snapshot");
    let first = initial_policy(&store, &id).await;
    let mut pin = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE mnesis.authorities IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *pin)
        .await
        .unwrap();
    let holder: i32 = sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
        .fetch_one(&mut *pin)
        .await
        .unwrap();
    let read = reader.read_policy(&id, Some(KEY));
    tokio::pin!(read);
    assert!(tokio::select! {
        _ = waiter(&pool, holder, "relation") => true,
        _ = &mut read => false,
    });

    let position = change_observation(&mut pin, &id, store.history()).await;
    pin.commit().await.unwrap();

    let before = timeout(Duration::from_secs(5), read)
        .await
        .unwrap()
        .unwrap();
    let prior = before.policy.unwrap();
    assert_eq!(prior.revision, first);
    assert_eq!(prior.value.as_slice(), b"prior");
    assert_eq!(before.epoch, Some(NonZeroU64::MIN));
    assert_eq!(before.head, None);
    assert!(matches!(before.command, Some(CommandLookup::Missing)));
    let after = reader.read_policy(&id, Some(KEY)).await.unwrap();
    let current = after.policy.unwrap();
    assert_eq!(current.revision.get(), 2);
    assert_eq!(current.value.as_slice(), b"current");
    assert_eq!(after.epoch, NonZeroU64::new(2));
    assert_eq!(after.head, Some(Version::INITIAL));
    assert!(
        matches!(after.command, Some(CommandLookup::Recorded(record))
        if record.receipt.position == Some(position) && record.receipt.version == Some(Version::INITIAL)
        && record.outcome.schema.get() == 17 && record.outcome.payload.as_slice() == b"original")
    );
}

async fn change_observation(conn: &mut PgConnection, id: &StreamKey, history: History) -> PgAllPos {
    let number: i64 = sqlx::query_scalar("SELECT number FROM mnesis.keys WHERE value = $1")
        .bind(id.as_bytes())
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE mnesis.inbox_policies SET revision=2, value='current'::bytea WHERE stream=$1",
    )
    .bind(number)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query("UPDATE mnesis.authorities SET epoch=2 WHERE stream=$1")
        .bind(number)
        .execute(&mut *conn)
        .await
        .unwrap();
    let (txid, sequence): (String, i64) = sqlx::query_as(
        "INSERT INTO mnesis.events (stream_id,version,event_type,schema_version,payload) \
         VALUES ($1,1,'New',1,'opaque'::bytea) RETURNING txid::text,global_seq",
    )
    .bind(number)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO mnesis.commands (stream,id,fingerprint,schema_version,payload,version,txid,global_seq,history) \
         SELECT stream_id,$2,$3,17,'original'::bytea,version,txid,global_seq,$4 \
         FROM mnesis.events WHERE stream_id=$1",
    ).bind(number).bind(KEY.id.as_slice()).bind(KEY.fingerprint.as_slice())
        .bind(history.as_bytes().as_slice()).execute(conn).await.unwrap();
    PgAllPos::new(
        history,
        txid.parse().unwrap(),
        u64::try_from(sequence).unwrap(),
    )
}

#[tokio::test]
async fn guarded_writer_uses_the_policy_committed_while_waiting_on_another_pool() {
    let Some((pool, store, writer)) = policy_stores("writer").await else {
        return;
    };
    let id = StreamKey::from_slice(b"policy-waiting-writer");
    let first = initial_policy(&store, &id).await;
    let sequence = "SELECT last_value,is_called FROM mnesis.events_global_seq_seq";
    let before: (i64, bool) = sqlx::query_as(sequence).fetch_one(&pool).await.unwrap();
    let mut pin = pool.begin().await.unwrap();
    let holder: i32 = sqlx::query_scalar(
        "SELECT pg_catalog.pg_backend_pid() FROM \
         (SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hash_record_extended(ROW($1::bytea),358))) lock",
    ).bind(id.as_bytes()).fetch_one(&mut *pin).await.unwrap();
    sqlx::query(
        "UPDATE mnesis.inbox_policies p SET revision=2,value='current'::bytea \
         FROM mnesis.keys k WHERE k.number=p.stream AND k.value=$1",
    )
    .bind(id.as_bytes())
    .execute(&mut *pin)
    .await
    .unwrap();
    let event = pending_envelope(Version::INITIAL)
        .event_type("created")
        .payload(Bytes::new())
        .build()
        .unwrap();
    let guarded = writer.commit_guarded(
        &id,
        Some(first),
        GuardedWrite {
            key: KEY,
            epoch: NonZeroU64::MIN,
            expected: None,
            events: Some(PendingBatch::of(&event)),
            record: Some(CommandOutcome {
                schema: SchemaVersion::INITIAL,
                payload: Payload::from_bytes(Bytes::new()).unwrap(),
            }),
        },
    );
    tokio::pin!(guarded);
    assert!(tokio::select! {
        _ = waiter(&pool, holder, "advisory") => true,
        _ = &mut guarded => false,
    });
    pin.commit().await.unwrap();
    let result = timeout(Duration::from_secs(5), guarded)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, GuardedCommit::StalePolicy(view)
        if view.epoch == Some(NonZeroU64::MIN) && view.head.is_none()
        && view.policy.as_ref().is_some_and(|policy| policy.revision.get() == 2 && policy.value.as_slice() == b"current")
        && matches!(view.command, Some(CommandLookup::Missing))));
    assert!(matches!(
        writer.lookup_command(&id, KEY).await.unwrap(),
        CommandLookup::Missing
    ));
    let after: (i64, bool) = sqlx::query_as(sequence).fetch_one(&pool).await.unwrap();
    assert_eq!(before, after);
}

#[tokio::test]
async fn competing_policy_comparisons_serialize_across_pools() {
    let Some((_, first, second)) = policy_stores("compare").await else {
        return;
    };
    let id = StreamKey::from_slice(b"policy-two-pools");
    let mut expected = None;
    for revision in 1..=2 {
        let (left, right) = tokio::join!(
            first.compare_policy(&id, expected, policy(b"left")),
            second.compare_policy(&id, expected, policy(b"right")),
        );
        let (winner, bytes, lost) = match (left.unwrap(), right.unwrap()) {
            (PolicyChange::Applied(winner), lost) => (winner, b"left".as_slice(), lost),
            (lost, PolicyChange::Applied(winner)) => (winner, b"right".as_slice(), lost),
            pair => unreachable!("expected exactly one winner: {pair:?}"),
        };
        expected = Some(winner);
        assert_eq!(winner.get(), revision);
        assert_eq!(lost, PolicyChange::Mismatch { current: expected });
        let observed = first.read_policy(&id, None).await.unwrap().policy.unwrap();
        assert_eq!(observed.revision, winner);
        assert_eq!(observed.value.as_slice(), bytes);
    }
}
