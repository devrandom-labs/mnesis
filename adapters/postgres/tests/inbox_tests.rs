//! PostgreSQL-specific authority, recovery, and runtime privilege laws.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

use std::num::{NonZeroU32, NonZeroU64};

use bytes::Bytes;
use mnesis_postgres::{Limits, PostgresError, PostgresStore};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandWrite, GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox,
    PolicyRevision, PolicyValue, Recording,
};
use mnesis_store::{
    AppendError, Payload, PendingBatch, SchemaVersion, StreamKey, Version, pending_envelope,
};
use sqlx::PgPool;
use sqlx::error::DatabaseError;
use sqlx::postgres::PgConnectOptions;

async fn fixture() -> Option<PgPool> {
    let url = database::url()?;
    let admin = limits::pool_options().connect(&url).await.unwrap();
    PostgresStore::migrate(&admin).await.unwrap();
    Some(admin)
}

#[tokio::test]
async fn policy_compare_respects_the_same_byte_limit_as_read() {
    let Some(admin) = fixture().await else { return };
    let id = StreamKey::from_slice(b"b");
    let limits = Limits {
        bytes: NonZeroU32::new(128).unwrap(),
        ..Limits::default()
    };
    let store = PostgresStore::from_pool_with_limits(admin.clone(), limits)
        .await
        .unwrap();
    let fits = [3; 95];
    let too_large = [4; 96];
    let first = PolicyRevision::new(NonZeroU64::MIN);
    assert_eq!(
        store
            .compare_policy(&id, None, PolicyValue::from_slice(&fits).unwrap())
            .await
            .unwrap(),
        PolicyChange::Applied(first)
    );
    let replacement = store
        .compare_policy(
            &id,
            Some(first),
            PolicyValue::from_slice(&too_large).unwrap(),
        )
        .await;
    assert!(matches!(
        replacement,
        Err(InboxError::Store(PostgresError::RowLimit {
            actual: 129,
            limit: 128
        }))
    ));
    let policy = store.read_policy(&id, None).await.unwrap().policy.unwrap();
    assert_eq!(policy.revision, first);
    assert_eq!(policy.value.as_slice(), fits);

    let wide = PostgresStore::from_pool(admin).await.unwrap();
    let second = PolicyRevision::new(NonZeroU64::new(2).unwrap());
    assert_eq!(
        wide.compare_policy(
            &id,
            Some(first),
            PolicyValue::from_slice(&too_large).unwrap()
        )
        .await
        .unwrap(),
        PolicyChange::Applied(second)
    );
    assert_eq!(
        wide.transfer_authority(&id, None).await.unwrap(),
        AuthorityChange::Advanced(NonZeroU64::MIN)
    );
    assert_policy_read_budget(&store, &id, first, second).await;
}

async fn assert_policy_read_budget(
    store: &PostgresStore,
    id: &StreamKey,
    first: PolicyRevision,
    second: PolicyRevision,
) {
    let narrow_read = store.read_policy(id, None).await;
    assert!(matches!(
        narrow_read,
        Err(InboxError::Store(PostgresError::RowLimit {
            actual: 129,
            limit: 128
        }))
    ));
    let write = || GuardedWrite {
        key: CommandKey {
            id: [0; 32],
            fingerprint: [1; 32],
        },
        epoch: NonZeroU64::MIN,
        expected: None,
        events: None,
        record: None,
    };
    let stale = store.commit_guarded(id, Some(first), write()).await;
    assert!(matches!(
        stale,
        Err(AppendError::Store(PostgresError::RowLimit {
            actual: 129,
            limit: 128
        }))
    ));
    let matching = store
        .commit_guarded(id, Some(second), write())
        .await
        .unwrap();
    assert!(matches!(
        matching,
        GuardedCommit::Checked(CommandCommit::Committed(_))
    ));
}

#[tokio::test]
async fn policy_revision_exhaustion_and_corrupt_rows_fail_closed() {
    let Some(admin) = fixture().await else { return };
    let store = PostgresStore::from_pool(admin.clone()).await.unwrap();
    let id = StreamKey::from_slice(b"policy-corruption");
    let bytes = || PolicyValue::from_slice(b"good").unwrap();
    let _ = store.compare_policy(&id, None, bytes()).await.unwrap();
    let number: i64 = sqlx::query_scalar("SELECT number FROM mnesis.keys WHERE value = $1")
        .bind(id.as_bytes())
        .fetch_one(&admin)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE mnesis.inbox_policies SET revision = 18446744073709551615 WHERE stream = $1",
    )
    .bind(number)
    .execute(&admin)
    .await
    .unwrap();
    let max = Some(PolicyRevision::new(NonZeroU64::MAX));
    assert_eq!(
        store.compare_policy(&id, max, bytes()).await.unwrap(),
        PolicyChange::Exhausted
    );
    assert_eq!(
        store.compare_policy(&id, None, bytes()).await.unwrap(),
        PolicyChange::Mismatch { current: max }
    );
    let unchanged = store.read_policy(&id, None).await.unwrap().policy.unwrap();
    assert_eq!(Some(unchanged.revision), max);
    assert_eq!(unchanged.value.as_slice(), b"good");

    sqlx::query("ALTER TABLE mnesis.inbox_policies DROP CONSTRAINT inbox_policies_revision_check")
        .execute(&admin)
        .await
        .unwrap();
    sqlx::query("UPDATE mnesis.inbox_policies SET revision = 0 WHERE stream = $1")
        .bind(number)
        .execute(&admin)
        .await
        .unwrap();
    let read = store.read_policy(&id, None).await;
    let compare = store.compare_policy(&id, None, bytes()).await;
    let opened = PostgresStore::from_pool(admin.clone()).await;
    sqlx::query("UPDATE mnesis.inbox_policies SET revision = 1 WHERE stream = $1")
        .bind(number)
        .execute(&admin)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE mnesis.inbox_policies ADD CONSTRAINT inbox_policies_revision_check CHECK (revision BETWEEN 1 AND 18446744073709551615)")
        .execute(&admin).await.unwrap();
    assert!(matches!(
        read,
        Err(InboxError::Store(PostgresError::CorruptRow { .. }))
    ));
    assert!(matches!(
        compare,
        Err(InboxError::Store(PostgresError::CorruptRow { .. }))
    ));
    assert!(matches!(opened, Err(PostgresError::Schema { .. })));
}

#[tokio::test]
async fn policy_compare_rolls_back_a_rewrite_detected_in_returning() {
    let Some(admin) = fixture().await else { return };
    let store = PostgresStore::from_pool(admin.clone()).await.unwrap();
    let id = StreamKey::from_slice(b"policy-rewrite");
    let first = PolicyRevision::new(NonZeroU64::MIN);
    assert_eq!(
        store
            .compare_policy(&id, None, PolicyValue::from_slice(b"first").unwrap())
            .await
            .unwrap(),
        PolicyChange::Applied(first)
    );
    sqlx::raw_sql(
        "CREATE FUNCTION mnesis.policy_witness() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN NEW.value := 'rewritten'::bytea; RETURN NEW; END $$; \
         CREATE TRIGGER witness BEFORE UPDATE ON mnesis.inbox_policies \
         FOR EACH ROW EXECUTE FUNCTION mnesis.policy_witness()",
    )
    .execute(&admin)
    .await
    .unwrap();
    let opened = PostgresStore::from_pool(admin.clone()).await;
    let compared = store
        .compare_policy(
            &id,
            Some(first),
            PolicyValue::from_slice(b"second").unwrap(),
        )
        .await;
    sqlx::raw_sql(
        "DROP TRIGGER witness ON mnesis.inbox_policies; DROP FUNCTION mnesis.policy_witness()",
    )
    .execute(&admin)
    .await
    .unwrap();
    let observed = store.read_policy(&id, None).await.unwrap().policy.unwrap();
    assert!(matches!(opened, Err(PostgresError::Schema { .. })));
    assert!(matches!(
        compared,
        Err(InboxError::Store(PostgresError::Schema { .. }))
    ));
    assert_eq!(observed.revision, first);
    assert_eq!(observed.value.as_slice(), b"first");
}

#[tokio::test]
async fn policy_issuer_can_compare_and_observe_without_command_or_ddl_grants() {
    let Some(admin) = fixture().await else { return };
    sqlx::raw_sql(
        "CREATE ROLE mnesis_policy_issuer LOGIN; GRANT USAGE ON SCHEMA mnesis TO mnesis_policy_issuer; \
         GRANT SELECT ON mnesis._sqlx_migrations, mnesis.history, mnesis.events, mnesis.authorities TO mnesis_policy_issuer; \
         GRANT SELECT, INSERT ON mnesis.keys TO mnesis_policy_issuer; \
         GRANT USAGE ON SEQUENCE mnesis.keys_number_seq TO mnesis_policy_issuer; \
         GRANT SELECT, INSERT, UPDATE (revision, value) ON mnesis.inbox_policies TO mnesis_policy_issuer",
    ).execute(&admin).await.unwrap();
    let options = admin
        .connect_options()
        .as_ref()
        .clone()
        .username("mnesis_policy_issuer");
    let pool = limits::pool_options().connect_with(options).await.unwrap();
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let id = StreamKey::from_slice(b"policy-issuer");
    let first = PolicyRevision::new(NonZeroU64::MIN);
    let next = PolicyRevision::new(NonZeroU64::new(2).unwrap());
    let value = || PolicyValue::from_slice(b"issued").unwrap();
    assert_eq!(
        store.compare_policy(&id, None, value()).await.unwrap(),
        PolicyChange::Applied(first)
    );
    assert_eq!(
        store
            .compare_policy(&id, Some(first), value())
            .await
            .unwrap(),
        PolicyChange::Applied(next)
    );
    let unkeyed = store.read_policy(&id, None).await.unwrap();
    assert_eq!(unkeyed.policy.unwrap().revision, next);
    assert!(unkeyed.command.is_none());
    let key = CommandKey {
        id: [0; 32],
        fingerprint: [0; 32],
    };
    assert!(
        matches!(store.read_policy(&id, Some(key)).await, Err(InboxError::Store(PostgresError::Sqlx(error)))
        if error.as_database_error().and_then(DatabaseError::code).as_deref() == Some("42501"))
    );
    for statement in [
        "DELETE FROM mnesis.inbox_policies",
        "UPDATE mnesis.inbox_policies SET stream=42",
    ] {
        let error = sqlx::query(statement).execute(&pool).await.unwrap_err();
        assert_eq!(
            error
                .as_database_error()
                .and_then(DatabaseError::code)
                .as_deref(),
            Some("42501")
        );
    }
    sqlx::query("REVOKE INSERT, UPDATE (revision, value) ON mnesis.inbox_policies FROM mnesis_policy_issuer")
        .execute(&admin).await.unwrap();
    assert!(
        matches!(store.compare_policy(&id, Some(next), PolicyValue::from_slice(b"denied").unwrap()).await,
        Err(InboxError::Store(PostgresError::Sqlx(error)))
        if error.as_database_error().and_then(DatabaseError::code).as_deref() == Some("42501"))
    );
    let unchanged = store.read_policy(&id, None).await.unwrap().policy.unwrap();
    assert_eq!(unchanged.revision, next);
    assert_eq!(unchanged.value.as_slice(), b"issued");
    drop(store);
    pool.close().await;
    sqlx::raw_sql("DROP OWNED BY mnesis_policy_issuer; DROP ROLE mnesis_policy_issuer")
        .execute(&admin)
        .await
        .unwrap();
}

async fn writer(admin: &PgPool) -> PgConnectOptions {
    sqlx::raw_sql(
        "TRUNCATE mnesis.commands, mnesis.authorities, mnesis.events; \
         CREATE ROLE mnesis_command_writer LOGIN; \
         GRANT USAGE ON SCHEMA mnesis TO mnesis_command_writer; \
         GRANT SELECT ON mnesis._sqlx_migrations, mnesis.history TO mnesis_command_writer; \
         GRANT SELECT, INSERT ON mnesis.keys, mnesis.events, mnesis.commands TO mnesis_command_writer; \
         GRANT SELECT, INSERT, UPDATE (epoch) ON mnesis.authorities TO mnesis_command_writer; \
         GRANT USAGE ON SEQUENCE mnesis.keys_number_seq, mnesis.events_global_seq_seq TO mnesis_command_writer"
    ).execute(admin).await.unwrap();
    admin
        .connect_options()
        .as_ref()
        .clone()
        .username("mnesis_command_writer")
}

#[tokio::test]
async fn restricted_writer_recovers_original_receipt_after_reopen_and_cannot_rewrite_it() {
    let Some(admin) = fixture().await else { return };
    let options = writer(&admin).await;
    let pool = limits::pool_options()
        .connect_with(options.clone())
        .await
        .unwrap();
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    let stream = StreamKey::from_slice(b"restricted-command");
    let key = CommandKey {
        id: [6; 32],
        fingerprint: [8; 32],
    };
    let epoch = NonZeroU64::MIN;
    assert_eq!(
        store.transfer_authority(&stream, None).await.unwrap(),
        AuthorityChange::Advanced(epoch)
    );
    let event = pending_envelope(Version::INITIAL)
        .event_type("E")
        .payload(b"event".as_slice())
        .build()
        .unwrap();
    let result = CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(Bytes::from_static(b"receipt")).unwrap(),
    };
    let write = CommandWrite {
        epoch,
        expected: None,
        events: Some(PendingBatch::of(&event)),
        recording: Recording::Record {
            key,
            outcome: result.clone(),
        },
    };
    let CommandCommit::Committed(original) = store.commit_command(&stream, write).await.unwrap()
    else {
        panic!("first commit must succeed");
    };
    assert_eq!(original.version, Some(Version::INITIAL));
    assert!(original.position.is_some());
    let successor = NonZeroU64::new(2).unwrap();
    assert_eq!(
        store
            .transfer_authority(&stream, Some(epoch))
            .await
            .unwrap(),
        AuthorityChange::Advanced(successor)
    );
    drop(store);
    pool.close().await;
    let fresh = limits::pool_options().connect_with(options).await.unwrap();
    let reopened = PostgresStore::from_pool(fresh.clone()).await.unwrap();
    let CommandLookup::Recorded(record) = reopened.lookup_command(&stream, key).await.unwrap()
    else {
        panic!("committed outcome missing");
    };
    assert_eq!(original, record.receipt);
    assert_eq!(record.outcome.payload.as_slice(), b"receipt");
    assert_eq!(record.outcome.schema, result.schema);
    for statement in [
        "UPDATE mnesis.commands SET payload = 'changed'::bytea",
        "DELETE FROM mnesis.commands",
        "UPDATE mnesis.authorities SET stream = 42",
    ] {
        let error = sqlx::raw_sql(statement).execute(&fresh).await.unwrap_err();
        assert_eq!(
            error
                .as_database_error()
                .and_then(DatabaseError::code)
                .as_deref(),
            Some("42501")
        );
    }
    drop(reopened);
    fresh.close().await;
    sqlx::raw_sql("DROP OWNED BY mnesis_command_writer; DROP ROLE mnesis_command_writer")
        .execute(&admin)
        .await
        .unwrap();
}

#[tokio::test]
async fn runtime_open_refuses_a_command_ledger_without_its_scoped_primary_key() {
    let Some(admin) = fixture().await else { return };
    sqlx::query("ALTER TABLE mnesis.commands DROP CONSTRAINT commands_pkey")
        .execute(&admin)
        .await
        .unwrap();
    let opened = PostgresStore::from_pool(admin.clone()).await;
    sqlx::query("ALTER TABLE mnesis.commands ADD PRIMARY KEY (stream,id)")
        .execute(&admin)
        .await
        .unwrap();
    assert!(matches!(opened, Err(PostgresError::Schema { .. })));
}

#[tokio::test]
async fn runtime_open_refuses_custom_command_triggers_and_authority_rules() {
    let Some(admin) = fixture().await else { return };
    sqlx::raw_sql("CREATE FUNCTION mnesis.command_witness() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; \
                   CREATE TRIGGER witness BEFORE INSERT ON mnesis.commands FOR EACH ROW EXECUTE FUNCTION mnesis.command_witness()")
        .execute(&admin).await.unwrap();
    let with_trigger = PostgresStore::from_pool(admin.clone()).await;
    sqlx::raw_sql(
        "DROP TRIGGER witness ON mnesis.commands; DROP FUNCTION mnesis.command_witness(); \
                   CREATE RULE witness AS ON UPDATE TO mnesis.authorities DO ALSO SELECT 1",
    )
    .execute(&admin)
    .await
    .unwrap();
    let with_rule = PostgresStore::from_pool(admin.clone()).await;
    sqlx::query("DROP RULE witness ON mnesis.authorities")
        .execute(&admin)
        .await
        .unwrap();
    assert!(matches!(with_trigger, Err(PostgresError::Schema { .. })));
    assert!(matches!(with_rule, Err(PostgresError::Schema { .. })));
}
