//! PostgreSQL-specific authority, recovery, and runtime privilege laws.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test assertions"
)]

use std::num::NonZeroU64;

use bytes::Bytes;
use mnesis_postgres::{PostgresError, PostgresStore};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandWrite, Recording,
};
use mnesis_store::{Payload, PendingBatch, SchemaVersion, StreamKey, Version, pending_envelope};
use sqlx::PgPool;
use sqlx::error::DatabaseError;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

async fn fixture() -> Option<PgPool> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let admin = PgPool::connect(&url).await.unwrap();
    PostgresStore::migrate(&admin).await.unwrap();
    Some(admin)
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
    let pool = PgPoolOptions::new()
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
    let fresh = PgPoolOptions::new().connect_with(options).await.unwrap();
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
