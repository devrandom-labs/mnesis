//! Recover the original command reply after terminating the committing process.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "storage assertions and process handshake"
)]

use bytes::Bytes;
use fjall::{KeyspaceCreateOptions, Readable, SingleWriterTxDatabase};
use futures::TryStreamExt;
use mnesis::Version;
use mnesis_fjall::{FjallError, FjallStore, GlobalSeq, MAX_STREAM_ID_LEN};
use mnesis_store::envelope::pending_envelope;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, Recording,
};
use mnesis_store::{Payload, PendingBatch, RawEventStore, SchemaVersion, StreamKey};
use std::io::Write;
use std::num::NonZeroU64;
use std::path::Path;
use std::process::Command;

mod support;

const CHILD: &str = "MNESIS_FJALL_COMMAND_CRASH_DB";
const COMMITTED: &str = "FJALL_COMMAND_COMMITTED";
const KEY: CommandKey = CommandKey {
    id: [24; 32],
    fingerprint: [42; 32],
};

fn stream(fill: u8) -> StreamKey {
    StreamKey::from_bytes(vec![fill; MAX_STREAM_ID_LEN])
}

fn outcome() -> CommandOutcome {
    CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(Bytes::from_static(b"accepted")).unwrap(),
    }
}

async fn save(store: &FjallStore, stream: &StreamKey) {
    let owner = store.transfer_authority(stream, None).await.unwrap();
    assert_eq!(owner, AuthorityChange::Advanced(NonZeroU64::MIN));
    let event = pending_envelope(Version::INITIAL)
        .event_type("created")
        .payload(Bytes::new())
        .build()
        .unwrap();
    let write = CommandWrite {
        epoch: NonZeroU64::MIN,
        expected: None,
        events: Some(PendingBatch::of(&event)),
        recording: Recording::Record {
            key: KEY,
            outcome: outcome(),
        },
    };
    let commit = store.commit_command(stream, write).await.unwrap();
    assert!(matches!(commit, CommandCommit::Committed(_)));
}

#[test]
fn recovered_after_process_death_with_full_length_stream_keys() {
    if let Ok(path) = std::env::var(CHILD) {
        let store = FjallStore::builder(path).open().unwrap();
        futures::executor::block_on(save(&store, &stream(1)));
        let mut out = std::io::stdout().lock();
        writeln!(out, "{COMMITTED}").unwrap();
        out.flush().unwrap();
        drop(out);
        loop {
            std::thread::park();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            "recovered_after_process_death_with_full_length_stream_keys",
            "--nocapture",
        ])
        .env(CHILD, dir.path());
    support::kill_after_marker(&mut child, COMMITTED);
    futures::executor::block_on(async {
        let store = FjallStore::builder(dir.path()).open().unwrap();
        let original = stream(1);
        let next = store
            .transfer_authority(&original, Some(NonZeroU64::MIN))
            .await
            .unwrap();
        assert_eq!(next, AuthorityChange::Advanced(NonZeroU64::new(2).unwrap()));
        let two = stream(2);
        let other = store.transfer_authority(&two, None).await.unwrap();
        assert_eq!(other, AuthorityChange::Advanced(NonZeroU64::MIN));
        let missing = store.lookup_command(&two, KEY).await.unwrap();
        assert!(matches!(missing, CommandLookup::Missing));
        let found = store.lookup_command(&original, KEY).await.unwrap();
        let record = match found {
            CommandLookup::Recorded(record) => Some(record),
            CommandLookup::Missing | CommandLookup::FingerprintMismatch => None,
        }
        .expect("original command receipt after restart");
        assert_eq!(
            record.receipt,
            CommandReceipt {
                version: Some(Version::INITIAL),
                position: Some(GlobalSeq::INITIAL)
            }
        );
        assert!(record.outcome == outcome());
        let events: Vec<_> = store
            .read_stream(&original, Version::INITIAL)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        store.close().await.unwrap();
    });
}

fn corrupt_record(path: &Path) {
    let db = SingleWriterTxDatabase::builder(path).open().unwrap();
    let metadata = db
        .keyspace("global", KeyspaceCreateOptions::default)
        .unwrap();
    let mut tx = db.write_tx();
    let key = tx.prefix(&metadata, b"R").next().unwrap().key().unwrap();
    tx.insert(&metadata, key, b"truncated");
    tx.commit().unwrap();
}

#[tokio::test]
async fn corrupt_record_fails_closed_without_reexecuting_the_command() {
    let dir = tempfile::tempdir().unwrap();
    let store = FjallStore::builder(dir.path()).open().unwrap();
    let stream = StreamKey::from_slice(b"corrupt");
    save(&store, &stream).await;
    store.close().await.unwrap();
    corrupt_record(dir.path());
    let reopened = FjallStore::builder(dir.path()).open().unwrap();
    let lookup = reopened.lookup_command(&stream, KEY).await;
    assert!(matches!(lookup, Err(FjallError::CorruptMeta { .. })));
    let result = reopened
        .commit_command(
            &stream,
            CommandWrite {
                epoch: NonZeroU64::MIN,
                expected: Some(Version::INITIAL),
                events: None,
                recording: Recording::Record {
                    key: KEY,
                    outcome: outcome(),
                },
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(mnesis_store::AppendError::Store(
            FjallError::CorruptMeta { .. }
        ))
    ));
    let events: Vec<_> = reopened
        .read_stream(&stream, Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    reopened.close().await.unwrap();
}
