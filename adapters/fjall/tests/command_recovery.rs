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
use mnesis_fjall::{AllIndex, FjallError, FjallStore, GlobalSeq, MAX_STREAM_ID_LEN};
use mnesis_store::envelope::pending_envelope;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, GuardedWrite, InboxError, PolicyChange, PolicyInbox,
    PolicyRevision, PolicyValue, Recording,
};
use mnesis_store::{AppendError, Payload, PendingBatch, RawEventStore, SchemaVersion, StreamKey};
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
        futures::executor::block_on(async {
            save(&store, &stream(1)).await;
            assert_eq!(
                store
                    .compare_policy(
                        &stream(1),
                        None,
                        PolicyValue::from_slice(b"retained policy").unwrap()
                    )
                    .await
                    .unwrap(),
                PolicyChange::Applied(PolicyRevision::new(NonZeroU64::MIN))
            );
        });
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
        let view = store.read_policy(&original, Some(KEY)).await.unwrap();
        let policy = view.policy.unwrap();
        assert_eq!(policy.revision, PolicyRevision::new(NonZeroU64::MIN));
        assert_eq!(policy.value.as_slice(), b"retained policy");
        assert_eq!(view.epoch, Some(NonZeroU64::MIN));
        assert_eq!(view.head, Some(Version::INITIAL));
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

#[tokio::test]
async fn present_zero_head_is_corruption_for_policy_operations() {
    let dir = tempfile::tempdir().unwrap();
    let store = FjallStore::builder(dir.path()).open().unwrap();
    let stream = StreamKey::from_slice(b"zero-head");
    save(&store, &stream).await;
    store.close().await.unwrap();
    {
        let db = SingleWriterTxDatabase::builder(dir.path()).open().unwrap();
        let heads = db
            .keyspace("streams", KeyspaceCreateOptions::default)
            .unwrap();
        heads
            .insert(stream.as_bytes(), 0_u64.to_le_bytes())
            .unwrap();
    }
    let reopened = FjallStore::builder(dir.path()).open().unwrap();
    let missing = CommandKey {
        id: [99; 32],
        ..KEY
    };
    assert!(matches!(
        reopened.read_policy(&stream, Some(missing)).await,
        Err(InboxError::Store(FjallError::CorruptMeta { .. }))
    ));
    let write = GuardedWrite {
        key: missing,
        epoch: NonZeroU64::MIN,
        expected: None,
        events: None,
        record: Some(outcome()),
    };
    assert!(matches!(
        reopened.commit_guarded(&stream, None, write).await,
        Err(AppendError::Store(FjallError::CorruptMeta { .. }))
    ));
    assert!(matches!(
        reopened.lookup_command(&stream, missing).await.unwrap(),
        CommandLookup::Missing
    ));
    assert!(
        matches!(reopened.lookup_command(&stream, KEY).await.unwrap(), CommandLookup::Recorded(original)
        if original.receipt.version == Some(Version::INITIAL)
        && original.receipt.position == Some(GlobalSeq::INITIAL))
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn policy_and_receipt_remain_readable_when_an_event_frame_is_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let id = StreamKey::from_slice(b"corrupt-event");
    let store = FjallStore::builder(dir.path()).open().unwrap();
    save(&store, &id).await;
    store.close().await.unwrap();
    {
        let db = SingleWriterTxDatabase::builder(dir.path()).open().unwrap();
        let events = db
            .keyspace("events", KeyspaceCreateOptions::default)
            .unwrap();
        let mut tx = db.write_tx();
        let key = tx.iter(&events).next().unwrap().key().unwrap();
        tx.insert(&events, key, b"bad frame");
        tx.commit().unwrap();
    }
    let reopened = FjallStore::builder(dir.path()).open().unwrap();
    let result = reopened
        .read_stream(&id, Version::INITIAL)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await;
    assert!(matches!(result, Err(FjallError::CorruptValue { .. })));
    let view = reopened.read_policy(&id, Some(KEY)).await.unwrap();
    assert_eq!(view.epoch, Some(NonZeroU64::MIN));
    assert_eq!(view.head, Some(Version::INITIAL));
    assert!(matches!(view.command, Some(CommandLookup::Recorded(record))
        if record.outcome == outcome() && record.receipt.position == Some(GlobalSeq::INITIAL)));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn policy_rows_reject_malformed_counters_and_native_key_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let store = FjallStore::builder(dir.path()).open().unwrap();
    let value = || PolicyValue::from_slice(b"policy").unwrap();
    for id in [
        StreamKey::from_slice(b""),
        StreamKey::from_bytes(vec![1; MAX_STREAM_ID_LEN + 1]),
    ] {
        assert!(matches!(
            store.read_policy(&id, None).await,
            Err(InboxError::Store(FjallError::InvalidKey { .. }))
        ));
        assert!(matches!(
            store.compare_policy(&id, None, value()).await,
            Err(InboxError::Store(FjallError::InvalidKey { .. }))
        ));
    }
    store.close().await.unwrap();
    let malformed = [b"short".as_slice(), &[0; 8], &[1; 4105]];
    {
        let db = SingleWriterTxDatabase::builder(dir.path()).open().unwrap();
        let global = db
            .keyspace("global", KeyspaceCreateOptions::default)
            .unwrap();
        for (id, row) in [b"Qa", b"Qb", b"Qc"].into_iter().zip(malformed) {
            global.insert(id, row).unwrap();
        }
        global.insert(b"Qmax", u64::MAX.to_be_bytes()).unwrap();
    }
    let reopened = FjallStore::builder(dir.path()).open().unwrap();
    for id in [b"a", b"b", b"c"] {
        let stream = StreamKey::from_slice(id);
        assert!(matches!(
            reopened.read_policy(&stream, None).await,
            Err(InboxError::Store(FjallError::CorruptMeta { .. }))
        ));
        assert!(matches!(
            reopened.compare_policy(&stream, None, value()).await,
            Err(InboxError::Store(FjallError::CorruptMeta { .. }))
        ));
    }
    let max = StreamKey::from_slice(b"max");
    let revision = Some(PolicyRevision::new(NonZeroU64::MAX));
    assert_eq!(
        reopened
            .compare_policy(&max, revision, value())
            .await
            .unwrap(),
        PolicyChange::Exhausted
    );
    let observed = reopened
        .read_policy(&max, None)
        .await
        .unwrap()
        .policy
        .unwrap();
    assert_eq!(Some(observed.revision), revision);
    assert_eq!(observed.value.as_slice(), b"");
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn layout_two_upgrade_preserves_records_in_both_index_modes() {
    for (mode, marker) in [(AllIndex::Disabled, 0), (AllIndex::Denormalized, 1)] {
        let dir = tempfile::tempdir().unwrap();
        let id = StreamKey::from_slice(b"layout-two");
        let builder = || FjallStore::builder(dir.path()).all_index(mode);
        let store = builder().open().unwrap();
        save(&store, &id).await;
        store.close().await.unwrap();
        {
            // Before installing any policy, all data keys are layout 2 keys.
            let db = SingleWriterTxDatabase::builder(dir.path()).open().unwrap();
            let meta = db
                .keyspace("mnesis_meta", KeyspaceCreateOptions::default)
                .unwrap();
            let mut tx = db.write_tx().durability(Some(fjall::PersistMode::SyncAll));
            tx.insert(&meta, b"layout", [2, marker]);
            tx.commit().unwrap();
        }
        assert!(matches!(
            builder().open(),
            Err(FjallError::UnsupportedLayout { version: 2 })
        ));
        {
            let db = SingleWriterTxDatabase::builder(dir.path()).open().unwrap();
            let meta = db
                .keyspace("mnesis_meta", KeyspaceCreateOptions::default)
                .unwrap();
            assert_eq!(meta.get(b"layout").unwrap().unwrap().as_ref(), [2, marker]);
        }
        let upgraded = builder().upgrade_layout(true).open().unwrap();
        let view = upgraded.read_policy(&id, Some(KEY)).await.unwrap();
        assert_eq!(view.epoch, Some(NonZeroU64::MIN));
        assert_eq!(view.head, Some(Version::INITIAL));
        assert!(view.policy.is_none());
        assert!(matches!(view.command, Some(CommandLookup::Recorded(record))
            if record.outcome == outcome() && record.receipt.position == Some(GlobalSeq::INITIAL)));
        let installed = upgraded
            .compare_policy(
                &id,
                None,
                PolicyValue::from_slice(b"after upgrade").unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            installed,
            PolicyChange::Applied(PolicyRevision::new(NonZeroU64::MIN))
        );
        upgraded.close().await.unwrap();
        let reopened = builder().open().unwrap();
        let recovered = reopened.read_policy(&id, Some(KEY)).await.unwrap();
        assert_eq!(recovered.policy.unwrap().value.as_slice(), b"after upgrade");
        assert!(
            matches!(recovered.command, Some(CommandLookup::Recorded(record))
            if record.receipt.position == Some(GlobalSeq::INITIAL))
        );
        reopened.close().await.unwrap();
    }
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
    assert!(matches!(
        lookup,
        Err(InboxError::Store(FjallError::CorruptMeta { .. }))
    ));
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
