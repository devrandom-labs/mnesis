//! Conformance for guarded command writes and exact outcome recovery.

use core::future::Future;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, Recording,
};
use mnesis_store::{
    AppendError, Payload, PendingBatch, PendingEnvelope, SchemaVersion, StreamKey, Version,
};
use tokio::sync::Barrier;

use crate::row::{
    ConformanceRow, append_event, append_rows, drain_all, drain_stream, envelope_for,
};

pub(crate) const fn key(id: u8, fingerprint: u8) -> CommandKey {
    CommandKey {
        id: [id; 32],
        fingerprint: [fingerprint; 32],
    }
}

pub(crate) fn event(version: u64) -> PendingEnvelope {
    envelope_for(&ConformanceRow::new(version, "command", vec![42]))
}

pub(crate) fn outcome(data: &'static [u8]) -> CommandOutcome {
    CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(Bytes::from_static(data)).expect("short fixture"),
    }
}

pub(crate) fn write<'a>(
    epoch: NonZeroU64,
    expected: Option<Version>,
    envelope: Option<&'a PendingEnvelope>,
    command: CommandKey,
    data: &'static [u8],
) -> CommandWrite<'a> {
    CommandWrite {
        epoch,
        expected,
        events: envelope.map(PendingBatch::of),
        recording: Recording::Record {
            key: command,
            outcome: outcome(data),
        },
    }
}

pub(crate) async fn advance<S: CommandInbox>(
    store: &S,
    stream: &StreamKey,
    expected: Option<NonZeroU64>,
) -> NonZeroU64 {
    let change = store
        .transfer_authority(stream, expected)
        .await
        .expect("transfer");
    let AuthorityChange::Advanced(epoch) = change else {
        panic!("transfer must succeed")
    };
    epoch
}

pub(crate) fn committed<P>(result: CommandCommit<P>) -> CommandReceipt<P> {
    let CommandCommit::Committed(receipt) = result else {
        panic!("first commit must succeed")
    };
    receipt
}

/// A write from epoch seven must fail after transfer to eight even when the
/// stream is still at version twelve. Failed commands leave no replay record.
pub async fn stale_owner<S, C, F, Fut>(factory: &F)
where
    S: CommandInbox,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let stream = StreamKey::from_slice(b"owner");
    let rows: Vec<_> = (1..=12)
        .map(|v| ConformanceRow::new(v, "seed", vec![0]))
        .collect();
    append_rows(&store, &stream, &rows).await;
    let mut epoch = advance(&store, &stream, None).await;
    for _ in 1..7 {
        epoch = advance(&store, &stream, Some(epoch)).await;
    }
    assert_eq!(epoch.get(), 7);
    let current = advance(&store, &stream, Some(epoch)).await;
    assert_eq!(current.get(), 8);
    let lost_transfer = store
        .transfer_authority(&stream, Some(epoch))
        .await
        .expect("compare authority");
    assert_eq!(
        lost_transfer,
        AuthorityChange::Mismatch {
            current: Some(current)
        }
    );
    for envelope in [Some(&event(13)), None] {
        let stale = store
            .commit_command(
                &stream,
                write(epoch, Version::new(12), envelope, key(1, 1), b"stale"),
            )
            .await
            .expect("typed refusal");
        assert!(
            matches!(stale, CommandCommit::StaleAuthority { current: Some(owner) } if owner == current),
            "stale write must report the current owner"
        );
        let lookup = store
            .lookup_command(&stream, key(1, 1))
            .await
            .expect("lookup refused write");
        assert!(matches!(lookup, CommandLookup::Missing));
    }
    let incorrect = store
        .commit_command(
            &stream,
            write(current, Version::new(11), None, key(2, 2), b"stale version"),
        )
        .await;
    assert!(
        matches!(incorrect, Err(AppendError::Conflict { actual, .. }) if actual == Version::new(12))
    );
    let lookup = store
        .lookup_command(&stream, key(2, 2))
        .await
        .expect("lookup rejected version");
    assert!(matches!(lookup, CommandLookup::Missing));
    let all = drain_all(&store, None).await;
    assert_eq!(all.len(), 12);
}

/// Recover the original position, version and bytes after a lost acknowledgement,
/// subsequent appends and ownership transfer. The same ID is independent in another stream.
pub async fn recover_original<S, C, F, Fut>(factory: &F)
where
    S: CommandInbox,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let stream = StreamKey::from_slice(b"recovery");
    let command = key(1, 2);
    let epoch = advance(&store, &stream, None).await;
    // The caller loses this response. Use the independently observed event position below.
    let _lost = store
        .commit_command(
            &stream,
            write(epoch, None, Some(&event(1)), command, b"first"),
        )
        .await
        .expect("commit");
    append_event(&store, &stream, 2, &[9]).await;
    let _next = advance(&store, &stream, Some(epoch)).await;
    let all = drain_all(&store, None).await;
    assert_eq!(all.len(), 2);
    let receipt = CommandReceipt {
        version: Version::new(1),
        position: Some(all[0].0),
    };
    let lookup = store
        .lookup_command(&stream, command)
        .await
        .expect("point lookup");
    let CommandLookup::Recorded(record) = lookup else {
        panic!("missing original result")
    };
    assert_eq!(record.receipt, receipt);
    assert!(record.outcome == outcome(b"first"));
    let retry = store
        .commit_command(
            &stream,
            write(epoch, None, Some(&event(1)), command, b"replacement"),
        )
        .await
        .expect("replay");
    let CommandCommit::Replayed(replayed) = retry else {
        panic!("retry must replay")
    };
    assert_eq!(replayed.receipt, receipt);
    assert!(replayed.outcome == outcome(b"first"));
    let wrong = key(1, 3);
    let mismatch = store
        .lookup_command(&stream, wrong)
        .await
        .expect("look up conflicting fingerprint");
    assert!(matches!(mismatch, CommandLookup::FingerprintMismatch));
    let conflict = store
        .commit_command(&stream, write(epoch, None, None, wrong, b"different"))
        .await
        .expect("compare fingerprint");
    assert!(matches!(conflict, CommandCommit::FingerprintMismatch));
    let other = StreamKey::from_slice(b"other");
    let other_result = store
        .lookup_command(&other, command)
        .await
        .expect("look up in the other stream");
    assert!(matches!(other_result, CommandLookup::Missing));
    let other_epoch = advance(&store, &other, None).await;
    let result = store
        .commit_command(&other, write(other_epoch, None, None, command, b"declined"))
        .await
        .expect("record rejection");
    assert_eq!(
        committed(result),
        CommandReceipt {
            version: None,
            position: None
        }
    );
    let all_after = drain_all(&store, None).await;
    assert_eq!(all_after, all);
}

/// A held caller can lose its acknowledgement without allowing a concurrent
/// exact retry to append again. Both callers observe one original position.
pub async fn concurrent_duplicates<S, C, F, Fut>(factory: &F)
where
    S: CommandInbox + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    let stream = StreamKey::from_slice(b"duplicates");
    let epoch = advance(&*store, &stream, None).await;
    let barrier = Arc::new(Barrier::new(2));
    let launch = || {
        let writer = Arc::clone(&store);
        let start = Arc::clone(&barrier);
        let target = stream.clone();
        tokio::spawn(async move {
            start.wait().await;
            writer
                .commit_command(
                    &target,
                    write(epoch, None, Some(&event(1)), key(3, 4), b"ok"),
                )
                .await
                .expect("commit or replay")
        })
    };
    let first = launch();
    let second = launch();
    let pair = (first.await.expect("task"), second.await.expect("task"));
    let ((CommandCommit::Committed(receipt), CommandCommit::Replayed(original))
    | (CommandCommit::Replayed(original), CommandCommit::Committed(receipt))) = pair
    else {
        panic!("one commit and one exact replay required")
    };
    assert_eq!(original.receipt, receipt);
    assert!(original.outcome == outcome(b"ok"));
    let all = drain_all(&*store, None).await;
    assert_eq!(all.len(), 1);
    assert_eq!(receipt.position, Some(all[0].0));
}

/// Ownership transfer and a previously admitted write must agree with one
/// serial order. Verify both events and the command record in either outcome.
pub async fn transfer_race<S, C, F, Fut>(factory: &F)
where
    S: CommandInbox + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    let stream = StreamKey::from_slice(b"race");
    let epoch = advance(&*store, &stream, None).await;
    let barrier = Arc::new(Barrier::new(2));
    let other_store = Arc::clone(&store);
    let other_stream = stream.clone();
    let other_barrier = Arc::clone(&barrier);
    let transfer = tokio::spawn(async move {
        other_barrier.wait().await;
        advance(&*other_store, &other_stream, Some(epoch)).await
    });
    barrier.wait().await;
    let result = store
        .commit_command(
            &stream,
            write(epoch, None, Some(&event(1)), key(1, 1), b"ok"),
        )
        .await
        .expect("race");
    let new_epoch = transfer.await.expect("transfer");
    let events = drain_stream(&*store, &stream, Version::INITIAL).await;
    let lookup = store
        .lookup_command(&stream, key(1, 1))
        .await
        .expect("lookup race");
    match (result, lookup) {
        (CommandCommit::Committed(receipt), CommandLookup::Recorded(original)) => {
            assert_eq!(receipt, original.receipt);
            assert_eq!(events.len(), 1);
        }
        (CommandCommit::StaleAuthority { current }, CommandLookup::Missing) => {
            assert_eq!(current, Some(new_epoch));
            assert_eq!(events.len(), 0);
        }
        _ => panic!("event and receipt must agree with transfer order"),
    }
}

/// Eventless decisions on nonempty streams retain the observed version and no
/// event position. Choosing to omit a receipt never bypasses the write fence.
pub async fn eventless_and_unrecorded<S, C, F, Fut>(factory: &F)
where
    S: CommandInbox,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let stream = StreamKey::from_slice(b"policies");
    let pending = event(1);
    let unclaimed_write = CommandWrite {
        epoch: NonZeroU64::MIN,
        expected: None,
        events: Some(PendingBatch::of(&pending)),
        recording: Recording::Omit,
    };
    let unclaimed = store
        .commit_command(&stream, unclaimed_write)
        .await
        .expect("unclaimed stream");
    assert!(matches!(
        unclaimed,
        CommandCommit::StaleAuthority { current: None }
    ));
    let epoch = advance(&store, &stream, None).await;
    let write_without_record = CommandWrite {
        epoch,
        expected: None,
        events: Some(PendingBatch::of(&pending)),
        recording: Recording::Omit,
    };
    let append = store
        .commit_command(&stream, write_without_record)
        .await
        .expect("unrecorded append");
    let receipt = committed(append);
    assert_eq!(receipt.version, Version::new(1));
    assert!(receipt.position.is_some());
    let command = key(9, 9);
    let lookup = store
        .lookup_command(&stream, command)
        .await
        .expect("unknown command");
    assert!(matches!(lookup, CommandLookup::Missing));
    let actual_outcome = CommandOutcome {
        schema: SchemaVersion::from_u32(17).expect("schema 17"),
        payload: Payload::from_bytes(Bytes::from_static(b"domain refusal")).expect("short outcome"),
    };
    let refusal = CommandWrite {
        epoch,
        expected: Version::new(1),
        events: None,
        recording: Recording::Record {
            key: command,
            outcome: actual_outcome.clone(),
        },
    };
    let result = store
        .commit_command(&stream, refusal)
        .await
        .expect("record rejection");
    assert_eq!(
        committed(result),
        CommandReceipt {
            version: Version::new(1),
            position: None
        }
    );
    let replay = store
        .lookup_command(&stream, command)
        .await
        .expect("recorded rejection");
    let CommandLookup::Recorded(record) = replay else {
        panic!("missing rejection")
    };
    assert!(record.outcome == actual_outcome);
    assert_eq!(
        record.receipt,
        CommandReceipt {
            version: Version::new(1),
            position: None
        }
    );
    let all = drain_all(&store, None).await;
    assert_eq!(all.len(), 1);
}
