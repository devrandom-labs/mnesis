//! Conformance for the opt-in policy inbox.

use core::future::Future;
use std::num::NonZeroU64;
use std::sync::Arc;

use futures::FutureExt;
use mnesis_store::inbox::{
    CommandCommit, CommandLookup, CommandReceipt, GuardedCommit, GuardedWrite, MAX_POLICY_BYTES,
    PolicyChange, PolicyInbox, PolicyRevision, PolicyValue, RecordedCommand,
};
use mnesis_store::wake::{WakeRegistration, WakeSource};
use mnesis_store::{AllPosition, AppendError, PendingBatch, SchemaVersion, StreamKey, Version};
use tokio::sync::Barrier;

use crate::inbox::{advance, committed, event, key, outcome, write};
use crate::row::{append_event, drain_all};

fn value(bytes: &[u8]) -> PolicyValue {
    PolicyValue::from_slice(bytes).expect("bounded test policy")
}

fn applied(change: PolicyChange) -> PolicyRevision {
    let PolicyChange::Applied(revision) = change else {
        panic!("policy change must apply")
    };
    revision
}

async fn replace<S: PolicyInbox>(
    store: &S,
    stream: &StreamKey,
    expected: Option<PolicyRevision>,
    bytes: &[u8],
) -> PolicyRevision {
    applied(
        store
            .compare_policy(stream, expected, value(bytes))
            .await
            .expect("replace policy"),
    )
}

fn checked<P>(result: GuardedCommit<P>) -> CommandCommit<P> {
    let GuardedCommit::Checked(commit) = result else {
        panic!("policy must match")
    };
    commit
}

fn assert_replacement<P: AllPosition>(
    result: GuardedCommit<P>,
    epoch: NonZeroU64,
    head: Option<Version>,
    revision: PolicyRevision,
    saved: Option<RecordedCommand<P>>,
) {
    let GuardedCommit::StalePolicy(stale) = result else {
        panic!("revision mismatch must return its own evidence")
    };
    assert_eq!(stale.epoch, Some(epoch));
    assert_eq!(stale.head, head);
    let policy = stale.policy.expect("replacement policy");
    assert_eq!(policy.revision, revision);
    assert_eq!(policy.value.as_slice(), b"replacement");
    match (saved, stale.command) {
        (None, Some(CommandLookup::Missing)) => {}
        (Some(expected), Some(CommandLookup::Recorded(found))) => {
            assert_eq!(found.receipt, expected.receipt);
            assert!(found.outcome == expected.outcome);
        }
        _ => panic!("the stale transaction must show the winning order"),
    }
}

async fn assert_stale_fingerprint<S: PolicyInbox>(
    store: &S,
    stream: &StreamKey,
    revision: PolicyRevision,
    write: GuardedWrite<'_>,
) {
    let result = store
        .commit_guarded(stream, Some(revision), write)
        .await
        .expect("stale policy");
    assert!(
        matches!(result, GuardedCommit::StalePolicy(observed)
        if matches!(observed.command, Some(CommandLookup::FingerprintMismatch))),
        "stale lookup must distinguish a different fingerprint"
    );
}

/// A prepared append or rejection and a policy replacement agree on one
/// serialization order, including the evidence returned by the refusal.
pub async fn replacement_order<S, C, F, Fut>(factory: &F)
where
    S: PolicyInbox + WakeSource,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    for (index, (commit_first, events)) in
        [(false, false), (false, true), (true, false), (true, true)]
            .into_iter()
            .enumerate()
    {
        let stream = StreamKey::from_slice(&[u8::try_from(index).expect("fixture index"), 0, 255]);
        let epoch = advance(&store, &stream, None).await;
        let original = replace(&store, &stream, None, b"original").await;
        let command = key(1, 2);
        let view = store
            .read_policy(&stream, Some(command))
            .await
            .expect("prepare");
        assert_eq!((view.epoch, view.head), (Some(epoch), None));
        assert!(matches!(view.command, Some(CommandLookup::Missing)));
        let first = event(1);
        let mut answer = outcome(b"original result");
        answer.schema = SchemaVersion::from_u32(17).expect("schema 17");
        let proposal = |proposed| GuardedWrite {
            key: command,
            epoch,
            expected: view.head,
            events: events.then(|| PendingBatch::of(&first)),
            record: Some(proposed),
        };
        let committed_receipt = if commit_first {
            let receipt = committed(checked(
                store
                    .commit_guarded(&stream, Some(original), proposal(answer.clone()))
                    .await
                    .expect("commit before replacement"),
            ));
            assert_eq!(receipt.version, events.then_some(Version::INITIAL));
            assert_eq!(receipt.position.is_some(), events);
            if events {
                append_event(&store, &stream, 2, b"head ahead of original receipt").await;
            }
            Some(receipt)
        } else {
            None
        };
        let registration = store
            .register(Some(stream.as_bytes()))
            .expect("register wake");
        let wake = registration.arm();
        let before = drain_all(&store, None).await;
        let replacement = replace(&store, &stream, Some(original), b"replacement").await;
        let result = store
            .commit_guarded(
                &stream,
                Some(original),
                proposal(outcome(b"changed result")),
            )
            .await
            .expect("stale policy");
        let head = if commit_first && events {
            Version::new(2)
        } else {
            None
        };
        let saved = committed_receipt.map(|receipt| RecordedCommand {
            receipt,
            outcome: answer,
        });
        assert_replacement(result, epoch, head, replacement, saved);

        if commit_first {
            let different = GuardedWrite {
                key: key(1, 3),
                ..proposal(outcome(b"other fingerprint"))
            };
            assert_stale_fingerprint(&store, &stream, original, different).await;
        }
        assert_eq!(drain_all(&store, None).await, before);
        // A hint from an earlier append can still be in flight on PostgreSQL.
        if !commit_first || !events {
            assert!(
                wake.now_or_never().is_none(),
                "stale write must leave the wake pending"
            );
        }
    }
}

async fn record_wins<S: PolicyInbox + WakeSource>(store: &S, append: bool, legacy: bool) {
    let stream = StreamKey::from_slice(&[40, u8::from(append), u8::from(legacy)]);
    let epoch = advance(store, &stream, None).await;
    let revision = applied(
        store
            .compare_policy(&stream, None, value(b"policy"))
            .await
            .expect("install"),
    );
    let command = key(8, 1);
    let view = store
        .read_policy(&stream, Some(command))
        .await
        .expect("prepare Omit");
    assert!(matches!(view.command, Some(CommandLookup::Missing)));
    let first = event(1);
    let pending = append.then_some(&first);
    let receipt = if legacy {
        committed(
            store
                .commit_command(&stream, write(epoch, None, pending, command, b"winner"))
                .await
                .expect("legacy record wins"),
        )
    } else {
        committed(checked(
            store
                .commit_guarded(
                    &stream,
                    Some(revision),
                    GuardedWrite {
                        key: command,
                        epoch,
                        expected: None,
                        events: pending.map(PendingBatch::of),
                        record: Some(outcome(b"winner")),
                    },
                )
                .await
                .expect("guarded record wins"),
        ))
    };
    assert_eq!(receipt.version, append.then_some(Version::INITIAL));
    assert_eq!(receipt.position.is_some(), append);
    let before = drain_all(store, None).await;
    let registration = store
        .register(Some(stream.as_bytes()))
        .expect("register wake");
    let wake = registration.arm();
    let omit = |key| GuardedWrite {
        key,
        epoch,
        expected: view.head,
        events: Some(PendingBatch::of(&first)),
        record: None,
    };
    let replay = store
        .commit_guarded(&stream, Some(revision), omit(command))
        .await
        .expect("keyed Omit replay");
    assert!(
        matches!(replay, GuardedCommit::Checked(CommandCommit::Replayed(original))
        if original == RecordedCommand { receipt, outcome: outcome(b"winner") })
    );
    let mismatch = store
        .commit_guarded(&stream, Some(revision), omit(key(8, 2)))
        .await
        .expect("keyed Omit mismatch");
    assert!(matches!(
        mismatch,
        GuardedCommit::Checked(CommandCommit::FingerprintMismatch)
    ));
    assert_eq!(drain_all(store, None).await, before);
    if !append {
        assert!(
            wake.now_or_never().is_none(),
            "eventless replay must leave the wake pending"
        );
    }
}

async fn omit_wins<S: PolicyInbox>(store: &S, append: bool) {
    let stream = StreamKey::from_slice(&[41, u8::from(append)]);
    let epoch = advance(store, &stream, None).await;
    let command = key(9, 1);
    let first = event(1);
    let omitted = store
        .commit_guarded(
            &stream,
            None,
            GuardedWrite {
                key: command,
                epoch,
                expected: None,
                events: append.then(|| PendingBatch::of(&first)),
                record: None,
            },
        )
        .await
        .expect("commit omitted command with absent policy");
    let initial = committed(checked(omitted));
    assert_eq!(initial.position.is_some(), append);
    assert_eq!(initial.version, append.then_some(Version::INITIAL));
    let view = store
        .read_policy(&stream, Some(command))
        .await
        .expect("read after Omit");
    assert_eq!(view.head, initial.version);
    assert!(
        matches!(view.command, Some(CommandLookup::Missing)),
        "omitted result must leave the command ID available"
    );
    let later = store
        .commit_guarded(
            &stream,
            None,
            GuardedWrite {
                key: command,
                epoch,
                expected: view.head,
                events: None,
                record: Some(outcome(b"later record")),
            },
        )
        .await
        .expect("record same ID");
    let receipt = committed(checked(later));
    assert_eq!(
        receipt,
        CommandReceipt {
            version: initial.version,
            position: None
        }
    );
    let lookup = store
        .lookup_command(&stream, command)
        .await
        .expect("later record");
    assert!(matches!(lookup, CommandLookup::Recorded(original)
        if original == RecordedCommand { receipt, outcome: outcome(b"later record") }));
}

/// Keyed Omit checks a racing record at the same or a later head. An omitted
/// success, with or without an event, leaves its ID available to record.
pub async fn omitted_and_retained<S, C, F, Fut>(factory: &F)
where
    S: PolicyInbox + WakeSource,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    for append in [false, true] {
        for legacy in [false, true] {
            record_wins(&store, append, legacy).await;
        }
        omit_wins(&store, append).await;
    }
}

/// Verify head and authority refusal precedence, including when the ID is retained.
pub async fn fences<S, C, F, Fut>(factory: &F)
where
    S: PolicyInbox,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let stream = StreamKey::from_slice(b"fences");
    let command = key(1, 1);
    let attempt = |key, epoch, expected| GuardedWrite {
        key,
        epoch,
        expected,
        events: None,
        record: Some(outcome(b"replacement")),
    };
    let fresh = store
        .commit_guarded(
            &stream,
            None,
            attempt(command, NonZeroU64::MIN, Version::new(2)),
        )
        .await
        .expect("check absent authority");
    assert!(matches!(
        fresh,
        GuardedCommit::Checked(CommandCommit::StaleAuthority { current: None })
    ));

    let first = advance(&store, &stream, None).await;
    let receipt = committed(
        store
            .commit_command(
                &stream,
                write(first, None, Some(&event(1)), command, b"original"),
            )
            .await
            .expect("record on stream without policy"),
    );
    let epoch = advance(&store, &stream, Some(first)).await;
    let revision = applied(
        store
            .compare_policy(&stream, None, value(b"policy"))
            .await
            .expect("install policy"),
    );
    let stale_policy = store
        .commit_guarded(&stream, None, attempt(command, first, Version::new(2)))
        .await
        .expect("policy before authority and regression");
    assert!(matches!(stale_policy, GuardedCommit::StalePolicy(view)
        if view.epoch == Some(epoch) && view.head == Version::new(1)
        && view.policy.as_ref().is_some_and(|policy| policy.revision == revision && policy.value.as_slice() == b"policy")
        && matches!(view.command, Some(CommandLookup::Recorded(ref original))
            if original == &RecordedCommand { receipt, outcome: outcome(b"original") })));
    let stale_owner = store
        .commit_guarded(
            &stream,
            Some(revision),
            attempt(command, first, Version::new(2)),
        )
        .await
        .expect("authority before regression and replay");
    assert!(
        matches!(stale_owner, GuardedCommit::Checked(CommandCommit::StaleAuthority { current })
        if current == Some(epoch))
    );
    let regression = store
        .commit_guarded(
            &stream,
            Some(revision),
            attempt(command, epoch, Version::new(2)),
        )
        .await
        .expect("regression before replay");
    assert!(
        matches!(regression, GuardedCommit::HeadRegressed { actual } if actual == Version::new(1)),
        "regression must report the observed head"
    );
    let legacy = store
        .commit_command(&stream, write(first, None, None, command, b"different"))
        .await
        .expect("legacy replay after transfer");
    assert!(matches!(legacy, CommandCommit::Replayed(original)
        if original == RecordedCommand { receipt, outcome: outcome(b"original") }));
    check_conflicts(&store, &stream, epoch, revision).await;
}

async fn check_conflicts<S: PolicyInbox>(
    store: &S,
    stream: &StreamKey,
    epoch: NonZeroU64,
    revision: PolicyRevision,
) {
    let miss = key(3, 4);
    let malformed = event(3);
    let proposed = |expected| GuardedWrite {
        key: miss,
        epoch,
        expected,
        events: Some(PendingBatch::of(&malformed)),
        record: Some(outcome(b"replacement")),
    };
    let forward = store
        .commit_guarded(stream, Some(revision), proposed(None))
        .await;
    assert!(
        matches!(forward, Err(AppendError::Conflict { expected: None, actual, .. })
        if actual == Version::new(1)),
        "forward conflict must report the observed head"
    );
    let invalid = store
        .commit_guarded(stream, Some(revision), proposed(Version::new(1)))
        .await;
    assert!(
        matches!(invalid, Err(AppendError::Conflict { expected, actual, .. })
        if expected == Version::new(2) && actual == Version::new(3))
    );
    let after = store
        .read_policy(stream, Some(miss))
        .await
        .expect("refusals leave state intact");
    assert_eq!(after.head, Version::new(1));
    assert!(matches!(after.command, Some(CommandLookup::Missing)));
}

/// Fresh and raw-event streams can be observed without reading event payloads.
pub async fn observations<S, C, F, Fut>(factory: &F)
where
    S: PolicyInbox,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let stream = StreamKey::from_slice(b"\x00\xff");
    let command = key(2, 1);
    let empty = store
        .read_policy(&stream, Some(command))
        .await
        .expect("empty view");
    assert!(empty.policy.is_none() && empty.epoch.is_none() && empty.head.is_none());
    assert!(matches!(empty.command, Some(CommandLookup::Missing)));
    append_event(&store, &stream, 1, &[0xff, 0xfe]).await;
    let raw = store
        .read_policy(&stream, Some(command))
        .await
        .expect("raw event head");
    assert!(raw.policy.is_none() && raw.epoch.is_none());
    assert_eq!(raw.head, Version::new(1));
    assert!(matches!(raw.command, Some(CommandLookup::Missing)));

    let other = StreamKey::from_slice(b"\x00\xff\x00");
    let revision = applied(
        store
            .compare_policy(&other, None, value(b""))
            .await
            .expect("install empty value"),
    );
    let observed = store.read_policy(&other, None).await.expect("unkeyed read");
    assert!(observed.epoch.is_none() && observed.head.is_none() && observed.command.is_none());
    let policy = observed.policy.expect("empty value is present");
    assert_eq!(policy.revision, revision);
    assert_eq!(policy.value.as_slice(), b"");
    assert!(
        store
            .read_policy(&stream, None)
            .await
            .expect("other stream")
            .policy
            .is_none()
    );
}

/// Exactly one compare-and-swap wins at each revision. Identical and repeated
/// values each receive new revisions, so a caller cannot encounter ABA.
pub async fn compare_race<S, C, F, Fut>(factory: &F)
where
    S: PolicyInbox + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    let stream = StreamKey::from_slice(b"compare race");
    let a = [23; MAX_POLICY_BYTES];
    let b = [51; MAX_POLICY_BYTES];
    let mut current = None;
    for _ in 0..2 {
        let barrier = Arc::new(Barrier::new(2));
        let launch = |bytes: [u8; MAX_POLICY_BYTES]| {
            let writer = Arc::clone(&store);
            let start = Arc::clone(&barrier);
            let target = stream.clone();
            tokio::spawn(async move {
                start.wait().await;
                writer
                    .compare_policy(&target, current, value(&bytes))
                    .await
                    .expect("compare")
            })
        };
        let left = launch(a);
        let right = launch(b);
        let (revision, winner, loser) =
            match (left.await.expect("join"), right.await.expect("join")) {
                (PolicyChange::Applied(revision), loser) => (revision, a, loser),
                (loser, PolicyChange::Applied(revision)) => (revision, b, loser),
                _ => panic!("one writer must win"),
            };
        assert_eq!(
            loser,
            PolicyChange::Mismatch {
                current: Some(revision)
            }
        );
        let observed = store
            .read_policy(&stream, None)
            .await
            .expect("read winner")
            .policy
            .expect("read winner must return the installed policy");
        assert_eq!(observed.revision, revision);
        assert_eq!(observed.value.as_slice(), winner);
        current = Some(revision);
    }

    for bytes in [&a, &a, &b, &a] {
        let previous = current.expect("policy has revision");
        let revision = applied(
            store
                .compare_policy(&stream, current, value(bytes))
                .await
                .expect("replace"),
        );
        assert_eq!(revision.get(), previous.get() + 1);
        current = Some(revision);
    }
    let stale = store
        .compare_policy(&stream, None, value(b"stale"))
        .await
        .expect("stale CAS");
    assert_eq!(stale, PolicyChange::Mismatch { current });
    let final_policy = store
        .read_policy(&stream, None)
        .await
        .expect("read final")
        .policy
        .expect("policy");
    assert_eq!(Some(final_policy.revision), current);
    assert_eq!(final_policy.value.as_slice(), a);
}
