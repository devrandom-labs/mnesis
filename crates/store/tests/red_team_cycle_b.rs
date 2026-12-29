//! Clean-room Red-Team Cycle B supplemental trap witnesses for `mnesis-store`:
//! - `[TRAP-F2-28]` `Snapshotting::load` trusts a snapshot whose version is ahead of the actual
//!   stream head (`crates/store/src/snapshot.rs:79-83`).
//! - `[TRAP-F2-29]` `SagaRepository` silently drops outgoing `ProjectedIntent`s on trigger
//!   redelivery after an uncertain save that physically committed the saga event + `PolicyInbox`
//!   receipt (`crates/store/src/saga.rs`).
//! - `[TRAP-F2-30]` CBOR backup `salvage_chunk` reattributes intact `ImportBlock::Event`s to a
//!   corrupted `stream_id` when 1 byte flips in a section heading (`crates/store/src/cbor.rs`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::cognitive_complexity,
    reason = "adversarial red-team witness assertions"
)]

use core::convert::Infallible;
use core::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use futures::TryStreamExt as _;
use mnesis::{Aggregate, AggregateState, DomainEvent, Events, Message, React, Saga, Version};
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use mnesis_store::envelope::{PendingBatch, PersistedEnvelope, pending_envelope};
use mnesis_store::error::{AppendError, ErrorProvenance, RepositoryError, StoreError};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandWrite, GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead,
    PolicyRevision, PolicyValue,
};
use mnesis_store::store::RawEventStore;
use mnesis_store::value::{Payload, SchemaVersion};
use mnesis_store::{
    Decode, Encode, Reaction, Repository, SagaError, SagaRepository, Store, StreamKey,
};

// ═══════════════════════════════════════════════════════════════════════════
// 1. `[TRAP-F2-28]` Snapshot Version Ahead of Stream Head (`snapshot.rs:79-83`)
// ═══════════════════════════════════════════════════════════════════════════

/// RED WITNESS (`[TRAP-F2-28]`, `crates/store/src/snapshot.rs:79-83`):
/// After a point-in-time event-log restore (or stale external snapshot cache), the authoritative
/// aggregate stream sits at version 2 (`value == 2`) while `SnapshotStore` holds a stale future
/// snapshot at version 5 (`value == 500`).
///
/// `Snapshotting::load` currently hydrates version 5 and calls `replay_from(root_v5, Version(6))`,
/// which reads 0 events (`6 > 2`) and returns ghost state (`value == 500`, `version == 5`) instead
/// of detecting `snapshot.version > stream_head` and falling back to full replay of `1..=2`!
#[cfg(all(feature = "snapshot", feature = "json"))]
#[tokio::test]
async fn red_witness_snapshot_ahead_of_stream_head_falls_back_to_full_replay() {
    use core::num::NonZeroU32;
    use mnesis_inmemory::InMemorySnapshotStore;
    use mnesis_store::Snapshotting;
    use mnesis_store::state::{EveryNEvents, SnapshotStore};
    use mnesis_test_domains::{Counter, CounterEvent, CounterState, TestId};

    let schema_v1 = NonZeroU32::MIN;
    let raw = InMemoryStore::new();
    let store = Store::new(raw);
    let id = TestId::new("counter-pitr-stream");

    // 1. Persist authoritative event stream up to version 2 (`value == 2`).
    let plain_repo = store.repository::<Counter>().json().build();
    let mut seeded = plain_repo.load(id.clone()).await.unwrap();
    let one_increment = Events::<CounterEvent, 0>::new(CounterEvent::Incremented);
    plain_repo.save(&mut seeded, &one_increment).await.unwrap();
    plain_repo.save(&mut seeded, &one_increment).await.unwrap();
    assert_eq!(seeded.version(), Version::new(2));
    assert_eq!(seeded.state().unwrap().value, 2);

    // 2. Seed SnapshotStore with a stale snapshot at version 5 (`5 > 2`) holding ghost state 500.
    let snapshots = InMemorySnapshotStore::<CounterState, Version>::new();
    snapshots
        .commit(
            &id,
            schema_v1,
            Version::new(5).unwrap(),
            &CounterState { value: 500 },
        )
        .await
        .unwrap();

    let snap_repo = Snapshotting::new(
        store.repository::<Counter>().json().build(),
        snapshots,
        EveryNEvents(NonZeroU64::new(100).unwrap()),
        schema_v1,
        false,
    );

    // 3. `Snapshotting::load` MUST detect `snapshot.version (5) > stream_head (2)` and fall back
    //    to full replay of versions `1..=2`, never returning phantom version 5!
    let loaded = snap_repo.load(id).await.unwrap();
    assert_eq!(
        loaded.version(),
        Version::new(2),
        "Snapshotting::load trusted a future snapshot at version {:?} ahead of stream head Version(2)",
        loaded.version()
    );
    assert_eq!(loaded.state().unwrap().value, 2);
}

// ═══════════════════════════════════════════════════════════════════════════
// 2. `[TRAP-F2-29]` Saga Loses Intents on Redelivery After Uncertain Save (`saga.rs`)
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TrapSagaId([u8; 8]);

impl TrapSagaId {
    const fn new(raw: u64) -> Self {
        Self(raw.to_le_bytes())
    }
}

impl core::fmt::Display for TrapSagaId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", u64::from_le_bytes(self.0))
    }
}

impl AsRef<[u8]> for TrapSagaId {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TrapSagaEvent {
    PaymentRequested,
}

impl Message for TrapSagaEvent {}

impl DomainEvent for TrapSagaEvent {
    fn name(&self) -> &'static str {
        match self {
            Self::PaymentRequested => "PaymentRequested",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TrapIntent {
    ChargeCard,
}

impl Message for TrapIntent {}

#[derive(Debug)]
struct TrapSagaState {
    payment_requested: bool,
}

impl AggregateState for TrapSagaState {
    type Event = TrapSagaEvent;

    fn initial() -> Self {
        Self {
            payment_requested: false,
        }
    }

    fn apply(mut self, event: &TrapSagaEvent) -> Self {
        match event {
            TrapSagaEvent::PaymentRequested => self.payment_requested = true,
        }
        self
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("trap saga domain error")]
struct TrapSagaDomainError;

#[derive(Debug)]
struct OrderPlacedTrigger {
    order_id: u64,
}

impl Message for OrderPlacedTrigger {}

impl DomainEvent for OrderPlacedTrigger {
    fn name(&self) -> &'static str {
        "OrderPlacedTrigger"
    }
}

struct PaymentSaga;

impl Aggregate for PaymentSaga {
    type State = TrapSagaState;
    type Error = TrapSagaDomainError;
    type Id = TrapSagaId;
}

impl Saga for PaymentSaga {
    type CorrelationKey = u64;
    type Command = TrapIntent;

    fn intent_for(event: &TrapSagaEvent) -> Option<TrapIntent> {
        match event {
            TrapSagaEvent::PaymentRequested => Some(TrapIntent::ChargeCard),
        }
    }
}

impl React<OrderPlacedTrigger> for PaymentSaga {
    fn correlate(event: &OrderPlacedTrigger) -> Option<u64> {
        Some(event.order_id)
    }

    fn react(
        state: &TrapSagaState,
        _event: &OrderPlacedTrigger,
    ) -> Result<Option<Events<TrapSagaEvent>>, TrapSagaDomainError> {
        if state.payment_requested {
            return Ok(None);
        }
        Ok(Some(Events::new(TrapSagaEvent::PaymentRequested)))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("bad trap saga payload")]
struct BadTrapSagaPayload;

struct TrapSagaCodec;

impl Encode<TrapSagaEvent> for TrapSagaCodec {
    type Error = Infallible;

    fn encode(&self, event: &TrapSagaEvent) -> Result<Bytes, Self::Error> {
        let tag = match event {
            TrapSagaEvent::PaymentRequested => 1_u8,
        };
        Ok(Bytes::copy_from_slice(&[tag]))
    }
}

impl Decode<TrapSagaEvent> for TrapSagaCodec {
    type Output<'a> = TrapSagaEvent;
    type Error = BadTrapSagaPayload;

    fn decode<'a>(&'a self, env: &'a PersistedEnvelope) -> Result<TrapSagaEvent, Self::Error> {
        match env.payload() {
            [1] => Ok(TrapSagaEvent::PaymentRequested),
            _ => Err(BadTrapSagaPayload),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum UncertainAdapterError {
    #[error("commit outcome unknown after physical durable commit")]
    CommitOutcomeUnknown,
    #[error(transparent)]
    Inner(#[from] InMemoryStoreError),
}

impl StoreError for UncertainAdapterError {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::CommitOutcomeUnknown => ErrorProvenance::Store,
            Self::Inner(inner) => inner.provenance(),
        }
    }
}

/// `RawEventStore + CommandInbox + PolicyInbox` adapter over `InMemoryStore` that atomically
/// commits the saga's event batch + `PolicyInbox` guarded receipt (`commit_guarded`), then
/// injects a one-shot post-commit uncertain error (`ErrorProvenance::Store`) on the first save.
#[derive(Clone)]
struct FaultyPolicyInboxStore {
    raw: Arc<InMemoryStore>,
    epoch: NonZeroU64,
    command_key: CommandKey,
    fail_post_commit_once: Arc<AtomicBool>,
}

const fn map_append_err(
    err: AppendError<InMemoryStoreError>,
) -> AppendError<UncertainAdapterError> {
    match err {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::NotApplied(inner) => {
            AppendError::NotApplied(UncertainAdapterError::Inner(inner))
        }
        AppendError::Store(inner) => AppendError::Store(UncertainAdapterError::Inner(inner)),
        _ => AppendError::Store(UncertainAdapterError::CommitOutcomeUnknown),
    }
}

const fn map_inbox_err(err: InboxError<InMemoryStoreError>) -> InboxError<UncertainAdapterError> {
    match err {
        InboxError::NotApplied(inner) => {
            InboxError::NotApplied(UncertainAdapterError::Inner(inner))
        }
        InboxError::Store(inner) => InboxError::Store(UncertainAdapterError::Inner(inner)),
        _ => InboxError::Store(UncertainAdapterError::CommitOutcomeUnknown),
    }
}

impl RawEventStore for FaultyPolicyInboxStore {
    type Error = UncertainAdapterError;
    type Stream =
        futures::stream::Iter<std::vec::IntoIter<Result<PersistedEnvelope, UncertainAdapterError>>>;
    type AllPosition = InMemoryAllPos;
    type AllStream = futures::stream::Iter<
        std::vec::IntoIter<
            Result<(InMemoryAllPos, StreamKey, PersistedEnvelope), UncertainAdapterError>,
        >,
    >;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        let outcome = CommandOutcome {
            schema: SchemaVersion::INITIAL,
            payload: Payload::from_bytes(Bytes::from_static(b"payment-requested")).unwrap(),
        };
        let guarded = self
            .raw
            .commit_guarded(
                id,
                None,
                GuardedWrite {
                    key: self.command_key,
                    epoch: self.epoch,
                    expected: expected_version,
                    events: Some(envelopes),
                    record: Some(outcome),
                },
            )
            .await
            .map_err(map_append_err)?;

        let pos = match guarded {
            GuardedCommit::Checked(CommandCommit::Committed(receipt)) => receipt.position.unwrap(),
            GuardedCommit::Checked(CommandCommit::Replayed(recorded)) => {
                recorded.receipt.position.unwrap()
            }
            GuardedCommit::Checked(
                CommandCommit::FingerprintMismatch | CommandCommit::StaleAuthority { .. },
            )
            | GuardedCommit::StalePolicy(_)
            | GuardedCommit::HeadRegressed { .. } => {
                return Err(AppendError::Store(
                    UncertainAdapterError::CommitOutcomeUnknown,
                ));
            }
        };

        if self.fail_post_commit_once.swap(false, Ordering::AcqRel) {
            // Physically committed both the saga event AND the PolicyInbox receipt,
            // then lost the ACK before returning `Ok(pos)` to `EventStore`/`SagaRepository`!
            return Err(AppendError::Store(
                UncertainAdapterError::CommitOutcomeUnknown,
            ));
        }
        Ok(pos)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let inner = self
            .raw
            .read_stream(id, from)
            .await
            .map_err(UncertainAdapterError::Inner)?;
        let items: Vec<PersistedEnvelope> = inner
            .try_collect()
            .await
            .map_err(UncertainAdapterError::Inner)?;
        let mapped: Vec<Result<PersistedEnvelope, UncertainAdapterError>> =
            items.into_iter().map(Ok).collect();
        Ok(futures::stream::iter(mapped))
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let inner = self
            .raw
            .read_all(from)
            .await
            .map_err(UncertainAdapterError::Inner)?;
        let items: Vec<(InMemoryAllPos, StreamKey, PersistedEnvelope)> = inner
            .try_collect()
            .await
            .map_err(UncertainAdapterError::Inner)?;
        let mapped: Vec<
            Result<(InMemoryAllPos, StreamKey, PersistedEnvelope), UncertainAdapterError>,
        > = items.into_iter().map(Ok).collect();
        Ok(futures::stream::iter(mapped))
    }
}

impl CommandInbox for FaultyPolicyInboxStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<Self::Error>> {
        self.raw
            .transfer_authority(stream, expected)
            .await
            .map_err(map_inbox_err)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, InboxError<Self::Error>> {
        self.raw
            .lookup_command(stream, key)
            .await
            .map_err(map_inbox_err)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.raw
            .commit_command(stream, write)
            .await
            .map_err(map_append_err)
    }
}

impl PolicyInbox for FaultyPolicyInboxStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, InboxError<Self::Error>> {
        self.raw
            .read_policy(stream, key)
            .await
            .map_err(map_inbox_err)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<Self::Error>> {
        self.raw
            .compare_policy(stream, expected, value)
            .await
            .map_err(map_inbox_err)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.raw
            .commit_guarded(stream, expected_policy, write)
            .await
            .map_err(map_append_err)
    }
}

/// RED WITNESS (`[TRAP-F2-29]`, `crates/store/src/saga.rs`):
/// Attempt 1 runs `SagaRepository::dispatch` on `OrderPlacedTrigger { order_id: 42 }` over a real
/// `Store<FaultyPolicyInboxStore>` (`EventStore`). The backing store physically commits
/// `TrapSagaEvent::PaymentRequested` (version 1) and the `PolicyInbox` command receipt via
/// `commit_guarded`, then returns an uncertain post-commit error (`ErrorProvenance::Store`), so
/// the caller receives `Err(SagaError::Store(_))` and zero `ProjectedIntent`s.
///
/// When the at-least-once consumer redelivers `OrderPlacedTrigger { order_id: 42 }`, `dispatch`
/// reloads the saga at version 1 (`payment_requested == true`), `react` returns `Ok(None)`, and
/// `dispatch` returns `Ok(Reaction::Ignored)` — silently dropping `TrapIntent::ChargeCard` with no
/// way to recover or mint `ProjectedIntent<PaymentSaga>` (whose constructor is `pub(crate)`)!
#[tokio::test]
async fn red_witness_saga_redelivery_after_uncertain_committed_save_preserves_intents() {
    let raw = Arc::new(InMemoryStore::new());
    let saga_id = TrapSagaId::new(42);
    let stream_key = StreamKey::from_slice(saga_id.as_ref());
    let AuthorityChange::Advanced(epoch) = raw.transfer_authority(&stream_key, None).await.unwrap()
    else {
        panic!("fresh stream must grant epoch 1");
    };
    let command_key = CommandKey {
        id: [0x42; 32],
        fingerprint: [0xAB; 32],
    };
    let faulty = FaultyPolicyInboxStore {
        raw: Arc::clone(&raw),
        epoch,
        command_key,
        fail_post_commit_once: Arc::new(AtomicBool::new(true)),
    };
    let repo = Store::new(faulty.clone())
        .repository::<PaymentSaga>()
        .codec(TrapSagaCodec)
        .build();

    let trigger = OrderPlacedTrigger { order_id: 42 };

    // 1. First delivery physically commits event v1 + PolicyInbox receipt, but fails uncertainly.
    let first_attempt: Result<Reaction<PaymentSaga, _, 0>, _> =
        repo.dispatch(saga_id.clone(), &trigger).await;
    assert!(matches!(
        first_attempt,
        Err(SagaError::Store(RepositoryError::Adapter(
            UncertainAdapterError::CommitOutcomeUnknown
        )))
    ));
    let policy_view = faulty
        .read_policy(&stream_key, Some(command_key))
        .await
        .unwrap();
    assert_eq!(policy_view.head, Some(Version::INITIAL));
    assert!(matches!(
        policy_view.command,
        Some(CommandLookup::Recorded(_))
    ));
    let persisted_after_first = repo.load(saga_id.clone()).await.unwrap();
    assert_eq!(persisted_after_first.version(), Some(Version::INITIAL));

    // 2. Redelivery of the exact same trigger event MUST surface the committed reaction's
    //    projected intent (`TrapIntent::ChargeCard` at `Version::INITIAL`) without appending v2!
    let redelivered: Reaction<PaymentSaga, _, 0> =
        repo.dispatch(saga_id.clone(), &trigger).await.unwrap();
    match redelivered {
        Reaction::Reacted {
            version, intents, ..
        } => {
            assert_eq!(version, Version::INITIAL);
            let collected: Vec<_> = intents.iter().collect();
            assert_eq!(collected.len(), 1);
            assert_eq!(collected[0].intent(), &TrapIntent::ChargeCard);
            assert_eq!(collected[0].source_version(), Version::INITIAL);
        }
        Reaction::Ignored => {
            panic!(
                "redelivery after uncertain-but-committed saga save returned Reaction::Ignored, \
                 permanently dropping TrapIntent::ChargeCard (and ProjectedIntent::new is sealed pub(crate))!"
            );
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 3. `[TRAP-F2-30]` Backup Salvage Section Heading Byte Flip (`cbor.rs`)
// ═══════════════════════════════════════════════════════════════════════════

/// RED WITNESS (`[TRAP-F2-30]`, `crates/store/src/cbor.rs:471-478,552-554,731-735`):
/// `HeadingRepr { stream_id }` carries no per-heading CRC32C, and `BlockRepr` CRC32C covers only
/// `BodyRepr` (which omits `stream_id`). Flipping 1 byte in a section heading's `stream_id`
/// (`b"account-alice"` -> `b"account-alibe"`) causes `salvage_chunk` to return clean
/// `ImportBlock::Event(_)` blocks under the corrupted `origin == b"account-alibe"`, which
/// `EventImporter::import` then commits onto `"account-alibe"` as `StreamOutcome::Complete`!
#[cfg(feature = "cbor")]
#[tokio::test]
async fn red_witness_cbor_salvage_heading_byte_flip_never_reattributes_intact_events_to_wrong_stream()
 {
    use futures::StreamExt as _;
    use mnesis_store::import::{Atomicity, EventImporter};
    use mnesis_store::{
        ChunkError, ChunkWriter, CompletionError, ImportBlock, decode_chunk, salvage_chunk,
    };

    let src = InMemoryStore::new();
    let alice = StreamKey::from_slice(b"account-alice");
    for ver in [1_u64, 2_u64] {
        let env = pending_envelope(Version::new(ver).unwrap())
            .event_type("Credited")
            .payload(format!("alice-event-{ver}").into_bytes())
            .build()
            .unwrap();
        src.append(&alice, Version::new(ver - 1), PendingBatch::of(&env))
            .await
            .unwrap();
    }

    let mut writer = ChunkWriter::new(Vec::new(), Some(b"node-1")).unwrap();
    let stream = src.read_stream(&alice, Version::INITIAL).await.unwrap();
    writer
        .section(alice.as_bytes())
        .unwrap()
        .try_extend(stream)
        .await
        .unwrap();
    let mut backup = writer.finish().unwrap();

    // Locate `b"account-alice"` inside the CBOR section heading and flip 1 byte (`'c' -> 'b'`).
    let needle = b"account-alice";
    let heading_pos = backup
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("section heading bytes must appear in chunk");
    backup[heading_pos + 11] = b'b'; // b"account-alice" -> b"account-alibe"

    // Normal restore rejects because the whole-prefix completion CRC mismatches.
    assert!(matches!(
        decode_chunk(&backup),
        Err(ChunkError::Completion(CompletionError::Checksum))
    ));

    // Partial recovery (`salvage_chunk`) MUST NOT silently present intact `ImportBlock::Event`s
    // attributed to the corrupted stream id `b"account-alibe"`!
    if let Ok(salvaged) = salvage_chunk(&backup) {
        let sections = salvaged.into_sections_for_partial_recovery();
        let has_unflagged_reattribution = sections.iter().any(|sec| {
            sec.origin.as_ref() == b"account-alibe"
                && sec
                    .blocks
                    .iter()
                    .any(|blk| matches!(blk, ImportBlock::Event(_)))
        });

        let dst = InMemoryStore::new();
        let import_res = dst
            .import(&sections, StreamKey::from_slice, Atomicity::PerStream)
            .await;
        let wrong_stream_events: usize = dst
            .read_stream(&StreamKey::from_slice(b"account-alibe"), Version::INITIAL)
            .await
            .unwrap()
            .count()
            .await;

        assert!(
            !has_unflagged_reattribution && wrong_stream_events == 0,
            "1-byte flip in section heading silently reattributed {wrong_stream_events} intact \
             Alice events onto wrong stream `account-alibe` (import_res={import_res:?})"
        );
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 4. LOOP 2 RE-ATTACK & MUTANT CLOSER — `Unconfirmed`, `SagaRepository`,
//    `Snapshotting`, `cbor` Heading CRCs, and `table` Clock/Condition Helpers
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, PartialEq, Eq)]
enum MultiStepSagaEvent {
    StepOneRecorded(u32),
    StepTwoRecorded(u32),
}

impl Message for MultiStepSagaEvent {}

impl DomainEvent for MultiStepSagaEvent {
    fn name(&self) -> &'static str {
        match self {
            Self::StepOneRecorded(_) => "StepOneRecorded",
            Self::StepTwoRecorded(_) => "StepTwoRecorded",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MultiStepIntent {
    NotifyOne(u32),
    NotifyTwo(u32),
}

impl Message for MultiStepIntent {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MultiStepSagaState {
    seen_one: Option<u32>,
    seen_two: Option<u32>,
}

impl AggregateState for MultiStepSagaState {
    type Event = MultiStepSagaEvent;

    fn initial() -> Self {
        Self {
            seen_one: None,
            seen_two: None,
        }
    }

    fn apply(mut self, event: &MultiStepSagaEvent) -> Self {
        match *event {
            MultiStepSagaEvent::StepOneRecorded(v) => self.seen_one = Some(v),
            MultiStepSagaEvent::StepTwoRecorded(v) => self.seen_two = Some(v),
        }
        self
    }
}

#[derive(Debug)]
struct DualEmitTrigger {
    a: u32,
    b: u32,
}

impl Message for DualEmitTrigger {}

impl DomainEvent for DualEmitTrigger {
    fn name(&self) -> &'static str {
        "DualEmitTrigger"
    }
}

#[derive(Debug)]
struct StepOneTrigger(u32);

impl Message for StepOneTrigger {}

impl DomainEvent for StepOneTrigger {
    fn name(&self) -> &'static str {
        "StepOneTrigger"
    }
}

#[derive(Debug)]
struct StepTwoTrigger(u32);

impl Message for StepTwoTrigger {}

impl DomainEvent for StepTwoTrigger {
    fn name(&self) -> &'static str {
        "StepTwoTrigger"
    }
}

#[derive(Debug)]
struct SequentialStepTrigger {
    slot: u8,
    val: u32,
}

impl Message for SequentialStepTrigger {}

impl DomainEvent for SequentialStepTrigger {
    fn name(&self) -> &'static str {
        "SequentialStepTrigger"
    }
}

struct MultiStepSaga;

impl Aggregate for MultiStepSaga {
    type State = MultiStepSagaState;
    type Error = TrapSagaDomainError;
    type Id = TrapSagaId;
}

impl Saga for MultiStepSaga {
    type CorrelationKey = u64;
    type Command = MultiStepIntent;

    fn intent_for(event: &MultiStepSagaEvent) -> Option<MultiStepIntent> {
        match *event {
            MultiStepSagaEvent::StepOneRecorded(v) => Some(MultiStepIntent::NotifyOne(v)),
            MultiStepSagaEvent::StepTwoRecorded(v) => Some(MultiStepIntent::NotifyTwo(v)),
        }
    }
}

impl React<DualEmitTrigger, 1> for MultiStepSaga {
    fn correlate(_event: &DualEmitTrigger) -> Option<u64> {
        Some(1)
    }

    fn react(
        state: &MultiStepSagaState,
        event: &DualEmitTrigger,
    ) -> Result<Option<Events<MultiStepSagaEvent, 1>>, TrapSagaDomainError> {
        if state.seen_one.is_some() || state.seen_two.is_some() {
            return Ok(None);
        }
        let mut events = Events::new(MultiStepSagaEvent::StepOneRecorded(event.a));
        events.add(MultiStepSagaEvent::StepTwoRecorded(event.b));
        Ok(Some(events))
    }
}

impl React<StepOneTrigger> for MultiStepSaga {
    fn correlate(_event: &StepOneTrigger) -> Option<u64> {
        Some(1)
    }

    fn react(
        state: &MultiStepSagaState,
        event: &StepOneTrigger,
    ) -> Result<Option<Events<MultiStepSagaEvent>>, TrapSagaDomainError> {
        if state.seen_one.is_some() {
            return Ok(None);
        }
        Ok(Some(Events::new(MultiStepSagaEvent::StepOneRecorded(
            event.0,
        ))))
    }
}

impl React<StepTwoTrigger> for MultiStepSaga {
    fn correlate(_event: &StepTwoTrigger) -> Option<u64> {
        Some(1)
    }

    fn react(
        state: &MultiStepSagaState,
        event: &StepTwoTrigger,
    ) -> Result<Option<Events<MultiStepSagaEvent>>, TrapSagaDomainError> {
        if state.seen_two.is_some() {
            return Ok(None);
        }
        Ok(Some(Events::new(MultiStepSagaEvent::StepTwoRecorded(
            event.0,
        ))))
    }
}

impl React<SequentialStepTrigger> for MultiStepSaga {
    fn correlate(_event: &SequentialStepTrigger) -> Option<u64> {
        Some(1)
    }

    fn react(
        state: &MultiStepSagaState,
        event: &SequentialStepTrigger,
    ) -> Result<Option<Events<MultiStepSagaEvent>>, TrapSagaDomainError> {
        match event.slot {
            1 if state.seen_one.is_none() => Ok(Some(Events::new(
                MultiStepSagaEvent::StepOneRecorded(event.val),
            ))),
            2 if state.seen_two.is_none() => Ok(Some(Events::new(
                MultiStepSagaEvent::StepTwoRecorded(event.val),
            ))),
            _ => Ok(None),
        }
    }
}

struct MultiStepCodec;

impl Encode<MultiStepSagaEvent> for MultiStepCodec {
    type Error = Infallible;

    fn encode(&self, event: &MultiStepSagaEvent) -> Result<Bytes, Self::Error> {
        let (tag, raw) = match *event {
            MultiStepSagaEvent::StepOneRecorded(v) => (1_u8, v),
            MultiStepSagaEvent::StepTwoRecorded(v) => (2_u8, v),
        };
        let b = raw.to_le_bytes();
        Ok(Bytes::copy_from_slice(&[tag, b[0], b[1], b[2], b[3]]))
    }
}

impl Decode<MultiStepSagaEvent> for MultiStepCodec {
    type Output<'a> = MultiStepSagaEvent;
    type Error = BadTrapSagaPayload;

    fn decode<'a>(&'a self, env: &'a PersistedEnvelope) -> Result<MultiStepSagaEvent, Self::Error> {
        let &[tag, b0, b1, b2, b3] = env.payload() else {
            return Err(BadTrapSagaPayload);
        };
        let val = u32::from_le_bytes([b0, b1, b2, b3]);
        match tag {
            1 => Ok(MultiStepSagaEvent::StepOneRecorded(val)),
            2 => Ok(MultiStepSagaEvent::StepTwoRecorded(val)),
            _ => Err(BadTrapSagaPayload),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AppendFaultMode {
    Normal,
    HangAfterCommit,
    FailUncertainBeforeWrite,
    FailUncertainAfterCommit,
    FailNotAppliedBeforeWrite,
}

#[derive(Debug, thiserror::Error)]
enum ProgrammableStoreError {
    #[error("transient pool timeout before write")]
    TransientNotApplied,
    #[error("commit outcome unknown")]
    UnknownOutcome,
    #[error(transparent)]
    Inner(#[from] InMemoryStoreError),
}

impl StoreError for ProgrammableStoreError {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::TransientNotApplied => ErrorProvenance::NotApplied,
            Self::UnknownOutcome => ErrorProvenance::Store,
            Self::Inner(inner) => inner.provenance(),
        }
    }
}

#[derive(Clone)]
struct ProgrammableSagaStore {
    raw: Arc<InMemoryStore>,
    mode: Arc<parking_lot::Mutex<AppendFaultMode>>,
    read_cap: Arc<parking_lot::Mutex<Option<usize>>>,
    committed_notify: Arc<tokio::sync::Notify>,
}

impl ProgrammableSagaStore {
    fn new(raw: Arc<InMemoryStore>) -> Self {
        Self {
            raw,
            mode: Arc::new(parking_lot::Mutex::new(AppendFaultMode::Normal)),
            read_cap: Arc::new(parking_lot::Mutex::new(None)),
            committed_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn set_next_mode(&self, next: AppendFaultMode) {
        *self.mode.lock() = next;
    }

    fn set_read_cap(&self, cap: Option<usize>) {
        *self.read_cap.lock() = cap;
    }
}

impl RawEventStore for ProgrammableSagaStore {
    type Error = ProgrammableStoreError;
    type Stream = futures::stream::Iter<
        std::vec::IntoIter<Result<PersistedEnvelope, ProgrammableStoreError>>,
    >;
    type AllPosition = InMemoryAllPos;
    type AllStream = futures::stream::Iter<
        std::vec::IntoIter<
            Result<(InMemoryAllPos, StreamKey, PersistedEnvelope), ProgrammableStoreError>,
        >,
    >;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        let current_mode = {
            let mut guard = self.mode.lock();
            let taken = *guard;
            *guard = AppendFaultMode::Normal;
            taken
        };

        match current_mode {
            AppendFaultMode::FailUncertainBeforeWrite => {
                return Err(AppendError::Store(ProgrammableStoreError::UnknownOutcome));
            }
            AppendFaultMode::FailNotAppliedBeforeWrite => {
                return Err(AppendError::NotApplied(
                    ProgrammableStoreError::TransientNotApplied,
                ));
            }
            AppendFaultMode::Normal
            | AppendFaultMode::HangAfterCommit
            | AppendFaultMode::FailUncertainAfterCommit => {}
        }

        let pos = self
            .raw
            .append(id, expected_version, envelopes)
            .await
            .map_err(|err| match err {
                AppendError::Conflict {
                    stream_id,
                    expected,
                    actual,
                } => AppendError::Conflict {
                    stream_id,
                    expected,
                    actual,
                },
                AppendError::NotApplied(inner) => {
                    AppendError::NotApplied(ProgrammableStoreError::Inner(inner))
                }
                AppendError::Store(inner) => {
                    AppendError::Store(ProgrammableStoreError::Inner(inner))
                }
                _ => AppendError::Store(ProgrammableStoreError::UnknownOutcome),
            })?;

        match current_mode {
            AppendFaultMode::FailUncertainAfterCommit => {
                Err(AppendError::Store(ProgrammableStoreError::UnknownOutcome))
            }
            AppendFaultMode::HangAfterCommit => {
                self.committed_notify.notify_waiters();
                core::future::pending::<()>().await;
                Ok(pos)
            }
            AppendFaultMode::Normal
            | AppendFaultMode::FailUncertainBeforeWrite
            | AppendFaultMode::FailNotAppliedBeforeWrite => Ok(pos),
        }
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let inner = self
            .raw
            .read_stream(id, from)
            .await
            .map_err(ProgrammableStoreError::Inner)?;
        let mut items: Vec<PersistedEnvelope> = inner
            .try_collect()
            .await
            .map_err(ProgrammableStoreError::Inner)?;
        let maybe_cap = *self.read_cap.lock();
        if let Some(cap) = maybe_cap {
            items.truncate(cap);
        }
        let mapped: Vec<Result<PersistedEnvelope, ProgrammableStoreError>> =
            items.into_iter().map(Ok).collect();
        Ok(futures::stream::iter(mapped))
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let inner = self
            .raw
            .read_all(from)
            .await
            .map_err(ProgrammableStoreError::Inner)?;
        let items: Vec<(InMemoryAllPos, StreamKey, PersistedEnvelope)> = inner
            .try_collect()
            .await
            .map_err(ProgrammableStoreError::Inner)?;
        let mapped: Vec<
            Result<(InMemoryAllPos, StreamKey, PersistedEnvelope), ProgrammableStoreError>,
        > = items.into_iter().map(Ok).collect();
        Ok(futures::stream::iter(mapped))
    }
}

struct FixedMetaProvider(&'static [u8]);

impl<E> mnesis_store::MetadataProvider<E> for FixedMetaProvider {
    fn metadata(
        &self,
        _version: Version,
        _event: &E,
        _payload: &Payload,
    ) -> Option<mnesis_store::value::Metadata> {
        Some(mnesis_store::value::Metadata::from_bytes(Bytes::from_static(self.0)).unwrap())
    }
}

/// LOOP 2 ATTACK 3.1:
/// Cancelled future mid-save (`Drop` of `Watched` across suspension after physical 2-event commit)
/// recovers BOTH version-pinned intents (`v1` and `v2`, `position: None`) on redelivery, and
/// forgets the attempt so a 3rd redelivery returns `Reaction::Ignored`!
#[tokio::test]
async fn loop2_saga_cancelled_future_mid_save_drops_watched_and_recovers_multi_event_intents_once()
{
    let raw = Arc::new(InMemoryStore::new());
    let fault_store = ProgrammableSagaStore::new(Arc::clone(&raw));
    let repo = Store::new(fault_store.clone())
        .repository::<MultiStepSaga>()
        .codec(MultiStepCodec)
        .build();
    let saga_id = TrapSagaId::new(101);
    let trigger = DualEmitTrigger { a: 11, b: 22 };

    fault_store.set_next_mode(AppendFaultMode::HangAfterCommit);
    let notified = fault_store.committed_notify.notified();
    {
        let dispatch_fut = repo.dispatch(saga_id.clone(), &trigger);
        tokio::pin!(dispatch_fut);
        tokio::select! {
            _ = &mut dispatch_fut => panic!("hang mode must never resolve"),
            () = notified => {}
        }
        // `dispatch_fut` drops here -> `Drop for Watched` records the 2-event `Attempt`!
    }

    // Stream physically holds v1 and v2, yet caller received nothing before cancellation.
    let loaded = repo.load(saga_id.clone()).await.unwrap();
    assert_eq!(loaded.version(), Version::new(2));

    // Redelivery 1 recovers both intents with `position: None`!
    let recovered = repo.dispatch(saga_id.clone(), &trigger).await.unwrap();
    match recovered {
        Reaction::Reacted {
            version,
            position,
            intents,
        } => {
            assert_eq!(version, Version::new(2).unwrap());
            assert_eq!(position, None);
            let list: Vec<_> = intents
                .into_iter()
                .map(|p| (p.source_version(), p.into_intent()))
                .collect();
            assert_eq!(
                list,
                vec![
                    (Version::INITIAL, MultiStepIntent::NotifyOne(11)),
                    (Version::new(2).unwrap(), MultiStepIntent::NotifyTwo(22)),
                ]
            );
        }
        Reaction::Ignored => panic!("cancelled committed save must recover its 2 intents"),
    }

    // Redelivery 2 MUST return `Reaction::Ignored` (proving `Unconfirmed::forget` cleaned up).
    let third = repo.dispatch(saga_id, &trigger).await.unwrap();
    assert!(matches!(third, Reaction::Ignored));
}

/// LOOP 2 ATTACK 3.2:
/// 1) Uncertain save that did NOT land (`FailUncertainBeforeWrite`): redelivery executes a fresh
///    save (`position: Some(_)`) and `Watched::committed` purges the earlier unlanded attempt at
///    `first_version == 1` so a subsequent no-op delivery returns `Reaction::Ignored` (kills
///    `Watched::committed` `< -> <=` / `< -> ==` / `()` mutants!).
/// 2) Proven `AppendError::NotApplied` (`FailNotAppliedBeforeWrite`): `Watched::not_applied`
///    discards the attempt so even if another writer subsequently commits the identical `v1`
///    event, redelivery to `repo` returns `Reaction::Ignored` rather than falsely claiming
///    `Reaction::Reacted` (kills `Watched::not_applied -> ()` and `save_events` `!matches!`!).
#[tokio::test]
async fn loop2_saga_unlanded_uncertain_save_and_proven_not_applied_never_falsely_recover_or_leak() {
    let raw = Arc::new(InMemoryStore::new());
    let fault_store = ProgrammableSagaStore::new(Arc::clone(&raw));
    let repo = Store::new(fault_store.clone())
        .repository::<MultiStepSaga>()
        .codec(MultiStepCodec)
        .build();

    // Part 1: Uncertain pre-write failure -> fresh commit purges unlanded attempt.
    let id_unlanded = TrapSagaId::new(202);
    let trig = StepOneTrigger(77);
    fault_store.set_next_mode(AppendFaultMode::FailUncertainBeforeWrite);
    let first_err = repo.dispatch(id_unlanded.clone(), &trig).await;
    assert!(matches!(
        first_err,
        Err(SagaError::Store(RepositoryError::Adapter(
            ProgrammableStoreError::UnknownOutcome
        )))
    ));
    assert_eq!(
        repo.load(id_unlanded.clone()).await.unwrap().version(),
        None
    );

    // Redelivery 1 performs a fresh save (`position: Some(_)`).
    let fresh_commit = repo.dispatch(id_unlanded.clone(), &trig).await.unwrap();
    match fresh_commit {
        Reaction::Reacted {
            version,
            position,
            intents,
        } => {
            assert_eq!(version, Version::INITIAL);
            assert!(position.is_some(), "fresh commit must carry Some(position)");
            assert_eq!(intents.len(), 1);
        }
        Reaction::Ignored => panic!("unlanded attempt must re-run react and commit"),
    }

    // Redelivery 2 MUST be `Ignored` — if `Watched::committed` failed to purge `first_version == 1`,
    // this would falsely emit `Reaction::Reacted` a second time!
    let after_fresh = repo.dispatch(id_unlanded, &trig).await.unwrap();
    assert!(matches!(after_fresh, Reaction::Ignored));

    // Part 2: Proven `NotApplied` never records in `Unconfirmed`.
    let id_not_applied = TrapSagaId::new(203);
    fault_store.set_next_mode(AppendFaultMode::FailNotAppliedBeforeWrite);
    let na_err = repo.dispatch(id_not_applied.clone(), &trig).await;
    assert!(matches!(
        na_err,
        Err(SagaError::Store(RepositoryError::Adapter(
            ProgrammableStoreError::TransientNotApplied
        )))
    ));

    // Another repository instance writes the exact same event at v1.
    let peer_repo = Store::new(Arc::clone(&raw))
        .repository::<MultiStepSaga>()
        .codec(MultiStepCodec)
        .build();
    let peer_res = peer_repo
        .dispatch(id_not_applied.clone(), &trig)
        .await
        .unwrap();
    assert!(matches!(peer_res, Reaction::Reacted { .. }));

    // `repo` had a proven `NotApplied` error, so it MUST NOT claim recovery of `peer_repo`'s write!
    let redeliver_after_na = repo.dispatch(id_not_applied, &trig).await.unwrap();
    assert!(matches!(redeliver_after_na, Reaction::Ignored));
}

/// LOOP 2 ATTACK 3.3:
/// 1) `Evidence::Superseded` across EVERY individual envelope field (`event_type`,
///    `schema_version`, `metadata`, `payload`) plus positive `metadata` match recovery — kills
///    every `== -> !=` and `&& -> ||` mutant in `Attempt::evidence`!
/// 2) `Evidence::Pending` partial stream read (`stored.len() == 1 < attempt.len() == 2`) during
///    `recover_reaction` retains the unconfirmed attempt without forgetting it, then recovers both
///    intents once the 2nd event becomes visible — kills every `<` mutant in `Attempt::evidence`!
#[tokio::test]
async fn loop2_saga_superseded_across_every_envelope_field_and_pending_partial_visibility_transitions()
 {
    // 1. Positive metadata-bearing uncertain-committed recovery.
    {
        let raw = Arc::new(InMemoryStore::new());
        let fault_store = ProgrammableSagaStore::new(Arc::clone(&raw));
        let repo = Store::new(fault_store.clone())
            .repository::<MultiStepSaga>()
            .codec(MultiStepCodec)
            .metadata(FixedMetaProvider(b"meta-alpha"))
            .build();
        let id = TrapSagaId::new(300);
        let trig = StepOneTrigger(55);

        fault_store.set_next_mode(AppendFaultMode::FailUncertainAfterCommit);
        assert!(repo.dispatch(id.clone(), &trig).await.is_err());

        let recovered = repo.dispatch(id, &trig).await.unwrap();
        assert!(matches!(
            recovered,
            Reaction::Reacted { position: None, .. }
        ));
    }

    // 2. Four single-field mismatches (`event_type`, `schema_version`, `metadata`, `payload`):
    //    each differs in ONLY ONE field from `StepOneRecorded(55)` (`tag=1, 55_u32`, `schema=1`,
    //    `metadata=b"meta-alpha"`), and all 4 MUST classify as `Evidence::Superseded` (`Ignored`)!
    let exact_payload = MultiStepCodec
        .encode(&MultiStepSagaEvent::StepOneRecorded(55))
        .unwrap();
    let alt_payload = MultiStepCodec
        .encode(&MultiStepSagaEvent::StepOneRecorded(99))
        .unwrap();

    for mismatch_case in 0_u8..4_u8 {
        let raw = Arc::new(InMemoryStore::new());
        let fault_store = ProgrammableSagaStore::new(Arc::clone(&raw));
        let repo = Store::new(fault_store.clone())
            .repository::<MultiStepSaga>()
            .codec(MultiStepCodec)
            .metadata(FixedMetaProvider(b"meta-alpha"))
            .build();
        let id = TrapSagaId::new(310 + u64::from(mismatch_case));
        let trig = StepOneTrigger(55);

        // Attempt 1 fails uncertainly BEFORE writing, recording Attempt(StepOneRecorded(55)).
        fault_store.set_next_mode(AppendFaultMode::FailUncertainBeforeWrite);
        assert!(repo.dispatch(id.clone(), &trig).await.is_err());

        // External writer commits v1 differing in ONLY ONE envelope attribute, while still
        // decoding to `StepOneRecorded(_)` so `react` sees `seen_one.is_some()` -> `Ok(None)`!
        let (ev_type, schema_ver, meta_bytes, payload_bytes) = match mismatch_case {
            0 => (
                "OtherEventType",
                SchemaVersion::INITIAL,
                b"meta-alpha".as_slice(),
                exact_payload.clone(),
            ),
            1 => (
                "StepOneRecorded",
                SchemaVersion::new(core::num::NonZeroU32::new(2).unwrap()),
                b"meta-alpha".as_slice(),
                exact_payload.clone(),
            ),
            2 => (
                "StepOneRecorded",
                SchemaVersion::INITIAL,
                b"meta-beta!".as_slice(),
                exact_payload.clone(),
            ),
            _ => (
                "StepOneRecorded",
                SchemaVersion::INITIAL,
                b"meta-alpha".as_slice(),
                alt_payload.clone(),
            ),
        };
        let env = pending_envelope(Version::INITIAL)
            .event_type(ev_type)
            .payload(payload_bytes)
            .schema_version(schema_ver)
            .metadata(Bytes::copy_from_slice(meta_bytes))
            .build()
            .unwrap();
        raw.append(
            &StreamKey::from_slice(id.as_ref()),
            None,
            PendingBatch::of(&env),
        )
        .await
        .unwrap();

        let outcome = repo.dispatch(id, &trig).await.unwrap();
        assert!(
            matches!(outcome, Reaction::Ignored),
            "mismatch_case={mismatch_case} falsely recovered superseded envelope as Committed!"
        );
    }

    // 3. `Evidence::Pending` partial visibility (`1` of `2` events visible in `recover_reaction`
    //    while `root` already stands at `Version(2)`): keeps attempt alive until both are visible!
    let raw = Arc::new(InMemoryStore::new());
    let fault_store = ProgrammableSagaStore::new(Arc::clone(&raw));
    let repo = Store::new(fault_store.clone())
        .repository::<MultiStepSaga>()
        .codec(MultiStepCodec)
        .build();
    let id_pending = TrapSagaId::new(350);
    let dual_trig = DualEmitTrigger { a: 7, b: 8 };

    fault_store.set_next_mode(AppendFaultMode::FailUncertainAfterCommit);
    assert!(repo.dispatch(id_pending.clone(), &dual_trig).await.is_err());

    let mut loaded_root = repo.load(id_pending).await.unwrap();
    assert_eq!(loaded_root.version(), Version::new(2));

    // Cap `read_stream` to 1 event (`stored.len() = 1 < attempt.len() = 2` -> `Evidence::Pending`)!
    fault_store.set_read_cap(Some(1));
    let while_pending = repo
        .react_and_save(&mut loaded_root, &dual_trig)
        .await
        .unwrap();
    assert!(matches!(while_pending, Reaction::Ignored));

    // Uncap `read_stream`: attempt was NOT forgotten during `Pending`, so both intents now recover!
    fault_store.set_read_cap(None);
    let after_visible = repo
        .react_and_save(&mut loaded_root, &dual_trig)
        .await
        .unwrap();
    match after_visible {
        Reaction::Reacted {
            version,
            position,
            intents,
        } => {
            assert_eq!(version, Version::new(2).unwrap());
            assert_eq!(position, None);
            assert_eq!(intents.len(), 2);
        }
        Reaction::Ignored => panic!("Pending attempt must remain recoverable once tail lands"),
    }
}

/// LOOP 2 ATTACK 3.4:
/// 1) `v1` (`StepOneTrigger`, uncertain-committed) followed by `v2` (`StepTwoTrigger`, confirmed)
///    preserves `v1` in `Unconfirmed` (`1 < 2` in `Watched::committed`), recovering `v1` on
///    `StepOneTrigger` redelivery!
/// 2) Two queued uncertain-committed reactions (`v1` and `v2`) for the SAME trigger type
///    (`SequentialStepTrigger`) on the same saga stream recover oldest-first (`v1` first, keeping
///    `v2` via `!Arc::ptr_eq`, then `v2`, then `Reaction::Ignored`)!
/// 3) `Snapshotting` decorator forwards BOTH `save_reaction` (persisting snapshots on trigger) and
///    `recover_reaction` (recovering uncertain-committed saga intents)!
#[cfg(feature = "snapshot")]
#[tokio::test]
async fn loop2_saga_multiple_sequential_uncertain_and_confirmed_reactions_plus_snapshotting_decorator()
 {
    use core::num::NonZeroU32;
    use mnesis_inmemory::InMemorySnapshotStore;
    use mnesis_store::Snapshotting;
    use mnesis_store::state::{EveryNEvents, Hydrated, SnapshotStore};

    // Part 1: `v1` uncertain-committed + `v2` confirmed keeps `v1` recoverable (`1 < 2`).
    let raw = Arc::new(InMemoryStore::new());
    let fault_store = ProgrammableSagaStore::new(Arc::clone(&raw));
    let repo = Store::new(fault_store.clone())
        .repository::<MultiStepSaga>()
        .codec(MultiStepCodec)
        .build();
    let id1 = TrapSagaId::new(401);

    fault_store.set_next_mode(AppendFaultMode::FailUncertainAfterCommit);
    assert!(
        repo.dispatch(id1.clone(), &StepOneTrigger(10))
            .await
            .is_err()
    );

    // `StepTwoTrigger(20)` commits cleanly at v2 -> `Watched::committed` runs with `first_version = 2`.
    let v2_ok = repo
        .dispatch(id1.clone(), &StepTwoTrigger(20))
        .await
        .unwrap();
    assert!(matches!(
        v2_ok,
        Reaction::Reacted {
            position: Some(_),
            ..
        }
    ));

    // Redelivering `StepOneTrigger(10)` MUST still recover v1's intent!
    let v1_rec = repo
        .dispatch(id1.clone(), &StepOneTrigger(10))
        .await
        .unwrap();
    match v1_rec {
        Reaction::Reacted {
            version,
            position,
            intents,
        } => {
            assert_eq!(version, Version::INITIAL);
            assert_eq!(position, None);
            let only: Vec<_> = intents
                .into_iter()
                .map(mnesis_store::ProjectedIntent::into_intent)
                .collect();
            assert_eq!(only, vec![MultiStepIntent::NotifyOne(10)]);
        }
        Reaction::Ignored => panic!("confirmed v2 save clobbered unconfirmed v1 attempt!"),
    }

    // Part 2: Two unconfirmed attempts (`v1` and `v2`) of the SAME trigger type on one stream.
    let id2 = TrapSagaId::new(402);
    fault_store.set_next_mode(AppendFaultMode::FailUncertainAfterCommit);
    assert!(
        repo.dispatch(id2.clone(), &SequentialStepTrigger { slot: 1, val: 111 })
            .await
            .is_err()
    );
    fault_store.set_next_mode(AppendFaultMode::FailUncertainAfterCommit);
    assert!(
        repo.dispatch(id2.clone(), &SequentialStepTrigger { slot: 2, val: 222 })
            .await
            .is_err()
    );

    // Both `seen_one` and `seen_two` are now `Some`, so `react` returns `Ok(None)` and recovers
    // oldest-first: first `v1` (`NotifyOne(111)`), then `v2` (`NotifyTwo(222)`), then `Ignored`!
    let noop_trig = SequentialStepTrigger { slot: 1, val: 111 };
    let rec_first = repo.dispatch(id2.clone(), &noop_trig).await.unwrap();
    match rec_first {
        Reaction::Reacted {
            version, intents, ..
        } => {
            assert_eq!(version, Version::INITIAL);
            let items: Vec<_> = intents
                .into_iter()
                .map(mnesis_store::ProjectedIntent::into_intent)
                .collect();
            assert_eq!(items, vec![MultiStepIntent::NotifyOne(111)]);
        }
        Reaction::Ignored => panic!("first queued attempt must recover"),
    }

    let rec_second = repo.dispatch(id2.clone(), &noop_trig).await.unwrap();
    match rec_second {
        Reaction::Reacted {
            version, intents, ..
        } => {
            assert_eq!(version, Version::new(2).unwrap());
            let items: Vec<_> = intents
                .into_iter()
                .map(mnesis_store::ProjectedIntent::into_intent)
                .collect();
            assert_eq!(items, vec![MultiStepIntent::NotifyTwo(222)]);
        }
        Reaction::Ignored => {
            panic!("forgetting v1 deleted v2 (check !Arc::ptr_eq in Unconfirmed::forget)")
        }
    }

    assert!(matches!(
        repo.dispatch(id2, &noop_trig).await.unwrap(),
        Reaction::Ignored
    ));

    // Part 3: `Snapshotting` decorator forwards `save_reaction` (writing snapshot) AND `recover_reaction`!
    let schema_v1 = NonZeroU32::MIN;
    let snapshots = InMemorySnapshotStore::<MultiStepSagaState, Version>::new();
    let snap_saga_repo = Snapshotting::new(
        Store::new(fault_store.clone())
            .repository::<MultiStepSaga>()
            .codec(MultiStepCodec)
            .build(),
        &snapshots,
        EveryNEvents(NonZeroU64::MIN),
        schema_v1,
        false,
    );
    let id_snap = TrapSagaId::new(403);

    // Confirmed reaction through `Snapshotting` persists events AND triggers snapshot commit!
    let ok_snap = snap_saga_repo
        .dispatch(id_snap.clone(), &StepOneTrigger(301))
        .await
        .unwrap();
    assert!(matches!(
        ok_snap,
        Reaction::Reacted {
            position: Some(_),
            ..
        }
    ));
    assert!(matches!(
        snapshots.hydrate(&id_snap, schema_v1).await.unwrap(),
        Hydrated::Found {
            position: Version::INITIAL,
            state: MultiStepSagaState {
                seen_one: Some(301),
                seen_two: None,
            },
        }
    ));

    // Uncertain-committed reaction at v2 through `Snapshotting` recovers via `Snapshotting::recover_reaction`!
    fault_store.set_next_mode(AppendFaultMode::FailUncertainAfterCommit);
    assert!(
        snap_saga_repo
            .dispatch(id_snap.clone(), &StepTwoTrigger(302))
            .await
            .is_err()
    );
    let rec_via_snap = snap_saga_repo
        .dispatch(id_snap, &StepTwoTrigger(302))
        .await
        .unwrap();
    match rec_via_snap {
        Reaction::Reacted {
            version,
            position,
            intents,
        } => {
            assert_eq!(version, Version::new(2).unwrap());
            assert_eq!(position, None);
            let items: Vec<_> = intents
                .into_iter()
                .map(mnesis_store::ProjectedIntent::into_intent)
                .collect();
            assert_eq!(items, vec![MultiStepIntent::NotifyTwo(302)]);
        }
        Reaction::Ignored => panic!("Snapshotting failed to forward recover_reaction!"),
    }
}

/// LOOP 2 ATTACK 4.1:
/// `Snapshotting::load` boundary & stale-overwrite verification:
/// 1) `snapshot_version == 1` (`Version::INITIAL`) with stream events `1..=4` folds ONLY tail
///    `2..=4` without double-applying `v1`!
/// 2) `snapshot_version == 2 > actual_head == 1` falls back to replaying `v1` AND overwrites the
///    poisoned `v2` snapshot in `SnapshotStore` (even when `snapshot_on_read == false`!), so
///    appending a real `v2` later cannot resurrect the ghost `v2` snapshot!
#[cfg(all(feature = "snapshot", feature = "json"))]
#[tokio::test]
async fn loop2_snapshot_tail_boundaries_v1_and_ahead_of_head_overwrites_bad_snapshot() {
    use core::num::NonZeroU32;
    use mnesis_inmemory::InMemorySnapshotStore;
    use mnesis_store::Snapshotting;
    use mnesis_store::state::{EveryNEvents, Hydrated, SnapshotStore};
    use mnesis_test_domains::{Counter, CounterEvent, CounterState, TestId};

    let schema_v1 = NonZeroU32::MIN;
    let raw = InMemoryStore::new();
    let store = Store::new(raw);
    let plain_repo = store.repository::<Counter>().json().build();
    let one_inc = Events::<CounterEvent, 0>::new(CounterEvent::Incremented);

    // 1. Snapshot at `Version::INITIAL` (1) with distinguishable base value `100` + tail `2..=4`:
    //    must fold `2, 3, 4` (`+3` -> `103`), never double-folding `v1` (`104`) or skipping tail!
    let id_v1 = TestId::new("snap-at-v1-tail");
    let mut c1 = plain_repo.load(id_v1.clone()).await.unwrap();
    for _ in 0..4 {
        plain_repo.save(&mut c1, &one_inc).await.unwrap();
    }
    let snaps_v1 = InMemorySnapshotStore::<CounterState, Version>::new();
    snaps_v1
        .commit(
            &id_v1,
            schema_v1,
            Version::INITIAL,
            &CounterState { value: 100 },
        )
        .await
        .unwrap();
    let repo_v1 = Snapshotting::new(
        store.repository::<Counter>().json().build(),
        &snaps_v1,
        EveryNEvents(NonZeroU64::new(100).unwrap()),
        schema_v1,
        false,
    );
    let loaded_v1 = repo_v1.load(id_v1).await.unwrap();
    assert_eq!(loaded_v1.version(), Version::new(4));
    assert_eq!(loaded_v1.state().unwrap().value, 103);

    // 2. Snapshot at `Version(2)` (`value: 999`) when stream head is `Version(1)` (`value: 1`):
    //    `load` must replay `v1`, overwrite the bad snapshot with `Version(1) -> value: 1`, AND
    //    after `plain_repo` appends real `v2` (`value: 2`), a second `snap_repo.load` must yield `2`
    //    (not resurrect `999`)!
    let id_ahead = TestId::new("snap-v2-ahead-of-v1");
    let mut c_ahead = plain_repo.load(id_ahead.clone()).await.unwrap();
    plain_repo.save(&mut c_ahead, &one_inc).await.unwrap();

    let snaps_ahead = InMemorySnapshotStore::<CounterState, Version>::new();
    snaps_ahead
        .commit(
            &id_ahead,
            schema_v1,
            Version::new(2).unwrap(),
            &CounterState { value: 999 },
        )
        .await
        .unwrap();
    let snap_repo = Snapshotting::new(
        store.repository::<Counter>().json().build(),
        &snaps_ahead,
        EveryNEvents(NonZeroU64::new(100).unwrap()),
        schema_v1,
        false,
    );

    let first_load = snap_repo.load(id_ahead.clone()).await.unwrap();
    assert_eq!(first_load.version(), Some(Version::INITIAL));
    assert_eq!(first_load.state().unwrap().value, 1);
    assert_eq!(
        snaps_ahead.hydrate(&id_ahead, schema_v1).await.unwrap(),
        Hydrated::Found {
            position: Version::INITIAL,
            state: CounterState { value: 1 },
        }
    );

    // Advance stream externally to Version(2) without touching `snap_repo`.
    plain_repo.save(&mut c_ahead, &one_inc).await.unwrap();
    assert_eq!(c_ahead.version(), Version::new(2));

    let second_load = snap_repo.load(id_ahead).await.unwrap();
    assert_eq!(second_load.version(), Version::new(2));
    assert_eq!(
        second_load.state().unwrap().value,
        2,
        "stale future v2 snapshot was not overwritten and came back as a zombie once stream reached v2!"
    );
}

/// LOOP 2 ATTACK 4.2:
/// CBOR section-heading CRC32C edge cases under truncation (`CompletionError::Missing`), empty
/// sections, CRC-field bit flips, and legacy pre-0.9.0 `HeadingCheck::Absent` headings:
/// 1) Format-2 chunk truncated BEFORE completion tag (`CompletionError::Missing`) with 1 byte
///    flipped in section 0's `stream_id` marks ALL of section 0's blocks `ImportBlock::Corrupt`
///    and imports 0 events onto the wrong stream, while section 1 (`account-bob`) still recovers!
/// 2) Format-2 chunk truncated BEFORE completion tag with 0 blocks in section 0 and 1 byte flipped
///    in section 0's `stream_id` synthesizes `[ImportBlock::Corrupt]` (len 1).
/// 3) Format-2 chunk truncated BEFORE completion tag with 1 bit flipped in section 0's heading
///    CRC32C (while `stream_id` bytes are unchanged) withholds section 0 as `ImportBlock::Corrupt`.
/// 4) Legacy format-2 heading without field `1` (`{0: stream_id}`, `HeadingCheck::Absent`):
///    preserved when `CompletionError::Missing`, withheld as `ImportBlock::Corrupt` when
///    `CompletionError::Checksum`!
#[cfg(feature = "cbor")]
#[tokio::test]
async fn loop2_cbor_heading_crc_truncated_missing_completion_empty_section_and_legacy_absent_crc() {
    use futures::StreamExt as _;
    use mnesis_store::import::{Atomicity, EventImporter};
    use mnesis_store::{ChunkWriter, CompletionError, ImportBlock, salvage_chunk};

    let seed_store = InMemoryStore::new();
    for (sname, count) in [("alice", 2_u64), ("bob", 1), ("crc", 1), ("leg", 1)] {
        let skey = StreamKey::from_slice(sname.as_bytes());
        for ver in 1..=count {
            let p_env = pending_envelope(Version::new(ver).unwrap())
                .event_type("Credited")
                .payload(format!("{sname}-{ver}").into_bytes())
                .build()
                .unwrap();
            seed_store
                .append(&skey, Version::new(ver - 1), PendingBatch::of(&p_env))
                .await
                .unwrap();
        }
    }
    let alice_evs: Vec<PersistedEnvelope> = seed_store
        .read_stream(&StreamKey::from_slice(b"alice"), Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let bob_evs: Vec<PersistedEnvelope> = seed_store
        .read_stream(&StreamKey::from_slice(b"bob"), Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let crc_evs: Vec<PersistedEnvelope> = seed_store
        .read_stream(&StreamKey::from_slice(b"crc"), Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let leg_evs: Vec<PersistedEnvelope> = seed_store
        .read_stream(&StreamKey::from_slice(b"leg"), Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

    // 1. Truncated (`CompletionError::Missing`) 2-section format-2 chunk with tampered Alice heading!
    let mut writer = ChunkWriter::new(Vec::new(), Some(b"node-trunc")).unwrap();
    writer
        .section(b"account-alice")
        .unwrap()
        .block(&alice_evs[0])
        .unwrap()
        .block(&alice_evs[1])
        .unwrap();
    writer
        .section(b"account-bob")
        .unwrap()
        .block(&bob_evs[0])
        .unwrap();
    let mut truncated = writer.into_unfinished_sink();

    let alice_pos = truncated
        .windows(b"account-alice".len())
        .position(|w| w == b"account-alice")
        .unwrap();
    truncated[alice_pos + 11] = b'b'; // "account-alice" -> "account-alibe"

    let salvaged = salvage_chunk(&truncated).unwrap();
    assert!(matches!(
        salvaged.completion(),
        Err(CompletionError::Missing)
    ));
    let sections = salvaged.into_sections_for_partial_recovery();
    assert_eq!(sections.len(), 2);
    assert_eq!(sections[0].origin.as_ref(), b"account-alibe");
    assert_eq!(sections[0].blocks.len(), 2);
    assert!(
        sections[0]
            .blocks
            .iter()
            .all(|b| matches!(b, ImportBlock::Corrupt)),
        "tampered heading under CompletionError::Missing must mark all section blocks Corrupt"
    );
    assert_eq!(sections[1].origin.as_ref(), b"account-bob");
    assert!(matches!(sections[1].blocks[0], ImportBlock::Event(_)));

    let dst = InMemoryStore::new();
    let _ = dst
        .import(&sections, StreamKey::from_slice, Atomicity::PerStream)
        .await;
    let alibe_count = dst
        .read_stream(&StreamKey::from_slice(b"account-alibe"), Version::INITIAL)
        .await
        .unwrap()
        .count()
        .await;
    let bob_count = dst
        .read_stream(&StreamKey::from_slice(b"account-bob"), Version::INITIAL)
        .await
        .unwrap()
        .count()
        .await;
    assert_eq!(alibe_count, 0);
    assert_eq!(bob_count, 1);

    // 2. Empty section (0 blocks) with tampered heading under `CompletionError::Missing` -> 1 Corrupt block!
    let mut empty_sec_writer = ChunkWriter::new(Vec::new(), None).unwrap();
    empty_sec_writer.section(b"empty-stream").unwrap();
    let mut empty_trunc = empty_sec_writer.into_unfinished_sink();
    let empty_pos = empty_trunc
        .windows(b"empty-stream".len())
        .position(|w| w == b"empty-stream")
        .unwrap();
    empty_trunc[empty_pos] ^= 0x01;
    let empty_salvaged = salvage_chunk(&empty_trunc).unwrap();
    assert_eq!(empty_salvaged.sections().len(), 1);
    assert_eq!(empty_salvaged.sections()[0].blocks.len(), 1);
    assert!(matches!(
        empty_salvaged.sections()[0].blocks[0],
        ImportBlock::Corrupt
    ));

    // 3. Bit flip inside the heading's CRC32C u32 itself under `CompletionError::Missing` -> Corrupt!
    let mut crc_flip_writer = ChunkWriter::new(Vec::new(), None).unwrap();
    crc_flip_writer
        .section(b"crc-target")
        .unwrap()
        .block(&crc_evs[0])
        .unwrap();
    let mut crc_trunc = crc_flip_writer.into_unfinished_sink();
    let crc_bytes = crc32c::crc32c(b"crc-target").to_be_bytes();
    let crc_pos = crc_trunc
        .windows(crc_bytes.len())
        .position(|w| w == crc_bytes)
        .expect("4-byte big-endian CRC32C must appear in CBOR heading");
    crc_trunc[crc_pos + 3] ^= 0x01;
    let crc_salvaged = salvage_chunk(&crc_trunc).unwrap();
    assert!(matches!(
        crc_salvaged.sections()[0].blocks[0],
        ImportBlock::Corrupt
    ));

    // 4. Pre-0.9.0 format-2 chunk whose heading lacks key 1 (`{0: b"legacy-s"}`, `HeadingCheck::Absent`):
    //    capture a valid header + 1-block chunk, replace the 2-entry heading `{0: id, 1: crc}` with
    //    1-entry `{0: b"legacy-s"}`.
    let header_only = ChunkWriter::new(Vec::new(), None)
        .unwrap()
        .into_unfinished_sink();
    let mut one_blk_writer = ChunkWriter::new(Vec::new(), None).unwrap();
    one_blk_writer.section(b"x").unwrap();
    let after_heading_offset = one_blk_writer.into_unfinished_sink().len();

    let mut full_one = ChunkWriter::new(Vec::new(), None).unwrap();
    full_one.section(b"x").unwrap().block(&leg_evs[0]).unwrap();
    let raw_block_bytes = &full_one.into_unfinished_sink()[after_heading_offset..];

    // CBOR `{0: h'6c65676163792d73'}` = `a1 00 48 "legacy-s"`
    let legacy_heading = [&[0xa1_u8, 0x00, 0x48][..], b"legacy-s".as_slice()].concat();
    let legacy_prefix = [
        header_only.as_slice(),
        legacy_heading.as_slice(),
        raw_block_bytes,
    ]
    .concat();

    // 4a: Truncated (`CompletionError::Missing`) -> `undisputed == true` -> Event preserved!
    let leg_missing = salvage_chunk(&legacy_prefix).unwrap();
    assert!(matches!(
        leg_missing.completion(),
        Err(CompletionError::Missing)
    ));
    assert!(matches!(
        leg_missing.sections()[0].blocks[0],
        ImportBlock::Event(_)
    ));

    // 4b: Completion record present (`tag(60000) [1, 1, len, crc]`), then 1 byte flipped in `"legacy-s"`
    //     -> `CompletionError::Checksum` -> `undisputed == false` -> withheld as `ImportBlock::Corrupt`!
    let prefix_crc = crc32c::crc32c(&legacy_prefix);
    let prefix_len = u64::try_from(legacy_prefix.len()).unwrap();
    let mut with_comp = legacy_prefix;
    {
        let mut enc = minicbor::Encoder::new(&mut with_comp);
        enc.tag(minicbor::data::Tag::new(60_000))
            .unwrap()
            .array(4)
            .unwrap()
            .u64(1)
            .unwrap()
            .u64(1)
            .unwrap()
            .u64(prefix_len)
            .unwrap()
            .u32(prefix_crc)
            .unwrap();
    }
    let leg_pos = with_comp
        .windows(b"legacy-s".len())
        .position(|w| w == b"legacy-s")
        .unwrap();
    with_comp[leg_pos + 7] = b'z';
    let leg_tampered = salvage_chunk(&with_comp).unwrap();
    assert!(matches!(
        leg_tampered.completion(),
        Err(CompletionError::Checksum)
    ));
    assert!(matches!(
        leg_tampered.sections()[0].blocks[0],
        ImportBlock::Corrupt
    ));
}

/// Direct `mnesis-store::table` unit coverage inside `mnesis-store`'s own test target so
/// `cargo mutants -p mnesis-store` kills every diff mutant in `crates/store/src/table.rs`!
#[test]
fn loop2_table_clock_and_condition_helpers_kill_all_store_diff_mutants() {
    use mnesis_store::table::{
        ClockSource, EntryExpiry, EntryHead, ExpectedEntry, ExpiryTick, KeyCondition, KeyConflict,
        ManualClock, TableBatch, TableKey, TableMutation, TableRejection, check_all, check_all_at,
    };

    let tick_42 = ExpiryTick::from_raw(42);
    let from_tick: EntryExpiry = EntryExpiry::from(tick_42);
    assert_eq!(from_tick, EntryExpiry::AtTick(tick_42));
    assert_eq!(from_tick.resolve(ExpiryTick::from_raw(9_999)), Ok(tick_42));

    let after_10 = EntryExpiry::AfterMs(NonZeroU64::new(10).unwrap());
    assert_eq!(
        after_10.resolve(ExpiryTick::from_raw(32)),
        Ok(ExpiryTick::from_raw(42))
    );
    assert_eq!(
        EntryExpiry::AfterMs(NonZeroU64::new(2).unwrap())
            .resolve(ExpiryTick::from_raw(u64::MAX - 1)),
        Err(TableRejection::ExpiryOverflow {
            store_now: ExpiryTick::from_raw(u64::MAX - 1),
            ttl_ms: NonZeroU64::new(2).unwrap(),
        })
    );

    let clock = ManualClock::new(100);
    assert_eq!(clock.now_tick(), ExpiryTick::from_raw(100));
    assert_eq!(clock.advance_ms(25), ExpiryTick::from_raw(125));
    assert_eq!(clock.now_tick(), ExpiryTick::from_raw(125));
    clock.set_ms(7);
    assert_eq!(clock.now_tick(), ExpiryTick::from_raw(7));
    assert_eq!(clock.advance_ms(u64::MAX), ExpiryTick::from_raw(u64::MAX));

    let k1 = TableKey::try_from_slice(b"k1").unwrap();
    let k2 = TableKey::try_from_slice(b"k2").unwrap();
    let cond = KeyCondition {
        key: k1.clone(),
        expected: ExpectedEntry::AbsentOrStoreExpired,
    };
    let head_at_5 = Some(EntryHead {
        revision: NonZeroU64::MIN,
        expires_at: Some(ExpiryTick::from_raw(5)),
    });
    assert!(cond.check(head_at_5).is_err());
    assert_eq!(cond.check_at(head_at_5, ExpiryTick::from_raw(5)), Ok(()));
    assert!(cond.check_at(head_at_5, ExpiryTick::from_raw(4)).is_err());

    assert!(
        check_all(core::slice::from_ref(&cond), |_| Ok::<_, TableRejection>(
            head_at_5
        ))
        .is_err()
    );
    assert_eq!(
        check_all_at(
            core::slice::from_ref(&cond),
            ExpiryTick::from_raw(5),
            |_| Ok::<_, TableRejection>(head_at_5),
        ),
        Ok(())
    );
    assert!(
        check_all_at(
            core::slice::from_ref(&cond),
            ExpiryTick::from_raw(4),
            |_| Ok::<_, TableRejection>(head_at_5),
        )
        .is_err()
    );

    let mut builder = TableBatch::builder();
    builder
        .put(k1.clone(), Bytes::from_static(b"a"), Some(tick_42))
        .put_expiring(k2.clone(), Bytes::from_static(b"b"), after_10);
    let built = builder.build().unwrap();
    assert_eq!(
        built.mutations(),
        &[
            TableMutation::Put {
                key: k1.clone(),
                value: Bytes::from_static(b"a"),
                expiry: Some(EntryExpiry::AtTick(tick_42)),
            },
            TableMutation::Put {
                key: k2.clone(),
                value: Bytes::from_static(b"b"),
                expiry: Some(after_10),
            },
        ]
    );

    let c_first = KeyConflict {
        key: k1,
        expected: ExpectedEntry::Absent,
        actual: Some(NonZeroU64::MIN),
    };
    let c_second = KeyConflict {
        key: k2,
        expected: ExpectedEntry::Present,
        actual: None,
    };
    let rej = TableRejection::Conflict {
        first: c_first.clone(),
        rest: vec![c_second.clone()],
    };
    assert_eq!(
        rej.conflicts().collect::<Vec<_>>(),
        vec![&c_first, &c_second]
    );
    assert_eq!(TableRejection::RevisionOverflow.conflicts().count(), 0);
}
