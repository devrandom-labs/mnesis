//! Adversarial Rule-7 tests for `Projector::accepts`, `Projector for Arc<P>`,
//! and `Projection::record_skipped`.

#![cfg(feature = "projection")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "adversarial projection test assertions"
)]

extern crate alloc;

use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use core::num::{NonZeroU32, NonZeroU64};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::FutureExt;
use mnesis::{DomainEvent, Id, Message, Version, version};
use mnesis_inmemory::{InMemoryAllPos, InMemoryCheckpointStore};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointStore,
    CheckpointWrite,
};
use mnesis_store::decoded::Decoded;
use mnesis_store::projection::{Projection, ProjectionError, ProjectionStateError, Projector};
use mnesis_store::state::{AfterEventTypes, EveryNEvents, PersistTrigger};
use mnesis_store::{ErrorProvenance, StoreError, StreamKey};
use tokio::sync::Barrier;

// ── fixtures ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
struct FoldState {
    applied: u64,
    total: u64,
    per_stream: BTreeMap<Vec<u8>, u64>,
}

impl FoldState {
    const fn empty() -> Self {
        Self {
            applied: 0,
            total: 0,
            per_stream: BTreeMap::new(),
        }
    }
}

#[derive(Debug)]
enum LedgerEvent {
    Credited(u64),
    Debited(u64),
    IgnoredNote,
    Poison,
}

impl Message for LedgerEvent {}

impl DomainEvent for LedgerEvent {
    fn name(&self) -> &'static str {
        match self {
            Self::Credited(_) => "Credited",
            Self::Debited(_) => "Debited",
            Self::IgnoredNote => "IgnoredNote",
            Self::Poison => "Poison",
        }
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum LedgerFoldError {
    #[error("arithmetic overflow or underflow")]
    Arithmetic,
    #[error("deliberate poison failure")]
    Poisoned,
    #[error("missing origin stream attribution")]
    MissingStreamKey,
}

/// Projector using default `accepts` and default `apply_attributed`.
struct DefaultAcceptsProjector {
    apply_calls: AtomicUsize,
}

impl DefaultAcceptsProjector {
    const fn new() -> Self {
        Self {
            apply_calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.apply_calls.load(Ordering::SeqCst)
    }
}

impl Projector for DefaultAcceptsProjector {
    type Event = LedgerEvent;
    type State = FoldState;
    type Error = LedgerFoldError;

    fn initial(&self) -> FoldState {
        FoldState::empty()
    }

    fn apply(&self, mut state: FoldState, event: &LedgerEvent) -> Result<FoldState, Self::Error> {
        self.apply_calls.fetch_add(1, Ordering::SeqCst);
        state.applied = state
            .applied
            .checked_add(1)
            .ok_or(LedgerFoldError::Arithmetic)?;
        state.total = match event {
            LedgerEvent::Credited(amount) => state
                .total
                .checked_add(*amount)
                .ok_or(LedgerFoldError::Arithmetic)?,
            LedgerEvent::Debited(amount) => state
                .total
                .checked_sub(*amount)
                .ok_or(LedgerFoldError::Arithmetic)?,
            LedgerEvent::IgnoredNote => state.total,
            LedgerEvent::Poison => return Err(LedgerFoldError::Poisoned),
        };
        Ok(state)
    }
}

/// Deliberately NOT `Clone` (`AtomicUsize` is `!Clone`): proves `Arc<P>: Projector`
/// enables reload on checkpoint conflict without requiring `P: Clone`.
struct NonCloneFilteredProjector {
    stream_prefix: &'static [u8],
    initial_seed: u64,
    apply_calls: AtomicUsize,
    require_attribution: bool,
}

static_assertions::assert_not_impl_any!(NonCloneFilteredProjector: Clone);

impl NonCloneFilteredProjector {
    const fn new(
        stream_prefix: &'static [u8],
        initial_seed: u64,
        require_attribution: bool,
    ) -> Self {
        Self {
            stream_prefix,
            initial_seed,
            apply_calls: AtomicUsize::new(0),
            require_attribution,
        }
    }

    fn calls(&self) -> usize {
        self.apply_calls.load(Ordering::SeqCst)
    }
}

impl Projector for NonCloneFilteredProjector {
    type Event = LedgerEvent;
    type State = FoldState;
    type Error = LedgerFoldError;

    fn initial(&self) -> FoldState {
        FoldState {
            applied: 0,
            total: self.initial_seed,
            per_stream: BTreeMap::new(),
        }
    }

    fn apply(&self, mut state: FoldState, event: &LedgerEvent) -> Result<FoldState, Self::Error> {
        if self.require_attribution {
            return Err(LedgerFoldError::MissingStreamKey);
        }
        self.apply_calls.fetch_add(1, Ordering::SeqCst);
        state.applied = state
            .applied
            .checked_add(1)
            .ok_or(LedgerFoldError::Arithmetic)?;
        state.total = match event {
            LedgerEvent::Credited(amount) => state
                .total
                .checked_add(*amount)
                .ok_or(LedgerFoldError::Arithmetic)?,
            LedgerEvent::Debited(amount) => state
                .total
                .checked_sub(*amount)
                .ok_or(LedgerFoldError::Arithmetic)?,
            LedgerEvent::IgnoredNote => state.total,
            LedgerEvent::Poison => return Err(LedgerFoldError::Poisoned),
        };
        Ok(state)
    }

    fn apply_attributed(
        &self,
        mut state: FoldState,
        key: Option<&StreamKey>,
        event: &LedgerEvent,
    ) -> Result<FoldState, Self::Error> {
        let Some(origin) = key else {
            return self.apply(state, event);
        };
        self.apply_calls.fetch_add(1, Ordering::SeqCst);
        state.applied = state
            .applied
            .checked_add(1)
            .ok_or(LedgerFoldError::Arithmetic)?;
        let delta = match event {
            LedgerEvent::Credited(amount) => {
                state.total = state
                    .total
                    .checked_add(*amount)
                    .ok_or(LedgerFoldError::Arithmetic)?;
                *amount
            }
            LedgerEvent::Debited(amount) => {
                state.total = state
                    .total
                    .checked_sub(*amount)
                    .ok_or(LedgerFoldError::Arithmetic)?;
                0
            }
            LedgerEvent::IgnoredNote => 0,
            LedgerEvent::Poison => return Err(LedgerFoldError::Poisoned),
        };
        let bucket = state
            .per_stream
            .entry(origin.as_bytes().to_vec())
            .or_default();
        *bucket = bucket
            .checked_add(delta)
            .ok_or(LedgerFoldError::Arithmetic)?;
        Ok(state)
    }

    fn accepts(&self, stream: &StreamKey, event_type: &str) -> bool {
        stream.as_bytes().starts_with(self.stream_prefix)
            && matches!(event_type, "Credited" | "Debited")
    }
}

/// `$all` trigger that fires on every folded event.
struct AlwaysPersist;

impl PersistTrigger<InMemoryAllPos> for AlwaysPersist {
    fn should_persist(
        &self,
        _old_position: Option<InMemoryAllPos>,
        _new_position: InMemoryAllPos,
        _event_names: impl Iterator<Item: AsRef<str>>,
    ) -> bool {
        true
    }
}

const fn all_pos(raw: u64) -> InMemoryAllPos {
    InMemoryAllPos::new(raw).expect("nonzero $all position")
}

const fn decoded(event: LedgerEvent, ver: u64) -> Decoded<LedgerEvent> {
    Decoded {
        event,
        version: Version::new(ver).expect("nonzero stream version"),
        metadata: None,
    }
}

/// Checkpoint store wrapper that injects a deterministic commit failure when armed.
struct FailingCheckpointStore<'a, Pos> {
    backing: &'a InMemoryCheckpointStore<FoldState, Pos>,
    fail_commits: AtomicBool,
}

impl<'a, Pos> FailingCheckpointStore<'a, Pos> {
    const fn new(backing: &'a InMemoryCheckpointStore<FoldState, Pos>, fail: bool) -> Self {
        Self {
            backing,
            fail_commits: AtomicBool::new(fail),
        }
    }
}

/// A storage failure whose outcome the caller cannot know.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
struct InjectedError(#[from] std::io::Error);

impl StoreError for InjectedError {
    fn provenance(&self) -> ErrorProvenance {
        ErrorProvenance::Store
    }
}

impl<Pos> CheckpointStore<FoldState, Pos> for FailingCheckpointStore<'_, Pos>
where
    Pos: Copy + Ord + Send + Sync + 'static,
{
    type Error = InjectedError;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<FoldState, Pos>, Self::Error> {
        self.backing
            .hydrate_checkpoint(id, schema_version)
            .await
            .map_err(|never| match never {})
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, FoldState, Pos>,
    ) -> Result<NonZeroU64, CheckpointError<Self::Error>> {
        if self.fail_commits.load(Ordering::SeqCst) {
            return Err(CheckpointError::from_store(
                std::io::Error::other("injected checkpoint commit failure").into(),
            ));
        }
        self.backing
            .commit_checkpoint(id, write)
            .await
            .map_err(|err| match err {
                CheckpointError::Store(never) => match never {},
                CheckpointError::Rejected(rejection) => CheckpointError::Rejected(rejection),
                other => CheckpointError::Store(std::io::Error::other(other).into()),
            })
    }
}

// ── 1. Projector::accepts & Arc<P> delegation ───────────────────────────────

#[test]
fn projector_default_accepts_returns_true_for_all_streams_and_event_types() {
    let projector = DefaultAcceptsProjector::new();
    for raw_stream in [&b"ledger/a"[..], &b"saga/99"[..], &b"\x00\xffbinary"[..]] {
        let stream = StreamKey::from_slice(raw_stream);
        for event_type in ["Credited", "Debited", "UnknownEvent", ""] {
            assert!(
                projector.accepts(&stream, event_type),
                "default accepts must allow ({raw_stream:?}, {event_type:?})"
            );
        }
    }
    assert_eq!(projector.calls(), 0);
}

#[test]
fn projector_overridden_accepts_and_arc_delegation_forward_every_method() {
    let arc_projector = Arc::new(NonCloneFilteredProjector::new(b"ledger/", 7, false));

    let accepted_stream = StreamKey::from_slice(b"ledger/acct-1");
    let rejected_stream = StreamKey::from_slice(b"inventory/sku-1");

    // `accepts` filters by (stream, event_type) through `Arc<P>`.
    assert!(arc_projector.accepts(&accepted_stream, "Credited"));
    assert!(arc_projector.accepts(&accepted_stream, "Debited"));
    assert!(!arc_projector.accepts(&accepted_stream, "IgnoredNote"));
    assert!(!arc_projector.accepts(&rejected_stream, "Credited"));

    // `initial` forwards through `Arc<P>`.
    let start = arc_projector.initial();
    assert_eq!(start.total, 7);
    assert_eq!(start.applied, 0);

    // `apply` forwards through `Arc<P>`.
    let after_apply = arc_projector
        .apply(start, &LedgerEvent::Credited(13))
        .unwrap();
    assert_eq!(after_apply.total, 20);
    assert_eq!(after_apply.applied, 1);
    assert!(after_apply.per_stream.is_empty());

    // `apply_attributed` forwards `Some(&StreamKey)` through `Arc<P>`.
    let after_attributed = arc_projector
        .apply_attributed(
            after_apply,
            Some(&accepted_stream),
            &LedgerEvent::Credited(5),
        )
        .unwrap();
    assert_eq!(after_attributed.total, 25);
    assert_eq!(after_attributed.applied, 2);
    assert_eq!(
        after_attributed.per_stream.get(b"ledger/acct-1".as_slice()),
        Some(&5)
    );
    assert_eq!(arc_projector.calls(), 2);

    let after_debit = arc_projector
        .apply(after_attributed, &LedgerEvent::Debited(4))
        .unwrap();
    assert_eq!(after_debit.total, 21);
    let after_note = arc_projector
        .apply(after_debit, &LedgerEvent::IgnoredNote)
        .unwrap();
    assert_eq!(after_note.total, 21);
    assert_eq!(after_note.applied, 4);
}

#[tokio::test]
async fn arc_non_clone_projector_forwards_attributed_all_items_in_projection_stepper() {
    let store = InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new();
    let projector = Arc::new(NonCloneFilteredProjector::new(b"ledger/", 100, true));
    let id = StreamKey::from_slice(b"proj/ledger-summary");

    let mut projection = Projection::load(
        id.clone(),
        Arc::clone(&projector),
        AlwaysPersist,
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    assert_eq!(projection.state().unwrap().total, 100);

    let stream_a = StreamKey::from_slice(b"ledger/a");
    let stream_b = StreamKey::from_slice(b"other/b");

    // Simulate consumer `$all` loop using `accepts` + `record_skipped`.
    assert!(projector.accepts(&stream_a, "Credited"));
    projection
        .advance((
            all_pos(2),
            stream_a.clone(),
            decoded(LedgerEvent::Credited(40), 1),
        ))
        .await
        .unwrap();

    assert!(!projector.accepts(&stream_b, "Credited"));
    projection.record_skipped(all_pos(5)).unwrap();

    assert!(!projector.accepts(&stream_a, "IgnoredNote"));
    projection.record_skipped(all_pos(9)).unwrap();

    assert_eq!(projector.calls(), 1);
    assert_eq!(projection.checkpoint(), Some(all_pos(2)));
    assert_eq!(projection.observed(), Some(all_pos(9)));
    assert_eq!(
        projection
            .state()
            .unwrap()
            .per_stream
            .get(b"ledger/a".as_slice()),
        Some(&40)
    );

    // Per-stream item passes `None` key to `apply_attributed`, which delegates to
    // `apply` and surfaces `MissingStreamKey` because `require_attribution = true`.
    let per_stream_store = InMemoryCheckpointStore::<FoldState, Version>::new();
    let mut per_stream = Projection::load(
        StreamKey::from_slice(b"proj/per-stream"),
        Arc::clone(&projector),
        EveryNEvents(NonZeroU64::MIN),
        &per_stream_store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    let err = per_stream
        .advance(decoded(LedgerEvent::Credited(1), 1))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ProjectionError::Apply(LedgerFoldError::MissingStreamKey)
    ));
}

// ── 2. Sequence/Protocol + Lifecycle: advance → record_skipped → flush → reload ─

#[tokio::test]
async fn record_skipped_advances_observed_without_apply_and_flushes_new_watermark() {
    let store = InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new();
    let projector = Arc::new(DefaultAcceptsProjector::new());
    let id = StreamKey::from_slice(b"proj/skip-sequence");
    let origin = StreamKey::from_slice(b"acct/1");

    // `AlwaysPersist` commits pos 1 immediately on `advance`, leaving `checkpoint == Some(1)`.
    let mut projection = Projection::load(
        id.clone(),
        Arc::clone(&projector),
        AlwaysPersist,
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();

    projection
        .advance((
            all_pos(1),
            origin.clone(),
            decoded(LedgerEvent::Credited(50), 1),
        ))
        .await
        .unwrap();
    assert_eq!(projection.checkpoint(), Some(all_pos(1)));
    assert_eq!(projection.observed(), Some(all_pos(1)));
    assert_eq!(projector.calls(), 1);

    // Skipped positions move `observed` forward without calling `apply` or touching storage.
    projection.record_skipped(all_pos(2)).unwrap();
    assert_eq!(projection.observed(), Some(all_pos(2)));
    assert_eq!(projection.checkpoint(), Some(all_pos(1)));

    projection.record_skipped(all_pos(5)).unwrap();
    assert_eq!(projection.observed(), Some(all_pos(5)));
    assert_eq!(projection.checkpoint(), Some(all_pos(1)));
    assert_eq!(projector.calls(), 1);
    assert_eq!(projection.state().unwrap().total, 50);

    // `flush()` commits the unchanged folded state at the newer watermark `pos 5`.
    projection.flush().await.unwrap();
    assert_eq!(projection.checkpoint(), Some(all_pos(5)));
    assert_eq!(projection.observed(), Some(all_pos(5)));
    assert_eq!(projector.calls(), 1);

    // A second `flush()` with no new observations is a no-op (revision stays at 2).
    projection.flush().await.unwrap();
    let CheckpointHydrated::Found {
        revision,
        position,
        state,
    } = store
        .hydrate_checkpoint(&id, NonZeroU32::MIN)
        .await
        .unwrap()
    else {
        panic!("expected committed checkpoint at pos 5");
    };
    assert_eq!(revision.get(), 2);
    assert_eq!(position, all_pos(5));
    assert_eq!(state.total, 50);
    assert_eq!(state.applied, 1);

    // Fresh `Projection::load` hydrates both `checkpoint()` and `observed()` at `pos 5`.
    let reloaded = Projection::load(
        id,
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    assert_eq!(reloaded.checkpoint(), Some(all_pos(5)));
    assert_eq!(reloaded.observed(), Some(all_pos(5)));
    assert_eq!(reloaded.state().unwrap().total, 50);
    assert_eq!(reloaded.state().unwrap().applied, 1);
}

#[tokio::test]
async fn record_skipped_on_pristine_projection_persists_initial_state_on_flush() {
    let store = InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new();
    let projector = Arc::new(NonCloneFilteredProjector::new(b"ledger/", 9, false));
    let pristine_id = StreamKey::from_slice(b"proj/pristine-skip");

    let mut pristine = Projection::load(
        pristine_id.clone(),
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    assert_eq!(pristine.checkpoint(), None);
    assert_eq!(pristine.observed(), None);

    pristine.record_skipped(all_pos(4)).unwrap();
    assert_eq!(pristine.checkpoint(), None);
    assert_eq!(pristine.observed(), Some(all_pos(4)));
    assert_eq!(projector.calls(), 0);

    pristine.flush().await.unwrap();
    assert_eq!(pristine.checkpoint(), Some(all_pos(4)));
    assert_eq!(pristine.observed(), Some(all_pos(4)));

    let reloaded = Projection::load(
        pristine_id,
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    assert_eq!(reloaded.checkpoint(), Some(all_pos(4)));
    assert_eq!(reloaded.observed(), Some(all_pos(4)));
    assert_eq!(reloaded.state().unwrap().total, 9);
    assert_eq!(reloaded.state().unwrap().applied, 0);
}

#[tokio::test]
async fn record_skipped_on_unflushed_tail_persists_folded_state_at_skipped_watermark() {
    let store = InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new();
    let projector = Arc::new(NonCloneFilteredProjector::new(b"ledger/", 9, false));
    let tail_id = StreamKey::from_slice(b"proj/unflushed-tail-skip");

    let mut tail = Projection::load(
        tail_id.clone(),
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    tail.advance((
        all_pos(1),
        StreamKey::from_slice(b"ledger/x"),
        decoded(LedgerEvent::Credited(11), 1),
    ))
    .await
    .unwrap();
    assert_eq!(tail.checkpoint(), None);
    tail.record_skipped(all_pos(2)).unwrap();
    tail.record_skipped(all_pos(5)).unwrap();
    assert_eq!(tail.checkpoint(), None);
    assert_eq!(tail.observed(), Some(all_pos(5)));
    assert_eq!(projector.calls(), 1);

    tail.flush().await.unwrap();
    let reloaded_tail = Projection::load(
        tail_id,
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    assert_eq!(reloaded_tail.checkpoint(), Some(all_pos(5)));
    assert_eq!(reloaded_tail.observed(), Some(all_pos(5)));
    assert_eq!(reloaded_tail.state().unwrap().total, 20);
}

#[tokio::test]
async fn arc_non_clone_projector_reloads_cleanly_after_checkpoint_cas_conflict() {
    let store = InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new();
    let projector = Arc::new(NonCloneFilteredProjector::new(b"ledger/", 0, false));
    let id = StreamKey::from_slice(b"proj/cas-reload");
    let origin = StreamKey::from_slice(b"ledger/1");

    let mut winning_writer = Projection::load(
        id.clone(),
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    let mut stale_writer = Projection::load(
        id.clone(),
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();

    // Winning writer folds pos 3, skips pos 6, and flushes revision 1.
    winning_writer
        .advance((
            all_pos(3),
            origin.clone(),
            decoded(LedgerEvent::Credited(30), 1),
        ))
        .await
        .unwrap();
    winning_writer.record_skipped(all_pos(6)).unwrap();
    winning_writer.flush().await.unwrap();

    // Stale writer skips to pos 7 and fails CAS on flush.
    stale_writer.record_skipped(all_pos(7)).unwrap();
    let conflict = stale_writer.flush().await.unwrap_err();
    assert!(matches!(
        conflict,
        ProjectionError::Commit(CheckpointError::Rejected(CheckpointRejection::Conflict {
            expected: None,
            actual: Some(rev),
        })) if rev == NonZeroU64::MIN
    ));
    assert_eq!(
        stale_writer.state().unwrap_err(),
        ProjectionStateError::ReloadRequired
    );

    // Reload using `Arc::clone(&projector)` WITHOUT `NonCloneFilteredProjector: Clone`.
    let mut reloaded = Projection::load(
        id.clone(),
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    assert_eq!(reloaded.checkpoint(), Some(all_pos(6)));
    assert_eq!(reloaded.observed(), Some(all_pos(6)));
    assert_eq!(reloaded.state().unwrap().total, 30);

    reloaded
        .advance((all_pos(8), origin, decoded(LedgerEvent::Credited(12), 2)))
        .await
        .unwrap();
    reloaded.record_skipped(all_pos(10)).unwrap();
    reloaded.flush().await.unwrap();
    assert_eq!(reloaded.checkpoint(), Some(all_pos(10)));
    assert_eq!(reloaded.state().unwrap().total, 42);
}

// ── 3. Defensive Boundary: monotonic positions, Poisoned, ReloadRequired ────

async fn seed_durable_checkpoint(
    store: &InMemoryCheckpointStore<FoldState, InMemoryAllPos>,
    id: &StreamKey,
    pos: u64,
    total: u64,
) {
    store
        .commit_checkpoint(
            id,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: all_pos(pos),
                state: &FoldState {
                    applied: 1,
                    total,
                    per_stream: BTreeMap::new(),
                },
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn record_skipped_rejects_equal_or_regressed_positions_across_all_phases() {
    let store = InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new();
    let projector = Arc::new(DefaultAcceptsProjector::new());
    let id = StreamKey::from_slice(b"proj/monotonic-skip");
    let origin = StreamKey::from_slice(b"acct/monotonic");
    seed_durable_checkpoint(&store, &id, 5, 25).await;

    let mut projection = Projection::load(
        id,
        Arc::clone(&projector),
        AfterEventTypes::new(&[]),
        &store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();

    // 1) Immediately after hydrated checkpoint (`observed == Some(5)`).
    for bad in [5, 4, 1] {
        let res = projection.record_skipped(all_pos(bad));
        assert!(matches!(res, Err(ProjectionError::NonIncreasingPosition)));
    }
    assert_eq!(projection.observed(), Some(all_pos(5)));
    assert_eq!(projection.checkpoint(), Some(all_pos(5)));
    assert_eq!(projection.state().unwrap().total, 25);

    // 2) After `advance` to pos 8 (`observed == Some(8)`).
    projection
        .advance((
            all_pos(8),
            origin.clone(),
            decoded(LedgerEvent::Credited(15), 2),
        ))
        .await
        .unwrap();
    for bad in [8, 7, 5] {
        let res = projection.record_skipped(all_pos(bad));
        assert!(matches!(res, Err(ProjectionError::NonIncreasingPosition)));
    }
    assert_eq!(projection.observed(), Some(all_pos(8)));
    assert_eq!(projection.state().unwrap().total, 40);

    // 3) After `record_skipped` to pos 12 (`observed == Some(12)`), plus subsequent `advance`.
    projection.record_skipped(all_pos(12)).unwrap();
    for bad in [12, 11, 8, 1] {
        let res = projection.record_skipped(all_pos(bad));
        assert!(matches!(res, Err(ProjectionError::NonIncreasingPosition)));
    }
    for bad in [12, 10] {
        let item = (
            all_pos(bad),
            origin.clone(),
            decoded(LedgerEvent::Poison, 3),
        );
        assert!(matches!(
            projection.advance(item).await,
            Err(ProjectionError::NonIncreasingPosition)
        ));
    }
    assert_eq!(projection.observed(), Some(all_pos(12)));
    assert_eq!(projector.calls(), 1);
    assert_eq!(projection.state().unwrap().total, 40);
}

#[tokio::test]
async fn record_skipped_rejects_poisoned_and_reload_required_projections() {
    // 1) Poisoned after `Apply` error.
    let poisoned_store = InMemoryCheckpointStore::<FoldState, Version>::new();
    let mut poisoned = Projection::load(
        StreamKey::from_slice(b"proj/poisoned"),
        DefaultAcceptsProjector::new(),
        AfterEventTypes::new(&[]),
        &poisoned_store,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    poisoned
        .advance(decoded(LedgerEvent::Credited(10), 1))
        .await
        .unwrap();
    let apply_err = poisoned
        .advance(decoded(LedgerEvent::Poison, 2))
        .await
        .unwrap_err();
    assert!(matches!(
        apply_err,
        ProjectionError::Apply(LedgerFoldError::Poisoned)
    ));
    assert_eq!(poisoned.observed(), Some(version!(1)));
    assert!(matches!(
        poisoned.record_skipped(version!(3)),
        Err(ProjectionError::State(ProjectionStateError::Poisoned))
    ));
    assert_eq!(poisoned.observed(), Some(version!(1)));

    // 2) `ReloadRequired` after a failing `CheckpointStore::commit_checkpoint`.
    let backing = InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new();
    let failing = FailingCheckpointStore::new(&backing, true);
    let mut uncertain = Projection::load(
        StreamKey::from_slice(b"proj/reload-required"),
        DefaultAcceptsProjector::new(),
        AfterEventTypes::new(&[]),
        &failing,
        NonZeroU32::MIN,
    )
    .await
    .unwrap();
    uncertain.record_skipped(all_pos(3)).unwrap();
    let commit_err = uncertain.flush().now_or_never().unwrap().unwrap_err();
    assert!(matches!(
        commit_err,
        ProjectionError::Commit(CheckpointError::Store(_))
    ));
    assert_eq!(
        uncertain.state().unwrap_err(),
        ProjectionStateError::ReloadRequired
    );
    assert!(matches!(
        uncertain.record_skipped(all_pos(4)),
        Err(ProjectionError::State(ProjectionStateError::ReloadRequired))
    ));
    assert_eq!(uncertain.observed(), Some(all_pos(3)));
}

// ── 4. Linearizability/Isolation: concurrent Arc<P> writers + readers ───────

fn spawn_checkpoint_consistency_reader(
    store: Arc<InMemoryCheckpointStore<FoldState, InMemoryAllPos>>,
    barrier: Arc<Barrier>,
    id: StreamKey,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        barrier.wait().await;
        for _ in 0..32 {
            match store
                .hydrate_checkpoint(&id, NonZeroU32::MIN)
                .await
                .unwrap()
            {
                CheckpointHydrated::Absent => {}
                CheckpointHydrated::Found {
                    revision,
                    position,
                    state,
                } => {
                    assert_eq!(revision, NonZeroU64::MIN);
                    assert!(
                        (position == all_pos(7) && state.total == 10)
                            || (position == all_pos(9) && state.total == 20),
                        "reader observed torn state/position pair: ({position:?}, {state:?})"
                    );
                }
                CheckpointHydrated::Stale { .. } => panic!("unexpected stale schema"),
            }
            tokio::task::yield_now().await;
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_arc_projector_flushes_serialize_atomically_and_preserve_pair_consistency() {
    let store = Arc::new(InMemoryCheckpointStore::<FoldState, InMemoryAllPos>::new());
    let projector = Arc::new(NonCloneFilteredProjector::new(b"ledger/", 0, false));
    let id = StreamKey::from_slice(b"proj/linearizable-race");
    let barrier = Arc::new(Barrier::new(4));

    let proposals = [(4_u64, 10_u64, 7_u64), (5_u64, 20_u64, 9_u64)];
    let [left_task, right_task] = proposals.map(|(apply_at, amount, skip_to)| {
        let task_store = Arc::clone(&store);
        let task_proj = Arc::clone(&projector);
        let task_barrier = Arc::clone(&barrier);
        let task_id = id.clone();
        tokio::spawn(async move {
            let mut instance = Projection::load(
                task_id,
                task_proj,
                AfterEventTypes::new(&[]),
                &*task_store,
                NonZeroU32::MIN,
            )
            .await
            .unwrap();
            let item = (
                all_pos(apply_at),
                StreamKey::from_slice(b"ledger/race"),
                decoded(LedgerEvent::Credited(amount), 1),
            );
            let prep = instance
                .advance(item)
                .await
                .and_then(|()| instance.record_skipped(all_pos(skip_to)));
            task_barrier.wait().await;
            prep?;
            instance.flush().await
        })
    });

    let reader_task =
        spawn_checkpoint_consistency_reader(Arc::clone(&store), Arc::clone(&barrier), id);

    barrier.wait().await;
    let (left_res, right_res, reader_res) = tokio::join!(left_task, right_task, reader_task);
    reader_res.unwrap();

    let outcomes = [left_res.unwrap(), right_res.unwrap()];
    assert_eq!(outcomes.iter().filter(|res| res.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter(|res| matches!(
                res,
                Err(ProjectionError::Commit(CheckpointError::Rejected(
                    CheckpointRejection::Conflict { .. }
                )))
            ))
            .count(),
        1
    );
}
