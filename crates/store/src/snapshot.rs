use core::any::TypeId;
use core::num::NonZeroU32;

use mnesis::{Aggregate, AggregateRoot, DomainEvent, EventOf, Events, KernelError, Version};

use crate::repository::{ReplayFrom, Repository};
use crate::saga::CommittedReaction;
use crate::state;

/// Snapshot-aware repository decorator.
///
/// **Before reaching for snapshots, consider the
/// [Closing the Books](mnesis::closing_the_books) pattern** — modeling the
/// aggregate as bounded, lifecycle-scoped streams often removes the need for
/// snapshots entirely.
///
/// Wraps an inner repository (e.g., `EventStore`)
/// and adds transparent snapshot support:
///
/// - **Load:** tries the snapshot store first; on hit with matching schema
///   version, restores state from the snapshot and replays only subsequent
///   events. On miss or schema mismatch, falls back to full event replay via
///   the inner repository. Optionally creates a snapshot after a full replay
///   (lazy/on-read snapshotting) if `snapshot_on_read` is enabled.
///
///   A snapshot can be newer than the stream, for example after the event log
///   was restored to an earlier point. The read that fetches the later events
///   also checks that the stream reaches the snapshot. If the stream has events
///   but ends earlier, the snapshot is ignored, the stream is replayed in full
///   and the snapshot is replaced. An **empty** stream does not contradict a
///   snapshot: the state is taken from it. After restoring a log to a point
///   before an aggregate existed, clear its snapshots too.
///
/// - **Save:** delegates event persistence to the inner repository, then
///   checks the trigger to optionally persist a snapshot of the current state.
///   Snapshot save is best-effort — failures are silently ignored so they
///   never block event persistence.
///
/// The trigger type `T` is a generic parameter (not `Box<dyn>`) for
/// zero-cost monomorphization — the compiler inlines `should_persist()`
/// calls entirely.
///
/// The snapshot store `SS` is generic over the aggregate's state type at the
/// `Repository` impl level — the struct itself is agnostic of the state type.
/// Codec responsibility lives in the snapshot store adapter (e.g.,
/// [`CodecSnapshotStore`](crate::state::CodecSnapshotStore)).
pub struct Snapshotting<R, SS, T> {
    inner: R,
    snapshot_store: SS,
    trigger: T,
    schema_version: NonZeroU32,
    snapshot_on_read: bool,
}

impl<R, SS, T> Snapshotting<R, SS, T> {
    /// Create a new snapshot-aware repository.
    pub const fn new(
        inner: R,
        snapshot_store: SS,
        trigger: T,
        schema_version: NonZeroU32,
        snapshot_on_read: bool,
    ) -> Self {
        Self {
            inner,
            snapshot_store,
            trigger,
            schema_version,
            snapshot_on_read,
        }
    }
}

impl<A, R, SS, T> Repository<A> for Snapshotting<R, SS, T>
where
    A: Aggregate,
    R: Repository<A> + ReplayFrom<A, Error = <R as Repository<A>>::Error>,
    <R as Repository<A>>::Error: From<KernelError>,
    SS: state::SnapshotStore<A::State, Version>,
    T: state::PersistTrigger,
    EventOf<A>: DomainEvent,
{
    type Error = <R as Repository<A>>::Error;

    type Position = <R as Repository<A>>::Position;

    async fn load(&self, id: A::Id) -> Result<AggregateRoot<A>, Self::Error> {
        if let Some((root, at)) = self.try_load_from_snapshot::<A>(&id).await {
            // No stream can be appended up to the last two versions, so a
            // snapshot there is taken as supplied. The last has no successor
            // and needs no read at all.
            let Some(next) = at.next() else {
                return Ok(root);
            };
            let (resumed, reached) = self.inner.resume(root, at).await?;
            if reached || next.next().is_none() {
                return Ok(resumed);
            }
            let replayed = self.inner.load(id).await?;
            let Some(version) = replayed.version() else {
                return Ok(resumed);
            };
            // Left in place, the snapshot would match again once the stream
            // grew past it, with events it never contained.
            self.try_save_snapshot::<A>(&replayed, version).await;
            return Ok(replayed);
        }

        // Fallback: full replay.
        let root = self.inner.load(id).await?;

        // Lazy snapshot on full replay when enabled.
        if let (true, Some(version)) = (self.snapshot_on_read, root.version()) {
            self.try_save_snapshot::<A>(&root, version).await;
        }

        Ok(root)
    }

    async fn save<const N: usize>(
        &self,
        aggregate: &mut AggregateRoot<A>,
        events: &Events<EventOf<A>, N>,
    ) -> Result<Self::Position, Self::Error> {
        let old_version = aggregate.version();

        // Delegate event persistence to inner; carry its read-your-writes
        // position straight through — snapshotting is best-effort decoration
        // and never changes the position the events landed at (#330).
        let position = self.inner.save(aggregate, events).await?;
        self.snapshot_after_save(old_version, aggregate, events)
            .await;
        Ok(position)
    }

    async fn save_reaction<const N: usize>(
        &self,
        aggregate: &mut AggregateRoot<A>,
        events: &Events<EventOf<A>, N>,
        trigger: TypeId,
    ) -> Result<Self::Position, Self::Error> {
        let old_version = aggregate.version();
        let position = self.inner.save_reaction(aggregate, events, trigger).await?;
        self.snapshot_after_save(old_version, aggregate, events)
            .await;
        Ok(position)
    }

    async fn recover_reaction<I: Send>(
        &self,
        aggregate: &AggregateRoot<A>,
        trigger: TypeId,
        project: fn(&EventOf<A>) -> Option<I>,
    ) -> Result<Option<CommittedReaction<I>>, Self::Error> {
        self.inner
            .recover_reaction(aggregate, trigger, project)
            .await
    }
}

impl<R, SS, T> Snapshotting<R, SS, T>
where
    R: Send + Sync,
    SS: Send + Sync,
    T: Send + Sync,
{
    /// Snapshot after a save when the trigger fires.
    async fn snapshot_after_save<A, const N: usize>(
        &self,
        old_version: Option<Version>,
        aggregate: &AggregateRoot<A>,
        events: &Events<EventOf<A>, N>,
    ) where
        A: Aggregate,
        SS: state::SnapshotStore<A::State, Version>,
        T: state::PersistTrigger,
        EventOf<A>: DomainEvent,
    {
        // `events` is non-empty (`&Events<_, N>`), so a successful save always
        // advances the version.
        let Some(new_version) = aggregate.version() else {
            return;
        };
        if self.trigger.should_persist(
            old_version,
            new_version,
            events.iter().map(DomainEvent::name),
        ) {
            self.try_save_snapshot::<A>(aggregate, new_version).await;
        }
    }

    /// Return a restored root and its version on a snapshot hit.
    /// Returns `None` on miss, schema mismatch, or any error (best-effort).
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            name = "mnesis.snapshot.hydrate",
            level = "debug",
            skip_all,
            fields(stream = %id, hit = tracing::field::Empty)
        )
    )]
    #[allow(
        clippy::match_same_arms,
        reason = "stale and absent record distinct tracing fields when tracing is enabled"
    )]
    async fn try_load_from_snapshot<A>(&self, id: &A::Id) -> Option<(AggregateRoot<A>, Version)>
    where
        A: Aggregate,
        SS: state::SnapshotStore<A::State, Version>,
    {
        // Best-effort by design: a snapshot-store read *error* degrades to a
        // full stream replay (correct, just slower) rather than failing the
        // load — a corrupt or unavailable snapshot store must never make an
        // aggregate unloadable. This is matched explicitly (not a silent
        // `.ok()?`) so the error-vs-miss distinction is visible: a persistent
        // hydrate error otherwise looks identical to a legitimate miss and
        // silently re-replays the whole stream on every load. The kernel ships
        // no logging; surfacing this to a metrics/telemetry hook is a
        // runtime-layer concern, so the error is intentionally dropped here.
        let hydrated = match self.snapshot_store.hydrate(id, self.schema_version).await {
            Ok(hydrated) => hydrated,
            Err(_snapshot_read_failed) => {
                #[cfg(feature = "tracing")]
                tracing::Span::current().record("hit", "error");
                return None;
            }
        };
        // Aggregate snapshots treat absent and stale identically — replay the
        // stream either way. The explicit match records the hit path for
        // telemetry (feature `tracing`) without changing best-effort semantics.
        let (version, typed_state) = match hydrated {
            state::Hydrated::Found { position, state } => {
                #[cfg(feature = "tracing")]
                tracing::Span::current().record("hit", "found");
                (position, state)
            }
            state::Hydrated::Stale { .. } => {
                #[cfg(feature = "tracing")]
                tracing::Span::current().record("hit", "stale");
                return None;
            }
            state::Hydrated::Absent => {
                #[cfg(feature = "tracing")]
                tracing::Span::current().record("hit", "absent");
                return None;
            }
        };
        let root = AggregateRoot::<A>::restore(id.clone(), typed_state, version);
        Some((root, version))
    }

    /// Best-effort snapshot save. Errors are silently ignored.
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(
            name = "mnesis.snapshot.commit",
            level = "debug",
            skip_all,
            fields(stream = %aggregate.id(), version = %version)
        )
    )]
    async fn try_save_snapshot<A>(&self, aggregate: &AggregateRoot<A>, version: Version)
    where
        A: Aggregate,
        SS: state::SnapshotStore<A::State, Version>,
    {
        let Ok(current_state) = aggregate.state() else {
            return;
        };
        let _ = self
            .snapshot_store
            .commit(aggregate.id(), self.schema_version, version, current_state)
            .await;
    }
}
