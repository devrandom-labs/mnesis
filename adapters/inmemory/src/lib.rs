//! In-memory event-store adapter for `mnesis-store`.
//!
//! [`InMemoryStore`] implements the full adapter surface —
//! [`RawEventStore`], [`WakeSource`] (via [`mnesis_wake::StreamNotifiers`]),
//! `StreamLister`/`AtomicAppend` behind the `export`/`import` features, and
//! `SnapshotStore`/`CheckpointStore` over byte state for both [`Version`] and
//! [`InMemoryAllPos`] positions, plus `StateTableStore`, `AllWatermarkStore`,
//! and `AtomicProjectionStore`.
//! [`InMemorySnapshotStore`] and
//! [`InMemoryCheckpointStore`] provide the same two contracts standalone, for
//! any state and position type. Together they are the reference in-process
//! adapter: business-logic tests, examples, and the white-box tests of
//! `mnesis-store` itself all run on them.
//!
//! Like every adapter, rows are built via `mnesis_store::wire::encode_frame`,
//! so the stored bytes are the canonical frame format (payload 16-byte
//! aligned), not a shortcut representation.

use bytes::Bytes;
use mnesis::ErrorId;
use mnesis::Version;
use mnesis_store::batch::BatchSize;
use mnesis_store::envelope::{EnvelopeError, PendingBatch, PendingEnvelope, PersistedEnvelope};
use mnesis_store::error::{AppendError, AppendValidationError, ErrorProvenance, StoreError};
#[cfg(feature = "import")]
use mnesis_store::import::{
    AtomicAppend, AtomicAppendError, PlannedAppend, validate_atomic_runs, validate_distinct_targets,
};
use mnesis_store::store::{AllPosition, RawEventStore};
use mnesis_store::table::ClockSource;
use mnesis_store::value::SchemaVersion;
use mnesis_store::wake::WakeSource;
use mnesis_store::wire::{self, FrameOffsets};
use mnesis_wake::{NotifyError, StreamNotifiers, WakeReg};

mod checkpoint;
mod clock;
#[cfg(feature = "export")]
mod export;
mod inbox;
mod snapshot;
mod state;
mod table;

pub use checkpoint::InMemoryCheckpointStore;
#[cfg(feature = "export")]
pub use export::{InMemoryExportCursor, InMemoryExportSession};

pub use snapshot::InMemorySnapshotStore;

use mnesis_store::stream_id::StreamKey;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::ops::Bound;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Mutex;

/// Error type for the [`InMemoryStore`] adapter.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum InMemoryStoreError {
    /// Stored event has version 0 — corrupt data.
    #[error("stored event has version 0 — corrupt data")]
    CorruptVersion,

    /// Version overflow: cannot advance past `u64::MAX`.
    #[error("version overflow: cannot advance past u64::MAX")]
    VersionOverflow,

    /// Global sequence overflow: cannot advance past `u64::MAX`.
    #[error("global sequence overflow: cannot advance past u64::MAX")]
    GlobalSeqOverflow,

    /// Envelope failed wire-format validation when constructing the row.
    #[error("wire-format build error in in-memory store")]
    Wire(#[source] wire::WireError),

    /// Persisted envelope failed integrity validation on read.
    #[error("envelope integrity error in in-memory store at version {version}")]
    EnvelopeCorrupt {
        version: u64,
        #[source]
        source: EnvelopeError,
    },

    /// Failed to register a per-stream subscription wake handle.
    #[error("subscription wake registration failed")]
    Subscription(#[from] NotifyError),
}

/// No in-memory commit can be uncertain; damaged rows, exhausted counters and
/// unframeable inputs are lasting failures that repeating the same call cannot cure.
impl StoreError for InMemoryStoreError {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::Subscription(source) => source.provenance(),
            Self::Wire(_)
            | Self::CorruptVersion
            | Self::VersionOverflow
            | Self::GlobalSeqOverflow
            | Self::EnvelopeCorrupt { .. } => ErrorProvenance::Store,
        }
    }
}

/// [`InMemoryStore`]'s `$all` resume position — its
/// [`AllPosition`].
///
/// A monotonic-but-gappy `NonZeroU64`, the in-memory analogue of fjall's
/// `GlobalSeq`. It is the key of the store's `$all` index (`global_index`), so
/// the `$all` read tags each item with the key it was stored under rather than
/// reading a position out of the (position-free) frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InMemoryAllPos(NonZeroU64);

impl InMemoryAllPos {
    /// The first position (1).
    pub const INITIAL: Self = Self(NonZeroU64::MIN);

    /// Construct from a `u64`; `None` if `v` is 0. Mirrors [`NonZeroU64::new`].
    #[must_use]
    pub const fn new(v: u64) -> Option<Self> {
        match NonZeroU64::new(v) {
            Some(nz) => Some(Self(nz)),
            None => None,
        }
    }

    /// The underlying integer (always >= 1).
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0.get()
    }

    /// The next position, or `None` on overflow at `u64::MAX`.
    const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(n) => Some(Self(n)),
            None => None,
        }
    }
}

impl AllPosition for InMemoryAllPos {}

/// A frame stored in the in-memory database.
///
/// Holds the wire-format bytes ([`wire::encode_frame`]) in a single
/// Arc-shared [`Bytes`] alongside pre-computed [`FrameOffsets`]. The
/// `version` is the stream-local position, kept out of the value
/// (fjall stores it in the key; `InMemoryStore` caches it here).
///
/// Cloning a `StoredFrame` is an Arc refcount increment plus a few range
/// copies — no heap allocation.
#[derive(Clone)]
struct StoredFrame {
    version: u64,
    /// Wire-format frame (see [`wire::encode_frame`]). Payload is 16-byte aligned.
    value: Bytes,
    offsets: FrameOffsets,
    /// Captured typed at append time (like `offsets`), so the read path never
    /// re-parses header bytes — the frame's byte layout stays private to
    /// `mnesis_store::wire`.
    schema_version: SchemaVersion,
}

/// The mutable state behind [`InMemoryStore`], behind a **single** mutex.
///
/// The per-stream store, the `$all` position counter, and the `$all` index are
/// one lock so a reader never sees them diverge and `append` needs no
/// cross-lock ordering (the earlier three-`Mutex` layout held the `streams`
/// guard across the `.await` of two nested locks — correct only by a fixed
/// acquire order, a latent hazard for a fixture every adapter test builds on).
struct Inner {
    inbox: inbox::Inbox,
    /// Per-stream event rows in insertion = version order, keyed by the
    /// stream's **stable byte identity** ([`StreamKey`], `Hash + Eq` over its
    /// raw bytes) — never its lossy `Display` (a binary id `[0xde, 0xad]` and
    /// the UTF-8 id `b"0xdead"` share one `Display` string, so a `String` key
    /// would silently merge two distinct streams).
    streams: HashMap<StreamKey, Vec<StoredFrame>>,
    /// The `$all` position to assign to the next appended event — monotonic
    /// across all streams; gaps are permitted by the `RawEventStore` contract.
    next_global_seq: InMemoryAllPos,
    /// All events keyed by their `$all` position ([`InMemoryAllPos`]), the
    /// `$all` read order. Each value carries the origin [`StreamKey`] beside the
    /// frame — the `$all` read path stamps it onto every item (stream
    /// attribution is a store guarantee). Holds the same `StoredFrame`s as
    /// `streams` (Arc-shared `Bytes`, cheap clones); written in the same
    /// critical section as `streams` so the two never diverge. The key is the
    /// authoritative position — the frame no longer carries one.
    global_index: BTreeMap<InMemoryAllPos, (StreamKey, StoredFrame)>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            streams: HashMap::new(),
            next_global_seq: InMemoryAllPos::INITIAL,
            inbox: inbox::Inbox::default(),
            global_index: BTreeMap::new(),
        }
    }
}

/// In-memory event store for testing. Implements [`RawEventStore`].
///
/// Backed by a single `tokio::sync::Mutex<Inner>` (per-stream store keyed by
/// [`StreamKey`], the `$all` counter, and the `$all` index together). Includes
/// optimistic concurrency and sequential version validation.
///
/// Also implements `SnapshotStore` and `CheckpointStore` over `Vec<u8>` state,
/// each for [`Version`] and [`InMemoryAllPos`] positions. The four combinations
/// are separate namespaces: one id can hold a record in each, and a write to
/// one never touches another. They are locked independently of the event log.
///
/// State tables have their own lock and share one revision counter. A row's key
/// and value may total at most `MAX_TABLE_SCAN_BYTES` (16 MiB). An atomic
/// checkpoint commit locks its checkpoint namespace first, then the tables.
///
/// # Limitations vs real adapters
///
/// `InMemoryStore` is useful for testing business logic but cannot
/// catch the following classes of bugs:
///
/// - **Row ordering**: Events are always returned in insertion order.
///   A real database may return rows out of order without an explicit
///   `ORDER BY`, violating the monotonic version contract.
/// - **Partial writes**: Appends are atomic (Mutex). A real database
///   may crash mid-batch, leaving a stream in an inconsistent state.
/// - **Payload size limits**: No limit on payload size. Real databases
///   have row/column size constraints.
/// - **Distributed concurrency**: Single-process only. Cannot simulate
///   multiple writers on different machines racing on the same stream.
pub struct InMemoryStore {
    inner: Arc<Mutex<Inner>>,
    notifiers: Arc<StreamNotifiers>,
    batch_size: BatchSize,
    version_snapshots: InMemorySnapshotStore<Vec<u8>, Version>,
    all_snapshots: InMemorySnapshotStore<Vec<u8>, InMemoryAllPos>,
    version_checkpoints: InMemoryCheckpointStore<Vec<u8>, Version>,
    all_checkpoints: InMemoryCheckpointStore<Vec<u8>, InMemoryAllPos>,
    tables: Mutex<table::Tables>,
    clock: Arc<dyn ClockSource>,
}

impl InMemoryStore {
    /// Create a new empty in-memory store with the default batch size.
    #[must_use]
    pub fn new() -> Self {
        Self::with_batch_size(BatchSize::DEFAULT)
    }

    /// Create a new empty in-memory store with an explicit batch size.
    #[must_use]
    pub fn with_batch_size(batch_size: BatchSize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            notifiers: StreamNotifiers::new(),
            batch_size,
            version_snapshots: InMemorySnapshotStore::new(),
            all_snapshots: InMemorySnapshotStore::new(),
            version_checkpoints: InMemoryCheckpointStore::new(),
            all_checkpoints: InMemoryCheckpointStore::new(),
            tables: Mutex::new(table::Tables::default()),
            clock: Arc::new(clock::SystemClock::default()),
        }
    }

    /// Replace the clock that decides when state-table rows expire. Each table
    /// commit reads it once, under the table lock.
    ///
    /// The default is the system clock in UNIX milliseconds, held at its latest
    /// reading while the system clock is set back. Pass a
    /// [`ManualClock`](mnesis_store::table::ManualClock) to expire rows without
    /// waiting.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn ClockSource>) -> Self {
        self.clock = clock;
        self
    }

    /// The configured read / refill batch size.
    #[must_use]
    pub const fn batch_size(&self) -> BatchSize {
        self.batch_size
    }
}

impl Default for InMemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Keyset-paginating read state for a one-shot `read_stream`.
struct ReadState {
    inner: Arc<Mutex<Inner>>,
    stream_id: StreamKey,
    /// Start version of the *first* batch (used until the first yield).
    from: Version,
    last_version: Option<Version>,
    batch_size: usize,
    buffer: VecDeque<StoredFrame>,
    /// Set when a refill returns fewer than `batch_size` rows — no more data.
    done: bool,
    #[cfg(debug_assertions)]
    prev_version: Option<u64>,
}

impl ReadState {
    fn next_read_version(&self) -> Result<Version, InMemoryStoreError> {
        self.last_version.map_or(Ok(self.from), |v| {
            v.next().ok_or(InMemoryStoreError::VersionOverflow)
        })
    }

    async fn refill(&mut self, from: Version) {
        let batch = {
            let guard = self.inner.lock().await;
            guard
                .streams
                .get(&self.stream_id)
                .map(|rows| scan_batch(rows, from.as_u64(), self.batch_size))
                .unwrap_or_default()
        };
        self.done = batch.len() < self.batch_size;
        self.buffer = batch;
    }
}

/// Keyset-paginating read state for a one-shot `read_all` (`$all` order).
struct GlobalReadState {
    inner: Arc<Mutex<Inner>>,
    /// Exclusive lower bound: yield positions **strictly greater** than this;
    /// `None` = from the very beginning. Advances to the last-yielded position
    /// (matching the exclusive `read_all` resume contract).
    after: Option<InMemoryAllPos>,
    batch_size: usize,
    /// Position-tagged, key-attributed frames — the position is the
    /// authoritative `$all` position, the key the origin stream.
    buffer: VecDeque<(InMemoryAllPos, StreamKey, StoredFrame)>,
    done: bool,
}

impl GlobalReadState {
    async fn refill(&mut self) {
        let batch: VecDeque<(InMemoryAllPos, StreamKey, StoredFrame)> = {
            let guard = self.inner.lock().await;
            let lower = self.after.map_or(Bound::Unbounded, Bound::Excluded);
            guard
                .global_index
                .range((lower, Bound::Unbounded))
                .take(self.batch_size)
                .map(|(pos, (key, frame))| (*pos, key.clone(), frame.clone()))
                .collect()
        };
        self.done = batch.len() < self.batch_size;
        self.buffer = batch;
    }
}

/// `futures::Stream` of envelopes over an in-memory stream.
///
/// Loads at most `batch_size` rows at a time and keyset-resumes
/// (`last_version + 1`) when the buffer drains, terminating with `None` once a
/// refill returns a short (or empty) batch.
pub struct InMemoryStream {
    inner: core::pin::Pin<
        Box<dyn futures::Stream<Item = Result<PersistedEnvelope, InMemoryStoreError>> + Send>,
    >,
}

impl futures::Stream for InMemoryStream {
    type Item = Result<PersistedEnvelope, InMemoryStoreError>;

    fn poll_next(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// The boxed inner stream behind [`InMemoryAllStream`] — a position-tagged,
/// key-attributed `$all` item stream. Aliased so the struct field reads cleanly.
type BoxedAllItemStream = core::pin::Pin<
    Box<
        dyn futures::Stream<
                Item = Result<(InMemoryAllPos, StreamKey, PersistedEnvelope), InMemoryStoreError>,
            > + Send,
    >,
>;

/// `futures::Stream` of **position-tagged, key-attributed** envelopes over the
/// `$all` index.
///
/// The `$all` analogue of [`InMemoryStream`]: each `Item` carries the
/// [`InMemoryAllPos`] the event was read at (so a subscriber can checkpoint a
/// position the position-free envelope no longer holds) and the origin
/// [`StreamKey`] (so a consumer routes without decoding the payload).
pub struct InMemoryAllStream {
    inner: BoxedAllItemStream,
}

impl futures::Stream for InMemoryAllStream {
    type Item = Result<(InMemoryAllPos, StreamKey, PersistedEnvelope), InMemoryStoreError>;

    fn poll_next(
        mut self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// Encode a `PendingEnvelope` into a `StoredFrame`.
///
/// Delegates to [`wire::encode_frame`], which produces a 16-byte-aligned
/// payload inside the resulting [`Bytes`]. The `$all` position is **not**
/// encoded into the frame — the store keys its `global_index` by it instead.
fn encode_pending_to_frame(env: &PendingEnvelope) -> Result<StoredFrame, InMemoryStoreError> {
    let frame = wire::encode_frame(
        env.schema_version_value(),
        &env.event_type_value(),
        &env.payload_value(),
        env.metadata_value().as_ref(),
    )
    .map_err(InMemoryStoreError::Wire)?;

    Ok(StoredFrame {
        version: env.version().as_u64(),
        value: frame.value,
        offsets: frame.offsets,
        schema_version: env.schema_version_value(),
    })
}

/// Construct a [`PersistedEnvelope`] from a [`StoredFrame`].
///
/// `schema_version` comes from the frame's typed field (captured at append
/// time), never by re-parsing header bytes. The `$all` position is not in the
/// frame — callers that need it read it from the `global_index` key.
fn frame_to_envelope(frame: &StoredFrame) -> Result<PersistedEnvelope, InMemoryStoreError> {
    let Some(version) = Version::new(frame.version) else {
        return Err(InMemoryStoreError::CorruptVersion);
    };

    PersistedEnvelope::try_new(
        version,
        frame.value.clone(),
        frame.schema_version,
        frame.offsets.event_type.clone(),
        frame.offsets.payload.clone(),
        frame.offsets.metadata.clone(),
    )
    .map_err(|source| InMemoryStoreError::EnvelopeCorrupt {
        version: frame.version,
        source,
    })
}

/// Collect up to `batch_size` frames with `version >= from`, in version order.
///
/// `rows` is in insertion = version order, so the matching frames are a
/// contiguous suffix. Binary search skips the prefix; only the bounded page
/// of frame handles is cloned while holding the store lock.
fn scan_batch(rows: &[StoredFrame], from: u64, batch_size: usize) -> VecDeque<StoredFrame> {
    let start = rows.partition_point(|row| {
        #[cfg(test)]
        bounded_read_tests::record_comparison();
        row.version < from
    });
    rows[start..].iter().take(batch_size).cloned().collect()
}

/// Map the kernel-neutral [`AppendValidationError`] (the append contract) into
/// this adapter's `AppendError`. Overflow is never a retry-eligible `Conflict`
/// (rule 3).
fn inmemory_validation_err(
    id: &StreamKey,
    e: &AppendValidationError,
) -> AppendError<InMemoryStoreError> {
    match *e {
        AppendValidationError::Conflict {
            expected, actual, ..
        } => AppendError::Conflict {
            stream_id: ErrorId::from_display(id),
            expected,
            actual,
        },
        AppendValidationError::VersionOverflow => {
            AppendError::from_store(InMemoryStoreError::VersionOverflow)
        }
    }
}

impl Inner {
    fn stream_version(&self, id: &StreamKey) -> Result<Option<Version>, InMemoryStoreError> {
        let count = self.streams.get(id).map_or(0, Vec::len);
        u64::try_from(count)
            .map(Version::new)
            .map_err(|_| InMemoryStoreError::VersionOverflow)
    }

    /// Validate, stage and publish a batch under the caller's commit lock.
    fn append(
        &mut self,
        id: &StreamKey,
        expected_version: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<InMemoryAllPos, AppendError<InMemoryStoreError>> {
        let current = self.stream_version(id).map_err(AppendError::from_store)?;
        mnesis_store::store::validate_append_versions(
            current.map_or(0, Version::as_u64),
            expected_version,
            envelopes,
            id,
        )
        .map_err(|e| inmemory_validation_err(id, &e))?;

        // Assign an `$all` position to each event — monotonic across all
        // streams; gaps are permitted by the `RawEventStore` contract. Frames
        // are built (fallible encode) *before* any store mutation, so an encode
        // or overflow error leaves the store untouched (all-or-nothing).
        let mut seq = self.next_global_seq;
        // The position `append` returns (#330). The batch is non-empty by
        // construction, so the loop below runs at least once and overwrites this
        // seed before it is read.
        let mut last_assigned = seq;
        let mut rows: Vec<(InMemoryAllPos, StoredFrame)> =
            Vec::with_capacity(envelopes.len().get());
        for env in envelopes {
            rows.push((
                seq,
                encode_pending_to_frame(env).map_err(AppendError::from_store)?,
            ));
            last_assigned = seq;
            seq = seq
                .next()
                .ok_or_else(|| AppendError::from_store(InMemoryStoreError::GlobalSeqOverflow))?;
        }

        // Commit — advance the counter, index by `$all` position, and store the
        // events per-stream, all in one critical section so a reader never sees
        // the `$all` index and the per-stream store diverge.
        self.next_global_seq = seq;
        for (pos, frame) in &rows {
            self.global_index.insert(*pos, (id.clone(), frame.clone()));
        }
        self.streams
            .entry(id.clone())
            .or_default()
            .extend(rows.into_iter().map(|(_, frame)| frame));

        Ok(last_assigned)
    }
}

impl RawEventStore for InMemoryStore {
    type Error = InMemoryStoreError;
    type Stream = InMemoryStream;
    type AllPosition = InMemoryAllPos;
    type AllStream = InMemoryAllStream;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        let last_assigned = self
            .inner
            .lock()
            .await
            .append(id, expected_version, envelopes)?;

        // Wake the subscribers parked on this stream, keyed by the stable
        // byte representation (`as_ref`), matching `register`. `wake` also
        // bumps the `$all` generation (a per-stream commit is an `$all` event).
        // Unconditional: a non-empty batch always committed something.
        self.notifiers.wake(id.as_ref());

        Ok(last_assigned)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let state = ReadState {
            inner: Arc::clone(&self.inner),
            stream_id: id.clone(),
            from,
            last_version: None,
            batch_size: self.batch_size.get(),
            buffer: VecDeque::new(),
            done: false,
            #[cfg(debug_assertions)]
            prev_version: None,
        };

        let unfolded = futures::stream::unfold(state, |mut s| async move {
            loop {
                if let Some(row) = s.buffer.pop_front() {
                    #[cfg(debug_assertions)]
                    {
                        if let Some(prev) = s.prev_version {
                            debug_assert!(
                                row.version > prev,
                                "InMemoryStream monotonicity violated: version {} not > previous {}",
                                row.version,
                                prev,
                            );
                        }
                        s.prev_version = Some(row.version);
                    }
                    return match frame_to_envelope(&row) {
                        Ok(env) => {
                            s.last_version = Some(env.version());
                            Some((Ok(env), s))
                        }
                        Err(e) => {
                            s.done = true;
                            Some((Err(e), s))
                        }
                    };
                }
                if s.done {
                    return None;
                }
                let next_from = match s.next_read_version() {
                    Ok(v) => v,
                    Err(e) => {
                        s.done = true;
                        return Some((Err(e), s));
                    }
                };
                s.refill(next_from).await;
                if s.buffer.is_empty() {
                    return None;
                }
            }
        });

        Ok(InMemoryStream {
            inner: Box::pin(futures::StreamExt::fuse(unfolded)),
        })
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let state = GlobalReadState {
            inner: Arc::clone(&self.inner),
            // `read_all` is exclusive: yield positions strictly after `from`.
            after: from,
            batch_size: self.batch_size.get(),
            buffer: VecDeque::new(),
            done: false,
        };

        let unfolded = futures::stream::unfold(state, |mut s| async move {
            loop {
                if let Some((pos, key, frame)) = s.buffer.pop_front() {
                    return match frame_to_envelope(&frame) {
                        Ok(env) => {
                            // Advance the exclusive scan bound past this position.
                            s.after = Some(pos);
                            Some((Ok((pos, key, env)), s))
                        }
                        Err(e) => {
                            s.done = true;
                            Some((Err(e), s))
                        }
                    };
                }
                if s.done {
                    return None;
                }
                s.refill().await;
                if s.buffer.is_empty() {
                    return None;
                }
            }
        });

        Ok(InMemoryAllStream {
            inner: Box::pin(futures::StreamExt::fuse(unfolded)),
        })
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// WakeSource — adapter-pluggable wake for the generic subscription loop
// ═══════════════════════════════════════════════════════════════════════════

/// Delegates wake-routing to the store's inner [`StreamNotifiers`], so the
/// generic subscription loop can be tested against `InMemoryStore`.
///
/// `append` already wakes the registry after a successful in-memory commit
/// (per-stream + `$all`), so a registration armed before a concurrent append
/// is roused once that append's events are visible.
impl WakeSource for InMemoryStore {
    type Registration = WakeReg;
    type Error = NotifyError;

    fn register(&self, stream: Option<&[u8]>) -> Result<Self::Registration, Self::Error> {
        self.notifiers.register(stream)
    }

    fn wake(&self, stream: &[u8]) {
        self.notifiers.wake(stream);
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// StreamLister — enumerate stream ids (export support, issue #145)
// ═══════════════════════════════════════════════════════════════════════════

/// Enumerate the stream ids the store holds, for export.
///
/// Takes a single snapshot of the `streams` map under one lock (atomic — no
/// torn view of the key set) and materializes the ids into a `stream::iter`
/// cursor. `InMemoryStore` is a test store, so materializing all ids at once
/// is acceptable; a real adapter (fjall, postgres) streams them lazily.
#[cfg(feature = "export")]
impl mnesis_store::export::StreamLister for InMemoryStore {
    type StreamList = futures::stream::Iter<
        std::vec::IntoIter<Result<mnesis_store::stream_id::StreamKey, InMemoryStoreError>>,
    >;

    async fn list_streams(&self) -> Result<Self::StreamList, Self::Error> {
        // Keys are already `StreamKey`s (their lossless byte identity), so
        // enumeration is a clone — no `Display`→bytes round-trip that would
        // corrupt a non-UTF-8 id.
        let ids: Vec<Result<mnesis_store::stream_id::StreamKey, InMemoryStoreError>> = {
            let guard = self.inner.lock().await;
            guard.streams.keys().cloned().map(Ok).collect()
        };
        Ok(futures::stream::iter(ids))
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// AtomicAppend — cross-stream atomic commit (import support, issue #145)
// ═══════════════════════════════════════════════════════════════════════════

/// Commit several per-stream runs in one atomic critical section.
///
/// Holds the single commit lock for the whole operation — validate every
/// write's head first (no mutation), then encode + apply all — so a half-write
/// is unrepresentable and no concurrent `append` can interleave.
#[cfg(feature = "import")]
impl AtomicAppend for InMemoryStore {
    async fn atomic_append_many(
        &self,
        writes: &[PlannedAppend],
    ) -> Result<Option<Self::AllPosition>, AtomicAppendError<Self::Error>> {
        if writes.is_empty() {
            // A no-op commits no position (#330).
            return Ok(None);
        }
        validate_distinct_targets(writes.iter().map(|write| &write.target))?;
        validate_atomic_runs(writes)?;
        let mut guard = self.inner.lock().await;

        // Validate every distinct target against its committed head before mutation.
        for (index, w) in writes.iter().enumerate() {
            let actual = guard
                .stream_version(&w.target)
                .map_err(AtomicAppendError::Store)?;
            if actual != w.expected_version {
                return Err(AtomicAppendError::Conflict { index, actual });
            }
        }

        // Phase 2 — assign `$all` positions and stage frames (still no store mutation).
        let mut seq = guard.next_global_seq;
        // The position of the last event staged — the highest of the whole
        // batch, since `seq` is monotonic across every run (#330). `writes` is
        // non-empty and every run carries a head, so the loop always sets it.
        let mut last_assigned = seq;
        let mut staged_streams: Vec<(StreamKey, Vec<StoredFrame>)> =
            Vec::with_capacity(writes.len());
        let mut staged_global: Vec<(InMemoryAllPos, StreamKey, StoredFrame)> = Vec::new();
        for w in writes {
            let mut frames = Vec::with_capacity(w.batch().len().get());
            for env in w.batch() {
                let frame = encode_pending_to_frame(env).map_err(AtomicAppendError::Store)?;
                staged_global.push((seq, w.target.clone(), frame.clone()));
                frames.push(frame);
                last_assigned = seq;
                seq = seq.next().ok_or(AtomicAppendError::Store(
                    InMemoryStoreError::GlobalSeqOverflow,
                ))?;
            }
            staged_streams.push((w.target.clone(), frames));
        }

        // Phase 3 — commit: advance the counter, then global index, then
        // per-stream, all under the one lock still held.
        guard.next_global_seq = seq;
        for (pos, key, frame) in staged_global {
            guard.global_index.insert(pos, (key, frame));
        }
        for (key, frames) in staged_streams {
            guard.streams.entry(key).or_default().extend(frames);
        }
        drop(guard);

        // Wake subscribers parked on each touched stream (each wake also
        // bumps the `$all` generation).
        for w in writes {
            self.notifiers.wake(w.target.as_ref());
        }
        Ok(Some(last_assigned))
    }
}

#[cfg(test)]
mod provenance_tests {
    use super::*;

    #[test]
    fn unframeable_and_corrupt_variants_are_lasting_store_provenance() {
        let unframeable = InMemoryStoreError::Wire(wire::WireError::FrameLengthOverflow {
            header: 1,
            padding: 0,
            payload: usize::MAX,
        });
        assert_eq!(unframeable.provenance(), ErrorProvenance::Store);
        for lasting in [
            InMemoryStoreError::CorruptVersion,
            InMemoryStoreError::VersionOverflow,
            InMemoryStoreError::GlobalSeqOverflow,
        ] {
            assert_eq!(lasting.provenance(), ErrorProvenance::Store, "{lasting}");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod batch_config_tests {
    use super::*;
    use mnesis_store::batch::{BatchSize, DEFAULT_BATCH};

    #[test]
    fn default_store_uses_default_batch() {
        let store = InMemoryStore::new();
        assert_eq!(store.batch_size().get(), DEFAULT_BATCH);
    }

    #[test]
    fn with_batch_size_overrides_default() {
        let store = InMemoryStore::with_batch_size(BatchSize::new(8).unwrap());
        assert_eq!(store.batch_size().get(), 8);
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    clippy::as_conversions,
    reason = "test code"
)]
mod bounded_read_tests {
    use std::cell::Cell;

    use super::*;
    use futures::StreamExt;
    use mnesis_store::batch::BatchSize;
    use mnesis_store::envelope::pending_envelope;

    thread_local! {
        static COMPARISONS: Cell<usize> = const { Cell::new(0) };
    }

    pub fn record_comparison() {
        COMPARISONS.with(|count| count.set(count.get().checked_add(1).unwrap()));
    }

    #[tokio::test]
    async fn paged_reads_bound_prefix_search_work() {
        for count in [256u64, 512, 1024] {
            let store = InMemoryStore::with_batch_size(BatchSize::new(8).unwrap());
            let id = StreamKey::from_slice(b"work-count");
            seed(&store, &id, count).await;
            COMPARISONS.with(|work| work.set(0));
            let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
            let mut versions = Vec::new();
            while let Some(row) = stream.next().await {
                versions.push(row.unwrap().version().as_u64());
            }
            assert_eq!(versions, (1..=count).collect::<Vec<_>>());
            let work = COMPARISONS.with(Cell::get);
            let pages = usize::try_from(count / 8 + 1).unwrap();
            let bound = pages
                .checked_mul(usize::try_from(count.ilog2()).unwrap() + 2)
                .unwrap();
            assert!(
                work <= bound,
                "{count} rows: {work} comparisons exceeds {bound}"
            );
        }
    }

    fn env(v: u64) -> PendingEnvelope {
        pending_envelope(Version::new(v).unwrap())
            .event_type("E")
            .payload(vec![v as u8])
            .build()
            .unwrap()
    }

    async fn seed(store: &InMemoryStore, id: &StreamKey, count: u64) {
        for v in 1..=count {
            let expected = Version::new(v - 1);
            store
                .append(id, expected, PendingBatch::of(&env(v)))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn read_yields_all_events_across_refills() {
        let store = InMemoryStore::with_batch_size(BatchSize::new(4).unwrap());
        let id = StreamKey::from_slice(b"s");
        seed(&store, &id, 14).await;

        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = stream.next().await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, (1..=14).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn read_terminates_at_exact_batch_boundary() {
        let store = InMemoryStore::with_batch_size(BatchSize::new(4).unwrap());
        let id = StreamKey::from_slice(b"s");
        seed(&store, &id, 4).await;

        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = stream.next().await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, vec![1, 2, 3, 4]);
    }

    #[tokio::test]
    async fn read_empty_stream_yields_nothing() {
        let store = InMemoryStore::with_batch_size(BatchSize::new(4).unwrap());
        let id = StreamKey::from_slice(b"missing");
        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn read_from_midpoint_resumes_correctly() {
        let store = InMemoryStore::with_batch_size(BatchSize::new(3).unwrap());
        let id = StreamKey::from_slice(b"s");
        seed(&store, &id, 10).await;
        let mut stream = store
            .read_stream(&id, Version::new(6).unwrap())
            .await
            .unwrap();
        let mut seen = Vec::new();
        while let Some(item) = stream.next().await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, vec![6, 7, 8, 9, 10]);
    }

    #[tokio::test]
    async fn paging_observes_append_between_refills_and_stays_terminal() {
        let store = Arc::new(InMemoryStore::with_batch_size(BatchSize::new(2).unwrap()));
        let id = StreamKey::from_slice(b"concurrent-pages");
        seed(&store, &id, 4).await;
        let page_read = Arc::new(tokio::sync::Barrier::new(2));
        let appended = Arc::new(tokio::sync::Barrier::new(2));
        let reader_store = Arc::clone(&store);
        let reader_id = id.clone();
        let reader_page = Arc::clone(&page_read);
        let reader_appended = Arc::clone(&appended);
        let reader = tokio::spawn(async move {
            let mut stream = reader_store
                .read_stream(&reader_id, Version::INITIAL)
                .await
                .unwrap();
            let mut seen = Vec::new();
            for _ in 0..2 {
                seen.push(stream.next().await.unwrap().unwrap().version().as_u64());
            }
            reader_page.wait().await;
            reader_appended.wait().await;
            while let Some(row) = stream.next().await {
                seen.push(row.unwrap().version().as_u64());
            }
            (stream, seen)
        });
        page_read.wait().await;
        store
            .append(
                &id,
                Version::new(4),
                PendingBatch::new(&[env(5), env(6)]).unwrap(),
            )
            .await
            .unwrap();
        appended.wait().await;
        let (mut stream, seen) = reader.await.unwrap();
        assert_eq!(seen, vec![1, 2, 3, 4, 5, 6]);
        store
            .append(&id, Version::new(6), PendingBatch::of(&env(7)))
            .await
            .unwrap();
        assert!(stream.next().await.is_none());
        for from in [8, u64::MAX] {
            let mut absent = store
                .read_stream(&id, Version::new(from).unwrap())
                .await
                .unwrap();
            assert!(absent.next().await.is_none());
            assert!(absent.next().await.is_none());
        }
    }

    // Error paths in the unfold closure set `s.done = true` before returning
    // `Some((Err(_), s))`, so an errored stream goes terminal. In-memory frames
    // are always valid, so the error path can't be injected cheaply here; the
    // observable terminal property is the same one the fuse guarantees, so we
    // assert that a fully drained stream keeps returning `None`.
    #[tokio::test]
    async fn read_stays_none_after_exhaustion() {
        let store = InMemoryStore::with_batch_size(BatchSize::new(4).unwrap());
        let id = StreamKey::from_slice(b"s");
        seed(&store, &id, 5).await;
        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut count = 0u64;
        while let Some(item) = stream.next().await {
            item.unwrap();
            count += 1;
        }
        assert_eq!(count, 5);
        // Exhausted stream must keep returning None (fused), not panic or re-yield.
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    clippy::as_conversions,
    reason = "test code"
)]
mod global_read_tests {
    use super::*;
    use futures::StreamExt;
    use mnesis_store::envelope::pending_envelope;

    fn sk(s: &str) -> StreamKey {
        StreamKey::from_slice(s.as_bytes())
    }

    async fn append_one(
        store: &InMemoryStore,
        id: &str,
        version: u64,
        expected: Option<u64>,
        payload: &[u8],
    ) {
        let env = pending_envelope(Version::new(version).unwrap())
            .event_type("E")
            .payload(payload.to_vec())
            .build()
            .unwrap();
        store
            .append(
                &sk(id),
                expected.and_then(Version::new),
                PendingBatch::of(&env),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn read_all_carries_origin_stream_keys_in_position_order() {
        let store = InMemoryStore::new();
        // Interleave two streams so `$all` order spans both: a@1, b@1, a@2.
        append_one(&store, "a", 1, None, b"x").await;
        append_one(&store, "b", 1, None, b"y").await;
        append_one(&store, "a", 2, Some(1), b"z").await;

        let all = store.read_all(None).await.unwrap();
        let items: Vec<(InMemoryAllPos, StreamKey, PersistedEnvelope)> =
            all.map(Result::unwrap).collect().await;
        let positions: Vec<u64> = items.iter().map(|(pos, _, _)| pos.as_u64()).collect();
        assert_eq!(positions, vec![1, 2, 3], "$all yields append order");
        let keys: Vec<&[u8]> = items.iter().map(|(_, key, _)| key.as_bytes()).collect();
        assert_eq!(
            keys,
            vec![b"a".as_slice(), b"b".as_slice(), b"a".as_slice()],
            "$all items must carry the stream key they were appended to"
        );
    }

    #[tokio::test]
    async fn read_all_from_max_yields_empty() {
        // Defensive boundary (parity with fjall): nothing is strictly after
        // InMemoryAllPos::MAX, so the exclusive resume yields an empty stream —
        // no panic, no re-read of the ceiling event.
        let store = InMemoryStore::new();
        append_one(&store, "a", 1, None, b"x").await;
        let mut all = store
            .read_all(Some(InMemoryAllPos::new(u64::MAX).unwrap()))
            .await
            .unwrap();
        assert!(
            all.next().await.is_none(),
            "read_all(Some(MAX)) must yield nothing",
        );
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    clippy::as_conversions,
    reason = "test code"
)]
mod bounded_subscription_tests {
    use super::*;
    use futures::StreamExt;
    use mnesis_store::Store;
    use mnesis_store::batch::BatchSize;
    use mnesis_store::envelope::pending_envelope;
    use mnesis_store::{StepStreamExt, Subscription};

    fn env(v: u64) -> PendingEnvelope {
        pending_envelope(Version::new(v).unwrap())
            .event_type("E")
            .payload(vec![v as u8])
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn subscription_drains_many_batches_then_sees_new_event() {
        // batch_size 4; pre-seed 40 (10× batch_size backlog, 10 full refills), then push 1 live.
        let store = Store::new(InMemoryStore::with_batch_size(BatchSize::new(4).unwrap()));
        let id = StreamKey::from_slice(b"s");
        for v in 1..=40 {
            store
                .raw()
                .append(&id, Version::new(v - 1), PendingBatch::of(&env(v)))
                .await
                .unwrap();
        }

        let sub = Subscription::new(&store)
            .subscribe(&id, None)
            .unwrap()
            .events();
        futures::pin_mut!(sub);

        for expected in 1..=40u64 {
            let got = sub.next().await.unwrap().unwrap();
            assert_eq!(got.version().as_u64(), expected);
        }

        let store2 = store.clone();
        let id2 = id.clone();
        tokio::spawn(async move {
            store2
                .raw()
                .append(&id2, Version::new(40), PendingBatch::of(&env(41)))
                .await
                .unwrap();
        });
        let live = sub.next().await.unwrap().unwrap();
        assert_eq!(live.version().as_u64(), 41);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
#[allow(clippy::expect_used, reason = "test code")]
mod wake_source_tests {
    use super::*;
    use mnesis_store::envelope::pending_envelope;
    use mnesis_store::wake::{WakeRegistration, WakeSource};
    use std::time::Duration;
    use tokio::time::timeout;

    /// An `append` to a stream must wake a per-stream registration armed before
    /// the append — proving `InMemoryStore`'s `WakeSource` impl routes through
    /// the same `StreamNotifiers` that `append` wakes after a commit.
    #[tokio::test]
    async fn inmemory_wakes_registration_on_append() {
        let store = InMemoryStore::new();
        let id = StreamKey::from_slice(b"s");
        let reg = WakeSource::register(&store, Some(id.as_ref())).unwrap();
        let wait = reg.arm();
        let env = pending_envelope(Version::INITIAL)
            .event_type("E")
            .payload(b"x".to_vec())
            .build()
            .unwrap();
        store
            .append(&id, None, PendingBatch::of(&env))
            .await
            .unwrap();
        timeout(Duration::from_secs(5), wait)
            .await
            .expect("append must wake the registration");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod all_pos_tests {
    use super::InMemoryAllPos;
    use proptest::prelude::*;

    /// `u64` strategy anchoring the project-mandated boundaries (0, 1, MAX-1,
    /// MAX) alongside a uniform interior. The `- 1` are const-folded, so they
    /// do not trip `arithmetic_side_effects`.
    fn u64_with_boundaries() -> impl Strategy<Value = u64> {
        prop_oneof![
            1 => Just(0u64),
            1 => Just(1u64),
            1 => Just(u64::MAX - 1),
            1 => Just(u64::MAX),
            10 => any::<u64>(),
        ]
    }

    #[test]
    fn new_rejects_zero() {
        // 0 is unrepresentable: an InMemoryAllPos is always >= 1 (NonZeroU64).
        assert_eq!(InMemoryAllPos::new(0), None);
    }

    #[test]
    fn initial_is_one() {
        assert_eq!(InMemoryAllPos::INITIAL.as_u64(), 1);
        assert_eq!(InMemoryAllPos::new(1), Some(InMemoryAllPos::INITIAL));
    }

    #[test]
    fn next_overflows_at_max() {
        // No successor at the ceiling — mirrors fjall's GlobalSeq so the two
        // adapters share the exclusive-resume ceiling behaviour.
        let max = InMemoryAllPos::new(u64::MAX).unwrap();
        assert_eq!(max.next(), None);
    }

    #[test]
    fn next_one_below_max_reaches_max() {
        let near = InMemoryAllPos::new(u64::MAX - 1).unwrap();
        assert_eq!(near.next(), InMemoryAllPos::new(u64::MAX));
    }

    proptest! {
        #[test]
        fn new_round_trips_nonzero(v in u64_with_boundaries()) {
            if let Some(p) = InMemoryAllPos::new(v) {
                prop_assert_eq!(p.as_u64(), v);
            } else {
                prop_assert_eq!(v, 0);
            }
        }

        #[test]
        fn ord_matches_underlying_u64(a in u64_with_boundaries(), b in u64_with_boundaries()) {
            prop_assume!(a != 0 && b != 0);
            let pa = InMemoryAllPos::new(a).unwrap();
            let pb = InMemoryAllPos::new(b).unwrap();
            prop_assert_eq!(pa.cmp(&pb), a.cmp(&b));
        }

        #[test]
        fn next_is_successor_or_none_at_ceiling(v in u64_with_boundaries()) {
            prop_assume!(v != 0);
            let p = InMemoryAllPos::new(v).unwrap();
            if let Some(n) = p.next() {
                prop_assert_eq!(n.as_u64(), v.checked_add(1).unwrap());
            } else {
                prop_assert_eq!(v, u64::MAX);
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod stream_key_identity_tests {
    use super::*;
    use futures::StreamExt;
    use mnesis_store::envelope::pending_envelope;

    fn env(payload: &[u8]) -> PendingEnvelope {
        pending_envelope(Version::INITIAL)
            .event_type("E")
            .payload(payload.to_vec())
            .build()
            .unwrap()
    }

    async fn payloads(store: &InMemoryStore, id: &StreamKey) -> Vec<Vec<u8>> {
        let mut s = store.read_stream(id, Version::INITIAL).await.unwrap();
        let mut out = Vec::new();
        while let Some(item) = s.next().await {
            out.push(item.unwrap().payload().to_vec());
        }
        out
    }

    /// Bug probe (issue #281): two DISTINCT ids that render to the SAME lossy
    /// `Display` string — an **invalid-UTF-8** binary id `[0xff, 0xfe]` (which
    /// `StreamKey::Display` renders as the hex `"0xfffe"`) and the ASCII id
    /// `b"0xfffe"` equal to that rendering — must not collide. `[0xff, 0xfe]`
    /// is deliberately not valid UTF-8: valid-UTF-8 bytes would `Display` as the
    /// decoded text, not hex, and so would not collide. Keying the store by
    /// `id.to_string()` silently merged the two into one stream; keying by the
    /// `StreamKey` byte identity keeps them separate. This test FAILS (second
    /// append conflicts, or reads see the wrong payload) against the old
    /// `String`-keyed map.
    #[tokio::test]
    async fn distinct_ids_sharing_a_display_string_do_not_collide() {
        let binary = StreamKey::from_slice(&[0xff, 0xfe]);
        let text = StreamKey::from_slice(b"0xfffe");
        assert_eq!(
            binary.to_string(),
            text.to_string(),
            "precondition: the two ids share one Display string"
        );
        assert_ne!(binary, text, "but their byte identities differ");

        let store = InMemoryStore::new();
        // Each is a fresh stream (expected version None ⇒ empty): if they shared
        // a key, the second append would see current version 1 and conflict.
        store
            .append(&binary, None, PendingBatch::of(&env(b"BIN")))
            .await
            .unwrap();
        store
            .append(&text, None, PendingBatch::of(&env(b"TXT")))
            .await
            .unwrap();

        assert_eq!(payloads(&store, &binary).await, vec![b"BIN".to_vec()]);
        assert_eq!(payloads(&store, &text).await, vec![b"TXT".to_vec()]);
    }
}
