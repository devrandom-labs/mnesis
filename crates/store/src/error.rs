use core::convert::Infallible;

use mnesis::{ErrorId, KernelError, Version};
use thiserror::Error;

/// Whether a store failure is worth repeating.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorProvenance {
    /// Nothing was changed and the failure says nothing about the stored data.
    /// The same call may be repeated.
    NotApplied,
    /// A write may have taken effect, or the cause is lasting: damaged data, a
    /// schema or permission mismatch, a refused constraint.
    Store,
}

/// An adapter's error, able to say whether its call can simply be repeated.
///
/// [`NotApplied`](ErrorProvenance::NotApplied) is a claim callers act on by
/// retrying, so an adapter makes it only when it can prove both halves:
/// nothing was written, and the cause belongs to a listed class that can pass
/// without anyone repairing the store. "Nothing was written" is not enough by
/// itself: a missing table, an undecodable row, or a caller's own invalid key,
/// oversized payload or violated constraint also writes nothing, yet repeating
/// the same call would repeat the failure for ever, so its provenance is
/// [`Store`](ErrorProvenance::Store).
///
/// An adapter decides in this one place, with an exhaustive match over its own
/// variants, and builds [`TableError`](crate::TableError),
/// [`CheckpointError`](crate::checkpoint::CheckpointError), [`AppendError`] and
/// [`InboxError`](crate::inbox::InboxError) through their `from_store`, so the
/// variant always equals the provenance.
///
/// This is not the repository facade's error; that is [`RepositoryError`].
pub trait StoreError: core::error::Error + Send + Sync + 'static {
    /// [`Store`](ErrorProvenance::Store) unless the adapter can prove
    /// [`NotApplied`](ErrorProvenance::NotApplied).
    fn provenance(&self) -> ErrorProvenance;
}

/// An error that cannot occur needs an answer only for the type checker; it is
/// the cautious one.
impl StoreError for Infallible {
    fn provenance(&self) -> ErrorProvenance {
        ErrorProvenance::Store
    }
}

/// Errors from the event store layer.
///
/// Generic over adapter (`A`), encode (`EncErr`), and decode (`DecErr`) error
/// types — zero allocation, no `Box<dyn Error>`.
///
/// `EncErr` and `DecErr` are independent so write-only and read-only codecs
/// can each set the unused side to `Infallible`. For the common case where
/// a single underlying format powers both directions, the implementor picks
/// the same `Error` associated type on both `Encode` and `Decode` impls and
/// `EncErr == DecErr` falls out without a where-clause.
///
/// Upcast errors are *not* part of this type — the no-upcaster
/// [`load`](crate::Repository::load) / [`save`](crate::Repository::save)
/// path can't produce them. When the user calls
/// [`EventStore::load_with`](crate::EventStore::load_with) (passing an
/// upcast function), the result wraps `RepositoryError` in
/// [`LoadWithError`] alongside the user's upcast error type.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RepositoryError<A, EncErr, DecErr> {
    /// Optimistic concurrency conflict.
    #[error(
        "concurrency conflict on stream '{stream_id}': expected version {expected:?}, actual {actual:?}"
    )]
    Conflict {
        stream_id: ErrorId,
        expected: Option<Version>,
        actual: Option<Version>,
    },

    /// Stream not found.
    #[error("stream '{stream_id}' not found")]
    StreamNotFound { stream_id: ErrorId },

    /// Database adapter failure.
    #[error("adapter error: {0}")]
    Adapter(#[source] A),

    /// Serialization failure on the write path.
    #[error("encode error: {0}")]
    Encode(#[source] EncErr),

    /// Deserialization failure on the read path.
    #[error("decode error: {0}")]
    Decode(#[source] DecErr),

    /// Kernel error during replay (e.g. version mismatch, rehydration limit).
    #[error("kernel error: {0}")]
    Kernel(#[from] KernelError),

    /// Version overflow: cannot advance past `u64::MAX`.
    #[error("version overflow: cannot advance past u64::MAX")]
    VersionOverflow,

    /// Failure while synthesizing a fresh envelope for codec decode.
    ///
    /// Reachable only from upcaster-driven paths
    /// ([`EventStore::load_with`](crate::EventStore::load_with)):
    /// after the user's upcast transforms the event, a fresh aligned
    /// envelope is built from the transformed event type, schema and payload via
    /// [`PersistedEnvelope::for_transformed_decode`](crate::PersistedEnvelope::for_transformed_decode).
    /// The build can fail at the value-newtype boundary (oversize
    /// `event_type`/`payload`), the wire encode (`FrameLengthOverflow`),
    /// or the envelope construction (range invariants).
    #[error("envelope synthesis error: {0}")]
    EnvelopeSynthesis(#[source] crate::envelope::ForDecodeError),

    /// Envelope construction rejected user-supplied bytes
    /// (payload exceeded its size cap, or another value-newtype invariant).
    ///
    /// Raised on the save path when an encoded payload violates the
    /// invariants enforced by the [`PendingEnvelope`](crate::PendingEnvelope)
    /// builder. The schema-version-zero case is not reachable from the
    /// typed-repository save path because `SchemaVersion` is constructed
    /// from `NonZeroU32`.
    #[error("envelope error: {0}")]
    Envelope(#[from] crate::envelope::EnvelopeError),
}

impl<A, EncErr, DecErr> RepositoryError<A, EncErr, DecErr> {
    /// Returns `true` if this is an optimistic-concurrency [`Conflict`].
    ///
    /// [`Conflict`] is the one error the store can assert a *semantic* fact
    /// about that the consumer cannot infer otherwise: the expected version
    /// was stale, so reloading the aggregate and re-running the (pure,
    /// side-effect-free) decision will likely succeed. It is the natural
    /// predicate for a consumer-owned retry loop — e.g. a supervising actor
    /// retrying load → handle → save, or a `tower::retry::Policy` /
    /// `backon` `.when(|e| e.is_conflict())`.
    ///
    /// mnesis deliberately ships no retry machinery: classifying *other*
    /// errors as retryable (transient adapter I/O, say) needs context only
    /// the consumer has, and the loop, backoff, and sleep are runtime
    /// concerns. This predicate is the entire retry-facing surface.
    ///
    /// [`Conflict`]: RepositoryError::Conflict
    #[must_use]
    pub const fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict { .. })
    }
}

/// Errors from the with-upcaster load path.
///
/// Returned by [`EventStore::load_with`](crate::EventStore::load_with).
/// Wraps the error sources [`RepositoryError`] carries plus the
/// user-supplied transformation and original-verification error types.
///
/// `LoadWithError` separates store, transformation and original-verification
/// errors. The `From<RepositoryError<A, EncErr, DecErr>>` impl lets the
/// `?` operator promote a `RepositoryError` into the wider variant inside a
/// `load_with` body without manual matching.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum LoadWithError<A, EncErr, DecErr, UpErr, VerifyErr = Infallible> {
    /// All non-upcast errors — wrapped verbatim from the no-upcaster path.
    #[error(transparent)]
    Store(#[from] RepositoryError<A, EncErr, DecErr>),

    /// Upcast function failure — carries the user-supplied error verbatim.
    /// No wrapper is applied; encode diagnostic context (event type, schema
    /// version) in your own error type if needed.
    #[error("upcast error: {0}")]
    Upcast(#[source] UpErr),

    /// Verification of the original persisted envelope failed before upcasting.
    #[error("original event verification error: {0}")]
    Verification(#[source] VerifyErr),
}

impl<A, EncErr, DecErr, UpErr, VerifyErr> From<KernelError>
    for LoadWithError<A, EncErr, DecErr, UpErr, VerifyErr>
{
    fn from(err: KernelError) -> Self {
        Self::Store(RepositoryError::Kernel(err))
    }
}

/// Structured error from [`RawEventStore::append`](crate::RawEventStore::append).
///
/// Separates concurrency conflicts (a normal, expected condition in
/// optimistic concurrency) from adapter-level failures (I/O, connection).
/// This lets the `EventStore` facade map conflicts to
/// [`RepositoryError::Conflict`] without opaque wrapping.
/// A conflict's `actual` is an optional head observation. `None` can mean an
/// empty stream or an unobserved head after a concurrent constraint collision.
/// Reload to establish the current head; do not infer an empty stream from it.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AppendError<E> {
    /// Optimistic concurrency conflict — expected version doesn't match.
    #[error(
        "concurrency conflict on '{stream_id}': expected version {expected:?}, actual {actual:?}"
    )]
    Conflict {
        stream_id: ErrorId,
        expected: Option<Version>,
        actual: Option<Version>,
    },
    /// [`ErrorProvenance::NotApplied`]: the append was refused before it ran,
    /// or its transaction ended without a commit, for a passing cause. The
    /// same call may be repeated as it is.
    #[error("append was not applied: {0}")]
    NotApplied(#[source] E),
    /// [`ErrorProvenance::Store`]: the append may have taken effect, or the
    /// cause is lasting. Reload before another decision.
    #[error("store error: {0}")]
    Store(#[source] E),
}

impl<E: StoreError> AppendError<E> {
    /// Wrap an adapter error in the variant its provenance selects.
    #[must_use]
    pub fn from_store(error: E) -> Self {
        match error.provenance() {
            ErrorProvenance::NotApplied => Self::NotApplied(error),
            ErrorProvenance::Store => Self::Store(error),
        }
    }
}

/// Neutral result of validating the append contract
/// ([`validate_append_versions`](crate::store::validate_append_versions)). Adapters map this into their own
/// `AppendError<E>` at the boundary (rule 3: one variant per failure domain).
///
/// `VersionOverflow` is never a retry-eligible `Conflict` — it maps to
/// `AppendError::Store(..)`, never `AppendError::Conflict`.
///
/// Unlike the terminal error enums in this module ([`AppendError`],
/// [`RepositoryError`]), this type is deliberately **exhaustive** (no
/// `#[non_exhaustive]`): it is a *closed translation contract*, not an error a
/// user receives. Every adapter maps it total-ly into its own `AppendError` at
/// the crate boundary (`mnesis-inmemory`, `mnesis-fjall`, `mnesis-postgres`
/// each have exactly one 2-arm `match`). A new variant here is a new class of
/// append-validation failure that adapters MUST translate; the compile-time
/// break that exhaustiveness forces is the intended safeguard — `#[non_exhaustive]`
/// would convert it into a silent `_`-arm mis-map with no correct neutral target.
#[derive(Debug, Error)]
pub enum AppendValidationError {
    /// Optimistic-concurrency or non-sequential-version conflict.
    #[error("append conflict on '{stream_id}': expected {expected:?}, actual {actual:?}")]
    Conflict {
        stream_id: ErrorId,
        expected: Option<Version>,
        actual: Option<Version>,
    },
    /// The stream version sequence would advance past `u64::MAX`.
    #[error("stream version overflow at u64::MAX")]
    VersionOverflow,
}
