use mnesis::ErrorId;
use mnesis_store::envelope::EnvelopeError;
use mnesis_store::error::{ErrorProvenance, StoreError};
use thiserror::Error;

/// Format a `Display` value into a stack-allocated reason label, truncating
/// at 128 bytes on a char boundary with a trailing `…` if it overflows
/// (truncation is visually signalled, per CLAUDE.md).
pub fn reason_label(value: &impl std::fmt::Display) -> ErrorId<128> {
    ErrorId::from_display(value)
}

/// Errors produced by the fjall event store adapter.
///
/// Intentionally stack-allocated (~208 bytes) for IoT/embedded targets.
/// All diagnostic fields use [`ErrorId`] — no heap allocation on error paths.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum FjallError {
    /// A blocking worker could not be created.
    #[error("cannot spawn Fjall I/O worker: {0}")]
    WorkerSpawn(#[source] std::io::Error),
    /// The export deadline driver could not be initialized.
    #[cfg(feature = "export")]
    #[error("cannot initialize Fjall export timer: {0}")]
    WorkerTimer(#[source] std::io::Error),
    /// Unique export-view identifiers are exhausted; reopen the store.
    #[cfg(feature = "export")]
    #[error("Fjall export session identifier overflow")]
    ExportSessionIdOverflow,
    /// The worker stopped accepting jobs.
    #[error("Fjall worker queue closed: {0}")]
    WorkerQueueClosed(#[source] tokio::sync::mpsc::error::SendError<()>),
    /// The worker terminated without returning a result.
    #[error("Fjall worker response canceled: {0}")]
    WorkerResponseCanceled(#[source] futures::channel::oneshot::Canceled),
    /// A storage operation panicked; its write outcome may be uncertain.
    #[error("Fjall worker operation panicked: {message}")]
    WorkerPanicked { message: ErrorId<128> },
    /// Explicit close requires all other store/scan handles to be released.
    #[error("cannot close Fjall: {count} worker handles observed; release other handles first")]
    OutstandingHandles { count: usize },
    /// All configured cursor/cleanup slots are occupied, or the worker closed.
    #[error("cannot admit Fjall scan: {0}")]
    ScanCapacity(#[source] tokio::sync::mpsc::error::TrySendError<()>),
    /// Serialized scan batch length overflowed.
    #[error("scan byte count overflow")]
    ScanLengthOverflow,
    /// A nonempty legacy database has no layout/completeness manifest.
    #[error("nonempty database has no Mnesis layout manifest; explicit migration is required")]
    UnmarkedDatabase,

    /// Persisted adapter manifest is malformed.
    #[error("invalid Mnesis layout manifest")]
    InvalidManifest,

    /// The database was written using a layout this adapter cannot read.
    #[error("unsupported Mnesis layout version {version}")]
    UnsupportedLayout { version: u8 },

    /// Requested index mode differs from the database's persisted configuration.
    #[error(
        "index mode mismatch: stored {stored:?}, requested {requested:?}; explicit migration is required"
    )]
    IndexModeMismatch {
        stored: crate::AllIndex,
        requested: crate::AllIndex,
    },

    /// Input key is empty or exceeds the limit for its storage layout.
    #[error("invalid key length: {len} bytes (expected 1..={max})")]
    InvalidKey { len: usize, max: usize },

    /// State plus its header exceeds the engine's u32 value limit.
    #[error("state payload too large: {payload} bytes plus {header}-byte header")]
    StateTooLarge { payload: usize, header: usize },

    /// No new persistent command namespace can be assigned.
    #[error("command stream namespaces exhausted")]
    CommandScopeExhausted,

    /// A stored command outcome violates the portable value contract.
    #[error("invalid stored command outcome: {0}")]
    CommandOutcome(#[source] mnesis_store::value::ValueError),

    /// Fjall I/O or internal database error.
    #[error("fjall error: {0}")]
    Io(#[from] fjall::Error),

    /// Stored value has corrupt or unrecognizable byte layout.
    #[error("corrupt value in stream '{stream_id}' at version {version:?}")]
    CorruptValue {
        stream_id: ErrorId,
        version: Option<u64>,
    },

    /// Persisted envelope failed integrity validation on read.
    ///
    /// Distinguishes envelope-level corruption (UTF-8, ranges, `schema_version`)
    /// from wire-format-level corruption (`CorruptValue`).
    #[error("envelope integrity error in stream '{stream_id}' at version {version}")]
    EnvelopeCorrupt {
        stream_id: ErrorId,
        version: u64,
        #[source]
        source: EnvelopeError,
    },

    /// Stream metadata has wrong byte size.
    #[error("corrupt metadata for stream '{stream_id}'")]
    CorruptMeta { stream_id: ErrorId },

    /// Invalid input on the write path (e.g. event type name too long).
    ///
    /// Distinct from `CorruptValue` which indicates already-persisted data
    /// is unreadable. This error fires before any data is written.
    #[error("invalid input for stream '{stream_id}' at version {version}: {reason}")]
    InvalidInput {
        stream_id: ErrorId,
        version: u64,
        reason: ErrorId<128>,
    },

    /// Event version would overflow `u64::MAX`.
    #[error("version overflow: cannot advance past u64::MAX")]
    VersionOverflow,

    /// The store-global sequence counter would overflow `u64::MAX`.
    #[error("global sequence overflow: cannot advance past u64::MAX")]
    GlobalSeqOverflow,

    /// `read_all` was called on a store built with
    /// [`AllIndex::Disabled`](crate::AllIndex): it maintains no `$all` index, so
    /// there is nothing to read. Append + per-stream reads still work; this is
    /// the deliberate produce-and-sync configuration, not a failure.
    #[error("the $all index is disabled on this store (AllIndex::Disabled)")]
    AllIndexDisabled,

    /// Failed to register a per-stream subscription wake handle.
    ///
    /// Surfaces [`NotifyError`](mnesis_wake::NotifyError) from the
    /// wake registry — in practice only the unreachable subscriber-count
    /// overflow.
    #[error("subscription wake registration failed")]
    Subscription(#[from] mnesis_wake::NotifyError),
}

impl StoreError for FjallError {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::Subscription(source) => source.provenance(),
            // Admission refused the call before the worker saw it, for a passing cause.
            Self::WorkerQueueClosed(_) | Self::ScanCapacity(_) => ErrorProvenance::NotApplied,
            // The worker may have run the job, or the engine failed locally.
            Self::WorkerResponseCanceled(_)
            | Self::WorkerPanicked { .. }
            | Self::Io(_)
            // Damage or an incompatible layout.
            | Self::UnmarkedDatabase
            | Self::InvalidManifest
            | Self::UnsupportedLayout { .. }
            | Self::IndexModeMismatch { .. }
            | Self::CommandOutcome(_)
            | Self::CorruptValue { .. }
            | Self::EnvelopeCorrupt { .. }
            | Self::CorruptMeta { .. }
            // Lasting: the same call meets the same limit, input bound or setting again.
            | Self::InvalidInput { .. }
            | Self::InvalidKey { .. }
            | Self::StateTooLarge { .. }
            | Self::WorkerSpawn(_)
            | Self::OutstandingHandles { .. }
            | Self::ScanLengthOverflow
            | Self::CommandScopeExhausted
            | Self::VersionOverflow
            | Self::GlobalSeqOverflow
            | Self::AllIndexDisabled => ErrorProvenance::Store,
            #[cfg(feature = "export")]
            Self::WorkerTimer(_) | Self::ExportSessionIdOverflow => ErrorProvenance::Store,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod tests {
    use super::*;
    use mnesis_store::AppendError;
    use mnesis_store::checkpoint::CheckpointError;
    use mnesis_store::inbox::InboxError;
    use mnesis_store::table::{TableBatchesError, TableError};
    use mnesis_wake::NotifyError;
    use tokio::sync::mpsc::error::{SendError, TrySendError};

    /// Every variant that can be built without a live engine, with its class.
    fn classified() -> Vec<(fn() -> FjallError, ErrorProvenance)> {
        use ErrorProvenance::{NotApplied, Store};
        vec![
            (|| FjallError::WorkerQueueClosed(SendError(())), NotApplied),
            (
                || FjallError::ScanCapacity(TrySendError::Full(())),
                NotApplied,
            ),
            (
                || FjallError::ScanCapacity(TrySendError::Closed(())),
                NotApplied,
            ),
            (
                || FjallError::InvalidInput {
                    stream_id: ErrorId::from_display(&"s"),
                    version: 1,
                    reason: reason_label(&"r"),
                },
                Store,
            ),
            (|| FjallError::InvalidKey { len: 0, max: 1 }, Store),
            (
                || FjallError::StateTooLarge {
                    payload: 1,
                    header: 1,
                },
                Store,
            ),
            (
                || FjallError::Subscription(NotifyError::SubscriberOverflow),
                NotApplied,
            ),
            (
                || FjallError::WorkerSpawn(std::io::Error::other("spawn")),
                Store,
            ),
            (
                || FjallError::WorkerResponseCanceled(futures::channel::oneshot::Canceled),
                Store,
            ),
            (
                || FjallError::WorkerPanicked {
                    message: reason_label(&"p"),
                },
                Store,
            ),
            (|| FjallError::OutstandingHandles { count: 2 }, Store),
            (|| FjallError::ScanLengthOverflow, Store),
            (|| FjallError::UnmarkedDatabase, Store),
            (|| FjallError::InvalidManifest, Store),
            (|| FjallError::UnsupportedLayout { version: 9 }, Store),
            (
                || FjallError::IndexModeMismatch {
                    stored: crate::AllIndex::Denormalized,
                    requested: crate::AllIndex::Disabled,
                },
                Store,
            ),
            (|| FjallError::CommandScopeExhausted, Store),
            (|| FjallError::Io(fjall::Error::Poisoned), Store),
            (
                || FjallError::CorruptValue {
                    stream_id: ErrorId::from_display(&"s"),
                    version: None,
                },
                Store,
            ),
            (
                || FjallError::CorruptMeta {
                    stream_id: ErrorId::from_display(&"s"),
                },
                Store,
            ),
            (|| FjallError::VersionOverflow, Store),
            (|| FjallError::GlobalSeqOverflow, Store),
            (|| FjallError::AllIndexDisabled, Store),
        ]
    }

    #[test]
    fn variant_equals_provenance() {
        for (build, expected) in classified() {
            let name = format!("{:?}", build());
            assert_eq!(build().provenance(), expected, "{name}");
            let not_applied = expected == ErrorProvenance::NotApplied;
            let chosen = [
                matches!(TableError::from_store(build()), TableError::NotApplied(_)),
                matches!(
                    TableBatchesError::from_store(build()),
                    TableBatchesError::NotApplied(_)
                ),
                matches!(
                    CheckpointError::from_store(build()),
                    CheckpointError::NotApplied(_)
                ),
                matches!(AppendError::from_store(build()), AppendError::NotApplied(_)),
                matches!(InboxError::from_store(build()), InboxError::NotApplied(_)),
            ];
            assert_eq!(chosen, [not_applied; 5], "{name}");
        }
    }

    /// Verify `FjallError` satisfies the bounds required by `RawEventStore::Error`.
    #[test]
    fn satisfies_error_send_sync_static() {
        fn assert_bounds<T: std::error::Error + Send + Sync + 'static>() {}
        assert_bounds::<FjallError>();
    }

    /// Defensive boundary: an over-long stream id in the `ErrorId<64>` field
    /// renders truncated and `…`-suffixed through the error's `Display`.
    #[test]
    fn corrupt_value_display_truncates_overlong_stream_id() {
        let err = FjallError::CorruptValue {
            stream_id: ErrorId::from_display(&"s".repeat(200)),
            version: Some(7),
        };
        let msg = err.to_string();
        assert!(msg.contains('…'), "display must signal truncation: {msg}");
        // The 64-byte label plus the surrounding format text — never the full
        // 200-byte id.
        assert!(!msg.contains(&"s".repeat(100)));
    }

    /// Defensive boundary: the `reason` field is `ErrorId<128>` (a wider cap
    /// than the 64-byte stream-id labels); an over-long reason truncates at
    /// 128 bytes with a trailing `…`, surfaced via `reason_label`.
    #[test]
    fn invalid_input_display_truncates_overlong_reason() {
        let reason = reason_label(&"r".repeat(400));
        assert!(reason.as_str().len() <= 128);
        assert!(reason.as_str().ends_with('…'));

        let err = FjallError::InvalidInput {
            stream_id: ErrorId::from_display(&"stream-1"),
            version: 3,
            reason,
        };
        let msg = err.to_string();
        assert!(
            msg.contains("stream-1"),
            "display must carry stream id: {msg}"
        );
        assert!(
            msg.contains('…'),
            "display must signal reason truncation: {msg}"
        );
    }
}
