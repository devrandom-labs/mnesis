//! Store-level command receipts and ownership of a single stream.
//!
//! Scope command IDs to a stream (including its tenant namespace). An ID is
//! opaque. Its fingerprint must cover the canonical command identity, payload
//! and meaning, independently of the caller's current epoch or retry attempt.
//! Keep recorded outcomes for the lifetime of the stream. There is no expiry or
//! reuse of IDs. Outcome bytes have an explicit schema version and may contain
//! private application data. Authorize callers before exposing these methods.
//! Ownership transfers preserve records. Event-only exports contain neither
//! ownership nor receipts. To recover both, restore a consistent backup of the
//! entire backing store. Before reopening a restored history, isolate writers
//! that still hold epochs from the abandoned history. In-memory records live
//! for the store instance.

use core::future::Future;
use core::num::NonZeroU64;

use crate::error::{ErrorProvenance, StoreError};
use crate::{AppendError, Payload, PendingBatch, RawEventStore, SchemaVersion, StreamKey, Version};

mod policy;
pub use policy::{
    GuardedCommit, GuardedWrite, MAX_POLICY_BYTES, Policy, PolicyChange, PolicyInbox, PolicyRead,
    PolicyRevision, PolicyTooLarge, PolicyValue,
};

/// Caller-supplied stable identity and fingerprint. Storage keys use the ID
/// alone, within the stream. A different fingerprint is a distinct refusal.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct CommandKey {
    /// Opaque 32-byte command identifier.
    pub id: [u8; 32],
    /// Caller-supplied 32-byte digest of the command.
    pub fingerprint: [u8; 32],
}

/// Versioned application result, including encoded no-ops and rejections.
#[derive(Clone, PartialEq, Eq)]
pub struct CommandOutcome {
    /// Selects the application's decoder.
    pub schema: SchemaVersion,
    /// Opaque bytes, bounded by the store's normal payload limit.
    pub payload: Payload,
}

/// What the caller wants retained after the commit.
#[derive(Clone)]
pub enum Recording {
    /// Fence the write without retaining a command ID or outcome.
    Omit,
    /// Atomically retain this result and its original store receipt.
    Record {
        key: CommandKey,
        outcome: CommandOutcome,
    },
}

/// All changes proposed by one command to one stream.
pub struct CommandWrite<'a> {
    /// Epoch granted by a successful ownership transfer.
    pub epoch: NonZeroU64,
    /// Observed stream version, including for an eventless decision.
    pub expected: Option<Version>,
    /// Events to append, or none for a no-op or rejection.
    pub events: Option<PendingBatch<'a>>,
    /// Recovery policy for this command.
    pub recording: Recording,
}

/// The stream version after the operation and the position stamped by its
/// last event. An eventless operation has no position, even on a nonempty stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommandReceipt<P> {
    /// Version observed or committed.
    pub version: Option<Version>,
    /// Original append position, if any.
    pub position: Option<P>,
}

/// The original durable result of a recorded command.
#[derive(Clone, PartialEq, Eq)]
pub struct RecordedCommand<P> {
    /// Application result as originally recorded.
    pub outcome: CommandOutcome,
    /// Store receipt as originally returned.
    pub receipt: CommandReceipt<P>,
}

/// Result of one point lookup by stream and command ID.
#[must_use]
pub enum CommandLookup<P> {
    /// No record was present at the instant of lookup. An overlapping request
    /// could still commit. An unrecorded command leaves no evidence here.
    Missing,
    /// ID and fingerprint match the retained command.
    Recorded(RecordedCommand<P>),
    /// ID exists under a different fingerprint. Never expose its outcome.
    FingerprintMismatch,
}

/// Outcome of the atomic attempt, distinguished from an adapter I/O failure.
#[must_use]
pub enum CommandCommit<P> {
    /// This attempt committed.
    Committed(CommandReceipt<P>),
    /// An earlier attempt already committed this exact command.
    Replayed(RecordedCommand<P>),
    /// The recorded ID names another command.
    FingerprintMismatch,
    /// No new effects were committed under the submitted epoch.
    StaleAuthority { current: Option<NonZeroU64> },
}

/// Result of advancing a stream's authority by one epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum AuthorityChange {
    /// The new epoch was installed.
    Advanced(NonZeroU64),
    /// The observed epoch differs from the caller's expectation. This reports
    /// current state without granting ownership to the caller.
    Mismatch { current: Option<NonZeroU64> },
    /// All epochs have been used. Never wrap back to a valid old epoch.
    Exhausted,
}

impl AuthorityChange {
    /// Decide a guarded transfer inside the adapter's write transaction.
    pub fn compare(current: Option<NonZeroU64>, expected: Option<NonZeroU64>) -> Self {
        if current != expected {
            return Self::Mismatch { current };
        }
        current.map_or(Self::Advanced(NonZeroU64::MIN), |epoch| {
            epoch.checked_add(1).map_or(Self::Exhausted, Self::Advanced)
        })
    }
}

/// A failed inbox read or authority/policy write.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InboxError<E> {
    /// [`ErrorProvenance::NotApplied`]: the call was refused before it ran, or
    /// its transaction ended without a commit, for a passing cause. The same
    /// call may be repeated as it is.
    #[error("inbox call was not applied")]
    NotApplied(#[source] E),
    /// [`ErrorProvenance::Store`]: a write may have taken effect, or the cause
    /// is lasting. Reload before another decision.
    #[error("inbox storage failed")]
    Store(#[source] E),
}

impl<E: StoreError> InboxError<E> {
    /// Wrap an adapter error in the variant its provenance selects.
    #[must_use]
    pub fn from_store(error: E) -> Self {
        match error.provenance() {
            ErrorProvenance::NotApplied => Self::NotApplied(error),
            ErrorProvenance::Store => Self::Store(error),
        }
    }
}

/// Atomic command writes under stream ownership.
///
/// Implement only if the backend can serialize ownership transfer, stream
/// version checks, appends and recording.
/// Consumers requiring fencing must route all guarded commands through this
/// trait. An unrestricted raw append has no caller epoch.
///
/// For a recorded request, check for an existing record first. Returning an
/// exact replay is a read, even after a transfer. For an unseen ID or omitted
/// recording, require the current epoch and expected stream version. Commit
/// events and any outcome together. A refused write leaves neither behind.
/// Lost acknowledgement is uncertain. A recorded command can be resolved by
/// lookup or retried with the exact key without appending twice.
pub trait CommandInbox: RawEventStore {
    /// Compare and advance authority atomically. A new stream starts at one.
    fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> impl Future<Output = Result<AuthorityChange, InboxError<Self::Error>>> + Send;

    /// Read one original result without scanning events or consulting the epoch.
    fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> impl Future<Output = Result<CommandLookup<Self::AllPosition>, InboxError<Self::Error>>> + Send;

    /// Commit one command. A stream/version mismatch uses the ordinary
    /// optimistic append conflict, including for eventless decisions.
    fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> impl Future<Output = Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>>> + Send;
}

#[cfg(test)]
mod tests {
    use super::{AuthorityChange, MAX_POLICY_BYTES, PolicyChange, PolicyRevision, PolicyValue};
    use core::num::NonZeroU64;

    #[test]
    fn policy_value_and_revision_boundaries() {
        let value = PolicyValue::from_slice(&[7; MAX_POLICY_BYTES]).ok();
        assert_eq!(
            value.as_ref().map(PolicyValue::as_slice),
            Some(&[7; MAX_POLICY_BYTES][..])
        );
        assert_eq!(
            PolicyValue::from_slice(&[0; MAX_POLICY_BYTES + 1])
                .err()
                .map(|error| error.actual),
            Some(MAX_POLICY_BYTES + 1)
        );
        for raw in [NonZeroU64::MIN, NonZeroU64::MAX] {
            assert_eq!(PolicyRevision::new(raw).get(), raw.get());
        }
        let first = PolicyRevision::new(NonZeroU64::MIN);
        assert_eq!(
            PolicyChange::compare(None, None),
            PolicyChange::Applied(first)
        );
        let max = Some(PolicyRevision::new(NonZeroU64::MAX));
        assert_eq!(PolicyChange::compare(max, max), PolicyChange::Exhausted);
        assert_eq!(
            PolicyChange::compare(max, None),
            PolicyChange::Mismatch { current: max }
        );
    }

    #[test]
    fn final_epoch_cannot_wrap_or_be_reclaimed() {
        let max = Some(NonZeroU64::MAX);
        assert_eq!(
            AuthorityChange::compare(max, max),
            AuthorityChange::Exhausted
        );
        assert_eq!(
            AuthorityChange::compare(max, None),
            AuthorityChange::Mismatch { current: max }
        );
    }
}
