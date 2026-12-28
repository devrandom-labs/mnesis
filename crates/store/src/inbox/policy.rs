use core::future::Future;
use core::num::NonZeroU64;

use bytes::Bytes;

use super::{CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome, InboxError};
use crate::{AppendError, PendingBatch, StreamKey, Version};

/// Maximum length of the opaque policy stored for each stream.
pub const MAX_POLICY_BYTES: usize = 4_096;

/// Opaque, bounded policy bytes. Clones share the same allocation.
#[derive(Clone, PartialEq, Eq)]
pub struct PolicyValue(Bytes);

impl PolicyValue {
    /// Copy a policy after checking its length. Empty bytes are a present value.
    ///
    /// # Errors
    ///
    /// Returns the supplied length if it exceeds [`MAX_POLICY_BYTES`].
    pub fn from_slice(value: &[u8]) -> Result<Self, PolicyTooLarge> {
        if value.len() > MAX_POLICY_BYTES {
            return Err(PolicyTooLarge {
                actual: value.len(),
            });
        }
        Ok(Self(Bytes::copy_from_slice(value)))
    }

    /// Borrow the opaque bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

/// The proposed policy exceeds the store-wide policy size cap.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
#[error("policy length {actual} exceeds the {MAX_POLICY_BYTES}-byte limit")]
pub struct PolicyTooLarge {
    /// Length of the input in bytes.
    pub actual: usize,
}

/// A nonzero, stream-local revision that never repeats within a store history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolicyRevision(NonZeroU64);

impl PolicyRevision {
    /// Reconstruct a revision from its native stored representation.
    #[must_use]
    pub const fn new(revision: NonZeroU64) -> Self {
        Self(revision)
    }

    /// Read the numeric revision.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

/// The current revision and its opaque value.
#[derive(Clone)]
pub struct Policy {
    /// Revision to submit on a replacement or guarded write.
    pub revision: PolicyRevision,
    /// Current policy bytes.
    pub value: PolicyValue,
}

/// One consistent observation of a stream, independent of its history length.
#[must_use]
pub struct PolicyRead<P> {
    /// Current installed authority, if any.
    pub epoch: Option<NonZeroU64>,
    /// Current event head. An empty stream has no head.
    pub head: Option<Version>,
    /// Current installed policy, if any.
    pub policy: Option<Policy>,
    /// Point lookup result, present whenever a command key was supplied.
    pub command: Option<CommandLookup<P>>,
}

/// Result of comparing and advancing the stream policy revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum PolicyChange {
    /// The supplied value was installed at this revision.
    Applied(PolicyRevision),
    /// The expected revision differed from the observed revision.
    Mismatch { current: Option<PolicyRevision> },
    /// The expected revision matched the highest possible revision.
    Exhausted,
}

impl PolicyChange {
    /// Decide a policy replacement inside the adapter's writer transaction.
    pub fn compare(current: Option<PolicyRevision>, expected: Option<PolicyRevision>) -> Self {
        if current != expected {
            return Self::Mismatch { current };
        }
        current.map_or(Self::Applied(PolicyRevision(NonZeroU64::MIN)), |revision| {
            revision
                .0
                .checked_add(1)
                .map_or(Self::Exhausted, |next| Self::Applied(PolicyRevision(next)))
        })
    }
}

/// A command whose key is checked even if the result will be omitted.
pub struct GuardedWrite<'a> {
    /// Command ID and fingerprint to look up and optionally retain.
    pub key: CommandKey,
    /// Epoch granted by a successful ownership transfer.
    pub epoch: NonZeroU64,
    /// Event head observed during preparation.
    pub expected: Option<Version>,
    /// Events to append, or none for a no-op or rejection.
    pub events: Option<PendingBatch<'a>>,
    /// Outcome to retain with the original receipt, if requested.
    pub record: Option<CommandOutcome>,
}

/// Result of checking the policy, authority, head and original receipt.
#[must_use]
pub enum GuardedCommit<P> {
    /// Policy matched and the command reached the ordinary inbox checks.
    Checked(CommandCommit<P>),
    /// Policy differed. The refusing transaction captured this keyed view.
    StalePolicy(PolicyRead<P>),
    /// Policy and epoch matched, but the head was behind the submitted head.
    HeadRegressed { actual: Option<Version> },
}

/// Opt-in atomic policy and command operations on the existing inbox ledger.
///
/// Implement only if replacement, guarded writes, ordinary inbox writes and
/// appends can share the native stream transaction order. Callers authorize
/// access to policy and receipt bytes and interpret the opaque policy.
/// Legacy write paths remain available, so enforcement requires control of
/// write access. A coherent physical backup includes policy and receipts.
/// Event-only export carries events. Before restoring an older history,
/// isolate queued commands, old authority holders and policy issuers.
pub trait PolicyInbox: CommandInbox {
    /// Read policy, authority, head and an optional point receipt in one view.
    /// A supplied key produces a lookup even before authority is installed.
    /// Fingerprint mismatch withholds the outcome and receipt.
    fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> impl Future<Output = Result<PolicyRead<Self::AllPosition>, InboxError<Self::Error>>> + Send;

    /// Install if absent, or replace the exact expected revision.
    /// Every success advances the revision, including for identical bytes.
    /// An uncertain result can be reconciled by observing the current pair.
    fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> impl Future<Output = Result<PolicyChange, InboxError<Self::Error>>> + Send;

    /// Check the policy revision first. A mismatch returns a full keyed view.
    /// With a matching policy, check the epoch and head regression before
    /// looking for a receipt. A retained result wins over a forward head
    /// conflict. A miss at a forward head returns the observed head as a
    /// conflict. Only a miss at the submitted head can stage a command.
    ///
    /// A successfully omitted command leaves no receipt. After a lost reply,
    /// a lookup miss cannot establish whether that command had effects.
    fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> impl Future<Output = Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>>> + Send;
}
