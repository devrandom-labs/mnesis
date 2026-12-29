//! Saga saves whose outcome the store did not report.
//!
//! A commit can succeed although its answer is lost: the adapter returns an
//! unknown outcome, or the caller drops the save. The saga's own events are then
//! durable, but nobody received the intents they project. The next delivery of
//! the trigger finds a saga that already reacted, which looks exactly like a
//! trigger that never needed a reaction. Remembering the attempt is what tells
//! the two apart.
//!
//! The memory lives in one repository value. It does not survive a restart and
//! is not shared between repositories. Without `std` there is no lock to guard
//! it with, and nothing is remembered.

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::any::TypeId;
#[cfg(feature = "std")]
use std::collections::HashMap;
#[cfg(feature = "std")]
use std::sync::{MutexGuard, PoisonError};

use mnesis::Version;

use crate::envelope::{PendingBatch, PendingEnvelope, PersistedEnvelope};
use crate::stream_id::StreamKey;

/// The exact batch one saga save tried to append.
#[derive(Debug)]
pub struct Attempt {
    stream: StreamKey,
    #[cfg_attr(
        not(feature = "std"),
        allow(
            dead_code,
            reason = "only a remembered attempt is looked up by trigger"
        )
    )]
    trigger: TypeId,
    head: PendingEnvelope,
    tail: Vec<PendingEnvelope>,
}

/// What the stream says about an [`Attempt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
    /// Every event is stored as attempted.
    Committed,
    /// Another write holds one of its versions, and appends are atomic.
    Superseded,
    /// The stream ends before the attempt does. The write may still land.
    Pending,
}

impl Attempt {
    pub const fn new(
        stream: StreamKey,
        trigger: TypeId,
        head: PendingEnvelope,
        tail: Vec<PendingEnvelope>,
    ) -> Self {
        Self {
            stream,
            trigger,
            head,
            tail,
        }
    }

    const fn batch(&self) -> PendingBatch<'_> {
        PendingBatch::from_parts(&self.head, self.tail.as_slice())
    }

    pub const fn first_version(&self) -> Version {
        self.head.version()
    }

    pub fn last_version(&self) -> Version {
        self.batch().last().version()
    }

    pub const fn len(&self) -> usize {
        self.batch().len().get()
    }

    /// Compare with the events stored from [`first_version`](Self::first_version).
    pub fn evidence(&self, stored: &[PersistedEnvelope]) -> Evidence {
        let same = |(attempted, found): (&PendingEnvelope, &PersistedEnvelope)| {
            attempted.version() == found.version()
                && attempted.event_type() == found.event_type()
                && attempted.schema_version() == found.schema_version()
                && attempted.metadata() == found.metadata()
                && attempted.payload() == found.payload()
        };
        if !self.batch().iter().zip(stored).all(same) {
            Evidence::Superseded
        } else if stored.len() < self.len() {
            Evidence::Pending
        } else {
            Evidence::Committed
        }
    }
}

#[cfg(feature = "std")]
type Streams = HashMap<StreamKey, Vec<Arc<Attempt>>>;

#[cfg(feature = "std")]
#[allow(
    clippy::disallowed_types,
    reason = "an attempt is recorded in `Drop`, which cannot await, and this crate has no parking_lot; \
              the lock is never held across an await"
)]
type SharedStreams = std::sync::Mutex<Streams>;

/// The attempts of one repository that may have committed unseen.
#[derive(Debug, Default)]
pub struct Unconfirmed {
    #[cfg(feature = "std")]
    streams: SharedStreams,
}

#[cfg(feature = "std")]
impl Unconfirmed {
    /// No code that can panic runs under the lock, so a poisoned map is whole.
    fn streams(&self) -> MutexGuard<'_, Streams> {
        self.streams.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn record(&self, attempt: Attempt) {
        self.streams()
            .entry(attempt.stream.clone())
            .or_default()
            .push(Arc::new(attempt));
    }

    fn retain(&self, stream: &StreamKey, keep: impl Fn(&Arc<Attempt>) -> bool) {
        let mut streams = self.streams();
        if let Some(attempts) = streams.get_mut(stream) {
            attempts.retain(keep);
            if attempts.is_empty() {
                streams.remove(stream);
            }
        }
    }

    /// Attempts of this trigger type that a saga at `head` could contain, oldest
    /// first.
    pub fn attempts(
        &self,
        stream: &StreamKey,
        trigger: TypeId,
        head: Version,
    ) -> Vec<Arc<Attempt>> {
        self.streams()
            .get(stream)
            .into_iter()
            .flatten()
            .filter(|attempt| attempt.trigger == trigger && attempt.last_version() <= head)
            .map(Arc::clone)
            .collect()
    }
}

#[cfg(not(feature = "std"))]
#[allow(
    clippy::unused_self,
    clippy::needless_pass_by_value,
    clippy::missing_const_for_fn,
    reason = "mirrors the std implementation, which has a lock to use"
)]
impl Unconfirmed {
    fn record(&self, _attempt: Attempt) {}

    fn retain(&self, _stream: &StreamKey, _keep: impl Fn(&Arc<Attempt>) -> bool) {}

    pub fn attempts(
        &self,
        _stream: &StreamKey,
        _trigger: TypeId,
        _head: Version,
    ) -> Vec<Arc<Attempt>> {
        Vec::new()
    }
}

impl Unconfirmed {
    /// Watch an attempt that is about to be appended.
    pub const fn watch(&self, attempt: Attempt) -> Watched<'_> {
        Watched {
            unconfirmed: self,
            attempt: Some(attempt),
        }
    }

    /// Forget an attempt whose outcome is now known.
    pub fn forget(&self, attempt: &Arc<Attempt>) {
        self.retain(&attempt.stream, |other| !Arc::ptr_eq(other, attempt));
    }
}

/// An append in progress. Dropping it, also by cancellation or a panic, records
/// the attempt unless its outcome was reported first.
pub struct Watched<'a> {
    unconfirmed: &'a Unconfirmed,
    attempt: Option<Attempt>,
}

impl Watched<'_> {
    /// The store reported that nothing was written.
    pub fn not_applied(mut self) {
        self.attempt = None;
    }

    /// The store reported the commit. Earlier attempts at the same versions
    /// therefore did not commit.
    pub fn committed(mut self) {
        if let Some(attempt) = self.attempt.take() {
            self.unconfirmed.retain(&attempt.stream, |other| {
                other.first_version() < attempt.first_version()
            });
        }
    }
}

impl Drop for Watched<'_> {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt.take() {
            self.unconfirmed.record(attempt);
        }
    }
}

#[cfg(all(test, feature = "std"))]
#[allow(clippy::unwrap_used, reason = "test code")]
mod tests {
    use super::*;
    use crate::envelope::pending_envelope;
    use crate::value::SchemaVersion;

    const fn version(raw: u64) -> Version {
        Version::new(raw).unwrap()
    }

    fn envelope(raw: u64, payload: &'static [u8]) -> PendingEnvelope {
        pending_envelope(version(raw))
            .event_type("E")
            .payload(payload)
            .build()
            .unwrap()
    }

    fn stored(raw: u64, payload: &[u8]) -> PersistedEnvelope {
        let end = u32::try_from(payload.len())
            .unwrap()
            .checked_add(1)
            .unwrap();
        PersistedEnvelope::try_new(
            version(raw),
            [b"E".as_slice(), payload].concat().into(),
            SchemaVersion::INITIAL,
            0..1,
            1..end,
            None,
        )
        .unwrap()
    }

    fn attempt(first: u64) -> Attempt {
        let second = first.checked_add(1).unwrap();
        Attempt::new(
            StreamKey::from_slice(b"saga"),
            TypeId::of::<u8>(),
            envelope(first, b"one"),
            vec![envelope(second, b"two")],
        )
    }

    fn firsts(log: &Unconfirmed, trigger: TypeId, head: u64) -> Vec<u64> {
        log.attempts(&StreamKey::from_slice(b"saga"), trigger, version(head))
            .iter()
            .map(|a| a.first_version().as_u64())
            .collect()
    }

    #[test]
    fn evidence_needs_every_stored_event_to_match() {
        let tried = attempt(3);
        let (one, two) = (stored(3, b"one"), stored(4, b"two"));
        assert_eq!(
            tried.evidence(&[one.clone(), two.clone()]),
            Evidence::Committed
        );
        assert_eq!(tried.evidence(&[]), Evidence::Pending);
        assert_eq!(
            tried.evidence(core::slice::from_ref(&one)),
            Evidence::Pending
        );
        assert_eq!(
            tried.evidence(&[one, stored(4, b"other")]),
            Evidence::Superseded
        );
        assert_eq!(tried.evidence(&[two]), Evidence::Superseded);
    }

    #[test]
    fn only_an_unreported_outcome_is_remembered() {
        let log = Unconfirmed::default();
        let trigger = TypeId::of::<u8>();
        log.watch(attempt(1)).not_applied();
        log.watch(attempt(1)).committed();
        assert_eq!(firsts(&log, trigger, 9), Vec::<u64>::new());

        drop(log.watch(attempt(1)));
        drop(log.watch(attempt(5)));
        assert_eq!(firsts(&log, trigger, 9), [1, 5]);
        assert_eq!(firsts(&log, trigger, 5), [1], "5..=6 is beyond the root");
        assert_eq!(firsts(&log, TypeId::of::<u16>(), 9), Vec::<u64>::new());

        // Committing 5..=6 now proves the earlier attempt at 5 did not land.
        log.watch(attempt(5)).committed();
        assert_eq!(firsts(&log, trigger, 9), [1]);

        let known = log.attempts(&StreamKey::from_slice(b"saga"), trigger, version(9));
        log.forget(&known[0]);
        assert!(log.streams().is_empty());
    }
}
