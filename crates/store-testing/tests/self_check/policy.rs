//! The same public conformance checks must reject incorrect adapter responses.
use std::time::Duration;

use mnesis_inmemory::InMemoryStore;
use mnesis_store::inbox::{
    CommandCommit, CommandKey, CommandLookup, GuardedCommit, GuardedWrite, MAX_POLICY_BYTES,
    PolicyChange, PolicyInbox, PolicyRead, PolicyRevision, PolicyValue,
};
use mnesis_store::wake::WakeSource;
use mnesis_store::{AppendError, RawEventStore, StreamKey};
use mnesis_store_testing::policy;

use super::{Adapter, Fault, First};

#[derive(Clone, Copy)]
pub(super) enum Response {
    ForgetStaleLookup,
    ForgetStaleMismatch,
    WakeOnEventlessReplay,
    WakeOnStaleAppend,
    WakeOnStaleEventlessReplay,
    RetainOmittedId,
    HideConflict,
    HidePolicy,
    FirstWriter(u8),
}

impl WakeSource for Adapter {
    type Registration = <InMemoryStore as WakeSource>::Registration;
    type Error = <InMemoryStore as WakeSource>::Error;

    fn register(&self, stream: Option<&[u8]>) -> Result<Self::Registration, Self::Error> {
        self.store.register(stream)
    }

    fn wake(&self, stream: &[u8]) {
        self.store.wake(stream);
    }
}

impl PolicyInbox for Adapter {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, <Self as RawEventStore>::Error> {
        let mut view = self.store.read_policy(stream, key).await?;
        if matches!(self.fault, Fault::Policy(Response::HidePolicy)) {
            view.policy = None;
        }
        Ok(view)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, <Self as RawEventStore>::Error> {
        // Only the first installation is ordered. Later replacements run normally.
        let first = match self.fault {
            Fault::Policy(Response::FirstWriter(byte))
                if expected.is_none() && value.as_slice().len() == MAX_POLICY_BYTES =>
            {
                Some(value.as_slice()[0] == byte)
            }
            _ => None,
        };
        if first == Some(false) {
            self.finished.notified().await;
        }
        let result = self.store.compare_policy(stream, expected, value).await?;
        if first == Some(true) {
            self.finished.notify_one();
        }
        Ok(result)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        revision: Option<PolicyRevision>,
        mut write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<<Self as RawEventStore>::Error>> {
        if matches!(self.fault, Fault::Policy(Response::RetainOmittedId)) && write.record.is_none()
        {
            write.record = Some(mnesis_store::inbox::CommandOutcome {
                schema: mnesis_store::SchemaVersion::from_u32(1).unwrap(),
                payload: mnesis_store::Payload::from_bytes(bytes::Bytes::from_static(
                    b"unexpected record",
                ))
                .unwrap(),
            });
        }
        let proposes_events = write.events.is_some();
        let mut result = self.store.commit_guarded(stream, revision, write).await;
        match (self.fault, &mut result) {
            (Fault::Policy(Response::WakeOnStaleAppend), Ok(GuardedCommit::StalePolicy(view)))
                if proposes_events && matches!(view.command, Some(CommandLookup::Missing)) =>
            {
                self.wake(stream.as_bytes());
            }
            (
                Fault::Policy(Response::WakeOnStaleEventlessReplay),
                Ok(GuardedCommit::StalePolicy(view)),
            ) if !proposes_events && matches!(view.command, Some(CommandLookup::Recorded(_))) => {
                self.wake(stream.as_bytes());
            }

            (Fault::Policy(Response::ForgetStaleLookup), Ok(GuardedCommit::StalePolicy(view))) => {
                view.command = None;
            }
            (
                Fault::Policy(Response::ForgetStaleMismatch),
                Ok(GuardedCommit::StalePolicy(view)),
            ) if matches!(view.command, Some(CommandLookup::FingerprintMismatch)) => {
                view.command = Some(CommandLookup::Missing);
            }
            (
                Fault::Policy(Response::WakeOnEventlessReplay),
                Ok(GuardedCommit::Checked(CommandCommit::Replayed(original))),
            ) if original.receipt.version.is_none() => {
                self.wake(stream.as_bytes());
            }
            (Fault::Policy(Response::HideConflict), Err(AppendError::Conflict { actual, .. })) => {
                return Ok(GuardedCommit::HeadRegressed { actual: *actual });
            }
            _ => {}
        }
        result
    }
}

fn fixture(response: Response) -> (Adapter, ()) {
    (Adapter::new(Fault::Policy(response), First::Either), ())
}

#[tokio::test]
#[should_panic(expected = "the stale transaction must show the winning order")]
async fn replacement_requires_the_lookup_from_the_transaction() {
    policy::replacement_order(&|| async { fixture(Response::ForgetStaleLookup) }).await;
}

#[tokio::test]
#[should_panic(expected = "stale lookup must distinguish a different fingerprint")]
async fn replacement_checks_the_retained_fingerprint() {
    policy::replacement_order(&|| async { fixture(Response::ForgetStaleMismatch) }).await;
}

#[tokio::test]
#[should_panic(expected = "stale write must leave the wake pending")]
async fn a_refused_first_append_leaves_subscribers_idle() {
    policy::replacement_order(&|| async { fixture(Response::WakeOnStaleAppend) }).await;
}

#[tokio::test]
#[should_panic(expected = "stale write must leave the wake pending")]
async fn a_stale_replay_of_an_eventless_command_leaves_subscribers_idle() {
    policy::replacement_order(&|| async { fixture(Response::WakeOnStaleEventlessReplay) }).await;
}

#[tokio::test]
#[should_panic(expected = "eventless replay must leave the wake pending")]
async fn replay_without_an_event_must_leave_subscribers_idle() {
    policy::omitted_and_retained(&|| async { fixture(Response::WakeOnEventlessReplay) }).await;
}

#[tokio::test]
#[should_panic(expected = "omitted result must leave the command ID available")]
async fn an_omitted_id_can_be_used_later() {
    policy::omitted_and_retained(&|| async { fixture(Response::RetainOmittedId) }).await;
}

#[tokio::test]
#[should_panic(expected = "forward conflict must report the observed head")]
async fn a_forward_conflict_has_its_own_outcome() {
    policy::fences(&|| async { fixture(Response::HideConflict) }).await;
}

#[tokio::test]
#[should_panic(expected = "empty value is present")]
async fn a_present_empty_policy_differs_from_an_absent_policy() {
    policy::observations(&|| async { fixture(Response::HidePolicy) }).await;
}

#[tokio::test]
#[should_panic(expected = "read winner")]
async fn compare_must_observe_the_winning_policy() {
    policy::compare_race(&|| async { fixture(Response::HidePolicy) }).await;
}

#[tokio::test]
async fn compare_accepts_either_writer_winning_the_first_installation() {
    for first in [23, 51] {
        tokio::time::timeout(
            Duration::from_secs(5),
            policy::compare_race(&|| async { fixture(Response::FirstWriter(first)) }),
        )
        .await
        .expect("both compares must finish");
    }
}
