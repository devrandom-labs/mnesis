//! Run the published checks against real storage with selected errors in the
//! adapter's response. Each negative control must fail for its particular reason.

use std::num::NonZeroU64;
use std::time::Duration;

use mnesis_inmemory::InMemoryStore;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    InboxError,
};
use mnesis_store::{AppendError, PendingBatch, RawEventStore, StreamKey, Version};
use mnesis_store_testing::inbox;
use tokio::sync::Notify;

#[derive(Clone, Copy)]
enum Fault {
    None,
    ForgetRecord,
    ReplayAsCommit,
    LoseCurrentEpoch,
    Policy(policy::Response),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum First {
    Either,
    Commit,
    Transfer,
}

struct Adapter {
    store: InMemoryStore,
    fault: Fault,
    first: First,
    finished: Notify,
}

impl Adapter {
    fn new(fault: Fault, first: First) -> Self {
        Self {
            store: InMemoryStore::new(),
            fault,
            first,
            finished: Notify::new(),
        }
    }
}

// The conformance kit observes actual persisted events and positions.
impl RawEventStore for Adapter {
    type Error = <InMemoryStore as RawEventStore>::Error;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllPosition = <InMemoryStore as RawEventStore>::AllPosition;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;

    async fn append(
        &self,
        stream: &StreamKey,
        expected: Option<Version>,
        events: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.store.append(stream, expected, events).await
    }

    async fn read_stream(
        &self,
        stream: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        self.store.read_stream(stream, from).await
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        self.store.read_all(from).await
    }
}

impl CommandInbox for Adapter {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<Self::Error>> {
        // The initial claim always runs before the race starts.
        if expected.is_some() && self.first == First::Commit {
            self.finished.notified().await;
        }
        let change = self.store.transfer_authority(stream, expected).await?;
        if expected.is_some() && self.first == First::Transfer {
            self.finished.notify_one();
        }
        Ok(change)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, InboxError<Self::Error>> {
        let found = self.store.lookup_command(stream, key).await?;
        Ok(match (self.fault, found) {
            (Fault::ForgetRecord, CommandLookup::Recorded(_)) => CommandLookup::Missing,
            (_, observed) => observed,
        })
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        if self.first == First::Transfer {
            self.finished.notified().await;
        }
        let committed = self.store.commit_command(stream, write).await?;
        if self.first == First::Commit {
            self.finished.notify_one();
        }
        Ok(match (self.fault, committed) {
            (Fault::LoseCurrentEpoch, CommandCommit::StaleAuthority { .. }) => {
                CommandCommit::StaleAuthority { current: None }
            }
            (Fault::ReplayAsCommit, CommandCommit::Replayed(original)) => {
                CommandCommit::Committed(original.receipt)
            }
            (_, observed) => observed,
        })
    }
}

#[tokio::test]
#[should_panic(expected = "stale write must report the current owner")]
async fn stale_owner_rejects_a_missing_current_epoch() {
    inbox::stale_owner(&|| async { (Adapter::new(Fault::LoseCurrentEpoch, First::Either), ()) })
        .await;
}

#[tokio::test]
#[should_panic(expected = "missing original result")]
async fn recovery_rejects_a_lost_record() {
    inbox::recover_original(&|| async { (Adapter::new(Fault::ForgetRecord, First::Either), ()) })
        .await;
}

#[tokio::test]
#[should_panic(expected = "one commit and one exact replay required")]
async fn concurrent_duplicates_rejects_two_new_commit_acknowledgements() {
    inbox::concurrent_duplicates(&|| async {
        (Adapter::new(Fault::ReplayAsCommit, First::Either), ())
    })
    .await;
}

async fn check_race(fault: Fault, first: First) {
    // The notification, not time, selects the winner. Bound deadlock if the
    // conformance function ceases to issue one of the two operations.
    tokio::time::timeout(
        Duration::from_secs(5),
        inbox::transfer_race(&|| async { (Adapter::new(fault, first), ()) }),
    )
    .await
    .expect("race operations must both finish");
}

#[tokio::test]
async fn transfer_accepts_commit_first_and_transfer_first() {
    check_race(Fault::None, First::Commit).await;
    check_race(Fault::None, First::Transfer).await;
}

#[tokio::test]
#[should_panic(expected = "event and receipt must agree with transfer order")]
async fn transfer_rejects_a_committed_event_without_its_record() {
    check_race(Fault::ForgetRecord, First::Commit).await;
}

#[tokio::test]
#[should_panic(expected = "missing rejection")]
async fn eventless_decisions_reject_a_lost_record() {
    inbox::eventless_and_unrecorded(&|| async {
        (Adapter::new(Fault::ForgetRecord, First::Either), ())
    })
    .await;
}

#[path = "policy.rs"]
mod policy;
