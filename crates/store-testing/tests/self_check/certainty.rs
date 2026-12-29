//! A store that can really close, run through the certainty laws, and doubles
//! that break each promise.

use core::num::{NonZeroU32, NonZeroU64};
use core::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::{Stream, StreamExt};
use mnesis::{Id, Version};
use mnesis_inmemory::{InMemoryStore, InMemoryStoreError};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::envelope::PersistedEnvelope;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    CommittedBatch, ExpiredCursor, ExpiredPage, ExpiryTick, ScanLimit, ScopedTableBatch,
    StateTableStore, TableBatch, TableBatchesError, TableEntry, TableError, TableKey, TablePage,
    TableRange,
};
use mnesis_store::wake::WakeSource;
use mnesis_store::{
    AppendError, ErrorProvenance, PendingBatch, RawEventStore, StoreError, StreamKey,
};
use mnesis_store_testing::certainty;
use mnesis_wake::NotifyError;

#[derive(Debug, thiserror::Error)]
enum ClosableError {
    #[error("the store is closed")]
    Closed { reported: ErrorProvenance },
    #[error(transparent)]
    Backend(#[from] InMemoryStoreError),
    #[error(transparent)]
    Wake(#[from] NotifyError),
}

impl StoreError for ClosableError {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::Closed { reported } => *reported,
            Self::Backend(source) => source.provenance(),
            Self::Wake(source) => source.provenance(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    /// Report a refusal as if it might have written.
    ClosedIsStore,
    /// Refuse an append after applying it.
    AppliesRefusedAppend,
}

#[derive(Clone)]
struct Closable {
    inner: Arc<InMemoryStore>,
    closed: Arc<AtomicBool>,
    fault: Fault,
}

impl Closable {
    fn new(fault: Fault) -> Self {
        Self {
            inner: Arc::new(InMemoryStore::new()),
            closed: Arc::new(AtomicBool::new(false)),
            fault,
        }
    }

    fn set_closed(self, closed: bool) -> Self {
        self.closed.store(closed, Ordering::Release);
        self
    }

    fn admit(&self) -> Result<&InMemoryStore, ClosableError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClosableError::Closed {
                reported: match self.fault {
                    Fault::ClosedIsStore => ErrorProvenance::Store,
                    Fault::None | Fault::AppliesRefusedAppend => ErrorProvenance::NotApplied,
                },
            });
        }
        Ok(&self.inner)
    }
}

fn table_error(error: TableError<InMemoryStoreError>) -> TableError<ClosableError> {
    match error {
        TableError::Rejected(rejection) => TableError::Rejected(rejection),
        TableError::NotApplied(source) | TableError::Store(source) => {
            TableError::from_store(source.into())
        }
        other => unreachable!("a variant this double does not know: {other:?}"),
    }
}

fn batches_error(error: TableBatchesError<InMemoryStoreError>) -> TableBatchesError<ClosableError> {
    match error {
        TableBatchesError::DuplicateTable { table } => TableBatchesError::DuplicateTable { table },
        TableBatchesError::TableRejected { table, rejection } => {
            TableBatchesError::TableRejected { table, rejection }
        }
        TableBatchesError::NotApplied(source) | TableBatchesError::Store(source) => {
            TableBatchesError::from_store(source.into())
        }
        other => unreachable!("a variant this double does not know: {other:?}"),
    }
}

fn append_error(error: AppendError<InMemoryStoreError>) -> AppendError<ClosableError> {
    match error {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::NotApplied(source) | AppendError::Store(source) => {
            AppendError::from_store(source.into())
        }
        other => unreachable!("a variant this double does not know: {other:?}"),
    }
}

fn checkpoint_error(error: CheckpointError<InMemoryStoreError>) -> CheckpointError<ClosableError> {
    match error {
        CheckpointError::Rejected(rejection) => CheckpointError::Rejected(rejection),
        CheckpointError::NotApplied(source) | CheckpointError::Store(source) => {
            CheckpointError::from_store(source.into())
        }
        other => unreachable!("a variant this double does not know: {other:?}"),
    }
}

fn inbox_error(error: InboxError<InMemoryStoreError>) -> InboxError<ClosableError> {
    match error {
        InboxError::NotApplied(source) | InboxError::Store(source) => {
            InboxError::from_store(source.into())
        }
        other => unreachable!("a variant this double does not know: {other:?}"),
    }
}

type BoxedStream<T> = Pin<Box<dyn Stream<Item = Result<T, ClosableError>> + Send>>;

/// An opened stream asks its store again for each item.
fn guarded<T, S>(store: Closable, items: S) -> BoxedStream<T>
where
    T: Send + 'static,
    S: Stream<Item = Result<T, InMemoryStoreError>> + Send + 'static,
{
    Box::pin(items.map(move |item| {
        store.admit()?;
        Ok(item?)
    }))
}

impl RawEventStore for Closable {
    type Error = ClosableError;
    type Stream = BoxedStream<PersistedEnvelope>;
    type AllPosition = <InMemoryStore as RawEventStore>::AllPosition;
    type AllStream = BoxedStream<(Self::AllPosition, StreamKey, PersistedEnvelope)>;

    async fn append(
        &self,
        id: &StreamKey,
        expected: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        let admitted = self.admit();
        if admitted.is_err() && self.fault == Fault::AppliesRefusedAppend {
            self.inner
                .append(id, expected, envelopes)
                .await
                .map_err(append_error)?;
        }
        admitted
            .map_err(AppendError::from_store)?
            .append(id, expected, envelopes)
            .await
            .map_err(append_error)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let items = self.admit()?.read_stream(id, from).await?;
        Ok(guarded(self.clone(), items))
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let items = self.admit()?.read_all(from).await?;
        Ok(guarded(self.clone(), items))
    }
}

impl WakeSource for Closable {
    type Registration = <InMemoryStore as WakeSource>::Registration;
    type Error = ClosableError;

    fn register(&self, stream: Option<&[u8]>) -> Result<Self::Registration, Self::Error> {
        Ok(self.admit()?.register(stream)?)
    }

    fn wake(&self, stream: &[u8]) {
        self.inner.wake(stream);
    }
}

impl CommandInbox for Closable {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<Self::Error>> {
        self.admit()
            .map_err(InboxError::from_store)?
            .transfer_authority(stream, expected)
            .await
            .map_err(inbox_error)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, InboxError<Self::Error>> {
        self.admit()
            .map_err(InboxError::from_store)?
            .lookup_command(stream, key)
            .await
            .map_err(inbox_error)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.admit()
            .map_err(AppendError::from_store)?
            .commit_command(stream, write)
            .await
            .map_err(append_error)
    }
}

impl PolicyInbox for Closable {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, InboxError<<Self as RawEventStore>::Error>> {
        self.admit()
            .map_err(InboxError::from_store)?
            .read_policy(stream, key)
            .await
            .map_err(inbox_error)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<<Self as RawEventStore>::Error>> {
        self.admit()
            .map_err(InboxError::from_store)?
            .compare_policy(stream, expected, value)
            .await
            .map_err(inbox_error)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        revision: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<<Self as RawEventStore>::Error>> {
        self.admit()
            .map_err(AppendError::from_store)?
            .commit_guarded(stream, revision, write)
            .await
            .map_err(append_error)
    }
}

impl StateTableStore for Closable {
    type Error = ClosableError;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        self.admit()
            .map_err(TableError::from_store)?
            .get_entry(table, key)
            .await
            .map_err(table_error)
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        self.admit()
            .map_err(TableError::from_store)?
            .scan_entries(table, range, limit)
            .await
            .map_err(table_error)
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        self.admit()
            .map_err(TableError::from_store)?
            .scan_expired_entries(table, as_of, after, limit)
            .await
            .map_err(table_error)
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        self.admit()
            .map_err(TableError::from_store)?
            .commit_table_batch(table, batch)
            .await
            .map_err(table_error)
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        self.admit()
            .map_err(TableBatchesError::from_store)?
            .commit_table_batches(tables)
            .await
            .map_err(batches_error)
    }
}

impl CheckpointStore<Vec<u8>, Version> for Closable {
    type Error = ClosableError;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<Vec<u8>, Version>, Self::Error> {
        let store = self.admit()?;
        Ok(
            CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(store, id, schema_version)
                .await?,
        )
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, Version>,
    ) -> Result<NonZeroU64, CheckpointError<Self::Error>> {
        self.admit()
            .map_err(CheckpointError::from_store)?
            .commit_checkpoint(id, write)
            .await
            .map_err(checkpoint_error)
    }
}

impl SnapshotStore<Vec<u8>, Version> for Closable {
    type Error = ClosableError;

    async fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<Hydrated<Vec<u8>, Version>, Self::Error> {
        let store = self.admit()?;
        Ok(SnapshotStore::<Vec<u8>, Version>::hydrate(store, id, schema_version).await?)
    }

    async fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        state: &Vec<u8>,
    ) -> Result<(), Self::Error> {
        Ok(self
            .admit()?
            .commit(id, schema_version, position, state)
            .await?)
    }
}

async fn close(store: Closable, (): ()) -> (Closable, ()) {
    (store.set_closed(true), ())
}

async fn reopen(store: Closable, (): ()) -> (Closable, ()) {
    (store.set_closed(false), ())
}

const fn positions() -> (Version, Version) {
    (Version::new(5).unwrap(), Version::new(9).unwrap())
}

mnesis_store_testing::conformance_commit_certainty! {
    open: || async { (Closable::new(Fault::None), ()) },
    close: close,
    reopen: reopen,
    answers_after_close: &[],
    positions: (positions().0, positions().1),
}

#[tokio::test]
#[should_panic(expected = "get_entry on a closed store must report NotApplied")]
async fn rejects_a_closed_store_reported_as_uncertain() {
    certainty::closed_store_reports_not_applied(
        &|| async { (Closable::new(Fault::ClosedIsStore), ()) },
        &close,
        &[],
        positions(),
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "open_stream on a closed store must report NotApplied")]
async fn rejects_a_closed_read_reported_as_uncertain() {
    certainty::closed_store_reads_report_not_applied(
        &|| async { (Closable::new(Fault::ClosedIsStore), ()) },
        &close,
        &[],
        positions(),
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "a refused write must leave no trace")]
async fn rejects_a_refused_write_that_was_applied() {
    certainty::not_applied_changes_nothing(
        &|| async { (Closable::new(Fault::AppliesRefusedAppend), ()) },
        &close,
        &reopen,
        &[],
        positions(),
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "repeat one table")]
async fn rejects_a_refusal_that_outlives_its_cause() {
    certainty::not_applied_call_succeeds_when_repeated(
        &|| async { (Closable::new(Fault::None), ()) },
        &close,
        &close,
        &[],
        positions(),
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "get_entry must be refused by a closed store")]
async fn rejects_an_unlisted_call_that_still_answers() {
    certainty::closed_store_reports_not_applied(
        &|| async { (Closable::new(Fault::None), ()) },
        &reopen,
        &[],
        positions(),
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "answers_after_close names an unknown call: get_entries")]
async fn rejects_a_misspelled_exemption() {
    certainty::closed_store_reports_not_applied(
        &|| async { (Closable::new(Fault::None), ()) },
        &close,
        &["get_entries"],
        positions(),
    )
    .await;
}
