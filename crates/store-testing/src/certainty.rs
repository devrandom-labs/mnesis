//! Laws of commit certainty: a call an adapter calls `NotApplied` changed
//! nothing, and the same call succeeds once the cause has passed.
//!
//! A closed store is the one such cause every adapter can produce on demand.

use core::fmt::Debug;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64};

use bytes::Bytes;
use futures::{StreamExt, pin_mut};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{InboxError, PolicyInbox};
use mnesis_store::state::SnapshotStore;
use mnesis_store::table::{
    ExpectedEntry, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError,
    TableEntry, TableError, TableRange,
};
use mnesis_store::{
    AppendError, ErrorProvenance, PendingBatch, StoreError, StreamKey, Version, WakeSource,
};

use crate::row::{ConformanceRow, append_event, drain_stream, envelope_for};
use crate::table::{put_one, tick, tid, tkey};
use crate::table_conditions::rows;

const SCHEMA: NonZeroU32 = NonZeroU32::MIN;

/// Calls whose error enum separates `NotApplied` from `Store`.
const CLASSIFIED: [&str; 8] = [
    "get_entry",
    "scan_entries",
    "scan_expired_entries",
    "read_policy",
    "commit_table_batch",
    "commit_table_batches",
    "append",
    "commit_checkpoint",
];
/// Calls that return the adapter's own error. `open_stream` is the first item
/// of a stream opened before the store closed.
const BARE: [&str; 6] = [
    "read_stream",
    "read_all",
    "open_stream",
    "hydrate_checkpoint",
    "hydrate",
    "register",
];

/// Everything the laws call on one store.
pub trait CertaintyStore<P>:
    PolicyInbox
    + WakeSource
    + StateTableStore
    + CheckpointStore<Vec<u8>, P>
    + SnapshotStore<Vec<u8>, Version>
{
}

impl<S, P> CertaintyStore<P> for S where
    S: PolicyInbox
        + WakeSource
        + StateTableStore
        + CheckpointStore<Vec<u8>, P>
        + SnapshotStore<Vec<u8>, Version>
{
}

/// How a call ended: answered, or failed with the provenance it reported and
/// its debug form.
type Ended = Result<(), (Option<ErrorProvenance>, String)>;

fn ended<T, E: Debug>(
    outcome: Result<T, E>,
    provenance: impl FnOnce(&E) -> Option<ErrorProvenance>,
) -> Ended {
    outcome
        .map(|_| ())
        .map_err(|error| (provenance(&error), format!("{error:?}")))
}

fn bare<T, E: StoreError>(outcome: Result<T, E>) -> Ended {
    ended(outcome, |error| Some(error.provenance()))
}

fn table<T, E: Debug>(outcome: Result<T, TableError<E>>) -> Ended {
    ended(outcome, |error| match error {
        TableError::NotApplied(_) => Some(ErrorProvenance::NotApplied),
        TableError::Store(_) => Some(ErrorProvenance::Store),
        _ => None,
    })
}

fn batches<T, E: Debug>(outcome: Result<T, TableBatchesError<E>>) -> Ended {
    ended(outcome, |error| match error {
        TableBatchesError::NotApplied(_) => Some(ErrorProvenance::NotApplied),
        TableBatchesError::Store(_) => Some(ErrorProvenance::Store),
        _ => None,
    })
}

fn append<T, E: Debug>(outcome: Result<T, AppendError<E>>) -> Ended {
    ended(outcome, |error| match error {
        AppendError::NotApplied(_) => Some(ErrorProvenance::NotApplied),
        AppendError::Store(_) => Some(ErrorProvenance::Store),
        _ => None,
    })
}

fn checkpoint<T, E: Debug>(outcome: Result<T, CheckpointError<E>>) -> Ended {
    ended(outcome, |error| match error {
        CheckpointError::NotApplied(_) => Some(ErrorProvenance::NotApplied),
        CheckpointError::Store(_) => Some(ErrorProvenance::Store),
        _ => None,
    })
}

fn inbox<T, E: Debug>(outcome: Result<T, InboxError<E>>) -> Ended {
    ended(outcome, |error| match error {
        InboxError::NotApplied(_) => Some(ErrorProvenance::NotApplied),
        InboxError::Store(_) => Some(ErrorProvenance::Store),
        _ => None,
    })
}

/// The calls an adapter still answers after close, by name.
#[derive(Clone, Copy)]
struct Answers<'a>(&'a [&'a str]);

impl<'a> Answers<'a> {
    fn new(names: &'a [&'a str]) -> Self {
        for name in names {
            assert!(
                CLASSIFIED.contains(name) || BARE.contains(name),
                "answers_after_close names an unknown call: {name}"
            );
        }
        Self(names)
    }

    fn include(self, call: &str) -> bool {
        self.0.contains(&call)
    }

    /// A listed call must answer; every other one must report `NotApplied`.
    fn check(self, call: &str, outcome: Ended) {
        match (self.include(call), outcome) {
            (true, Ok(())) => {}
            (true, Err((_, error))) => {
                panic!("{call} is listed in answers_after_close but failed: {error}")
            }
            (false, Ok(())) => panic!("{call} must be refused by a closed store"),
            (false, Err((provenance, error))) => assert_eq!(
                provenance,
                Some(ErrorProvenance::NotApplied),
                "{call} on a closed store must report NotApplied: {error}"
            ),
        }
    }
}

fn names() -> [StreamKey; 5] {
    [
        b"certain-one".as_slice(),
        b"certain-two",
        b"certain-three",
        b"certain-stream",
        b"certain-checkpoint",
    ]
    .map(tid)
}

/// Writes prepared while the store was open. Each depends on the seeded state,
/// so it succeeds once and only on a store that never applied it.
struct Writes<P> {
    single: TableBatch,
    pair: [TableBatch; 2],
    checkpoint_revision: NonZeroU64,
    position: P,
    state: Vec<u8>,
}

fn replace(revision: NonZeroU64) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch
        .expect(tkey(b"row"), ExpectedEntry::Revision(revision))
        .put(tkey(b"row"), Bytes::from_static(b"replaced"), Some(tick(2)));
    batch.build().expect("replace batch")
}

impl<P: Copy + Ord + Debug + Send + Sync + 'static> Writes<P> {
    async fn seed<S: CertaintyStore<P>>(store: &S, (p1, p2): (P, P)) -> Self {
        let [one, two, three, stream, id] = names();
        let single = replace(put_one(store, &one, b"row", b"seeded", Some(1)).await);
        let pair = [
            replace(put_one(store, &two, b"row", b"seeded", Some(1)).await),
            replace(put_one(store, &three, b"row", b"seeded", Some(1)).await),
        ];
        append_event(store, &stream, 1, b"seeded").await;
        let checkpoint_revision = store
            .commit_checkpoint(
                &id,
                CheckpointWrite {
                    expected: None,
                    schema_version: SCHEMA,
                    position: p1,
                    state: &b"seeded".to_vec(),
                    mode: CheckpointMode::Advance,
                },
            )
            .await
            .expect("seed checkpoint");
        Self {
            single,
            pair,
            checkpoint_revision,
            position: p2,
            state: b"replaced".to_vec(),
        }
    }

    async fn single<S: CertaintyStore<P>>(&self, store: &S) -> Ended {
        let [one, ..] = names();
        table(store.commit_table_batch(&one, &self.single).await)
    }

    async fn pair<S: CertaintyStore<P>>(&self, store: &S) -> Ended {
        let [_, two, three, ..] = names();
        let [second, third] = &self.pair;
        batches(
            store
                .commit_table_batches(&[
                    ScopedTableBatch {
                        table: &two,
                        batch: second,
                    },
                    ScopedTableBatch {
                        table: &three,
                        batch: third,
                    },
                ])
                .await,
        )
    }

    async fn append<S: CertaintyStore<P>>(&self, store: &S) -> Ended {
        let [.., stream, _] = names();
        let event = envelope_for(&ConformanceRow::new(2, "E", b"replaced".to_vec()));
        append(
            store
                .append(&stream, Version::new(1), PendingBatch::of(&event))
                .await,
        )
    }

    async fn checkpoint<S: CertaintyStore<P>>(&self, store: &S) -> Ended {
        let [.., id] = names();
        checkpoint(
            store
                .commit_checkpoint(
                    &id,
                    CheckpointWrite {
                        expected: Some(self.checkpoint_revision),
                        schema_version: SCHEMA,
                        position: self.position,
                        state: &self.state,
                        mode: CheckpointMode::Advance,
                    },
                )
                .await,
        )
    }

    /// Submit every write the closed store must refuse.
    async fn refuse<S: CertaintyStore<P>>(&self, store: &S, answers: Answers<'_>) {
        if !answers.include("commit_table_batch") {
            answers.check("commit_table_batch", self.single(store).await);
        }
        if !answers.include("commit_table_batches") {
            answers.check("commit_table_batches", self.pair(store).await);
        }
        if !answers.include("append") {
            answers.check("append", self.append(store).await);
        }
        if !answers.include("commit_checkpoint") {
            answers.check("commit_checkpoint", self.checkpoint(store).await);
        }
    }
}

/// Everything the writes could change.
#[derive(Debug, PartialEq, Eq)]
struct Observed<P> {
    tables: [Vec<TableEntry>; 3],
    events: Vec<ConformanceRow>,
    checkpoint: CheckpointHydrated<Vec<u8>, P>,
}

async fn observe<S, P>(store: &S) -> Observed<P>
where
    S: CertaintyStore<P>,
{
    let [one, two, three, stream, id] = names();
    Observed {
        tables: [
            rows(store, &one).await,
            rows(store, &two).await,
            rows(store, &three).await,
        ],
        events: drain_stream(store, &stream, Version::INITIAL).await,
        checkpoint: store
            .hydrate_checkpoint(&id, SCHEMA)
            .await
            .expect("hydrate checkpoint"),
    }
}

/// Every classified call on a closed store reports `NotApplied`.
pub async fn closed_store_reports_not_applied<S, P, C, O, OFut, K, KFut>(
    open: &O,
    close: &K,
    answers_after_close: &[&str],
    positions: (P, P),
) where
    S: CertaintyStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
    C: Send,
    O: Fn() -> OFut + Send + Sync,
    OFut: Future<Output = (S, C)> + Send,
    K: Fn(S, C) -> KFut + Send + Sync,
    KFut: Future<Output = (S, C)> + Send,
{
    let answers = Answers::new(answers_after_close);
    let (opened, guard) = open().await;
    let writes = Writes::seed(&opened, positions).await;
    let (store, _guard) = close(opened, guard).await;
    let [one, .., stream, _] = names();

    answers.check(
        "get_entry",
        table(store.get_entry(&one, &tkey(b"row")).await),
    );
    answers.check(
        "scan_entries",
        table(
            store
                .scan_entries(&one, &TableRange::all(), ScanLimit::MAX)
                .await,
        ),
    );
    answers.check(
        "scan_expired_entries",
        table(
            store
                .scan_expired_entries(&one, tick(1), None, ScanLimit::MAX)
                .await,
        ),
    );
    answers.check("read_policy", inbox(store.read_policy(&stream, None).await));
    answers.check("commit_table_batch", writes.single(&store).await);
    answers.check("commit_table_batches", writes.pair(&store).await);
    answers.check("append", writes.append(&store).await);
    answers.check("commit_checkpoint", writes.checkpoint(&store).await);
}

/// After reopening, nothing a closed store refused has taken effect.
pub async fn not_applied_changes_nothing<S, P, C, O, OFut, K, KFut, R, RFut>(
    open: &O,
    close: &K,
    reopen: &R,
    answers_after_close: &[&str],
    positions: (P, P),
) where
    S: CertaintyStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
    C: Send,
    O: Fn() -> OFut + Send + Sync,
    OFut: Future<Output = (S, C)> + Send,
    K: Fn(S, C) -> KFut + Send + Sync,
    KFut: Future<Output = (S, C)> + Send,
    R: Fn(S, C) -> RFut + Send + Sync,
    RFut: Future<Output = (S, C)> + Send,
{
    let answers = Answers::new(answers_after_close);
    let (opened, guard) = open().await;
    let writes = Writes::seed(&opened, positions).await;
    let before: Observed<P> = observe(&opened).await;
    let (closed, held) = close(opened, guard).await;
    writes.refuse(&closed, answers).await;
    let (store, _guard) = reopen(closed, held).await;
    assert_eq!(
        observe(&store).await,
        before,
        "a refused write must leave no trace"
    );
}

/// The retry promise: the refused value, submitted again, commits.
pub async fn not_applied_call_succeeds_when_repeated<S, P, C, O, OFut, K, KFut, R, RFut>(
    open: &O,
    close: &K,
    reopen: &R,
    answers_after_close: &[&str],
    positions: (P, P),
) where
    S: CertaintyStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
    C: Send,
    O: Fn() -> OFut + Send + Sync,
    OFut: Future<Output = (S, C)> + Send,
    K: Fn(S, C) -> KFut + Send + Sync,
    KFut: Future<Output = (S, C)> + Send,
    R: Fn(S, C) -> RFut + Send + Sync,
    RFut: Future<Output = (S, C)> + Send,
{
    let answers = Answers::new(answers_after_close);
    let (opened, guard) = open().await;
    let writes = Writes::seed(&opened, positions).await;
    let (closed, held) = close(opened, guard).await;
    writes.refuse(&closed, answers).await;
    let (store, _guard) = reopen(closed, held).await;

    assert_eq!(writes.single(&store).await, Ok(()), "repeat one table");
    assert_eq!(writes.pair(&store).await, Ok(()), "repeat two tables");
    assert_eq!(writes.append(&store).await, Ok(()), "repeat the append");
    assert_eq!(
        writes.checkpoint(&store).await,
        Ok(()),
        "repeat the checkpoint"
    );
    let after: Observed<P> = observe(&store).await;
    for table_rows in &after.tables {
        let values: Vec<&[u8]> = table_rows.iter().map(|row| row.value.as_ref()).collect();
        assert_eq!(values, [b"replaced".as_slice()]);
    }
    assert_eq!(after.events.len(), 2);
    assert!(matches!(
        after.checkpoint,
        CheckpointHydrated::Found { position, state, .. }
            if position == writes.position && state == writes.state
    ));
}

/// Calls that return the adapter's bare error follow the same rule.
pub async fn closed_store_reads_report_not_applied<S, P, C, O, OFut, K, KFut>(
    open: &O,
    close: &K,
    answers_after_close: &[&str],
    positions: (P, P),
) where
    S: CertaintyStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
    C: Send,
    O: Fn() -> OFut + Send + Sync,
    OFut: Future<Output = (S, C)> + Send,
    K: Fn(S, C) -> KFut + Send + Sync,
    KFut: Future<Output = (S, C)> + Send,
{
    let answers = Answers::new(answers_after_close);
    let (opened, guard) = open().await;
    let _writes: Writes<P> = Writes::seed(&opened, positions).await;
    let [.., stream, id] = names();
    let unread = opened
        .read_stream(&stream, Version::INITIAL)
        .await
        .expect("open a stream");
    pin_mut!(unread);
    let (store, _guard) = close(opened, guard).await;

    answers.check(
        "open_stream",
        bare(unread.next().await.expect("the seeded event or an error")),
    );
    answers.check(
        "read_stream",
        first_item(store.read_stream(&stream, Version::INITIAL).await).await,
    );
    answers.check("read_all", first_item(store.read_all(None).await).await);
    answers.check(
        "hydrate_checkpoint",
        bare(CheckpointStore::<Vec<u8>, P>::hydrate_checkpoint(&store, &id, SCHEMA).await),
    );
    answers.check(
        "hydrate",
        bare(SnapshotStore::<Vec<u8>, Version>::hydrate(&store, &id, SCHEMA).await),
    );
    answers.check("register", bare(store.register(Some(stream.as_bytes()))));
}

/// A read may be refused when it opens or at its first item.
async fn first_item<T, E, I>(opened: Result<I, E>) -> Ended
where
    E: StoreError,
    I: futures::Stream<Item = Result<T, E>>,
{
    match opened {
        Ok(items) => {
            pin_mut!(items);
            bare(items.next().await.expect("the seeded event or an error"))
        }
        Err(error) => bare::<T, E>(Err(error)),
    }
}
