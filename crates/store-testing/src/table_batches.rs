//! Laws of `StateTableStore::commit_table_batches`: several tables, one commit.

use core::fmt::Debug;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::sync::Arc;

use bytes::Bytes;
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{CheckpointMode, CheckpointWrite};
use mnesis_store::table::{
    AtomicProjectionStore, CommittedBatch, ExpectedEntry, KeyConflict, ScopedTableBatch,
    StateTableStore, TableBatch, TableBatchesError, TableEntry, TableRejection,
};
use tokio::sync::Barrier;
use tokio::time::timeout;

use crate::table::{delete_batch, put_batch, put_one, tid, tkey};
use crate::table_conditions::rows;

const fn scoped<'a>(table: &'a StreamKey, batch: &'a TableBatch) -> ScopedTableBatch<'a> {
    ScopedTableBatch { table, batch }
}

fn put(key: &[u8], value: &'static [u8]) -> TableBatch {
    put_batch(key, Bytes::from_static(value), None)
}

async fn both<S: StateTableStore>(
    store: &S,
    (left, right): (&StreamKey, &StreamKey),
) -> (Vec<TableEntry>, Vec<TableEntry>) {
    (rows(store, left).await, rows(store, right).await)
}

/// A rejection in the second table undoes the first.
pub async fn batches_commit_atomically_across_tables<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let first = tid(b"batches-first");
    let second = tid(b"batches-second");
    let kept = put_one(&store, &first, b"kept", b"original", None).await;
    let taken = put_one(&store, &second, b"taken", b"original", None).await;
    let before = both(&store, (&first, &second)).await;

    let mut change = TableBatch::builder();
    change
        .expect(tkey(b"kept"), ExpectedEntry::Revision(kept))
        .delete(tkey(b"kept"))
        .put(tkey(b"added"), Bytes::from_static(b"leaked"), None);
    let valid = change.build().expect("valid batch");
    let mut claim = TableBatch::builder();
    claim.expect(tkey(b"taken"), ExpectedEntry::Absent).put(
        tkey(b"added"),
        Bytes::from_static(b"leaked"),
        None,
    );
    let conflicting = claim.build().expect("conflicting batch");

    let outcome = store
        .commit_table_batches(&[scoped(&first, &valid), scoped(&second, &conflicting)])
        .await;
    let Err(TableBatchesError::TableRejected { table, rejection }) = outcome else {
        panic!("the second table must reject the commit: {outcome:?}");
    };
    assert_eq!(table, second, "the error must name the rejecting table");
    assert_eq!(
        rejection.conflicts().cloned().collect::<Vec<_>>(),
        [KeyConflict {
            key: tkey(b"taken"),
            expected: ExpectedEntry::Absent,
            actual: Some(taken),
        }]
    );
    assert_eq!(
        both(&store, (&first, &second)).await,
        before,
        "a rejected table must leave every table unchanged"
    );

    let committed = store
        .commit_table_batches(&[
            scoped(&first, &valid),
            scoped(&second, &put(b"added", b"v")),
        ])
        .await
        .expect("both tables accept");
    assert_eq!(committed.len(), 2);
    assert_eq!(rows(&store, &first).await[0].key, tkey(b"added"));
    assert_eq!(rows(&store, &second).await.len(), 2);
}

/// Results align with the input, and revisions follow it too.
pub async fn batches_return_one_result_per_input_in_order<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    // Names in descending order, so sorting by name would misalign results.
    let names = [b"z-puts", b"y-dels", b"x-none", b"w-both"].map(|name| tid(name));
    let [puts, deletes, untouched, mixed] = &names;
    let mut before = put_one(&store, deletes, b"a", b"v", None).await;
    before = before.max(put_one(&store, deletes, b"b", b"v", None).await);
    before = before.max(put_one(&store, mixed, b"old", b"v", None).await);

    let mut two_deletes = TableBatch::builder();
    two_deletes.delete(tkey(b"a")).delete(tkey(b"b"));
    let mut replace = TableBatch::builder();
    replace
        .delete(tkey(b"old"))
        .put(tkey(b"new"), Bytes::from_static(b"v"), None);
    let committed = store
        .commit_table_batches(&[
            scoped(puts, &put(b"k", b"v")),
            scoped(deletes, &two_deletes.build().expect("deletes")),
            scoped(untouched, &delete_batch(b"never written")),
            scoped(mixed, &replace.build().expect("mixed")),
        ])
        .await
        .expect("commit four tables");

    let removed_counts: Vec<u64> = committed.iter().map(|one| one.deleted_entries).collect();
    assert_eq!(
        removed_counts,
        [0, 2, 0, 1],
        "one result per input, in order"
    );
    let revisions: Vec<Option<NonZeroU64>> =
        committed.iter().map(|one| one.last_revision).collect();
    let first_revision = |table: Vec<TableEntry>| table.first().map(|row| row.revision);
    assert_eq!(
        revisions,
        [
            first_revision(rows(&store, puts).await),
            None,
            None,
            first_revision(rows(&store, mixed).await),
        ],
        "each result must carry its own table's revision"
    );
    let assigned: Vec<NonZeroU64> = revisions.into_iter().flatten().collect();
    assert!(
        assigned[0] > before && assigned[1] > assigned[0],
        "revisions must increase across the batches: {assigned:?} after {before}"
    );
}

/// Naming a table twice is refused as a whole.
pub async fn duplicate_table_is_rejected_before_any_write<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let named_twice = tid(b"batches-twice");
    let other = tid(b"batches-other");
    let batch = put(b"k", b"leaked");
    let outcome = store
        .commit_table_batches(&[
            scoped(&other, &batch),
            scoped(&named_twice, &batch),
            scoped(&named_twice, &batch),
        ])
        .await;
    assert!(
        matches!(&outcome, Err(TableBatchesError::DuplicateTable { table }) if *table == named_twice),
        "a table named twice must be refused: {outcome:?}"
    );
    assert_eq!(
        both(&store, (&other, &named_twice)).await,
        (Vec::new(), Vec::new())
    );
}

/// No tables: nothing to do and nothing to report.
pub async fn empty_slice_is_a_no_op<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"batches-empty");
    put_one(&store, &table, b"kept", b"v", None).await;
    let before = rows(&store, &table).await;
    let committed: Vec<CommittedBatch> = store
        .commit_table_batches(&[])
        .await
        .expect("an empty list commits");
    assert_eq!(committed, Vec::new());
    assert_eq!(rows(&store, &table).await, before);
}

/// Preconditions read the state before the commit, whatever the batches
/// before them do.
pub async fn batches_see_pre_commit_state_only<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let first = tid(b"batches-writer");
    let second = tid(b"batches-reader");
    let writer = put(b"shared", b"v");

    let mut sees_write = TableBatch::builder();
    sees_write
        .put(tkey(b"shared"), Bytes::from_static(b"v"), None)
        .expect(tkey(b"shared"), ExpectedEntry::Present);
    let outcome = store
        .commit_table_batches(&[
            scoped(&first, &writer),
            scoped(&second, &sees_write.build().expect("batch")),
        ])
        .await;
    assert!(
        matches!(
            &outcome,
            Err(TableBatchesError::TableRejected {
                table,
                rejection: TableRejection::Conflict {
                    first: KeyConflict { actual: None, .. },
                    rest,
                },
            }) if *table == second && rest.is_empty()
        ),
        "a precondition must not see this commit's writes: {outcome:?}"
    );
    assert_eq!(
        both(&store, (&first, &second)).await,
        (Vec::new(), Vec::new())
    );

    let mut absent = TableBatch::builder();
    absent.expect(tkey(b"shared"), ExpectedEntry::Absent).put(
        tkey(b"shared"),
        Bytes::from_static(b"v"),
        None,
    );
    store
        .commit_table_batches(&[
            scoped(&first, &writer),
            scoped(&second, &absent.build().expect("batch")),
        ])
        .await
        .expect("the key was absent before the commit");
}

/// Plain batches and projection commits draw from one revision sequence.
pub async fn batches_and_checkpoint_commit_share_one_revision_sequence<S, P, C, F, Fut>(
    factory: &F,
    p1: P,
    p2: P,
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let left = tid(b"sequence-left");
    let right = tid(b"sequence-right");
    let checkpoint = tid(b"sequence-checkpoint");
    let batch = put(b"k", b"v");
    let tables = [scoped(&left, &batch), scoped(&right, &batch)];
    let mut assigned: Vec<NonZeroU64> = Vec::new();
    let mut expected = None;
    for position in [p1, p2] {
        let plain = store.commit_table_batches(&tables).await.expect("batches");
        assigned.extend(plain.iter().filter_map(|one| one.last_revision));

        expected = Some(
            store
                .commit_checkpoint_with_tables(
                    &checkpoint,
                    CheckpointWrite {
                        expected,
                        schema_version: NonZeroU32::MIN,
                        position,
                        state: &Vec::new(),
                        mode: CheckpointMode::Advance,
                    },
                    &[],
                    &tables,
                )
                .await
                .expect("checkpoint with tables"),
        );
        let (l, r) = both(&store, (&left, &right)).await;
        assigned.extend(l.iter().chain(&r).map(|row| row.revision));
    }
    assert_eq!(assigned.len(), 8);
    assert!(
        assigned.windows(2).all(|pair| pair[0] < pair[1]),
        "every put must take a new, larger revision: {assigned:?}"
    );
}

/// Commits that name the same tables in opposite orders all finish, and each
/// one lands in both tables or neither.
pub async fn opposite_table_orders_commit_without_deadlock<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    const WRITERS: u8 = 8;
    const ROUNDS: u8 = 8;
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    let left = tid(b"order-left");
    let right = tid(b"order-right");
    let start = Arc::new(Barrier::new(usize::from(WRITERS)));
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let shared = Arc::clone(&store);
            let ready = Arc::clone(&start);
            let (mut one, mut other) = (left.clone(), right.clone());
            if writer % 2 == 1 {
                core::mem::swap(&mut one, &mut other);
            }
            tokio::spawn(async move {
                ready.wait().await;
                for round in 0..ROUNDS {
                    let value = Bytes::copy_from_slice(&[writer, round]);
                    let batch = put_batch(b"slot", value, None);
                    shared
                        .commit_table_batches(&[scoped(&one, &batch), scoped(&other, &batch)])
                        .await
                        .expect("an unconditional commit must succeed");
                }
            })
        })
        .collect();
    for writer in writers {
        timeout(Duration::from_secs(30), writer)
            .await
            .expect("opposite table orders must not deadlock")
            .expect("join writer");
    }
    let (l, r) = both(store.as_ref(), (&left, &right)).await;
    assert_eq!(l.len(), 1);
    assert_eq!(
        l[0].value, r[0].value,
        "the last commit must be the last one in both tables"
    );
}
