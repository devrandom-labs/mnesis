//! Laws of batch preconditions on expiring rows, and of how a rejection
//! reports and undoes a batch.

use core::fmt::Debug;
use core::future::Future;
use core::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use mnesis_store::StreamKey;
use mnesis_store::table::{
    CommittedBatch, ExpectedEntry, ExpiryTick, KeyConflict, MAX_TABLE_SCAN_BYTES, ScanLimit,
    StateTableStore, TableBatch, TableEntry, TableError, TableRange, TableRejection,
};
use tokio::sync::Barrier;

use crate::table::{put_batch, put_one, tick, tid, tkey};

/// A batch that puts `value` at `key` when `expected` holds.
fn put_if(key: &[u8], expected: ExpectedEntry, value: &'static [u8]) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch
        .expect(tkey(key), expected)
        .put(tkey(key), Bytes::from_static(value), None);
    batch.build().expect("one condition and one put")
}

fn conflicts<E: Debug>(outcome: Result<CommittedBatch, TableError<E>>) -> Vec<KeyConflict> {
    match outcome {
        Err(TableError::Rejected(rejection @ TableRejection::Conflict { .. })) => {
            rejection.conflicts().cloned().collect()
        }
        other => panic!("a failed precondition must be a conflict, got {other:?}"),
    }
}

pub(crate) async fn rows<S: StateTableStore>(store: &S, table: &StreamKey) -> Vec<TableEntry> {
    let page = store
        .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan table");
    assert_eq!(page.next_after, None, "the law's table must fit one page");
    page.entries
}

async fn expired<S: StateTableStore>(
    store: &S,
    table: &StreamKey,
    as_of: ExpiryTick,
) -> Vec<TableEntry> {
    let page = store
        .scan_expired_entries(table, as_of, None, ScanLimit::MAX)
        .await
        .expect("scan expired");
    assert_eq!(page.next_after, None, "the law's table must fit one page");
    page.entries
}

/// `AbsentOrExpired` admits a key without a row, at every tick.
pub async fn absent_or_expired_holds_on_absent_row<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"claim-absent");
    for (key, as_of) in [(b"first", 0), (b"later", u64::MAX)] {
        let committed = store
            .commit_table_batch(
                &table,
                &put_if(key, ExpectedEntry::AbsentOrExpired(tick(as_of)), b"claimed"),
            )
            .await
            .expect("AbsentOrExpired must admit an absent row");
        assert!(committed.last_revision.is_some());
    }
    assert_eq!(rows(&store, &table).await.len(), 2);
}

/// The boundary is inclusive: a row expiring at `e` is expired at `e`, not at
/// `e - 1`.
pub async fn absent_or_expired_boundary<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"claim-boundary");
    for expiry in [0, 1, u64::MAX - 1, u64::MAX] {
        if let Some(before) = expiry.checked_sub(1) {
            let revision = put_one(&store, &table, b"lease", b"held", Some(expiry)).await;
            let expected = ExpectedEntry::AbsentOrExpired(tick(before));
            assert_eq!(
                conflicts(
                    store
                        .commit_table_batch(&table, &put_if(b"lease", expected, b"stolen"))
                        .await
                ),
                [KeyConflict {
                    key: tkey(b"lease"),
                    expected,
                    actual: Some(revision),
                }]
            );
        }
        for as_of in [Some(expiry), expiry.checked_add(1)].into_iter().flatten() {
            put_one(&store, &table, b"lease", b"held", Some(expiry)).await;
            let claim = put_if(
                b"lease",
                ExpectedEntry::AbsentOrExpired(tick(as_of)),
                b"claimed",
            );
            let outcome = store.commit_table_batch(&table, &claim).await;
            assert!(
                outcome.is_ok(),
                "AbsentOrExpired({as_of}) must admit a row expiring at {expiry}: {outcome:?}"
            );
        }
    }
}

/// A row without expiry never expires.
pub async fn absent_or_expired_conflicts_on_unexpiring_row<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"claim-unexpiring");
    let revision = put_one(&store, &table, b"held", b"forever", None).await;
    let before = rows(&store, &table).await;
    for as_of in [0, 1, u64::MAX] {
        let expected = ExpectedEntry::AbsentOrExpired(tick(as_of));
        assert_eq!(
            conflicts(
                store
                    .commit_table_batch(&table, &put_if(b"held", expected, b"stolen"))
                    .await
            ),
            [KeyConflict {
                key: tkey(b"held"),
                expected,
                actual: Some(revision),
            }]
        );
    }
    assert_eq!(rows(&store, &table).await, before);
}

/// Replacing an expired row counts as a new write.
pub async fn absent_or_expired_put_takes_fresh_revision<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"claim-revision");
    let old = put_one(&store, &table, b"lease", b"old", Some(10)).await;
    let claimed = store
        .commit_table_batch(
            &table,
            &put_if(
                b"lease",
                ExpectedEntry::AbsentOrExpired(tick(10)),
                b"claimed",
            ),
        )
        .await
        .expect("an expired row can be replaced")
        .last_revision
        .expect("a put assigns a revision");
    assert!(
        claimed > old,
        "the replacing put's revision {claimed} must exceed the expired row's {old}"
    );
    let row = store
        .get_entry(&table, &tkey(b"lease"))
        .await
        .expect("get")
        .expect("the claimed row exists");
    assert_eq!(
        (row.revision, row.value.as_ref(), row.expires_at),
        (claimed, b"claimed".as_slice(), None)
    );
}

/// A sweeper that read an expired row cannot delete it once it was renewed.
pub async fn renewed_row_defeats_stale_sweeper_delete<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"sweeper");
    put_one(&store, &table, b"lease", b"old", Some(10)).await;
    let [seen] = <[TableEntry; 1]>::try_from(expired(&store, &table, tick(10)).await)
        .expect("the sweeper sees one expired row");

    let renewed = put_one(&store, &table, b"lease", b"renewed", Some(20)).await;
    let mut sweep = TableBatch::builder();
    sweep
        .expect(tkey(b"lease"), ExpectedEntry::Revision(seen.revision))
        .delete(tkey(b"lease"));
    assert_eq!(
        conflicts(
            store
                .commit_table_batch(&table, &sweep.build().expect("sweep"))
                .await
        ),
        [KeyConflict {
            key: tkey(b"lease"),
            expected: ExpectedEntry::Revision(seen.revision),
            actual: Some(renewed),
        }]
    );
    assert_eq!(
        rows(&store, &table).await,
        [TableEntry {
            key: tkey(b"lease"),
            revision: renewed,
            expires_at: Some(tick(20)),
            value: Bytes::from_static(b"renewed"),
        }]
    );
}

/// Pseudo-random ticks from a fixed seed (Knuth's MMIX linear congruential
/// generator), so a failure reproduces.
struct Ticks(u64);

impl Ticks {
    const fn draw(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        // The low bits of such a generator have short periods.
        self.0.rotate_left(32)
    }
}

/// `TableEntry::is_expired_at` and the expiry scan answer the same question.
pub async fn is_expired_at_agrees_with_scan_expired<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"expiry-agreement");
    let mut ticks = Ticks(1);
    let drawn: Vec<u64> = core::iter::repeat_with(|| ticks.draw()).take(24).collect();
    let boundaries = [0, 1, u64::MAX - 1, u64::MAX];
    let expiries = drawn
        .iter()
        .chain(&boundaries)
        .map(|raw| Some(*raw))
        .chain([None, None]);
    let mut seed = TableBatch::builder();
    for (index, expiry) in (0_u8..).zip(expiries) {
        seed.put(tkey(&[index]), Bytes::new(), expiry.map(tick));
    }
    store
        .commit_table_batch(&table, &seed.build().expect("seed"))
        .await
        .expect("seed rows");
    let all = rows(&store, &table).await;
    assert_eq!(all.len(), 30);

    let asked = drawn
        .iter()
        .flat_map(|raw| [raw.checked_sub(1), Some(*raw), raw.checked_add(1)])
        .flatten()
        .chain(boundaries);
    for as_of in asked.map(tick) {
        let mut found = expired(&store, &table, as_of).await;
        found.sort_by(|a, b| a.key.cmp(&b.key));
        let agreed: Vec<TableEntry> = all
            .iter()
            .filter(|row| row.is_expired_at(as_of))
            .cloned()
            .collect();
        assert_eq!(found, agreed, "expired rows at {as_of:?}");
    }
}

/// Contending claims on one expired row have exactly one winner.
pub async fn concurrent_absent_or_expired_admits_exactly_one<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    const CONTENDERS: usize = 16;
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    let table = tid(b"claim-race");
    put_one(store.as_ref(), &table, b"lease", b"expired", Some(10)).await;

    let barrier = Arc::new(Barrier::new(CONTENDERS));
    let expected = ExpectedEntry::AbsentOrExpired(tick(10));
    let claims: Vec<_> = (0..CONTENDERS)
        .map(|_| {
            let shared = Arc::clone(&store);
            let start = Arc::clone(&barrier);
            let target = table.clone();
            tokio::spawn(async move {
                let claim = put_if(b"lease", expected, b"claimed");
                start.wait().await;
                shared.commit_table_batch(&target, &claim).await
            })
        })
        .collect();

    let mut winners: Vec<NonZeroU64> = Vec::new();
    let mut lost = Vec::new();
    for claim in claims {
        match claim.await.expect("join claim") {
            Ok(committed) => winners.extend(committed.last_revision),
            refused => lost.extend(conflicts(refused)),
        }
    }
    let [winner] =
        <[NonZeroU64; 1]>::try_from(winners).expect("exactly one claim on an expired row must win");
    let refusal = KeyConflict {
        key: tkey(b"lease"),
        expected,
        actual: Some(winner),
    };
    assert_eq!(lost, vec![refusal; CONTENDERS - 1]);
}

/// A rejection names every failed precondition, not only the first.
pub async fn every_failed_precondition_is_reported<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"all-conflicts");
    // The failing keys are listed in descending order, so an adapter that
    // reports by key order fails too.
    let second = put_one(&store, &table, b"z-present", b"v", None).await;
    let third = put_one(&store, &table, b"m-current", b"v", None).await;
    let before = rows(&store, &table).await;

    let mut batch = TableBatch::builder();
    batch
        .expect(tkey(b"n-absent"), ExpectedEntry::Absent)
        .expect(tkey(b"z-present"), ExpectedEntry::Absent)
        .expect(tkey(b"m-current"), ExpectedEntry::Revision(third))
        .expect(tkey(b"a-missing"), ExpectedEntry::Present)
        .expect(
            tkey(b"b-claimable"),
            ExpectedEntry::AbsentOrExpired(tick(0)),
        )
        .put(tkey(b"leak"), Bytes::from_static(b"v"), None);
    assert_eq!(
        conflicts(
            store
                .commit_table_batch(&table, &batch.build().expect("five conditions"))
                .await
        ),
        [
            KeyConflict {
                key: tkey(b"z-present"),
                expected: ExpectedEntry::Absent,
                actual: Some(second),
            },
            KeyConflict {
                key: tkey(b"a-missing"),
                expected: ExpectedEntry::Present,
                actual: None,
            },
        ],
        "a conflict must report every failed precondition in condition order"
    );
    assert_eq!(rows(&store, &table).await, before);
}

/// Whatever the reason, a rejected batch leaves its table as it was.
pub async fn rejected_changes_nothing<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"rejected");
    put_one(&store, &table, b"kept", b"original", Some(10)).await;
    put_one(&store, &table, b"target", b"original", Some(20)).await;
    let before = (
        rows(&store, &table).await,
        expired(&store, &table, tick(u64::MAX)).await,
    );

    let damaging = || {
        let mut batch = TableBatch::builder();
        batch
            .put(tkey(b"kept"), Bytes::from_static(b"changed"), Some(tick(5)))
            .delete(tkey(b"target"))
            .put(tkey(b"added"), Bytes::from_static(b"changed"), None);
        batch
    };
    let mut conflicting = damaging();
    conflicting.expect(tkey(b"target"), ExpectedEntry::Absent);
    let mut oversized = damaging();
    // The key pushes the entry one byte over the largest one any adapter takes.
    oversized.put(tkey(b"o"), Bytes::from(vec![0; MAX_TABLE_SCAN_BYTES]), None);
    for batch in [conflicting, oversized] {
        let outcome = store
            .commit_table_batch(&table, &batch.build().expect("batch"))
            .await;
        assert!(
            matches!(outcome, Err(TableError::Rejected(_))),
            "the batch must be rejected: {outcome:?}"
        );
        let after = (
            rows(&store, &table).await,
            expired(&store, &table, tick(u64::MAX)).await,
        );
        assert_eq!(after, before, "a rejected batch must change nothing");
    }

    // The table still accepts writes.
    store
        .commit_table_batch(&table, &put_batch(b"kept", Bytes::new(), None))
        .await
        .expect("a rejection must not block later writes");
}
