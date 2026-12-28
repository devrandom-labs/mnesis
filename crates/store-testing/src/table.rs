//! Conformance checks for [`StateTableStore`], [`AtomicProjectionStore`], and
//! [`AllWatermarkStore`].

use core::fmt::{self, Debug};
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64};
use core::ops::Bound;
use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use futures::{StreamExt, pin_mut};
use mnesis::Id;
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointWrite,
};
use mnesis_store::store::{AllWatermarkStore, RawEventStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpectedEntry, ExpiredCursor,
    ExpiryTick, KeyConflict, MAX_TABLE_ID_LEN, MAX_TABLE_KEY_LEN, MAX_TABLE_SCAN_BYTES, ScanLimit,
    ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError, TableEntry, TableError,
    TableIdError, TableKey, TableRange, TableRejection,
};
use mnesis_store::{PendingBatch, PendingEnvelope, StreamKey};
use tokio::sync::{Barrier, Mutex};
use tokio::time::timeout;

use crate::row::{ConformanceRow, append_event_at, drain_all, envelope_for};

const SCHEMA_1: NonZeroU32 = NonZeroU32::MIN;
const SCHEMA_2: NonZeroU32 = NonZeroU32::new(2).expect("2 is non-zero");

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SameDisplayId(&'static [u8]);

impl fmt::Display for SameDisplayId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("colliding-table-display")
    }
}

impl AsRef<[u8]> for SameDisplayId {
    fn as_ref(&self) -> &[u8] {
        self.0
    }
}

pub(crate) fn tkey(raw: &[u8]) -> TableKey {
    TableKey::try_from_slice(raw).expect("valid test TableKey")
}

pub(crate) fn tid(raw: &[u8]) -> StreamKey {
    StreamKey::from_slice(raw)
}

fn limit(rows: usize) -> ScanLimit {
    ScanLimit::new(rows).expect("valid test ScanLimit")
}

pub(crate) const fn tick(raw: u64) -> ExpiryTick {
    ExpiryTick::from_raw(raw)
}

pub(crate) fn put_batch(key: &[u8], value: Bytes, expires_at: Option<ExpiryTick>) -> TableBatch {
    let mut b = TableBatch::builder();
    b.put(tkey(key), value, expires_at);
    b.build().expect("valid single-put batch")
}

pub(crate) fn delete_batch(key: &[u8]) -> TableBatch {
    let mut b = TableBatch::builder();
    b.delete(tkey(key));
    b.build().expect("valid single-delete batch")
}

pub(crate) async fn put_one<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    key: &[u8],
    value: &[u8],
    expires_at: Option<u64>,
) -> NonZeroU64 {
    let committed = store
        .commit_table_batch(
            table,
            &put_batch(key, Bytes::copy_from_slice(value), expires_at.map(tick)),
        )
        .await
        .expect("put_one must commit");
    assert_eq!(
        committed.deleted_entries, 0,
        "put must report zero deleted_entries"
    );
    committed.last_revision.expect("put must assign a revision")
}

async fn entry_keys<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    range: &TableRange,
) -> Vec<Vec<u8>> {
    let page = store
        .scan_entries(table, range, ScanLimit::MAX)
        .await
        .expect("scan_entries must succeed");
    assert!(page.next_after.is_none(), "full scan must finish in 1 page");
    page.entries
        .into_iter()
        .map(|e| e.key.as_bytes().to_vec())
        .collect()
}

// ═══════════════════════════════════════════════════════════════════════════
// 1. `put_get_delete_and_table_isolation`
// ═══════════════════════════════════════════════════════════════════════════

/// Independent tables, binary keys, empty values, overwrites, and deletes.
pub async fn put_get_delete_and_table_isolation<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    check_empty_table_and_noop_batch(&store).await;
    check_binary_keys_empty_values_and_overwrite(&store).await;
    check_table_isolation_across_colliding_ids(&store).await;
}

async fn check_empty_table_and_noop_batch<S: StateTableStore>(store: &S) {
    let table = tid(b"fresh-table");
    assert_eq!(
        store
            .get_entry(&table, &tkey(b"missing"))
            .await
            .expect("get"),
        None
    );
    let page = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan empty");
    assert!(page.entries.is_empty() && page.next_after.is_none());
    let exp = store
        .scan_expired_entries(&table, tick(u64::MAX), None, ScanLimit::MAX)
        .await
        .expect("scan expired empty");
    assert!(exp.entries.is_empty() && exp.next_after.is_none());
    let noop = store
        .commit_table_batch(&table, &TableBatch::default())
        .await
        .expect("empty batch");
    assert_eq!(
        noop,
        CommittedBatch {
            deleted_entries: 0,
            last_revision: None,
        }
    );
}

async fn check_binary_keys_empty_values_and_overwrite<S: StateTableStore>(store: &S) {
    let table = tid(b"crud");
    let max_key = vec![0xFF; MAX_TABLE_KEY_LEN];
    let r_empty = put_one(store, &table, &[0x00], b"", Some(5)).await;
    let r_max = put_one(store, &table, &max_key, b"ceiling-key", None).await;
    assert!(r_max > r_empty);

    let got_empty = store
        .get_entry(&table, &tkey(&[0x00]))
        .await
        .expect("get empty-value row")
        .expect("empty value is present, not absent");
    assert_eq!(got_empty.value, Bytes::new());
    assert_eq!(got_empty.revision, r_empty);
    assert_eq!(got_empty.expires_at, Some(tick(5)));

    let r_over = put_one(store, &table, &[0x00], b"updated", Some(99)).await;
    assert!(r_over > r_max);
    let updated = store
        .get_entry(&table, &tkey(&[0x00]))
        .await
        .expect("get overwritten")
        .expect("present");
    assert_eq!(updated.value.as_ref(), b"updated");
    assert_eq!(updated.revision, r_over);
    assert_eq!(updated.expires_at, Some(tick(99)));

    let del1 = store
        .commit_table_batch(&table, &delete_batch(&[0x00]))
        .await
        .expect("delete existing");
    assert_eq!(
        del1,
        CommittedBatch {
            deleted_entries: 1,
            last_revision: None,
        }
    );
    assert_eq!(
        store.get_entry(&table, &tkey(&[0x00])).await.expect("get"),
        None
    );
    let del2 = store
        .commit_table_batch(&table, &delete_batch(&[0x00]))
        .await
        .expect("delete already absent");
    assert_eq!(del2.deleted_entries, 0);
    assert!(
        store
            .get_entry(&table, &tkey(&max_key))
            .await
            .expect("get")
            .is_some()
    );
}

async fn check_table_isolation_across_colliding_ids<S: StateTableStore>(store: &S) {
    let prefix_a = tid(b"\x00\xff");
    let prefix_b = tid(b"\x00\xff\x00");
    let disp_bin = SameDisplayId(b"\xff\xfe");
    let disp_txt = SameDisplayId(b"0xfffe");
    put_one(store, &prefix_a, b"shared", b"from-a", Some(10)).await;
    put_one(store, &prefix_b, b"shared", b"from-b", Some(10)).await;
    put_one(store, &disp_bin, b"shared", b"bin", None).await;
    put_one(store, &disp_txt, b"shared", b"txt", None).await;

    assert_isolated_single_row_scans(store, &prefix_a, b"from-a", true).await;
    assert_isolated_single_row_scans(store, &prefix_b, b"from-b", true).await;
    assert_isolated_single_row_scans(store, &disp_bin, b"bin", false).await;
    assert_isolated_single_row_scans(store, &disp_txt, b"txt", false).await;

    let mut clear_a = TableBatch::builder();
    clear_a.delete_range(TableRange::all());
    let cleared = store
        .commit_table_batch(&prefix_a, &clear_a.build().expect("range batch"))
        .await
        .expect("clear prefix_a");
    assert_eq!(cleared.deleted_entries, 1);
    assert_eq!(
        store
            .get_entry(&prefix_a, &tkey(b"shared"))
            .await
            .expect("a"),
        None
    );
    assert_eq!(
        store
            .scan_entries(&prefix_a, &TableRange::all(), ScanLimit::MAX)
            .await
            .expect("scan cleared prefix_a")
            .entries,
        Vec::new()
    );
    assert_eq!(
        store
            .scan_expired_entries(&prefix_a, tick(u64::MAX), None, ScanLimit::MAX)
            .await
            .expect("scan_expired cleared prefix_a")
            .entries,
        Vec::new()
    );
    assert_isolated_single_row_scans(store, &prefix_b, b"from-b", true).await;
    assert_isolated_single_row_scans(store, &disp_bin, b"bin", false).await;
    assert_isolated_single_row_scans(store, &disp_txt, b"txt", false).await;
}

async fn assert_isolated_single_row_scans<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    expected_val: &[u8],
    expect_expired: bool,
) {
    let got = store
        .get_entry(table, &tkey(b"shared"))
        .await
        .expect("get isolated")
        .expect("isolated row present");
    assert_eq!(got.value.as_ref(), expected_val);

    let scanned = store
        .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan isolated");
    assert_eq!(
        scanned.entries.len(),
        1,
        "scan must not leak sibling table rows"
    );
    assert_eq!(scanned.entries[0].value.as_ref(), expected_val);
    assert_eq!(scanned.next_after, None);

    let expired = store
        .scan_expired_entries(table, tick(u64::MAX), None, ScanLimit::MAX)
        .await
        .expect("scan_expired isolated");
    if expect_expired {
        assert_eq!(
            expired.entries.len(),
            1,
            "expired scan must not leak sibling table rows"
        );
        assert_eq!(expired.entries[0].value.as_ref(), expected_val);
    } else {
        assert_eq!(expired.entries, Vec::new());
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 2. `aba_monotonic_revisions_across_delete_and_tables`
// ═══════════════════════════════════════════════════════════════════════════

/// Revisions strictly increase across deletes and across distinct tables,
/// defeating stale-revision ABA overwrites.
pub async fn aba_monotonic_revisions_across_delete_and_tables<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table_a = tid(b"aba-a");
    let table_b = tid(b"aba-b");
    let r1 = put_one(&store, &table_a, b"k", b"v1", None).await;
    store
        .commit_table_batch(&table_a, &delete_batch(b"k"))
        .await
        .expect("delete k");
    check_stale_revision_on_deleted_key(&store, &table_a, r1).await;

    let r2 = put_one(&store, &table_a, b"k", b"v2", None).await;
    assert!(
        r2 > r1,
        "recreated row revision {r2} must exceed deleted {r1}"
    );
    check_stale_revision_on_recreated_key(&store, &table_a, r1, r2).await;

    let r_b = put_one(&store, &table_b, b"k", b"vb", None).await;
    assert!(r_b > r2, "cross-table revision {r_b} must exceed {r2}");
    store
        .commit_table_batch(&table_b, &delete_batch(b"k"))
        .await
        .expect("delete in b");

    let mut multi = TableBatch::builder();
    multi.put(tkey(b"m1"), Bytes::from_static(b"1"), None).put(
        tkey(b"m2"),
        Bytes::from_static(b"2"),
        None,
    );
    let committed = store
        .commit_table_batch(&table_a, &multi.build().expect("multi"))
        .await
        .expect("commit multi");
    let r_m1 = store
        .get_entry(&table_a, &tkey(b"m1"))
        .await
        .expect("m1")
        .expect("m1 exists")
        .revision;
    let r_m2 = store
        .get_entry(&table_a, &tkey(b"m2"))
        .await
        .expect("m2")
        .expect("m2 exists")
        .revision;
    assert!(r_b < r_m1 && r_m1 < r_m2);
    assert_eq!(committed.last_revision, Some(r_m2));
}

async fn check_stale_revision_on_deleted_key<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    stale: NonZeroU64,
) {
    let mut batch = TableBatch::builder();
    batch
        .expect(tkey(b"k"), ExpectedEntry::Revision(stale))
        .put(tkey(b"k"), Bytes::from_static(b"aba"), None);
    let err = store
        .commit_table_batch(table, &batch.build().expect("batch"))
        .await
        .expect_err("deleted key must reject stale revision");
    assert!(matches!(
        err,
        TableError::Rejected(TableRejection::Conflict { first: KeyConflict {
            ref key,
            expected: ExpectedEntry::Revision(exp),
            actual: None }, .. }) if key == &tkey(b"k") && exp == stale
    ));
}

async fn check_stale_revision_on_recreated_key<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    stale: NonZeroU64,
    current: NonZeroU64,
) {
    let mut batch = TableBatch::builder();
    batch
        .expect(tkey(b"k"), ExpectedEntry::Revision(stale))
        .put(tkey(b"k"), Bytes::from_static(b"aba-overwrite"), None);
    let err = store
        .commit_table_batch(table, &batch.build().expect("batch"))
        .await
        .expect_err("recreated key must reject ABA stale revision");
    assert!(
        matches!(
            err,
            TableError::Rejected(TableRejection::Conflict { first: KeyConflict {
                ref key,
                expected: ExpectedEntry::Revision(exp),
                actual: Some(found) }, .. }) if key == &tkey(b"k") && exp == stale && found == current
        ),
        "ABA conflict must report current revision"
    );
    let intact = store
        .get_entry(table, &tkey(b"k"))
        .await
        .expect("get")
        .expect("row intact");
    assert_eq!(intact.value.as_ref(), b"v2");
    assert_eq!(intact.revision, current);
}

// ═══════════════════════════════════════════════════════════════════════════
// 3. `preconditions_absent_present_revision_and_rollback`
// ═══════════════════════════════════════════════════════════════════════════

/// Passing and failing `Absent`/`Present`/`Revision` preconditions and full
/// rollback of rows, revision counter, and expiry index on failure.
pub async fn preconditions_absent_present_revision_and_rollback<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"conds");
    let r1 = check_passing_preconditions(&store, &table).await;
    let r2 = put_one(&store, &table, b"k2", b"keep2", Some(20)).await;
    check_failing_preconditions_leave_all_state_intact(&store, &table, r1, r2).await;
}

async fn check_passing_preconditions<S: StateTableStore>(store: &S, table: &impl Id) -> NonZeroU64 {
    let mut create = TableBatch::builder();
    create.expect(tkey(b"k1"), ExpectedEntry::Absent).put(
        tkey(b"k1"),
        Bytes::from_static(b"init"),
        Some(tick(10)),
    );
    let r_init = store
        .commit_table_batch(table, &create.build().expect("create"))
        .await
        .expect("Absent on missing key")
        .last_revision
        .expect("rev");

    let mut present_cas = TableBatch::builder();
    present_cas.expect(tkey(b"k1"), ExpectedEntry::Present).put(
        tkey(b"k1"),
        Bytes::from_static(b"v2"),
        Some(tick(10)),
    );
    let r_v2 = store
        .commit_table_batch(table, &present_cas.build().expect("present"))
        .await
        .expect("Present on existing key")
        .last_revision
        .expect("rev");
    assert!(r_v2 > r_init);

    let mut rev_cas = TableBatch::builder();
    rev_cas
        .expect(tkey(b"k1"), ExpectedEntry::Revision(r_v2))
        .put(tkey(b"k1"), Bytes::from_static(b"keep1"), Some(tick(10)));
    store
        .commit_table_batch(table, &rev_cas.build().expect("rev cas"))
        .await
        .expect("Revision match")
        .last_revision
        .expect("rev")
}

async fn check_failing_preconditions_leave_all_state_intact<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    r1: NonZeroU64,
    r2: NonZeroU64,
) {
    assert_conflict(
        store,
        table,
        (b"k1", ExpectedEntry::Revision(r1)),
        (b"k2", ExpectedEntry::Absent),
        Some(r2),
    )
    .await;
    assert_conflict(
        store,
        table,
        (b"k2", ExpectedEntry::Present),
        (b"k3", ExpectedEntry::Present),
        None,
    )
    .await;
    assert_conflict(
        store,
        table,
        (b"k3", ExpectedEntry::Absent),
        (b"k1", ExpectedEntry::Revision(r2)),
        Some(r1),
    )
    .await;

    let e1 = store
        .get_entry(table, &tkey(b"k1"))
        .await
        .expect("k1")
        .expect("k1");
    let e2 = store
        .get_entry(table, &tkey(b"k2"))
        .await
        .expect("k2")
        .expect("k2");
    assert_eq!(
        (e1.revision, e1.value.as_ref(), e1.expires_at),
        (r1, b"keep1".as_slice(), Some(tick(10)))
    );
    assert_eq!(
        (e2.revision, e2.value.as_ref(), e2.expires_at),
        (r2, b"keep2".as_slice(), Some(tick(20)))
    );
    assert_eq!(
        store.get_entry(table, &tkey(b"k3")).await.expect("k3"),
        None
    );

    let expired = store
        .scan_expired_entries(table, tick(100), None, ScanLimit::MAX)
        .await
        .expect("expired");
    let exp_keys: Vec<&[u8]> = expired.entries.iter().map(|e| e.key.as_bytes()).collect();
    assert_eq!(exp_keys, vec![b"k1".as_slice(), b"k2".as_slice()]);

    let r_next = put_one(store, table, b"k4", b"after", None).await;
    assert!(
        r_next > r2,
        "revision after rejected precondition must strictly exceed prior {r2}, got {r_next}"
    );
}

async fn assert_conflict<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    passing: (&[u8], ExpectedEntry),
    failing: (&[u8], ExpectedEntry),
    expected_actual: Option<NonZeroU64>,
) {
    let mut b = TableBatch::builder();
    b.expect(tkey(passing.0), passing.1)
        .expect(tkey(failing.0), failing.1)
        .put(tkey(b"k1"), Bytes::from_static(b"corrupt"), Some(tick(99)))
        .delete(tkey(b"k2"))
        .put(tkey(b"k3"), Bytes::from_static(b"leaked"), Some(tick(5)));
    let err = store
        .commit_table_batch(table, &b.build().expect("batch"))
        .await
        .expect_err("batch must fail precondition");
    assert!(matches!(
        err,
        TableError::Rejected(TableRejection::Conflict { first: KeyConflict {
            ref key,
            expected,
            actual }, .. }) if key == &tkey(failing.0) && expected == failing.1 && actual == expected_actual
    ));
}

// ═══════════════════════════════════════════════════════════════════════════
// 4. `intra_batch_sequential_aliasing`
// ═══════════════════════════════════════════════════════════════════════════

/// Preconditions see pre-batch state, while mutations execute sequentially in
/// declaration order.
pub async fn intra_batch_sequential_aliasing<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    let table = tid(b"aliasing");
    check_conditions_observe_pre_batch_state(&store, &table).await;
    check_put_put_and_put_delete_in_one_batch(&store, &table).await;
    check_delete_range_then_put_and_put_then_delete_range(&store, &table).await;
}

async fn check_conditions_observe_pre_batch_state<S: StateTableStore>(store: &S, table: &impl Id) {
    let mut bad = TableBatch::builder();
    bad.put(tkey(b"pre"), Bytes::from_static(b"staged"), None)
        .expect(tkey(b"pre"), ExpectedEntry::Present);
    let err = store
        .commit_table_batch(table, &bad.build().expect("bad"))
        .await
        .expect_err("Present must check pre-batch state, not staged Put");
    assert!(matches!(
        err,
        TableError::Rejected(TableRejection::Conflict {
            first: KeyConflict { actual: None, .. },
            ..
        })
    ));
    assert_eq!(
        store
            .get_entry(store_id(table), &tkey(b"pre"))
            .await
            .expect("get"),
        None
    );
}

const fn store_id<I: Id>(id: &I) -> &I {
    id
}

async fn check_put_put_and_put_delete_in_one_batch<S: StateTableStore>(store: &S, table: &impl Id) {
    let mut b = TableBatch::builder();
    b.expect(tkey(b"p"), ExpectedEntry::Absent)
        .put(tkey(b"p"), Bytes::from_static(b"v1"), Some(tick(10)))
        .put(tkey(b"p"), Bytes::from_static(b"v2"), Some(tick(50)))
        .put(
            tkey(b"ephemeral"),
            Bytes::from_static(b"tmp"),
            Some(tick(5)),
        )
        .delete(tkey(b"ephemeral"))
        .delete(tkey(b"never-existed"));
    let res = store
        .commit_table_batch(table, &b.build().expect("aliasing batch"))
        .await
        .expect("commit aliasing");
    assert_eq!(res.deleted_entries, 1);
    assert!(res.last_revision.is_some());

    let p = store
        .get_entry(table, &tkey(b"p"))
        .await
        .expect("p")
        .expect("p");
    assert_eq!(p.value.as_ref(), b"v2");
    assert_eq!(p.expires_at, Some(tick(50)));
    assert!(p.revision < res.last_revision.expect("ephemeral put came after p"));
    assert_eq!(
        store
            .get_entry(table, &tkey(b"ephemeral"))
            .await
            .expect("ephemeral"),
        None
    );

    let early_exp = store
        .scan_expired_entries(table, tick(20), None, ScanLimit::MAX)
        .await
        .expect("scan early");
    assert!(
        early_exp.entries.is_empty(),
        "overwritten tick(10) and deleted tick(5) must not remain in expiry index"
    );
    let at_50 = store
        .scan_expired_entries(table, tick(50), None, ScanLimit::MAX)
        .await
        .expect("scan 50");
    assert_eq!(at_50.entries.len(), 1);
    assert_eq!(at_50.entries[0].key, tkey(b"p"));
}

async fn check_delete_range_then_put_and_put_then_delete_range<S: StateTableStore>(
    store: &S,
    table: &impl Id,
) {
    put_one(store, table, b"a/1", b"old1", Some(10)).await;
    let r_old2 = put_one(store, table, b"a/2", b"old2", Some(15)).await;
    put_one(store, table, b"b/1", b"keep", None).await;

    let mut b = TableBatch::builder();
    b.delete_range(TableRange::prefix(b"a/").expect("prefix a/"))
        .put(tkey(b"a/2"), Bytes::from_static(b"reborn"), Some(tick(80)))
        .put(tkey(b"c/1"), Bytes::from_static(b"temp"), Some(tick(12)))
        .delete_range(TableRange::prefix(b"c/").expect("prefix c/"));
    let res = store
        .commit_table_batch(table, &b.build().expect("range aliasing"))
        .await
        .expect("commit range aliasing");
    assert_eq!(res.deleted_entries, 3);

    assert_eq!(
        store.get_entry(table, &tkey(b"a/1")).await.expect("a/1"),
        None
    );
    assert_eq!(
        store.get_entry(table, &tkey(b"c/1")).await.expect("c/1"),
        None
    );
    let reborn = store
        .get_entry(table, &tkey(b"a/2"))
        .await
        .expect("a/2")
        .expect("a/2");
    assert_eq!(reborn.value.as_ref(), b"reborn");
    assert_eq!(reborn.expires_at, Some(tick(80)));
    assert!(reborn.revision > r_old2);
    assert!(
        store
            .get_entry(table, &tkey(b"b/1"))
            .await
            .expect("b/1")
            .is_some()
    );

    let exp_early = store
        .scan_expired_entries(table, tick(60), None, ScanLimit::MAX)
        .await
        .expect("scan 60");
    assert_eq!(
        exp_early
            .entries
            .iter()
            .map(|e| e.key.as_bytes())
            .collect::<Vec<_>>(),
        vec![b"p".as_slice()]
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// 5. `lexicographic_range_prefix_and_paging`
// ═══════════════════════════════════════════════════════════════════════════

/// Unsigned byte ordering, inclusive/exclusive bounds, `0xFF` prefixes, exact
/// row-limit `next_after`, and `MAX_TABLE_SCAN_BYTES` byte-cap paging.
pub async fn lexicographic_range_prefix_and_paging<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    check_unsigned_lexicographic_and_bounds(&store).await;
    check_prefix_and_row_limit_paging(&store).await;
    check_scan_byte_cap_boundaries(&store).await;
}

async fn check_unsigned_lexicographic_and_bounds<S: StateTableStore>(store: &S) {
    let table = tid(b"lex");
    let raw_keys: [&[u8]; 7] = [
        &[0xFF],
        &[0x80],
        &[0x7F, 0xFF],
        &[0x00, 0xFF],
        &[0x7F],
        &[0x00],
        &[0x00, 0x00],
    ];
    for k in raw_keys {
        put_one(store, &table, k, k, None).await;
    }
    let expected: Vec<Vec<u8>> = vec![
        vec![0x00],
        vec![0x00, 0x00],
        vec![0x00, 0xFF],
        vec![0x7F],
        vec![0x7F, 0xFF],
        vec![0x80],
        vec![0xFF],
    ];
    assert_eq!(
        entry_keys(store, &table, &TableRange::all()).await,
        expected
    );

    let inc_inc = TableRange::new(
        Bound::Included(tkey(&[0x00, 0xFF])),
        Bound::Included(tkey(&[0x80])),
    )
    .expect("inc..=inc");
    assert_eq!(
        entry_keys(store, &table, &inc_inc).await,
        vec![vec![0x00, 0xFF], vec![0x7F], vec![0x7F, 0xFF], vec![0x80]]
    );

    let exc_exc = TableRange::new(
        Bound::Excluded(tkey(&[0x00, 0xFF])),
        Bound::Excluded(tkey(&[0x80])),
    )
    .expect("exc..exc");
    assert_eq!(
        entry_keys(store, &table, &exc_exc).await,
        vec![vec![0x7F], vec![0x7F, 0xFF]]
    );

    let point = TableRange::new(
        Bound::Included(tkey(&[0x7F])),
        Bound::Included(tkey(&[0x7F])),
    )
    .expect("point range");
    assert_eq!(entry_keys(store, &table, &point).await, vec![vec![0x7F]]);

    let upper =
        TableRange::new(Bound::Unbounded, Bound::Excluded(tkey(&[0x00, 0xFF]))).expect("..exc");
    assert_eq!(
        entry_keys(store, &table, &upper).await,
        vec![vec![0x00], vec![0x00, 0x00]]
    );

    let lower =
        TableRange::new(Bound::Excluded(tkey(&[0x7F, 0xFF])), Bound::Unbounded).expect("exc..");
    assert_eq!(
        entry_keys(store, &table, &lower).await,
        vec![vec![0x80], vec![0xFF]]
    );
}

async fn check_prefix_and_row_limit_paging<S: StateTableStore>(store: &S) {
    let table = tid(b"prefix-page");
    let keys: [&[u8]; 9] = [
        &[0x10, 0xFE],
        &[0x10, 0xFF],
        &[0x10, 0xFF, 0x00],
        &[0x10, 0xFF, 0xFF],
        &[0x11],
        &[0xFF, 0xFE],
        &[0xFF, 0xFF],
        &[0xFF, 0xFF, 0x00],
        &[0xFF, 0xFF, 0xFF],
    ];
    for k in keys {
        put_one(store, &table, k, b"v", None).await;
    }
    assert_eq!(
        entry_keys(
            store,
            &table,
            &TableRange::prefix(&[0x10, 0xFF]).expect("p1")
        )
        .await,
        vec![
            vec![0x10, 0xFF],
            vec![0x10, 0xFF, 0x00],
            vec![0x10, 0xFF, 0xFF]
        ]
    );
    assert_eq!(
        entry_keys(
            store,
            &table,
            &TableRange::prefix(&[0xFF, 0xFF]).expect("p2")
        )
        .await,
        vec![
            vec![0xFF, 0xFF],
            vec![0xFF, 0xFF, 0x00],
            vec![0xFF, 0xFF, 0xFF]
        ]
    );
    assert_eq!(
        entry_keys(
            store,
            &table,
            &TableRange::prefix(b"").expect("empty prefix")
        )
        .await
        .len(),
        9
    );

    let pfx = TableRange::prefix(&[0x10, 0xFF]).expect("p1");
    let page1 = store
        .scan_entries(&table, &pfx, limit(2))
        .await
        .expect("p1");
    assert_eq!(page1.entries.len(), 2);
    assert_eq!(
        page1.next_after,
        Some(tkey(&[0x10, 0xFF, 0x00])),
        "partial page must supply next_after"
    );
    let resume = TableRange::new(
        Bound::Excluded(page1.next_after.expect("cursor")),
        pfx.end().clone(),
    )
    .expect("resume range");
    let page2 = store
        .scan_entries(&table, &resume, limit(1))
        .await
        .expect("p2");
    assert_eq!(page2.entries.len(), 1);
    assert_eq!(page2.entries[0].key, tkey(&[0x10, 0xFF, 0xFF]));
    assert_eq!(
        page2.next_after, None,
        "exact limit at end of range must yield next_after == None"
    );
}

async fn check_scan_byte_cap_boundaries<S: StateTableStore>(store: &S) {
    let slab = Bytes::from(vec![0x5A; MAX_TABLE_SCAN_BYTES]);
    let single_table = tid(b"byte-cap-single");
    store
        .commit_table_batch(
            &single_table,
            &put_batch(
                &[0x01],
                slab.slice(0..MAX_TABLE_SCAN_BYTES - 1),
                Some(tick(5)),
            ),
        )
        .await
        .expect("commit max-byte single row");
    let only = store
        .scan_entries(&single_table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan single 16MiB row");
    assert_eq!(only.entries.len(), 1);
    assert_eq!(only.next_after, None);

    put_one(store, &single_table, &[0x02], b"tail", Some(5)).await;
    let first = store
        .scan_entries(&single_table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan 16MiB + tail");
    let first_bytes: usize = first
        .entries
        .iter()
        .map(|e| e.key.as_bytes().len() + e.value.len())
        .sum();
    assert!(
        first_bytes <= MAX_TABLE_SCAN_BYTES,
        "page must never breach MAX_TABLE_SCAN_BYTES"
    );
    assert_eq!(first.entries.len(), 1);
    assert_eq!(first.next_after, Some(tkey(&[0x01])));

    check_exact_16mib_two_row_fit(store, &slab).await;
}

async fn check_exact_16mib_two_row_fit<S: StateTableStore>(store: &S, slab: &Bytes) {
    let table = tid(b"byte-cap-pair");
    let half_val = slab.slice(0..(MAX_TABLE_SCAN_BYTES / 2) - 1);
    for key_byte in [0x10_u8, 0x20_u8] {
        store
            .commit_table_batch(
                &table,
                &put_batch(&[key_byte], Bytes::clone(&half_val), Some(tick(9))),
            )
            .await
            .expect("commit 8MiB row");
    }
    let exact = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan exact 16MiB pair");
    assert_eq!(
        exact.entries.len(),
        2,
        "two rows totaling exact MAX_TABLE_SCAN_BYTES must fit in one page"
    );
    assert_eq!(exact.next_after, None);

    put_one(store, &table, &[0x30], b"x", Some(9)).await;
    let capped = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan 16MiB + 2B");
    let capped_bytes: usize = capped
        .entries
        .iter()
        .map(|e| e.key.as_bytes().len() + e.value.len())
        .sum();
    assert!(
        capped_bytes <= MAX_TABLE_SCAN_BYTES,
        "page must never breach MAX_TABLE_SCAN_BYTES"
    );
    assert_eq!(capped.entries.len(), 2);
    assert_eq!(capped.next_after, Some(tkey(&[0x20])));
    let rest_range =
        TableRange::new(Bound::Excluded(tkey(&[0x20])), Bound::Unbounded).expect("rest");
    let tail = store
        .scan_entries(&table, &rest_range, ScanLimit::MAX)
        .await
        .expect("scan tail");
    assert_eq!(tail.entries.len(), 1);
    assert_eq!(tail.entries[0].key, tkey(&[0x30]));
    assert_eq!(tail.next_after, None);

    let exp1 = store
        .scan_expired_entries(&table, tick(9), None, ScanLimit::MAX)
        .await
        .expect("expired byte cap p1");
    assert_eq!(exp1.entries.len(), 2);
    let cursor = exp1.next_after.expect("expired byte cap cursor");
    assert_eq!(cursor.key, tkey(&[0x20]));
    let exp2 = store
        .scan_expired_entries(&table, tick(9), Some(&cursor), ScanLimit::MAX)
        .await
        .expect("expired byte cap p2");
    assert_eq!(exp2.entries.len(), 1);
    assert_eq!(exp2.next_after, None);
}

// ═══════════════════════════════════════════════════════════════════════════
// 6. `expiry_index_ordering_cursor_and_cleanup`
// ═══════════════════════════════════════════════════════════════════════════

/// `expires_at <= as_of` boundary, `(expires_at, key)` tie-break ordering,
/// exclusive cursor paging, expiry updates, delete cleanup, and `u64::MAX`.
pub async fn expiry_index_ordering_cursor_and_cleanup<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    check_expiry_bounds_order_and_cursor(&store).await;
    check_expiry_updates_deletes_and_u64_max(&store).await;
    check_expiry_boundary_cursors(&store).await;
    check_expiry_sweep_and_delete_resume(&store).await;
}

async fn check_expiry_bounds_order_and_cursor<S: StateTableStore>(store: &S) {
    let table = tid(b"expiry");
    put_one(store, &table, &[0x80], b"20-hi", Some(20)).await;
    put_one(store, &table, &[0xFF], b"10-hi", Some(10)).await;
    put_one(store, &table, &[0x00], b"0-lo", Some(0)).await;
    put_one(store, &table, &[0x01], b"10-lo", Some(10)).await;
    put_one(store, &table, &[0x02], b"20-lo", Some(20)).await;
    put_one(store, &table, &[0x03], b"21-future", Some(21)).await;
    put_one(store, &table, &[0x04], b"immortal", None).await;

    let at_zero = store
        .scan_expired_entries(&table, tick(0), None, ScanLimit::MAX)
        .await
        .expect("tick 0");
    assert_eq!(at_zero.entries.len(), 1);
    assert_eq!(at_zero.entries[0].key, tkey(&[0x00]));

    let at_20 = store
        .scan_expired_entries(&table, tick(20), None, ScanLimit::MAX)
        .await
        .expect("tick 20");
    let got: Vec<(u64, Vec<u8>)> = at_20
        .entries
        .iter()
        .map(|e| {
            (
                e.expires_at.expect("exp").as_raw(),
                e.key.as_bytes().to_vec(),
            )
        })
        .collect();
    let expected = vec![
        (0, vec![0x00]),
        (10, vec![0x01]),
        (10, vec![0xFF]),
        (20, vec![0x02]),
        (20, vec![0x80]),
    ];
    assert_eq!(
        got, expected,
        "expired scan must include <= as_of in (expires_at, key) order"
    );

    let mut paged = Vec::new();
    let mut after: Option<ExpiredCursor> = None;
    for _ in 0..16 {
        let page = store
            .scan_expired_entries(&table, tick(20), after.as_ref(), limit(2))
            .await
            .expect("page expired");
        for entry in &page.entries {
            paged.push((
                entry.expires_at.expect("exp").as_raw(),
                entry.key.as_bytes().to_vec(),
            ));
        }
        after = page.next_after;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(after, None, "expired cursor pagination must terminate");
    assert_eq!(paged, expected);

    let exact_end = store
        .scan_expired_entries(
            &table,
            tick(20),
            Some(&ExpiredCursor {
                expires_at: tick(10),
                key: tkey(&[0xFF]),
            }),
            limit(2),
        )
        .await
        .expect("exact end cursor");
    assert_eq!(exact_end.entries.len(), 2);
    assert_eq!(exact_end.next_after, None);
}

async fn check_expiry_updates_deletes_and_u64_max<S: StateTableStore>(store: &S) {
    let table_a = tid(b"exp-mut-a");
    let table_b = tid(b"exp-mut-b");
    put_one(store, &table_a, b"shift", b"v1", Some(10)).await;
    put_one(store, &table_a, b"clear-exp", b"v1", Some(10)).await;
    put_one(store, &table_a, b"del-one", b"v1", Some(10)).await;
    put_one(store, &table_a, b"rng/1", b"v1", Some(10)).await;
    put_one(store, &table_a, b"rng/2", b"v1", Some(15)).await;
    put_one(store, &table_a, b"ceil", b"max", Some(u64::MAX)).await;
    put_one(store, &table_b, b"neighbor", b"b", Some(5)).await;

    put_one(store, &table_a, b"shift", b"v2", Some(40)).await;
    put_one(store, &table_a, b"clear-exp", b"v2", None).await;
    store
        .commit_table_batch(&table_a, &delete_batch(b"del-one"))
        .await
        .expect("delete");
    let mut del_rng = TableBatch::builder();
    del_rng.delete_range(TableRange::prefix(b"rng/").expect("rng/"));
    store
        .commit_table_batch(&table_a, &del_rng.build().expect("del_rng"))
        .await
        .expect("delete_range");

    let early = store
        .scan_expired_entries(&table_a, tick(39), None, ScanLimit::MAX)
        .await
        .expect("scan 39");
    assert!(
        early.entries.is_empty(),
        "stale expiry entries must be cleaned up on overwrite/delete/delete_range"
    );

    let all_exp = store
        .scan_expired_entries(&table_a, tick(u64::MAX), None, ScanLimit::MAX)
        .await
        .expect("scan u64::MAX");
    let keys: Vec<&[u8]> = all_exp.entries.iter().map(|e| e.key.as_bytes()).collect();
    assert_eq!(keys, vec![b"shift".as_slice(), b"ceil".as_slice()]);
    assert!(
        store
            .get_entry(&table_a, &tkey(b"clear-exp"))
            .await
            .expect("get clear-exp")
            .expect("still present")
            .expires_at
            .is_none()
    );
}

async fn check_expiry_boundary_cursors<S: StateTableStore>(store: &S) {
    let table = tid(b"exp-edge-cursors");
    let neighbor = tid(b"exp-edge-cursort");
    let max_raw = vec![0xFF; MAX_TABLE_KEY_LEN];
    let max_key = tkey(&max_raw);
    put_one(store, &table, b"early", b"1", Some(5)).await;
    put_one(store, &table, &max_raw, b"2", Some(10)).await;
    put_one(store, &table, b"ceil", b"3", Some(u64::MAX)).await;
    put_one(store, &neighbor, &[0x00], b"other", Some(1)).await;

    let future_cursor = ExpiredCursor {
        expires_at: tick(20),
        key: tkey(&[0x00]),
    };
    let beyond_as_of = store
        .scan_expired_entries(&table, tick(10), Some(&future_cursor), ScanLimit::MAX)
        .await
        .expect("after.expires_at > as_of must not panic");
    assert!(beyond_as_of.entries.is_empty() && beyond_as_of.next_after.is_none());

    let at_max_key = ExpiredCursor {
        expires_at: tick(10),
        key: max_key.clone(),
    };
    let end_10 = store
        .scan_expired_entries(&table, tick(10), Some(&at_max_key), ScanLimit::MAX)
        .await
        .expect("cursor at (as_of, max_key)");
    assert!(end_10.entries.is_empty() && end_10.next_after.is_none());

    let at_u64_max = ExpiredCursor {
        expires_at: tick(u64::MAX),
        key: max_key,
    };
    let end_ceil = store
        .scan_expired_entries(&table, tick(u64::MAX), Some(&at_u64_max), ScanLimit::MAX)
        .await
        .expect("cursor at (u64::MAX, max_key)");
    assert!(end_ceil.entries.is_empty() && end_ceil.next_after.is_none());
}

async fn check_expiry_sweep_and_delete_resume<S: StateTableStore>(store: &S) {
    let table = tid(b"exp-sweep-delete");
    for (key, exp) in [
        (b"k1".as_slice(), 10_u64),
        (b"k2", 10),
        (b"k3", 10),
        (b"k4", 15),
        (b"k5", 20),
        (b"k6", 50),
    ] {
        put_one(store, &table, key, key, Some(exp)).await;
    }

    let mut swept = Vec::new();
    let mut after: Option<ExpiredCursor> = None;
    for _ in 0..8 {
        let page = store
            .scan_expired_entries(&table, tick(20), after.as_ref(), limit(2))
            .await
            .expect("sweep page");
        if page.entries.is_empty() {
            break;
        }
        let mut del = TableBatch::builder();
        for entry in &page.entries {
            swept.push(entry.key.as_bytes().to_vec());
            del.delete(entry.key.clone());
        }
        store
            .commit_table_batch(&table, &del.build().expect("del swept"))
            .await
            .expect("delete swept page");
        after = page.next_after;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(
        swept,
        vec![
            b"k1".to_vec(),
            b"k2".to_vec(),
            b"k3".to_vec(),
            b"k4".to_vec(),
            b"k5".to_vec(),
        ],
        "resuming after a deleted cursor key must yield all remaining expired rows"
    );
    assert!(
        store
            .get_entry(&table, &tkey(b"k6"))
            .await
            .expect("k6")
            .is_some()
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// 7. `defensive_boundaries_table_id_and_entry_too_large`
// ═══════════════════════════════════════════════════════════════════════════

/// Table ID bounds (`0`, `4096`, `4097`) across all 4 methods and
/// `EntryTooLarge` (`MAX_TABLE_SCAN_BYTES` vs `+ 1`) with full batch rollback.
pub async fn defensive_boundaries_table_id_and_entry_too_large<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    check_table_id_bounds_on_all_four_methods(&store).await;
    check_entry_too_large_boundary_and_rollback(&store).await;
    check_distinct_key_count_boundaries(&store).await;
}

async fn check_table_id_bounds_on_all_four_methods<S: StateTableStore>(store: &S) {
    let empty_id = tid(b"");
    let max_id = tid(&vec![b't'; MAX_TABLE_ID_LEN]);
    let over_id = tid(&vec![b't'; MAX_TABLE_ID_LEN + 1]);

    assert_invalid_table_id(store, &empty_id, TableIdError::Empty).await;
    assert_invalid_table_id(
        store,
        &over_id,
        TableIdError::TooLong {
            actual: MAX_TABLE_ID_LEN + 1,
        },
    )
    .await;

    put_one(store, &max_id, b"k", b"ok", Some(7)).await;
    assert_eq!(
        store
            .get_entry(&max_id, &tkey(b"k"))
            .await
            .expect("get max_id")
            .expect("found")
            .value
            .as_ref(),
        b"ok"
    );
    assert_eq!(
        store
            .scan_entries(&max_id, &TableRange::all(), ScanLimit::MAX)
            .await
            .expect("scan max_id")
            .entries
            .len(),
        1
    );
    assert_eq!(
        store
            .scan_expired_entries(&max_id, tick(7), None, ScanLimit::MAX)
            .await
            .expect("scan_expired max_id")
            .entries
            .len(),
        1
    );
}

async fn assert_invalid_table_id<S: StateTableStore>(
    store: &S,
    bad_id: &impl Id,
    expected: TableIdError,
) {
    let key = tkey(b"k");
    assert!(matches!(
        store.get_entry(bad_id, &key).await,
        Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected
    ));
    assert!(matches!(
        store.scan_entries(bad_id, &TableRange::all(), limit(1)).await,
        Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected
    ));
    assert!(matches!(
        store.scan_expired_entries(bad_id, tick(0), None, limit(1)).await,
        Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected
    ));
    assert!(matches!(
        store.commit_table_batch(bad_id, &TableBatch::default()).await,
        Err(TableError::Rejected(TableRejection::InvalidTableId(err))) if err == expected
    ));
}

async fn check_entry_too_large_boundary_and_rollback<S: StateTableStore>(store: &S) {
    let table = tid(b"entry-size");
    let r_seed = put_one(store, &table, b"seed", b"alive", Some(10)).await;

    let max_key = vec![b'k'; MAX_TABLE_KEY_LEN];
    let exact_val = Bytes::from(vec![0x33; MAX_TABLE_SCAN_BYTES - MAX_TABLE_KEY_LEN]);
    let r_exact = store
        .commit_table_batch(&table, &put_batch(&max_key, exact_val, None))
        .await
        .expect("key + value == MAX_TABLE_SCAN_BYTES must succeed")
        .last_revision
        .expect("rev");
    store
        .commit_table_batch(&table, &delete_batch(&max_key))
        .await
        .expect("cleanup max entry");

    let over_val = Bytes::from(vec![0x44; MAX_TABLE_SCAN_BYTES]);
    let mut bad = TableBatch::builder();
    bad.delete(tkey(b"seed"))
        .put(tkey(b"innocent"), Bytes::from_static(b"no"), Some(tick(20)))
        .put(tkey(&[0x01]), over_val, None);
    let err = store
        .commit_table_batch(&table, &bad.build().expect("bad"))
        .await
        .expect_err("MAX_TABLE_SCAN_BYTES + 1 must reject as EntryTooLarge");
    assert!(matches!(
        err,
        TableError::Rejected(TableRejection::EntryTooLarge {
            actual,
            limit: lim,
        }) if actual == MAX_TABLE_SCAN_BYTES + 1 && lim == MAX_TABLE_SCAN_BYTES
    ));

    let seed = store
        .get_entry(&table, &tkey(b"seed"))
        .await
        .expect("seed")
        .expect("seed must survive failed batch");
    assert_eq!(
        (seed.revision, seed.value.as_ref()),
        (r_seed, b"alive".as_slice())
    );
    assert_eq!(
        store
            .get_entry(&table, &tkey(b"innocent"))
            .await
            .expect("innocent"),
        None
    );
    let exp = store
        .scan_expired_entries(&table, tick(100), None, ScanLimit::MAX)
        .await
        .expect("exp");
    assert_eq!(exp.entries.len(), 1);
    assert_eq!(exp.entries[0].key, tkey(b"seed"));
    let r_after = put_one(store, &table, b"after", b"ok", None).await;
    assert!(
        r_after > r_exact,
        "revision after rejected EntryTooLarge must strictly exceed prior {r_exact}, got {r_after}"
    );
}

async fn check_distinct_key_count_boundaries<S: StateTableStore>(store: &S) {
    for count in [64_u16, 65_u16, 512_u16] {
        check_single_key_count_batch(store, count).await;
    }
}

async fn check_single_key_count_batch<S: StateTableStore>(store: &S, count: u16) {
    let table = tid(format!("key-count-{count}").as_bytes());
    let mut init = TableBatch::builder();
    for idx in 0..count {
        let k = tkey(&idx.to_be_bytes());
        init.expect(k.clone(), ExpectedEntry::Absent).put(
            k,
            Bytes::from_static(b"v1"),
            Some(tick(u64::from(idx))),
        );
    }
    store
        .commit_table_batch(&table, &init.build().expect("init count batch"))
        .await
        .expect("commit absent+put batch");

    let first_scan = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan first");
    assert_eq!(first_scan.entries.len(), usize::from(count));
    for pair in first_scan.entries.windows(2) {
        assert!(pair[0].revision < pair[1].revision);
    }
    let last_first_rev = first_scan.entries.last().expect("non-empty").revision;

    let mut update = TableBatch::builder();
    for entry in &first_scan.entries {
        update
            .expect(entry.key.clone(), ExpectedEntry::Revision(entry.revision))
            .put(entry.key.clone(), Bytes::from_static(b"v2"), None);
    }
    store
        .commit_table_batch(&table, &update.build().expect("update count batch"))
        .await
        .expect("commit revision+put batch");

    let second_scan = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan second");
    assert_eq!(second_scan.entries.len(), usize::from(count));
    assert!(second_scan.entries[0].revision > last_first_rev);
    assert!(
        second_scan
            .entries
            .iter()
            .all(|e| e.value.as_ref() == b"v2")
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// 8. `concurrent_absent_and_cas_linearizability`
// ═══════════════════════════════════════════════════════════════════════════

/// 16-way `ExpectedEntry::Absent` single-winner race and 16-way CAS counter
/// race with opposite lock-key ordering and zero lost updates.
pub async fn concurrent_absent_and_cas_linearizability<S, C, F, Fut>(factory: &F)
where
    S: StateTableStore + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    check_concurrent_absent_single_winner(&store).await;
    check_concurrent_cas_counter_and_lock_order(&store).await;
    check_concurrent_delete_range_vs_per_key_and_bulk_cas(&store).await;
}

async fn check_concurrent_absent_single_winner<S: StateTableStore + 'static>(store: &Arc<S>) {
    const CONTENDERS: u8 = 16;
    let table = tid(b"race-absent");
    let barrier = Arc::new(Barrier::new(usize::from(CONTENDERS)));
    let mut handles = Vec::new();
    for worker in 0..CONTENDERS {
        let shared = Arc::clone(store);
        let gate = Arc::clone(&barrier);
        let tbl = table.clone();
        handles.push(tokio::spawn(async move {
            gate.wait().await;
            let mut b = TableBatch::builder();
            b.expect(tkey(b"slot"), ExpectedEntry::Absent).put(
                tkey(b"slot"),
                Bytes::copy_from_slice(&[worker]),
                None,
            );
            shared
                .commit_table_batch(&tbl, &b.build().expect("absent batch"))
                .await
        }));
    }

    let mut winner: Option<NonZeroU64> = None;
    let mut conflicts = Vec::new();
    for handle in handles {
        match handle.await.expect("join") {
            Ok(committed) => {
                assert!(winner.is_none(), "at most one Absent writer may win");
                winner = committed.last_revision;
            }
            Err(TableError::Rejected(TableRejection::Conflict {
                first:
                    KeyConflict {
                        expected: ExpectedEntry::Absent,
                        actual: Some(found),
                        ..
                    },
                ..
            })) => conflicts.push(found),
            other => panic!("unexpected Absent race outcome: {other:?}"),
        }
    }
    let win_rev = winner.expect("exactly one Absent writer must win");
    assert_eq!(conflicts.len(), usize::from(CONTENDERS - 1));
    assert!(conflicts.iter().all(|&r| r == win_rev));
}

async fn check_concurrent_cas_counter_and_lock_order<S: StateTableStore + 'static>(store: &Arc<S>) {
    const WORKERS: usize = 16;
    const STEPS: u64 = 4;
    let table = tid(b"race-cas");
    put_one(&**store, &table, b"ctr-a", &0_u64.to_be_bytes(), None).await;
    put_one(&**store, &table, b"ctr-b", &0_u64.to_be_bytes(), None).await;

    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut handles = Vec::new();
    for idx in 0..WORKERS {
        let shared = Arc::clone(store);
        let gate = Arc::clone(&barrier);
        let tbl = table.clone();
        let reverse = idx % 2 == 1;
        handles.push(tokio::spawn(async move {
            gate.wait().await;
            let mut revs = Vec::new();
            for _ in 0..STEPS {
                revs.push(cas_increment_pair(&*shared, &tbl, reverse).await);
            }
            revs
        }));
    }

    let mut all_revs = BTreeSet::new();
    for handle in handles {
        for rev in handle.await.expect("join cas worker") {
            assert!(all_revs.insert(rev), "duplicate revision assigned: {rev}");
        }
    }
    let expected_total = u64::try_from(WORKERS).expect("u64") * STEPS;
    assert_eq!(
        all_revs.len(),
        WORKERS * usize::try_from(STEPS).expect("usize")
    );
    assert_eq!(read_u64(&**store, &table, b"ctr-a").await, expected_total);
    assert_eq!(read_u64(&**store, &table, b"ctr-b").await, expected_total);
}

async fn read_u64<S: StateTableStore>(store: &S, table: &impl Id, key: &[u8]) -> u64 {
    let entry: TableEntry = store
        .get_entry(table, &tkey(key))
        .await
        .expect("read counter")
        .expect("counter exists");
    u64::from_be_bytes(entry.value.as_ref().try_into().expect("8-byte counter"))
}

async fn cas_increment_pair<S: StateTableStore>(
    store: &S,
    table: &impl Id,
    reverse: bool,
) -> NonZeroU64 {
    for _ in 0..512 {
        let a = store
            .get_entry(table, &tkey(b"ctr-a"))
            .await
            .expect("a")
            .expect("a");
        let b = store
            .get_entry(table, &tkey(b"ctr-b"))
            .await
            .expect("b")
            .expect("b");
        let next_a = u64::from_be_bytes(a.value.as_ref().try_into().expect("8B")) + 1;
        let next_b = u64::from_be_bytes(b.value.as_ref().try_into().expect("8B")) + 1;
        let mut batch = TableBatch::builder();
        if reverse {
            batch
                .expect(tkey(b"ctr-b"), ExpectedEntry::Revision(b.revision))
                .expect(tkey(b"ctr-a"), ExpectedEntry::Revision(a.revision))
                .put(
                    tkey(b"ctr-b"),
                    Bytes::copy_from_slice(&next_b.to_be_bytes()),
                    None,
                )
                .put(
                    tkey(b"ctr-a"),
                    Bytes::copy_from_slice(&next_a.to_be_bytes()),
                    None,
                );
        } else {
            batch
                .expect(tkey(b"ctr-a"), ExpectedEntry::Revision(a.revision))
                .expect(tkey(b"ctr-b"), ExpectedEntry::Revision(b.revision))
                .put(
                    tkey(b"ctr-a"),
                    Bytes::copy_from_slice(&next_a.to_be_bytes()),
                    None,
                )
                .put(
                    tkey(b"ctr-b"),
                    Bytes::copy_from_slice(&next_b.to_be_bytes()),
                    None,
                );
        }
        match store
            .commit_table_batch(table, &batch.build().expect("cas batch"))
            .await
        {
            Ok(committed) => return committed.last_revision.expect("put rev"),
            Err(TableError::Rejected(TableRejection::Conflict { .. })) => {
                tokio::task::yield_now().await;
            }
            Err(other) => panic!("unexpected CAS error: {other:?}"),
        }
    }
    panic!("CAS retry budget exhausted")
}

async fn check_concurrent_delete_range_vs_per_key_and_bulk_cas<S: StateTableStore + 'static>(
    store: &Arc<S>,
) {
    let table = tid(b"race-range-vs-key");
    for round in 0_u8..8_u8 {
        run_delete_range_serialization_round(store, &table, round).await;
    }
    let cas_table = tid(b"race-bulk65-vs-small2");
    for round in 0_u8..10_u8 {
        run_bulk_65_vs_small_2_revision_cas_round(store, &cas_table, round).await;
    }
}

async fn run_bulk_65_vs_small_2_revision_cas_round<S: StateTableStore + 'static>(
    store: &Arc<S>,
    table: &StreamKey,
    round: u8,
) {
    let mut seed = TableBatch::builder();
    seed.delete_range(TableRange::all());
    for idx in 0_u16..65_u16 {
        seed.put(
            tkey(&idx.to_be_bytes()),
            Bytes::copy_from_slice(&[round, 0]),
            None,
        );
    }
    store
        .commit_table_batch(table, &seed.build().expect("seed 65"))
        .await
        .expect("seed 65 rows for bulk vs small CAS");

    let seeded = store
        .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan seeded 65");
    assert_eq!(seeded.entries.len(), 65);
    let revs: Vec<NonZeroU64> = seeded.entries.iter().map(|e| e.revision).collect();
    let [batch_a, batch_b, batch_c] = build_bulk_vs_small_cas_batches(&revs);

    let barrier = Arc::new(Barrier::new(3));
    let spawn_one = |batch: TableBatch| {
        let shared = Arc::clone(store);
        let gate = Arc::clone(&barrier);
        let tbl = table.clone();
        tokio::spawn(async move {
            gate.wait().await;
            shared.commit_table_batch(&tbl, &batch).await
        })
    };
    let task_a = spawn_one(batch_a);
    let task_b = spawn_one(batch_b);
    let task_c = spawn_one(batch_c);
    let outcomes = [
        task_a.await.expect("join bulk 65"),
        task_b.await.expect("join small 1"),
        task_c.await.expect("join small 2"),
    ];
    verify_bulk_vs_small_cas_outcomes(&**store, table, round, &revs, outcomes).await;
}

fn build_bulk_vs_small_cas_batches(revs: &[NonZeroU64]) -> [TableBatch; 3] {
    let mut bulk = TableBatch::builder();
    for (idx, &rev) in revs.iter().enumerate() {
        let k = tkey(&u16::try_from(idx).expect("u16").to_be_bytes());
        bulk.expect(k.clone(), ExpectedEntry::Revision(rev)).put(
            k,
            Bytes::from_static(b"bulk"),
            None,
        );
    }
    let mut small_1 = TableBatch::builder();
    for idx in [0_u16, 1_u16] {
        let k = tkey(&idx.to_be_bytes());
        small_1
            .expect(k.clone(), ExpectedEntry::Revision(revs[usize::from(idx)]))
            .put(k, Bytes::from_static(b"small1"), None);
    }
    let mut small_2 = TableBatch::builder();
    for idx in [2_u16, 3_u16] {
        let k = tkey(&idx.to_be_bytes());
        small_2
            .expect(k.clone(), ExpectedEntry::Revision(revs[usize::from(idx)]))
            .put(k, Bytes::from_static(b"small2"), None);
    }
    [
        bulk.build().expect("bulk 65"),
        small_1.build().expect("small 1"),
        small_2.build().expect("small 2"),
    ]
}

type TableCommitOutcome<E> = Result<CommittedBatch, TableError<E>>;

async fn verify_bulk_vs_small_cas_outcomes<S: StateTableStore>(
    store: &S,
    table: &StreamKey,
    round: u8,
    revs: &[NonZeroU64],
    outcomes: [TableCommitOutcome<S::Error>; 3],
) {
    let after = store
        .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan after bulk vs small CAS");
    assert_eq!(after.entries.len(), 65);
    match outcomes {
        [
            Ok(_),
            Err(TableError::Rejected(TableRejection::Conflict { .. })),
            Err(TableError::Rejected(TableRejection::Conflict { .. })),
        ] => {
            for (entry, &old_rev) in after.entries.iter().zip(revs) {
                assert_eq!(entry.value.as_ref(), b"bulk");
                assert!(entry.revision > old_rev);
            }
        }
        [
            Err(TableError::Rejected(TableRejection::Conflict { .. })),
            Ok(_),
            Ok(_),
        ] => {
            for entry in &after.entries[0..2] {
                assert_eq!(entry.value.as_ref(), b"small1");
            }
            for entry in &after.entries[2..4] {
                assert_eq!(entry.value.as_ref(), b"small2");
            }
            for (entry, &old_rev) in after.entries[4..65].iter().zip(&revs[4..65]) {
                assert_eq!(entry.value.as_ref(), &[round, 0]);
                assert_eq!(entry.revision, old_rev);
            }
        }
        other => panic!(
            "bulk-65 and small-2 Revision CAS batches must be mutually exclusive, got {other:?}"
        ),
    }
}

async fn run_delete_range_serialization_round<S: StateTableStore + 'static>(
    store: &Arc<S>,
    table: &StreamKey,
    round: u8,
) {
    let mut seed = TableBatch::builder();
    seed.delete_range(TableRange::all());
    for idx in 0_u16..65_u16 {
        seed.put(
            tkey(&idx.to_be_bytes()),
            Bytes::copy_from_slice(&[round, 0]),
            None,
        );
    }
    store
        .commit_table_batch(table, &seed.build().expect("seed 65"))
        .await
        .expect("seed 65 rows");

    let barrier = Arc::new(Barrier::new(4));
    let mut tasks = Vec::new();
    for role in 0_u8..4_u8 {
        let shared = Arc::clone(store);
        let gate = Arc::clone(&barrier);
        let tbl = table.clone();
        let batch = build_range_race_batch(role, round);
        tasks.push(tokio::spawn(async move {
            gate.wait().await;
            (role, shared.commit_table_batch(&tbl, &batch).await)
        }));
    }

    for task in tasks {
        let (role, outcome) = task.await.expect("join range race");
        if role == 0 {
            outcome.expect("unconditional DeleteRange + sentinel Put must succeed");
        } else {
            assert!(
                matches!(
                    outcome,
                    Ok(_)
                        | Err(TableError::Rejected(TableRejection::Conflict {
                            first: KeyConflict {
                                expected: ExpectedEntry::Present,
                                actual: None,
                                ..
                            },
                            ..
                        }))
                ),
                "unexpected conditional batch outcome against DeleteRange: {outcome:?}"
            );
        }
    }

    let remaining = store
        .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
        .await
        .expect("scan post-range race");
    assert_eq!(
        remaining.entries.len(),
        1,
        "conditional Put serialized after DeleteRange must reject, never resurrecting wiped keys"
    );
    assert_eq!(remaining.entries[0].key, tkey(b"sentinel"));
    assert_eq!(remaining.entries[0].value.as_ref(), &[round, 0xDD]);
}

fn build_range_race_batch(role: u8, round: u8) -> TableBatch {
    let mut b = TableBatch::builder();
    match role {
        0 => {
            b.delete_range(TableRange::all()).put(
                tkey(b"sentinel"),
                Bytes::copy_from_slice(&[round, 0xDD]),
                None,
            );
        }
        1 => {
            for idx in 0_u16..65_u16 {
                let k = tkey(&idx.to_be_bytes());
                b.expect(k.clone(), ExpectedEntry::Present).put(
                    k,
                    Bytes::copy_from_slice(&[round, 0x65]),
                    None,
                );
            }
        }
        2 => {
            for idx in [0_u16, 32_u16] {
                let k = tkey(&idx.to_be_bytes());
                b.expect(k.clone(), ExpectedEntry::Present).put(
                    k,
                    Bytes::copy_from_slice(&[round, 2]),
                    None,
                );
            }
        }
        _ => {
            for idx in [64_u16, 1_u16] {
                let k = tkey(&idx.to_be_bytes());
                b.expect(k.clone(), ExpectedEntry::Present).put(
                    k,
                    Bytes::copy_from_slice(&[round, 3]),
                    None,
                );
            }
        }
    }
    b.build().expect("range race batch")
}

// ═══════════════════════════════════════════════════════════════════════════
// `AtomicProjectionStore` Conformance Checks
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Clone, Copy)]
struct AtomicIds<'a> {
    ckpt: &'a StreamKey,
    table_a: &'a StreamKey,
    table_b: &'a StreamKey,
}

/// Multi-table atomic checkpoint commit and full rollback on checkpoint,
/// duplicate-table, `Advance`+`tables_to_clear`, or table rejections.
pub async fn atomic_commit_and_rollback_on_checkpoint_or_table_rejection<S, P, C, F, Fut>(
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
    assert!(p1 < p2, "kit misuse: positions must satisfy p1 < p2");
    let (store, _guard) = factory().await;
    let ckpt = tid(b"proj-ckpt");
    let table_a = tid(b"proj-a");
    let table_b = tid(b"proj-b");
    let ids = AtomicIds {
        ckpt: &ckpt,
        table_a: &table_a,
        table_b: &table_b,
    };

    let rev1 = commit_initial_projection(&store, ids, p1).await;
    check_checkpoint_and_advance_rejections(&store, ids, rev1, (p1, p2)).await;
    check_duplicate_table_rejections(&store, ids, rev1, p2).await;
    check_table_conflict_and_size_rollback(&store, ids, rev1, p2).await;
    check_table_invalid_id_rollback(&store, ids, rev1, p2).await;
}

async fn commit_initial_projection<S, P>(store: &S, ids: AtomicIds<'_>, p1: P) -> NonZeroU64
where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let state = b"s1".to_vec();
    let ba = put_batch(b"ka", Bytes::from_static(b"va1"), Some(tick(10)));
    let bb = put_batch(b"kb", Bytes::from_static(b"vb1"), None);
    let rev = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: p1,
                state: &state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[
                ScopedTableBatch {
                    table: ids.table_a,
                    batch: &ba,
                },
                ScopedTableBatch {
                    table: ids.table_b,
                    batch: &bb,
                },
            ],
        )
        .await
        .expect("initial atomic commit");
    assert_eq!(
        store
            .hydrate_checkpoint(ids.ckpt, SCHEMA_1)
            .await
            .expect("hydrate"),
        CheckpointHydrated::Found {
            revision: rev,
            position: p1,
            state,
        }
    );
    let ka = store
        .get_entry(ids.table_a, &tkey(b"ka"))
        .await
        .expect("ka")
        .expect("ka present");
    let kb = store
        .get_entry(ids.table_b, &tkey(b"kb"))
        .await
        .expect("kb")
        .expect("kb present");
    assert!(
        ka.revision < kb.revision,
        "revisions across ScopedTableBatch slice must advance monotonically in declaration order"
    );
    rev
}

async fn check_checkpoint_and_advance_rejections<S, P>(
    store: &S,
    ids: AtomicIds<'_>,
    rev1: NonZeroU64,
    positions: (P, P),
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (p1, p2) = positions;
    let state2 = b"s2".to_vec();
    let mut_a = put_batch(b"rogue", Bytes::from_static(b"no"), None);
    let scoped = [ScopedTableBatch {
        table: ids.table_a,
        batch: &mut_a,
    }];

    let conflict = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Advance,
            },
            &[],
            &scoped,
        )
        .await
        .expect_err("stale expected: None must conflict");
    assert!(matches!(
        conflict,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::Conflict {
            expected: None,
            actual: Some(r),
        }) if r == rev1
    ));

    let non_inc = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_1,
                position: p1,
                state: &state2,
                mode: CheckpointMode::Advance,
            },
            &[],
            &scoped,
        )
        .await
        .expect_err("non-increasing position");
    assert!(matches!(
        non_inc,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::NonIncreasingPosition)
    ));

    check_advance_with_clears_rejected(store, ids, rev1, p2).await;
}

async fn check_advance_with_clears_rejected<S, P>(
    store: &S,
    ids: AtomicIds<'_>,
    rev1: NonZeroU64,
    p2: P,
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let state2 = b"s2".to_vec();
    let mut_a = put_batch(b"rogue", Bytes::from_static(b"no"), None);
    let bad_clear = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_1,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Advance,
            },
            &[ids.table_a],
            &[ScopedTableBatch {
                table: ids.table_a,
                batch: &mut_a,
            }],
        )
        .await
        .expect_err("tables_to_clear under Advance must reject as InvalidRebuild");
    assert!(matches!(
        bad_clear,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::InvalidRebuild)
    ));
    assert_eq!(
        store
            .get_entry(ids.table_a, &tkey(b"rogue"))
            .await
            .expect("rogue"),
        None
    );
    assert!(
        store
            .get_entry(ids.table_a, &tkey(b"ka"))
            .await
            .expect("ka")
            .is_some()
    );
}

async fn check_duplicate_table_rejections<S, P>(
    store: &S,
    ids: AtomicIds<'_>,
    rev1: NonZeroU64,
    p2: P,
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let state2 = b"s2".to_vec();
    let ok_a = put_batch(b"uncommitted", Bytes::from_static(b"no"), None);
    let dup = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_1,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[
                ScopedTableBatch {
                    table: ids.table_a,
                    batch: &ok_a,
                },
                ScopedTableBatch {
                    table: ids.table_a,
                    batch: &ok_a,
                },
            ],
        )
        .await
        .expect_err("duplicate table in tables");
    assert!(
        matches!(dup, AtomicCheckpointError::Tables(TableBatchesError::DuplicateTable { ref table }) if table == ids.table_a)
    );

    let dup_clear = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_2,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Rebuild,
            },
            &[ids.table_a, ids.table_a],
            &[],
        )
        .await
        .expect_err("duplicate table in tables_to_clear");
    assert!(
        matches!(dup_clear, AtomicCheckpointError::Tables(TableBatchesError::DuplicateTable { ref table }) if table == ids.table_a)
    );
}

async fn check_table_conflict_and_size_rollback<S, P>(
    store: &S,
    ids: AtomicIds<'_>,
    rev1: NonZeroU64,
    p2: P,
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let state2 = b"s2".to_vec();
    let ok_a = put_batch(b"uncommitted", Bytes::from_static(b"no"), None);
    let mut conflict_b = TableBatch::builder();
    conflict_b.expect(tkey(b"kb"), ExpectedEntry::Absent);
    let conflict_batch = conflict_b.build().expect("conflict_b");

    let err_conflict = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_1,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[
                ScopedTableBatch {
                    table: ids.table_a,
                    batch: &ok_a,
                },
                ScopedTableBatch {
                    table: ids.table_b,
                    batch: &conflict_batch,
                },
            ],
        )
        .await
        .expect_err("table_b conflict must abort checkpoint and table_a");
    assert!(matches!(
        err_conflict,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::Conflict { .. },
        }) if table == ids.table_b
    ));

    let oversized = put_batch(&[0x01], Bytes::from(vec![0x11; MAX_TABLE_SCAN_BYTES]), None);
    let err_large = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_1,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[
                ScopedTableBatch {
                    table: ids.table_a,
                    batch: &ok_a,
                },
                ScopedTableBatch {
                    table: ids.table_b,
                    batch: &oversized,
                },
            ],
        )
        .await
        .expect_err("oversized entry must abort checkpoint and table_a");
    assert!(matches!(
        err_large,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::EntryTooLarge { .. },
        }) if table == ids.table_b
    ));
}

async fn check_table_invalid_id_rollback<S, P>(
    store: &S,
    ids: AtomicIds<'_>,
    rev1: NonZeroU64,
    p2: P,
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let state2 = b"s2".to_vec();
    let ok_a = put_batch(b"uncommitted", Bytes::from_static(b"no"), None);
    let empty_tbl = tid(b"");
    let err_id = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_1,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[
                ScopedTableBatch {
                    table: ids.table_a,
                    batch: &ok_a,
                },
                ScopedTableBatch {
                    table: &empty_tbl,
                    batch: &ok_a,
                },
            ],
        )
        .await
        .expect_err("invalid table id must abort checkpoint and table_a");
    assert!(matches!(
        err_id,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            rejection: TableRejection::InvalidTableId(TableIdError::Empty),
            ..
        })
    ));

    let err_clear_id = store
        .commit_checkpoint_with_tables(
            ids.ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: SCHEMA_2,
                position: p2,
                state: &state2,
                mode: CheckpointMode::Rebuild,
            },
            &[&empty_tbl],
            &[],
        )
        .await
        .expect_err("invalid table id in tables_to_clear must reject");
    assert!(matches!(
        err_clear_id,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            rejection: TableRejection::InvalidTableId(TableIdError::Empty),
            ..
        })
    ));

    assert_eq!(
        store
            .get_entry(ids.table_a, &tkey(b"uncommitted"))
            .await
            .expect("a"),
        None,
        "rejected atomic commit must not mutate earlier ScopedTableBatch tables"
    );
    assert!(matches!(
        store.hydrate_checkpoint(ids.ckpt, SCHEMA_1).await.expect("ckpt"),
        CheckpointHydrated::Found { revision, state, .. } if revision == rev1 && state == b"s1"
    ));
}

/// `CheckpointMode::Rebuild` clears `tables_to_clear` atomically before
/// evaluating `tables` preconditions, and a racing stale rebuild cannot wipe
/// the winner's rows.
pub async fn rebuild_clears_tables_before_evaluating_preconditions<S, P, C, F, Fut>(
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
    assert!(p1 < p2, "kit misuse: positions must satisfy p1 < p2");
    let (store, _guard) = factory().await;
    let ckpt = tid(b"rebuild-ckpt");
    let table_a = tid(b"rebuild-a");
    let table_b = tid(b"rebuild-b");
    let untouched = tid(b"rebuild-untouched");

    let (ckpt_r1, r_old_row) =
        seed_pre_rebuild_state(&store, &ckpt, (&table_a, &table_b, &untouched), p2).await;
    check_failed_rebuilds_preserve_tables_and_expiry(
        &store,
        &ckpt,
        (&table_a, &table_b),
        (ckpt_r1, r_old_row),
        (p1, p2),
    )
    .await;
    let ckpt_r2 = execute_valid_rebuild(&store, &ckpt, (&table_a, &table_b), ckpt_r1, p1).await;
    assert_stale_racer_rejected(&store, &ckpt, (&table_a, &table_b), (ckpt_r1, ckpt_r2), p1).await;
    assert_post_rebuild_rows(&store, (&table_a, &table_b, &untouched), r_old_row).await;
}

async fn seed_pre_rebuild_state<S, P>(
    store: &S,
    ckpt: &StreamKey,
    tables: (&StreamKey, &StreamKey, &StreamKey),
    p2: P,
) -> (NonZeroU64, NonZeroU64)
where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (table_a, table_b, untouched) = tables;
    put_one(store, untouched, b"keep", b"untouched", None).await;
    let mut seed_a = TableBatch::builder();
    seed_a
        .put(tkey(b"stale"), Bytes::from_static(b"gone"), Some(tick(10)))
        .put(tkey(b"reused"), Bytes::from_static(b"old"), Some(tick(10)));
    let batch_a = seed_a.build().expect("seed_a");
    let batch_b = put_batch(b"b-stale", Bytes::from_static(b"gone-b"), Some(tick(15)));
    let v1 = b"v1".to_vec();
    let ckpt_r1 = store
        .commit_checkpoint_with_tables(
            ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: p2,
                state: &v1,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[
                ScopedTableBatch {
                    table: table_a,
                    batch: &batch_a,
                },
                ScopedTableBatch {
                    table: table_b,
                    batch: &batch_b,
                },
            ],
        )
        .await
        .expect("seed v1");
    let r_old_row = store
        .get_entry(table_a, &tkey(b"reused"))
        .await
        .expect("reused")
        .expect("reused")
        .revision;
    assert_eq!(
        store
            .hydrate_checkpoint(ckpt, SCHEMA_2)
            .await
            .expect("stale"),
        CheckpointHydrated::Stale {
            revision: ckpt_r1,
            stored_schema: SCHEMA_1,
        }
    );
    (ckpt_r1, r_old_row)
}

async fn check_failed_rebuilds_preserve_tables_and_expiry<S, P>(
    store: &S,
    ckpt: &StreamKey,
    cleared: (&StreamKey, &StreamKey),
    revs: (NonZeroU64, NonZeroU64),
    positions: (P, P),
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (table_a, table_b) = cleared;
    let (ckpt_r1, r_old_row) = revs;
    let (p1, p2) = positions;
    let bad_state = b"aborted".to_vec();

    let absent_ckpt = tid(b"rebuild-absent-ckpt");
    let err_absent = store
        .commit_checkpoint_with_tables(
            &absent_ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_2,
                position: p1,
                state: &bad_state,
                mode: CheckpointMode::Rebuild,
            },
            &[table_a, table_b],
            &[],
        )
        .await
        .expect_err("Rebuild on absent checkpoint must reject");
    assert!(matches!(
        err_absent,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::InvalidRebuild)
    ));
    assert_eq!(
        store
            .hydrate_checkpoint(&absent_ckpt, SCHEMA_2)
            .await
            .expect("hydrate absent_ckpt"),
        CheckpointHydrated::Absent
    );

    let err_same_schema = store
        .commit_checkpoint_with_tables(
            ckpt,
            CheckpointWrite {
                expected: Some(ckpt_r1),
                schema_version: SCHEMA_1,
                position: p1,
                state: &bad_state,
                mode: CheckpointMode::Rebuild,
            },
            &[table_a, table_b],
            &[],
        )
        .await
        .expect_err("Rebuild to identical schema must reject");
    assert!(matches!(
        err_same_schema,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::InvalidRebuild)
    ));

    assert_post_clear_conflict_rolls_back_clear(
        store,
        ckpt,
        cleared,
        (ckpt_r1, r_old_row),
        (p1, p2),
    )
    .await;
}

async fn assert_post_clear_conflict_rolls_back_clear<S, P>(
    store: &S,
    ckpt: &StreamKey,
    cleared: (&StreamKey, &StreamKey),
    revs: (NonZeroU64, NonZeroU64),
    positions: (P, P),
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (table_a, table_b) = cleared;
    let (ckpt_r1, r_old_row) = revs;
    let (p1, p2) = positions;
    let mut expect_present = TableBatch::builder();
    expect_present
        .expect(tkey(b"reused"), ExpectedEntry::Present)
        .put(tkey(b"reused"), Bytes::from_static(b"bad"), None);
    let batch = expect_present.build().expect("present on cleared");
    let bad_state = b"aborted".to_vec();

    let err_cleared_present = store
        .commit_checkpoint_with_tables(
            ckpt,
            CheckpointWrite {
                expected: Some(ckpt_r1),
                schema_version: SCHEMA_2,
                position: p1,
                state: &bad_state,
                mode: CheckpointMode::Rebuild,
            },
            &[table_a, table_b],
            &[ScopedTableBatch {
                table: table_a,
                batch: &batch,
            }],
        )
        .await
        .expect_err("Present precondition on a cleared table must conflict with actual: None");
    assert!(matches!(
        err_cleared_present,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::Conflict { first: KeyConflict {
                expected: ExpectedEntry::Present,
                actual: None,
                .. }, .. },
        }) if table == table_a
    ));

    assert_pre_rebuild_state_intact(store, ckpt, cleared, (ckpt_r1, r_old_row), p2).await;
}

async fn assert_pre_rebuild_state_intact<S, P>(
    store: &S,
    ckpt: &StreamKey,
    cleared: (&StreamKey, &StreamKey),
    revs: (NonZeroU64, NonZeroU64),
    p2: P,
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (table_a, table_b) = cleared;
    let (ckpt_r1, r_old_row) = revs;
    assert_eq!(
        store
            .hydrate_checkpoint(ckpt, SCHEMA_1)
            .await
            .expect("ckpt intact"),
        CheckpointHydrated::Found {
            revision: ckpt_r1,
            position: p2,
            state: b"v1".to_vec(),
        }
    );
    let reused = store
        .get_entry(table_a, &tkey(b"reused"))
        .await
        .expect("reused")
        .expect("reused must survive aborted rebuild clear");
    assert_eq!(
        (reused.revision, reused.value.as_ref()),
        (r_old_row, b"old".as_slice())
    );
    assert!(
        store
            .get_entry(table_a, &tkey(b"stale"))
            .await
            .expect("stale")
            .is_some()
    );
    assert!(
        store
            .get_entry(table_b, &tkey(b"b-stale"))
            .await
            .expect("b-stale")
            .is_some()
    );
    assert_eq!(
        store
            .scan_expired_entries(table_a, tick(20), None, ScanLimit::MAX)
            .await
            .expect("exp a intact")
            .entries
            .len(),
        2
    );
    assert_eq!(
        store
            .scan_expired_entries(table_b, tick(20), None, ScanLimit::MAX)
            .await
            .expect("exp b intact")
            .entries
            .len(),
        1
    );
}

async fn execute_valid_rebuild<S, P>(
    store: &S,
    ckpt: &StreamKey,
    cleared: (&StreamKey, &StreamKey),
    ckpt_r1: NonZeroU64,
    p1: P,
) -> NonZeroU64
where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (table_a, table_b) = cleared;
    let mut rebuild_a = TableBatch::builder();
    rebuild_a
        .expect(tkey(b"reused"), ExpectedEntry::Absent)
        .put(
            tkey(b"reused"),
            Bytes::from_static(b"rebuilt"),
            Some(tick(50)),
        )
        .put(tkey(b"fresh"), Bytes::from_static(b"new"), None);
    let batch_a = rebuild_a.build().expect("rebuild_a");
    let v2 = b"v2".to_vec();
    store
        .commit_checkpoint_with_tables(
            ckpt,
            CheckpointWrite {
                expected: Some(ckpt_r1),
                schema_version: SCHEMA_2,
                position: p1,
                state: &v2,
                mode: CheckpointMode::Rebuild,
            },
            &[table_a, table_b],
            &[ScopedTableBatch {
                table: table_a,
                batch: &batch_a,
            }],
        )
        .await
        .expect("Rebuild must clear tables_to_clear BEFORE checking Absent precondition")
}

async fn assert_stale_racer_rejected<S, P>(
    store: &S,
    ckpt: &StreamKey,
    cleared: (&StreamKey, &StreamKey),
    revs: (NonZeroU64, NonZeroU64),
    p1: P,
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (table_a, table_b) = cleared;
    let (ckpt_r1, ckpt_r2) = revs;
    assert!(ckpt_r2 > ckpt_r1);

    let hijack = put_batch(b"hijack", Bytes::from_static(b"bad"), None);
    let racer_state = b"racer".to_vec();
    let racer_err = store
        .commit_checkpoint_with_tables(
            ckpt,
            CheckpointWrite {
                expected: Some(ckpt_r1),
                schema_version: SCHEMA_2,
                position: p1,
                state: &racer_state,
                mode: CheckpointMode::Rebuild,
            },
            &[table_a, table_b],
            &[ScopedTableBatch {
                table: table_a,
                batch: &hijack,
            }],
        )
        .await
        .expect_err("stale second rebuild must fail");
    assert!(matches!(
        racer_err,
        AtomicCheckpointError::CheckpointRejected(CheckpointRejection::Conflict {
            expected: Some(exp),
            actual: Some(act),
        }) if exp == ckpt_r1 && act == ckpt_r2
    ));
}

async fn assert_post_rebuild_rows<S: StateTableStore>(
    store: &S,
    tables: (&StreamKey, &StreamKey, &StreamKey),
    r_old_row: NonZeroU64,
) {
    let (table_a, table_b, untouched) = tables;
    assert_eq!(
        store
            .get_entry(table_a, &tkey(b"stale"))
            .await
            .expect("stale"),
        None
    );
    assert_eq!(
        store
            .get_entry(table_a, &tkey(b"hijack"))
            .await
            .expect("hijack"),
        None
    );
    assert_eq!(
        store
            .get_entry(table_b, &tkey(b"b-stale"))
            .await
            .expect("b"),
        None
    );
    let reused = store
        .get_entry(table_a, &tkey(b"reused"))
        .await
        .expect("r")
        .expect("r");
    assert_eq!(reused.value.as_ref(), b"rebuilt");
    assert!(
        reused.revision > r_old_row,
        "table clear must preserve monotonic revision counter"
    );
    assert_eq!(
        store
            .scan_expired_entries(table_a, tick(20), None, ScanLimit::MAX)
            .await
            .expect("exp a")
            .entries,
        Vec::new()
    );
    assert_eq!(
        store
            .scan_expired_entries(table_b, tick(20), None, ScanLimit::MAX)
            .await
            .expect("exp b")
            .entries,
        Vec::new()
    );
    assert!(
        store
            .get_entry(untouched, &tkey(b"keep"))
            .await
            .expect("keep")
            .is_some()
    );
}

/// Concurrent atomic checkpoint+table writers (alternating `Advance` and
/// `Rebuild` across opposite table orderings) and concurrent table readers
/// never deadlock and never observe torn intra-table state.
pub async fn concurrent_atomic_checkpoint_and_table_readers<S, P, C, F, Fut>(
    factory: &F,
    p1: P,
    p2: P,
) where
    S: AtomicProjectionStore<P> + 'static,
    P: Copy + Ord + Debug + Send + Sync + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    assert!(p1 < p2, "kit misuse: positions must satisfy p1 < p2");
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    let ckpt = tid(b"conc-ckpt");
    let table_a = tid(b"conc-a");
    let table_b = tid(b"conc-b");

    let (mut cur_rev, mut cur_schema) =
        seed_concurrent_projection(&*store, &ckpt, &table_a, &table_b, p1).await;
    let done = Arc::new(AtomicBool::new(false));
    let readers_ready = Arc::new(Barrier::new(5));
    let readers =
        spawn_table_consistency_readers(&store, &table_a, &table_b, &done, &readers_ready);

    for round in 1_u8..=12_u8 {
        let is_advance = round % 2 == 1;
        let next_schema = if is_advance {
            cur_schema
        } else {
            cur_schema.checked_add(1).expect("schema bump")
        };
        let pos = if is_advance { p2 } else { p1 };
        cur_rev = run_contended_projection_round(
            &store,
            (&ckpt, &table_a, &table_b),
            (cur_rev, next_schema, pos, is_advance, round),
        )
        .await;
        cur_schema = next_schema;
        assert_checkpoint_matches_table_rows(
            &*store,
            (&ckpt, &table_a, &table_b),
            (cur_rev, cur_schema),
        )
        .await;
        if round == 6 {
            readers_ready.wait().await;
        }
    }

    done.store(true, Ordering::Release);
    for reader in readers {
        let scans = reader
            .await
            .expect("reader must not observe torn table state");
        assert!(
            scans >= 1,
            "every concurrent reader must complete >= 1 scan"
        );
    }
    assert_checkpoint_matches_table_rows(
        &*store,
        (&ckpt, &table_a, &table_b),
        (cur_rev, cur_schema),
    )
    .await;
    check_two_checkpoints_opposite_table_orders_with_plain_writers(&store, p1, p2).await;
}

async fn assert_checkpoint_matches_table_rows<S, P>(
    store: &S,
    ids: (&StreamKey, &StreamKey, &StreamKey),
    expected: (NonZeroU64, NonZeroU32),
) where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (ckpt, table_a, table_b) = ids;
    let (expected_rev, schema) = expected;
    let hydrated = store
        .hydrate_checkpoint(ckpt, schema)
        .await
        .expect("hydrate round ckpt");
    let CheckpointHydrated::Found {
        revision, state, ..
    } = hydrated
    else {
        panic!("expected Found checkpoint, got {hydrated:?}");
    };
    assert_eq!(revision, expected_rev);
    for tbl in [table_a, table_b] {
        let page = store
            .scan_entries(tbl, &TableRange::all(), ScanLimit::MAX)
            .await
            .expect("scan round table");
        assert_eq!(page.entries.len(), 2);
        for entry in &page.entries {
            assert_eq!(
                entry.value.as_ref(),
                state.as_slice(),
                "committed table rows must match hydrated checkpoint state bytes"
            );
        }
    }
}

async fn seed_concurrent_projection<S, P>(
    store: &S,
    ckpt: &StreamKey,
    table_a: &StreamKey,
    table_b: &StreamKey,
    p1: P,
) -> (NonZeroU64, NonZeroU32)
where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let tag = Bytes::from_static(&[0, 0]);
    let mut ba = TableBatch::builder();
    ba.put(tkey(b"k1"), Bytes::clone(&tag), None)
        .put(tkey(b"k2"), Bytes::clone(&tag), None);
    let batch_a = ba.build().expect("ba");
    let mut bb = TableBatch::builder();
    bb.put(tkey(b"k1"), Bytes::clone(&tag), None)
        .put(tkey(b"k2"), tag, None);
    let batch_b = bb.build().expect("bb");
    let state = vec![0, 0];
    let rev = store
        .commit_checkpoint_with_tables(
            ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: p1,
                state: &state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[
                ScopedTableBatch {
                    table: table_a,
                    batch: &batch_a,
                },
                ScopedTableBatch {
                    table: table_b,
                    batch: &batch_b,
                },
            ],
        )
        .await
        .expect("seed concurrent projection");
    (rev, SCHEMA_1)
}

fn spawn_table_consistency_readers<S: StateTableStore + 'static>(
    store: &Arc<S>,
    table_a: &StreamKey,
    table_b: &StreamKey,
    done: &Arc<AtomicBool>,
    ready: &Arc<Barrier>,
) -> Vec<tokio::task::JoinHandle<u64>> {
    let mut handles = Vec::new();
    for idx in 0..4_u8 {
        let shared = Arc::clone(store);
        let target = if idx % 2 == 0 {
            table_a.clone()
        } else {
            table_b.clone()
        };
        let stop = Arc::clone(done);
        let gate = Arc::clone(ready);
        handles.push(tokio::spawn(async move {
            let mut scans = 0_u64;
            let mut signaled = false;
            loop {
                let page = shared
                    .scan_entries(&target, &TableRange::all(), ScanLimit::MAX)
                    .await
                    .expect("concurrent scan");
                assert_eq!(
                    page.entries.len(),
                    2,
                    "reader must never observe empty or half-rebuilt table"
                );
                assert_eq!(
                    page.entries[0].value, page.entries[1].value,
                    "reader must never observe torn intra-table batch"
                );
                if stop.load(Ordering::Acquire) {
                    return scans;
                }
                scans += 1;
                if !signaled {
                    signaled = true;
                    gate.wait().await;
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    handles
}

async fn run_contended_projection_round<S, P>(
    store: &Arc<S>,
    ids: (&StreamKey, &StreamKey, &StreamKey),
    step: (NonZeroU64, NonZeroU32, P, bool, u8),
) -> NonZeroU64
where
    S: AtomicProjectionStore<P> + 'static,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (ckpt, table_a, table_b) = ids;
    let (expected_rev, schema, pos, is_advance, round) = step;
    let barrier = Arc::new(Barrier::new(4));
    let mut writers = Vec::new();
    for worker in 0..4_u8 {
        let shared = Arc::clone(store);
        let gate = Arc::clone(&barrier);
        let (c_id, a_id, b_id) = (ckpt.clone(), table_a.clone(), table_b.clone());
        writers.push(tokio::spawn(async move {
            gate.wait().await;
            attempt_projection_round(
                &*shared,
                (&c_id, &a_id, &b_id),
                (expected_rev, schema, pos),
                is_advance,
                [round, worker],
            )
            .await
        }));
    }

    let mut winner: Option<NonZeroU64> = None;
    let mut conflicts = 0_usize;
    for writer in writers {
        match writer.await.expect("join writer") {
            Ok(rev) => {
                assert!(
                    winner.is_none(),
                    "only one projection writer may win a round"
                );
                winner = Some(rev);
            }
            Err(AtomicCheckpointError::CheckpointRejected(CheckpointRejection::Conflict {
                ..
            })) => {
                conflicts += 1;
            }
            Err(other) => panic!("unexpected atomic projection race error: {other:?}"),
        }
    }
    assert_eq!(conflicts, 3);
    winner.expect("one projection writer must win")
}

async fn attempt_projection_round<S, P>(
    store: &S,
    ids: (&StreamKey, &StreamKey, &StreamKey),
    target: (NonZeroU64, NonZeroU32, P),
    is_advance: bool,
    tag_bytes: [u8; 2],
) -> Result<NonZeroU64, AtomicCheckpointError<<S as StateTableStore>::Error>>
where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (ckpt, table_a, table_b) = ids;
    let (expected_rev, schema, pos) = target;
    let tag = Bytes::copy_from_slice(&tag_bytes);
    let mut ba = TableBatch::builder();
    ba.put(tkey(b"k1"), Bytes::clone(&tag), None)
        .put(tkey(b"k2"), Bytes::clone(&tag), None);
    let batch_a = ba.build().expect("ba");
    let mut bb = TableBatch::builder();
    bb.put(tkey(b"k1"), Bytes::clone(&tag), None)
        .put(tkey(b"k2"), tag, None);
    let batch_b = bb.build().expect("bb");
    let state = tag_bytes.to_vec();
    let mode = if is_advance {
        CheckpointMode::Advance
    } else {
        CheckpointMode::Rebuild
    };
    let reverse = tag_bytes[1] % 2 == 1;
    let clears: Vec<&StreamKey> = if is_advance {
        Vec::new()
    } else if reverse {
        vec![table_b, table_a]
    } else {
        vec![table_a, table_b]
    };
    let batches = if reverse {
        [
            ScopedTableBatch {
                table: table_b,
                batch: &batch_b,
            },
            ScopedTableBatch {
                table: table_a,
                batch: &batch_a,
            },
        ]
    } else {
        [
            ScopedTableBatch {
                table: table_a,
                batch: &batch_a,
            },
            ScopedTableBatch {
                table: table_b,
                batch: &batch_b,
            },
        ]
    };
    store
        .commit_checkpoint_with_tables(
            ckpt,
            CheckpointWrite {
                expected: Some(expected_rev),
                schema_version: schema,
                position: pos,
                state: &state,
                mode,
            },
            &clears,
            &batches,
        )
        .await
}

async fn check_two_checkpoints_opposite_table_orders_with_plain_writers<S, P>(
    store: &Arc<S>,
    p1: P,
    p2: P,
) where
    S: AtomicProjectionStore<P> + 'static,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let shared_a = tid(b"dual-shared-a");
    let shared_b = tid(b"dual-shared-b");
    put_one(&**store, &shared_a, b"ctr-a", &0_u64.to_be_bytes(), None).await;
    put_one(&**store, &shared_a, b"ctr-b", &0_u64.to_be_bytes(), None).await;
    put_one(&**store, &shared_b, b"ctr-a", &0_u64.to_be_bytes(), None).await;
    put_one(&**store, &shared_b, b"ctr-b", &0_u64.to_be_bytes(), None).await;

    let barrier = Arc::new(Barrier::new(4));
    let t1 = spawn_dual_checkpoint_task(store, &barrier, (&shared_a, &shared_b), (p1, p2), false);
    let t2 = spawn_dual_checkpoint_task(store, &barrier, (&shared_a, &shared_b), (p1, p2), true);
    let p_a = spawn_plain_counter_task(store, &barrier, &shared_a, false);
    let p_b = spawn_plain_counter_task(store, &barrier, &shared_b, true);

    let ((r1, s1), (r2, s2), (), ()) = timeout(Duration::from_secs(15), async {
        (
            t1.await.expect("join ckpt 1"),
            t2.await.expect("join ckpt 2"),
            p_a.await.expect("join plain a"),
            p_b.await.expect("join plain b"),
        )
    })
    .await
    .expect("two-checkpoint opposite-table-order race must never deadlock");

    assert!(matches!(
        store.hydrate_checkpoint(&tid(b"dual-ckpt-1"), s1).await.expect("c1"),
        CheckpointHydrated::Found { revision, state, .. } if revision == r1 && state == [1, 12]
    ));
    assert!(matches!(
        store.hydrate_checkpoint(&tid(b"dual-ckpt-2"), s2).await.expect("c2"),
        CheckpointHydrated::Found { revision, state, .. } if revision == r2 && state == [2, 12]
    ));
    let shared_slot_a = store
        .get_entry(&shared_a, &tkey(b"shared-slot"))
        .await
        .expect("shared-slot a")
        .expect("shared-slot present in a");
    let shared_slot_b = store
        .get_entry(&shared_b, &tkey(b"shared-slot"))
        .await
        .expect("shared-slot b")
        .expect("shared-slot present in b");
    assert_eq!(
        shared_slot_a.value, shared_slot_b.value,
        "contended shared-slot must commit atomically to identical values across both tables"
    );
    assert_eq!(read_u64(&**store, &shared_a, b"ctr-a").await, 12);
    assert_eq!(read_u64(&**store, &shared_b, b"ctr-a").await, 12);
}

fn spawn_dual_checkpoint_task<S, P>(
    store: &Arc<S>,
    barrier: &Arc<Barrier>,
    tables: (&StreamKey, &StreamKey),
    positions: (P, P),
    reverse: bool,
) -> tokio::task::JoinHandle<(NonZeroU64, NonZeroU32)>
where
    S: AtomicProjectionStore<P> + 'static,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let shared = Arc::clone(store);
    let gate = Arc::clone(barrier);
    let (tbl_a, tbl_b) = (tables.0.clone(), tables.1.clone());
    let (p1, p2) = positions;
    let ckpt = if reverse {
        tid(b"dual-ckpt-2")
    } else {
        tid(b"dual-ckpt-1")
    };
    let owner_tag: u8 = if reverse { 2 } else { 1 };
    let key_name = if reverse {
        b"c2-slot".as_slice()
    } else {
        b"c1-slot".as_slice()
    };
    tokio::spawn(async move {
        gate.wait().await;
        drive_single_checkpoint_sequence(
            &*shared,
            &ckpt,
            (&tbl_a, &tbl_b),
            (p1, p2),
            (owner_tag, key_name, reverse),
        )
        .await
    })
}

async fn drive_single_checkpoint_sequence<S, P>(
    store: &S,
    ckpt: &StreamKey,
    tables: (&StreamKey, &StreamKey),
    positions: (P, P),
    cfg: (u8, &[u8], bool),
) -> (NonZeroU64, NonZeroU32)
where
    S: AtomicProjectionStore<P>,
    P: Copy + Ord + Debug + Send + Sync + 'static,
{
    let (tbl_a, tbl_b) = tables;
    let (p1, p2) = positions;
    let (owner_tag, key_name, reverse) = cfg;
    let mut expected: Option<NonZeroU64> = None;
    let mut schema = SCHEMA_1;
    for step in 1_u8..=12_u8 {
        let (mode, next_schema, pos) = if expected.is_none() {
            (CheckpointMode::Advance, schema, p1)
        } else if step % 2 == 0 {
            (CheckpointMode::Advance, schema, p2)
        } else {
            (
                CheckpointMode::Rebuild,
                schema.checked_add(1).expect("schema"),
                p1,
            )
        };
        let val = Bytes::copy_from_slice(&[owner_tag, step]);
        let mut left_batch = TableBatch::builder();
        left_batch
            .put(tkey(key_name), Bytes::clone(&val), None)
            .put(tkey(b"shared-slot"), Bytes::clone(&val), None)
            .put(tkey(b"plain-contended"), Bytes::clone(&val), None);
        let ba = left_batch.build().expect("dual ba");
        let mut right_batch = TableBatch::builder();
        right_batch
            .put(tkey(key_name), Bytes::clone(&val), None)
            .put(tkey(b"shared-slot"), Bytes::clone(&val), None)
            .put(tkey(b"plain-contended"), val, None);
        let bb = right_batch.build().expect("dual bb");
        let state = vec![owner_tag, step];
        let batches = if reverse {
            [
                ScopedTableBatch {
                    table: tbl_b,
                    batch: &bb,
                },
                ScopedTableBatch {
                    table: tbl_a,
                    batch: &ba,
                },
            ]
        } else {
            [
                ScopedTableBatch {
                    table: tbl_a,
                    batch: &ba,
                },
                ScopedTableBatch {
                    table: tbl_b,
                    batch: &bb,
                },
            ]
        };
        let rev = store
            .commit_checkpoint_with_tables(
                ckpt,
                CheckpointWrite {
                    expected,
                    schema_version: next_schema,
                    position: pos,
                    state: &state,
                    mode,
                },
                &[],
                &batches,
            )
            .await
            .expect("dual checkpoint commit");
        expected = Some(rev);
        schema = next_schema;
    }
    (expected.expect("12 steps"), schema)
}

fn spawn_plain_counter_task<S: StateTableStore + 'static>(
    store: &Arc<S>,
    barrier: &Arc<Barrier>,
    table: &StreamKey,
    reverse: bool,
) -> tokio::task::JoinHandle<()> {
    let shared = Arc::clone(store);
    let gate = Arc::clone(barrier);
    let tbl = table.clone();
    tokio::spawn(async move {
        gate.wait().await;
        for step in 0_u8..12_u8 {
            cas_increment_pair(&*shared, &tbl, reverse).await;
            let mut plain = TableBatch::builder();
            plain
                .delete_range(TableRange::prefix(b"scratch/").expect("scratch/"))
                .put(tkey(b"scratch/live"), Bytes::copy_from_slice(&[step]), None)
                .put(
                    tkey(b"plain-contended"),
                    Bytes::copy_from_slice(&[9, step]),
                    None,
                );
            shared
                .commit_table_batch(&tbl, &plain.build().expect("plain mix"))
                .await
                .expect("plain mix commit");
        }
    })
}

// ═══════════════════════════════════════════════════════════════════════════
// `AllWatermarkStore` Conformance Checks
// ═══════════════════════════════════════════════════════════════════════════

async fn append_batch_at<S: RawEventStore>(
    store: &S,
    stream: &StreamKey,
    count: u64,
) -> S::AllPosition {
    let envs: Vec<PendingEnvelope> = (1..=count)
        .map(|v| envelope_for(&ConformanceRow::new(v, "B", vec![1])))
        .collect();
    store
        .append(
            stream,
            None,
            PendingBatch::new(&envs).expect("non-empty batch"),
        )
        .await
        .expect("append multi-event batch")
}

/// Readable head starts `None` and advances monotonically across digit boundaries.
///
/// Exercises intra-transaction `12`-event and `1,005`-event batches plus
/// `1,005` single-event appends crossing `9 -> 10` and `999 -> 1000`.
pub async fn empty_and_monotonic_readable_head<S, C, F, Fut>(factory: &F)
where
    S: AllWatermarkStore,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (store, _guard) = factory().await;
    assert_eq!(
        store.await_readable_head().await.expect("empty watermark"),
        None,
        "empty store must report None readable head"
    );

    let assigned_12 = append_batch_at(&store, &tid(b"wm-first-12"), 12).await;
    let head_12 = store
        .await_readable_head()
        .await
        .expect("head after 12-event batch")
        .expect("non-empty store must report Some(head)");
    assert_eq!(
        head_12, assigned_12,
        "readable head after 12-event batch must match last position (not text-sorted '9')"
    );

    let assigned_1005 = append_batch_at(&store, &tid(b"wm-batch-1005"), 1005).await;
    let head_1005 = store
        .await_readable_head()
        .await
        .expect("head after 1005-event batch")
        .expect("Some");
    assert!(head_1005 > head_12);
    assert_eq!(
        head_1005, assigned_1005,
        "readable head after 1005-event batch must cross 999->1000 numerically"
    );

    let final_head = verify_1005_single_event_appends(&store, head_1005).await;

    let all = drain_all(&store, None).await;
    assert_eq!(all.len(), 12 + 1005 + 1005);
    assert_eq!(
        all.last().map(|(pos, _)| *pos),
        Some(final_head),
        "readable head must match the last item yielded by read_all(None)"
    );
    assert!(
        drain_all(&store, Some(final_head)).await.is_empty(),
        "no event may exist strictly after await_readable_head"
    );
}

async fn verify_1005_single_event_appends<S: AllWatermarkStore>(
    store: &S,
    initial_head: S::AllPosition,
) -> S::AllPosition {
    let streams = [tid(b"wm-a"), tid(b"wm-b"), tid(b"wm-c")];
    let mut versions = [0_u64; 3];
    let mut prev_head = initial_head;

    for step in 0..1005_usize {
        let idx = step % 3;
        versions[idx] += 1;
        let payload = u16::try_from(step).expect("u16").to_be_bytes();
        let assigned = append_event_at(store, &streams[idx], versions[idx], &payload).await;
        if step < 12 || step % 50 == 0 || step >= 995 {
            let head = store
                .await_readable_head()
                .await
                .expect("await_readable_head")
                .expect("Some(head)");
            assert_eq!(head, assigned, "readable head must match latest append");
            assert!(
                head > prev_head,
                "readable head must advance monotonically across txid digit boundaries: {prev_head:?} -> {head:?}"
            );
            prev_head = head;
        }
    }
    prev_head
}

type LogTriple<P> = (P, Vec<u8>, u64);

async fn drain_all_triples<S: RawEventStore>(store: &S) -> Vec<LogTriple<S::AllPosition>> {
    let stream = store.read_all(None).await.expect("read_all");
    pin_mut!(stream);
    let mut out = Vec::new();
    while let Some(item) = stream.next().await {
        let (pos, key, env) = item.expect("read_all item");
        out.push((pos, key.as_bytes().to_vec(), env.version().as_u64()));
    }
    out
}

/// Concurrent appends never appear at or below a previously returned
/// `await_readable_head()`, and every append completed before the call is at
/// or below the returned head.
pub async fn concurrent_appends_never_appear_at_or_below_settled_head<S, C, F, Fut>(factory: &F)
where
    S: AllWatermarkStore + 'static,
    C: Send,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = (S, C)> + Send,
{
    let (backend, _guard) = factory().await;
    let store = Arc::new(backend);
    let start_gate = Arc::new(Barrier::new(5));
    let seeded_gate = Arc::new(Barrier::new(5));
    let completed = Arc::new(Mutex::new(Vec::<S::AllPosition>::new()));
    let active_writers = Arc::new(AtomicUsize::new(4));

    let writers = spawn_watermark_writers(
        &store,
        (&start_gate, &seeded_gate),
        &completed,
        &active_writers,
    );
    start_gate.wait().await;
    seeded_gate.wait().await;

    let (observations, overlaps) =
        observe_settled_heads(&*store, &completed, &active_writers).await;

    for writer in writers {
        writer.await.expect("join watermark writer");
    }

    let final_log = drain_all_triples(&*store).await;
    assert_eq!(final_log.len(), 4 * 32);
    assert!(
        overlaps >= 1,
        "observer must sample await_readable_head while writers are actively appending"
    );
    for (head, recorded_prefix) in &observations {
        let final_prefix: Vec<LogTriple<S::AllPosition>> = final_log
            .iter()
            .filter(|(pos, _, _)| *pos <= *head)
            .cloned()
            .collect();
        assert_eq!(
            &final_prefix, recorded_prefix,
            "an event appeared at or below settled head {head:?} after await_readable_head returned"
        );
    }
}

fn spawn_watermark_writers<S: AllWatermarkStore + 'static>(
    store: &Arc<S>,
    gates: (&Arc<Barrier>, &Arc<Barrier>),
    completed: &Arc<Mutex<Vec<S::AllPosition>>>,
    active_writers: &Arc<AtomicUsize>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let (start_gate, seeded_gate) = gates;
    let mut handles = Vec::new();
    for worker in 0_u8..4_u8 {
        let shared = Arc::clone(store);
        let g_start = Arc::clone(start_gate);
        let g_seed = Arc::clone(seeded_gate);
        let done_list = Arc::clone(completed);
        let active = Arc::clone(active_writers);
        let stream = tid(format!("conc-wm-{worker}").as_bytes());
        handles.push(tokio::spawn(async move {
            g_start.wait().await;
            let p1 = append_event_at(&*shared, &stream, 1, &[worker, 1]).await;
            done_list.lock().await.push(p1);
            g_seed.wait().await;
            for v in 2_u64..=32_u64 {
                let pos = append_event_at(
                    &*shared,
                    &stream,
                    v,
                    &[worker, u8::try_from(v).expect("u8")],
                )
                .await;
                done_list.lock().await.push(pos);
                if v % 2 == 0 {
                    tokio::time::sleep(Duration::from_micros(150)).await;
                } else {
                    tokio::task::yield_now().await;
                }
            }
            active.fetch_sub(1, Ordering::Release);
        }));
    }
    handles
}

async fn observe_settled_heads<S: AllWatermarkStore>(
    store: &S,
    completed: &Mutex<Vec<S::AllPosition>>,
    active_writers: &AtomicUsize,
) -> (Vec<(S::AllPosition, Vec<LogTriple<S::AllPosition>>)>, usize) {
    let mut observations = Vec::new();
    let mut overlaps = 0_usize;
    let mut prev_head: Option<S::AllPosition> = None;

    for _ in 0..512 {
        let was_active = active_writers.load(Ordering::Acquire) > 0;
        let finished_before = completed.lock().await.clone();
        let head = store
            .await_readable_head()
            .await
            .expect("concurrent await_readable_head")
            .expect("seeded store has events");
        let still_active = active_writers.load(Ordering::Acquire) > 0;

        if let Some(prev) = prev_head {
            assert!(
                head >= prev,
                "readable head regressed: {prev:?} -> {head:?}"
            );
        }
        prev_head = Some(head);

        for pos in &finished_before {
            assert!(
                *pos <= head,
                "append completed before await_readable_head ({pos:?}) exceeded head {head:?}"
            );
        }

        let snapshot = drain_all_triples(store).await;
        let prefix: Vec<LogTriple<S::AllPosition>> = snapshot
            .into_iter()
            .filter(|(pos, _, _)| *pos <= head)
            .collect();
        for pos in &finished_before {
            assert!(
                prefix.iter().any(|(p, _, _)| p == pos),
                "completed pre-call append {pos:?} missing from immediate read_all"
            );
        }
        observations.push((head, prefix));

        if was_active && still_active {
            overlaps += 1;
        }
        if !was_active {
            break;
        }
        tokio::task::yield_now().await;
    }
    (observations, overlaps)
}

// ═══════════════════════════════════════════════════════════════════════════
// `StateTableStore` Lifecycle Conformance Checks (Persistent Adapters)
// ═══════════════════════════════════════════════════════════════════════════

/// Table rows, values, revisions, deletes, and expiry index survive close/reopen.
pub async fn reopen_preserves_table_entries_and_expiry_index<S, C, O, OFut, R, RFut>(
    open: &O,
    reopen: &R,
) where
    S: StateTableStore,
    C: Send,
    O: Fn() -> OFut + Send + Sync,
    OFut: Future<Output = (S, C)> + Send,
    R: Fn(S, C) -> RFut + Send + Sync,
    RFut: Future<Output = (S, C)> + Send,
{
    let (opened, ctx) = open().await;
    let table_a = tid(b"persist-table-a");
    let table_b = tid(b"persist-table-b");
    let r1 = put_one(&opened, &table_a, &[0x00, 0xFF], b"keep", Some(15)).await;
    put_one(&opened, &table_a, b"gone", b"tmp", Some(5)).await;
    let r3 = put_one(&opened, &table_b, b"empty", b"", None).await;
    opened
        .commit_table_batch(&table_a, &delete_batch(b"gone"))
        .await
        .expect("delete before close");

    let (reopened, _ctx) = reopen(opened, ctx).await;
    let kept = reopened
        .get_entry(&table_a, &tkey(&[0x00, 0xFF]))
        .await
        .expect("get after reopen")
        .expect("row must survive reopen");
    assert_eq!(
        (kept.revision, kept.value.as_ref(), kept.expires_at),
        (r1, b"keep".as_slice(), Some(tick(15)))
    );
    assert_eq!(
        reopened
            .get_entry(&table_a, &tkey(b"gone"))
            .await
            .expect("gone"),
        None
    );

    let exp = reopened
        .scan_expired_entries(&table_a, tick(20), None, ScanLimit::MAX)
        .await
        .expect("expired after reopen");
    assert_eq!(exp.entries.len(), 1);
    assert_eq!(exp.entries[0].key, tkey(&[0x00, 0xFF]));

    let empty_val = reopened
        .get_entry(&table_b, &tkey(b"empty"))
        .await
        .expect("b")
        .expect("empty row");
    assert_eq!((empty_val.revision, empty_val.value), (r3, Bytes::new()));
}

/// Deleting every row before close still preserves the revision watermark on
/// reopen so post-reopen puts never reuse pre-close revisions.
pub async fn reopen_preserves_revision_watermark_after_delete<S, C, O, OFut, R, RFut>(
    open: &O,
    reopen: &R,
) where
    S: StateTableStore,
    C: Send,
    O: Fn() -> OFut + Send + Sync,
    OFut: Future<Output = (S, C)> + Send,
    R: Fn(S, C) -> RFut + Send + Sync,
    RFut: Future<Output = (S, C)> + Send,
{
    let (opened, ctx) = open().await;
    let table = tid(b"persist-rev-watermark");
    let _r1 = put_one(&opened, &table, b"ephemeral-1", b"v1", None).await;
    let r2 = put_one(&opened, &table, b"ephemeral-2", b"v2", None).await;
    let mut wipe = TableBatch::builder();
    wipe.delete_range(TableRange::all());
    opened
        .commit_table_batch(&table, &wipe.build().expect("wipe"))
        .await
        .expect("wipe all rows before close");

    let (reopened, _ctx) = reopen(opened, ctx).await;
    let r_after = put_one(&reopened, &table, b"ephemeral-1", b"v3", None).await;
    assert!(
        r_after > r2,
        "post-reopen revision {r_after} must exceed pre-close watermark {r2} even when all rows were deleted"
    );
}
