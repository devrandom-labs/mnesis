//! `InMemoryStore` integration tests for `StateTableStore`,
//! `AtomicProjectionStore`, and `AllWatermarkStore` namespace isolation and
//! property-based reference-model equivalence.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test assertions"
)]

use core::num::{NonZeroU32, NonZeroU64};
use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use mnesis::Version;
use mnesis_inmemory::{InMemoryAllPos, InMemoryStore};
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ClockSource, CommittedBatch, EntryExpiry,
    ExpectedEntry, ExpiryTick, KeyConflict, ManualClock, ScanLimit, ScopedTableBatch,
    StateTableStore, TableBatch, TableBatchesError, TableEntry, TableError, TableKey, TableRange,
    TableRejection,
};
use proptest::prelude::*;

#[tokio::test]
async fn atomic_projection_isolates_version_and_all_pos_checkpoint_namespaces_over_shared_tables() {
    let store = InMemoryStore::new();
    let shared_ckpt_id = StreamKey::from_slice(b"same-id");
    let shared_table = StreamKey::from_slice(b"shared-table");
    let schema = NonZeroU32::MIN;

    SnapshotStore::<Vec<u8>, Version>::commit(
        &store,
        &shared_ckpt_id,
        schema,
        Version::new(99).unwrap(),
        &b"snap-v".to_vec(),
    )
    .await
    .unwrap();

    let (all_rev, ver_rev) =
        seed_dual_namespace_projections(&store, &shared_ckpt_id, &shared_table, schema).await;
    assert_dual_namespace_records(
        &store,
        &shared_ckpt_id,
        &shared_table,
        schema,
        (all_rev, ver_rev),
    )
    .await;
}

async fn seed_dual_namespace_projections(
    store: &InMemoryStore,
    shared_ckpt_id: &StreamKey,
    shared_table: &StreamKey,
    schema: NonZeroU32,
) -> (NonZeroU64, NonZeroU64) {
    let mut b1 = TableBatch::builder();
    b1.put(
        TableKey::try_from_slice(b"from-all-pos").unwrap(),
        Bytes::from_static(b"1"),
        None,
    );
    let batch1 = b1.build().unwrap();
    let all_state = b"all-ckpt".to_vec();
    let all_rev = AtomicProjectionStore::<InMemoryAllPos>::commit_checkpoint_with_tables(
        store,
        shared_ckpt_id,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: InMemoryAllPos::new(3).unwrap(),
            state: &all_state,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[ScopedTableBatch {
            table: shared_table,
            batch: &batch1,
        }],
    )
    .await
    .unwrap();

    let mut b2 = TableBatch::builder();
    b2.expect(
        TableKey::try_from_slice(b"from-all-pos").unwrap(),
        ExpectedEntry::Present,
    )
    .put(
        TableKey::try_from_slice(b"from-version").unwrap(),
        Bytes::from_static(b"2"),
        None,
    );
    let batch2 = b2.build().unwrap();
    let ver_state = b"ver-ckpt".to_vec();
    let ver_rev = AtomicProjectionStore::<Version>::commit_checkpoint_with_tables(
        store,
        shared_ckpt_id,
        CheckpointWrite {
            expected: None,
            schema_version: schema,
            position: Version::new(7).unwrap(),
            state: &ver_state,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[ScopedTableBatch {
            table: shared_table,
            batch: &batch2,
        }],
    )
    .await
    .unwrap();
    (all_rev, ver_rev)
}

async fn assert_dual_namespace_records(
    store: &InMemoryStore,
    shared_ckpt_id: &StreamKey,
    shared_table: &StreamKey,
    schema: NonZeroU32,
    revs: (NonZeroU64, NonZeroU64),
) {
    let (all_rev, ver_rev) = revs;
    assert_eq!(
        CheckpointStore::<Vec<u8>, InMemoryAllPos>::hydrate_checkpoint(
            store,
            shared_ckpt_id,
            schema,
        )
        .await
        .unwrap(),
        CheckpointHydrated::Found {
            revision: all_rev,
            position: InMemoryAllPos::new(3).unwrap(),
            state: b"all-ckpt".to_vec(),
        }
    );
    assert_eq!(
        CheckpointStore::<Vec<u8>, Version>::hydrate_checkpoint(store, shared_ckpt_id, schema)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: ver_rev,
            position: Version::new(7).unwrap(),
            state: b"ver-ckpt".to_vec(),
        }
    );
    assert_eq!(
        SnapshotStore::<Vec<u8>, Version>::hydrate(store, shared_ckpt_id, schema)
            .await
            .unwrap(),
        Hydrated::Found {
            position: Version::new(99).unwrap(),
            state: b"snap-v".to_vec(),
        }
    );

    let rows = store
        .scan_entries(shared_table, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(rows.entries.len(), 2);
    assert!(rows.entries[0].revision < rows.entries[1].revision);
}

#[derive(Clone, Debug)]
enum Op {
    Put {
        key: u8,
        val: u8,
        exp: Option<u8>,
    },
    CasPut {
        key: u8,
        val: u8,
        exp: Option<u8>,
        use_correct_rev: bool,
    },
    Delete {
        key: u8,
    },
    DeletePrefix {
        hi_nibble: u8,
    },
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let key_strat = (0_u8..16_u8).prop_map(|k| ((k / 4) << 4) | (k % 4));
    prop_oneof![
        (
            key_strat.clone(),
            any::<u8>(),
            proptest::option::of(0_u8..8_u8)
        )
            .prop_map(|(key, val, exp)| Op::Put { key, val, exp }),
        (
            key_strat.clone(),
            any::<u8>(),
            proptest::option::of(0_u8..8_u8),
            any::<bool>(),
        )
            .prop_map(|(key, val, exp, use_correct_rev)| Op::CasPut {
                key,
                val,
                exp,
                use_correct_rev,
            }),
        key_strat.prop_map(|key| Op::Delete { key }),
        (0_u8..4_u8).prop_map(|n| Op::DeletePrefix { hi_nibble: n << 4 }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn prop_inmemory_table_matches_reference_model(ops in proptest::collection::vec(op_strategy(), 1..40)) {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(run_reference_model_trace(&ops));
    }
}

async fn run_reference_model_trace(ops: &[Op]) {
    let store = InMemoryStore::new();
    let table = StreamKey::from_slice(b"model-table");
    let mut model: BTreeMap<TableKey, TableEntry> = BTreeMap::new();
    let mut next_rev = 1_u64;

    for op in ops {
        apply_op_and_check(&store, &table, &mut model, &mut next_rev, op).await;
    }

    let full = store
        .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap();
    let expected_all: Vec<TableEntry> = model.values().cloned().collect();
    assert_eq!(full.entries, expected_all);

    for cutoff in 0_u64..=8_u64 {
        let tick = ExpiryTick::from_raw(cutoff);
        let exp_page = store
            .scan_expired_entries(&table, tick, None, ScanLimit::MAX)
            .await
            .unwrap();
        let mut expected_exp: Vec<TableEntry> = model
            .values()
            .filter(|e| e.expires_at.is_some_and(|t| t <= tick))
            .cloned()
            .collect();
        expected_exp.sort_by_key(|e| (e.expires_at.unwrap(), e.key.clone()));
        assert_eq!(exp_page.entries, expected_exp);
    }
}

async fn apply_op_and_check(
    store: &InMemoryStore,
    table: &StreamKey,
    model: &mut BTreeMap<TableKey, TableEntry>,
    next_rev: &mut u64,
    op: &Op,
) {
    match *op {
        Op::Put { key, val, exp } => {
            let tk = TableKey::try_from_slice(&[key]).unwrap();
            let expires_at = exp.map(|e| ExpiryTick::from_raw(u64::from(e)));
            let value = Bytes::copy_from_slice(&[val]);
            let mut b = TableBatch::builder();
            b.put(tk.clone(), Bytes::clone(&value), expires_at);
            let res = store
                .commit_table_batch(table, &b.build().unwrap())
                .await
                .unwrap();
            let rev = NonZeroU64::new(*next_rev).unwrap();
            *next_rev += 1;
            assert_eq!(res.last_revision, Some(rev));
            assert_eq!(res.deleted_entries, 0);
            model.insert(
                tk.clone(),
                TableEntry {
                    key: tk,
                    revision: rev,
                    expires_at,
                    value,
                },
            );
        }
        Op::CasPut {
            key,
            val,
            exp,
            use_correct_rev,
        } => {
            apply_cas_op(
                store,
                table,
                model,
                next_rev,
                (key, val, exp, use_correct_rev),
            )
            .await;
        }
        Op::Delete { key } => {
            let tk = TableKey::try_from_slice(&[key]).unwrap();
            let mut b = TableBatch::builder();
            b.delete(tk.clone());
            let res = store
                .commit_table_batch(table, &b.build().unwrap())
                .await
                .unwrap();
            let expected_del = u64::from(model.remove(&tk).is_some());
            assert_eq!(res.deleted_entries, expected_del);
            assert_eq!(res.last_revision, None);
        }
        Op::DeletePrefix { hi_nibble } => {
            apply_delete_prefix_op(store, table, model, hi_nibble).await;
        }
    }
}

async fn apply_delete_prefix_op(
    store: &InMemoryStore,
    table: &StreamKey,
    model: &mut BTreeMap<TableKey, TableEntry>,
    hi_nibble: u8,
) {
    let end_byte = hi_nibble + 0x10;
    let range = TableRange::new(
        core::ops::Bound::Included(TableKey::try_from_slice(&[hi_nibble]).unwrap()),
        core::ops::Bound::Excluded(TableKey::try_from_slice(&[end_byte]).unwrap()),
    )
    .unwrap();
    let mut b = TableBatch::builder();
    b.delete_range(range.clone());
    let res = store
        .commit_table_batch(table, &b.build().unwrap())
        .await
        .unwrap();
    let to_remove: Vec<TableKey> = model
        .keys()
        .filter(|k| range.contains(k))
        .cloned()
        .collect();
    for k in &to_remove {
        model.remove(k);
    }
    assert_eq!(res.deleted_entries, u64::try_from(to_remove.len()).unwrap());
}

async fn apply_cas_op(
    store: &InMemoryStore,
    table: &StreamKey,
    model: &mut BTreeMap<TableKey, TableEntry>,
    next_rev: &mut u64,
    args: (u8, u8, Option<u8>, bool),
) {
    let (key, val, exp, use_correct_rev) = args;
    let tk = TableKey::try_from_slice(&[key]).unwrap();
    let expected = match (model.get(&tk), use_correct_rev) {
        (Some(entry), true) => ExpectedEntry::Revision(entry.revision),
        (None, true) | (Some(_), false) => ExpectedEntry::Absent,
        (None, false) => ExpectedEntry::Revision(NonZeroU64::MAX),
    };
    let expires_at = exp.map(|e| ExpiryTick::from_raw(u64::from(e)));
    let value = Bytes::copy_from_slice(&[val]);
    let mut b = TableBatch::builder();
    b.expect(tk.clone(), expected)
        .put(tk.clone(), Bytes::clone(&value), expires_at);
    let outcome = store.commit_table_batch(table, &b.build().unwrap()).await;
    if use_correct_rev {
        let res = outcome.unwrap();
        let rev = NonZeroU64::new(*next_rev).unwrap();
        *next_rev += 1;
        assert_eq!(res.last_revision, Some(rev));
        model.insert(
            tk.clone(),
            TableEntry {
                key: tk,
                revision: rev,
                expires_at,
                value,
            },
        );
    } else {
        assert!(matches!(
            outcome,
            Err(TableError::Rejected(TableRejection::Conflict { .. }))
        ));
    }
}

/// A clock that counts its readings, each one a millisecond after the last.
#[derive(Debug)]
struct CountingClock(ManualClock);

impl ClockSource for CountingClock {
    fn now_tick(&self) -> ExpiryTick {
        self.0.advance_ms(1)
    }
}

const fn ms(raw: u64) -> NonZeroU64 {
    NonZeroU64::new(raw).unwrap()
}

/// Take the lease at `key` for `ttl` once the store finds it free.
fn claim(key: &TableKey, ttl: u64) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch
        .expect(key.clone(), ExpectedEntry::AbsentOrStoreExpired)
        .put_expiring(key.clone(), Bytes::new(), EntryExpiry::AfterMs(ms(ttl)));
    batch.build().unwrap()
}

async fn lease(
    store: &InMemoryStore,
    table: &StreamKey,
    key: &TableKey,
) -> (NonZeroU64, Option<u64>) {
    let row = store.get_entry(table, key).await.unwrap().unwrap();
    (row.revision, row.expires_at.map(ExpiryTick::as_raw))
}

fn is_live_lease<E>(outcome: &Result<CommittedBatch, TableError<E>>, revision: NonZeroU64) -> bool {
    matches!(
        outcome,
        Err(TableError::Rejected(TableRejection::Conflict {
            first: KeyConflict {
                expected: ExpectedEntry::AbsentOrStoreExpired,
                actual: Some(found),
                ..
            },
            rest,
        })) if *found == revision && rest.is_empty()
    )
}

fn on(clock: &Arc<ManualClock>) -> InMemoryStore {
    InMemoryStore::new().with_clock(Arc::<ManualClock>::clone(clock))
}

#[tokio::test]
async fn a_lease_follows_the_injected_clock_on_every_commit_path() {
    let clock = Arc::new(ManualClock::new(1_000));
    let store = on(&clock);
    let table = StreamKey::from_slice(b"leases");
    let key = TableKey::try_from_slice(b"shard").unwrap();

    store
        .commit_table_batch(&table, &claim(&key, 100))
        .await
        .unwrap();
    let (first, expires_at) = lease(&store, &table, &key).await;
    assert_eq!(expires_at, Some(1_100));

    for now in [1_000, 1_001, 1_099] {
        clock.set_ms(now);
        let refused = store.commit_table_batch(&table, &claim(&key, 100)).await;
        assert!(is_live_lease(&refused, first), "at {now}: {refused:?}");
        assert_eq!(lease(&store, &table, &key).await, (first, Some(1_100)));
    }

    // The boundary is inclusive, and each commit path reads the same clock.
    clock.advance_ms(1);
    let batch = claim(&key, 50);
    let scoped = [ScopedTableBatch {
        table: &table,
        batch: &batch,
    }];
    store.commit_table_batches(&scoped).await.unwrap();
    let (second, renewed) = lease(&store, &table, &key).await;
    assert!(second > first);
    assert_eq!(renewed, Some(1_150));

    let checkpoint = StreamKey::from_slice(b"checkpoint");
    let state = Vec::new();
    let write = || CheckpointWrite {
        expected: None,
        schema_version: NonZeroU32::MIN,
        position: Version::INITIAL,
        state: &state,
        mode: CheckpointMode::Advance,
    };
    clock.set_ms(1_149);
    let refused = store
        .commit_checkpoint_with_tables(&checkpoint, write(), &[], &scoped)
        .await;
    assert!(
        matches!(
            refused,
            Err(AtomicCheckpointError::Tables(
                TableBatchesError::TableRejected {
                    rejection: TableRejection::Conflict { .. },
                    ..
                }
            ))
        ),
        "{refused:?}"
    );
    clock.set_ms(1_150);
    store
        .commit_checkpoint_with_tables(&checkpoint, write(), &[], &scoped)
        .await
        .unwrap();
    let (third, last) = lease(&store, &table, &key).await;
    assert!(third > second);
    assert_eq!(last, Some(1_200));
}

#[tokio::test]
async fn a_lease_beyond_the_last_tick_is_refused() {
    let clock = Arc::new(ManualClock::new(u64::MAX - 1));
    let store = on(&clock);
    let table = StreamKey::from_slice(b"leases");
    let key = TableKey::try_from_slice(b"shard").unwrap();
    store
        .commit_table_batch(&table, &claim(&key, 1))
        .await
        .unwrap();
    let (first, expires_at) = lease(&store, &table, &key).await;
    assert_eq!(expires_at, Some(u64::MAX));

    clock.advance_ms(1);
    let refused = store.commit_table_batch(&table, &claim(&key, 1)).await;
    assert!(
        matches!(
            refused,
            Err(TableError::Rejected(TableRejection::ExpiryOverflow { store_now, ttl_ms }))
                if store_now.as_raw() == u64::MAX && ttl_ms == ms(1)
        ),
        "{refused:?}"
    );
    assert_eq!(lease(&store, &table, &key).await, (first, Some(u64::MAX)));
}

#[tokio::test]
async fn a_commit_reads_the_clock_once() {
    let clock = Arc::new(CountingClock(ManualClock::new(0)));
    let store = InMemoryStore::new().with_clock(Arc::<CountingClock>::clone(&clock));
    let tables = [b"a", b"b"].map(|id| StreamKey::from_slice(id));
    let keys = [b"1", b"2"].map(|key| TableKey::try_from_slice(key).unwrap());
    let mut two = TableBatch::builder();
    for key in &keys {
        two.expect(key.clone(), ExpectedEntry::AbsentOrStoreExpired)
            .put_expiring(key.clone(), Bytes::new(), EntryExpiry::AfterMs(ms(10)));
    }
    let batch = two.build().unwrap();
    let scoped = tables.each_ref().map(|table| ScopedTableBatch {
        table,
        batch: &batch,
    });
    store.commit_table_batches(&scoped).await.unwrap();
    for table in &tables {
        for key in &keys {
            assert_eq!(lease(&store, table, key).await.1, Some(11));
        }
    }
    assert_eq!(clock.0.now_tick().as_raw(), 1);
    store
        .commit_table_batch(&tables[0], &TableBatch::default())
        .await
        .unwrap();
    assert_eq!(clock.0.now_tick().as_raw(), 2);
}
