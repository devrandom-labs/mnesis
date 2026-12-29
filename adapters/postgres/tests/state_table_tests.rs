//! Adversarial PostgreSQL tests for `StateTableStore`, `AtomicProjectionStore`,
//! and `AllWatermarkStore`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "native database test assertions"
)]

#[path = "support/database.rs"]
mod database;

#[path = "support/limits.rs"]
mod limits;

#[path = "support/table_lock.rs"]
mod table_lock;

use std::num::{NonZeroU32, NonZeroU64};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt;
use mnesis::Version;
use mnesis_postgres::{Limits, PgAllPos, PostgresError, PostgresSessionLimits, PostgresStore};
#[cfg(feature = "projection")]
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::envelope::{PendingBatch, pending_envelope};
use mnesis_store::store::AllWatermarkStore;
#[cfg(feature = "projection")]
use mnesis_store::table::{AtomicCheckpointError, AtomicProjectionStore};
use mnesis_store::table::{
    CommittedBatch, EntryExpiry, ExpectedEntry, ExpiredCursor, ExpiryTick, KeyConflict,
    MAX_TABLE_ID_LEN, MAX_TABLE_KEY_LEN, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchesError, TableEntry, TableError, TableKey, TableRange, TableRejection,
};
use mnesis_store::{RawEventStore, StreamKey};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use table_lock::lock_id;
#[cfg(feature = "projection")]
use tokio::sync::Barrier;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

async fn fixture() -> Option<(PostgresStore, PgPool)> {
    let url = database::url()?;
    let pool = limits::pool_options()
        .max_connections(12)
        .connect(&url)
        .await
        .unwrap();
    PostgresStore::migrate(&pool).await.unwrap();
    sqlx::raw_sql(
        "TRUNCATE mnesis.state_entries, mnesis.inbox_policies, mnesis.commands, \
         mnesis.authorities, mnesis.events, mnesis.snapshots, mnesis.checkpoints, \
         mnesis.keys RESTART IDENTITY; \
         ALTER SEQUENCE mnesis.state_revision_seq RESTART WITH 1",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = PostgresStore::from_pool(pool.clone()).await.unwrap();
    Some((store, pool))
}

fn tkey(raw: &[u8]) -> TableKey {
    TableKey::try_from_slice(raw).unwrap()
}

fn pseudo_random_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        for byte in z.to_le_bytes() {
            if out.len() == len {
                break;
            }
            out.push(byte);
        }
    }
    if len >= 2 {
        out[0] = 0x00;
        out[len - 1] = 0xFF;
    }
    out
}

// ---------------------------------------------------------------------------
// 1. Deterministic MVCC in-flight lower-`txid` barrier proof
// ---------------------------------------------------------------------------

#[tokio::test]
async fn await_readable_head_blocks_behind_uncommitted_lower_txid_then_yields_both_events() {
    let Some((store, pool)) = fixture().await else {
        return;
    };
    let stream_low = StreamKey::from_bytes("mvcc-low");
    let stream_high = StreamKey::from_bytes("mvcc-high");

    let mut tx_low = pool.begin().await.unwrap();
    let low_key_num: i64 =
        sqlx::query_scalar("INSERT INTO mnesis.keys (value) VALUES ($1) RETURNING number")
            .bind(stream_low.as_bytes())
            .fetch_one(&mut *tx_low)
            .await
            .unwrap();
    let (low_seq, low_txid_raw): (i64, String) = sqlx::query_as(
        "INSERT INTO mnesis.events (stream_id, version, event_type, schema_version, payload) \
         VALUES ($1, 1, 'LowTx', 1, 'from-low'::bytea) \
         RETURNING global_seq, txid::pg_catalog.text",
    )
    .bind(low_key_num)
    .fetch_one(&mut *tx_low)
    .await
    .unwrap();
    let txid_low: u64 = low_txid_raw.parse().unwrap();

    let high_event = pending_envelope(Version::INITIAL)
        .event_type("HighTx")
        .payload(b"from-high".as_slice())
        .build()
        .unwrap();
    let pos_high = store
        .append(&stream_high, None, PendingBatch::of(&high_event))
        .await
        .unwrap();
    assert!(pos_high.txid() > txid_low);

    let mut waiter = pin!(store.await_readable_head());
    assert!(
        timeout(Duration::from_millis(60), &mut waiter)
            .await
            .is_err(),
        "await_readable_head must remain pending while lower txid {txid_low} is uncommitted"
    );
    let before_low_commit: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(before_low_commit.len(), 0);

    tx_low.commit().await.unwrap();
    let settled = timeout(Duration::from_secs(3), waiter)
        .await
        .expect("await_readable_head must settle once tx_low commits")
        .unwrap();
    assert_eq!(settled, Some(pos_high));

    let pos_low = PgAllPos::new(store.history(), txid_low, u64::try_from(low_seq).unwrap());
    assert!(pos_low < pos_high);

    let all_rows: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(all_rows.len(), 2);
    assert_eq!(
        (all_rows[0].0, &all_rows[0].1, all_rows[0].2.payload()),
        (pos_low, &stream_low, b"from-low".as_slice())
    );
    assert_eq!(
        (all_rows[1].0, &all_rows[1].1, all_rows[1].2.payload()),
        (pos_high, &stream_high, b"from-high".as_slice())
    );
}

// ---------------------------------------------------------------------------
// 2. Sequence exhaustion (`2200H -> TableRejection::RevisionOverflow`) & rollback
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sequence_exhaustion_maps_2200h_to_revision_overflow_rolls_back_and_permits_deletes() {
    let Some((store, pool)) = fixture().await else {
        return;
    };
    #[cfg(feature = "projection")]
    let proj_seed = seed_projection_before_sequence_exhaustion(&store).await;

    assert_two_put_overflow_rolls_back_first_put_and_key(&store, &pool).await;
    let table_edge = assert_single_put_hits_i64_max_then_overflows(&store, &pool).await;

    #[cfg(feature = "projection")]
    assert_projection_rebuild_overflow_rolls_back_clear(&store, &proj_seed).await;

    let mut del_only = TableBatch::builder();
    del_only.delete(tkey(b"at-ceiling"));
    let deleted = store
        .commit_table_batch(&table_edge, &del_only.build().unwrap())
        .await
        .unwrap();
    sqlx::query("ALTER SEQUENCE mnesis.state_revision_seq RESTART WITH 1")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        deleted,
        CommittedBatch {
            deleted_entries: 1,
            last_revision: None,
        }
    );
    assert_eq!(
        store
            .get_entry(&table_edge, &tkey(b"at-ceiling"))
            .await
            .unwrap(),
        None
    );
}

#[cfg(feature = "projection")]
async fn seed_projection_before_sequence_exhaustion(
    store: &PostgresStore,
) -> (StreamKey, StreamKey, NonZeroU64) {
    let ckpt = StreamKey::from_bytes("seq-proj-ckpt");
    let clear_tbl = StreamKey::from_bytes("seq-proj-clear");
    let mut seed_clear = TableBatch::builder();
    seed_clear.put(tkey(b"survives"), Bytes::from_static(b"must-stay"), None);
    let seed_batch = seed_clear.build().unwrap();
    let initial_state = b"v1".to_vec();
    let rev = store
        .commit_checkpoint_with_tables(
            &ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: PgAllPos::new(store.history(), 1, 1),
                state: &initial_state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: &clear_tbl,
                batch: &seed_batch,
            }],
        )
        .await
        .unwrap();
    (ckpt, clear_tbl, rev)
}

async fn assert_two_put_overflow_rolls_back_first_put_and_key(
    store: &PostgresStore,
    pool: &PgPool,
) {
    let table_2put = StreamKey::from_bytes("seq-2put");
    sqlx::query("SELECT pg_catalog.setval('mnesis.state_revision_seq', 9223372036854775806, true)")
        .execute(pool)
        .await
        .unwrap();

    let mut two_puts = TableBatch::builder();
    two_puts
        .put(tkey(b"first"), Bytes::from_static(b"v1"), None)
        .put(tkey(b"second"), Bytes::from_static(b"v2"), None);
    let err_2put = store
        .commit_table_batch(&table_2put, &two_puts.build().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        err_2put,
        TableError::Rejected(TableRejection::RevisionOverflow)
    ));
    assert_eq!(
        store.get_entry(&table_2put, &tkey(b"first")).await.unwrap(),
        None
    );
    let orphan_keys: i64 = sqlx::query_scalar("SELECT count(*) FROM mnesis.keys WHERE value = $1")
        .bind(table_2put.as_bytes())
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(orphan_keys, 0);
}

async fn assert_single_put_hits_i64_max_then_overflows(
    store: &PostgresStore,
    pool: &PgPool,
) -> StreamKey {
    let table_edge = StreamKey::from_bytes("seq-edge");
    sqlx::query("SELECT pg_catalog.setval('mnesis.state_revision_seq', 9223372036854775806, true)")
        .execute(pool)
        .await
        .unwrap();
    let mut one_put = TableBatch::builder();
    one_put.put(tkey(b"at-ceiling"), Bytes::from_static(b"ceiling"), None);
    let committed_max = store
        .commit_table_batch(&table_edge, &one_put.build().unwrap())
        .await
        .unwrap();
    let max_rev = NonZeroU64::new(9_223_372_036_854_775_807).unwrap();
    assert_eq!(committed_max.last_revision, Some(max_rev));
    let ceiling_row = store
        .get_entry(&table_edge, &tkey(b"at-ceiling"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ceiling_row.revision, max_rev);

    let mut next_put = TableBatch::builder();
    next_put.put(tkey(b"beyond"), Bytes::from_static(b"fail"), None);
    let err_beyond = store
        .commit_table_batch(&table_edge, &next_put.build().unwrap())
        .await
        .unwrap_err();
    assert!(matches!(
        err_beyond,
        TableError::Rejected(TableRejection::RevisionOverflow)
    ));
    assert_eq!(
        store
            .get_entry(&table_edge, &tkey(b"beyond"))
            .await
            .unwrap(),
        None
    );
    table_edge
}

#[cfg(feature = "projection")]
async fn assert_projection_rebuild_overflow_rolls_back_clear(
    store: &PostgresStore,
    (proj_ckpt, proj_clear_tbl, proj_rev_1): &(StreamKey, StreamKey, NonZeroU64),
) {
    let mut rebuild_put = TableBatch::builder();
    rebuild_put.put(tkey(b"rebuilt"), Bytes::from_static(b"boom"), None);
    let built = rebuild_put.build().unwrap();
    let state_v2 = b"v2".to_vec();
    let proj_err = store
        .commit_checkpoint_with_tables(
            proj_ckpt,
            CheckpointWrite {
                expected: Some(*proj_rev_1),
                schema_version: NonZeroU32::new(2).unwrap(),
                position: PgAllPos::new(store.history(), 1, 1),
                state: &state_v2,
                mode: CheckpointMode::Rebuild,
            },
            &[proj_clear_tbl],
            &[ScopedTableBatch {
                table: proj_clear_tbl,
                batch: &built,
            }],
        )
        .await
        .unwrap_err();
    assert!(matches!(
        proj_err,
        AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
            ref table,
            rejection: TableRejection::RevisionOverflow,
        }) if table == proj_clear_tbl
    ));
    assert_eq!(
        store
            .hydrate_checkpoint(proj_ckpt, NonZeroU32::MIN)
            .await
            .unwrap(),
        CheckpointHydrated::Found {
            revision: *proj_rev_1,
            position: PgAllPos::new(store.history(), 1, 1),
            state: b"v1".to_vec(),
        }
    );
    let survived = store
        .get_entry(proj_clear_tbl, &tkey(b"survives"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(survived.value.as_ref(), b"must-stay");
}

// ---------------------------------------------------------------------------
// 3. 4,096-byte incompressible table ID + 1,024-byte `TableKey` + `u64::MAX`
//    `ExpiryTick`, read-only transactions, and zero orphan `mnesis.keys` rows
// ---------------------------------------------------------------------------

#[tokio::test]
async fn max_incompressible_ids_u64_max_expiry_readonly_sessions_and_no_orphan_keys() {
    let Some((store, pool)) = fixture().await else {
        return;
    };
    let table_max = StreamKey::from_bytes(pseudo_random_bytes(0xA11C_E001, MAX_TABLE_ID_LEN));
    let unwritten_max = StreamKey::from_bytes(pseudo_random_bytes(0xB22D_F002, MAX_TABLE_ID_LEN));
    let key_max = TableKey::try_from(pseudo_random_bytes(0xC33E_0003, MAX_TABLE_KEY_LEN)).unwrap();
    let key_zero_tick =
        TableKey::try_from(pseudo_random_bytes(0xD44F_1004, MAX_TABLE_KEY_LEN)).unwrap();
    assert_eq!(table_max.as_bytes().len(), 4096);
    assert_eq!(key_max.as_bytes().len(), 1024);

    let max_tick = ExpiryTick::from_raw(u64::MAX);
    let mut batch = TableBatch::builder();
    batch
        .put(
            key_max.clone(),
            Bytes::from_static(b"u64-max-expiry"),
            Some(max_tick),
        )
        .put(
            key_zero_tick,
            Bytes::from_static(b"zero-expiry"),
            Some(ExpiryTick::from_raw(0)),
        );
    assert!(
        store
            .commit_table_batch(&table_max, &batch.build().unwrap())
            .await
            .unwrap()
            .last_revision
            .is_some()
    );

    #[cfg(feature = "projection")]
    verify_max_id_atomic_projection(&store, &key_max, max_tick).await;

    verify_readonly_session_reads(&table_max, &unwritten_max, &key_max, max_tick).await;
    verify_unwritten_table_creates_no_orphan_key(&store, &pool, &unwritten_max, &key_max).await;
}

#[cfg(feature = "projection")]
async fn verify_max_id_atomic_projection(
    store: &PostgresStore,
    key_max: &TableKey,
    max_tick: ExpiryTick,
) {
    let proj_table = StreamKey::from_bytes(pseudo_random_bytes(0xE550_2005, MAX_TABLE_ID_LEN));
    let proj_ckpt = StreamKey::from_bytes(pseudo_random_bytes(0xF661_3006, MAX_TABLE_ID_LEN));
    let mut pbatch = TableBatch::builder();
    pbatch.put(
        key_max.clone(),
        Bytes::from_static(b"proj-u64-max"),
        Some(max_tick),
    );
    let built = pbatch.build().unwrap();
    let state = b"max-id-ckpt".to_vec();
    store
        .commit_checkpoint_with_tables(
            &proj_ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: PgAllPos::new(store.history(), u64::MAX, u64::MAX),
                state: &state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: &proj_table,
                batch: &built,
            }],
        )
        .await
        .unwrap();
    let pentry = store
        .get_entry(&proj_table, key_max)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pentry.expires_at, Some(max_tick));
    assert_eq!(pentry.value.as_ref(), b"proj-u64-max");
}

async fn verify_readonly_session_reads(
    table_max: &StreamKey,
    unwritten_max: &StreamKey,
    key_max: &TableKey,
    max_tick: ExpiryTick,
) {
    let url = std::env::var("DATABASE_URL").unwrap();
    let ro_options = url.parse::<PgConnectOptions>().unwrap();
    let ro_pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(|conn, _| {
            Box::pin(async move {
                PostgresSessionLimits::standard().apply(&mut *conn).await?;
                sqlx::query("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with(ro_options)
        .await
        .unwrap();
    let ro_mode: String = sqlx::query_scalar("SHOW transaction_read_only")
        .fetch_one(&ro_pool)
        .await
        .unwrap();
    assert_eq!(ro_mode, "on");

    let ro_store = PostgresStore::from_pool(ro_pool.clone()).await.unwrap();
    let got_max = ro_store
        .get_entry(table_max, key_max)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got_max.expires_at, Some(max_tick));
    assert_eq!(got_max.value.as_ref(), b"u64-max-expiry");
    assert_eq!(
        ro_store
            .scan_entries(table_max, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );

    let exp_p1 = ro_store
        .scan_expired_entries(table_max, max_tick, None, ScanLimit::new(1).unwrap())
        .await
        .unwrap();
    assert_eq!(exp_p1.entries[0].expires_at, Some(ExpiryTick::from_raw(0)));
    let exp_p2 = ro_store
        .scan_expired_entries(
            table_max,
            max_tick,
            exp_p1.next_after.as_ref(),
            ScanLimit::MAX,
        )
        .await
        .unwrap();
    assert_eq!(exp_p2.entries.len(), 1);
    assert_eq!(&exp_p2.entries[0].key, key_max);
    assert_eq!(exp_p2.entries[0].expires_at, Some(max_tick));
    assert_eq!(exp_p2.next_after, None);

    assert_eq!(
        ro_store.get_entry(unwritten_max, key_max).await.unwrap(),
        None
    );
    assert_eq!(
        ro_store
            .scan_entries(unwritten_max, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap()
            .entries,
        Vec::<TableEntry>::new()
    );
    assert_eq!(
        ro_store
            .scan_expired_entries(unwritten_max, max_tick, None, ScanLimit::MAX)
            .await
            .unwrap()
            .entries,
        Vec::<TableEntry>::new()
    );
    drop(ro_store);
    ro_pool.close().await;
}

async fn verify_unwritten_table_creates_no_orphan_key(
    store: &PostgresStore,
    pool: &PgPool,
    unwritten_max: &StreamKey,
    key_max: &TableKey,
) {
    store
        .commit_table_batch(unwritten_max, &TableBatch::default())
        .await
        .unwrap();
    let mut deletes_only = TableBatch::builder();
    deletes_only
        .delete(key_max.clone())
        .delete_range(TableRange::all());
    let del_res = store
        .commit_table_batch(unwritten_max, &deletes_only.build().unwrap())
        .await
        .unwrap();
    assert_eq!(del_res.deleted_entries, 0);

    let mut failing_put = TableBatch::builder();
    failing_put
        .expect(key_max.clone(), ExpectedEntry::Present)
        .put(key_max.clone(), Bytes::from_static(b"must-reject"), None);
    assert!(matches!(
        store
            .commit_table_batch(unwritten_max, &failing_put.build().unwrap())
            .await,
        Err(TableError::Rejected(TableRejection::Conflict {
            first: KeyConflict { actual: None, .. },
            ..
        }))
    ));

    #[cfg(feature = "projection")]
    {
        let ckpt = StreamKey::from_bytes("no-orphan-ckpt");
        let mut del_scoped = TableBatch::builder();
        del_scoped.delete(key_max.clone());
        let del_built = del_scoped.build().unwrap();
        let state = b"ok".to_vec();
        store
            .commit_checkpoint_with_tables(
                &ckpt,
                CheckpointWrite {
                    expected: None,
                    schema_version: NonZeroU32::MIN,
                    position: PgAllPos::new(store.history(), 1, 1),
                    state: &state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[ScopedTableBatch {
                    table: unwritten_max,
                    batch: &del_built,
                }],
            )
            .await
            .unwrap();
    }

    let unwritten_keys: i64 =
        sqlx::query_scalar("SELECT count(*) FROM mnesis.keys WHERE value = $1")
            .bind(unwritten_max.as_bytes())
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(unwritten_keys, 0);
}

// ---------------------------------------------------------------------------
// 4. First-writer concurrent `mnesis.keys` creation race & ordered key creation
// ---------------------------------------------------------------------------

#[cfg(feature = "projection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_writer_concurrent_key_creation_in_opposite_orders_never_deadlocks() {
    let Some((backend, pool)) = fixture().await else {
        return;
    };
    let store = Arc::new(backend);
    assert_byte_ordered_key_creation_without_duplicate_seq_burn(&store, &pool).await;

    let pos = PgAllPos::new(store.history(), 2, 1);
    for round in 0_u32..16_u32 {
        run_opposite_order_first_writer_round(&store, round, pos).await;
    }
}

#[cfg(feature = "projection")]
async fn assert_byte_ordered_key_creation_without_duplicate_seq_burn(
    store: &PostgresStore,
    pool: &PgPool,
) {
    let ordered_ckpt = StreamKey::from_bytes("00-first-ckpt");
    let ordered_tbl = StreamKey::from_bytes("zz-last-table");
    let mut seed_ordered = TableBatch::builder();
    seed_ordered.put(tkey(b"k"), Bytes::from_static(b"v"), None);
    let ordered_batch = seed_ordered.build().unwrap();
    let initial_state = b"ordered".to_vec();
    store
        .commit_checkpoint_with_tables(
            &ordered_ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: PgAllPos::new(store.history(), 1, 1),
                state: &initial_state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: &ordered_tbl,
                batch: &ordered_batch,
            }],
        )
        .await
        .unwrap();
    let allocated: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT number, value FROM mnesis.keys ORDER BY number")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(
        allocated,
        vec![
            (1, b"00-first-ckpt".to_vec()),
            (2, b"zz-last-table".to_vec()),
        ]
    );
    let seq_last: i64 = sqlx::query_scalar("SELECT last_value FROM mnesis.keys_number_seq")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(seq_last, 2);
}

#[cfg(feature = "projection")]
async fn run_opposite_order_first_writer_round(
    store: &Arc<PostgresStore>,
    round: u32,
    pos: PgAllPos,
) {
    let new_a = StreamKey::from_bytes(format!("race-a-{round:03}"));
    let new_b = StreamKey::from_bytes(format!("race-z-{round:03}"));
    let ckpt_fwd = StreamKey::from_bytes(format!("race-m-fwd-{round:03}"));
    let ckpt_rev = StreamKey::from_bytes(format!("race-m-rev-{round:03}"));
    let barrier = Arc::new(Barrier::new(2));

    let forward = spawn_first_writer_task(
        store,
        &barrier,
        (ckpt_fwd, new_a.clone(), new_b.clone()),
        pos,
        false,
    );
    let reverse = spawn_first_writer_task(
        store,
        &barrier,
        (ckpt_rev, new_a.clone(), new_b.clone()),
        pos,
        true,
    );

    let (res_fwd, res_rev) = timeout(Duration::from_secs(5), async {
        (forward.await.unwrap(), reverse.await.unwrap())
    })
    .await
    .expect("concurrent brand-new table key creation must never deadlock");
    res_fwd.expect("forward commit must succeed without 40P01 deadlock");
    res_rev.expect("reverse commit must succeed without 40P01 deadlock");

    for tbl in [&new_a, &new_b] {
        assert_eq!(
            store
                .scan_entries(tbl, &TableRange::all(), ScanLimit::MAX)
                .await
                .unwrap()
                .entries
                .len(),
            2
        );
    }
}

#[cfg(feature = "projection")]
fn spawn_first_writer_task(
    store: &Arc<PostgresStore>,
    barrier: &Arc<Barrier>,
    (ckpt, new_a, new_b): (StreamKey, StreamKey, StreamKey),
    pos: PgAllPos,
    reverse: bool,
) -> tokio::task::JoinHandle<Result<NonZeroU64, AtomicCheckpointError<PostgresError>>> {
    let shared = Arc::clone(store);
    let gate = Arc::clone(barrier);
    let row_key = if reverse { tkey(b"rev") } else { tkey(b"fwd") };
    tokio::spawn(async move {
        let mut ba = TableBatch::builder();
        ba.put(row_key.clone(), Bytes::from_static(b"1"), None);
        let built_a = ba.build().unwrap();
        let mut bb = TableBatch::builder();
        bb.put(row_key, Bytes::from_static(b"1"), None);
        let built_b = bb.build().unwrap();
        let state = b"ok".to_vec();
        let batches = if reverse {
            [
                ScopedTableBatch {
                    table: &new_b,
                    batch: &built_b,
                },
                ScopedTableBatch {
                    table: &new_a,
                    batch: &built_a,
                },
            ]
        } else {
            [
                ScopedTableBatch {
                    table: &new_a,
                    batch: &built_a,
                },
                ScopedTableBatch {
                    table: &new_b,
                    batch: &built_b,
                },
            ]
        };
        gate.wait().await;
        shared
            .commit_checkpoint_with_tables(
                &ckpt,
                CheckpointWrite {
                    expected: None,
                    schema_version: NonZeroU32::MIN,
                    position: pos,
                    state: &state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &batches,
            )
            .await
    })
}

// ---------------------------------------------------------------------------
// 5. Corrupt stored rows, `Limits::bytes` exact boundaries, closed-pool
//    short-circuits, and 64-key vs 65-key advisory-lock escalation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn limits_bytes_exact_boundary_protects_writes_and_reads_and_short_circuits_closed_pool() {
    let Some((writer, pool)) = fixture().await else {
        return;
    };
    let table_ok = StreamKey::from_bytes("limit-exact-64");
    let table_over = StreamKey::from_bytes("limit-over-65");
    let key_4 = tkey(b"four");
    seed_boundary_rows(&writer, &table_ok, &table_over, &key_4).await;
    drop(writer);

    let url = std::env::var("DATABASE_URL").unwrap();
    let limited_pool = limits::pool_options()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let limits = Limits {
        bytes: NonZeroU32::new(64).unwrap(),
        ..Limits::default()
    };
    let limited = PostgresStore::from_pool_with_limits(limited_pool.clone(), limits)
        .await
        .unwrap();

    assert_64_byte_row_succeeds_and_65_byte_row_hits_row_limit(
        &limited,
        &table_ok,
        &table_over,
        &key_4,
    )
    .await;

    limited_pool.close().await;
    assert_closed_pool_short_circuits_entry_too_large_and_future_cursor(
        &limited, &table_ok, &key_4,
    )
    .await;

    drop(limited);
    pool.close().await;
}

async fn seed_boundary_rows(
    writer: &PostgresStore,
    table_ok: &StreamKey,
    table_over: &StreamKey,
    key_4: &TableKey,
) {
    let mut ok_batch = TableBatch::builder();
    ok_batch.put(
        key_4.clone(),
        Bytes::from(vec![b'a'; 60]),
        Some(ExpiryTick::from_raw(10)),
    );
    writer
        .commit_table_batch(table_ok, &ok_batch.build().unwrap())
        .await
        .unwrap();

    let mut over_batch = TableBatch::builder();
    over_batch.put(
        key_4.clone(),
        Bytes::from(vec![b'b'; 61]),
        Some(ExpiryTick::from_raw(10)),
    );
    writer
        .commit_table_batch(table_over, &over_batch.build().unwrap())
        .await
        .unwrap();
}

async fn assert_64_byte_row_succeeds_and_65_byte_row_hits_row_limit(
    limited: &PostgresStore,
    table_ok: &StreamKey,
    table_over: &StreamKey,
    key_4: &TableKey,
) {
    assert_eq!(
        limited
            .get_entry(table_ok, key_4)
            .await
            .unwrap()
            .unwrap()
            .value
            .len(),
        60
    );
    assert_eq!(
        limited
            .scan_entries(table_ok, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        limited
            .scan_expired_entries(table_ok, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    let mut write_64 = TableBatch::builder();
    write_64.put(key_4.clone(), Bytes::from(vec![b'c'; 60]), None);
    limited
        .commit_table_batch(table_ok, &write_64.build().unwrap())
        .await
        .unwrap();

    for outcome in [
        limited.get_entry(table_over, key_4).await.map(|_| ()),
        limited
            .scan_entries(table_over, &TableRange::all(), ScanLimit::MAX)
            .await
            .map(|_| ()),
        limited
            .scan_expired_entries(table_over, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
            .await
            .map(|_| ()),
    ] {
        assert!(
            matches!(
                outcome,
                Err(TableError::Store(PostgresError::RowLimit {
                    actual: 65,
                    limit: 64,
                }))
            ),
            "expected RowLimit {{ actual: 65, limit: 64 }}, got {outcome:?}"
        );
    }
}

async fn assert_closed_pool_short_circuits_entry_too_large_and_future_cursor(
    limited: &PostgresStore,
    table_ok: &StreamKey,
    key_4: &TableKey,
) {
    for val_len in [61_usize, 66_usize] {
        assert_closed_pool_rejects_oversized_put(limited, table_ok, key_4, val_len).await;
    }

    let beyond_cursor = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(11),
        key: key_4.clone(),
    };
    let short_circuited = limited
        .scan_expired_entries(
            table_ok,
            ExpiryTick::from_raw(10),
            Some(&beyond_cursor),
            ScanLimit::MAX,
        )
        .await
        .unwrap();
    assert_eq!(short_circuited.entries, Vec::<TableEntry>::new());
    assert_eq!(short_circuited.next_after, None);

    let equal_cursor = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(10),
        key: key_4.clone(),
    };
    let touched_pool = limited
        .scan_expired_entries(
            table_ok,
            ExpiryTick::from_raw(10),
            Some(&equal_cursor),
            ScanLimit::MAX,
        )
        .await;
    assert!(matches!(
        touched_pool,
        Err(TableError::NotApplied(PostgresError::Sqlx(
            sqlx::Error::PoolClosed
        )))
    ));
}

async fn assert_closed_pool_rejects_oversized_put(
    limited: &PostgresStore,
    table_ok: &StreamKey,
    key_4: &TableKey,
    val_len: usize,
) {
    let expected_actual = 4 + val_len;
    let mut too_big = TableBatch::builder();
    too_big.put(key_4.clone(), Bytes::from(vec![b'z'; val_len]), None);
    let built = too_big.build().unwrap();
    let err = limited
        .commit_table_batch(table_ok, &built)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        TableError::Rejected(TableRejection::EntryTooLarge {
            actual,
            limit: 64,
        }) if actual == expected_actual
    ));

    #[cfg(feature = "projection")]
    {
        let state = b"ok".to_vec();
        let p_err = limited
            .commit_checkpoint_with_tables(
                table_ok,
                CheckpointWrite {
                    expected: None,
                    schema_version: NonZeroU32::MIN,
                    position: PgAllPos::new(limited.history(), 1, 1),
                    state: &state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[ScopedTableBatch {
                    table: table_ok,
                    batch: &built,
                }],
            )
            .await
            .unwrap_err();
        assert!(matches!(
            p_err,
            AtomicCheckpointError::Tables(TableBatchesError::TableRejected {
                rejection: TableRejection::EntryTooLarge {
                    actual,
                    limit: 64,
                },
                ..
            }) if actual == expected_actual
        ));
    }
}

#[tokio::test]
async fn advisory_locks_share_table_up_to_64_keys_and_escalate_at_65_keys_or_range_delete() {
    let Some((store, pool)) = fixture().await else {
        return;
    };
    let table = StreamKey::from_bytes("lock-escalation");
    let blocked_key = tkey(b"blocked-point-key");

    let mut held = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT pg_catalog.pg_advisory_xact_lock_shared($1), pg_catalog.pg_advisory_xact_lock($2)",
    )
    .bind(lock_id(table.as_bytes(), None))
    .bind(lock_id(table.as_bytes(), Some(blocked_key.as_bytes())))
    .execute(&mut *held)
    .await
    .unwrap();

    assert_64_keys_share_and_blocked_key_waits(&store, &table, &blocked_key).await;
    #[cfg(feature = "projection")]
    assert_projection_acquires_point_and_cleared_table_locks(&store, &table, &blocked_key).await;

    let mut batch_65 = TableBatch::builder();
    for idx in 0_u8..65_u8 {
        let key = TableKey::try_from(format!("escalated-{idx:02}").into_bytes()).unwrap();
        batch_65.put(key, Bytes::from_static(b"65"), None);
    }
    let built_65 = batch_65.build().unwrap();
    let mut fut_65 = pin!(store.commit_table_batch(&table, &built_65));
    assert!(
        timeout(Duration::from_millis(60), &mut fut_65)
            .await
            .is_err()
    );

    let mut range_del = TableBatch::builder();
    range_del.delete_range(TableRange::prefix(b"none/").unwrap());
    let built_range = range_del.build().unwrap();
    assert!(
        timeout(
            Duration::from_millis(60),
            store.commit_table_batch(&table, &built_range)
        )
        .await
        .is_err()
    );

    held.rollback().await.unwrap();
    timeout(Duration::from_secs(2), fut_65)
        .await
        .expect("65-key batch must finish once shared table lock releases")
        .unwrap();
}

async fn assert_64_keys_share_and_blocked_key_waits(
    store: &PostgresStore,
    table: &StreamKey,
    blocked_key: &TableKey,
) {
    let mut batch_64 = TableBatch::builder();
    for idx in 0_u8..64_u8 {
        let key = TableKey::try_from(format!("disjoint-{idx:02}").into_bytes()).unwrap();
        batch_64.put(key, Bytes::from_static(b"ok"), None);
    }
    timeout(
        Duration::from_secs(2),
        store.commit_table_batch(table, &batch_64.build().unwrap()),
    )
    .await
    .expect("64-key point batch must share table lock without blocking")
    .unwrap();

    let mut cond_on_blocked = TableBatch::builder();
    cond_on_blocked
        .expect(blocked_key.clone(), ExpectedEntry::Absent)
        .put(tkey(b"unblocked-other"), Bytes::from_static(b"v"), None);
    let cond_built = cond_on_blocked.build().unwrap();
    assert!(
        timeout(
            Duration::from_millis(60),
            store.commit_table_batch(table, &cond_built)
        )
        .await
        .is_err()
    );

    let mut del_on_blocked = TableBatch::builder();
    del_on_blocked.delete(blocked_key.clone());
    let del_built = del_on_blocked.build().unwrap();
    assert!(
        timeout(
            Duration::from_millis(60),
            store.commit_table_batch(table, &del_built)
        )
        .await
        .is_err()
    );
}

#[cfg(feature = "projection")]
async fn assert_projection_acquires_point_and_cleared_table_locks(
    store: &PostgresStore,
    table: &StreamKey,
    blocked_key: &TableKey,
) {
    let ckpt = StreamKey::from_bytes("lock-proj-ckpt");
    let state_v1 = b"v1".to_vec();
    let rev1 = store
        .commit_checkpoint(
            &ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: NonZeroU32::MIN,
                position: PgAllPos::new(store.history(), 1, 1),
                state: &state_v1,
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap();

    let mut point_batch = TableBatch::builder();
    point_batch.put(blocked_key.clone(), Bytes::from_static(b"blocked"), None);
    let point_built = point_batch.build().unwrap();
    let state_v2 = b"v2".to_vec();
    assert!(
        timeout(
            Duration::from_millis(60),
            store.commit_checkpoint_with_tables(
                &ckpt,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: NonZeroU32::MIN,
                    position: PgAllPos::new(store.history(), 2, 1),
                    state: &state_v2,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[ScopedTableBatch {
                    table,
                    batch: &point_built,
                }],
            )
        )
        .await
        .is_err(),
        "Advance projection batch must acquire per-key advisory lock on non-cleared table"
    );

    assert!(
        timeout(
            Duration::from_millis(60),
            store.commit_checkpoint_with_tables(
                &ckpt,
                CheckpointWrite {
                    expected: Some(rev1),
                    schema_version: NonZeroU32::new(2).unwrap(),
                    position: PgAllPos::new(store.history(), 1, 1),
                    state: &state_v2,
                    mode: CheckpointMode::Rebuild,
                },
                &[table],
                &[],
            )
        )
        .await
        .is_err(),
        "Rebuild tables_to_clear must acquire exclusive whole-table advisory lock"
    );
}

#[tokio::test]
async fn empty_batch_skips_state_entries_read_and_non_2200h_put_failure_stays_sqlx_error() {
    let Some((admin_store, pool)) = fixture().await else {
        return;
    };
    let table = StreamKey::from_bytes("priv-guarded-table");
    let mut seed = TableBatch::builder();
    seed.put(tkey(b"seeded"), Bytes::from_static(b"v1"), None);
    admin_store
        .commit_table_batch(&table, &seed.build().unwrap())
        .await
        .unwrap();

    sqlx::raw_sql(
        "DROP ROLE IF EXISTS mnesis_no_state_rw; \
         CREATE ROLE mnesis_no_state_rw; \
         GRANT USAGE ON SCHEMA mnesis TO mnesis_no_state_rw; \
         GRANT SELECT ON mnesis._sqlx_migrations, mnesis.history, mnesis.events, mnesis.state_entries TO mnesis_no_state_rw; \
         GRANT SELECT, INSERT ON mnesis.keys TO mnesis_no_state_rw; \
         GRANT USAGE ON ALL SEQUENCES IN SCHEMA mnesis TO mnesis_no_state_rw",
    )
    .execute(&pool)
    .await
    .unwrap();

    let restricted_pool = PgPoolOptions::new()
        .max_connections(4)
        .after_connect(|conn, _| {
            Box::pin(async move {
                PostgresSessionLimits::standard().apply(&mut *conn).await?;
                sqlx::query("SET ROLE mnesis_no_state_rw")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let restricted = PostgresStore::from_pool(restricted_pool.clone())
        .await
        .unwrap();

    // Revoke `SELECT` on `mnesis.state_entries` after opening:
    // 1) An unconditioned empty batch on an existing table must NOT query `state_entries`.
    // 2) A `Put` failing with `42501` must return `TableError::Store(PostgresError::Sqlx)`,
    //    never misclassifying non-`2200H` errors as `TableRejection::RevisionOverflow`.
    sqlx::query("REVOKE SELECT ON mnesis.state_entries FROM mnesis_no_state_rw")
        .execute(&pool)
        .await
        .unwrap();

    let noop_res = restricted
        .commit_table_batch(&table, &TableBatch::default())
        .await;
    let mut put_attempt = TableBatch::builder();
    put_attempt.put(tkey(b"denied"), Bytes::from_static(b"nope"), None);
    let put_res = restricted
        .commit_table_batch(&table, &put_attempt.build().unwrap())
        .await;

    drop(restricted);
    restricted_pool.close().await;
    sqlx::raw_sql("DROP OWNED BY mnesis_no_state_rw; DROP ROLE mnesis_no_state_rw")
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(
        noop_res.unwrap(),
        CommittedBatch {
            deleted_entries: 0,
            last_revision: None,
        }
    );
    assert!(
        matches!(
            put_res,
            Err(TableError::Store(PostgresError::Sqlx(ref err)))
            if err.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref() == Some("42501")
        ),
        "expected SQLSTATE 42501 Store error, got {put_res:?}"
    );
}

#[tokio::test]
async fn corrupt_stored_state_table_and_event_scalars_return_corrupt_row() {
    let Some((store, pool)) = fixture().await else {
        return;
    };
    let table = StreamKey::from_bytes("corrupt-table");
    let key = tkey(b"row");
    let mut seed = TableBatch::builder();
    seed.put(
        key.clone(),
        Bytes::from_static(b"val"),
        Some(ExpiryTick::from_raw(10)),
    );
    store
        .commit_table_batch(&table, &seed.build().unwrap())
        .await
        .unwrap();

    let stream = StreamKey::from_bytes("corrupt-watermark");
    let ev = pending_envelope(Version::INITIAL)
        .event_type("Watermark")
        .payload(b"ok".as_slice())
        .build()
        .unwrap();
    store
        .append(&stream, None, PendingBatch::of(&ev))
        .await
        .unwrap();

    let mut results = collect_corrupt_revision_results(&store, &pool, &table, &key).await;
    results.extend(collect_corrupt_expiry_and_key_results(&store, &pool, &table, &key).await);

    sqlx::raw_sql(
        "ALTER TABLE mnesis.events DROP CONSTRAINT events_global_seq_check; \
         ALTER TABLE mnesis.events ALTER COLUMN global_seq SET GENERATED BY DEFAULT; \
         UPDATE mnesis.events SET global_seq = -1",
    )
    .execute(&pool)
    .await
    .unwrap();
    let neg_watermark = store.await_readable_head().await;
    sqlx::query("UPDATE mnesis.events SET global_seq = 0")
        .execute(&pool)
        .await
        .unwrap();
    let zero_watermark = store.await_readable_head().await;
    sqlx::raw_sql(
        "UPDATE mnesis.events SET global_seq = 1; \
         ALTER TABLE mnesis.events ALTER COLUMN global_seq SET GENERATED ALWAYS; \
         ALTER TABLE mnesis.events ADD CONSTRAINT events_global_seq_check CHECK (global_seq > 0)",
    )
    .execute(&pool)
    .await
    .unwrap();

    for result in results {
        assert!(
            matches!(
                result,
                Err(TableError::Store(PostgresError::CorruptRow { .. }))
            ),
            "expected CorruptRow, got {result:?}"
        );
    }
    assert!(matches!(
        neg_watermark,
        Err(PostgresError::CorruptRow { .. })
    ));
    assert!(matches!(
        zero_watermark,
        Err(PostgresError::CorruptRow { .. })
    ));
}

async fn collect_corrupt_revision_results(
    store: &PostgresStore,
    pool: &PgPool,
    table: &StreamKey,
    key: &TableKey,
) -> Vec<Result<(), TableError<PostgresError>>> {
    sqlx::raw_sql(
        "ALTER TABLE mnesis.state_entries DROP CONSTRAINT state_entries_revision_check; \
         UPDATE mnesis.state_entries SET revision = 0",
    )
    .execute(pool)
    .await
    .unwrap();
    let rev_get = store.get_entry(table, key).await.map(|_| ());
    let rev_scan = store
        .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
        .await
        .map(|_| ());
    let rev_exp = store
        .scan_expired_entries(table, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
        .await
        .map(|_| ());
    let mut cond_batch = TableBatch::builder();
    cond_batch
        .expect(key.clone(), ExpectedEntry::Present)
        .delete(key.clone());
    let rev_cond = store
        .commit_table_batch(table, &cond_batch.build().unwrap())
        .await
        .map(|_| ());
    sqlx::raw_sql(
        "UPDATE mnesis.state_entries SET revision = 1; \
         ALTER TABLE mnesis.state_entries ADD CONSTRAINT state_entries_revision_check CHECK (revision > 0)",
    )
    .execute(pool)
    .await
    .unwrap();
    vec![rev_get, rev_scan, rev_exp, rev_cond]
}

async fn collect_corrupt_expiry_and_key_results(
    store: &PostgresStore,
    pool: &PgPool,
    table: &StreamKey,
    key: &TableKey,
) -> Vec<Result<(), TableError<PostgresError>>> {
    sqlx::raw_sql(
        "ALTER TABLE mnesis.state_entries DROP CONSTRAINT state_entries_expires_at_check; \
         UPDATE mnesis.state_entries SET expires_at = -1",
    )
    .execute(pool)
    .await
    .unwrap();
    let neg_exp = store.get_entry(table, key).await.map(|_| ());
    sqlx::query("UPDATE mnesis.state_entries SET expires_at = 18446744073709551616")
        .execute(pool)
        .await
        .unwrap();
    let over_exp = store.get_entry(table, key).await.map(|_| ());
    sqlx::raw_sql(
        "UPDATE mnesis.state_entries SET expires_at = 10; \
         ALTER TABLE mnesis.state_entries ADD CONSTRAINT state_entries_expires_at_check \
             CHECK (expires_at >= 0 AND expires_at <= 18446744073709551615)",
    )
    .execute(pool)
    .await
    .unwrap();

    sqlx::raw_sql(
        "ALTER TABLE mnesis.state_entries DROP CONSTRAINT state_entries_entry_key_check; \
         UPDATE mnesis.state_entries SET entry_key = ''::bytea",
    )
    .execute(pool)
    .await
    .unwrap();
    let empty_key_scan = store
        .scan_entries(table, &TableRange::all(), ScanLimit::MAX)
        .await
        .map(|_| ());
    sqlx::raw_sql(
        "UPDATE mnesis.state_entries SET entry_key = 'row'::bytea; \
         ALTER TABLE mnesis.state_entries ADD CONSTRAINT state_entries_entry_key_check \
             CHECK (octet_length(entry_key) BETWEEN 1 AND 1024)",
    )
    .execute(pool)
    .await
    .unwrap();
    vec![neg_exp, over_exp, empty_key_scan]
}

// ---------------------------------------------------------------------------
// 6. Checked keys lock shared, changed keys lock exclusively, and the server
//    clock is read once the locks are held
// ---------------------------------------------------------------------------

type Batches = Result<Vec<CommittedBatch>, TableBatchesError<PostgresError>>;

const GUARDED: &[u8] = b"guarded-entries";
const LEASES: &[u8] = b"shard-leases";
const HOT: &[u8] = b"hot";

fn table(id: &[u8]) -> StreamKey {
    StreamKey::from_slice(id)
}

fn put_one(key: &[u8], value: &'static [u8]) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch.put(tkey(key), Bytes::from_static(value), None);
    batch.build().unwrap()
}

/// Require `expected` of `checked`, and write `written`, in one table.
fn check_then_put(checked: &[u8], expected: ExpectedEntry, written: &[u8]) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch
        .expect(tkey(checked), expected)
        .put(tkey(written), Bytes::from_static(b"decided"), None);
    batch.build().unwrap()
}

/// Write `entity` under the lease, which is checked and never written.
fn guarded_commit(
    store: &Arc<PostgresStore>,
    revision: NonZeroU64,
    entity: Vec<u8>,
) -> JoinHandle<Batches> {
    let shared = Arc::clone(store);
    tokio::spawn(async move {
        let mut check = TableBatch::builder();
        check.expect(tkey(HOT), ExpectedEntry::Revision(revision));
        shared
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &table(LEASES),
                    batch: &check.build().unwrap(),
                },
                ScopedTableBatch {
                    table: &table(GUARDED),
                    batch: &put_one(&entity, b"new"),
                },
            ])
            .await
    })
}

/// Wait until exactly `count` sessions of this database wait for an advisory lock.
async fn advisory_waiters(pool: &PgPool, count: i64) {
    let reached = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
                 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting == count {
                return;
            }
            sleep(Duration::from_millis(2)).await;
        }
    };
    timeout(Duration::from_secs(5), reached)
        .await
        .expect("the expected sessions must wait for an advisory lock");
}

/// Wait until a session holds this advisory lock shared.
async fn held_shared(pool: &PgPool, id: i64) {
    let reached = async {
        // `classid` and `objid` are the halves of a bigint advisory lock id.
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND granted \
             AND mode = 'ShareLock' AND objsubid = 1 \
             AND (classid::bigint << 32) | objid::bigint = $1)",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
        {
            sleep(Duration::from_millis(2)).await;
        }
    };
    timeout(Duration::from_secs(5), reached)
        .await
        .expect("a checked key must be locked shared");
}

/// A store whose sessions outlast a lock wait on a loaded machine.
async fn patient_store() -> Arc<PostgresStore> {
    let limits = PostgresSessionLimits::new(
        Duration::from_secs(10),
        Duration::from_secs(20),
        Duration::from_secs(30),
        Duration::from_secs(1),
    )
    .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .after_connect(move |connection, _| Box::pin(limits.apply(connection)))
        .connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    Arc::new(PostgresStore::from_pool(pool).await.unwrap())
}

/// Run two commits that both wait at the table lock, so that both transactions
/// are open before either one reads. Returns how many committed.
async fn overlap(
    (store, pool): (&Arc<PostgresStore>, &PgPool),
    rows: &StreamKey,
    batches: [TableBatch; 2],
) -> usize {
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_id(rows.as_bytes(), None))
        .execute(&mut *gate)
        .await
        .unwrap();
    let racing = batches.map(|batch| {
        let (shared, target) = (Arc::clone(store), rows.clone());
        tokio::spawn(async move { shared.commit_table_batch(&target, &batch).await })
    });
    advisory_waiters(pool, 2).await;
    gate.rollback().await.unwrap();

    let mut committed = 0;
    for racer in racing {
        let outcome = timeout(Duration::from_secs(15), racer)
            .await
            .expect("crossed checks and writes must not deadlock")
            .unwrap();
        match outcome {
            Ok(_) => committed += 1,
            Err(TableError::Rejected(TableRejection::Conflict { rest, .. })) => {
                assert_eq!(rest, []);
            }
            Err(other) => panic!("the loser must see a conflict: {other:?}"),
        }
    }
    committed
}

/// Each commit checks the row the other one updates. Were both to commit, each
/// would have decided on a row that no longer was what it checked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crossed_revision_checks_and_updates_admit_one_commit() {
    let Some((_, pool)) = fixture().await else {
        return;
    };
    let store = patient_store().await;
    for round in 0..8 {
        let rows = table(format!("skew-update-{round}").as_bytes());
        let mut seeded = Vec::new();
        for key in [b"k1", b"k2"] {
            let committed = store
                .commit_table_batch(&rows, &put_one(key, b"seed"))
                .await
                .unwrap();
            seeded.push(ExpectedEntry::Revision(committed.last_revision.unwrap()));
        }
        let committed = overlap(
            (&store, &pool),
            &rows,
            [
                check_then_put(b"k1", seeded[0], b"k2"),
                check_then_put(b"k2", seeded[1], b"k1"),
            ],
        )
        .await;
        assert_eq!(committed, 1, "round {round}");
    }
}

/// The same with rows that do not exist, which no row lock could protect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crossed_absence_checks_and_inserts_admit_one_commit() {
    let Some((_, pool)) = fixture().await else {
        return;
    };
    let store = patient_store().await;
    for round in 0..8 {
        let rows = table(format!("skew-insert-{round}").as_bytes());
        let committed = overlap(
            (&store, &pool),
            &rows,
            [
                check_then_put(b"k1", ExpectedEntry::Absent, b"k2"),
                check_then_put(b"k2", ExpectedEntry::Absent, b"k1"),
            ],
        )
        .await;
        assert_eq!(committed, 1, "round {round}");
        let landed = store
            .scan_entries(&rows, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap();
        assert_eq!(landed.entries.len(), 1, "round {round}");
    }
}

/// A commit paused with its locks held lets every commit under the same lease
/// through, and holds back the one that takes the lease over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_under_one_lease_run_together_and_a_takeover_waits_for_them() {
    let Some((_, pool)) = fixture().await else {
        return;
    };
    let store = patient_store().await;
    let leases = table(LEASES);
    let revision = store
        .commit_table_batch(&leases, &put_one(HOT, b"owner-1"))
        .await
        .unwrap()
        .last_revision
        .unwrap();
    store
        .commit_table_batch(&table(GUARDED), &put_one(b"paused", b"old"))
        .await
        .unwrap();
    let before = store.get_entry(&leases, &tkey(HOT)).await.unwrap();

    // The paused commit takes its advisory locks, then waits for this row lock.
    let mut row = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM mnesis.state_entries WHERE entry_key = 'paused' FOR UPDATE")
        .execute(&mut *row)
        .await
        .unwrap();
    let paused = guarded_commit(&store, revision, b"paused".to_vec());
    held_shared(&pool, lock_id(LEASES, Some(HOT))).await;

    let peers: Vec<_> = (0_u8..16)
        .map(|peer| guarded_commit(&store, revision, vec![b'p', peer]))
        .collect();
    for peer in peers {
        let committed = timeout(Duration::from_secs(5), peer)
            .await
            .expect("commits that only check the lease must not wait for each other")
            .unwrap()
            .unwrap();
        assert_eq!(committed[0].last_revision, None);
    }
    assert!(!paused.is_finished(), "the first commit must still be open");

    let takeover = {
        let (shared, target) = (Arc::clone(&store), leases.clone());
        tokio::spawn(async move {
            shared
                .commit_table_batch(&target, &put_one(HOT, b"owner-2"))
                .await
        })
    };
    advisory_waiters(&pool, 1).await;
    assert_eq!(store.get_entry(&leases, &tkey(HOT)).await.unwrap(), before);
    let row_locker: String =
        sqlx::query_scalar("SELECT xmax::text FROM mnesis.state_entries WHERE entry_key = $1")
            .bind(HOT)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row_locker, "0", "checking the lease must not mark its row");

    row.rollback().await.unwrap();
    paused.await.unwrap().unwrap();
    let taken = takeover.await.unwrap().unwrap().last_revision.unwrap();
    assert!(taken > revision);

    let stale = guarded_commit(&store, revision, b"stale".to_vec())
        .await
        .unwrap();
    assert!(
        matches!(
            &stale,
            Err(TableBatchesError::TableRejected {
                rejection: TableRejection::Conflict {
                    first: KeyConflict { actual: Some(found), .. },
                    ..
                },
                ..
            }) if *found == taken
        ),
        "a commit under the old lease must fail: {stale:?}"
    );
}

/// A commit that waited for its locks must not judge a lease by an old clock.
#[tokio::test]
async fn the_server_clock_is_read_after_the_last_lock() {
    const TTL_MS: u64 = 60_000;
    let Some((_, pool)) = fixture().await else {
        return;
    };
    let store = patient_store().await;
    let leases = table(LEASES);
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_id(LEASES, Some(HOT)))
        .execute(&mut *holder)
        .await
        .unwrap();
    let waiting = {
        let (shared, target) = (Arc::clone(&store), leases.clone());
        tokio::spawn(async move {
            let mut lease = TableBatch::builder();
            let ttl = EntryExpiry::AfterMs(NonZeroU64::new(TTL_MS).unwrap());
            lease.put_expiring(tkey(HOT), Bytes::new(), ttl);
            shared
                .commit_table_batch(&target, &lease.build().unwrap())
                .await
        })
    };
    advisory_waiters(&pool, 1).await;
    sleep(Duration::from_millis(100)).await;
    let released_at: i64 =
        sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(&mut *holder)
            .await
            .unwrap();
    holder.rollback().await.unwrap();
    waiting.await.unwrap().unwrap();

    let row = store.get_entry(&leases, &tkey(HOT)).await.unwrap().unwrap();
    let committed_at = row.expires_at.unwrap().as_raw() - TTL_MS;
    assert!(
        committed_at >= u64::try_from(released_at).unwrap(),
        "the clock read {committed_at}, before the lock was released at {released_at}"
    );
}
