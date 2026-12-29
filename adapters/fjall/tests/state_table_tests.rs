//! Fjall-specific adversarial, persistence, configuration, and boundary tests
//! for `StateTableStore`, `AtomicProjectionStore`, and `AllWatermarkStore`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "adversarial integration test assertions"
)]

use bytes::Bytes;
use core::num::{NonZeroU32, NonZeroU64};
use fjall::config::{BlockSizePolicy, BloomConstructionPolicy, FilterPolicy, FilterPolicyEntry};
use fjall::{KeyspaceCreateOptions, SingleWriterTxDatabase};
use mnesis::Version;
use mnesis_fjall::{AllIndex, Durability, FjallError, FjallStore, GlobalSeq, StateTableMemory};
use mnesis_store::checkpoint::{
    CheckpointHydrated, CheckpointMode, CheckpointStore, CheckpointWrite,
};
use mnesis_store::envelope::pending_envelope;
use mnesis_store::store::{AllWatermarkStore, RawEventStore, Store};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ClockSource, CommittedBatch, EntryExpiry,
    ExpectedEntry, ExpiredCursor, ExpiryTick, KeyConflict, MAX_TABLE_ID_LEN, MAX_TABLE_KEY_LEN,
    ManualClock, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch, TableBatchesError,
    TableError, TableIdError, TableKey, TableRange, TableRejection,
};
use mnesis_store::{PendingBatch, StreamKey};
use std::path::Path;
use std::sync::Arc;

const SCHEMA_1: NonZeroU32 = NonZeroU32::MIN;

const fn schema_2() -> NonZeroU32 {
    NonZeroU32::new(2).unwrap()
}

fn sk(bytes: &[u8]) -> StreamKey {
    StreamKey::from_slice(bytes)
}

fn tk(bytes: &[u8]) -> TableKey {
    TableKey::try_from_slice(bytes).unwrap()
}

fn scan_limit(limit: usize) -> ScanLimit {
    ScanLimit::new(limit).unwrap()
}

/// Deterministic incompressible byte stream (xorshift64*) so LZ4 cannot collapse
/// maximum-width table IDs or keys.
fn incompressible_bytes(len: usize, mut seed: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        seed ^= seed >> 12;
        seed ^= seed << 25;
        seed ^= seed >> 27;
        let mixed = seed.wrapping_mul(0x2545_F491_4F6C_DD1D);
        for byte in mixed.to_le_bytes() {
            if out.len() < len {
                out.push(byte);
            }
        }
    }
    out
}

fn put_batch(key: &TableKey, value: &'static [u8], expires_at: Option<u64>) -> TableBatch {
    let mut builder = TableBatch::builder();
    builder.put(
        key.clone(),
        Bytes::from_static(value),
        expires_at.map(ExpiryTick::from_raw),
    );
    builder.build().unwrap()
}

#[tokio::test]
async fn all_index_disabled_supports_tables_and_version_projections_but_rejects_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");
    let store = FjallStore::builder(&db_path)
        .all_index(AllIndex::Disabled)
        .open()
        .unwrap();

    assert!(matches!(
        store.await_readable_head().await,
        Err(FjallError::AllIndexDisabled)
    ));
    let event = pending_envelope(Version::INITIAL)
        .event_type("Created")
        .payload(b"payload".to_vec())
        .build()
        .unwrap();
    store
        .append(&sk(b"stream-1"), None, PendingBatch::of(&event))
        .await
        .unwrap();
    assert!(matches!(
        store.await_readable_head().await,
        Err(FjallError::AllIndexDisabled)
    ));

    verify_disabled_index_table_and_projection(&store).await;
    store.close().await.unwrap();

    let reopened = FjallStore::builder(&db_path)
        .all_index(AllIndex::Disabled)
        .open()
        .unwrap();
    assert!(matches!(
        reopened.await_readable_head().await,
        Err(FjallError::AllIndexDisabled)
    ));
    let entry = reopened
        .get_entry(&sk(b"ops"), &tk(b"rebuilt-key"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.value, Bytes::from_static(b"rebuilt-val"));
    let hydrated = <FjallStore as CheckpointStore<Vec<u8>, Version>>::hydrate_checkpoint(
        &reopened,
        &sk(b"proj-v"),
        schema_2(),
    )
    .await
    .unwrap();
    assert!(matches!(
        hydrated,
        CheckpointHydrated::Found {
            position,
            ref state,
            ..
        } if position == Version::new(2).unwrap() && state == b"v2-state"
    ));
    reopened.close().await.unwrap();
}

async fn verify_disabled_index_table_and_projection(store: &FjallStore) {
    let table = sk(b"ops");
    let ckpt = sk(b"proj-v");
    let seeded = store
        .commit_table_batch(&table, &put_batch(&tk(b"stale-key"), b"v1", Some(10)))
        .await
        .unwrap();
    assert!(seeded.last_revision.is_some());

    let state_v1 = b"v1-state".to_vec();
    let rev1 = store
        .commit_checkpoint_with_tables(
            &ckpt,
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: Version::INITIAL,
                state: &state_v1,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: &table,
                batch: &put_batch(&tk(b"live-key"), b"live", None),
            }],
        )
        .await
        .unwrap();

    let state_v2 = b"v2-state".to_vec();
    let mut rebuild_batch = TableBatch::builder();
    rebuild_batch
        .expect(tk(b"stale-key"), ExpectedEntry::Absent)
        .put(tk(b"rebuilt-key"), Bytes::from_static(b"rebuilt-val"), None);
    let built = rebuild_batch.build().unwrap();
    let rev2 = store
        .commit_checkpoint_with_tables(
            &ckpt,
            CheckpointWrite {
                expected: Some(rev1),
                schema_version: schema_2(),
                position: Version::new(2).unwrap(),
                state: &state_v2,
                mode: CheckpointMode::Rebuild,
            },
            &[&table],
            &[ScopedTableBatch {
                table: &table,
                batch: &built,
            }],
        )
        .await
        .unwrap();
    assert!(rev2 > rev1);
    assert!(
        store
            .get_entry(&table, &tk(b"stale-key"))
            .await
            .unwrap()
            .is_none()
    );
    let expired = store
        .scan_expired_entries(&table, ExpiryTick::from_raw(100), None, ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(expired.entries.len(), 0);
}

#[tokio::test]
async fn cross_reopen_aba_revision_watermark_survives_emptying_all_tables() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");
    let table_a = sk(b"aba-a");
    let table_b = sk(b"aba-b");
    let target_key = tk(b"account-1");

    let store = FjallStore::builder(&db_path).open().unwrap();
    let first = store
        .commit_table_batch(&table_a, &put_batch(&target_key, b"gen-1", Some(25)))
        .await
        .unwrap();
    let second = store
        .commit_table_batch(&table_b, &put_batch(&tk(b"other"), b"aux", None))
        .await
        .unwrap();
    let rev1 = first.last_revision.unwrap();
    let rev_b = second.last_revision.unwrap();
    assert!(rev_b > rev1);
    store.close().await.unwrap();

    let reopened_1 = FjallStore::builder(&db_path).open().unwrap();
    let mut clear = TableBatch::builder();
    clear.delete_range(TableRange::all());
    let clear_batch = clear.build().unwrap();
    assert_eq!(
        reopened_1
            .commit_table_batch(&table_a, &clear_batch)
            .await
            .unwrap()
            .deleted_entries,
        1
    );
    assert_eq!(
        reopened_1
            .commit_table_batch(&table_b, &clear_batch)
            .await
            .unwrap()
            .deleted_entries,
        1
    );
    reopened_1.close().await.unwrap();

    verify_aba_after_empty_reopen(&db_path, &table_a, &target_key, rev1, rev_b).await;
}

async fn verify_aba_after_empty_reopen(
    db_path: &Path,
    table: &StreamKey,
    target_key: &TableKey,
    rev1: NonZeroU64,
    rev_b: NonZeroU64,
) {
    let reopened_2 = FjallStore::builder(db_path).open().unwrap();
    let mut stale_cas = TableBatch::builder();
    stale_cas
        .expect(target_key.clone(), ExpectedEntry::Revision(rev1))
        .put(target_key.clone(), Bytes::from_static(b"bad"), None);
    assert!(matches!(
        reopened_2
            .commit_table_batch(table, &stale_cas.build().unwrap())
            .await,
        Err(TableError::Rejected(TableRejection::Conflict {
            first: KeyConflict { actual: None, .. },
            ..
        }))
    ));

    let recreated = reopened_2
        .commit_table_batch(table, &put_batch(target_key, b"gen-2", None))
        .await
        .unwrap();
    let rev2 = recreated.last_revision.unwrap();
    assert!(rev2 > rev_b);
    reopened_2.close().await.unwrap();

    let reopened_3 = FjallStore::builder(db_path).open().unwrap();
    let mut stale_on_live = TableBatch::builder();
    stale_on_live
        .expect(target_key.clone(), ExpectedEntry::Revision(rev1))
        .put(target_key.clone(), Bytes::from_static(b"stale"), None);
    assert!(matches!(
        reopened_3
            .commit_table_batch(table, &stale_on_live.build().unwrap())
            .await,
        Err(TableError::Rejected(TableRejection::Conflict {
            first: KeyConflict { actual: Some(actual), .. },
            ..
        })) if actual == rev2
    ));
    reopened_3.close().await.unwrap();
}

#[tokio::test]
async fn cross_reopen_incompressible_max_keys_durability_modes_and_rebuild_expiry() {
    for policy in [
        Durability::Buffered,
        Durability::SyncData,
        Durability::SyncAll,
    ] {
        run_max_key_durability_and_rebuild_cycle(policy).await;
    }
}

async fn run_max_key_durability_and_rebuild_cycle(policy: Durability) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");

    let primary_id_raw = incompressible_bytes(MAX_TABLE_ID_LEN, 0xA11C_E551_B1E0_0001);
    let mut sibling_id_raw = primary_id_raw.clone();
    sibling_id_raw[MAX_TABLE_ID_LEN - 1] ^= 0x01;
    let primary_table = sk(&primary_id_raw);
    let sibling_table = sk(&sibling_id_raw);

    let seed_zero_key = tk(&incompressible_bytes(
        MAX_TABLE_KEY_LEN,
        0x1111_2222_3333_4444,
    ));
    let mut upper_zero_raw = seed_zero_key.as_bytes().to_vec();
    upper_zero_raw[0] = 0x00;
    let mut lower_zero_raw = upper_zero_raw.clone();
    lower_zero_raw[MAX_TABLE_KEY_LEN - 1] = 0x10;
    upper_zero_raw[MAX_TABLE_KEY_LEN - 1] = 0x20;
    let k0_lo = tk(&lower_zero_raw);
    let k0_hi = tk(&upper_zero_raw);
    let k_max_lo = tk(&{
        let mut raw = incompressible_bytes(MAX_TABLE_KEY_LEN, 0x5555_6666_7777_8888);
        raw[0] = 0xFE;
        raw[MAX_TABLE_KEY_LEN - 1] = 0x01;
        raw
    });
    let k_max_hi = tk(&{
        let mut raw = k_max_lo.as_bytes().to_vec();
        raw[MAX_TABLE_KEY_LEN - 1] = 0x02;
        raw
    });
    let k_immortal = tk(&incompressible_bytes(
        MAX_TABLE_KEY_LEN,
        0x9999_AAAA_BBBB_CCCC,
    ));

    seed_max_key_tables(
        &db_path,
        policy,
        (&primary_table, &sibling_table),
        [&k0_lo, &k0_hi, &k_max_lo, &k_max_hi, &k_immortal],
    )
    .await;

    verify_exact_tick_paging_and_rebuild(
        &db_path,
        policy,
        (&primary_table, &sibling_table),
        [&k0_lo, &k0_hi, &k_max_lo, &k_max_hi, &k_immortal],
    )
    .await;
}

async fn seed_max_key_tables(
    db_path: &Path,
    policy: Durability,
    (table_a, table_b): (&StreamKey, &StreamKey),
    [k0_lo, k0_hi, k_max_lo, k_max_hi, k_immortal]: [&TableKey; 5],
) {
    let store = FjallStore::builder(db_path)
        .durability(policy)
        .open()
        .unwrap();
    assert_eq!(store.durability(), policy);

    let mut batch_a = TableBatch::builder();
    batch_a
        .put(
            k0_lo.clone(),
            Bytes::from_static(b"exp-0-lo"),
            Some(ExpiryTick::from_raw(0)),
        )
        .put(
            k0_hi.clone(),
            Bytes::from_static(b"exp-0-hi"),
            Some(ExpiryTick::from_raw(0)),
        )
        .put(
            k_max_lo.clone(),
            Bytes::from_static(b"exp-max-lo"),
            Some(ExpiryTick::from_raw(u64::MAX)),
        )
        .put(
            k_max_hi.clone(),
            Bytes::from_static(b"exp-max-hi"),
            Some(ExpiryTick::from_raw(u64::MAX)),
        )
        .put(k_immortal.clone(), Bytes::from_static(b"forever"), None);
    store
        .commit_table_batch(table_a, &batch_a.build().unwrap())
        .await
        .unwrap();

    let state = b"ckpt-v1".to_vec();
    store
        .commit_checkpoint_with_tables(
            &sk(b"max-ckpt"),
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: GlobalSeq::INITIAL,
                state: &state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: table_b,
                batch: &put_batch(k_immortal, b"sibling-survives", Some(42)),
            }],
        )
        .await
        .unwrap();

    if policy == Durability::Buffered {
        store.flush().await.unwrap();
    }
    store.close().await.unwrap();
}

async fn verify_exact_tick_paging_and_rebuild(
    db_path: &Path,
    policy: Durability,
    (table_a, table_b): (&StreamKey, &StreamKey),
    [k0_lo, k0_hi, k_max_lo, k_max_hi, k_immortal]: [&TableKey; 5],
) {
    let store = FjallStore::builder(db_path)
        .durability(policy)
        .open()
        .unwrap();

    // Paging at exact `as_of == cursor.expires_at` (`0` and `u64::MAX`) exercises
    // tie-broken continuation when `cursor.expires_at == as_of`.
    let p1 = store
        .scan_expired_entries(table_a, ExpiryTick::from_raw(0), None, scan_limit(1))
        .await
        .unwrap();
    assert_eq!(p1.entries.len(), 1);
    assert_eq!(&p1.entries[0].key, k0_lo);
    let p2 = store
        .scan_expired_entries(
            table_a,
            ExpiryTick::from_raw(0),
            p1.next_after.as_ref(),
            scan_limit(1),
        )
        .await
        .unwrap();
    assert_eq!(p2.entries.len(), 1);
    assert_eq!(&p2.entries[0].key, k0_hi);

    let max_cursor = ExpiredCursor {
        expires_at: ExpiryTick::from_raw(u64::MAX),
        key: k_max_lo.clone(),
    };
    let p_max = store
        .scan_expired_entries(
            table_a,
            ExpiryTick::from_raw(u64::MAX),
            Some(&max_cursor),
            scan_limit(2),
        )
        .await
        .unwrap();
    assert_eq!(p_max.entries.len(), 1);
    assert_eq!(&p_max.entries[0].key, k_max_hi);
    assert!(p_max.next_after.is_none());

    rebuild_and_verify_reopen(store, db_path, (table_a, table_b), k_immortal).await;
}

async fn rebuild_and_verify_reopen(
    store: FjallStore,
    db_path: &Path,
    (table_a, table_b): (&StreamKey, &StreamKey),
    k_immortal: &TableKey,
) {
    let ckpt_id = sk(b"max-ckpt");
    let CheckpointHydrated::Stale { revision, .. } = <FjallStore as CheckpointStore<
        Vec<u8>,
        GlobalSeq,
    >>::hydrate_checkpoint(
        &store, &ckpt_id, schema_2()
    )
    .await
    .unwrap() else {
        panic!("expected stale checkpoint under schema 2");
    };

    let rebuilt_state = b"ckpt-v2".to_vec();
    store
        .commit_checkpoint_with_tables(
            &ckpt_id,
            CheckpointWrite {
                expected: Some(revision),
                schema_version: schema_2(),
                position: GlobalSeq::new(5).unwrap(),
                state: &rebuilt_state,
                mode: CheckpointMode::Rebuild,
            },
            &[table_a],
            &[ScopedTableBatch {
                table: table_a,
                batch: &put_batch(&tk(b"fresh"), b"rebuilt", Some(99)),
            }],
        )
        .await
        .unwrap();
    store.flush().await.unwrap();
    store.close().await.unwrap();

    let reopened = FjallStore::builder(db_path).open().unwrap();
    let scanned_a = reopened
        .scan_entries(table_a, &TableRange::all(), ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(scanned_a.entries.len(), 1);
    assert_eq!(scanned_a.entries[0].key, tk(b"fresh"));
    let expired_a = reopened
        .scan_expired_entries(
            table_a,
            ExpiryTick::from_raw(u64::MAX),
            None,
            ScanLimit::MAX,
        )
        .await
        .unwrap();
    assert_eq!(expired_a.entries.len(), 1);
    assert_eq!(expired_a.entries[0].key, tk(b"fresh"));

    let sibling = reopened
        .get_entry(table_b, k_immortal)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sibling.value, Bytes::from_static(b"sibling-survives"));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn projection_key_limits_forwarding_wrappers_and_outstanding_handle_guard() {
    let dir = tempfile::tempdir().unwrap();
    let store = FjallStore::builder(dir.path().join("db")).open().unwrap();
    let state = b"ok".to_vec();

    for bad_ckpt in [sk(b""), sk(&vec![b'x'; 65_536])] {
        let res = store
            .commit_checkpoint_with_tables(
                &bad_ckpt,
                CheckpointWrite {
                    expected: None,
                    schema_version: SCHEMA_1,
                    position: GlobalSeq::INITIAL,
                    state: &state,
                    mode: CheckpointMode::Advance,
                },
                &[],
                &[],
            )
            .await;
        assert!(matches!(
            res,
            Err(AtomicCheckpointError::Tables(TableBatchesError::Store(
                FjallError::InvalidKey { .. }
            )))
        ));
    }

    let overlong_table = sk(&vec![b't'; MAX_TABLE_ID_LEN + 1]);
    let bad_clear = store
        .commit_checkpoint_with_tables(
            &sk(b"valid-ckpt"),
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: Version::INITIAL,
                state: &state,
                mode: CheckpointMode::Rebuild,
            },
            &[&overlong_table],
            &[],
        )
        .await;
    assert!(matches!(
        bad_clear,
        Err(AtomicCheckpointError::Tables(
            TableBatchesError::TableRejected {
                rejection: TableRejection::InvalidTableId(TableIdError::TooLong { .. }),
                ..
            }
        ))
    ));

    verify_forwarding_and_outstanding_handles(store).await;
}

async fn verify_forwarding_and_outstanding_handles(store: FjallStore) {
    let clone = store.clone();
    assert!(matches!(
        store.close().await,
        Err(FjallError::OutstandingHandles { count: 2 })
    ));

    // The remaining handle continues to work across `&S`, `Arc<S>`, and `Store<S>`.
    let table = sk(b"forwarded");
    <&FjallStore as StateTableStore>::commit_table_batch(
        &&clone,
        &table,
        &put_batch(&tk(b"k1"), b"v1", None),
    )
    .await
    .unwrap();
    let arc_store = Arc::new(clone);
    assert_eq!(
        arc_store
            .get_entry(&table, &tk(b"k1"))
            .await
            .unwrap()
            .unwrap()
            .value,
        Bytes::from_static(b"v1")
    );
    assert_eq!(arc_store.await_readable_head().await.unwrap(), None);

    let inner = Arc::try_unwrap(arc_store).ok().unwrap();
    let facade = Store::new(inner.clone());
    let state = b"via-facade".to_vec();
    facade
        .commit_checkpoint_with_tables(
            &sk(b"facade-ckpt"),
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: Version::INITIAL,
                state: &state,
                mode: CheckpointMode::Advance,
            },
            &[],
            &[ScopedTableBatch {
                table: &table,
                batch: &put_batch(&tk(b"k2"), b"v2", None),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        facade
            .scan_entries(&table, &TableRange::all(), ScanLimit::MAX)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
    drop(facade);
    inner.close().await.unwrap();
}

fn regular_files_stats(root: &Path) -> (usize, u64) {
    let Ok(read_dir) = std::fs::read_dir(root) else {
        return (0, 0);
    };
    let mut files = 0_usize;
    let mut bytes = 0_u64;
    for item in read_dir {
        let entry = item.unwrap();
        let meta = entry.metadata().unwrap();
        if meta.is_dir() {
            let (child_files, child_bytes) = regular_files_stats(&entry.path());
            files += child_files;
            bytes += child_bytes;
        } else {
            files += 1;
            bytes += meta.len();
        }
    }
    (files, bytes)
}

/// Count real `SSTable` files and total bytes under `<db>/keyspaces/<id>/tables/`
/// across non-`_meta` (`id != "0"`) user keyspaces, excluding keyspace `version`
/// marker files so an unflushed memtable cannot pass vacuously.
fn user_sstable_stats(keyspaces_root: &Path) -> (usize, u64) {
    let Ok(read_dir) = std::fs::read_dir(keyspaces_root) else {
        return (0, 0);
    };
    let mut files = 0_usize;
    let mut bytes = 0_u64;
    for item in read_dir {
        let entry = item.unwrap();
        if entry.file_name() == "0" || !entry.metadata().unwrap().is_dir() {
            continue;
        }
        let (ks_files, ks_bytes) = regular_files_stats(&entry.path().join("tables"));
        files += ks_files;
        bytes += ks_bytes;
    }
    (files, bytes)
}

async fn wait_for_user_sstable_flush(keyspaces_root: &Path) -> (usize, u64) {
    for _ in 0..200 {
        let stats = user_sstable_stats(keyspaces_root);
        if stats.0 >= 1 {
            return stats;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    user_sstable_stats(keyspaces_root)
}

#[tokio::test]
async fn state_entries_and_checkpoints_compress_l0_sstables_with_lz4() {
    const CHUNK_BYTES: usize = 14 * 1024 * 1024;
    const CHUNKS: u8 = 5;
    const MAX_COMPRESSED_SSTABLE_BYTES: u64 = 8 * 1024 * 1024;

    // 5 * 14 MiB = 70 MiB > Fjall's 64 MiB default memtable ceiling, forcing at
    // least one L0 SSTable flush under `keyspaces/<id>/tables/`. Under
    // `table_defaults()` (all-levels LZ4), the L0 SSTables stay well under 8 MiB;
    // under `KeyspaceCreateOptions::default()` (`[None, None, Lz4]`), L0 is
    // uncompressed (> 56 MiB on disk).
    let table_dir = tempfile::tempdir().unwrap();
    let table_db = table_dir.path().join("db");
    let store = FjallStore::builder(&table_db)
        .durability(Durability::Buffered)
        .open()
        .unwrap();
    let compressible = Bytes::from(vec![b'Z'; CHUNK_BYTES]);
    for idx in 0..CHUNKS {
        let mut batch = TableBatch::builder();
        batch.put(tk(&[b'r', idx]), compressible.clone(), None);
        store
            .commit_table_batch(&sk(b"lz4-table"), &batch.build().unwrap())
            .await
            .unwrap();
    }
    let _ = wait_for_user_sstable_flush(&table_db.join("keyspaces")).await;
    store.close().await.unwrap();
    let (table_sst_files, table_sst_bytes) = user_sstable_stats(&table_db.join("keyspaces"));
    assert!(
        table_sst_files >= 1,
        "expected >= 1 flushed user L0 SSTable file for state_entries, got {table_sst_files}"
    );
    assert!(
        table_sst_bytes > 0 && table_sst_bytes < MAX_COMPRESSED_SSTABLE_BYTES,
        "expected compressed L0 SSTable in (0, {MAX_COMPRESSED_SSTABLE_BYTES}), got {table_sst_bytes} across {table_sst_files} files"
    );

    // Repeat for `projection_defaults()` (`checkpoints_global`).
    let proj_dir = tempfile::tempdir().unwrap();
    let proj_db = proj_dir.path().join("db");
    let proj_store = FjallStore::builder(&proj_db)
        .durability(Durability::Buffered)
        .open()
        .unwrap();
    let state_blob = vec![b'Z'; CHUNK_BYTES];
    for idx in 0..CHUNKS {
        <FjallStore as CheckpointStore<Vec<u8>, GlobalSeq>>::commit_checkpoint(
            &proj_store,
            &sk(&[b'p', idx]),
            CheckpointWrite {
                expected: None,
                schema_version: SCHEMA_1,
                position: GlobalSeq::INITIAL,
                state: &state_blob,
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .unwrap();
    }
    let _ = wait_for_user_sstable_flush(&proj_db.join("keyspaces")).await;
    proj_store.close().await.unwrap();
    let (proj_sst_files, proj_sst_bytes) = user_sstable_stats(&proj_db.join("keyspaces"));
    assert!(
        proj_sst_files >= 1,
        "expected >= 1 flushed user L0 SSTable file for checkpoints_global, got {proj_sst_files}"
    );
    assert!(
        proj_sst_bytes > 0 && proj_sst_bytes < MAX_COMPRESSED_SSTABLE_BYTES,
        "expected compressed checkpoint L0 SSTable in (0, {MAX_COMPRESSED_SSTABLE_BYTES}), got {proj_sst_bytes} across {proj_sst_files} files"
    );
}

#[tokio::test]
async fn state_expiry_flushes_at_4mib_memtable_and_sweeps_cleanly_across_reopen() {
    // Write 8,192 expiring rows with 512-byte incompressible keys and 1-byte values:
    // ~4.4 MiB of keys in `state_expiry` (> 4 MiB `expiry_index_defaults` memtable,
    // well below `state_entries`'s 64 MiB default memtable), forcing L0 flush &
    // compact leveled compaction on `state_expiry` while `state_entries` stays in
    // its memtable until `close()`.
    const BATCHES: u16 = 128;
    const ROWS_PER_BATCH: u16 = 64;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");
    let table = sk(b"ttl-churn");
    let store = FjallStore::builder(&db_path)
        .durability(Durability::Buffered)
        .open()
        .unwrap();

    for batch_idx in 0..BATCHES {
        let mut batch = TableBatch::builder();
        for row_idx in 0..ROWS_PER_BATCH {
            let ordinal = u64::from(batch_idx) * u64::from(ROWS_PER_BATCH) + u64::from(row_idx);
            let key = tk(&incompressible_bytes(512, 0xCAFE_0000_0000_0000 ^ ordinal));
            let tick = if ordinal < 8_100 { 10 } else { 500 };
            batch.put(
                key,
                Bytes::from_static(b"x"),
                Some(ExpiryTick::from_raw(tick)),
            );
        }
        store
            .commit_table_batch(&table, &batch.build().unwrap())
            .await
            .unwrap();
        if batch_idx == 55 {
            // 3,584 rows × ~536 B ≈ 1.92 MiB in `state_expiry`: above 1 MiB,
            // strictly below the 4 MiB `expiry_index_defaults` memtable ceiling.
            tokio::time::sleep(std::time::Duration::from_millis(75)).await;
            assert_eq!(
                user_sstable_stats(&db_path.join("keyspaces")),
                (0, 0),
                "expected no flushed SSTable at ~1.9 MiB before reaching 4 MiB memtable"
            );
        }
    }

    let (flushed_files, flushed_bytes) =
        wait_for_user_sstable_flush(&db_path.join("keyspaces")).await;
    assert!(
        flushed_files >= 1 && flushed_bytes > 0,
        "expected `state_expiry` 4 MiB memtable to flush >= 1 SSTable before 64 MiB, got files={flushed_files}, bytes={flushed_bytes}"
    );

    sweep_expired_and_verify_survivors(store, &db_path, &table).await;
}

async fn sweep_expired_and_verify_survivors(store: FjallStore, db_path: &Path, table: &StreamKey) {
    let mut swept = 0_usize;
    loop {
        let page = store
            .scan_expired_entries(table, ExpiryTick::from_raw(100), None, scan_limit(256))
            .await
            .unwrap();
        if page.entries.is_empty() {
            break;
        }
        let mut del = TableBatch::builder();
        for item in &page.entries {
            del.expect(item.key.clone(), ExpectedEntry::Revision(item.revision))
                .delete(item.key.clone());
        }
        swept += page.entries.len();
        store
            .commit_table_batch(table, &del.build().unwrap())
            .await
            .unwrap();
    }
    assert_eq!(swept, 8_100);
    store.flush().await.unwrap();
    store.close().await.unwrap();

    let reopened = FjallStore::builder(db_path).open().unwrap();
    let remaining_expired = reopened
        .scan_expired_entries(table, ExpiryTick::from_raw(100), None, ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(remaining_expired.entries.len(), 0);

    let survivors = reopened
        .scan_expired_entries(table, ExpiryTick::from_raw(600), None, ScanLimit::MAX)
        .await
        .unwrap();
    assert_eq!(survivors.entries.len(), 92);
    reopened.close().await.unwrap();
}

/// The `state_expiry` options written before the keyspace had its own tuning.
fn legacy_expiry_options() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default()
        .data_block_size_policy(BlockSizePolicy::all(4_096))
        .filter_policy(FilterPolicy::all(FilterPolicyEntry::Bloom(
            BloomConstructionPolicy::BitsPerKey(15.0),
        )))
        .expect_point_read_hits(true)
}

/// Open the closed database directly, flush `state_expiry` to an `SSTable` in its
/// persisted format, and return its persisted block and filter policies.
fn flush_and_inspect_expiry(db_path: &Path) -> (BlockSizePolicy, FilterPolicy) {
    let db = SingleWriterTxDatabase::builder(db_path).open().unwrap();
    assert!(db.keyspace_exists("state_expiry"));
    let expiry = db
        .keyspace("state_expiry", KeyspaceCreateOptions::default)
        .unwrap();
    expiry.inner().rotate_memtable_and_wait().unwrap();
    assert!(expiry.inner().table_count() >= 1);
    let config = &expiry.inner().config;
    (
        config.data_block_size_policy.clone(),
        config.filter_policy.clone(),
    )
}

async fn expired_values(store: &FjallStore, table: &StreamKey, now: u64) -> Vec<Bytes> {
    store
        .scan_expired_entries(table, ExpiryTick::from_raw(now), None, ScanLimit::MAX)
        .await
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| entry.value)
        .collect()
}

async fn legacy_expiry_round_trip(mode: AllIndex) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");
    let table = sk(b"legacy-ttl");
    {
        let db = SingleWriterTxDatabase::builder(&db_path).open().unwrap();
        db.keyspace("state_expiry", legacy_expiry_options).unwrap();
    }
    let open = || {
        FjallStore::builder(&db_path)
            .all_index(mode)
            .open()
            .unwrap()
    };
    let legacy = (
        legacy_expiry_options().data_block_size_policy,
        legacy_expiry_options().filter_policy,
    );

    let store = open();
    for (key, value, tick) in [
        (b"old-a".as_slice(), b"a".as_slice(), 10),
        (b"old-b", b"b", 20),
        (b"old-live", b"live", 500),
    ] {
        store
            .commit_table_batch(&table, &put_batch(&tk(key), value, Some(tick)))
            .await
            .unwrap();
    }
    store.close().await.unwrap();
    assert_eq!(flush_and_inspect_expiry(&db_path), legacy);

    // Sweep rows held in legacy-format tables, then write new expiring rows.
    let reopened = open();
    assert_eq!(expired_values(&reopened, &table, 100).await, ["a", "b"]);
    let mut sweep = TableBatch::builder();
    sweep.delete(tk(b"old-a")).delete(tk(b"old-b"));
    reopened
        .commit_table_batch(&table, &sweep.build().unwrap())
        .await
        .unwrap();
    assert_eq!(
        expired_values(&reopened, &table, 100).await,
        Vec::<Bytes>::new()
    );
    reopened
        .commit_table_batch(&table, &put_batch(&tk(b"new-c"), b"c", Some(30)))
        .await
        .unwrap();
    reopened.close().await.unwrap();
    assert_eq!(flush_and_inspect_expiry(&db_path), legacy);

    let verified = open();
    assert_eq!(expired_values(&verified, &table, 100).await, ["c"]);
    assert_eq!(expired_values(&verified, &table, 600).await, ["c", "live"]);
    verified.close().await.unwrap();
}

#[tokio::test]
async fn legacy_state_expiry_keyspace_reopens_sweeps_and_keeps_its_persisted_options() {
    for mode in [AllIndex::Denormalized, AllIndex::Disabled] {
        legacy_expiry_round_trip(mode).await;
    }
}

#[tokio::test]
async fn new_state_expiry_keyspace_persists_range_scan_options() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");
    let store = FjallStore::builder(&db_path).open().unwrap();
    store
        .commit_table_batch(&sk(b"fresh"), &put_batch(&tk(b"k"), b"v", Some(1)))
        .await
        .unwrap();
    store.close().await.unwrap();
    assert_eq!(
        flush_and_inspect_expiry(&db_path),
        (BlockSizePolicy::all(8_192), FilterPolicy::disabled())
    );
    let db = SingleWriterTxDatabase::builder(&db_path).open().unwrap();
    let expiry = db
        .keyspace("state_expiry", KeyspaceCreateOptions::default)
        .unwrap();
    let strategy = &expiry.inner().config.compaction_strategy;
    assert_eq!(strategy.get_name(), "LeveledCompaction");
    let kv: std::collections::BTreeMap<Vec<u8>, Vec<u8>> = strategy
        .get_config()
        .into_iter()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect();
    assert_eq!(
        kv.get(b"leveled_l0_threshold".as_slice())
            .map(Vec::as_slice),
        Some([2_u8].as_slice())
    );
    assert_eq!(
        kv.get(b"leveled_target_size".as_slice()).map(Vec::as_slice),
        Some((2_u64 * 1_024 * 1_024).to_le_bytes().as_slice())
    );
}

/// Write 12 MiB of incompressible rows and return the flushed `SSTable` count.
/// 12 MiB is above `compact`'s 8 MiB row memtable and below `standard`'s 64 MiB.
async fn sstables_after_12_mib(memory: StateTableMemory) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");
    let store = FjallStore::builder(&db_path)
        .state_table_memory(memory)
        .durability(Durability::Buffered)
        .open()
        .unwrap();
    for ordinal in 0..12_u64 {
        let value = incompressible_bytes(1_024 * 1_024, 0xBEEF_0000_0000_0000 ^ ordinal);
        let mut row = TableBatch::builder();
        row.put(tk(&ordinal.to_be_bytes()), Bytes::from(value), None);
        store
            .commit_table_batch(&sk(b"rows"), &row.build().unwrap())
            .await
            .unwrap();
    }
    let (files, _) = wait_for_user_sstable_flush(&db_path.join("keyspaces")).await;
    store.close().await.unwrap();
    files
}

#[tokio::test]
async fn memory_preset_sets_the_row_memtable_of_a_new_database() {
    assert_eq!(sstables_after_12_mib(StateTableMemory::standard()).await, 0);
    assert!(sstables_after_12_mib(StateTableMemory::compact()).await >= 1);
}

#[tokio::test]
async fn existing_database_reopens_under_every_memory_preset() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("db");
    let table = sk(b"kept");
    let created = FjallStore::builder(&db_path)
        .state_table_memory(StateTableMemory::churn())
        .open()
        .unwrap();
    created
        .commit_table_batch(&table, &put_batch(&tk(b"k"), b"v", Some(1)))
        .await
        .unwrap();
    created.close().await.unwrap();
    for memory in [
        StateTableMemory::standard(),
        StateTableMemory::compact(),
        StateTableMemory::churn(),
    ] {
        let reopened = FjallStore::builder(&db_path)
            .state_table_memory(memory)
            .open()
            .unwrap();
        assert_eq!(
            expired_values(&reopened, &table, 1).await,
            [Bytes::from_static(b"v")]
        );
        reopened.close().await.unwrap();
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

async fn lease(store: &FjallStore, table: &StreamKey, key: &TableKey) -> (NonZeroU64, Option<u64>) {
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

/// The keyspace options come after the clock, so they must carry it along.
fn on(path: &Path, clock: &Arc<ManualClock>) -> FjallStore {
    FjallStore::builder(path)
        .with_clock(Arc::<ManualClock>::clone(clock))
        .streams_config(|options| options)
        .events_config(|options| options)
        .open()
        .unwrap()
}

#[tokio::test]
async fn a_lease_follows_the_injected_clock_on_every_commit_path_and_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(1_000));
    let store = on(dir.path(), &clock);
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

    store.close().await.unwrap();
    let reopened = on(dir.path(), &clock);
    clock.set_ms(1_199);
    let still_held = reopened.commit_table_batch(&table, &claim(&key, 5)).await;
    assert!(is_live_lease(&still_held, third), "{still_held:?}");
    clock.set_ms(1_200);
    reopened
        .commit_table_batch(&table, &claim(&key, 5))
        .await
        .unwrap();
    let (fourth, taken) = lease(&reopened, &table, &key).await;
    assert!(fourth > third);
    assert_eq!(taken, Some(1_205));
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn a_lease_beyond_the_last_tick_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(ManualClock::new(u64::MAX - 1));
    let store = on(dir.path(), &clock);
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
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(CountingClock(ManualClock::new(0)));
    let store = FjallStore::builder(dir.path())
        .with_clock(Arc::<CountingClock>::clone(&clock))
        .open()
        .unwrap();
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
