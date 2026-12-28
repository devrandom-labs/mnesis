//! Real journal syscall failures in isolated children. This tests EIO handling,
//! not loss of the OS page cache or a storage device's power-loss behavior.
#![cfg(all(
    any(target_os = "linux", target_os = "macos"),
    feature = "import",
    feature = "snapshot",
    feature = "projection"
))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "fault-injection test assertions"
)]

use mnesis_store::checkpoint::{CheckpointError, CheckpointMode, CheckpointStore, CheckpointWrite};
#[path = "support/checkpoint.rs"]
mod checkpoint;
use futures::{FutureExt, TryStreamExt};
use mnesis::Version;
use mnesis_fjall::{Durability, FjallError, FjallStore, GlobalSeq};
use mnesis_store::envelope::pending_envelope;
use mnesis_store::error::AppendError;
use mnesis_store::import::{AtomicAppend, AtomicAppendError, PlannedAppend};
use mnesis_store::inbox::{
    AuthorityChange, CommandInbox, CommandKey, CommandLookup, CommandOutcome, CommandReceipt,
    CommandWrite, Recording,
};
use mnesis_store::state::SnapshotStore;
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ExpiryTick, ScanLimit, ScopedTableBatch,
    StateTableStore, TableBatch, TableBatchesError, TableError, TableKey,
};
use mnesis_store::wake::{WakeRegistration, WakeSource};
use mnesis_store::{Payload, PendingEnvelope, SchemaVersion};
use mnesis_store::{PendingBatch, RawEventStore, StreamKey};
use std::io::Write;
use std::num::NonZeroU32;
use std::path::Path;
use std::process::Command;

mod support;

const PATH_ENV: &str = "MNESIS_FAULT_DB";
const KEY: CommandKey = CommandKey {
    id: [7; 32],
    fingerprint: [8; 32],
};
const MARKER: &str = "MNESIS_FAULT_ASSERTIONS_PASSED";

#[test]
fn journal_write_and_sync_failures_are_reported_without_partial_transactions() {
    if let Ok(path) = std::env::var(PATH_ENV) {
        futures::executor::block_on(fault_child(Path::new(&path)));
        return;
    }
    let library_dir = tempfile::tempdir().unwrap();
    let library = compile_injector(library_dir.path());
    for operation in ["write", "sync"] {
        for action in [
            "append",
            "atomic",
            "command",
            "snapshot",
            "projection",
            "table",
            "table-projection",
            "tables",
            "flush",
        ] {
            for policy in ["all", "data"] {
                if action == "flush" && operation == "write" {
                    continue;
                }
                let dir = tempfile::tempdir().unwrap();
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .args([
                        "--exact",
                        "journal_write_and_sync_failures_are_reported_without_partial_transactions",
                        "--nocapture",
                    ])
                    .env(PATH_ENV, dir.path())
                    .env("MNESIS_FAULT_MARKER", dir.path().join("armed"))
                    .env("MNESIS_FAULT_OPERATION", operation)
                    .env("MNESIS_FAULT_ACTION", action)
                    .env("MNESIS_FAULT_POLICY", policy);
                #[cfg(target_os = "macos")]
                command.env("DYLD_INSERT_LIBRARIES", &library);
                #[cfg(target_os = "linux")]
                command.env("LD_PRELOAD", &library);
                support::kill_after_marker(&mut command, MARKER);
                futures::executor::block_on(check_recovered(dir.path(), action, operation));
            }
        }
    }
}

fn compile_injector(dir: &Path) -> std::path::PathBuf {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/journal_faults.c");
    let library = dir.join("journal_faults.so");
    let mut command = Command::new("cc");
    command.args(["-Wall", "-Wextra", "-Werror"]);
    #[cfg(target_os = "macos")]
    command.arg("-dynamiclib");
    #[cfg(target_os = "linux")]
    command.args(["-shared", "-fPIC"]);
    command.arg(&source).arg("-o").arg(&library);
    #[cfg(target_os = "linux")]
    command.arg("-ldl");
    assert!(
        command.status().unwrap().success(),
        "compile syscall injector"
    );
    library
}

const fn schema() -> NonZeroU32 {
    NonZeroU32::new(1).unwrap()
}

fn event(version: u64, payload: Vec<u8>) -> mnesis_store::PendingEnvelope {
    pending_envelope(Version::new(version).unwrap())
        .event_type("E")
        .payload(payload)
        .build()
        .unwrap()
}

fn guarded_write(event: &PendingEnvelope) -> CommandWrite<'_> {
    CommandWrite {
        epoch: std::num::NonZeroU64::MIN,
        expected: Some(Version::INITIAL),
        events: Some(PendingBatch::of(event)),
        recording: Recording::Record {
            key: KEY,
            outcome: CommandOutcome {
                schema: SchemaVersion::INITIAL,
                payload: Payload::from_bytes(bytes::Bytes::from_static(b"outcome")).unwrap(),
            },
        },
    }
}

fn tk(bytes: &[u8]) -> TableKey {
    TableKey::try_from_slice(bytes).unwrap()
}

fn fault_table_batch(state: Vec<u8>) -> TableBatch {
    let mut batch = TableBatch::builder();
    batch
        .put(
            tk(b"k_seed"),
            bytes::Bytes::from(state),
            Some(ExpiryTick::from_raw(20)),
        )
        .put(tk(b"k_extra"), bytes::Bytes::from_static(&[42]), None);
    batch.build().unwrap()
}

const SECOND_TABLE: &[u8] = b"t_second";

fn second_table_batch() -> TableBatch {
    let mut batch = TableBatch::builder();
    batch.put(tk(b"k_second"), bytes::Bytes::from_static(&[43]), None);
    batch.build().unwrap()
}

async fn seed_fault_tables(store: &FjallStore, old: &[u8]) {
    let t_fault = StreamKey::from_slice(b"t_fault");
    let mut seed = TableBatch::builder();
    seed.put(
        tk(b"k_seed"),
        bytes::Bytes::copy_from_slice(old),
        Some(ExpiryTick::from_raw(10)),
    );
    let seeded = store
        .commit_table_batch(&t_fault, &seed.build().unwrap())
        .await
        .unwrap();
    assert_eq!(seeded.last_revision, Some(std::num::NonZeroU64::MIN));

    let ckpt_tp = StreamKey::from_slice(b"ckpt_tp");
    let seed_state = old.to_vec();
    let rev = <FjallStore as CheckpointStore<Vec<u8>, GlobalSeq>>::commit_checkpoint(
        store,
        &ckpt_tp,
        CheckpointWrite {
            expected: None,
            schema_version: schema(),
            position: GlobalSeq::INITIAL,
            state: &seed_state,
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    assert_eq!(rev, std::num::NonZeroU64::MIN);
}

async fn claim(store: &FjallStore, id: &StreamKey) {
    let owner = store.transfer_authority(id, None).await.unwrap();
    assert_eq!(owner, AuthorityChange::Advanced(std::num::NonZeroU64::MIN));
}

async fn seed_before_fault(store: &FjallStore, id: &StreamKey, action: &str) {
    store
        .append(id, None, PendingBatch::of(&event(1, vec![7])))
        .await
        .unwrap();
    let old = vec![8];
    <FjallStore as SnapshotStore<Vec<u8>, Version>>::commit(
        store,
        id,
        schema(),
        Version::INITIAL,
        &old,
    )
    .await
    .unwrap();
    <FjallStore as CheckpointStore<Vec<u8>, GlobalSeq>>::commit_checkpoint(
        store,
        id,
        CheckpointWrite {
            expected: None,
            schema_version: schema(),
            position: GlobalSeq::INITIAL,
            state: &old,
            mode: CheckpointMode::Advance,
        },
    )
    .await
    .unwrap();
    seed_fault_tables(store, &old).await;
    if action == "command" {
        claim(store, id).await;
    }
}

async fn assert_live_store_unchanged(store: &FjallStore, id: &StreamKey) {
    // The failed transaction was not published to live readers, even if its
    // complete journal entry can be recovered after a failed sync.
    let rows: Vec<_> = store
        .read_stream(id, Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let t_fault = StreamKey::from_slice(b"t_fault");
    assert_eq!(
        store
            .get_entry(&t_fault, &tk(b"k_seed"))
            .await
            .unwrap()
            .unwrap()
            .value
            .as_ref(),
        &[8]
    );
    assert!(
        store
            .get_entry(&t_fault, &tk(b"k_extra"))
            .await
            .unwrap()
            .is_none()
    );
}

async fn fault_child(path: &Path) {
    let policy = std::env::var("MNESIS_FAULT_POLICY").unwrap();
    let operation = std::env::var("MNESIS_FAULT_OPERATION").unwrap();
    let action = std::env::var("MNESIS_FAULT_ACTION").unwrap();
    let store = FjallStore::builder(path.join("db"))
        .durability(if policy == "all" {
            Durability::SyncAll
        } else {
            Durability::SyncData
        })
        .open()
        .unwrap();
    let id = StreamKey::from_slice(b"a");
    seed_before_fault(&store, &id, &action).await;
    let registration = store.register(None).unwrap();
    let wake = registration.arm();
    // Opening an empty marker arms faults without performing a write syscall.
    std::fs::File::create(path.join("armed")).unwrap();
    let failure = attempt(&store, &id, &action).await.expect_err(&format!(
        "{operation}/{action}/{policy} must hit the injected syscall"
    ));
    assert!(
        matches!(failure, FjallError::Io(fjall::Error::Io(_))),
        "{operation} failure must surface the injected I/O error: {failure:?}"
    );
    // Poisoning is checked before any syscall, so an unpoisoned store would
    // report the still-armed I/O fault here instead.
    let rejected = store
        .flush()
        .await
        .expect_err("a failed journal operation must poison Fjall");
    assert!(
        matches!(rejected, FjallError::Io(fjall::Error::Poisoned)),
        "{operation} failure must poison Fjall: {rejected:?}"
    );
    assert!(
        wake.now_or_never().is_none(),
        "failed writes must not announce success"
    );
    assert_live_store_unchanged(&store, &id).await;
    let mut output = std::io::stdout().lock();
    writeln!(output, "{MARKER}").unwrap();
    output.flush().unwrap();
    drop(output);
    loop {
        std::thread::park();
    }
}

#[allow(
    clippy::result_large_err,
    clippy::panic,
    reason = "adapter error type and diagnostics for unexpected test fixture validation failures"
)]
async fn attempt(store: &FjallStore, id: &StreamKey, action: &str) -> Result<(), FjallError> {
    let state = fault_payload();
    match action {
        "append" => store
            .append(
                id,
                Some(Version::INITIAL),
                PendingBatch::of(&event(2, state)),
            )
            .await
            .map(|_| ())
            .map_err(|error| match error {
                AppendError::Store(source) => source,
                other => panic!("unexpected validation failure: {other:?}"),
            }),
        "command" => store
            .commit_command(id, guarded_write(&event(2, state)))
            .await
            .map(|_| ())
            .map_err(|error| match error {
                AppendError::Store(source) => source,
                other => panic!("unexpected command rejection: {other:?}"),
            }),
        "atomic" => {
            let writes = [
                PlannedAppend {
                    target: id.clone(),
                    expected_version: Some(Version::INITIAL),
                    head: event(2, state.clone()),
                    tail: vec![],
                },
                PlannedAppend {
                    target: StreamKey::from_slice(b"b"),
                    expected_version: None,
                    head: event(1, state),
                    tail: vec![],
                },
            ];
            store
                .atomic_append_many(&writes)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    AtomicAppendError::Store(source) => source,
                    other => panic!("unexpected validation failure: {other:?}"),
                })
        }
        "snapshot" => {
            <FjallStore as SnapshotStore<Vec<u8>, Version>>::commit(
                store,
                id,
                schema(),
                Version::new(2).unwrap(),
                &state,
            )
            .await
        }
        "projection" => <FjallStore as CheckpointStore<Vec<u8>, GlobalSeq>>::commit_checkpoint(
            store,
            id,
            CheckpointWrite {
                expected: Some(std::num::NonZeroU64::MIN),
                schema_version: schema(),
                position: GlobalSeq::new(2).unwrap(),
                state: &state,
                mode: CheckpointMode::Advance,
            },
        )
        .await
        .map(|_| ())
        .map_err(|error| match error {
            CheckpointError::Store(source) => source,
            other => panic!("unexpected checkpoint rejection: {other:?}"),
        }),
        "table" | "table-projection" | "tables" => attempt_table_fault(store, action, state).await,
        "flush" => store.flush().await,
        _ => panic!("unknown fault action"),
    }
}

#[allow(
    clippy::result_large_err,
    clippy::panic,
    reason = "adapter error type and diagnostics for unexpected test fixture validation failures"
)]
async fn attempt_table_fault(
    store: &FjallStore,
    action: &str,
    state: Vec<u8>,
) -> Result<(), FjallError> {
    let t_fault = StreamKey::from_slice(b"t_fault");
    if action == "table" {
        return store
            .commit_table_batch(&t_fault, &fault_table_batch(state))
            .await
            .map(|_| ())
            .map_err(|error| match error {
                TableError::Store(source) => source,
                other => panic!("unexpected table rejection: {other:?}"),
            });
    }
    let batch = fault_table_batch(state.clone());
    if action == "tables" {
        let second = StreamKey::from_slice(SECOND_TABLE);
        return store
            .commit_table_batches(&[
                ScopedTableBatch {
                    table: &t_fault,
                    batch: &batch,
                },
                ScopedTableBatch {
                    table: &second,
                    batch: &second_table_batch(),
                },
            ])
            .await
            .map(|_| ())
            .map_err(|error| match error {
                TableBatchesError::Store(source) => source,
                other => panic!("unexpected table batches rejection: {other:?}"),
            });
    }
    <FjallStore as AtomicProjectionStore<GlobalSeq>>::commit_checkpoint_with_tables(
        store,
        &StreamKey::from_slice(b"ckpt_tp"),
        CheckpointWrite {
            expected: Some(std::num::NonZeroU64::MIN),
            schema_version: schema(),
            position: GlobalSeq::new(2).unwrap(),
            state: &state,
            mode: CheckpointMode::Advance,
        },
        &[],
        &[ScopedTableBatch {
            table: &t_fault,
            batch: &batch,
        }],
    )
    .await
    .map(|_| ())
    .map_err(|error| match error {
        AtomicCheckpointError::Tables(TableBatchesError::Store(source)) => source,
        other => panic!("unexpected atomic projection rejection: {other:?}"),
    })
}

fn fault_payload() -> Vec<u8> {
    // Deterministic incompressible bytes exceed the journal's 8 KiB buffer.
    let mut value = 0x1234_5678_9abc_def0_u64;
    (0..65_536)
        .map(|_| {
            value ^= value << 13;
            value ^= value >> 7;
            value ^= value << 17;
            value.to_le_bytes()[0]
        })
        .collect()
}

async fn check_command_record(store: &FjallStore, id: &StreamKey, event_count: usize) {
    let lookup = store.lookup_command(id, KEY).await.unwrap();
    assert!(
        !matches!(lookup, CommandLookup::FingerprintMismatch),
        "recorded identity changed"
    );
    if let CommandLookup::Recorded(record) = lookup {
        assert_eq!(event_count, 2, "receipt without event");
        assert_eq!(
            record.receipt,
            CommandReceipt {
                version: Version::new(2),
                position: GlobalSeq::new(2)
            }
        );
        assert_eq!(record.outcome.schema, SchemaVersion::INITIAL);
        assert_eq!(record.outcome.payload.as_slice(), b"outcome");
    } else {
        assert_eq!(event_count, 1, "event without command receipt");
    }
}

async fn check_recovered(path: &Path, action: &str, operation: &str) {
    let store = FjallStore::builder(path.join("db")).open().unwrap();
    let id = StreamKey::from_slice(b"a");
    let other = StreamKey::from_slice(b"b");
    let all: Vec<_> = store
        .read_all(None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let rows: Vec<_> = store
        .read_stream(&id, Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let other_rows: Vec<_> = store
        .read_stream(&other, Version::INITIAL)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    check_events(&all, &rows, &other_rows, action, operation);
    if action == "command" {
        check_command_record(&store, &id, rows.len()).await;
    }
    let snapshot = <FjallStore as SnapshotStore<Vec<u8>, Version>>::hydrate(&store, &id, schema())
        .await
        .unwrap()
        .into_found()
        .unwrap();
    let projection = checkpoint::found(
        <FjallStore as CheckpointStore<Vec<u8>, GlobalSeq>>::hydrate_checkpoint(
            &store,
            &id,
            schema(),
        )
        .await
        .unwrap(),
    );
    check_state(
        snapshot.0.as_u64(),
        &snapshot.1,
        action == "snapshot" && operation == "sync",
    );
    assert_eq!(projection.0.get(), projection.1.as_u64());
    check_state(
        projection.1.as_u64(),
        &projection.2,
        action == "projection" && operation == "sync",
    );
    check_table_recovery(&store, action, operation).await;
    let next = store
        .append(
            &id,
            Version::new(u64::try_from(rows.len()).unwrap()),
            PendingBatch::of(&event(u64::try_from(rows.len() + 1).unwrap(), vec![9])),
        )
        .await
        .unwrap();
    assert_eq!(next.as_u64(), u64::try_from(all.len() + 1).unwrap());
}

fn check_events(
    all: &[(GlobalSeq, StreamKey, mnesis_store::PersistedEnvelope)],
    rows: &[mnesis_store::PersistedEnvelope],
    other_rows: &[mnesis_store::PersistedEnvelope],
    action: &str,
    operation: &str,
) {
    let id = StreamKey::from_slice(b"a");
    let other = StreamKey::from_slice(b"b");
    assert_eq!(rows[0].payload(), &[7], "acknowledged event must survive");
    match action {
        "append" | "command" => {
            assert!(rows.len() == 1 || rows.len() == 2);
            assert!(other_rows.is_empty());
        }
        "atomic" => assert!(
            matches!((rows.len(), other_rows.len()), (1, 0) | (2, 1)),
            "recover the entire transaction or none of it"
        ),
        _ => {
            assert_eq!(rows.len(), 1);
            assert!(other_rows.is_empty());
        }
    }
    if operation == "write" {
        assert_eq!(rows.len(), 1);
        assert!(other_rows.is_empty());
    }
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.version().as_u64(), u64::try_from(i + 1).unwrap());
    }
    if rows.len() == 2 {
        assert_eq!(rows[1].payload(), fault_payload());
    }
    if let Some(row) = other_rows.first() {
        assert_eq!(row.version(), Version::INITIAL);
        assert_eq!(row.payload(), fault_payload());
    }
    assert_eq!(all.len(), rows.len() + other_rows.len());
    for (i, (position, _, _)) in all.iter().enumerate() {
        assert_eq!(position.as_u64(), u64::try_from(i + 1).unwrap());
        let (_, stream, envelope) = &all[i];
        let source = if stream == &id {
            rows
        } else {
            assert_eq!(stream, &other);
            other_rows
        };
        let index = usize::try_from(envelope.version().as_u64() - 1).unwrap();
        assert_eq!(envelope.payload(), source[index].payload());
    }
}

fn check_state(position: u64, state: &[u8], may_recover_new: bool) {
    if may_recover_new && position == 2 {
        assert_eq!(state, fault_payload());
    } else {
        assert_eq!(position, 1);
        assert_eq!(state, &[8]);
    }
}

async fn check_table_recovery(store: &FjallStore, action: &str, operation: &str) {
    let t_fault = StreamKey::from_slice(b"t_fault");
    let ckpt_tp = StreamKey::from_slice(b"ckpt_tp");
    let seed_row = store
        .get_entry(&t_fault, &tk(b"k_seed"))
        .await
        .unwrap()
        .unwrap();
    let extra_row = store.get_entry(&t_fault, &tk(b"k_extra")).await.unwrap();
    let due_10 = store
        .scan_expired_entries(&t_fault, ExpiryTick::from_raw(10), None, ScanLimit::MAX)
        .await
        .unwrap();
    let due_20 = store
        .scan_expired_entries(&t_fault, ExpiryTick::from_raw(20), None, ScanLimit::MAX)
        .await
        .unwrap();
    let tp_ckpt = checkpoint::found(
        <FjallStore as CheckpointStore<Vec<u8>, GlobalSeq>>::hydrate_checkpoint(
            store,
            &ckpt_tp,
            schema(),
        )
        .await
        .unwrap(),
    );
    assert_eq!(tp_ckpt.0.get(), tp_ckpt.1.as_u64());

    let may_recover_table =
        matches!(action, "table" | "table-projection" | "tables") && operation == "sync";
    let second_row = store
        .get_entry(&StreamKey::from_slice(SECOND_TABLE), &tk(b"k_second"))
        .await
        .unwrap();
    assert_eq!(
        second_row.map(|row| (row.revision.get(), row.value.to_vec())),
        (action == "tables" && extra_row.is_some()).then(|| (4, vec![43])),
        "a multi-table commit must recover both tables or neither"
    );
    if let Some(extra) = extra_row {
        assert!(
            may_recover_table,
            "write fault or unrelated action must not recover partial table writes ({action}/{operation})"
        );
        verify_recovered_new_table_state(&seed_row, &extra, &due_10.entries, &due_20.entries);
        check_state(tp_ckpt.1.as_u64(), &tp_ckpt.2, action == "table-projection");
        if action == "table-projection" {
            assert_eq!(tp_ckpt.1.as_u64(), 2);
        }
        let next = if action == "tables" { 5 } else { 4 };
        assert_next_table_revision(store, &t_fault, next).await;
    } else {
        assert_eq!(seed_row.revision.get(), 1);
        assert_eq!(seed_row.expires_at, Some(ExpiryTick::from_raw(10)));
        assert_eq!(seed_row.value.as_ref(), &[8]);
        assert_eq!(due_10.entries.len(), 1);
        assert_eq!(due_10.entries[0].key, tk(b"k_seed"));
        assert_eq!(due_20.entries.len(), 1);
        assert_eq!(due_20.entries[0].key, tk(b"k_seed"));
        assert_eq!(tp_ckpt.1.as_u64(), 1);
        assert_eq!(tp_ckpt.2, &[8]);
        assert_next_table_revision(store, &t_fault, 2).await;
    }
}

fn verify_recovered_new_table_state(
    seed_row: &mnesis_store::table::TableEntry,
    extra: &mnesis_store::table::TableEntry,
    due_10: &[mnesis_store::table::TableEntry],
    due_20: &[mnesis_store::table::TableEntry],
) {
    assert_eq!(seed_row.revision.get(), 2);
    assert_eq!(seed_row.expires_at, Some(ExpiryTick::from_raw(20)));
    assert_eq!(seed_row.value.as_ref(), fault_payload().as_slice());
    assert_eq!(extra.revision.get(), 3);
    assert_eq!(extra.expires_at, None);
    assert_eq!(extra.value.as_ref(), &[42]);
    assert_eq!(due_10.len(), 0);
    assert_eq!(due_20.len(), 1);
    assert_eq!(due_20[0].key, tk(b"k_seed"));
}

async fn assert_next_table_revision(store: &FjallStore, table: &StreamKey, expected: u64) {
    let mut probe = TableBatch::builder();
    probe.put(tk(b"k_probe"), bytes::Bytes::from_static(&[9]), None);
    let committed = store
        .commit_table_batch(table, &probe.build().unwrap())
        .await
        .unwrap();
    assert_eq!(committed.last_revision.unwrap().get(), expected);
}
