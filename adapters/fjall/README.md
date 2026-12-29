# mnesis-fjall

Embedded **[fjall](https://crates.io/crates/fjall) LSM-tree** event-store adapter for [Mnesis](https://github.com/devrandom-labs/mnesis) — the default on-device store for the IoT/mobile-first target. Implements `RawEventStore`, `WakeSource`, `AllWatermarkStore`, `StateTableStore`, `AtomicAppend`, `StreamLister`, and the `SnapshotStore` cache, conditional `CheckpointStore` and `AtomicProjectionStore` seams.

Reads reuse aligned Fjall buffers through its `bytes_1` feature. Unaligned SST
buffers are copied once into an aligned owner so payload addresses remain
16-byte aligned for borrowing decoders. Envelopes retain ownership of that buffer.

## Quickstart

```toml
[dependencies]
mnesis-fjall = "0.7"
```

```rust
let store = FjallStore::builder(path).open()?.into_store();
```

## Features

| Feature | Adds |
|---------|------|
| `snapshot` | Aggregate snapshot persistence |
| `projection` | Projection-state persistence (all-levels LZ4 partition) and atomic checkpoint + state-table commits |
| `export` / `import` | Backup/restore (`StreamLister`, `ConsistentExporter`, `AtomicAppend`) |

## MSRV & stability

MSRV **1.99**. Ships in the **0.x tier** — storage internals iterate without forcing kernel major bumps. The on-disk frame format is major-bounded (see STABILITY.md). See [STABILITY.md](../../STABILITY.md).

Stream IDs must contain 1–65,517 bytes in either index mode (`MAX_STREAM_ID_LEN`).
Snapshot and projection IDs use raw keys and permit 1–65,535 bytes (`MAX_KEY_LEN`).
Invalid IDs return `FjallError::InvalidKey` before engine access. State payloads
plus their header (12 bytes for snapshots, 20 for checkpoints) must fit the engine's u32 value-length limit; event
frame size is checked by the shared wire encoder.

Database creation synchronously persists layout version 3 and the selected
`AllIndex` mode. Reopening requires that same mode, even for an empty store.
Malformed manifests, unknown layouts and nonempty databases without a manifest
return errors. Layout version 1 is also rejected: its unconditional projection records cannot silently become revision-checked checkpoints. Empty unmarked databases can initialize normally.

Layout 2 → 3 is a breaking physical upgrade for 0.7.0. Stop every user of the
directory and verify a physical copy before opening with
`FjallStore::builder(path).all_index(mode).upgrade_layout(true).open()`.
The upgrade requires the original index mode and synchronously replaces only
the manifest. Events, authority, receipts and native positions stay in place.
Default opens refuse layout 2. Version 0.6.0 refuses layout 3.
Remove `upgrade_layout(true)` from routine startup after the upgrade.

To migrate an older nonempty database, export it with the original adapter and
import into a new database, then rebuild derived state from the imported log. Do not add a manifest to legacy data by hand. A
legacy disabled index has no original global order to recover: any new ordering
is a new history and requires discarding old global checkpoints.

The default `Durability::SyncAll` requires a journal data/metadata sync before
acknowledging event, atomic multi-stream, snapshot or projection writes.
`SyncData` requires a data sync where that is sufficient for the host filesystem.
`Buffered` flushes to OS buffers and does not promise power-loss survival;
`store.flush().await` persists all preceding completed writes on the blocking worker. These modes change
persistence, not transaction consistency. The layout manifest always uses `SyncAll`.

Persistence depends on the filesystem and device honoring sync requests. A
journal write or sync error may leave an uncertain commit outcome, and Fjall
may poison the database. Close/reopen and inspect committed versions and
checkpoints before retrying. An error does not promise rollback. Wakes and
successful acknowledgments follow completion of the selected persistence policy.

The `crash_recovery` test kills acknowledged writers over a pipe handshake.
On Linux/macOS, `journal_faults` compiles a test-only C syscall injector using
the Nix shell's C compiler and exercises real journal write/sync errors in
isolated children. It checks error reporting, wakes, complete recovery records
and counters. These tests cover process termination and injected EIO; they do
not simulate loss of the OS page cache or measure hardware power-loss survival.

### Stream policy and rollback

`mnesis_store::inbox::PolicyInbox` stores one opaque value per stream. Policy
replacement and guarded writes share the command inbox's writer and durability
setting. A read uses one engine snapshot and takes three point lookups unkeyed,
up to four with a missing or mismatching receipt, or five for a matching receipt.
Only a committed event batch wakes subscriptions.

Legacy `Record` can still claim a command ID on a policy-bearing stream.
Legacy `Omit`, raw append and import can still advance the head without a policy
check. Route policy-sensitive operations through `PolicyInbox` and restrict
other write access to those streams.

A coherent physical backup carries policies, epochs, receipts and positions.
An event export carries events. To roll back the layout upgrade, stop all users
and restore the verified layout-2 copy with 0.6.0. Isolate queued commands,
old authority holders and policy issuers from the abandoned history before
resuming. To retain later writes, repair forward.

## License

Licensed under your choice of [MIT](../../LICENSE-MIT) or [Apache-2.0](../../LICENSE-APACHE).

### Async execution and shutdown

Opening and recovery through `FjallStore::builder(...).open()` are synchronous
startup work. Store methods submit synchronous engine operations to one dedicated
worker; no Tokio runtime is required. Scan polling consumes buffered rows and
fetches subsequent batches on that worker. `BlockingConfig` bounds the number of
queued jobs, live cursors plus queued cleanup jobs, and the rows and serialized
bytes per batch. `max_open_scans` defaults to 32; opening a scan at the limit
returns `ScanCapacity` instead of waiting while callers may retain existing
scans. Every cursor reserves cleanup capacity before it is opened, so dropping
a scan sends its cursor to the worker without waiting or doing filesystem work. One row may exceed the
byte budget. Engine caches, retained snapshots, caller-owned inputs and the size
of an individual write have separate limits; these settings do not bound total
process memory. Inputs are copied only after queue admission.

Dropping a future cancels waiting admission and skips queued work that has not
started. Started operations finish, including persistence and wake bookkeeping;
a dropped future does not promise rollback. A worker panic returns a typed error
and leaves the write outcome uncertain. Inspect committed history before retrying.

`store.close().await` drains work and waits for engine shutdown. Release other
store clones and unfinished scan streams first; otherwise it returns
`OutstandingHandles`. Exhausted scans release their worker handle. Dropping the
last handle also closes admission and drains work in the background, but only
explicit close provides a shutdown boundary before reopening or deleting the
store directory. Canceling close still allows background shutdown to finish.

`CheckpointStore<Vec<u8>, Version>` and `CheckpointStore<Vec<u8>, GlobalSeq>` use
separate `checkpoints_stream` and `checkpoints_global` keyspaces. Records contain
schema, revision, position and payload. A single serialized writer transaction
compares the expected revision, validates schema/position, and replaces the
whole record using the selected durability policy. Revisions never reset on a
schema rebuild. Snapshot cache writes cannot bypass checkpoint revisions.

The projection owns its state; `flush()` saves its matching pair. Failed or
canceled writes require reloading, since they may have committed. Schema
replacement requires an explicit `Projection::rebuild`.

### State tables

`StateTableStore` keeps revisioned rows in two keyspaces that every open creates
when missing, without a layout upgrade. `state_entries` holds the rows under
`[u16 BE id length][table id][key]`, with all-levels LZ4. `state_expiry` orders
the rows that expire by `(expires_at, key)`, using range-scan tuning (`8 KiB`
LZ4 blocks, Bloom filters disabled) and a compact `4 MiB` memtable / `2 × 2 MiB`
L1 leveled base so leading-edge expiry and delete tombstones compact rapidly
across sweeps. Each keyspace carries its own memtable, including in stores that
never use a table. This `state_expiry` tuning applies to newly created keyspaces.
Existing databases reopen without migration and keep the options persisted when
their keyspace was created.

`FjallStore::builder(path).state_table_memory(preset)` chooses the two memtable
sizes for a new database:

| `StateTableMemory` | Rows | Expiry index | For |
|---|---|---|---|
| `standard()` (default) | 64 MiB | 4 MiB | General use |
| `compact()` | 8 MiB | 4 MiB | Few or no table rows, such as a small device |
| `churn()` | 64 MiB | 16 MiB | A job queue or other constant rewriting and deleting |

Fjall stores these sizes with the keyspace, so opening an existing database with
another preset succeeds and changes nothing.

Fork 3 of `cargo bench -p mnesis-fjall --bench projection_storage` runs a job
queue (enqueue, claim, delete, with about 4,096 jobs waiting) under each preset.
On an Apple M4 Pro with `Durability::Buffered`, one run:

| Payload | Jobs | Preset | `SSTable` files | `SSTable` bytes written | Time |
|---:|---:|---|---:|---:|---:|
| 512 B | 131,072 | `standard()` | 33 | 7.25 MiB | 1.4 s |
| 512 B | 131,072 | `compact()` | 55 | 63.64 MiB | 1.8 s |
| 512 B | 131,072 | `churn()` | 20 | 7.55 MiB | 1.0 s |
| 16 B | 524,288 | `standard()` | 92 | 15.13 MiB | 4.6 s |
| 16 B | 524,288 | `compact()` | 115 | 19.78 MiB | 5.2 s |
| 16 B | 524,288 | `churn()` | 33 | 13.67 MiB | 3.4 s |

Bytes and files are lower bounds, because the bench polls for files. Do not give
`compact()` to a busy queue: with 512 B payloads it wrote almost nine times as
much to flash. `churn()` mainly saves files and compactions, not bytes.

A batch checks its preconditions, writes rows and index entries, and advances the
store-wide revision in one writer transaction under the selected durability
policy. The revision lives in `global` and never decreases, so deleting or
clearing a table cannot make an old revision valid again. Every read uses one
database snapshot. An index entry that disagrees with its row returns
`FjallError::CorruptValue`; it is never skipped.

Leases (`EntryExpiry::AfterMs`, `ExpectedEntry::AbsentOrStoreExpired`) use one
clock reading per commit, taken inside the writer transaction. The default is the
system clock in UNIX milliseconds, held at its latest reading while the system
clock is set back. That hold ends when the store closes, so a device whose clock
is wrong after a restart can extend or cut short a stored lease.
`FjallStore::builder(path).with_clock(clock)` replaces it.

Table IDs permit 1–4,096 bytes and row keys 1–1,024 bytes. A row's key and value
together may not exceed 16 MiB (`MAX_TABLE_SCAN_BYTES`). `DeleteRange` and rebuild
clears hold the affected keys in memory until commit, so remove very large tables
in smaller ranges where atomicity allows.

`commit_table_batches` commits batches for several tables in one writer
transaction. There is one writer, so `point_lock_keys` is unbounded.

With `projection`, `commit_checkpoint_with_tables` commits a checkpoint and its
tables in the same transaction. A rebuild clears the listed tables first and
does not decode their rows, so it also replaces rows that no longer decode.

`await_readable_head` returns the committed `$all` counter. It returns
`FjallError::AllIndexDisabled` under `AllIndex::Disabled`, like `read_all`.

### Consistent multi-stream export

With `export` enabled, call `ConsistentExporter::open_export_session(lifetime)`
and use that session's `list_streams` and `export_stream`. They share one
cross-keyspace Fjall view, including cursors opened after concurrent commits.
This works with either `$all` index mode. Ordinary `EventExporter` calls still
open independent views and cannot establish a consistent multi-stream backup.

Supply a finite nonzero `Duration`. The worker owns the snapshot and removes it
on the first worker turn at or after its deadline, even if callers leave the
session and cursors idle. Timer resolution, scheduling and an already-running
synchronous operation can delay cleanup; no hard real-time deadline is promised.
The adapter's private timer driver requires no Tokio runtime on the calling
thread. Zero or an unrepresentable lifetime returns `ExportError::InvalidLifetime`;
expired operations return `ExportError::Expired`. Every error makes the backup
incomplete: discard it and restart from a new session.

A live database-wide snapshot can retain old versions across keyspaces and delay
reclamation. Other readers may also retain older views. Each session and cursor
uses one of `BlockingConfig::max_open_scans` slots, including pending cleanup;
consistent export requires capacity for a session and at least one cursor.
An expired handle keeps its admission slot until released, but it no longer
retains the database view. Each fetch opens a temporary iterator on the worker,
returns a batch subject to the configured row/byte limits, and drops the
iterator there. Already-yielded envelopes retain their bytes independently.

Release cursors before `ExportSession::close().await`, which waits for snapshot
cleanup. Drop queues cleanup without waiting, using reserved capacity even when
the ordinary job queue is full. The source store remains borrowed while a
session is live; release sessions before `FjallStore::close().await`.

## Guarded commands

On the first ownership transfer of a stream, Fjall assigns it a permanent numeric command namespace in the existing point-read keyspace. This keeps command keys within the engine limit even for a maximum-length stream ID. The ownership epoch, event rows, and optional recorded outcome share the same writer ordering. Recovery takes one snapshot and at most three point reads (namespace, receipt and payload). Keeping the payload in its own key lets reads share the original bytes. The configured durability policy applies to these writes as well. Event export and import carry event history only. Restoring command ownership and receipts requires restoring the database itself.
