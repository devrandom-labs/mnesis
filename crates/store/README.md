# mnesis-store

The persistence edge layer for [Mnesis](https://github.com/devrandom-labs/mnesis) — codecs, envelopes, the append/read seams adapters implement (`RawEventStore` + `WakeSource`), schema upcasting, snapshots, projections, subscriptions, and backup export/import. Kernel-pure in, bytes-on-disk out.

`no_std + alloc` capable (disable default features); the subscription loop is generic over `WakeSource`, so it pulls in no runtime.

## Quickstart

```toml
[dependencies]
mnesis-store = "0.7"
```

Pick a storage adapter to back it: [`mnesis-fjall`](../../adapters/fjall) (embedded LSM), [`mnesis-postgres`](../../adapters/postgres), or [`mnesis-inmemory`](../../adapters/inmemory). See the [root README](../../README.md) for a full lifecycle example.

## Storage contracts

`read_stream` starts at an inclusive stream version; `read_all` resumes strictly
after its exclusive global position and supplies the raw origin key separately
from the envelope. Aggregate snapshots are unconditional caches, written
separately from event append. Projection checkpoints use `CheckpointStore`
revision CAS for the matching schema/position/state record; a projection owns
that pair, and failed or canceled writes require reload. See the trait docs for
exact failure, replay and rebuild behavior.

An adapter that implements `mnesis_store::inbox::CommandInbox` can guard a
write by both stream ownership and expected version. Use `transfer_authority`
to acquire an epoch. Use `commit_command` to append events and optionally
record a versioned application outcome and its store receipt in one transaction.
After a lost response, `lookup_command` reads the original receipt by stream,
command ID and fingerprint. An eventless rejection can be recorded too.
Ownership transfers retain recorded outcomes. Event exports omit inbox state.
Use a consistent backend backup when recovering ownership and receipts.

InMemory, Fjall and PostgreSQL also implement `mnesis_store::inbox::PolicyInbox`
through `Store::raw()`. Install or replace an opaque stream policy with
`compare_policy`. Use the revision returned by `read_policy` to prepare a
`commit_guarded` call. The guard checks the policy, epoch and event head
before allowing a replay or new write. A policy change returns the current
tuple and keyed receipt from the refusing transaction. Both recorded and
omitted commands check their command key. A successful omission leaves the
key available to a future command.

The application interprets the policy and controls access to the stream.
Legacy inbox operations and raw appends remain available independently.

## Features

| Feature | Adds |
|---------|------|
| `std` *(default)* | `std::error::Error` bridge; disable for `no_std + alloc + core::error::Error` |
| `serde` / `json` | Serde codec; JSON alias |
| `bytemuck` / `rkyv` | Zero-copy POD / archived codecs |
| `subscription` | Generic catch-up-then-live-tail loop + `WakeSource` traits (dep-free) |
| `snapshot` / `snapshot-json` | Aggregate snapshot persistence |
| `projection` / `projection-json` | Projection stepper primitives (no runner) |
| `export` / `import` | Backup/restore contract |
| `cbor` | Default CBOR backup box (implies `export` + `import`) |

## MSRV & stability

MSRV **1.99** (pinned stable, no nightly). `mnesis-store` is part of the **1.0 tier** — its documented trait semantics are semver surface. See [STABILITY.md](../../STABILITY.md).

## License

Licensed under your choice of [MIT](../../LICENSE-MIT) or [Apache-2.0](../../LICENSE-APACHE).

### What a failed call proves

Adapters implement `StoreError::provenance()` for their error type. The error
enums (`AppendError`, `CheckpointError`, `InboxError`, `TableError`,
`TableBatchesError`) carry the answer as a variant:

- `NotApplied`: the call changed nothing and its cause can pass by itself, such
  as an exhausted pool. The same call can be repeated.
- `Store`: no such promise. A write may have landed, or the failure is lasting.
  Reload saved state before deciding.

A caller that gives up waiting learns nothing: only an error the store returned
can be `NotApplied`.

### State tables

`StateTableStore` keeps revisioned rows whose writes carry preconditions. A
rejected batch changes nothing and names every failed precondition
(`TableRejection::conflicts`). `ExpectedEntry::AbsentOrExpired(tick)` admits a
missing row or one whose expiry is at or before `tick`, the same boundary
`scan_expired_entries` and `TableEntry::is_expired_at` use.

That tick is the caller's. For a lease that must not depend on the writers'
clocks, put it with `put_expiring(key, value, EntryExpiry::AfterMs(ttl))` and
claim it with `ExpectedEntry::AbsentOrStoreExpired`. Each commit then reads the
store's clock once, in UNIX milliseconds, after it has excluded other writers.
Embedded adapters read a `ClockSource`; a `ManualClock` expires leases in a test
without waiting. A row that only a precondition names is never written.

`commit_table_batches` commits batches for several tables atomically and returns
one result per table. `point_lock_keys` is the largest number of distinct keys
one batch can name before the adapter locks more than those keys.

### Import routing

Within one import request, every section must route to a distinct target stream
by raw bytes, including empty/corrupt sections and repeated origins. Both
`WholeChunk` and `PerStream` evaluate routing once per section and validate the
entire target list before writing. A duplicate returns typed
`ImportError::InvalidRoute` with the target, first index and duplicate index;
no section is appended and no OCC retry is indicated. Per-stream partial commits
remain possible for later storage/version failures after valid routing.

Raw `AtomicAppend::atomic_append_many` independently enforces distinct targets
and returns `AtomicAppendError::InvalidRoute` before storage work. It also
validates runs against their declared expected versions before consulting
storage heads: malformed versions return `AtomicAppendError::InvalidRun`,
including the run index and exact expected/actual version or required successor
overflow. A last event at `u64::MAX` needs no successor and remains valid input.
`Conflict` describes a storage head mismatch for an otherwise valid request. Version
adjacency never grants permission to merge origins implicitly. To continue a
stream across separate import requests, provide its explicit expected version
in each request; to combine origins, create and validate a deliberate merged
history outside this interface.

## Consistent export

`EventExporter` reads streams independently. For a backup while writers are
active, use `ConsistentExporter::open_export_session(lifetime)` and the returned
`ExportSession` for both listing and every stream read. A session includes one
complete committed view, so an intervening cross-stream transaction cannot
split the backup. In-memory and Fjall implement this capability. The session
borrows its source, and its cursors borrow it; release cursors before closing.

Choose a finite nonzero lifetime. `ExportError` preserves the adapter error or
identifies invalid lifetime/expiration. A failed export is incomplete and must
be restarted before restoring it. Ordinary per-stream export semantics remain
unchanged; import allocates new destination global positions separately from
the stored envelopes. Adapter docs describe snapshot retention and resource
limits. The contract and error types remain usable with `no_std + alloc`.

CBOR backups use format 2. Export all streams from one `ExportSession`, then
call `ChunkWriter::finish()` to write completion evidence. `decode_chunk`
validates the entire artifact before returning sections for import; missing
completion, corruption and trailing bytes reject before destination writes.
`salvage_chunk` is an explicit recovery path for partial or legacy format-1
artifacts and retains their header and completion status. See the
[backup format and recovery procedure](../../docs/backup-format.md).
