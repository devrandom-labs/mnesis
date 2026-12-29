# mnesis-postgres

PostgreSQL-backed event-store adapter for [Mnesis](https://github.com/devrandom-labs/mnesis) — the server-side store, built on `sqlx`. Implements `RawEventStore` and `WakeSource` (over `LISTEN`/`NOTIFY`). A reader-side `xid8` watermark keeps the `$all` stream gap-free under concurrent writers.

The [Postgres completion PRD](../../docs/prds/postgres.md) defines the remaining
production requirements, including bounded reads, notification recovery, commit
uncertainty, atomic import, snapshots, projection state, migrations and operations.
See the [status index](../../docs/prd-backlog/status.md) for dependencies and delivery.

Global reads use PostgreSQL's built-in snapshot functions and comparison operators
explicitly, preserving transaction cutoffs and exclusive resume with caller pool
search paths that put application schemas before `pg_catalog`.

## Quickstart

```toml
[dependencies]
mnesis-postgres = "0.7"
```

Use the verified connection example below with an explicitly migrated database.
The [native checks](../../docs/prds/postgres.md#pg9-verification-and-delivery)
require real Postgres; local tests without `DATABASE_URL` are not database proof.

## Verified connections

The adapter enables SQLx's Rustls/ring TLS backend with native system trust roots.
Build a caller-owned pool with `PgSslMode::VerifyFull` and the expected server
hostname. A configured `ssl_root_cert` adds its CA to the system roots; it does
not replace those roots. Verification rejects an untrusted certificate or a name
missing from the certificate. Encryption alone does not verify server identity.
The ordinary URL constructor follows SQLx's requested SSL mode; compiling TLS
support does not change a caller's `Prefer` or `Disable` setting.

The [secure example](examples/secure.rs) requires `DATABASE_URL` and
`PGSSLROOTCERT`, explicitly selects `VerifyFull`, and reads an already migrated
database. It never falls back to plaintext. Use the runtime role below rather
than the migration account:

```sh
nix develop --command cargo run -p mnesis-postgres --example secure
```

Configure the server for SSL and restrict remote runtime access to `hostssl`
entries with appropriate authentication, such as `scram-sha-256`. Keep migration
access under the operator's separate policy. Use the matching hostname in the
connection options; changing it to an IP requires that IP in the certificate.
Provision certificates and passwords through the deployment's existing secret
management. Never log connection URLs, passwords, or `PgConnectOptions`, including
its `Debug` representation. The example emits a generic failure without printing
those inputs; applications should record only selected safe error fields.

Authentication retains the native SQLSTATE and cause; certificate/name failures
retain their Rustls cause through SQLx. Native tests pin authentication `28P01`,
plaintext rejection `28000`, and both certificate failures. They also check that
returned error display/debug text omit the supplied test passwords; this does
not establish redaction for arbitrary application logs or connection inputs.

Create the login through your existing role/secret administration. For an
already migrated database, this is the complete event runtime grant profile
(replace `mnesis_runtime` with that login):

```sql
GRANT USAGE ON SCHEMA mnesis TO mnesis_runtime;
GRANT SELECT ON mnesis._sqlx_migrations, mnesis.history,
    mnesis.keys, mnesis.events TO mnesis_runtime;
GRANT INSERT ON mnesis.keys, mnesis.events TO mnesis_runtime;
GRANT USAGE ON SEQUENCE mnesis.keys_number_seq,
    mnesis.events_global_seq_seq TO mnesis_runtime;
```

Snapshot writers additionally need `SELECT, INSERT, UPDATE` on
`mnesis.snapshots`; projection writers need those rights on `mnesis.checkpoints`.
[State table](#state-tables) users need the grants listed in that section.
All runtime opens validate the installed schema, including these tables, without
DDL. Runtime users need no event `UPDATE`, `DELETE`, `TRUNCATE`, schema creation,
table ownership, superuser or history metadata write rights. Native TLS tests
verify denied event rewrites/schema changes, atomic competing appends, state
replacement and saved checkpoint recovery. The role must not inherit broader
rights from another membership or own the schema/tables.

Caller pool acquisition timeouts bound waiting for a pool lease. They do not
establish a statement/lock deadline or prove rollback after a write timeout.
Keep at least two connections available for the shared listener and data work;
the adapter rejects a pool configured with only one. Follow the transaction
outcome rules below for any interrupted write. Capacity and remaining operational
profiles stay under the completion PRD.

## Deadlines and shutdown

Every session a store uses needs four server-side limits, because PostgreSQL
disables each of them by default. `PostgresSessionLimits::standard()` sets:

| Setting | Value | What it ends |
|---|---|---|
| `lock_timeout` | 1 s | One wait for a lock, including the adapter's advisory locks |
| `statement_timeout` | 2.5 s | One statement (`1.5 s acquire + 2.5 s statement = 4.0 s < 5.0 s`) |
| `idle_in_transaction_session_timeout` | 30 s | A transaction whose client went silent; its locks are released |
| `client_connection_check_interval` | 1 s | A statement running for a client that is gone |

These values are engineering defaults, not measured ones. Choose your own from
your workload with `PostgresSessionLimits::new`, which requires a lock limit
shorter than the statement limit.

`connect` and `connect_with` apply `PostgresPoolConfig::session` to each session
they open. A limit fills only a setting that is `0`; a value already configured
on the server, role or URL stays. `from_pool` and `from_pool_with_limits` never
change the caller's sessions. They read one connection and return
`PostgresError::SessionLimits` if a limit is missing, so apply the limits to
every connection yourself:

```rust,ignore
let pool = PgPoolOptions::new()
    .max_connections(8)
    .acquire_timeout(Duration::from_secs(2))
    .after_connect(|connection, _| {
        Box::pin(PostgresSessionLimits::standard().apply(connection))
    })
    .connect_with(options)
    .await?;
```

A later `after_connect` replaces the earlier one. `migrate` and `migrate_url` do
not require these limits; configure maintenance deadlines separately.

A write waits at most `acquire_timeout` for a connection, then at most
`statement_timeout` for each statement. Set `acquire_timeout` below the shortest
deadline of any caller, so the caller learns that its call never started instead
of giving up first.

Native tests exercise exhausted pools, blocked startup and appends, and a
statement deadline after an insert has been staged. Those errors occur before
COMMIT and roll back their event/key changes, so they are `NotApplied` (see
[What a failure proves](#what-a-failure-proves)). That does not cover an interrupted COMMIT or a caller timeout after commit: reconcile those
outcomes under the rules below. Read errors may be native connection failures
before an acquisition deadline expires.

## What a failure proves

The error enums of `mnesis-store` separate `NotApplied` from `Store`.
`NotApplied` means the call changed nothing and its cause can pass by itself, so
the same call can be repeated. This adapter reports it only for:

- a pool that timed out or is closed, or a lost connection, before `COMMIT`;
- SQLSTATE class `08`, `25P03`, `40001`, `40P01`, `53300`, `55P03`, `57014`,
  `57P01`, `57P02` and `57P03`, before `COMMIT`;
- `40001` and `40P01` in answer to `COMMIT`, which prove a rollback.

Everything else is `Store`: `CommitUnknown`, missing tables, refused privileges,
violated constraints, rows that do not decode, and any code not listed. Never
repeat one of these blindly.

Opening validates the schema before returning. The listener starts in the
background; opening does not promise its first LISTEN has completed. Reads and
subscription rescans work while notifications are unavailable. Clones share
one listener; last-handle drop aborts it.

`store.close().await` stops the listener and waits for it to finish. It also
closes the pool of a store opened from a URL with `connect` or `connect_with`.
Drop every other clone first: otherwise `close` returns
`PostgresError::OutstandingHandles` with the live handle count, consumes only the
handle it was called on, and leaves the remaining clones working. Streams do not
count as handles; one left open fails on its next page once the pool is closed.

A store built with `from_pool` or `from_pool_with_limits` never closes the
caller's pool, whether it is closed or dropped. Drop active cursors and store
handles before calling `pool.close().await` on such a pool. SQLx pool closure
waits for outstanding leases, so application tasks must release their own leases
and export sessions.
Native tests verify bounded close even while the server remains stopped.
## Diagnostics

Enable the optional `tracing` feature and install the application's existing
tracing subscriber. `mnesis_postgres=debug` includes operation spans and page
events; span-close events provide operation duration. No subscriber is installed
by the adapter. Configure the subscriber's filters and output in the application.

Listener events distinguish ready, automatic reconnect, failed retry and pool
closure. Retry fields contain a fixed error kind and optional SQLSTATE, without
raw error messages. Page events report stream/all, actual rows and elapsed time;
watermark events report the finite transaction cutoff. Rescan events distinguish
an arriving hint from the independent deadline. Commit events distinguish
committed, explicit rejection and uncertain completion. An unknown outcome still
requires reconciliation; logging does not make a timeout safe to retry.
A missing terminal event does not prove rollback. Reconcile an interrupted write
using durable state rather than inferring completion from logs.

Event names, outcomes and error kinds form the bounded label set. Row counts,
durations and transaction cutoffs are values, not metric labels. Adapter spans
skip arguments; events omit keys, payloads, credentials and connection options.
SQLx has separate pool acquisition timing/slow-wait settings on `PgPoolOptions`;
use those supported settings with pool size/idle counts to distinguish pool wait
from query work. Server lock/activity statistics identify the blocking owner.

For a stalled projection, compare saved progress with the reported cutoff and
inspect long transactions and blockers from an operator connection:

```sql
SELECT pid, application_name, state, wait_event_type, wait_event,
       xact_start, backend_xmin, pg_blocking_pids(pid)
FROM pg_stat_activity
WHERE datname = current_database()
ORDER BY xact_start NULLS LAST;
```

An old transaction can hold the global cutoff back after newer commits. Identify
its owning application before ending that transaction. Ordinary roles see their
own activity; use the operator's existing statistics permissions for other roles.
Applications need no superuser grant. End unnecessary transactions through their
owner; preserve the cutoff and projection checkpoint rules while investigating.

## Durability

The local durable-write profile requires logged tables, `fsync=on`,
`full_page_writes=on`, and `synchronous_commit` other than `off`. Runtime opening
and explicit migration reject incompatible settings with
`PostgresError::Durability`, naming the setting. The adapter preserves configured
`on`, `local`, `remote_write`, and `remote_apply` modes; it never silently replaces
them with a weaker policy. Replication guarantees require a separate tested
deployment profile.

`PostgresStore::migrate_url`, `connect` and `connect_with` open their own sessions
and raise `synchronous_commit` from `off` to `on` and an unbounded (`0`)
`idle_in_transaction_session_timeout` to `30s` in each one, including
replacement connections. They change no other mode or explicit non-zero timeout:
`local`, `remote_write` and `remote_apply` stay as configured, and any non-zero
`idle_in_transaction_session_timeout` is preserved. Bounding idle write
transactions prevents abandoned sessions from pinning `pg_snapshot_xmin` (blocking
`await_readable_head`) or delaying `VACUUM`. The change is limited to those
sessions; server, database and role defaults are untouched. `connect` and
`connect_with` also apply the other [session limits](#deadlines-and-shutdown). `fsync=off` and
`full_page_writes=off` are server settings that a session cannot repair, so they
still reject. `migrate`, `from_pool` and `from_pool_with_limits` use the caller's
sessions as configured and reject `synchronous_commit=off`.

Every event, atomic import, snapshot and checkpoint write runs deferred
constraints before checking its transaction's settings and issuing COMMIT. This
also checks replacement pool connections and settings changed by write triggers.
A durability rejection rolls back the write and its new keys. A caller-supplied
pool's settings are not changed. Keep the server and storage profile fixed while
writers run; these checks do not certify administrative changes or storage hardware.

An error before issuing COMMIT leaves this owned transaction uncommitted.
After COMMIT is sent, `CommitUnknown` retains the original cause and requires
reconciliation; it never proves that retrying is safe. A caller timeout can follow
an actual commit. Reload saved state before continuing after a failed or canceled
checkpoint write. Command identity, duplicate detection and worker fencing remain
application responsibilities.

Native tests verify immediate primary crash/restart recovery of acknowledged
events and saved pairs, including subsequent append and exclusive resume. This
is process-crash evidence for the tested local profile. Hardware power loss,
cross-node failover, deployment recovery targets and capacity remain separate.

## MSRV & stability

MSRV **1.99**. Ships in the **0.x tier** — the wire/schema surface iterates without forcing kernel major bumps. See [STABILITY.md](../../STABILITY.md).

## License

Licensed under your choice of [MIT](../../LICENSE-MIT) or [Apache-2.0](../../LICENSE-APACHE).

## Migrations

Before runtime open, install or upgrade the schema with the migration role. Use
`PostgresStore::migrate_url(url).await`, which opens one administrative connection
and closes it before returning, or `PostgresStore::migrate(&migration_pool).await`
with a pool you configure, for example to set maintenance deadlines.

The URL functions need no direct `sqlx` dependency:

```rust,ignore
use std::time::Duration;
use mnesis_postgres::{
    Limits, PostgresPoolConfig, PostgresPoolSize, PostgresSessionLimits, PostgresStore,
};

PostgresStore::migrate_url(&migration_url).await?;

let config = PostgresPoolConfig {
    max_connections: PostgresPoolSize::new(8).ok_or("pool needs two connections")?,
    acquire_timeout: Duration::from_secs(2),
    session: PostgresSessionLimits::standard(),
};
let store = PostgresStore::connect_with(&runtime_url, config, Limits::default()).await?;
// ... use the store, then drop its clones ...
store.close().await?;
```

`PostgresPoolSize` rejects fewer than two connections, because the listener
occupies one. `PostgresStore::connect(url)` uses `PostgresPoolConfig::standard()`
(10 connections, 3-second acquire timeout, standard session limits) and default
`Limits`.

`connect`, `connect_with`, `from_pool` and `from_pool_with_limits` validate
migration checksums and the installed shape without changing the schema. They
reject an absent, incompatible or newer schema. Runtime roles need `USAGE` on
`mnesis`, `SELECT` on `mnesis._sqlx_migrations`, `SELECT, INSERT` on `mnesis.events`
and `USAGE` on `mnesis.events_global_seq_seq`; they need no schema creation rights.
All runtime opens also require `SELECT` on `mnesis.history` and `mnesis.events`,
including roles that only write cached state. No runtime role needs to update
or delete history metadata.

Runtime validation bounds metadata transfer using the migrations embedded in the
binary. Unknown versions, incomplete records and differing checksums still reject;
full checksum equality remains required.

Migrations live in the published crate and use SQLx transactions and locks.
Adoption of a verified legacy `public.events` table preserves its rows, positions
and identity sequence. A compatibility view prevents older constructors from
creating a second event table. Stop old writers for this upgrade; overlapping old
and new binaries are unsupported. Failed transactional steps retain old data and
can be rerun after repairing the reported cause. Never reset migration metadata
to conceal an error. Roll back through a verified backup under maintenance, or
repair forward with the matching migration version.

The representation upgrade adds `mnesis.keys` and `mnesis.keys_number_seq` to
those runtime grants: `SELECT, INSERT` on keys and `USAGE` on its sequence.
Binary keys use exact native equality with a hash exclusion index; hash collisions
remain distinct keys. Events reference compact internal key numbers, keeping
large raw keys out of the stream/version Btree. Internal key numbers are not
application command IDs or subscriber identities. Versions use `NUMERIC(20,0)`
to preserve the full nonzero `u64` range; event types use UTF8 bytes, including
NUL. Global identity remains positive `BIGINT`, a database capacity limit;
a caller's valid larger resume sequence still permits later transactions.

Version1 and legacy upgrades preserve existing numeric `(txid, seq)` components and the
next sequence. The second migration removes the redundant stream index and
retains the unique stream/version and global watermark indexes. Invalid stored
scalar values abort the upgrade transaction; repair the reported data under
maintenance before retrying. Foreign `public.events` views are rejected and
preserved. Never rewrite an applied migration checksum. Snapshot and
projection capabilities share raw key identity; a key alone does not prove
that an event stream exists.

## Autovacuum tuning

`checkpoints`, `authorities`, `inbox_policies` and `snapshots` are rewritten in
place. `tuning/autovacuum.sql`, also available as `PostgresStore::AUTOVACUUM_SQL`,
holds storage parameters that vacuum the first three after a fixed number of dead
rows and `snapshots` after 200 plus 2% of its rows. An administrator reviews and
runs it, or calls:

```rust,ignore
PostgresStore::tune_autovacuum(&administrative_pool).await?;
```

The script is not a migration: the schema version stays at 9, and a tuned and an
untuned database both open. It runs in one transaction, can be repeated, and does
not block readers or writers. With the `tracing` feature, `connect` logs
`mnesis.postgres.tuning` once when the settings are missing. `state_entries` is
not in the script, because migration 9 owns its settings and opening validates
them.

Measure before you apply the script. `cargo bench -p mnesis-postgres --features
projection --bench autovacuum` compares PostgreSQL's defaults with migration 9
plus the script, at full write speed and with `autovacuum_naptime = 1s`. Ranges
over three runs of 10 to 12 seconds per fixture on an Apple M4 Pro with
PostgreSQL 18.6:

| Table | Rows | Size | Defaults | Tuned |
|---|---:|---|---:|---:|
| `checkpoints` | 16 | heap | 376–504 KiB | 624–1,160 KiB |
| `checkpoints` | 4,000 | heap | 2,136–2,344 KiB | 2,392–2,632 KiB |
| `state_entries` (job queue) | 4,096 | heap | 17–58 MiB | 10–54 MiB |
| `state_entries` (job queue) | 4,096 | indexes | 22–24 MiB | 13–24 MiB |

With either setting at least 97% of
its updates were heap-only, which PostgreSQL cleans up without a vacuum, and `fillfactor = 70` leaves space free on purpose; `checkpoints` uses a 50-row threshold so small tables never trigger later than PostgreSQL's 50-row default floor. The
`state_entries` settings from migration 9 gave a smaller heap in all six fixture
pairs and smaller indexes in five, but the ranges overlap. The values for `authorities`, `inbox_policies` and `snapshots` are
not measured.

## State tables and locks

A batch locks each key it names, up to `WHOLE_TABLE_LOCK_ABOVE_KEYS` (64)
distinct keys across its conditions, puts and deletes. Above that, or with any
`DeleteRange`, it locks the whole table and every other writer of that table
waits. `StateTableStore::point_lock_keys` returns the same number, so a caller
can size its batches without naming this adapter. A batch of 64 rows that also
deletes a second key for each row touches 128 keys.

`commit_table_batches` commits batches for several tables in one transaction. It
takes every lock first, in one global order.

Neighbouring puts of one table's batch are sent as one statement, up to 16 MiB of
keys and values, and so are neighbouring deletes. A put, a delete and a range
delete keep their order relative to each other. Each put still takes its own
revision, also when a later put in the batch replaces it.

## Atomic writes

The `import` feature implements `AtomicAppend` and the existing blanket importer.
It validates every route, version run and row size before storage, then checks
all heads before any key or event write. One transaction covers every target.
Success returns the highest position; empty input touches no database. This
preserves transaction delivery order even when a batch follows another stream's
concurrent predecessor. A definite failure commits no event or new key.

A lost COMMIT acknowledgement returns `CommitUnknown` with the SQLx source.
A caller timeout can occur after the whole batch committed. Reload committed
history before deciding what to do; never infer rollback or retry safety from
that timeout. Command reconciliation and deduplication remain application-owned.
A native stream/version race reports the observed committed head after rollback;
if that observation fails, the original database error remains a store error.
All local wakes precede one bounded native-hint deadline for the whole batch.
The completion PRD still tracks required import, recovery and capacity evidence.

## Command inbox

A command writer additionally needs `SELECT, INSERT` on `mnesis.commands` and
`SELECT, INSERT, UPDATE (epoch)` on `mnesis.authorities`. The command table
retains the first outcome and receipt for each stream and command ID.
Ownership changes and command writes take an exclusive transaction advisory
lock on the stream. Ordinary appends and imports take shared locks before
reading heads and continue to compete through the event version constraint.

Unrelated streams can proceed concurrently. A lock-hash collision can make
two streams wait for each other. Their IDs and records are always compared
exactly. Outcomes count the stream ID, command ID, fingerprint, payload and the
normal 32-byte scalar allowance against the configured row limit. Physical
backup preserves command rows and their original history-scoped positions.
Logical event export contains events alone. Rebuild consumers must obtain a
consistent command inbox separately if they need to recover prior outcomes.

### Stream policy

`mnesis_store::inbox::PolicyInbox` uses migration 7 and the same exclusive
stream lock as command writes. Each combined read uses one repeatable-read
snapshot. A policy row holds a revision and up to 4,096 opaque bytes. The policy
byte budget includes the binary key, value and 32 bytes for scalar fields.
The receipt retains its existing byte budget. A fingerprint mismatch withholds
the outcome and receipt.

Legacy `Record` can still claim a command ID on a policy-bearing stream.
Legacy `Omit`, raw append and import can still advance the head without a policy
check. Route policy-sensitive operations through `PolicyInbox` and restrict
other write access to those streams. Policy issuers must use the adapter's CAS
so their updates share the stream lock and advance the revision.

Schema 6 → 7 is a breaking physical upgrade for 0.7.0. Stop all old clients,
verify a physical backup with the required WAL, then run `PostgresStore::migrate`
using the administrative pool. The new runtime requires schema 7, and 0.6.0
refuses it. Apply the grants below before resuming with compatible binaries.

Combined readers need `SELECT` on `mnesis.keys`, `mnesis.authorities`,
`mnesis.events` and `mnesis.inbox_policies`, alongside runtime-open grants.
Keyed reads also need `SELECT` on `mnesis.commands`. Guarded writers add policy
`SELECT` to the command writer grants. Issuers need `SELECT, INSERT,
UPDATE (revision, value)` on `mnesis.inbox_policies`, plus key `SELECT, INSERT`
and `USAGE` on `mnesis.keys_number_seq` for initialization. Legacy grants still
apply. Keep policy deletes and DDL out of runtime grants.

Migration 7 checks the schema-6 shape before creating the policy table, then
validates the final schema before committing the table and the migration record
together. A definite failure rolls back step 7. Earlier steps are committed
individually. After `CommitUnknown` or a canceled or timed-out migration, check
the installed migration records and schema from a fresh connection before
retrying or resuming. After a lost policy CAS reply, read the current revision
and value to reconcile.

A coherent physical backup carries policy, authority and receipts. For
rollback, stop clients, restore the verified schema-6 copy, and reopen with
0.6.0. Isolate queued commands, old authority holders and policy issuers from
the abandoned history before resuming. To retain later writes, repair forward.

## Aggregate snapshots

The `snapshot` feature implements `SnapshotStore<Vec<u8>, Version>`. Use the
existing `CodecSnapshotStore` and `Snapshotting` wrappers from `mnesis-store` for
typed aggregate state. This is an unconditional cache: the last committed pair
replaces the previous one, including an older version. Conditional projection
state uses the separate checkpoint capability below.

Migration3 installs the logged snapshot table regardless of compiled features.
Runtime cache writers need `SELECT, INSERT, UPDATE` on `mnesis.snapshots`, plus
the existing key lookup/insert and sequence grants. They need no key updates,
event rewrites or DDL. Startup validates all installed metadata in one brief
read-only database snapshot; canceling it releases that view.

State, schema and version are written in one transaction. A suppressed write is
an error and rolls back any new key. A schema mismatch
returns `Stale`; corrupted metadata is an error. The configured byte ceiling
counts ID, state and 32 scalar bytes. Stale or over-limit reads do not fetch the
body; writes reject over-limit input before beginning a transaction. Empty state
and the full nonzero unsigned version/schema ranges are supported.

`CommitUnknown` retains its SQLx cause, including through the codec wrapper.
Caller cancellation can follow an actual commit. Reload before making another
storage decision; aggregate cache failure never reverses an acknowledged event
append. Client SIGKILL and immediate primary restart recovery are tested for the
local profile above; complete release acceptance remains tracked by the PRD.

## Projection checkpoints

The `projection` feature implements `CheckpointStore<Vec<u8>, PgAllPos>`. Compose
the existing `CodecSnapshotStore` with `Projection` for typed state, exclusive
resume, and explicit rebuild. The consumer drives the loop.

Migration4 installs the logged checkpoint table even when the feature is absent.
Runtime checkpoint writers need `SELECT, INSERT, UPDATE` on `mnesis.checkpoints`,
plus the migration metadata and key lookup/insert/sequence grants above. They
need no key updates, event rewrites, checkpoint deletion, or DDL. Startup rejects
incompatible columns, scalar guards, references, logging, and table inheritance.
Repair a failed migration forward without replacing foreign objects or changing
applied checksums; supported upgrades preserve event positions and cached state.

Each conditional write replaces revision, schema, position, and state together.
Only one concurrent writer can advance a revision. Position must increase;
schema replacement requires explicit rebuild and never resets the revision.
Revision overflow rejects without changing storage. Aggregate caches and
checkpoints remain independent even when they use the same raw ID.

Reads return absent, stale, or one complete saved record; invalid metadata is an
error even for a stale schema. The byte ceiling counts ID, state, and 32 scalar
bytes, plus 16 history bytes (48 fixed bytes in total). Stale and over-limit reads omit the body; oversized writes reject before
opening a transaction. Empty state and full unsigned positions are supported.

Failed or canceled checkpoint persistence requires projection reload. A lost
COMMIT acknowledgement preserves `CommitUnknown` through the codec; a caller
timeout can follow a successful commit and never proves rollback or safe retry.
Reload the saved pair before continuing. Application command IDs, duplicate
detection, and controller worker fencing remain outside this adapter.

## State tables

`PostgresStore` implements `StateTableStore`: revisioned key/value rows with
optional expiry, stored beside the event log. The adapter never removes expired
rows; sweep them with `scan_expired_entries` and a batch of deletes. No feature
flag is required.

`EntryExpiry::AfterMs` and `ExpectedEntry::AbsentOrStoreExpired` use the server's
`clock_timestamp()` in UNIX milliseconds. Each commit reads it once, after its
last lock is granted, so writers on different machines agree on when a lease
ends. The adapter does not hold the reading steady when the server clock is set
back; a lease then lasts longer by that much.

Migration 8 installs `mnesis.state_entries`, its partial expiry index and
`mnesis.state_revision_seq`, and migration 9 configures aggressive per-table
autovacuum thresholds (`autovacuum_vacuum_scale_factor = 0.01`,
`autovacuum_vacuum_threshold = 200`, `autovacuum_analyze_scale_factor = 0.02`,
`autovacuum_analyze_threshold = 200`) on `mnesis.state_entries` so high-churn
TTL rows do not bloat scans over durable rows sharing the table. Runtime open
verifies that per-table autovacuum on `mnesis.state_entries` remains enabled and
at least as aggressive as those bounds. It does not check the server-level
setting, so keep `autovacuum = on` in the deployment configuration. Migration 9
sets those baseline values unconditionally: after migrating, reapply any stricter
thresholds configured on schema 8.

Rows reference their table by its number in `mnesis.keys`, as events, snapshots
and checkpoints do. A table's first put assigns that number. Reads, rejected
batches, and clears or deletes on an unwritten table never add a key. Keys are
kept after a table is emptied.

Every put takes the next sequence value, so a
revision is never reused, including after a delete. Rolled-back batches leave
gaps. When the sequence is exhausted, puts return
`TableRejection::RevisionOverflow` and deletes still work. Never restart the
sequence: that would let an old revision precondition match a new row.

Runtime roles that use state tables need these grants, alongside the
runtime-open grants above:

```sql
GRANT SELECT, INSERT ON mnesis.keys TO mnesis_runtime;
GRANT USAGE ON SEQUENCE mnesis.keys_number_seq TO mnesis_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON mnesis.state_entries TO mnesis_runtime;
GRANT USAGE ON SEQUENCE mnesis.state_revision_seq TO mnesis_runtime;
```

The event runtime profile already includes the two `mnesis.keys` grants.
Read-only users need only `SELECT` on `mnesis.keys` and `mnesis.state_entries`,
and reads work in read-only transactions. Other runtime roles need no new
grants; opening validates the installed shape from the catalog.

### Limits

`Limits::bytes` is the ceiling for one entry's key and value bytes, 16 MiB by
default. A larger put returns `TableRejection::EntryTooLarge` before any database
work. A stored entry above the ceiling returns `RowLimit` without transferring
its value. Pages also stop before `MAX_TABLE_SCAN_BYTES`; the server applies that
budget, so values outside the page are not transferred.

Every table ID up to 4,096 bytes works with every row key up to 1,024 bytes,
whatever their contents. The hash index on `mnesis.keys` stores no ID bytes, and
the Btree indexes hold the 8-byte table number instead of the ID.

### Locking

Each batch takes transaction advisory locks before its first read. A batch
touching up to 64 distinct keys locks those keys and shares its table with other
such batches. It locks a key it writes exclusively, and a key that only a
precondition names shared. Commits guarded by the same row, such as a shard
lease, therefore run together, while a commit that changes or creates that row
waits for them and they for it. Checking a row never writes or marks it. A batch
with more keys, or with a range delete, locks its whole
table. All locks for a transaction are taken in one global order, and missing
`mnesis.keys` rows are then created in byte order. Batches and atomic projection
commits therefore cannot deadlock with each other. Hash collisions can make
unrelated keys wait for each other; they never mix data. These locks protect only
writers that use the adapter, so do not modify the table with other SQL while
writers run.

**Rolling upgrade from 0.8.4:** lock ids are now the first eight bytes, little
endian, of a BLAKE3 hash (`mnesis.state_entries.lock.v1`), not PostgreSQL's own
record hash. Version 0.8.4 opens the same schema 9, so each commit takes the
0.8.4 id of every name as well, in the same single statement and ascending order.
State-table writers of both versions therefore exclude each other and can run
together during an upgrade. An 0.8.4 writer locks a key it only checks
exclusively, so it still waits for every commit that checks that key. A commit
holds two advisory locks per name: up to 130 for a batch of 64 keys.

Concurrent inserts of new rows into one table still allocate MultiXact ids: the
foreign key to `mnesis.keys` share-locks the table's row there. Replacing an
existing row and checking a precondition do not.

### Atomic projection commits

With `projection`, `AtomicProjectionStore<PgAllPos>` commits a checkpoint and any
number of table batches in one transaction. A rebuild can also clear tables;
clears run before batch preconditions are checked. Writers need the checkpoint
and state table grants. A rejected checkpoint, precondition or entry changes
nothing. After `CommitUnknown`, cancellation or a timeout, reload the checkpoint
and rows before continuing.

### Upgrading to schemas 8 and 9

Stop old clients, verify a physical backup, then run `PostgresStore::migrate` or
`PostgresStore::migrate_url` with the migration role. Schema 9 requires this
before runtime open, and older binaries refuse schema 9. The migration first
validates the installed predecessor, including the inbox policy table when
migration 7 is already applied and the state tables when migration 8 is. It then
commits the new objects, the autovacuum settings and their migration records
together. Logical event export does not include state tables;
physical backup does.

## Readable head

`AllWatermarkStore::await_readable_head` returns the last global position that is
safe to wait for. Every append completed before the call is at or below it, and no
later commit can appear at or below it. An empty log returns `None`.

The call waits for every transaction that already held a transaction ID when it
started, including unrelated ones in other databases on the same server. It polls
every 2 ms and holds no connection between polls. Bound it with a caller timeout;
canceling it changes nothing. Use the activity query under
[Diagnostics](#diagnostics) to find a transaction that is holding it back.

## Stream listing

The `export` feature implements `StreamLister`. Each event stream appears once;
keys used only by snapshots or projection checkpoints are absent. Binary IDs
remain unchanged. Empty listings terminate, and exhausted cursors stay exhausted.

Listing captures committed event membership when it opens. Streams committed
before capture remain visible even behind an unrelated active transaction;
streams created or first appended afterward are excluded from that listing.
Pages follow internal key order; callers should rely on the trait's unordered
enumeration contract. Immutable event rows preserve this view without retaining
a database transaction or connection between pages.

The existing `Limits` bound page rows and bytes; listing bytes count ID plus 32
scalar bytes. An oversized ID returns `RowLimit` without transferring its body,
then ends the cursor. Memory includes the bounded page and Postgres's captured
transaction visibility record, whose size depends on active transactions.

Listing and ordinary per-stream exports capture independent views. Their
composition does not guarantee a consistent multi-stream backup.

## Consistent export sessions

With `export`, use `ConsistentExporter::open_export_session` for a single view
covering listing and every stream read. The read-only repeatable-read transaction
is established before open returns. A later atomic multi-stream commit is wholly
absent, including streams read for the first time after that commit.

Each session holds one connection from the caller's pool and one task on the
existing Tokio runtime. The shared listener also holds a connection, so session
admission shares the pool's capacity and acquisition timeout with other work.
No connection is created outside that pool. One queued request and one active
request bound internal work; each cursor retains at most its configured row/byte
page. Callers own the number of cursors and their yielded envelopes.

A session pins native MVCC history and can delay vacuum reclamation. Choose a
short, sufficient nonzero lifetime. Expiration and Drop release the view without
another caller poll, including idle or blocked reads; closing the caller's pool
also stops session ownership. Explicit `close` waits for rollback and connection
cleanup, and requires dropping borrowed cursors first. An expired cursor returns
`ExportError::Expired` and ends; owned envelopes already yielded remain valid.

The transaction uses a local one-second `client_connection_check_interval`,
preserving a caller's shorter nonzero interval. This lets supported PostgreSQL
servers detect socket closure during blocked SQL. It does not shorten query
execution or change write settings, and it does not establish a recovery bound
for network failures hidden from the server's kernel. Lifecycle and recovery
profiles remain tracked in the completion PRD. Any export error means the backup
is incomplete; normal import still requires completed format-2 chunks.

Pauses between page requests can outlast the 30-second idle guard that `connect`
and `connect_with` add when the server default
`idle_in_transaction_session_timeout` is `0`. On those pools the read-only export
transaction raises its local timeout to cover `lifetime`; other sessions keep the
guard. An explicit nonzero operator timeout is preserved and can end an idle
export before `lifetime`, as can a timeout configured on a caller-supplied pool.

Compose the session with the existing `mnesis-store` CBOR feature. Keep listing
lazy, divide long streams into bounded batches, and reuse a fixed-capacity sink
for each `ChunkWriter`. Only `finish` produces a completed chunk. Choose batch
and sink limits that fit the configured maximum row, including encoding overhead;
sink exhaustion, source failure and cancellation invalidate that chunk.

Restore one bounded completed chunk at a time with `decode_chunk` and the existing
importer. Continuation chunks retain stream versions. `WholeChunk` applies to
each individual chunk; earlier completed chunks may already be committed when a
later chunk fails. Record the complete expected chunk inventory separately and
check it before declaring recovery complete: a valid chunk does not prove that
other files arrived. Apply the deployment's file flush, backup publication and
retention policy; `finish` does not sync a filesystem. Native tests cover
Postgres round trips, Fjall interchange after reopen, incomplete chunks, source
failure and cancellation. Logical restore rebuilds the existing projection
consumer, reopens its saved checkpoint and processes a later append. Operator
drills and physical projection restart acceptance remain in the PRD.

## History and recovery

`PgAllPos` contains a `History` identity and the transaction and sequence
components. Persist all three unchanged; reconstruct with
`PgAllPos::new(History::new(saved_bytes), saved_txid, saved_seq)`. Ordering and
exclusive resume apply within one history. Global reads and checkpoint writes
reject another history with `HistoryMismatch` before acquiring a connection.

Migration5 creates a 16-byte history identity, binds it to the native cluster
and database, and attaches it to existing checkpoint rows in the same migration
transaction. Migrations1–4 and their checksums remain unchanged. This is a
breaking adapter change for the next 0.x minor release: old binaries and the
two-argument constructor are incompatible. Stop old writers and save a verified
backup before upgrading. External two-number checkpoints have no saved identity;
verify their provenance before explicitly attaching the migrated store's identity.
Never attach a new identity merely to bypass a mismatch.

A coherent physical backup preserves the history, database identity, transaction
counter, events and checkpoint pairs. Native restore tests stop the source before
booting its copy, then verify state, exclusive resume and subsequent writes.
This does not establish cross-node failover or hardware power-loss guarantees.

Logical event reimport into a newly migrated database creates a new history and
assigns new positions. Rebuild projection state from those events. Copying native
`txid` values or old checkpoint pairs is unsupported: open rejects foreign
cluster/database bindings (`DatabaseHistory`) and event transaction IDs at or
above the native snapshot's upper bound (`FutureTransaction`). These checks
detect unsafe copies; they do not authenticate backups or repair arbitrary
administrative changes. Do not edit bindings, transaction counters or migration
metadata to force acceptance. Restore a verified coherent physical backup or
reimport events into a fresh history instead.

## Operator recovery drill

Choose the deployment's recovery point and recovery time objectives before
running this procedure. Record PostgreSQL/tool versions, storage, database
settings, backup start/end, the source cutoff and the time the recovered consumer
becomes ready. The [local measurements](../../docs/prds/postgres/recovery.md)
cover a small fixture. Replication, cross-node failover and storage power
loss require their own tested profiles.

For a physical drill, use the matching PostgreSQL tools and a compatible adapter
binary. Keep the source's `fsync` and local commit-flush settings appropriate for
its durability claim. Create a coherent backup with all required WAL:

```sh
pg_basebackup --checkpoint=fast --wal-method=stream \
  --dbname="$SOURCE_DSN" --pgdata="$RESTORE_DATA" || exit 1
pg_verifybackup --format=plain "$RESTORE_DATA" || exit 1
```

Verify the manifest, file checksums and required WAL before boot; do not use
checksum/WAL skip flags. Native verification supplements the actual restore.
Keep the backup's complete directory and WAL together. Record the source history
identity, migration versions/checksums and the application's saved projection
position/state before the handover. A successful copy command alone does not
prove that the application can recover.

During the controlled handover, stop source writers through their owning
controller and stop the old primary. Require successful waited shutdown, then
the exact native status for a stopped server; an inaccessible data directory
is a different error:

```sh
pg_ctl -D "$SOURCE_DATA" -m fast -w stop || exit 1
if pg_ctl -D "$SOURCE_DATA" status; then
  exit 1
else
  test "$?" -eq 3 || exit 1
fi
```

Configure the target's paths, ports, authentication and TLS for its isolated
deployment before starting it. Preserve the physical history and database
identity; never edit adapter bindings to pass validation. Boot the target with
`pg_ctl -D "$RESTORE_DATA" -w start`, then open the existing pool through
`PostgresStore::from_pool`. Verify migration checksums, history and the saved
projection pair. Reload the actual projection consumer, resume strictly after
its checkpoint, and exercise a new append and checkpoint advance before routing
application work to the target. Record the observed restored point and elapsed
time. A timeout during any write still requires reconciliation.

The executable drill uses independent private clusters, checks old-primary
shutdown before target startup, and verifies actual repository/projection
progress after recovery:

```sh
nix develop --command cargo nextest run -p mnesis-postgres --all-features \
  --test restore_tests --test-threads=1 --success-output immediate \
  -E 'test(physical_operator_drill_restarts_the_saved_projection_and_advances)'
```

Supply the integration `DATABASE_URL`; without it the native tests return early.
For a logical event restore, install/migrate a fresh target, validate the complete
chunk inventory, import completed chunks with explicit routing and atomicity,
and rebuild projection state from the new event history. Old source positions
cannot be resumed against that history. Logical event chunks do not carry the
source's snapshot caches, checkpoints or native migration tables.

Keep an independent inventory of every intended chunk and its source cutoff.
Before importing, check every inventory entry for existence, the selected file
size cap and successful normal decoding, one bounded chunk at a time. A valid
completion record in the remaining files cannot reveal an entirely missing
file. Keep verified files immutable while importing. This preflight does not
make a multi-chunk restore atomic: storage failure during import may leave prior
chunks committed under either policy.

Import reports describe progress committed by that request. A mismatch with
`reached: None` means that section committed nothing; the target may already
contain events. Inspect its history before reconciling. Partial salvage requires
an explicit choice, retention of producer/completion evidence, and examination
of corrupt blocks and the resulting per-stream report.

## Sustained workload

Run the native mixed-workload benchmark through the development shell:

```sh
nix develop --command cargo bench -p mnesis-postgres --bench soak --features projection
```

It creates a private local database and runs for 30 minutes. Sixteen writers and
sixteen consumers exercise listener reconnection, missed hints and restarts.
Each round checks order/state and reports known lock rejections; unknown outcomes
fail. Shutdown checks memory/backend release. `MNESIS_SOAK_SECONDS=10` is smoke
only. Allocation bytes measure client traffic, separately from memory/latency.

## Capacity measurements

Run the native matrix through the development shell:

```sh
nix develop --command cargo bench -p mnesis-postgres --bench capacity
```

Private databases cover 10k/100k/1m histories, 32/4096-byte payloads, short/long
streams, 1/16/128 clients, and independent/competing 1/8-event writes. Each case
has warmup and three windows with at least 100 samples. Latency includes model
checks; output also reports throughput, allocations, RSS, pools and query plans.
Read histories stay fixed; append reports include native row growth. Allocator
bytes and RSS are separate measurements. `MNESIS_CAPACITY_EVENTS=10000` limits
history sizes for a smoke run; it does not establish the full matrix or an SLO.
Run the compiled binary under the OS time tool for whole-command resource use.
See the [measured capacity profile](../../docs/prds/postgres/capacity.md) for
results, workload boundaries, ordinary/forced plan differences and saturation.
