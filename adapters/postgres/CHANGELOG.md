# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.9.0...mnesis-postgres-v0.9.1) - 2026-12-29

### Other

- release v0.9.0 ([#450](https://github.com/devrandom-labs/mnesis/pull/450))

## [0.9.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.8.5...mnesis-postgres-v0.9.0) - 2026-12-29

### Added

- [**breaking**] multi-table read-precondition batch commits, store-authoritative lease clocks, and provenance split (v0.9.0) ([#449](https://github.com/devrandom-labs/mnesis/pull/449))

### Other

- release v0.8.5 ([#447](https://github.com/devrandom-labs/mnesis/pull/447))

## [0.8.5](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.8.4...mnesis-postgres-v0.8.5) - 2026-12-28

### Other

- release v0.8.5 ([#446](https://github.com/devrandom-labs/mnesis/pull/446))

## [0.8.4](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.8.3...mnesis-postgres-v0.8.4) - 2026-12-27

### Added

- *(storage)* bound idle write transactions, state_entries autovacuum, and state_expiry compaction ([#443](https://github.com/devrandom-labs/mnesis/pull/443))

## [0.8.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.8.2...mnesis-postgres-v0.8.3) - 2026-12-27

### Added

- *(postgres)* implement StateTableStore, AtomicProjectionStore, and AllWatermarkStore ([#441](https://github.com/devrandom-labs/mnesis/pull/441))

## [0.8.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.8.1...mnesis-postgres-v0.8.2) - 2026-12-26

### Added

- *(store,postgres)* add projection skip/Arc delegation and sqlx-free PostgresStore lifecycle ([#437](https://github.com/devrandom-labs/mnesis/pull/437))

## [0.8.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.8.0...mnesis-postgres-v0.8.1) - 2026-12-25

### Other

- release v0.8.0 ([#432](https://github.com/devrandom-labs/mnesis/pull/432))

## [0.8.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.7.0...mnesis-postgres-v0.8.0) - 2026-12-20

### Other

- release v0.8.0 ([#431](https://github.com/devrandom-labs/mnesis/pull/431))

## [0.7.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.6.0...mnesis-postgres-v0.7.0) - 2026-12-04

### Added

- *(store)* [**breaking**] add guarded inbox policy ([#427](https://github.com/devrandom-labs/mnesis/pull/427))

### Upgrading from 0.6.0

Drain writes, stop old clients and verify a physical backup of schema 6 with
the required WAL. Run `PostgresStore::migrate` as the administrator. After
an uncertain result, check the installed migrations and schema from a fresh
connection. Apply the grants for policy readers, guarded writers and issuers,
then open the store with the 0.7.0 runtime role and resume clients.
Version 0.6.0 refuses schema 7. [Migration and grants](README.md#stream-policy)

To roll back, stop clients and restore the verified schema-6 backup before
reopening with 0.6.0. Isolate queued commands, old authority holders and
policy issuers from the abandoned history. Repair forward to retain writes
made after the upgrade.

## [0.6.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.5.3...mnesis-postgres-v0.6.0) - 2026-12-04

### Added

- *(store)* commit commands under stream ownership and recover original receipts ([#424](https://github.com/devrandom-labs/mnesis/pull/424))

### Breaking changes

PostgreSQL schema 6 is required by 0.6.0. Binaries using 0.5.3 reject
schema 6, so schedule a maintenance window for the upgrade.

1. Pause incoming work, drain in-flight writes and stop all 0.5.3 processes that
   use the store. Take and verify a coherent physical backup of schema 5 with
   its required WAL. Follow the [operator recovery drill](README.md#operator-recovery-drill).
2. Using 0.6.0, run `PostgresStore::migrate(&migration_pool).await` with the
   administrative role. Keep existing runtime grants. Only command writers
   additionally need `SELECT, INSERT` on `mnesis.commands` and
   `SELECT, INSERT, UPDATE (epoch)` on `mnesis.authorities`.
3. Deploy 0.6.0 binaries, verify that the store opens with the runtime role,
   then resume incoming work.

To roll back, stop 0.6.0 processes, restore the verified pre-upgrade physical
backup under maintenance, then start 0.5.3. Restoring that backup discards
subsequent writes. If those writes must be retained, repair forward on schema 6.

## [0.5.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.5.2...mnesis-postgres-v0.5.3) - 2026-10-20

### Other

- *(postgres)* complete capacity and acceptance evidence ([#407](https://github.com/devrandom-labs/mnesis/pull/407))
- *(postgres)* measure sustained work and operator recovery ([#405](https://github.com/devrandom-labs/mnesis/pull/405))

## [0.5.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.5.1...mnesis-postgres-v0.5.2) - 2026-10-19

### Added

- *(postgres)* trace operational progress and transaction outcomes ([#402](https://github.com/devrandom-labs/mnesis/pull/402))

- Optional tracing for listener recovery, bounded scans, fallback rescans and
  transaction outcomes, with fixed labels and argument-free operation spans.

## [0.5.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.4.0...mnesis-postgres-v0.5.0) - 2026-10-19

### Added

- *(postgres)* enforce the local durable write profile ([#395](https://github.com/devrandom-labs/mnesis/pull/395))
- *(postgres)* enable verified TLS and prove runtime permissions ([#392](https://github.com/devrandom-labs/mnesis/pull/392))
- *(postgres)* [**breaking**] bind resume positions to their event history ([#387](https://github.com/devrandom-labs/mnesis/pull/387))
- *(postgres)* retain finite consistent export views ([#385](https://github.com/devrandom-labs/mnesis/pull/385))
- *(postgres)* enumerate committed event streams ([#384](https://github.com/devrandom-labs/mnesis/pull/384))
- *(postgres)* persist projection checkpoints ([#383](https://github.com/devrandom-labs/mnesis/pull/383))
- *(postgres)* persist aggregate snapshots ([#382](https://github.com/devrandom-labs/mnesis/pull/382))
- *(postgres)* commit atomic imports across streams ([#381](https://github.com/devrandom-labs/mnesis/pull/381))
- *(postgres)* add explicit validated schema migrations ([#379](https://github.com/devrandom-labs/mnesis/pull/379))

### Fixed

- *(postgres)* bound runtime migration metadata reads ([#398](https://github.com/devrandom-labs/mnesis/pull/398))
- *(postgres)* use native lengths for row limits ([#396](https://github.com/devrandom-labs/mnesis/pull/396))
- *(postgres)* preserve stream identities across caller query names ([#394](https://github.com/devrandom-labs/mnesis/pull/394))
- *(postgres)* preserve global ordering across caller search paths ([#388](https://github.com/devrandom-labs/mnesis/pull/388))
- *(postgres)* preserve full event values and binary identities ([#380](https://github.com/devrandom-labs/mnesis/pull/380))
- *(postgres)* preserve uncertain commit outcomes ([#377](https://github.com/devrandom-labs/mnesis/pull/377))
- *(postgres)* bound replay and recover subscriptions ([#376](https://github.com/devrandom-labs/mnesis/pull/376))

### Other

- *(postgres)* verify backup routing and recovery failures ([#391](https://github.com/devrandom-labs/mnesis/pull/391))
- *(postgres)* verify physical backup and consumer recovery ([#390](https://github.com/devrandom-labs/mnesis/pull/390))
- *(postgres)* verify bounded backups and projection recovery ([#389](https://github.com/devrandom-labs/mnesis/pull/389))

### Added

- Native pool, statement and lock deadline coverage, including startup,
  rollback of staged inserts, and shutdown during permanent server unavailability.
- Native durability checks before opening, migration and write acknowledgement,
  preserving configured commit modes and uncertain transaction finalization.
- Finite consistent export sessions with one native view across listing and
  stream reads, bounded pages, and cleanup on expiry, Drop, or caller pool close.
- Bounded event-only stream listing with frozen committed visibility, binary IDs,
  released pool connections, and native allocation/visibility regressions.
- Projection checkpoints with revision CAS, atomic state/position replacement,
  explicit rebuild, bounded reads, and preserved commit uncertainty.
- Migration4 and native coverage for projection consumers, concurrent writers,
  cancellation, client termination, restricted roles, and upgrade repair.

### Fixed

- Bound runtime migration metadata reads while preserving exact checksum and
  unsupported-version rejection.
- Application `octet_length` functions cannot bypass event, stream-ID, snapshot
  or checkpoint row byte limits.

## [0.4.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.3.1...mnesis-postgres-v0.4.0) - 2026-10-03

### Fixed

- [**breaking**] harden non-postgres contracts and retain audit regressions ([#373](https://github.com/devrandom-labs/mnesis/pull/373))

## [0.2.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.2.1...mnesis-postgres-v0.2.2) - 2026-08-13

### Other

- release v0.2.1 ([#360](https://github.com/devrandom-labs/mnesis/pull/360))

## [0.2.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.2.0...mnesis-postgres-v0.2.1) - 2026-08-13

### Other

- release v0.2.1 ([#357](https://github.com/devrandom-labs/mnesis/pull/357))

## [0.2.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-postgres-v0.1.0...mnesis-postgres-v0.2.0) - 2026-07-28

### Added

- *(store)* [**breaking**] read-your-writes — append/repository surface the $all position ([#330](https://github.com/devrandom-labs/mnesis/pull/330)) ([#343](https://github.com/devrandom-labs/mnesis/pull/343))
- *(store)* [**breaking**] $all items carry their StreamKey ([#333](https://github.com/devrandom-labs/mnesis/pull/333)) ([#336](https://github.com/devrandom-labs/mnesis/pull/336))

### Fixed

- *(store)* audit hardening across store + adapters ([#347](https://github.com/devrandom-labs/mnesis/pull/347))

### Other

- *(store)* centralize the append-version contract in the kernel ([#337](https://github.com/devrandom-labs/mnesis/pull/337))
