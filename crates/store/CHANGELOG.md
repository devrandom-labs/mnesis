# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.9.0...mnesis-store-v0.9.1) - 2026-12-29

### Other

- release v0.9.0 ([#450](https://github.com/devrandom-labs/mnesis/pull/450))

## [0.9.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.8.5...mnesis-store-v0.9.0) - 2026-12-29

### Added

- [**breaking**] multi-table read-precondition batch commits, store-authoritative lease clocks, and provenance split (v0.9.0) ([#449](https://github.com/devrandom-labs/mnesis/pull/449))

## [0.8.5](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.8.4...mnesis-store-v0.8.5) - 2026-12-28

### Other

- release v0.8.4 ([#445](https://github.com/devrandom-labs/mnesis/pull/445))

## [0.8.4](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.8.3...mnesis-store-v0.8.4) - 2026-12-27

### Other

- release v0.8.4 ([#444](https://github.com/devrandom-labs/mnesis/pull/444))

## [0.8.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.8.2...mnesis-store-v0.8.3) - 2026-12-27

### Added

- *(store,inmemory,store-testing)* add StateTableStore, AtomicProjectionStore, and AllWatermarkStore ([#440](https://github.com/devrandom-labs/mnesis/pull/440))

## [0.8.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.8.1...mnesis-store-v0.8.2) - 2026-12-26

### Added

- *(store,postgres)* add projection skip/Arc delegation and sqlx-free PostgresStore lifecycle ([#437](https://github.com/devrandom-labs/mnesis/pull/437))

### Other

- release v0.8.1 ([#435](https://github.com/devrandom-labs/mnesis/pull/435))

## [0.8.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.8.0...mnesis-store-v0.8.1) - 2026-12-25

### Other

- release v0.8.1 ([#433](https://github.com/devrandom-labs/mnesis/pull/433))

## [0.8.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.7.0...mnesis-store-v0.8.0) - 2026-12-20

### Added

- *(store)* delegate SnapshotStore/CheckpointStore on Store<T> and Arc<T>, Encode/Decode on Arc<C>, and Clone/Copy on SerdeCodec ([#430](https://github.com/devrandom-labs/mnesis/pull/430))

## [0.7.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.6.0...mnesis-store-v0.7.0) - 2026-12-04

### Added

- *(store)* [**breaking**] add guarded inbox policy ([#427](https://github.com/devrandom-labs/mnesis/pull/427))

## [0.6.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.5.3...mnesis-store-v0.6.0) - 2026-12-04

### Added

- *(store)* commit commands under stream ownership and recover original receipts ([#424](https://github.com/devrandom-labs/mnesis/pull/424))

## [0.5.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.5.2...mnesis-store-v0.5.3) - 2026-10-20

### Other

- *(postgres)* complete capacity and acceptance evidence ([#407](https://github.com/devrandom-labs/mnesis/pull/407))

## [0.5.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.4.0...mnesis-store-v0.5.0) - 2026-10-19

### Added

- *(postgres)* enable verified TLS and prove runtime permissions ([#392](https://github.com/devrandom-labs/mnesis/pull/392))

### Fixed

- *(postgres)* bound replay and recover subscriptions ([#376](https://github.com/devrandom-labs/mnesis/pull/376))

### Other

- *(store)* read frame headers through bounded arrays ([#393](https://github.com/devrandom-labs/mnesis/pull/393))
- *(postgres)* verify backup routing and recovery failures ([#391](https://github.com/devrandom-labs/mnesis/pull/391))

## [0.4.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.3.1...mnesis-store-v0.4.0) - 2026-10-03

### Fixed

- [**breaking**] harden non-postgres contracts and retain audit regressions ([#373](https://github.com/devrandom-labs/mnesis/pull/373))

## [0.3.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.3.0...mnesis-store-v0.3.1) - 2026-08-14

### Fixed

- *(store)* close CQRS error protocols ([#366](https://github.com/devrandom-labs/mnesis/pull/366)) ([#367](https://github.com/devrandom-labs/mnesis/pull/367))

### Fixed

- Closed `ExecuteError` and `SagaError` CQRS protocols are now exhaustively
  matchable downstream, so adapters can preserve every failure domain without
  a wildcard panic or erasure ([#366](https://github.com/devrandom-labs/mnesis/issues/366)).

## [0.3.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.2.2...mnesis-store-v0.3.0) - 2026-08-14

### Other

- release v0.2.2 ([#362](https://github.com/devrandom-labs/mnesis/pull/362))

## [0.2.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.2.1...mnesis-store-v0.2.2) - 2026-08-13

### Other

- release v0.2.2 ([#361](https://github.com/devrandom-labs/mnesis/pull/361))

## [0.2.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.2.0...mnesis-store-v0.2.1) - 2026-07-30

### Added

- *(store)* tracing feature — inline spans at the facade seams ([#356](https://github.com/devrandom-labs/mnesis/pull/356))

## [0.2.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-store-v0.1.0...mnesis-store-v0.2.0) - 2026-07-28

### Added

- *(store)* builder-level metadata provider on the typed facade ([#344](https://github.com/devrandom-labs/mnesis/pull/344)) ([#354](https://github.com/devrandom-labs/mnesis/pull/354))
- *(store)* attributed projector fold — apply_attributed carries the $all StreamKey ([#345](https://github.com/devrandom-labs/mnesis/pull/345)) ([#353](https://github.com/devrandom-labs/mnesis/pull/353))
- *(store)* [**breaking**] read-your-writes — append/repository surface the $all position ([#330](https://github.com/devrandom-labs/mnesis/pull/330)) ([#343](https://github.com/devrandom-labs/mnesis/pull/343))
- *(kernel)* [**breaking**] Handle decides Option<Events> — a no-op is a decision ([#329](https://github.com/devrandom-labs/mnesis/pull/329)) ([#340](https://github.com/devrandom-labs/mnesis/pull/340))
- *(store)* [**breaking**] $all items carry their StreamKey ([#333](https://github.com/devrandom-labs/mnesis/pull/333)) ([#336](https://github.com/devrandom-labs/mnesis/pull/336))
- *(store)* generalize Projection stepper + PersistTrigger over $all positions ([#335](https://github.com/devrandom-labs/mnesis/pull/335))

### Fixed

- *(store)* audit hardening across store + adapters ([#347](https://github.com/devrandom-labs/mnesis/pull/347))

### Other

- *(store)* mutation gate for mnesis-store ([#352](https://github.com/devrandom-labs/mnesis/pull/352))
- Add CodSpeed continuous performance measurement ([#339](https://github.com/devrandom-labs/mnesis/pull/339))
- *(store)* centralize the append-version contract in the kernel ([#337](https://github.com/devrandom-labs/mnesis/pull/337))
- consolidate duplicated toy Counter domain into a shared crate ([#239](https://github.com/devrandom-labs/mnesis/pull/239)) ([#320](https://github.com/devrandom-labs/mnesis/pull/320))
