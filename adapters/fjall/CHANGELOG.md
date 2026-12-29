# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.9.0...mnesis-fjall-v0.9.1) - 2026-12-29

### Other

- release v0.9.0 ([#450](https://github.com/devrandom-labs/mnesis/pull/450))

## [0.9.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.8.5...mnesis-fjall-v0.9.0) - 2026-12-29

### Added

- [**breaking**] multi-table read-precondition batch commits, store-authoritative lease clocks, and provenance split (v0.9.0) ([#449](https://github.com/devrandom-labs/mnesis/pull/449))

### Other

- release v0.8.5 ([#447](https://github.com/devrandom-labs/mnesis/pull/447))

## [0.8.5](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.8.4...mnesis-fjall-v0.8.5) - 2026-12-28

### Other

- release v0.8.5 ([#446](https://github.com/devrandom-labs/mnesis/pull/446))

## [0.8.4](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.8.3...mnesis-fjall-v0.8.4) - 2026-12-27

### Added

- *(storage)* bound idle write transactions, state_entries autovacuum, and state_expiry compaction ([#443](https://github.com/devrandom-labs/mnesis/pull/443))

## [0.8.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.8.2...mnesis-fjall-v0.8.3) - 2026-12-27

### Added

- *(fjall)* implement StateTableStore, AtomicProjectionStore, and AllWatermarkStore ([#442](https://github.com/devrandom-labs/mnesis/pull/442))

### Other

- release v0.8.2 ([#438](https://github.com/devrandom-labs/mnesis/pull/438))

## [0.8.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.8.1...mnesis-fjall-v0.8.2) - 2026-12-26

### Other

- release v0.8.2 ([#436](https://github.com/devrandom-labs/mnesis/pull/436))

## [0.8.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.8.0...mnesis-fjall-v0.8.1) - 2026-12-25

### Other

- release v0.8.0 ([#432](https://github.com/devrandom-labs/mnesis/pull/432))

## [0.8.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.7.0...mnesis-fjall-v0.8.0) - 2026-12-20

### Other

- release v0.8.0 ([#431](https://github.com/devrandom-labs/mnesis/pull/431))

## [0.7.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.6.0...mnesis-fjall-v0.7.0) - 2026-12-04

### Added

- *(store)* [**breaking**] add guarded inbox policy ([#427](https://github.com/devrandom-labs/mnesis/pull/427))

### Upgrading from 0.6.0

Stop every process using the store and verify a physical copy of the layout-2
directory. Open it once with the original `AllIndex` mode and
`FjallStore::builder(path).all_index(mode).upgrade_layout(true).open()`.
Keep the same index mode on routine 0.7.0 opens and remove
`upgrade_layout(true)`. Version 0.6.0 refuses layout 3.

To roll back, stop all users and restore the verified layout-2 copy before
reopening with 0.6.0. Isolate queued commands, old authority holders and
policy issuers from the abandoned history. Repair forward to retain writes
made after the upgrade. [Storage and recovery](README.md#stream-policy-and-rollback)

## [0.6.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.5.3...mnesis-fjall-v0.6.0) - 2026-12-04

### Added

- *(store)* commit commands under stream ownership and recover original receipts ([#424](https://github.com/devrandom-labs/mnesis/pull/424))

### Other

- release v0.5.3 ([#408](https://github.com/devrandom-labs/mnesis/pull/408))

## [0.5.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.5.2...mnesis-fjall-v0.5.3) - 2026-10-20

### Other

- release v0.5.3 ([#404](https://github.com/devrandom-labs/mnesis/pull/404))

## [0.5.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.5.0...mnesis-fjall-v0.5.1) - 2026-10-19

### Other

- release v0.5.0 ([#400](https://github.com/devrandom-labs/mnesis/pull/400))

## [0.5.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.4.0...mnesis-fjall-v0.5.0) - 2026-10-19

### Other

- release v0.5.0 ([#378](https://github.com/devrandom-labs/mnesis/pull/378))

## [0.4.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.3.1...mnesis-fjall-v0.4.0) - 2026-10-03

### Fixed

- [**breaking**] harden non-postgres contracts and retain audit regressions ([#373](https://github.com/devrandom-labs/mnesis/pull/373))

## [0.2.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.2.1...mnesis-fjall-v0.2.2) - 2026-08-13

### Other

- release v0.2.1 ([#360](https://github.com/devrandom-labs/mnesis/pull/360))

## [0.2.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.2.0...mnesis-fjall-v0.2.1) - 2026-08-13

### Other

- release v0.2.1 ([#357](https://github.com/devrandom-labs/mnesis/pull/357))

## [0.2.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-fjall-v0.1.0...mnesis-fjall-v0.2.0) - 2026-07-28

### Added

- *(store)* [**breaking**] read-your-writes — append/repository surface the $all position ([#330](https://github.com/devrandom-labs/mnesis/pull/330)) ([#343](https://github.com/devrandom-labs/mnesis/pull/343))
- *(store)* [**breaking**] $all items carry their StreamKey ([#333](https://github.com/devrandom-labs/mnesis/pull/333)) ([#336](https://github.com/devrandom-labs/mnesis/pull/336))

### Fixed

- *(store)* audit hardening across store + adapters ([#347](https://github.com/devrandom-labs/mnesis/pull/347))

### Other

- Add CodSpeed continuous performance measurement ([#339](https://github.com/devrandom-labs/mnesis/pull/339))
- *(store)* centralize the append-version contract in the kernel ([#337](https://github.com/devrandom-labs/mnesis/pull/337))
