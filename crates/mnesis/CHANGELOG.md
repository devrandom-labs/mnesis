# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.9.0...mnesis-v0.9.1) - 2026-12-29

### Other

- release v0.9.0 ([#450](https://github.com/devrandom-labs/mnesis/pull/450))

## [0.9.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.8.5...mnesis-v0.9.0) - 2026-12-29

### Added

- [**breaking**] multi-table read-precondition batch commits, store-authoritative lease clocks, and provenance split (v0.9.0) ([#449](https://github.com/devrandom-labs/mnesis/pull/449))

## [0.8.5](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.8.4...mnesis-v0.8.5) - 2026-12-28

### Other

- release v0.8.4 ([#445](https://github.com/devrandom-labs/mnesis/pull/445))

## [0.8.4](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.8.3...mnesis-v0.8.4) - 2026-12-27

### Other

- release v0.8.4 ([#444](https://github.com/devrandom-labs/mnesis/pull/444))

## [0.8.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.8.2...mnesis-v0.8.3) - 2026-12-27

### Other

- release v0.8.2 ([#438](https://github.com/devrandom-labs/mnesis/pull/438))

## [0.8.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.8.1...mnesis-v0.8.2) - 2026-12-26

### Other

- release v0.8.2 ([#436](https://github.com/devrandom-labs/mnesis/pull/436))

## [0.8.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.8.0...mnesis-v0.8.1) - 2026-12-25

### Other

- release v0.8.0 ([#432](https://github.com/devrandom-labs/mnesis/pull/432))

## [0.8.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.7.0...mnesis-v0.8.0) - 2026-12-20

### Other

- release v0.8.0 ([#431](https://github.com/devrandom-labs/mnesis/pull/431))

## [0.7.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.6.0...mnesis-v0.7.0) - 2026-12-04

Updated the optional derive dependency to `mnesis-macros` 0.7.0.

## [0.6.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.5.3...mnesis-v0.6.0) - 2026-12-04

### Other

- release v0.5.3 ([#408](https://github.com/devrandom-labs/mnesis/pull/408))

## [0.5.3](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.5.2...mnesis-v0.5.3) - 2026-10-20

### Other

- release v0.5.3 ([#404](https://github.com/devrandom-labs/mnesis/pull/404))

## [0.5.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.5.0...mnesis-v0.5.1) - 2026-10-19

### Other

- release v0.5.0 ([#400](https://github.com/devrandom-labs/mnesis/pull/400))

## [0.5.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.4.0...mnesis-v0.5.0) - 2026-10-19

### Other

- release v0.5.0 ([#378](https://github.com/devrandom-labs/mnesis/pull/378))

## [0.4.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.3.1...mnesis-v0.4.0) - 2026-10-03

### Fixed

- [**breaking**] harden non-postgres contracts and retain audit regressions ([#373](https://github.com/devrandom-labs/mnesis/pull/373))

## [0.3.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.2.2...mnesis-v0.3.0) - 2026-08-14

### Fixed

- *(mnesis)* [**breaking**] default to no_std and stop release recursion ([#364](https://github.com/devrandom-labs/mnesis/pull/364)) ([#365](https://github.com/devrandom-labs/mnesis/pull/365))

## [0.2.2](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.2.1...mnesis-v0.2.2) - 2026-08-13

### Other

- release v0.2.1 ([#360](https://github.com/devrandom-labs/mnesis/pull/360))

## [0.2.1](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.2.0...mnesis-v0.2.1) - 2026-08-13

### Other

- release v0.2.1 ([#357](https://github.com/devrandom-labs/mnesis/pull/357))

## [0.2.0](https://github.com/devrandom-labs/mnesis/compare/mnesis-v0.1.0...mnesis-v0.2.0) - 2026-07-28

### Added

- *(store)* [**breaking**] read-your-writes — append/repository surface the $all position ([#330](https://github.com/devrandom-labs/mnesis/pull/330)) ([#343](https://github.com/devrandom-labs/mnesis/pull/343))
- *(kernel)* [**breaking**] Handle decides Option<Events> — a no-op is a decision ([#329](https://github.com/devrandom-labs/mnesis/pull/329)) ([#340](https://github.com/devrandom-labs/mnesis/pull/340))

### Other

- mutation-testing and fuzzing gates (bombay + cesr parity) ([#350](https://github.com/devrandom-labs/mnesis/pull/350))
- Add CodSpeed continuous performance measurement ([#339](https://github.com/devrandom-labs/mnesis/pull/339))
- consolidate duplicated toy Counter domain into a shared crate ([#239](https://github.com/devrandom-labs/mnesis/pull/239)) ([#320](https://github.com/devrandom-labs/mnesis/pull/320))
