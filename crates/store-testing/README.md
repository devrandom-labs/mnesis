# mnesis-store-testing

The **executable conformance kit** for [Mnesis](https://github.com/devrandom-labs/mnesis) store adapters — the store contract as a runnable test suite. Writing a `RawEventStore + WakeSource` adapter? This crate pins what "correct" means: inclusive vs. exclusive read bounds, conflict rejection with nothing landing, catch-up→live ordering, lost-wakeup defense.

## Quickstart

Add as a **dev-dependency** and invoke the macros over a factory that yields a fresh store per test:

```toml
[dev-dependencies]
mnesis-store-testing = "0.9"
```

```rust
mnesis_store_testing::conformance! {
    factory: || async { (MyStore::new(), ()) },
}
```

The conformance macros include `conformance!` (core matrix), `conformance_command_inbox!` (ownership, retries and receipts), `conformance_atomic_append!`, `conformance_snapshot!`, `conformance_lifecycle!` (persistent adapters), `conformance_state_table!`, `conformance_table_batches!` (several state tables in one commit) and `conformance_commit_certainty!` (a call reported `NotApplied` changed nothing and can be repeated). Each generates one named `#[tokio::test]` per check. The crate docs carry the full **writing-a-store-adapter guide**.

## Suites that need a service

Pass `gate:` to skip without the service and to fail where it is required:

```rust
use mnesis_store_testing::{Gate, env_gate};

fn database() -> Gate {
    env_gate("DATABASE_URL", "REQUIRE_DATABASE")
}

mnesis_store_testing::conformance! {
    factory: open_fresh,
    gate: database,
}
```

A run without `DATABASE_URL` skips. With `REQUIRE_DATABASE` set, as a CI job should, it panics instead, so a job that lost its service cannot report success.

## Features

| Feature | Adds |
|---------|------|
| `snapshot` | `SnapshotStore` and commit certainty checks |
| `atomic-append` | `AtomicAppend` conformance checks |

## MSRV & stability

MSRV **1.99**. Ships in the **0.x tier** (testing surface iterates faster than the frozen kernel). See [STABILITY.md](../../STABILITY.md).

## License

Licensed under your choice of [MIT](../../LICENSE-MIT) or [Apache-2.0](../../LICENSE-APACHE).
