//! The executable conformance kit for `mnesis-store` adapters — and the guide
//! to writing one (issue #281).
//!
//! Every store adapter (`mnesis-inmemory`, `mnesis-fjall`, `mnesis-postgres`,
//! and any future one) implements the same seam:
//! [`RawEventStore`](mnesis_store::store::RawEventStore) +
//! [`WakeSource`](mnesis_store::wake::WakeSource), optionally `AtomicAppend`
//! and [`SnapshotStore`](mnesis_store::state::SnapshotStore). That seam has
//! a contract that goes well beyond "the trait compiles" — inclusive vs.
//! exclusive read bounds, optimistic-conflict rejection, subscription
//! catch-up→live ordering, concurrent-writer linearizability. This crate
//! pins that contract as **runnable checks**, organized into four
//! cross-cutting categories (CLAUDE.md rule 7) plus opt-in capability
//! modules:
//!
//! - [`sequence`] — multi-step protocol: append/read round-trips, optimistic
//!   conflict + retry, `$all` ordering and resume, subscription
//!   catch-up-then-live.
//! - [`boundary`] — defensive inputs: version gaps, wrong first version,
//!   metadata absent vs. present, max-length event types, prefix-colliding
//!   stream ids.
//! - [`linearizability`] — concurrent writers: single-winner on a contended
//!   stream, all-land on distinct streams, wake-after-idle, the
//!   `CaughtUp`-boundary race.
//! - [`lifecycle`] — close → reopen (persistent adapters only): events,
//!   the `$all` watermark, and conflict state all survive a reopen.
//! - [`atomic`] (feature `atomic-append`) — `AtomicAppend`: multi-stream
//!   commits are all-or-nothing.
//! - [`snapshot`] (feature `snapshot`) — `SnapshotStore`: state and position
//!   commit/hydrate atomically together, and a schema bump reads back
//!   `Stale`, never decode garbage.
//! - [`policy`] — `PolicyInbox`: consistent point observations, policy
//!   replacement, write fences and recovery using the existing command ledger.
//! - [`table`] — [`StateTableStore`](mnesis_store::table::StateTableStore),
//!   [`AtomicProjectionStore`](mnesis_store::table::AtomicProjectionStore), and
//!   [`AllWatermarkStore`](mnesis_store::store::AllWatermarkStore): operational
//!   key/value tables with ABA-free revisions and optional expiry, atomic
//!   checkpoint-plus-table projection commits, and the settled `$all`
//!   readable-head barrier.
//!
//! The rest of this page is the **writing-a-store-adapter guide**. Sections
//! 1–4 restate the seam's contract in one place (the trait docs in
//! `mnesis-store` remain the normative source; follow the links); section 5
//! shows how to prove an implementation with the kit; section 6 lists the
//! pinned ambiguities that trip up new adapters. It assumes no knowledge of
//! the shipped adapters — you never need to read `mnesis-fjall` or
//! `mnesis-postgres` source.
//!
//! # What you implement
//!
//! One store type implements two mandatory traits.
//!
//! [`RawEventStore`](mnesis_store::store::RawEventStore) — bytes in, bytes
//! out. The adapter never sees typed events or codecs; the repository facade
//! encodes into [`PendingEnvelope`](mnesis_store::envelope::PendingEnvelope)s
//! before calling you. You supply:
//!
//! - `type Error` — your own error type, implementing
//!   [`StoreError`](mnesis_store::StoreError): `core::error::Error + Send +
//!   Sync + 'static` plus `provenance`, an exhaustive match that answers
//!   `NotApplied` only for a failure you can prove changed nothing and can pass
//!   by itself. Build `AppendError` and its siblings with their `from_store`,
//!   which picks the variant from that answer. Keep the type distinct from
//!   `mnesis-store`'s facade error types; the facade wraps yours, and a shared
//!   type would double-wrap.
//! - `type Stream` — the per-stream read cursor: an owned, `'static`,
//!   `Send` `futures::Stream` with
//!   `Item = Result<PersistedEnvelope, Self::Error>` (the
//!   [`EventStream`](mnesis_store::stream::EventStream) marker bound).
//! - `type AllPosition` — your store-local `$all` resume position: any
//!   `Copy + Ord + Send + Sync + Debug + 'static` type implementing
//!   [`AllPosition`](mnesis_store::store::AllPosition). A scalar sequence
//!   for an embedded store, a commit-ordered composite for a concurrent SQL
//!   store. It is never carried on the envelope; it rides only on `$all`
//!   items. `mnesis-store` ships no scalar impl, and the orphan rule blocks
//!   `impl AllPosition for u64` in your crate — define a local newtype:
//!   `struct MyPos(u64); impl AllPosition for MyPos {}` (plus the derives
//!   the supertraits need).
//! - `type AllStream` — the all-streams read cursor: an owned, `'static`,
//!   `Send` `futures::Stream` with
//!   `Item = Result<(Self::AllPosition, StreamKey, PersistedEnvelope), Self::Error>`
//!   — every item is tagged with its position AND the origin
//!   [`StreamKey`](mnesis_store::StreamKey) (stream attribution is a store
//!   guarantee — a `$all` consumer routes without decoding the payload). The
//!   per-stream `read_stream` does NOT stamp the id: there it is the query
//!   argument, so re-stamping it on every item would be redundant.
//! - Make both stream types `Unpin`. The trait imposes no such bound, but
//!   the subscription path
//!   ([`Subscription`](mnesis_store::subscription::Subscription)) requires it.
//! - Three methods — [`append`](mnesis_store::store::RawEventStore::append),
//!   [`read_stream`](mnesis_store::store::RawEventStore::read_stream),
//!   [`read_all`](mnesis_store::store::RawEventStore::read_all) — whose
//!   contracts are the next two sections.
//!
//! [`WakeSource`](mnesis_store::wake::WakeSource) — how live subscriptions
//! learn that a commit landed. See "The wake contract" below.
//!
//! Optional capability traits, each with its own kit module:
//!
//! - `AtomicAppend` (at `mnesis_store::import::AtomicAppend`, behind
//!   `mnesis-store`'s `import` feature) — commit several per-stream runs in
//!   **one** transaction, all-or-nothing; the primitive bulk import needs.
//!   Each write's `expected_version` is validated against the target's
//!   **running** head (counting earlier writes to the same target inside the
//!   batch); any mismatch aborts the whole transaction with
//!   `AtomicAppendError::Conflict { index, actual }`, and on any failure
//!   **no** write is applied. On success return the **highest** `AllPosition`
//!   the transaction committed across every stream (`Option`, `None` iff
//!   `writes` is empty) — the whole-batch read-your-writes token; unlike
//!   `append`, an empty `writes` is a legitimate no-op here, hence `Option`.
//! - [`SnapshotStore<Vec<u8>, P>`](mnesis_store::state::SnapshotStore) —
//!   atomic persistence of derived state plus the position it was folded to
//!   (`hydrate` / `commit`). Byte-level: `S = Vec<u8>`; typed state is a
//!   codec bridge upstream, not your concern. Two useful instantiations:
//!   `P = Version` (aggregate snapshots) and `P =` your `AllPosition`
//!   (projection checkpoints). `hydrate` returns the three-state
//!   [`Hydrated`](mnesis_store::state::Hydrated) — `Absent` (never saved),
//!   `Stale` (saved under a different schema version; the caller rebuilds),
//!   `Found` (position + state). State and position commit **together**: the
//!   trait has no "save state alone", and your implementation must persist
//!   the pair atomically so a half-write is unrepresentable.
//! - [`StateTableStore`](mnesis_store::table::StateTableStore) — mutable,
//!   non-event-sourced operational tables beside the event log. Every `Put`
//!   assigns a strictly increasing store-wide `NonZeroU64` revision that is
//!   never reused across deletes, distinct tables, or reopens (gaps after
//!   rolled-back transactions are permitted). Keys are ordered as unsigned
//!   `[u8]` (`1..=MAX_TABLE_KEY_LEN`), table ids are validated to
//!   `1..=MAX_TABLE_ID_LEN` across all four methods, scans stop at the row
//!   limit or before exceeding `MAX_TABLE_SCAN_BYTES` (always yielding at least
//!   one matching row and `next_after = None` when no matching rows remain),
//!   and `scan_expired_entries` yields rows with `expires_at <= as_of` in
//!   ascending `(expires_at, key)` order.
//! - [`AtomicProjectionStore<P>`](mnesis_store::table::AtomicProjectionStore) —
//!   commits a conditional [`CheckpointWrite`](mnesis_store::checkpoint::CheckpointWrite)
//!   together with optional `tables_to_clear` (valid only under
//!   `CheckpointMode::Rebuild`, cleared *before* evaluating `tables`
//!   preconditions) and multiple `ScopedTableBatch`es in one ACID transaction.
//! - [`AllWatermarkStore`](mnesis_store::store::AllWatermarkStore) —
//!   `await_readable_head` returns `None` on an empty store and otherwise
//!   returns a settled `AllPosition` covering every append completed before the
//!   call, waiting out any overlapping lower-position transaction so no event
//!   can ever become visible at or below the returned head afterwards.
//!
//! Consumers never call you directly — they go through the `Store<S>`
//! handle, repositories, and subscriptions, all generic over the seam.
//! Implement the traits and everything above them works.
//!
//! ## Storing an event
//!
//! `append` hands you a [`PendingBatch`](mnesis_store::PendingBatch) — a
//! **non-empty** run of `PendingEnvelope`s (`batch.first()`, `batch.last()`,
//! `batch.iter()`, `batch.len()` which is `NonZeroUsize`) — and reads must hand back
//! [`PersistedEnvelope`](mnesis_store::envelope::PersistedEnvelope)s. The
//! supported recipe is the canonical wire frame: persist, per event, the
//! `Version` (from `PendingEnvelope::version()`) plus the output of
//! [`encode_frame`](mnesis_store::wire::encode_frame):
//!
//! ```ignore
//! let frame = mnesis_store::wire::encode_frame(
//!     env.schema_version_value(),
//!     &env.event_type_value(),
//!     &env.payload_value(),
//!     env.metadata_value().as_ref(),
//! )?; // EncodedFrame { value: Bytes, offsets: FrameOffsets }
//! ```
//!
//! Store `frame.value` (one contiguous `Bytes` buffer), `frame.offsets`,
//! and the `SchemaVersion`; on read, rebuild with
//! [`PersistedEnvelope::try_new`](mnesis_store::envelope::PersistedEnvelope::try_new)
//! `(version, value, schema_version, offsets.event_type, offsets.payload,
//! offsets.metadata)`. The frame lands the payload on a 16-byte boundary
//! inside the buffer — an invariant zero-copy codecs (rkyv, POD) rely on. A
//! custom storage layout is allowed, but then payload alignment and field
//! re-validation are on you.
//!
//! # The append contract
//!
//! [`append(id, expected_version, envelopes)`](mnesis_store::store::RawEventStore::append)
//! is optimistic concurrency:
//!
//! - `expected_version` is the stream head the caller last saw: `None` = a
//!   fresh stream with no events, `Some(v)` = the head is exactly `v`.
//!   Compare it against the stream's **actual** current head; on mismatch
//!   return [`AppendError::Conflict`](mnesis_store::error::AppendError)
//!   carrying the stream id, the caller's expectation, and the actual head —
//!   the caller reloads from `actual` and retries. The diagnostic id field
//!   is `mnesis::ErrorId`, built truncation-aware from the key's `Display`:
//!   `stream_id: ErrorId::from_display(id)`.
//! - The head check and the event insertion **must** be one atomic step (a
//!   transaction, CAS, or a lock). A check-then-insert with a window between
//!   lets a concurrent writer slip in and corrupt the stream; the kit's
//!   linearizability checks race real writers at exactly this seam.
//! - Envelope versions must run strictly sequentially from
//!   `expected_version + 1` (from `1` when `None`). A gap, duplicate, or
//!   out-of-order batch is rejected in the `Conflict` domain — and
//!   **nothing** lands: a rejected append leaves the store byte-identical,
//!   per-stream and `$all` alike. In that `Conflict`, `expected` is the
//!   caller's stated expectation and `actual` is the store's current head —
//!   the fields describe the head disagreement, never the malformed batch.
//! - Stamp every accepted event with the next `AllPosition`: strictly
//!   monotonic across **all** streams in commit order, **not** required to
//!   be gapless — an aborted append may burn positions, and readers
//!   tolerate the gaps.
//! - **Return the `AllPosition` you stamped on the run's LAST event.** That is
//!   the read-your-writes token: a caller awaits its `$all` consumer reaching
//!   this position and then knows its own write is visible there. Return the
//!   position the committing transaction actually assigned — not a counter read
//!   back afterwards, which a concurrent append could make disagree. Because
//!   `PendingBatch` is non-empty there is always exactly one position to
//!   return; there is no write-nothing case (that is why the input is a
//!   `PendingBatch`, not a slice — the empty case is answered once, at the
//!   type, instead of by every adapter).
//! - After the commit is durable — never before — fire your wake path (see
//!   "The wake contract").
//!
//! # The read contract
//!
//! Two read methods, deliberately asymmetric.
//!
//! [`read_stream(id, from)`](mnesis_store::store::RawEventStore::read_stream)
//! — a bounded scan of one stream:
//!
//! - `from` is **inclusive**: yield every event with `version >= from`, in
//!   ascending `Version` order, then terminate with `None`.
//! - An absent stream is an **empty** stream, never an error.
//! - After `None` the stream stays `None` (fused) — the kit polls again to
//!   prove it.
//! - Internal batching/pagination is allowed and must be invisible; bounding
//!   resident memory is your concern (fjall, for instance, holds one lazy
//!   LSM cursor rather than fixed-size batches).
//!
//! [`read_all(from: Option<AllPosition>)`](mnesis_store::store::RawEventStore::read_all)
//! — a bounded scan across all streams:
//!
//! - `from` is **exclusive**: `None` = from the very beginning, `Some(p)` =
//!   strictly after `p`. Yield in ascending position order, each item tagged
//!   `(position, stream key, envelope)`, then terminate with `None` when
//!   caught up.
//! - Resume is `Ord`-based: the subscription loop reopens with the last
//!   position it delivered, and there is deliberately no successor function.
//!   Your scan must read "strictly greater than `from`" — tolerating gaps by
//!   scanning a range, never by stepping `+1`.
//!
//! The asymmetry (inclusive `Version` vs. exclusive `AllPosition`) is
//! intentional: a single stream's versions are a gapless successor sequence,
//! so the resume seam computes `v + 1` itself and asks inclusively — while a
//! composite `$all` position (e.g. postgres's transaction-ordered pair) has
//! no natural `+1`, so resume must be "strictly after what I saw". Both
//! reads serve the same strict-after resume; the difference is who computes
//! the successor.
//!
//! What a scan opened *before* a concurrent commit observes is
//! adapter-unspecified — see "Contract notes".
//!
//! # The wake contract
//!
//! A live subscription is a catch-up-then-park loop; the loop itself ships
//! generically in `mnesis-store` and works for any adapter. Your half is
//! [`WakeSource`](mnesis_store::wake::WakeSource): two methods and one
//! call-site discipline.
//!
//! - [`register(stream: Option<&[u8]>)`](mnesis_store::wake::WakeSource::register)
//!   — called once, synchronously, when a subscription opens
//!   (`None` registers for `$all`). Return a
//!   [`WakeRegistration`](mnesis_store::wake::WakeRegistration) that keeps
//!   wake-routing alive until dropped.
//! - [`arm`](mnesis_store::wake::WakeRegistration::arm) — returns an owned
//!   `'static` future. Contract: the future captures a "seen point" at the
//!   moment `arm` is called and resolves once a wake is delivered **after**
//!   that point — a wake landing between `arm` and the `.await` must NOT be
//!   lost. The generic loop arms *before* its confirming re-scan whenever it
//!   thinks it is caught up; that ordering plus your arm-time capture is the
//!   entire lost-wakeup defense.
//! - [`wake(stream)`](mnesis_store::wake::WakeSource::wake) — call after
//!   **every** durable commit to `stream`, never before (a woken subscriber
//!   immediately re-reads and must see the data). A per-stream commit is
//!   also an `$all` event: `$all` observers must be woken too.
//! - Spurious wakes are permitted — each costs one empty re-scan. Lost wakes
//!   are not — a lost wake is a subscription hung forever, and the kit's
//!   `check_wake_after_idle` and `check_caught_up_boundary_race` exist to
//!   catch exactly that.
//!
//! In-process adapters should not build this machinery: embed
//! `mnesis_wake::StreamNotifiers` and delegate — the exact shape
//! `mnesis-inmemory` and `mnesis-fjall` ship:
//!
//! ```ignore
//! use std::sync::Arc;
//!
//! use mnesis_store::wake::WakeSource;
//! use mnesis_wake::{NotifyError, StreamNotifiers, WakeReg};
//!
//! struct MyStore {
//!     // ... your storage ...
//!     notifiers: Arc<StreamNotifiers>, // StreamNotifiers::new() -> Arc<StreamNotifiers>
//! }
//!
//! impl WakeSource for MyStore {
//!     type Registration = WakeReg;
//!     type Error = NotifyError;
//!
//!     fn register(&self, stream: Option<&[u8]>) -> Result<WakeReg, NotifyError> {
//!         self.notifiers.register(stream)
//!     }
//!
//!     fn wake(&self, stream: &[u8]) {
//!         self.notifiers.wake(stream); // per-stream subscribers + the `$all` generation
//!     }
//! }
//! ```
//!
//! …and at the end of a successful non-empty `append`, after the commit is
//! durable: `self.notifiers.wake(id.as_ref());` (one call — it wakes the
//! stream's subscribers and bumps the store-wide `$all` generation).
//! A distributed adapter implements the same two traits over its own signal
//! (postgres: `LISTEN`/`NOTIFY`).
//!
//! # Running the kit
//!
//! An adapter proves conformance by invoking the [`conformance!`] macro (and
//! the capability macros it needs) once, from one test file. Each generates
//! one named `#[tokio::test]` per check, so nextest reports every contract
//! rule as its own test — a failure names the exact rule that broke, not
//! "some test in the suite." Dependencies you'll need: `tokio` with
//! `macros` + `rt-multi-thread` (plus `sync`/`time` if your adapter uses
//! tokio primitives), `thiserror` for your error enum (workspace rule), and
//! `mnesis-wake` for the in-process `WakeSource`.
//!
//! ## The factory contract
//!
//! Every macro takes a factory: `Fn() -> Fut` where
//! `Fut: Future<Output = (S, C)> + Send`, `S: RawEventStore + WakeSource`.
//! `C` is an adapter-chosen **guard** kept alive for the check's duration —
//! a `TempDir` for fjall, `()` for an adapter that owns its storage outright
//! (in-memory, a connection pool). The factory is called once per generated
//! test and must produce a **fresh** store each call; checks never share
//! state across tests.
//!
//! ```ignore
//! mnesis_store_testing::conformance! {
//!     factory: || async { (InMemoryStore::new(), ()) },
//! }
//! ```
//!
//! ## Capability and lifecycle macros
//!
//! - [`conformance_atomic_append!`] — `AtomicAppend` checks; requires the
//!   `atomic-append` feature and an `S: AtomicAppend` factory.
//! - [`conformance_snapshot!`] — `SnapshotStore` checks; requires the
//!   `snapshot` feature, an `S: SnapshotStore<_, P>` factory, and two pairs
//!   of ascending sample `P` positions: `positions` (ordinary values) and
//!   `extremes` (the representable edges, proving the position codec has no
//!   off-by-one at either end).
//! - [`conformance_lifecycle!`] — close/reopen checks against the SAME
//!   backing storage; skipped entirely by in-memory adapters (nothing to
//!   reopen), run by every persistent adapter (fjall, postgres). Takes two
//!   closures: `open` (the usual factory shape) and `reopen`
//!   (`Fn(S, C) -> Fut<Output = (S, C)>`), which consumes the prior pair so
//!   it can drop the store before reopening the same storage.
//! - [`conformance_state_table!`] — `StateTableStore` CRUD, isolation, ABA-free
//!   revisions, preconditions (including `AbsentOrExpired` at its boundary and
//!   complete conflict reports), intra-batch aliasing, lexicographic/byte-capped
//!   scans, expiry index paging/cleanup, defensive boundaries, and concurrent
//!   CAS linearizability. Leases on the store's clock (`EntryExpiry::AfterMs`,
//!   `AbsentOrStoreExpired`) are checked against a clock that runs on its own in
//!   UNIX milliseconds, so the factory must not install a manual one.
//! - [`conformance_table_batches!`] — `commit_table_batches`: several tables
//!   in one commit, all or nothing, with aligned results, one clock reading,
//!   and one revision sequence shared with projection commits. A table that is
//!   only checked guards the commit and is never written.
//! - [`conformance_commit_certainty!`] — a closed store refuses every call as
//!   `NotApplied`, the refused writes left no trace, and the same writes commit
//!   once the store is open again. Requires the `snapshot` feature.
//! - [`conformance_atomic_projection!`] — `AtomicProjectionStore<P>` atomic
//!   multi-table commits, full rollback on checkpoint or table rejections,
//!   pre-condition clearing on `CheckpointMode::Rebuild`, and concurrent
//!   deadlock-free writer/reader isolation.
//! - [`conformance_all_watermark!`] — `AllWatermarkStore` empty and
//!   digit-boundary (`9 -> 10`, `999 -> 1000`) monotonicity plus concurrent
//!   settled-head prefix immutability.
//! - [`conformance_state_table_lifecycle!`] — persistent `StateTableStore`
//!   close/reopen preservation of entries, expiry index, and post-delete
//!   revision watermarks.
//!
//! ## `gate:` for environment-gated adapters
//!
//! Every macro accepts an optional `gate: <fn() -> Gate>` that each generated
//! test asks first: on [`Gate::Skip`] it returns immediately, a vacuous pass.
//! Build the gate with [`env_gate`], which also takes the variable your CI sets
//! to forbid skipping. `mnesis-postgres` passes `DATABASE_URL` and
//! `MNESIS_REQUIRE_DATABASE`: a local run without a database skips the matrix,
//! and a CI job that lost its database fails.
//!
//! # Contract notes
//!
//! Ambiguities pinned during this work, load-bearing for anyone writing a
//! new adapter:
//!
//! - **Read visibility under concurrent append is adapter-unspecified.**
//!   Whether a reader started before a concurrent commit observes it is not
//!   part of the contract — `FjallStore` pins one snapshot at scan-open
//!   (repeatable-read), `InMemoryStore` re-reads live state on each refill.
//!   Both are conformant; the kit asserts eventual convergence (every
//!   committed event is observed once the reader catches up), never
//!   mid-flight visibility.
//! - **`GlobalSeq` / `$all` positions are strictly monotonic but never
//!   gapless.** An aborted append may burn a position with no event landing
//!   there. Checks assert strict ordering, never contiguity.
//! - **Empty stream ids are a permitted adapter limitation.** fjall/LSM
//!   rejects an empty key, so the kit only ever constructs non-empty stream
//!   ids — an adapter is not required to support the empty id.
//! - **`Some(empty)` metadata is unrepresentable by construction.** The
//!   envelope's metadata value type rejects a zero-length `Some` at
//!   construction (`ValueError::MetadataEmpty`) — the wire format reserves
//!   `u32::MAX` as the absent-metadata sentinel, so "empty but present"
//!   would collide with "absent". The boundary check is
//!   `check_metadata_absent_vs_present_distinct`, not …`_vs_empty_`.
//! - **Public error enums are `#[non_exhaustive]`.**
//!   [`AppendError`](mnesis_store::error::AppendError),
//!   `AtomicAppendError`, and their siblings may grow variants without a
//!   major bump — match the variant you handle (`Conflict`) plus a wildcard
//!   arm, never exhaustively.

#![allow(
    clippy::unwrap_used,
    reason = "test harness — assertions naturally use unwrap"
)]
#![allow(
    clippy::expect_used,
    reason = "test harness — assertions naturally use expect"
)]
#![allow(clippy::panic, reason = "test harness — failures signal via panic")]
#![allow(
    clippy::missing_panics_doc,
    reason = "test harness — every check panics on failure"
)]
pub mod boundary;
mod gate;
pub mod inbox;
pub mod lifecycle;
pub mod linearizability;
pub mod policy;
pub mod row;
pub mod sequence;
pub mod table;
pub mod table_batches;
pub mod table_conditions;

#[cfg(feature = "atomic-append")]
pub mod atomic;
#[cfg(feature = "snapshot")]
pub mod certainty;
#[cfg(feature = "snapshot")]
pub mod snapshot;

pub use gate::{Gate, env_gate};
pub use row::{ConformanceRow, SubId};

// ═══════════════════════════════════════════════════════════════════════════
// `conformance!` macro entry points (#281)
// ═══════════════════════════════════════════════════════════════════════════

/// One generated conformance test: gate, factory, check call.
#[doc(hidden)]
#[macro_export]
macro_rules! __conformance_case {
    ($module:ident, $check:ident, $factory:expr, $gate:expr) => {
        #[tokio::test]
        async fn $check() {
            if ($gate)() == $crate::Gate::Skip {
                return;
            }
            $crate::$module::$check(&$factory).await;
        }
    };
    (multi_thread: $module:ident, $check:ident, $factory:expr, $gate:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $check() {
            if ($gate)() == $crate::Gate::Skip {
                return;
            }
            $crate::$module::$check(&$factory).await;
        }
    };
}

/// Run the full core conformance matrix (sequence + boundary +
/// linearizability) against a store factory.
///
/// The factory returns `(store, guard)`: the guard keeps any backing resource
/// (a temp dir, a pool) alive for the check's duration — use `()` when the
/// store owns everything.
///
/// ```ignore
/// mnesis_store_testing::conformance! {
///     factory: || async { (InMemoryStore::new(), ()) },
/// }
/// ```
///
/// Requires `tokio` (with `macros`, `rt-multi-thread`) as a dev-dependency of
/// the invoking crate.
#[macro_export]
macro_rules! conformance {
    (factory: $factory:expr $(,)?) => {
        $crate::conformance! { factory: $factory, gate: || $crate::Gate::Run }
    };
    (factory: $factory:expr, gate: $gate:expr $(,)?) => {
        mod conformance_sequence {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            $crate::__conformance_case!(sequence, check_empty_read_yields_none, $factory, $gate);
            $crate::__conformance_case!(sequence, check_append_then_read_round_trips, $factory, $gate);
            $crate::__conformance_case!(sequence, check_versions_strictly_monotonic_and_fused, $factory, $gate);
            $crate::__conformance_case!(sequence, check_large_stream_completes, $factory, $gate);
            $crate::__conformance_case!(sequence, check_read_stream_from_is_inclusive, $factory, $gate);
            $crate::__conformance_case!(sequence, check_append_conflict_is_surfaced, $factory, $gate);
            $crate::__conformance_case!(sequence, check_append_retry_after_conflict_succeeds, $factory, $gate);
            $crate::__conformance_case!(sequence, check_all_empty_store_yields_none, $factory, $gate);
            $crate::__conformance_case!(sequence, check_append_returns_assigned_all_position, $factory, $gate);
            $crate::__conformance_case!(sequence, check_multi_event_append_returns_last_position, $factory, $gate);
            $crate::__conformance_case!(sequence, check_all_global_order_across_streams, $factory, $gate);
            $crate::__conformance_case!(sequence, check_all_metadata_round_trips, $factory, $gate);
            $crate::__conformance_case!(sequence, check_all_items_carry_their_stream_key, $factory, $gate);
            $crate::__conformance_case!(sequence, check_all_from_is_exclusive, $factory, $gate);
            $crate::__conformance_case!(sequence, check_all_multi_resume_cycles, $factory, $gate);
            $crate::__conformance_case!(sequence, check_all_boundary_then_new_append, $factory, $gate);
            $crate::__conformance_case!(sequence, check_read_stream_inclusive_read_all_exclusive_coexist, $factory, $gate);
            $crate::__conformance_case!(sequence, check_subscription_backlog_then_caught_up_then_live, $factory, $gate);
            $crate::__conformance_case!(sequence, check_subscription_resume_strict_after, $factory, $gate);
            $crate::__conformance_case!(sequence, check_subscription_all_backlog_then_caught_up_then_live, $factory, $gate);
            $crate::__conformance_case!(sequence, check_subscription_large_backlog_crosses_chunk_seam, $factory, $gate);
            $crate::__conformance_case!(sequence, check_subscription_absent_stream_waits_then_delivers, $factory, $gate);
            $crate::__conformance_case!(sequence, check_subscription_beyond_head_filters_below_bound, $factory, $gate);
            $crate::__conformance_case!(sequence, check_two_subscribers_same_stream_both_receive, $factory, $gate);
        }

        mod conformance_boundary {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            $crate::__conformance_case!(boundary, check_conflict_leaves_store_unchanged, $factory, $gate);
            $crate::__conformance_case!(boundary, check_version_gap_batch_rejected, $factory, $gate);
            $crate::__conformance_case!(boundary, check_wrong_first_version_rejected, $factory, $gate);
            $crate::__conformance_case!(boundary, check_metadata_absent_vs_present_distinct, $factory, $gate);
            $crate::__conformance_case!(boundary, check_max_length_event_type_round_trips, $factory, $gate);
            $crate::__conformance_case!(boundary, check_prefix_stream_ids_isolated, $factory, $gate);
            $crate::__conformance_case!(boundary, check_large_payload_round_trips, $factory, $gate);
        }

        mod conformance_linearizability {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            $crate::__conformance_case!(multi_thread: linearizability, check_concurrent_same_stream_single_winner, $factory, $gate);
            $crate::__conformance_case!(multi_thread: linearizability, check_concurrent_distinct_streams_all_land, $factory, $gate);
            $crate::__conformance_case!(multi_thread: linearizability, check_wake_after_idle, $factory, $gate);
            $crate::__conformance_case!(multi_thread: linearizability, check_caught_up_boundary_race, $factory, $gate);
        }
    };
}

/// Run the `AtomicAppend` capability conformance (feature `atomic-append`).
///
/// Same factory shape as [`conformance!`]: `Fn() -> Fut<Output = (S, C)>`
/// with `S: AtomicAppend`.
///
/// ```ignore
/// mnesis_store_testing::conformance_atomic_append! {
///     factory: || async { (InMemoryStore::new(), ()) },
/// }
/// ```
#[cfg(feature = "atomic-append")]
#[macro_export]
macro_rules! conformance_atomic_append {
    (factory: $factory:expr $(,)?) => {
        $crate::conformance_atomic_append! { factory: $factory, gate: || $crate::Gate::Run }
    };
    (factory: $factory:expr, gate: $gate:expr $(,)?) => {
        mod conformance_atomic {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            $crate::__conformance_case!(
                atomic,
                check_atomic_multi_stream_commits_all,
                $factory,
                $gate
            );
            $crate::__conformance_case!(atomic, check_atomic_conflict_aborts_all, $factory, $gate);
            $crate::__conformance_case!(atomic, check_atomic_empty_batch_is_noop, $factory, $gate);
            $crate::__conformance_case!(
                atomic,
                check_atomic_duplicate_targets_reject_all,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                atomic,
                check_atomic_malformed_runs_reject_all,
                $factory,
                $gate
            );
        }
    };
}

/// Run the `SnapshotStore` capability conformance (feature `snapshot`).
///
/// Same factory shape as [`conformance!`], with `S: SnapshotStore<_, P>`.
/// `positions` are two ascending sample positions of the store's `P` — used
/// to drive the hydrate/commit checks without hardcoding a position type.
///
/// `extremes` are two ascending positions at the `P` type's representable
/// edges (smallest and at/near the ceiling) — used to prove the position
/// codec has no off-by-one at either edge.
///
/// ```ignore
/// mnesis_store_testing::conformance_snapshot! {
///     factory: || async { (InMemorySnapshotStore::<Vec<u8>, Version>::new(), ()) },
///     positions: (Version::new(5).unwrap(), Version::new(9).unwrap()),
///     extremes: (Version::new(1).unwrap(), Version::new(u64::MAX).unwrap()),
/// }
/// ```
#[cfg(feature = "snapshot")]
#[macro_export]
macro_rules! conformance_snapshot {
    (factory: $factory:expr, positions: ($p1:expr, $p2:expr), extremes: ($pmin:expr, $pmax:expr) $(,)?) => {
        $crate::conformance_snapshot! { factory: $factory, positions: ($p1, $p2), extremes: ($pmin, $pmax), gate: || $crate::Gate::Run }
    };
    (factory: $factory:expr, positions: ($p1:expr, $p2:expr), extremes: ($pmin:expr, $pmax:expr), gate: $gate:expr $(,)?) => {
        mod conformance_snapshot {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            #[tokio::test]
            async fn check_snapshot_absent_then_commit_then_found() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::snapshot::check_snapshot_absent_then_commit_then_found(&$factory, $p1, $p2)
                    .await;
            }
            #[tokio::test]
            async fn check_snapshot_stale_on_schema_change() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::snapshot::check_snapshot_stale_on_schema_change(&$factory, $p1, $p2).await;
            }
            #[tokio::test]
            async fn check_snapshot_overwrite_latest_wins() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::snapshot::check_snapshot_overwrite_latest_wins(&$factory, $p1, $p2).await;
            }
            #[tokio::test]
            async fn check_snapshot_empty_state_round_trips() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::snapshot::check_snapshot_empty_state_round_trips(&$factory, $p1, $p2).await;
            }
            #[tokio::test]
            async fn check_snapshot_extreme_positions_round_trip() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::snapshot::check_snapshot_extreme_positions_round_trip(
                    &$factory, $pmin, $pmax,
                )
                .await;
            }
        }
    };
}

/// Run the lifecycle conformance (persistent adapters only): `open` yields a
/// fresh `(store, ctx)`; `reopen` consumes both and reopens the SAME storage.
///
/// `open` has the same factory shape as [`conformance!`]; `reopen` is
/// `Fn(S, C) -> Fut<Output = (S, C)>`, taking ownership of the prior
/// `(store, guard)` pair so it can drop the store before reopening the same
/// backing storage.
///
/// ```ignore
/// mnesis_store_testing::conformance_lifecycle! {
///     open: open_fresh,
///     reopen: |store: FjallStore, dir: TempDir| async move {
///         drop(store);
///         let reopened = FjallStore::builder(dir.path().join("db"))
///             .open()
///             .expect("reopen fjall store");
///         (reopened, dir)
///     },
/// }
/// ```
#[macro_export]
macro_rules! conformance_lifecycle {
    (open: $open:expr, reopen: $reopen:expr $(,)?) => {
        $crate::conformance_lifecycle! { open: $open, reopen: $reopen, gate: || $crate::Gate::Run }
    };
    (open: $open:expr, reopen: $reopen:expr, gate: $gate:expr $(,)?) => {
        mod conformance_lifecycle {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            #[tokio::test]
            async fn check_reopen_preserves_events() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::lifecycle::check_reopen_preserves_events(&$open, &$reopen).await;
            }
            #[tokio::test]
            async fn check_reopen_preserves_position_watermark() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::lifecycle::check_reopen_preserves_position_watermark(&$open, &$reopen)
                    .await;
            }
            #[tokio::test]
            async fn check_reopen_conflict_state_intact() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::lifecycle::check_reopen_conflict_state_intact(&$open, &$reopen).await;
            }
            #[tokio::test]
            async fn check_reopen_subscription_catches_up() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::lifecycle::check_reopen_subscription_catches_up(&$open, &$reopen).await;
            }
        }
    };
}

/// Run the command inbox contract against a fresh backend per case. Each
/// factory returns the store and a guard that keeps its resources alive.
#[macro_export]
macro_rules! conformance_command_inbox {
    (factory: $factory:expr $(,)?) => {
        $crate::conformance_command_inbox! { factory: $factory, gate: || $crate::Gate::Run }
    };
    (factory: $factory:expr, gate: $gate:expr $(,)?) => {
        mod conformance_command_inbox {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;
            $crate::__conformance_case!(inbox, stale_owner, $factory, $gate);
            $crate::__conformance_case!(inbox, recover_original, $factory, $gate);
            $crate::__conformance_case!(multi_thread: inbox, concurrent_duplicates, $factory, $gate);
            $crate::__conformance_case!(multi_thread: inbox, transfer_race, $factory, $gate);
            $crate::__conformance_case!(inbox, eventless_and_unrecorded, $factory, $gate);
        }
    };
}

/// Run the opt-in policy inbox contract against a fresh store per case.
#[macro_export]
macro_rules! conformance_policy_inbox {
    (factory: $factory:expr $(,)?) => {
        $crate::conformance_policy_inbox! { factory: $factory, gate: || $crate::Gate::Run }
    };
    (factory: $factory:expr, gate: $gate:expr $(,)?) => {
        mod conformance_policy_inbox {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;
            $crate::__conformance_case!(policy, replacement_order, $factory, $gate);
            $crate::__conformance_case!(policy, omitted_and_retained, $factory, $gate);
            $crate::__conformance_case!(policy, fences, $factory, $gate);
            $crate::__conformance_case!(policy, observations, $factory, $gate);
            $crate::__conformance_case!(multi_thread: policy, compare_race, $factory, $gate);
        }
    };
}

/// Run the operational [`StateTableStore`](mnesis_store::table::StateTableStore)
/// contract against a fresh store per case.
#[macro_export]
macro_rules! conformance_state_table {
    (factory: $factory:expr $(,)?) => {
        $crate::conformance_state_table! { factory: $factory, gate: || $crate::Gate::Run }
    };
    (factory: $factory:expr, gate: $gate:expr $(,)?) => {
        mod conformance_state_table {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            $crate::__conformance_case!(
                table,
                put_get_delete_and_table_isolation,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table,
                aba_monotonic_revisions_across_delete_and_tables,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table,
                preconditions_absent_present_revision_and_rollback,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table,
                intra_batch_sequential_aliasing,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table,
                lexicographic_range_prefix_and_paging,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table,
                expiry_index_ordering_cursor_and_cleanup,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table,
                defensive_boundaries_table_id_and_entry_too_large,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                multi_thread: table,
                concurrent_absent_and_cas_linearizability,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                absent_or_expired_holds_on_absent_row,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                absent_or_expired_boundary,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                absent_or_expired_conflicts_on_unexpiring_row,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                absent_or_expired_put_takes_fresh_revision,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                renewed_row_defeats_stale_sweeper_delete,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                is_expired_at_agrees_with_scan_expired,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                every_failed_precondition_is_reported,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                rejected_changes_nothing,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                multi_thread: table_conditions,
                concurrent_absent_or_expired_admits_exactly_one,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                condition_only_keys_are_never_written,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                store_clock_lease_is_held_until_it_expires,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_conditions,
                store_clock_expiry_overflow_changes_nothing,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                multi_thread: table_conditions,
                concurrent_store_expired_claims_admit_exactly_one,
                $factory,
                $gate
            );
        }
    };
}

/// Run the [`AtomicProjectionStore`](mnesis_store::table::AtomicProjectionStore)
/// contract against a fresh store per case, driven by two ascending sample
/// positions `(p1, p2)` of the checkpoint's position type `P`.
#[macro_export]
macro_rules! conformance_atomic_projection {
    (factory: $factory:expr, positions: ($p1:expr, $p2:expr) $(,)?) => {
        $crate::conformance_atomic_projection! {
            factory: $factory,
            positions: ($p1, $p2),
            gate: || $crate::Gate::Run,
        }
    };
    (factory: $factory:expr, positions: ($p1:expr, $p2:expr), gate: $gate:expr $(,)?) => {
        mod conformance_atomic_projection {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            #[tokio::test]
            async fn atomic_commit_and_rollback_on_checkpoint_or_table_rejection() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::table::atomic_commit_and_rollback_on_checkpoint_or_table_rejection(
                    &$factory, $p1, $p2,
                )
                .await;
            }

            #[tokio::test]
            async fn rebuild_clears_tables_before_evaluating_preconditions() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::table::rebuild_clears_tables_before_evaluating_preconditions(
                    &$factory, $p1, $p2,
                )
                .await;
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn concurrent_atomic_checkpoint_and_table_readers() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::table::concurrent_atomic_checkpoint_and_table_readers(&$factory, $p1, $p2)
                    .await;
            }
        }
    };
}

/// Run the [`AllWatermarkStore`](mnesis_store::store::AllWatermarkStore)
/// readable-head barrier contract against a fresh store per case.
#[macro_export]
macro_rules! conformance_all_watermark {
    (factory: $factory:expr $(,)?) => {
        $crate::conformance_all_watermark! { factory: $factory, gate: || $crate::Gate::Run }
    };
    (factory: $factory:expr, gate: $gate:expr $(,)?) => {
        mod conformance_all_watermark {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            $crate::__conformance_case!(table, empty_and_monotonic_readable_head, $factory, $gate);
            $crate::__conformance_case!(
                multi_thread: table,
                concurrent_appends_never_appear_at_or_below_settled_head,
                $factory,
                $gate
            );
        }
    };
}

/// Run the persistent state-table close/reopen lifecycle contract.
#[macro_export]
macro_rules! conformance_state_table_lifecycle {
    (open: $open:expr, reopen: $reopen:expr $(,)?) => {
        $crate::conformance_state_table_lifecycle! {
            open: $open,
            reopen: $reopen,
            gate: || $crate::Gate::Run,
        }
    };
    (open: $open:expr, reopen: $reopen:expr, gate: $gate:expr $(,)?) => {
        mod conformance_state_table_lifecycle {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            #[tokio::test]
            async fn reopen_preserves_table_entries_and_expiry_index() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::table::reopen_preserves_table_entries_and_expiry_index(&$open, &$reopen)
                    .await;
            }

            #[tokio::test]
            async fn reopen_preserves_revision_watermark_after_delete() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::table::reopen_preserves_revision_watermark_after_delete(&$open, &$reopen)
                    .await;
            }
        }
    };
}

/// Run the multi-table commit contract
/// ([`commit_table_batches`](mnesis_store::table::StateTableStore::commit_table_batches))
/// against a fresh store per case. `positions` are two ascending sample
/// positions of a checkpoint type the store supports.
#[macro_export]
macro_rules! conformance_table_batches {
    (factory: $factory:expr, positions: ($p1:expr, $p2:expr) $(,)?) => {
        $crate::conformance_table_batches! {
            factory: $factory,
            positions: ($p1, $p2),
            gate: || $crate::Gate::Run,
        }
    };
    (factory: $factory:expr, positions: ($p1:expr, $p2:expr), gate: $gate:expr $(,)?) => {
        mod conformance_table_batches {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            $crate::__conformance_case!(
                table_batches,
                batches_commit_atomically_across_tables,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_batches,
                batches_return_one_result_per_input_in_order,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_batches,
                duplicate_table_is_rejected_before_any_write,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_batches,
                empty_slice_is_a_no_op,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_batches,
                batches_see_pre_commit_state_only,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                table_batches,
                a_table_only_checked_guards_the_commit_and_stays_unchanged,
                $factory,
                $gate
            );
            $crate::__conformance_case!(
                multi_thread: table_batches,
                opposite_table_orders_commit_without_deadlock,
                $factory,
                $gate
            );

            #[tokio::test]
            async fn one_store_clock_reading_covers_every_table() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::table_batches::one_store_clock_reading_covers_every_table(
                    &$factory, $p1, $p2,
                )
                .await;
            }

            #[tokio::test]
            async fn batches_and_checkpoint_commit_share_one_revision_sequence() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::table_batches::batches_and_checkpoint_commit_share_one_revision_sequence(
                    &$factory, $p1, $p2,
                )
                .await;
            }
        }
    };
}

/// Run the commit-certainty contract (feature `snapshot`): what an adapter
/// calls `NotApplied` changed nothing and can be repeated.
///
/// `open` is the usual factory. `close` stops the store and hands back a handle
/// whose calls fail; `reopen` returns a working store over the same storage.
/// Both are `Fn(S, C) -> Fut<Output = (S, C)>`. `answers_after_close` names the
/// calls the closed handle still answers, so an exemption is visible: a listed
/// call that fails is an error too. The names are those of the store methods,
/// plus `open_stream` for the first item of a stream opened before the close.
///
/// ```ignore
/// mnesis_store_testing::conformance_commit_certainty! {
///     open: open_fresh,
///     close: |store, pool: PgPool| async move { pool.close().await; (store, pool) },
///     reopen: |_closed, _pool| open_existing(),
///     answers_after_close: &["register"],
///     positions: (first, second),
/// }
/// ```
#[cfg(feature = "snapshot")]
#[macro_export]
macro_rules! conformance_commit_certainty {
    (open: $open:expr, close: $close:expr, reopen: $reopen:expr, answers_after_close: $answers:expr, positions: ($p1:expr, $p2:expr) $(,)?) => {
        $crate::conformance_commit_certainty! {
            open: $open,
            close: $close,
            reopen: $reopen,
            answers_after_close: $answers,
            positions: ($p1, $p2),
            gate: || $crate::Gate::Run,
        }
    };
    (open: $open:expr, close: $close:expr, reopen: $reopen:expr, answers_after_close: $answers:expr, positions: ($p1:expr, $p2:expr), gate: $gate:expr $(,)?) => {
        mod conformance_commit_certainty {
            #[allow(clippy::wildcard_imports, reason = "re-import the invocation scope")]
            use super::*;

            #[tokio::test]
            async fn closed_store_reports_not_applied() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::certainty::closed_store_reports_not_applied(
                    &$open,
                    &$close,
                    $answers,
                    ($p1, $p2),
                )
                .await;
            }

            #[tokio::test]
            async fn not_applied_changes_nothing() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::certainty::not_applied_changes_nothing(
                    &$open,
                    &$close,
                    &$reopen,
                    $answers,
                    ($p1, $p2),
                )
                .await;
            }

            #[tokio::test]
            async fn not_applied_call_succeeds_when_repeated() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::certainty::not_applied_call_succeeds_when_repeated(
                    &$open,
                    &$close,
                    &$reopen,
                    $answers,
                    ($p1, $p2),
                )
                .await;
            }

            #[tokio::test]
            async fn closed_store_reads_report_not_applied() {
                if ($gate)() == $crate::Gate::Skip {
                    return;
                }
                $crate::certainty::closed_store_reads_report_not_applied(
                    &$open,
                    &$close,
                    $answers,
                    ($p1, $p2),
                )
                .await;
            }
        }
    };
}
