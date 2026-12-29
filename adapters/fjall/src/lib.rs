//! Embedded LSM-tree event store adapter for `mnesis-store`, backed by
//! [`fjall`](https://docs.rs/fjall).
//!
//! [`FjallStore`] implements the storage traits the kernel depends on:
//! [`mnesis_store::RawEventStore`] (byte-level `append` + `read_stream` +
//! `read_all`), [`mnesis_store::WakeSource`](mnesis_store::wake::WakeSource)
//! (the live wake the generic [`mnesis_store::Subscription`] loop parks on),
//! [`mnesis_store::AllWatermarkStore`], [`mnesis_store::StateTableStore`],
//! under the `projection` feature the checkpoint stores and
//! [`mnesis_store::AtomicProjectionStore`],
//! and — under the `snapshot` feature —
//! [`mnesis_store::SnapshotStore<Vec<u8>, Version>`].
//!
//! # Partitions
//!
//! - `streams` — `id_bytes → version counter`. Point-read optimized.
//! - `events` — event rows. Scan-optimized, LZ4 compressed.
//! - `global` — the store-wide [`GlobalSeq`] and state-table revision counters.
//! - `state_entries` / `state_expiry` — [`mnesis_store::StateTableStore`] rows
//!   and the expiry index over them.
//! - `snapshots` (under `snapshot` feature) — `id_bytes → snapshot blob`.
//!
//! Every write goes through one atomic `fjall::write_tx`. `append`
//! claims its [`GlobalSeq`] range inside the same transaction that
//! writes the event rows and the new version counter — half-writes are
//! unrepresentable.
//!
//! # Why fjall's `bytes_1` feature is load-bearing
//!
//! The workspace pins `fjall = { version = "3", features = ["bytes_1"] }`.
//! That feature flips fjall's `Slice` value type to be a newtype over
//! [`bytes::Bytes`] with zero-copy `From<Bytes>` and
//! `From<Slice> for Bytes` conversions. Without it, every fjall read on
//! the hot path would pay one alloc + memcpy to materialize a `Bytes`
//! envelope. With it, aligned Fjall buffers are reused directly. Unaligned
//! SST buffers are copied once into a 16-byte-aligned owner before building
//! the envelope, which retains that owner for borrowing decoders.
//!
//! # Read path is `futures::Stream`
//!
//! `read_stream` / `read_all` return a `ScanCursor` — a concrete
//! `impl futures::Stream<Item = Result<PersistedEnvelope, FjallError>>` over
//! one lazy `fjall::Iter` (no GAT lending cursor, no bespoke combinator
//! trait). Consumers get the full [`futures::StreamExt`] / `TryStreamExt`
//! combinator surface for free. The catch-up-then-live-tail subscription loop
//! is assembled generically in `mnesis_store` over `RawEventStore` +
//! [`WakeSource`](mnesis_store::wake::WakeSource); fjall ships only those two
//! pieces, not a bespoke subscription cursor.
//!
//! # Wire format
//!
//! Every frame is built by [`mnesis_store::wire::encode_frame`]. That helper
//! guarantees aligned payload offsets. The read path also checks the actual
//! buffer address and repairs alignment when needed — the invariant that
//! zero-copy decoders (rkyv, flatbuffers, `#[repr(C)]` POD) rely on for
//! sound `&T` reads. Encoding/decoding of the *key* (stream id + version)
//! lives in the crate-private `wire_key` module; the *value* layout is owned
//! entirely by [`mnesis_store::wire`].
//!
//! [`GlobalSeq`]: crate::GlobalSeq

#![allow(
    clippy::result_large_err,
    reason = "FjallError is intentionally stack-allocated (~208 bytes) for IoT targets"
)]

mod async_store;
mod blocking;
mod builder;
#[cfg(feature = "projection")]
mod checkpoint;
mod clock;
mod durability;
mod error;
#[cfg(feature = "export")]
mod export;
mod global_seq;
mod inbox;
mod limits;
mod manifest;
mod partition;
mod plan;
mod scan;
#[cfg(feature = "snapshot")]
mod snapshot;
mod store;
mod table;
mod wire_key;

pub use async_store::FjallStore;
pub use blocking::{BlockingConfig, BlockingStream};
pub use builder::FjallStoreBuilder;
pub use durability::Durability;
pub use error::FjallError;
#[cfg(feature = "export")]
pub use export::{FjallExportCursor, FjallExportSession};
pub use global_seq::GlobalSeq;
pub use limits::{MAX_KEY_LEN, MAX_STREAM_ID_LEN};
pub use partition::{AllIndex, KeyspaceConfig, StateTableMemory};
