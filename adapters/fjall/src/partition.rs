//! Everything about the store's partitions: how they are **configured**
//! ([`KeyspaceConfig`] + the `*_defaults`) and, once opened, how their on-disk
//! **layout** is read and written ([`Partitions`]).

use std::num::NonZeroU64;
use std::sync::Arc;

use fjall::config::{
    BlockSizePolicy, BloomConstructionPolicy, CompressionPolicy, FilterPolicy, FilterPolicyEntry,
};
use fjall::{
    CompressionType, KeyspaceCreateOptions, Readable, SingleWriterTxKeyspace, SingleWriterWriteTx,
    Slice,
};
use mnesis::{ErrorId, Version};
use mnesis_store::StreamKey;

use crate::GlobalSeq;
use crate::error::FjallError;
use crate::plan::StagedRow;
use crate::wire_key::{decode_stream_version, encode_stream_version};

mod inbox;
mod table;
pub use inbox::PolicyRow;
pub use table::TableScope;

mod sealed {
    pub trait Sealed {}
}

/// Keyspace configuration strategy for
/// [`FjallStoreBuilder`](crate::FjallStoreBuilder).
///
/// Sealed: only `()` (use defaults) and
/// `FnOnce(KeyspaceCreateOptions) -> KeyspaceCreateOptions` closures
/// are valid implementors. Eliminates dynamic dispatch from the builder
/// by monomorphising keyspace configuration at compile time.
pub trait KeyspaceConfig: sealed::Sealed {
    /// Apply this configuration, using `defaults` as the base.
    fn apply(self, defaults: KeyspaceCreateOptions) -> KeyspaceCreateOptions;
}

impl sealed::Sealed for () {}

impl KeyspaceConfig for () {
    fn apply(self, defaults: KeyspaceCreateOptions) -> KeyspaceCreateOptions {
        defaults
    }
}

impl<F> sealed::Sealed for F where F: FnOnce(KeyspaceCreateOptions) -> KeyspaceCreateOptions {}

impl<F> KeyspaceConfig for F
where
    F: FnOnce(KeyspaceCreateOptions) -> KeyspaceCreateOptions,
{
    fn apply(self, defaults: KeyspaceCreateOptions) -> KeyspaceCreateOptions {
        self(defaults)
    }
}

/// Default options for point-read-optimised keyspaces (streams, snapshots,
/// checkpoints): 4 KiB blocks for small metadata lookups, bloom filter
/// with 15 bits per key (~0.003% FPR) to minimise unnecessary I/O.
pub fn point_read_defaults() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default()
        .data_block_size_policy(BlockSizePolicy::all(4_096))
        .filter_policy(FilterPolicy::all(FilterPolicyEntry::Bloom(
            BloomConstructionPolicy::BitsPerKey(15.0),
        )))
        .expect_point_read_hits(true)
}

/// Default options for scan-optimised keyspaces (events): 32 KiB blocks
/// for efficient sequential scans, LZ4 compression for reduced disk I/O.
pub fn scan_defaults() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default()
        .data_block_size_policy(BlockSizePolicy::all(32_768))
        .data_block_compression_policy(CompressionPolicy::all(CompressionType::Lz4))
}

/// Options for state-table rows: the point-read tuning (4 KiB blocks + 15-bit
/// bloom) **plus all-levels LZ4**, because rows are caller-encoded records like
/// the projection state measured by `benches/projection_storage`.
pub fn table_defaults() -> KeyspaceCreateOptions {
    point_read_defaults()
        .data_block_compression_policy(CompressionPolicy::all(CompressionType::Lz4))
}

/// Memory given to the two state-table keyspaces: the size each memtable may
/// reach before it is flushed.
///
/// Fjall stores a keyspace's memtable size when it creates the keyspace and
/// reads it back on every later open. A preset therefore applies only to
/// keyspaces created by that open; an existing database keeps the sizes it was
/// created with, and opening it with another preset is not an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateTableMemory {
    entries_memtable: NonZeroU64,
    expiry_memtable: NonZeroU64,
}

#[allow(
    clippy::expect_used,
    reason = "fixed nonzero sizes, checked at compile time"
)]
impl StateTableMemory {
    const MIB_4: NonZeroU64 = NonZeroU64::new(4 * 1_024 * 1_024).expect("nonzero");
    const MIB_8: NonZeroU64 = NonZeroU64::new(8 * 1_024 * 1_024).expect("nonzero");
    const MIB_16: NonZeroU64 = NonZeroU64::new(16 * 1_024 * 1_024).expect("nonzero");
    const MIB_64: NonZeroU64 = NonZeroU64::new(64 * 1_024 * 1_024).expect("nonzero");

    /// 64 MiB for rows, Fjall's own default, and 4 MiB for the expiry index.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            entries_memtable: Self::MIB_64,
            expiry_memtable: Self::MIB_4,
        }
    }

    /// For a store that holds few or no table rows: 8 MiB for rows, the least
    /// Fjall recommends, and 4 MiB for the expiry index. A job queue writes far
    /// more to disk under this preset, because rows are flushed before they are
    /// replaced or deleted.
    #[must_use]
    pub const fn compact() -> Self {
        Self {
            entries_memtable: Self::MIB_8,
            expiry_memtable: Self::MIB_4,
        }
    }

    /// For a store whose tables carry a job queue or another workload that
    /// keeps rewriting and deleting rows: 64 MiB for rows and 16 MiB for the
    /// expiry index, so more short-lived index entries are replaced in memory
    /// before they reach disk.
    #[must_use]
    pub const fn churn() -> Self {
        Self {
            entries_memtable: Self::MIB_64,
            expiry_memtable: Self::MIB_16,
        }
    }
}

impl Default for StateTableMemory {
    fn default() -> Self {
        Self::standard()
    }
}

/// Options for `state_entries` under a memory preset.
pub fn state_entries_options(memory: StateTableMemory) -> KeyspaceCreateOptions {
    table_defaults().max_memtable_size(memory.entries_memtable.get())
}

/// Options for `state_expiry` under a memory preset.
pub fn state_expiry_options(memory: StateTableMemory) -> KeyspaceCreateOptions {
    expiry_index_defaults().max_memtable_size(memory.expiry_memtable.get())
}

/// Options for the `state_expiry` secondary index: range-scan only (`8 KiB`
/// blocks, all-levels LZ4, and Bloom filters disabled because `state_expiry` is
/// never point-read) plus a compact leveled target
/// (`l0_threshold = 2`, `2 MiB` `SSTables` = `4 MiB` L1 base instead of `256 MiB`)
/// so leading-edge expiry and delete tombstones compact 64× earlier instead of
/// accumulating across sequential `scan_expired_entries` sweeps.
/// [`StateTableMemory`] sets its memtable size.
fn expiry_index_defaults() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default()
        .data_block_size_policy(BlockSizePolicy::all(8_192))
        .data_block_compression_policy(CompressionPolicy::all(CompressionType::Lz4))
        .filter_policy(FilterPolicy::disabled())
        .compaction_strategy(Arc::new(
            fjall::compaction::Leveled::default()
                .with_l0_threshold(2)
                .with_table_target_size(2 * 1_024 * 1_024),
        ))
}

/// Options for the projection-state partition: the point-read metadata tuning
/// (4 KiB blocks + 15-bit bloom, because projection state is point-read by id)
/// **plus all-levels LZ4**.
///
/// Projection state, unlike a small aggregate snapshot or counter, can be large
/// and is typically structured (records, JSON) — i.e. highly compressible. The
/// reproducible `benches/projection_storage` measurement showed the plain
/// `point_read_defaults` barely compresses this workload (fjall's default
/// `[None, None, Lz4]` only engages at deep levels), while all-levels LZ4 shrinks
/// compressible state **10–100×** on disk with no measurable cost on
/// incompressible payloads. Flash-write volume and storage are the binding
/// constraints on the `IoT`/mobile target, so LZ4-on is the safe default.
#[cfg(feature = "projection")]
pub fn projection_defaults() -> KeyspaceCreateOptions {
    table_defaults()
}

/// The single key under which the store-global sequence counter is kept in the
/// `global` partition.
const GLOBAL_SEQ_KEY: &[u8] = b"global_seq";

/// Whether the store maintains the `$all` cross-stream index (the
/// `events_global` partition).
///
/// The `$all` index is a **denormalization**: `append` writes a second full copy
/// of every event's frame keyed by global sequence, so `read_all` is a single
/// sequential scan with no per-row lookup (the read-optimized, `EventStoreDB`-style
/// default). Measured, that copy adds ~27% (120-byte payloads) up to ~2× (large
/// payloads) to on-disk / journal write volume.
///
/// On a **produce-and-sync `IoT` device** — one that appends per-stream and exports
/// upward but never reads `$all` locally — that copy is pure write/storage
/// overhead the device pays but never uses (flash wear + space are the binding
/// constraints there). [`Disabled`](Self::Disabled) skips it entirely.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AllIndex {
    /// Maintain the read-optimized `$all` index (default). `read_all` is a single
    /// sequential scan. Costs the frame copy on every `append`.
    #[default]
    Denormalized,
    /// Do **not** maintain the `$all` index: `append` skips the `events_global`
    /// write (reclaiming the copy) and `read_all` returns
    /// [`FjallError::AllIndexDisabled`](crate::FjallError::AllIndexDisabled). For
    /// produce-and-sync devices that never read `$all` locally. Opt-in and
    /// explicit — a store built this way advertises no working `$all`.
    Disabled,
}

/// The opened fjall keyspaces plus the codecs that read and write them — the
/// crate's **one** owner of the physical layout.
///
/// Every read and write of the `streams` / `events` / `events_global` / `global`
/// (and, under the `snapshot` feature, `snapshots`) partitions goes through a
/// method here, so the rest of the crate — `append`, the atomic-append path, the
/// snapshot store, the export lister — never names a partition or a key format.
///
/// The `$all` **denormalization** lives in exactly one method,
/// [`stage_event`](Self::stage_event): a single event's frame is written under
/// both its per-stream key (`events`) and its global-sequence key
/// (`events_global`). Making that the only site of the dual-write is what lets
/// the denormalization decision be revisited in one place rather than kept in
/// lock-step across two append paths.
pub struct Partitions {
    streams: SingleWriterTxKeyspace,
    events: SingleWriterTxKeyspace,
    events_global: SingleWriterTxKeyspace,
    global: SingleWriterTxKeyspace,
    state_entries: SingleWriterTxKeyspace,
    state_expiry: SingleWriterTxKeyspace,
    #[cfg(feature = "snapshot")]
    snapshots: SingleWriterTxKeyspace,
    #[cfg(feature = "projection")]
    checkpoint_global: SingleWriterTxKeyspace,
    #[cfg(feature = "projection")]
    checkpoint_stream: SingleWriterTxKeyspace,
    /// Whether the `$all` index (`events_global`) is maintained — gates the
    /// second write in [`stage_event`](Self::stage_event) and `read_all`.
    mode: AllIndex,
}

impl Partitions {
    /// Assemble from the keyspaces the builder opened, with the default
    /// (`Denormalized`) `$all` index. Use [`with_all_index`](Self::with_all_index)
    /// to select a different mode.
    ///
    /// The two event-frame partitions are passed as one `(events, events_global)`
    /// pair — they always travel together (normalized + `$all` denormalized copy,
    /// configured from the same `events_config` closure), so grouping them keeps
    /// the arity within the project's five-argument ceiling. `global` is grouped
    /// with the state tables because it holds their revision counter.
    ///
    /// Not `const`: destructuring the event-frame tuple would require dropping
    /// the pair at compile time, which const eval forbids. `new` is only called
    /// at runtime from the builder's `open`, so `const` bought nothing here.
    pub fn new(
        streams: SingleWriterTxKeyspace,
        (events, events_global): (SingleWriterTxKeyspace, SingleWriterTxKeyspace),
        (global, state_entries, state_expiry): (
            SingleWriterTxKeyspace,
            SingleWriterTxKeyspace,
            SingleWriterTxKeyspace,
        ),
        #[cfg(feature = "snapshot")] snapshots: SingleWriterTxKeyspace,
        #[cfg(feature = "projection")] (checkpoint_global, checkpoint_stream): (
            SingleWriterTxKeyspace,
            SingleWriterTxKeyspace,
        ),
    ) -> Self {
        Self {
            streams,
            events,
            events_global,
            global,
            state_entries,
            state_expiry,
            #[cfg(feature = "snapshot")]
            snapshots,
            #[cfg(feature = "projection")]
            checkpoint_global,
            #[cfg(feature = "projection")]
            checkpoint_stream,
            mode: AllIndex::Denormalized,
        }
    }

    /// Set the `$all` index mode (builder-style; consumes and returns `self`).
    #[must_use]
    pub const fn with_all_index(mut self, mode: AllIndex) -> Self {
        self.mode = mode;
        self
    }

    // ----- write-transaction reads --------------------------------------

    /// Point-read the current version counter for `id` within `tx`. Returns `0`
    /// for a stream that does not yet exist; a wrong-sized value is corruption.
    pub fn read_version(&self, tx: &impl Readable, id: &StreamKey) -> Result<u64, FjallError> {
        Ok(self.version_counter(tx, id)?.unwrap_or(0))
    }

    pub(crate) fn guarded_head(
        &self,
        tx: &impl Readable,
        id: &StreamKey,
    ) -> Result<Option<Version>, FjallError> {
        self.version_counter(tx, id)?
            .map(|counter| {
                Version::new(counter).ok_or_else(|| FjallError::CorruptMeta {
                    stream_id: ErrorId::from_display(id),
                })
            })
            .transpose()
    }

    fn version_counter(
        &self,
        tx: &impl Readable,
        id: &StreamKey,
    ) -> Result<Option<u64>, FjallError> {
        tx.get(&self.streams, id.as_ref())
            .map_err(FjallError::Io)?
            .map(|version_bytes| {
                decode_stream_version(&version_bytes).map_err(|_| FjallError::CorruptMeta {
                    stream_id: ErrorId::from_display(id),
                })
            })
            .transpose()
    }

    /// Point-read the store-global sequence counter within `tx`. Absent = `0`.
    /// `id` only labels a corrupt-meta error.
    pub fn read_global(
        &self,
        tx: &SingleWriterWriteTx<'_>,
        id: &StreamKey,
    ) -> Result<u64, FjallError> {
        tx.get(&self.global, GLOBAL_SEQ_KEY)
            .map_err(FjallError::Io)?
            .map_or(Ok(0), |bytes| {
                let raw: [u8; 8] =
                    bytes
                        .as_ref()
                        .try_into()
                        .map_err(|_| FjallError::CorruptMeta {
                            stream_id: ErrorId::from_display(id),
                        })?;
                Ok(u64::from_le_bytes(raw))
            })
    }

    /// The last assigned `$all` position, or `None` before the first append.
    pub fn readable_head(&self, tx: &impl Readable) -> Result<Option<GlobalSeq>, FjallError> {
        tx.get(&self.global, GLOBAL_SEQ_KEY)?
            .map(|stored| {
                stored
                    .as_ref()
                    .try_into()
                    .ok()
                    .and_then(|raw| GlobalSeq::new(u64::from_le_bytes(raw)))
                    .ok_or_else(|| FjallError::CorruptMeta {
                        stream_id: ErrorId::from_display(&"global_seq"),
                    })
            })
            .transpose()
    }

    // ----- write-transaction writes -------------------------------------

    /// Stage one event into the per-stream `events` index, and — when the `$all`
    /// index is [`Denormalized`](AllIndex::Denormalized) — a second full copy
    /// into the `events_global` index within `tx`. **This is the only site of the
    /// `$all` denormalization.**
    ///
    /// The second write is the denormalization that makes `read_all` a
    /// point-read-free sequential scan (see [`AllIndex`]); under
    /// [`AllIndex::Disabled`] it is skipped, reclaiming the ~27%–2× write/storage
    /// the copy costs, at the price of no working `$all` on this store.
    pub fn stage_event(&self, tx: &mut SingleWriterWriteTx<'_>, row: &StagedRow) {
        let slice = Slice::from(row.frame.clone());
        tx.insert(&self.events, &row.event_key, slice.clone());
        if self.mode == AllIndex::Denormalized {
            tx.insert(&self.events_global, &row.global_key, slice);
        }
    }

    /// The configured `$all` index mode. `read_all` consults this to reject
    /// reads on a store built with [`AllIndex::Disabled`].
    pub const fn all_index(&self) -> AllIndex {
        self.mode
    }

    /// Advance the stream version counter for `id` within `tx`.
    pub fn set_version(&self, tx: &mut SingleWriterWriteTx<'_>, id: &[u8], version: u64) {
        tx.insert(&self.streams, id, encode_stream_version(version));
    }

    /// Advance the store-global sequence counter within `tx`.
    pub fn set_global(&self, tx: &mut SingleWriterWriteTx<'_>, global: u64) {
        tx.insert(&self.global, GLOBAL_SEQ_KEY, global.to_le_bytes());
    }

    // ----- read-path keyspace access ------------------------------------

    /// The `events` keyspace, for opening a per-stream bounded scan.
    pub const fn events(&self) -> &SingleWriterTxKeyspace {
        &self.events
    }

    /// The `events_global` keyspace, for opening a `$all` bounded scan.
    pub const fn events_global(&self) -> &SingleWriterTxKeyspace {
        &self.events_global
    }

    /// A lazy, snapshot-pinned iterator over the `streams` partition's keys —
    /// one key per stream id — for the export lister.
    #[cfg(feature = "export")]
    pub fn stream_ids(&self, snapshot: &fjall::Snapshot) -> fjall::Iter {
        snapshot.iter(&self.streams)
    }

    /// Resume listing in the same database view, strictly after the last id.
    #[cfg(feature = "export")]
    pub fn stream_ids_after(
        &self,
        snapshot: &fjall::Snapshot,
        after: Option<&StreamKey>,
    ) -> fjall::Iter {
        after.map_or_else(
            || self.stream_ids(snapshot),
            |id| {
                snapshot.range::<&[u8], _>(
                    &self.streams,
                    (
                        std::ops::Bound::Excluded(id.as_bytes()),
                        std::ops::Bound::Unbounded,
                    ),
                )
            },
        )
    }

    // ----- snapshots (separate transaction from events) ----------------

    /// Point-read a snapshot blob by id.
    #[cfg(feature = "snapshot")]
    pub fn read_snapshot(&self, id: &[u8]) -> Result<Option<Slice>, FjallError> {
        self.snapshots.get(id).map_err(FjallError::Io)
    }

    /// Stage a snapshot blob in the caller's policy-configured transaction.
    #[cfg(feature = "snapshot")]
    pub fn stage_snapshot(&self, tx: &mut SingleWriterWriteTx<'_>, id: &[u8], bytes: &[u8]) {
        tx.insert(&self.snapshots, id, Slice::from(bytes));
    }

    /// Revision-checked `$all` checkpoints, separate from unconditional caches.
    #[cfg(feature = "projection")]
    pub const fn checkpoint_global(&self) -> &SingleWriterTxKeyspace {
        &self.checkpoint_global
    }

    /// Per-stream checkpoints have a separate position domain and namespace.
    #[cfg(feature = "projection")]
    pub const fn checkpoint_stream(&self) -> &SingleWriterTxKeyspace {
        &self.checkpoint_stream
    }

    // ----- white-box test access ----------------------------------------

    /// The `streams` keyspace. `#[cfg(test)]` — white-box tests inspect the
    /// version-counter partition directly.
    #[cfg(test)]
    pub const fn streams(&self) -> &SingleWriterTxKeyspace {
        &self.streams
    }

    /// The `global` keyspace. `#[cfg(test)]` — white-box tests inspect the
    /// counter partition directly.
    #[cfg(test)]
    pub const fn global(&self) -> &SingleWriterTxKeyspace {
        &self.global
    }
}
