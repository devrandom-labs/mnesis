use crate::error::FjallError;
use crate::global_seq::GlobalSeq;
use crate::partition::{AllIndex, Partitions};
use crate::plan;
use crate::scan::{GlobalScan, ScanCursor, StreamScan};
use mnesis::{ErrorId, Version};
use mnesis_store::PendingBatch;
#[cfg(test)]
use mnesis_store::PendingEnvelope;
use mnesis_store::StreamKey;
use mnesis_store::error::{AppendError, AppendValidationError};
use mnesis_store::store::{AllWatermarkStore, RawEventStore};
use mnesis_store::table::ClockSource;
use mnesis_store::wake::WakeSource;
use mnesis_wake::{NotifyError, StreamNotifiers, WakeReg};
use std::sync::Arc;

/// Fjall-backed event store.
///
/// Holds the transactional keyspace and partitions: `streams` maps
/// ID bytes to a version counter for optimistic concurrency, `events`
/// stores event rows keyed by `[u16 BE id_len][id_bytes][u64 BE version]`.
///
/// The `global` partition holds the store-wide global sequence counter.
/// When the `snapshot` feature is enabled, an additional `snapshots`
/// partition is available for storing aggregate snapshots.
///
/// Constructed by the public builder; accessed only on the blocking worker.
pub struct Storage {
    pub(crate) durability: crate::Durability,
    pub(crate) db: fjall::SingleWriterTxDatabase,
    /// The opened keyspaces and the on-disk layout — the one owner of every
    /// partition read/write (see [`Partitions`]).
    pub(crate) partitions: Partitions,
    /// Per-stream wake registry. After a policy-compliant commit to stream `X`,
    /// `append` calls `wake(X)`, rousing only the subscribers parked on
    /// `X` rather than every subscriber in the store.
    pub(crate) notifiers: Arc<StreamNotifiers>,
    /// Read once per state-table commit, inside its writer transaction.
    pub(crate) clock: Arc<dyn ClockSource>,
}

impl Storage {
    /// The acknowledgment policy used for every event and state write.
    #[must_use]
    pub const fn durability(&self) -> crate::Durability {
        self.durability
    }

    /// Sync journal data and metadata for all completed writes, including
    /// writes acknowledged with [`crate::Durability::Buffered`]. This is a
    /// synchronous operation and does not wait for concurrent pending writes.
    ///
    /// # Errors
    ///
    /// A persistence error leaves the outcome uncertain. Reopen and inspect
    /// committed versions/checkpoints before retrying; errors do not promise
    /// rollback. The same rule applies to write errors during journal commit.
    pub fn flush(&self) -> Result<(), FjallError> {
        self.db
            .persist(fjall::PersistMode::SyncAll)
            .map_err(FjallError::Io)
    }

    pub(crate) fn write_tx(&self) -> fjall::SingleWriterWriteTx<'_> {
        self.db
            .write_tx()
            .durability(Some(self.durability.persist_mode()))
    }

    /// Stage the checked stream append in the caller's transaction. Both an
    /// ordinary append and a recorded command use these exact rows and receipt.
    pub(crate) fn stage_append(
        &self,
        tx: &mut fjall::SingleWriterWriteTx<'_>,
        id: &StreamKey,
        expected_version: Option<Version>,
        prepared: plan::PreparedRun<'_>,
    ) -> Result<GlobalSeq, AppendError<FjallError>> {
        let current_version = self
            .partitions
            .read_version(tx, id)
            .map_err(AppendError::from_store)?;
        self.stage_append_at(tx, id, (current_version, expected_version), prepared)
    }

    pub(crate) fn stage_append_at(
        &self,
        tx: &mut fjall::SingleWriterWriteTx<'_>,
        id: &StreamKey,
        (current_version, expected_version): (u64, Option<Version>),
        prepared: plan::PreparedRun<'_>,
    ) -> Result<GlobalSeq, AppendError<FjallError>> {
        // Kernel-owned contract: optimistic concurrency + strict-sequential
        // versions, shared by every adapter (see `mnesis_store::store`).
        mnesis_store::store::validate_append_versions(
            current_version,
            expected_version,
            prepared.envelopes,
            id,
        )
        .map_err(|e| fjall_validation_err(id, &e))?;

        // Read the current store-global sequence counter (monotonic, shared
        // across all streams). Absent key = no events appended yet.
        let current_global = self
            .partitions
            .read_global(tx, id)
            .map_err(AppendError::from_store)?;

        // Pure plan: encode/stage every event with a running GlobalSeq (the
        // version sequence was just validated by the kernel contract above). The
        // entire write body lives in `plan::plan_prepared_run`, unit-tested with no fjall
        // (mirrors postgres `narrow_inserts`) — the same core the atomic-append
        // path stages with.
        let planned = plan::plan_prepared_run(current_version, current_global, id, prepared)
            .map_err(|e| append_plan_err(id, &e))?;

        // Stage each event into both indexes via the one dual-write site, then
        // advance both counters — all in the same transaction so they commit
        // together. `PendingBatch` is non-empty by construction, so `plan_run`
        // staged at least one event and `ending_global` is the position it
        // assigned to the run's last event.
        for row in &planned.rows {
            self.partitions.stage_event(tx, row);
        }
        self.partitions.set_global(tx, planned.ending_global);
        self.partitions
            .set_version(tx, id.as_ref(), planned.new_version);

        GlobalSeq::new(planned.ending_global).ok_or_else(|| {
            AppendError::from_store(FjallError::CorruptMeta {
                stream_id: ErrorId::from_display(id),
            })
        })
    }
}

/// Map a neutral [`plan::PlanError`] into the single-stream [`AppendError`]
/// domain. A version-sequence overflow becomes a `Store(VersionOverflow)`, NOT
/// a `Conflict` — overflow is not a retry-eligible concurrency conflict (rule
/// 3), and this matches the atomic-append path's handling.
pub fn append_plan_err(id: &StreamKey, e: &plan::PlanError) -> AppendError<FjallError> {
    match *e {
        plan::PlanError::VersionOverflow => AppendError::from_store(FjallError::VersionOverflow),
        plan::PlanError::GlobalSeqOverflow => {
            AppendError::from_store(FjallError::GlobalSeqOverflow)
        }
        plan::PlanError::InvalidInput { version, reason } => {
            AppendError::from_store(FjallError::InvalidInput {
                stream_id: ErrorId::from_display(id),
                version,
                reason,
            })
        }
    }
}

/// Map the kernel-neutral [`AppendValidationError`] (the append contract:
/// optimistic concurrency + strict-sequential versions) into this adapter's
/// `AppendError`. Overflow is never a retry-eligible `Conflict` (rule 3).
fn fjall_validation_err(id: &StreamKey, e: &AppendValidationError) -> AppendError<FjallError> {
    match *e {
        AppendValidationError::Conflict {
            expected, actual, ..
        } => AppendError::Conflict {
            stream_id: ErrorId::from_display(id),
            expected,
            actual,
        },
        AppendValidationError::VersionOverflow => {
            AppendError::from_store(FjallError::VersionOverflow)
        }
    }
}

impl RawEventStore for Storage {
    type Error = FjallError;
    type Stream = ScanCursor<StreamScan>;
    type AllPosition = GlobalSeq;
    type AllStream = ScanCursor<GlobalScan>;

    #[allow(
        clippy::significant_drop_tightening,
        reason = "tx must be held across concurrency check + inserts + commit"
    )]
    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        let id_bytes = id.as_ref();
        crate::limits::validate_key(id_bytes, crate::MAX_STREAM_ID_LEN)
            .map_err(AppendError::from_store)?;

        let prepared = plan::prepare_run(envelopes).map_err(|e| append_plan_err(id, &e))?;

        let mut tx = self.write_tx();

        let position = self.stage_append(&mut tx, id, expected_version, prepared)?;

        // Atomic cross-partition commit.
        tx.commit()
            .map_err(|e| AppendError::from_store(FjallError::Io(e)))?;

        // Wake AFTER commit satisfies the selected policy so subscribers read
        // already-visible data. `wake` bumps the per-stream generation AND the
        // store-wide `$all` generation (a per-stream commit is an `$all` event).
        self.notifiers.wake(id_bytes);

        Ok(position)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        crate::limits::validate_key(id.as_ref(), crate::MAX_STREAM_ID_LEN)?;
        // A single bounded range scan; a nonexistent stream simply yields an
        // empty range, so no separate existence check is needed.
        ScanCursor::open_snapshot(
            &self.db.read_tx(),
            self.partitions.events(),
            StreamScan {
                id: id.clone(),
                label: ErrorId::from_display(id),
            },
            from,
        )
    }

    async fn read_all(&self, from: Option<GlobalSeq>) -> Result<Self::AllStream, Self::Error> {
        // A store built with `AllIndex::Disabled` maintains no `$all` index, so
        // there is nothing to scan — surface it explicitly (produce-and-sync
        // configuration; append + per-stream reads are unaffected).
        if self.partitions.all_index() == AllIndex::Disabled {
            return Err(FjallError::AllIndexDisabled);
        }
        // `$all` resume is **exclusive**: open strictly after `from`. The
        // `ScanCursor` keyset bound is inclusive, so resume at `from.next()`
        // (None = from the first position). At the `GlobalSeq::MAX` ceiling
        // there is no successor — nothing is strictly after it — so the resume
        // anchor collapses to `None` and the cursor is empty, never a re-read of
        // the ceiling event. Mirrors `StreamCatchup::read_after` in mnesis-store.
        from.map_or(Some(GlobalSeq::INITIAL), GlobalSeq::next)
            .map_or_else(
                || {
                    Ok(ScanCursor::open_empty(
                        self.partitions.events_global(),
                        GlobalScan,
                    ))
                },
                |after| ScanCursor::open(self.partitions.events_global(), GlobalScan, after),
            )
    }
}

/// Appends commit one at a time and advance the counter in the same
/// transaction as their events, so the committed counter is already settled.
impl AllWatermarkStore for Storage {
    async fn await_readable_head(&self) -> Result<Option<GlobalSeq>, FjallError> {
        if self.partitions.all_index() == AllIndex::Disabled {
            return Err(FjallError::AllIndexDisabled);
        }
        self.partitions.readable_head(&self.db.read_tx())
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// SnapshotStore<Vec<u8>, Version> implementation
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(feature = "snapshot")]
mod snapshot_impl {
    use super::{ErrorId, FjallError, Storage, Version};
    use crate::snapshot::{decode_snapshot_value, encode_snapshot_value};
    use mnesis::Id;
    use mnesis_store::state::{Hydrated, SnapshotStore};
    use std::num::NonZeroU32;

    impl SnapshotStore<Vec<u8>, Version> for Storage {
        type Error = FjallError;

        async fn hydrate(
            &self,
            id: &impl Id,
            schema_version: NonZeroU32,
        ) -> Result<Hydrated<Vec<u8>, Version>, FjallError> {
            crate::limits::validate_key(id.as_ref(), crate::MAX_KEY_LEN)?;
            // Snapshot key is the ID bytes directly.
            let Some(bytes) = self.partitions.read_snapshot(id.as_ref())? else {
                return Ok(Hydrated::Absent);
            };

            let (schema_version_raw, version_raw, payload) = decode_snapshot_value(&bytes)
                .map_err(|_| FjallError::CorruptValue {
                    stream_id: ErrorId::from_display(id),
                    version: None,
                })?;

            // A stored schema version is always >= 1 (commit writes a
            // `NonZeroU32`); a zero is corruption, not a stale snapshot.
            let stored_schema =
                NonZeroU32::new(schema_version_raw).ok_or_else(|| FjallError::CorruptValue {
                    stream_id: ErrorId::from_display(id),
                    version: None,
                })?;
            if stored_schema != schema_version {
                return Ok(Hydrated::Stale { stored_schema });
            }

            let position = Version::new(version_raw).ok_or_else(|| FjallError::CorruptValue {
                stream_id: ErrorId::from_display(id),
                version: None,
            })?;

            Ok(Hydrated::Found {
                position,
                state: payload.to_vec(),
            })
        }

        async fn commit(
            &self,
            id: &impl Id,
            schema_version: NonZeroU32,
            position: Version,
            state: &Vec<u8>,
        ) -> Result<(), FjallError> {
            crate::limits::validate_key(id.as_ref(), crate::MAX_KEY_LEN)?;
            let mut buf = Vec::new();
            encode_snapshot_value(&mut buf, schema_version.get(), position.as_u64(), state)?;
            let mut tx = self.write_tx();
            self.partitions.stage_snapshot(&mut tx, id.as_ref(), &buf);
            tx.commit().map_err(FjallError::Io)
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// AtomicAppend — commit N per-stream runs in ONE cross-partition transaction
// (export/import, issue #145 + #220). The primitive `Atomicity::WholeChunk`
// import needs and that per-stream `RawEventStore::append` cannot provide.
// ═══════════════════════════════════════════════════════════════════════════

/// Mirrors `InMemoryStore::atomic_append_many`'s two-phase discipline, but the
/// whole batch lands in a single fjall `write_tx` spanning every partition
/// (`streams`, `events`, `events_global`, `global`): either every run commits
/// or — on any conflict, overflow, or encode failure — the transaction is
/// dropped uncommitted and **nothing** lands across **any** partition (CLAUDE
/// rule 1). A second `write_tx` or a per-stream commit loop would be the bug
/// this is built to prevent.
#[cfg(feature = "import")]
mod atomic_append_impl {
    use super::{ErrorId, FjallError, GlobalSeq, Storage, StreamKey, Version};
    use crate::plan;
    use mnesis_store::import::{
        AtomicAppend, AtomicAppendError, PlannedAppend, validate_atomic_runs,
        validate_distinct_targets,
    };

    type Tx<'a> = fjall::SingleWriterWriteTx<'a>;

    /// Map a neutral [`plan::PlanError`] into the [`AtomicAppendError`] domain.
    /// A per-run sequential violation surfaces as `Conflict { index }`, but it is
    /// unreachable in practice: `validate_atomic_writes` already proved every run
    /// sequential before any staging. Overflow / encode failures map to `Store`,
    /// never `Conflict` (rule 3).
    fn atomic_plan_err(target: &StreamKey, e: &plan::PlanError) -> AtomicAppendError<FjallError> {
        match *e {
            plan::PlanError::VersionOverflow => {
                AtomicAppendError::Store(FjallError::VersionOverflow)
            }
            plan::PlanError::GlobalSeqOverflow => {
                AtomicAppendError::Store(FjallError::GlobalSeqOverflow)
            }
            plan::PlanError::InvalidInput { version, reason } => {
                AtomicAppendError::Store(FjallError::InvalidInput {
                    stream_id: ErrorId::from_display(target),
                    version,
                    reason,
                })
            }
        }
    }

    impl Storage {
        /// Validate each distinct target against its committed head in the
        /// transaction; duplicate targets have already been rejected.
        fn validate_atomic_writes(
            &self,
            tx: &Tx<'_>,
            writes: &[PlannedAppend],
        ) -> Result<(), AtomicAppendError<FjallError>> {
            for (index, w) in writes.iter().enumerate() {
                let actual = self
                    .partitions
                    .read_version(tx, &w.target)
                    .map_err(AtomicAppendError::Store)?;
                let expected = w.expected_version.map_or(0, Version::as_u64);
                let conflict = || AtomicAppendError::Conflict {
                    index,
                    actual: Version::new(actual),
                };
                if actual != expected {
                    return Err(conflict());
                }
            }
            Ok(())
        }

        /// Phase 2 — stage + write every run into all partitions in the SAME
        /// transaction, stamping each event with the next `GlobalSeq` via one
        /// running counter shared across all streams (monotonic; gaps
        /// permitted). `writes` is non-empty (the caller returns early on
        /// empty), so `writes[0]` labels a corrupt global-counter error.
        ///
        /// Returns the `GlobalSeq` stamped on the LAST event committed — the
        /// highest position of the whole batch, since the running counter is
        /// monotonic across every run (#330).
        fn write_atomic_runs(
            &self,
            tx: &mut Tx<'_>,
            prepared: Vec<(&PlannedAppend, plan::PreparedRun<'_>)>,
        ) -> Result<GlobalSeq, AtomicAppendError<FjallError>> {
            let start_global = self
                .partitions
                .read_global(tx, &prepared[0].0.target)
                .map_err(AtomicAppendError::Store)?;
            let mut global = start_global;
            let first_target = &prepared[0].0.target;
            for (w, frames) in prepared {
                // `validate_atomic_writes` already matched this run's head to the
                // committed head, so plan from `expected_version` (== the
                // head). `plan_run` re-derives the very same staged rows the
                // single-stream `append` does — ONE encode implementation shared
                // by both write paths, threading the running GlobalSeq across runs.
                let current_version = w.expected_version.map_or(0, Version::as_u64);
                let planned = plan::plan_prepared_run(current_version, global, &w.target, frames)
                    .map_err(|e| atomic_plan_err(&w.target, &e))?;
                for row in &planned.rows {
                    self.partitions.stage_event(tx, row);
                }
                // Advance the stream version counter to the run's last version.
                // Every run is non-empty (`PlannedAppend` carries a head), so
                // this is unconditional.
                self.partitions
                    .set_version(tx, w.target.as_ref(), planned.new_version);
                global = planned.ending_global;
            }
            // Advance the global counter once, in the same transaction. `writes`
            // is non-empty and every run carries at least one event, so the
            // counter always moved past `start_global`.
            self.partitions.set_global(tx, global);
            // `global` is `start_global + total events >= 1`, so it is `>= 1`. A
            // zero would be a corrupt counter, not an overflow (rule 3), and the
            // first write's target labels it.
            GlobalSeq::new(global).ok_or_else(|| {
                AtomicAppendError::Store(FjallError::CorruptMeta {
                    stream_id: ErrorId::from_display(first_target),
                })
            })
        }
    }

    impl AtomicAppend for Storage {
        #[allow(
            clippy::significant_drop_tightening,
            reason = "the single write_tx is held across validation + every insert + commit so the whole batch is one atomic transaction (rule 1)"
        )]
        async fn atomic_append_many(
            &self,
            writes: &[PlannedAppend],
        ) -> Result<Option<GlobalSeq>, AtomicAppendError<FjallError>> {
            // Nothing to commit — don't open an empty transaction, and there is
            // no position to return (#330).
            if writes.is_empty() {
                return Ok(None);
            }

            validate_distinct_targets(writes.iter().map(|write| &write.target))?;
            validate_atomic_runs(writes)?;
            for write in writes {
                crate::limits::validate_key(write.target.as_ref(), crate::MAX_STREAM_ID_LEN)
                    .map_err(AtomicAppendError::Store)?;
            }

            let prepared = writes
                .iter()
                .map(|write| {
                    plan::prepare_run(write.batch())
                        .map(|frames| (write, frames))
                        .map_err(|error| atomic_plan_err(&write.target, &error))
                })
                .collect::<Result<Vec<_>, _>>()?;

            // One write_tx spans validation, every partition insert, and the
            // commit. Any early Err drops `tx` uncommitted → nothing lands
            // across any partition (the whole point of this card).
            let mut tx = self.write_tx();
            self.validate_atomic_writes(&tx, writes)?;
            let last_position = self.write_atomic_runs(&mut tx, prepared)?;
            tx.commit()
                .map_err(|e| AtomicAppendError::Store(FjallError::Io(e)))?;

            // Wake AFTER commit satisfies the selected policy so subscribers read
            // already-visible data: one wake per touched stream (each also
            // bumps the `$all` generation).
            for w in writes {
                self.notifiers.wake(w.target.as_ref());
            }
            Ok(Some(last_position))
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// StreamLister — lazily enumerate stream ids for export (issue #145 + #220).
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(feature = "export")]
pub mod stream_lister_impl {
    use super::{FjallError, Storage};
    use bytes::Bytes;
    use core::pin::Pin;
    use core::task::{Context, Poll};
    use mnesis_store::StreamKey;
    use mnesis_store::export::StreamLister;

    /// A lazy cursor over the `streams` partition's keys — each key is one
    /// stream id. Wraps a single snapshot-pinned `fjall::Iter` (a lazy k-way LSM
    /// merge that pulls the next block only when the current drains), so it
    /// streams ids in bounded memory rather than materializing them all (unlike
    /// `InMemoryStore`'s eager `collect()`). Snapshot-consistent at open: the id
    /// set is a torn-free point-in-time view.
    pub struct StreamIdCursor {
        iter: fjall::Iter,
        /// Once an error is yielded the cursor is poisoned: subsequent polls
        /// return `None` rather than silently skipping ids (mirrors `ScanCursor`).
        poisoned: bool,
    }

    impl StreamIdCursor {
        pub const fn from_iter(iter: fjall::Iter) -> Self {
            Self {
                iter,
                poisoned: false,
            }
        }
        fn poll_one(&mut self) -> Option<Result<StreamKey, FjallError>> {
            if self.poisoned {
                return None;
            }
            // `key()` loads the key only (no value): an id enumeration never
            // needs the stored version counter, and the `bytes_1` feature makes
            // the `Slice → Bytes` conversion zero-copy into the `StreamKey`.
            match self.iter.next()?.key() {
                Ok(key) => Some(Ok(StreamKey::from_bytes(Bytes::from(key)))),
                Err(e) => {
                    self.poisoned = true;
                    Some(Err(FjallError::Io(e)))
                }
            }
        }
    }

    impl crate::blocking::Cursor for StreamIdCursor {
        type Item = StreamKey;
        fn next_row(&mut self) -> Option<(Result<StreamKey, FjallError>, usize)> {
            self.poll_one().map(|item| {
                let size = item.as_ref().map_or(0, |id| id.as_ref().len());
                (item, size)
            })
        }
    }

    // `fjall::Iter` is `Unpin`, so the cursor is `Unpin` and `get_mut()` is sound.
    impl futures::Stream for StreamIdCursor {
        type Item = Result<StreamKey, FjallError>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.get_mut().poll_one())
        }
    }

    impl StreamLister for Storage {
        type StreamList = StreamIdCursor;

        async fn list_streams(&self) -> Result<Self::StreamList, FjallError> {
            Ok(StreamIdCursor::from_iter(
                self.partitions.stream_ids(&self.db.read_tx()),
            ))
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// WakeSource impl — adapter-pluggable live wake for the generic subscription
// loop assembled in `mnesis_store::subscription::Subscription`.
// ═══════════════════════════════════════════════════════════════════════════

/// Delegates wake-routing to the store's [`StreamNotifiers`]. `append` already
/// wakes the registry (per-stream + `$all`) after a policy-compliant commit, so a
/// registration armed before a concurrent append is roused once that append's
/// events are visible.
impl WakeSource for Storage {
    type Registration = WakeReg;
    type Error = NotifyError;

    fn register(&self, stream: Option<&[u8]>) -> Result<Self::Registration, Self::Error> {
        self.notifiers.register(stream)
    }

    fn wake(&self, stream: &[u8]) {
        self.notifiers.wake(stream);
    }
}

#[cfg(test)]
use crate::FjallStore;

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
pub mod read_test_helpers {
    use super::*;
    use mnesis_store::envelope::pending_envelope;

    /// Build a [`StreamKey`] for the in-crate tests — the byte-level store API
    /// speaks `StreamKey` directly (issue #245).
    pub fn sk(s: &str) -> StreamKey {
        StreamKey::from_slice(s.as_bytes())
    }

    // Opens a default store. The cursor is a single lazy `fjall::Iter` that
    // reads the whole range, so there is no batch knob to configure.
    pub fn temp_store() -> (FjallStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(dir.path().join("db")).open().unwrap();
        (store, dir)
    }

    pub async fn seed(store: &FjallStore, id: &StreamKey, count: u64) {
        for v in 1..=count {
            let env = pending_envelope(Version::new(v).unwrap())
                .event_type("E")
                .payload(b"payload".to_vec())
                .build()
                .unwrap();
            store
                .append(
                    id,
                    Version::new(v - 1),
                    PendingBatch::new(&[env]).expect("non-empty"),
                )
                .await
                .unwrap();
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
#[allow(clippy::panic, reason = "test code")]
mod tests {
    use super::*;
    use crate::wire_key::encode_global_key;
    use fjall::Slice;
    use futures::StreamExt;
    use mnesis_store::envelope::pending_envelope;
    use mnesis_store::wire;

    fn sk(s: &str) -> StreamKey {
        StreamKey::from_slice(s.as_bytes())
    }

    fn make_envelope(version: u64, event_type: &'static str, payload: &[u8]) -> PendingEnvelope {
        pending_envelope(Version::new(version).expect("test version must be > 0"))
            .event_type(event_type)
            .payload(payload.to_vec())
            .build()
            .expect("valid envelope")
    }

    fn temp_store() -> (FjallStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(dir.path().join("db")).open().unwrap();
        (store, dir)
    }

    /// Build a valid V2 wire-frame value (`schema_version` 1, no metadata) for
    /// white-box insertion into the `events_global` partition — used by the
    /// corruption / burned-position tests that need to plant rows directly.
    fn frame_value(event_type: &str, payload: &[u8]) -> Slice {
        let sv = mnesis_store::value::SchemaVersion::from_u32(1).unwrap();
        let et = mnesis_store::value::EventType::from_bytes(bytes::Bytes::copy_from_slice(
            event_type.as_bytes(),
        ))
        .unwrap();
        let pl = mnesis_store::value::Payload::from_bytes(bytes::Bytes::copy_from_slice(payload))
            .unwrap();
        Slice::from(wire::encode_frame(sv, &et, &pl, None).unwrap().value)
    }

    // ---- append tests ----

    #[tokio::test]
    async fn append_to_new_stream() {
        let (store, _dir) = temp_store();
        let env = make_envelope(1, "Created", b"payload");

        let result = store
            .append(
                &sk("stream-1"),
                None,
                PendingBatch::new(&[env]).expect("non-empty"),
            )
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn append_multiple_events() {
        let (store, _dir) = temp_store();
        let envs = vec![
            make_envelope(1, "Created", b"p1"),
            make_envelope(2, "Updated", b"p2"),
            make_envelope(3, "Updated", b"p3"),
        ];

        let result = store
            .append(
                &sk("stream-1"),
                None,
                PendingBatch::new(&envs).expect("non-empty batch"),
            )
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn append_detects_version_conflict() {
        let (store, _dir) = temp_store();
        let env1 = make_envelope(1, "Created", b"p1");
        store
            .append(
                &sk("stream-1"),
                None,
                PendingBatch::new(&[env1]).expect("non-empty"),
            )
            .await
            .unwrap();

        // Try appending with wrong expected version (None instead of Some(1)).
        let env2 = make_envelope(1, "Duplicate", b"p2");
        let result = store
            .append(
                &sk("stream-1"),
                None,
                PendingBatch::new(&[env2]).expect("non-empty"),
            )
            .await;
        assert!(result.is_err());
        match result.unwrap_err() {
            AppendError::Conflict {
                expected, actual, ..
            } => {
                assert_eq!(expected, None);
                assert_eq!(actual, Version::new(1));
            }
            // AppendError is #[non_exhaustive] (#209): the wildcard covers
            // Store and any future variant — only Conflict is expected.
            other => panic!("expected Conflict, got: {other}"),
        }
    }

    #[tokio::test]
    async fn conflict_truncates_overlong_stream_id_with_ellipsis() {
        let (store, _dir) = temp_store();
        // A >64-byte id forces the ErrorId<64> stream-id label to truncate;
        // truncation must be visually signalled with a trailing ellipsis
        // (CLAUDE.md "truncation must be visually signalled").
        let long = "x".repeat(200);
        let env = make_envelope(1, "E", b"p");
        // New stream + Some(expected) → immediate optimistic-concurrency conflict.
        let err = store
            .append(
                &sk(&long),
                Version::new(1),
                PendingBatch::new(&[env]).expect("non-empty"),
            )
            .await
            .unwrap_err();
        match err {
            AppendError::Conflict { stream_id, .. } => {
                assert!(stream_id.as_str().len() <= 64);
                assert!(
                    stream_id.as_str().ends_with('…'),
                    "overlong stream id must be truncated with an ellipsis, got {stream_id:?}"
                );
            }
            // AppendError is #[non_exhaustive] (#209): the wildcard covers
            // Store and any future variant — only Conflict is expected.
            other => panic!("expected Conflict, got: {other}"),
        }
    }

    #[tokio::test]
    async fn append_to_nonexistent_stream_with_nonzero_version_fails() {
        let (store, _dir) = temp_store();
        let env = make_envelope(6, "Created", b"payload");

        let result = store
            .append(
                &sk("stream-1"),
                Version::new(5),
                PendingBatch::new(&[env]).expect("non-empty"),
            )
            .await;
        assert!(result.is_err());
        match result.unwrap_err() {
            AppendError::Conflict {
                expected, actual, ..
            } => {
                assert_eq!(expected, Version::new(5));
                assert_eq!(actual, None);
            }
            // AppendError is #[non_exhaustive] (#209): the wildcard covers
            // Store and any future variant — only Conflict is expected.
            other => panic!("expected Conflict, got: {other}"),
        }
    }

    #[tokio::test]
    async fn append_writes_events_global_index() {
        let (store, _dir) = temp_store();
        let id = sk("acct-1");
        let env = pending_envelope(Version::new(1).unwrap())
            .event_type("Created")
            .payload(b"x".to_vec())
            .build()
            .unwrap();
        store
            .append(&id, None, PendingBatch::new(&[env]).expect("non-empty"))
            .await
            .unwrap();

        // The index holds exactly one row, keyed by
        // [global_seq=1][id_len=6]["acct-1"][version=1] (#333, layout A2).
        let key = crate::wire_key::encode_global_key(1, b"acct-1", 1).unwrap();
        let got = store
            .storage
            .partitions
            .events_global()
            .inner()
            .get(key)
            .unwrap();
        assert!(
            got.is_some(),
            "append must write an events_global index row"
        );
        assert_eq!(
            store
                .storage
                .partitions
                .events_global()
                .inner()
                .iter()
                .count(),
            1,
            "events_global must contain exactly one row after one append"
        );
    }

    // ---- read_stream tests ----

    #[tokio::test]
    async fn read_after_append_returns_events() {
        let (store, _dir) = temp_store();
        let envs = vec![
            make_envelope(1, "Created", b"p1"),
            make_envelope(2, "Updated", b"p2"),
        ];
        store
            .append(
                &sk("stream-1"),
                None,
                PendingBatch::new(&envs).expect("non-empty batch"),
            )
            .await
            .unwrap();

        let mut stream = store
            .read_stream(&sk("stream-1"), Version::new(1).unwrap())
            .await
            .unwrap();

        {
            let env = stream.next().await.unwrap().unwrap();
            assert_eq!(env.version(), Version::new(1).unwrap());
            assert_eq!(env.event_type(), "Created");
            assert_eq!(env.payload(), b"p1");
        }

        {
            let env = stream.next().await.unwrap().unwrap();
            assert_eq!(env.version(), Version::new(2).unwrap());
            assert_eq!(env.event_type(), "Updated");
            assert_eq!(env.payload(), b"p2");
        }

        assert!(stream.next().await.is_none());
    }

    // ---- version tracking tests ----

    #[tokio::test]
    async fn version_tracks_across_appends() {
        let (store, _dir) = temp_store();
        store
            .append(
                &sk("s"),
                None,
                PendingBatch::new(&[make_envelope(1, "A", b"")]).expect("non-empty"),
            )
            .await
            .unwrap();
        store
            .append(
                &sk("s"),
                Version::new(1),
                PendingBatch::new(&[make_envelope(2, "B", b"")]).expect("non-empty"),
            )
            .await
            .unwrap();

        let mut stream = store
            .read_stream(&sk("s"), Version::new(1).unwrap())
            .await
            .unwrap();
        {
            let e1 = stream.next().await.unwrap().unwrap();
            assert_eq!(e1.version().as_u64(), 1);
        }
        {
            let e2 = stream.next().await.unwrap().unwrap();
            assert_eq!(e2.version().as_u64(), 2);
        }
        assert!(stream.next().await.is_none());
    }

    // ---- bounded-read tests (single lazy Iter, no pagination) ----

    #[tokio::test]
    async fn read_yields_all_rows_in_order() {
        use crate::store::read_test_helpers::{seed, sk as btid, temp_store};
        let (store, _dir) = temp_store();
        let id = btid("s");
        seed(&store, &id, 14).await;
        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, (1..=14).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn read_terminates_at_end_of_stream() {
        use crate::store::read_test_helpers::{seed, sk as btid, temp_store};
        let (store, _dir) = temp_store();
        let id = btid("s");
        seed(&store, &id, 8).await;
        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut count = 0u64;
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            item.unwrap();
            count += 1;
        }
        assert_eq!(count, 8);
    }

    #[tokio::test]
    async fn read_from_midpoint() {
        use crate::store::read_test_helpers::{seed, sk as btid, temp_store};
        let (store, _dir) = temp_store();
        let id = btid("s");
        seed(&store, &id, 10).await;
        let mut stream = store
            .read_stream(&id, Version::new(6).unwrap())
            .await
            .unwrap();
        let mut seen = Vec::new();
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, vec![6, 7, 8, 9, 10]);
    }

    #[tokio::test]
    async fn read_reopened_store_recovers_all() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let id = sk("s");
        {
            let store = FjallStore::builder(&path).open().unwrap();
            for v in 1..=10u64 {
                let env = make_envelope(v, "E", b"payload");
                store
                    .append(
                        &id,
                        Version::new(v - 1),
                        PendingBatch::new(&[env]).expect("non-empty"),
                    )
                    .await
                    .unwrap();
            }
            store.close().await.unwrap();
        }
        let store = FjallStore::builder(&path).open().unwrap();
        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, (1..=10).collect::<Vec<_>>());
    }

    // ---- read_all tests ----

    #[tokio::test]
    async fn read_all_yields_global_order_across_streams() {
        let dir = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(dir.path().join("db")).open().unwrap();
        let a = sk("a");
        let b = sk("b");

        let mk = |v: u64, p: &[u8]| {
            pending_envelope(Version::new(v).unwrap())
                .event_type("E")
                .payload(p.to_vec())
                .build()
                .unwrap()
        };
        store
            .append(
                &a,
                None,
                PendingBatch::new(&[mk(1, b"a1")]).expect("non-empty"),
            )
            .await
            .unwrap();
        store
            .append(
                &b,
                None,
                PendingBatch::new(&[mk(1, b"b1")]).expect("non-empty"),
            )
            .await
            .unwrap();
        store
            .append(
                &a,
                Some(Version::new(1).unwrap()),
                PendingBatch::new(&[mk(2, b"a2")]).expect("non-empty"),
            )
            .await
            .unwrap();

        let mut all = store.read_all(None).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = all.next().await {
            let (pos, key, env) = item.unwrap();
            seen.push((
                pos.as_u64(),
                key.as_bytes().to_vec(),
                env.payload().to_vec(),
            ));
        }
        // Positive attribution: each `$all` item carries its origin stream key
        // in exact interleaving order [a, b, a] (#333).
        assert_eq!(
            seen,
            vec![
                (1, b"a".to_vec(), b"a1".to_vec()),
                (2, b"b".to_vec(), b"b1".to_vec()),
                (3, b"a".to_vec(), b"a2".to_vec()),
            ],
        );
    }

    #[tokio::test]
    async fn read_all_from_is_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(dir.path().join("db")).open().unwrap();
        let a = sk("a");
        let mk = |v: u64| {
            #[allow(
                clippy::as_conversions,
                clippy::cast_possible_truncation,
                reason = "test code: v stays within 1..=3"
            )]
            pending_envelope(Version::new(v).unwrap())
                .event_type("E")
                .payload(vec![v as u8])
                .build()
                .unwrap()
        };
        store
            .append(&a, None, PendingBatch::new(&[mk(1)]).expect("non-empty"))
            .await
            .unwrap();
        store
            .append(
                &a,
                Some(Version::new(1).unwrap()),
                PendingBatch::new(&[mk(2)]).expect("non-empty"),
            )
            .await
            .unwrap();
        store
            .append(
                &a,
                Some(Version::new(2).unwrap()),
                PendingBatch::new(&[mk(3)]).expect("non-empty"),
            )
            .await
            .unwrap();

        // Exclusive: strictly after position 1 → [2, 3].
        let mut all = store
            .read_all(Some(GlobalSeq::new(1).unwrap()))
            .await
            .unwrap();
        let mut seqs = Vec::new();
        while let Some(item) = all.next().await {
            seqs.push(item.unwrap().0.as_u64());
        }
        assert_eq!(seqs, vec![2, 3]);
    }

    #[tokio::test]
    async fn read_all_survives_reopen() {
        // Lifecycle: append V2 frames across two interleaved streams, close,
        // reopen, recover EVERY event with the SAME $all positions — the
        // key-derived positions persist across reopen, not just the payloads.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let a = sk("a");
        let b = sk("b");
        {
            let store = FjallStore::builder(&path).open().unwrap();
            // a@1, a@2, b@1, a@3 → positions 1,2,3,4 interleaving the streams.
            store
                .append(
                    &a,
                    None,
                    PendingBatch::new(&[
                        make_envelope(1, "A1", b"a1"),
                        make_envelope(2, "A2", b"a2"),
                    ])
                    .expect("non-empty batch"),
                )
                .await
                .unwrap();
            store
                .append(
                    &b,
                    None,
                    PendingBatch::new(&[make_envelope(1, "B1", b"b1")]).expect("non-empty"),
                )
                .await
                .unwrap();
            store
                .append(
                    &a,
                    Version::new(2),
                    PendingBatch::new(&[make_envelope(3, "A3", b"a3")]).expect("non-empty"),
                )
                .await
                .unwrap();
            store.close().await.unwrap();
        }
        let store = FjallStore::builder(&path).open().unwrap();
        let mut all = store.read_all(None).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = all.next().await {
            let (pos, key, env) = item.unwrap();
            seen.push((
                pos.as_u64(),
                key.as_bytes().to_vec(),
                env.event_type().to_owned(),
                env.payload().to_vec(),
            ));
        }
        assert_eq!(
            seen,
            vec![
                (1, b"a".to_vec(), "A1".to_owned(), b"a1".to_vec()),
                (2, b"a".to_vec(), "A2".to_owned(), b"a2".to_vec()),
                (3, b"b".to_vec(), "B1".to_owned(), b"b1".to_vec()),
                (4, b"a".to_vec(), "A3".to_owned(), b"a3".to_vec()),
            ],
            "read_all after reopen must recover every event with identical \
             positions and origin stream keys",
        );

        // The persisted global counter is intact: a post-reopen append
        // continues the $all sequence at position 5, strictly after 4.
        store
            .append(
                &a,
                Version::new(3),
                PendingBatch::new(&[make_envelope(4, "A4", b"a4")]).expect("non-empty"),
            )
            .await
            .unwrap();
        let mut after = store
            .read_all(Some(GlobalSeq::new(4).unwrap()))
            .await
            .unwrap();
        let mut rest = Vec::new();
        while let Some(item) = after.next().await {
            rest.push(item.unwrap().0.as_u64());
        }
        assert_eq!(
            rest,
            vec![5],
            "post-reopen append continues the $all sequence at 5",
        );
    }

    #[tokio::test]
    async fn read_all_poisons_on_corrupt_events_global_row() {
        // Lifecycle: write → corrupt a persisted events_global row value →
        // reopen → read_all surfaces a typed FjallError (poison), never a
        // panic, never a silent skip.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        {
            let store = FjallStore::builder(&path).open().unwrap();
            store
                .append(
                    &sk("a"),
                    None,
                    PendingBatch::new(&[make_envelope(1, "E", b"ok")]).expect("non-empty"),
                )
                .await
                .unwrap();
            // Overwrite the events_global row value (global_seq 1, stream "a",
            // version 1) with too few bytes to be a valid frame, committed
            // durably.
            {
                let mut tx = store.storage.db.write_tx();
                tx.insert(
                    store.storage.partitions.events_global(),
                    encode_global_key(1, b"a", 1).unwrap(),
                    Slice::from(&[0u8, 1, 2][..]),
                );
                tx.commit().unwrap();
            }
            store.close().await.unwrap();
        }
        let store = FjallStore::builder(&path).open().unwrap();
        let mut all = store.read_all(None).await.unwrap();
        match all.next().await {
            Some(Err(FjallError::CorruptValue { version, .. })) => {
                assert_eq!(version, Some(1), "corruption surfaces the row's version");
            }
            other => panic!("expected CorruptValue, got {other:?}"),
        }
        assert!(
            all.next().await.is_none(),
            "poisoned cursor must terminate, not silently skip the corrupt row",
        );
    }

    #[tokio::test]
    async fn read_all_rejects_pre_333_global_key_layout() {
        // Clean-break defense (#333): a pre-#333 16-byte events_global key
        // ([u64 gs][u64 version], no id) planted beside a VALID frame value
        // must surface through `read_all` as a typed CorruptValue — never a
        // misparse into a bogus (position, stream, envelope), never a silent
        // skip. 16 bytes is below the new layout's 18-byte fixed-parts floor
        // (prefix + version), so decode rejects it as ValueTooShort before
        // id_len is ever read.
        let (store, _dir) = temp_store();
        {
            let mut old_key = [0u8; 16];
            old_key[0..8].copy_from_slice(&1u64.to_be_bytes());
            old_key[8..16].copy_from_slice(&1u64.to_be_bytes());
            let mut tx = store.storage.db.write_tx();
            tx.insert(
                store.storage.partitions.events_global(),
                &old_key[..],
                frame_value("E", b"legacy"),
            );
            tx.commit().unwrap();
        }
        let mut all = store.read_all(None).await.unwrap();
        assert!(
            matches!(all.next().await, Some(Err(FjallError::CorruptValue { .. }))),
            "an old-layout key must decode to a typed CorruptValue, never misparse",
        );
        assert!(
            all.next().await.is_none(),
            "poisoned cursor must terminate after the old-layout row",
        );
    }

    #[tokio::test]
    async fn read_all_rejects_empty_origin_id_in_global_key() {
        // Storage-invariant defense (#333): fjall rejects an empty stream id
        // at `append`, so an events_global key claiming id_len = 0 (18 bytes:
        // gs + id_len + version, no id) can only be corruption. Planted beside
        // a VALID frame, it must surface through `read_all` as a typed
        // CorruptValue — never a valid empty StreamKey, never a silent skip.
        let (store, _dir) = temp_store();
        {
            let mut tx = store.storage.db.write_tx();
            tx.insert(
                store.storage.partitions.events_global(),
                encode_global_key(1, b"", 1).unwrap(),
                frame_value("E", b"orphan"),
            );
            tx.commit().unwrap();
        }
        let mut all = store.read_all(None).await.unwrap();
        match all.next().await {
            Some(Err(FjallError::CorruptValue { version, .. })) => {
                assert_eq!(version, Some(1), "corruption surfaces the row's version");
            }
            other => panic!("expected CorruptValue for an empty origin id, got {other:?}"),
        }
        assert!(
            all.next().await.is_none(),
            "poisoned cursor must terminate after the empty-id row",
        );
    }

    #[tokio::test]
    async fn read_all_from_max_yields_empty() {
        // Defensive boundary: nothing is strictly after GlobalSeq::MAX, so the
        // exclusive resume opens an empty cursor (ScanCursor::open_empty) — no
        // panic, no re-read of the ceiling event.
        let (store, _dir) = temp_store();
        store
            .append(
                &sk("a"),
                None,
                PendingBatch::new(&[make_envelope(1, "E", b"x")]).expect("non-empty"),
            )
            .await
            .unwrap();
        let mut all = store
            .read_all(Some(GlobalSeq::new(u64::MAX).unwrap()))
            .await
            .unwrap();
        assert!(
            all.next().await.is_none(),
            "read_all(Some(MAX)) must yield nothing",
        );
    }

    #[tokio::test]
    async fn read_all_tolerates_burned_position_gap() {
        // Monotonic-but-NOT-gapless: simulate an aborted append that burned
        // position 2 by planting events_global rows at 1 and 3 (skipping 2).
        // The $all read is a range scan, so it tolerates the gap and never
        // assumes next == prev + 1.
        let (store, _dir) = temp_store();
        {
            let mut tx = store.storage.db.write_tx();
            tx.insert(
                store.storage.partitions.events_global(),
                encode_global_key(1, b"s", 1).unwrap(),
                frame_value("E", b"p1"),
            );
            tx.insert(
                store.storage.partitions.events_global(),
                encode_global_key(3, b"s", 1).unwrap(),
                frame_value("E", b"p3"),
            );
            tx.commit().unwrap();
        }

        let mut all = store.read_all(None).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = all.next().await {
            let (pos, _key, env) = item.unwrap();
            seen.push((pos.as_u64(), env.payload().to_vec()));
        }
        assert_eq!(
            seen,
            vec![(1, b"p1".to_vec()), (3, b"p3".to_vec())],
            "read_all must yield across a burned position, never assuming contiguity",
        );

        // Exclusive resume strictly after 1 skips the burned 2 and yields 3.
        let mut after = store
            .read_all(Some(GlobalSeq::new(1).unwrap()))
            .await
            .unwrap();
        let mut rest = Vec::new();
        while let Some(item) = after.next().await {
            rest.push(item.unwrap().0.as_u64());
        }
        assert_eq!(
            rest,
            vec![3],
            "resume after 1 tolerates the burned 2, yields 3",
        );
    }

    // ---- linearizability / concurrency tests ----

    #[allow(clippy::as_conversions, reason = "test code: v as u8 for payload byte")]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "test code: v stays within 0..=20"
    )]
    #[tokio::test]
    async fn reader_sees_monotonic_gapfree_while_writer_appends() {
        use crate::store::read_test_helpers::{seed, sk as btid, temp_store};
        use std::sync::Arc as StdArc;
        use tokio::sync::Barrier;

        let (raw_store, _dir) = temp_store();
        let store = StdArc::new(raw_store);
        let id = btid("s");
        seed(&store, &id, 4).await;

        // Force the writer and reader to start together so the reader's
        // lazy scan genuinely races concurrent appends.
        let barrier = StdArc::new(Barrier::new(2));

        let writer = StdArc::clone(&store);
        let wid = id.clone();
        let wbarrier = StdArc::clone(&barrier);
        let handle = tokio::spawn(async move {
            wbarrier.wait().await;
            for v in 5..=20u64 {
                let env = mnesis_store::envelope::pending_envelope(Version::new(v).unwrap())
                    .event_type("E")
                    .payload(vec![v as u8])
                    .build()
                    .unwrap();
                writer
                    .append(
                        &wid,
                        Version::new(v - 1),
                        PendingBatch::new(&[env]).expect("non-empty"),
                    )
                    .await
                    .unwrap();
            }
        });

        // Concurrent read: assert a strictly monotonic, gap-free prefix
        // (linearizability — never observe a gap, reorder, dup, or phantom).
        barrier.wait().await;
        let mut stream = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut prev = 0u64;
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            let v = item.unwrap().version().as_u64();
            assert_eq!(
                v,
                prev + 1,
                "concurrent read saw gap/reorder: {prev} -> {v}"
            );
            prev = v;
        }
        handle.await.unwrap();

        // Deterministic completeness check: after all writes commit, a fresh
        // lazy scan must yield every event 1..=20 in order.
        let mut full = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = futures::StreamExt::next(&mut full).await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, (1..=20).collect::<Vec<_>>());
    }

    // --- AllIndex::Disabled (produce-and-sync IoT config, #270) ---

    #[tokio::test]
    async fn all_index_disabled_skips_events_global_but_keeps_per_stream() {
        let dir = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(dir.path().join("db"))
            .all_index(AllIndex::Disabled)
            .open()
            .unwrap();
        let id = sk("device-1");
        for v in 1..=5u64 {
            let env = pending_envelope(Version::new(v).unwrap())
                .event_type("Reading")
                .payload(b"p".to_vec())
                .build()
                .unwrap();
            store
                .append(
                    &id,
                    Version::new(v - 1),
                    PendingBatch::new(&[env]).expect("non-empty"),
                )
                .await
                .unwrap();
        }

        // Per-stream reads are unaffected — the events partition is written.
        let mut cur = store.read_stream(&id, Version::INITIAL).await.unwrap();
        let mut seen = Vec::new();
        while let Some(item) = cur.next().await {
            seen.push(item.unwrap().version().as_u64());
        }
        assert_eq!(seen, vec![1, 2, 3, 4, 5]);

        // The $all index was NOT written (the whole point — reclaim the copy).
        assert_eq!(
            store
                .storage
                .partitions
                .events_global()
                .inner()
                .iter()
                .count(),
            0,
            "AllIndex::Disabled must not write the events_global index"
        );

        // read_all surfaces the disabled state explicitly, not an empty stream.
        // (matches! avoids requiring the AllStream Ok-type to impl Debug.)
        assert!(
            matches!(
                store.read_all(None).await,
                Err(FjallError::AllIndexDisabled)
            ),
            "expected AllIndexDisabled from an AllIndex::Disabled store"
        );
    }

    #[tokio::test]
    async fn all_index_default_is_denormalized_and_writes_events_global() {
        let (store, _dir) = temp_store();
        let id = sk("s");
        let env = pending_envelope(Version::new(1).unwrap())
            .event_type("E")
            .payload(b"p".to_vec())
            .build()
            .unwrap();
        store
            .append(&id, None, PendingBatch::new(&[env]).expect("non-empty"))
            .await
            .unwrap();
        // Default (Denormalized) writes the $all index and read_all works.
        assert_eq!(
            store
                .storage
                .partitions
                .events_global()
                .inner()
                .iter()
                .count(),
            1
        );
        assert!(store.read_all(None).await.is_ok());
    }

    // ---- projection CheckpointStore<Vec<u8>, GlobalSeq> white-box tests ----

    /// Defensive boundary (rule 7.3): a value in the `checkpoints_global` partition
    /// that is shorter than the 20-byte header must decode to a typed
    /// `CorruptValue` error, never a panic or a silent wrong result. Written as
    /// a white-box test because planting raw corrupt bytes needs direct access
    /// to the `checkpoints_global` keyspace, which the public API does not expose.
    #[cfg(feature = "projection")]
    #[tokio::test]
    async fn projection_hydrate_corrupt_value_is_corrupt_not_panic() {
        use mnesis_store::checkpoint::CheckpointStore;
        use std::num::NonZeroU32;

        let (store, _dir) = temp_store();
        let id = sk("proj-corrupt");

        // Plant a too-short value (5 bytes < the 20-byte header) directly.
        store
            .storage
            .partitions
            .checkpoint_global()
            .insert(id.as_ref(), Slice::from(&b"short"[..]))
            .unwrap();

        let err =
            CheckpointStore::<Vec<u8>, GlobalSeq>::hydrate_checkpoint(&store, &id, NonZeroU32::MIN)
                .await
                .expect_err("corrupt bytes must surface an error, not None or a panic");
        assert!(
            matches!(err, FjallError::CorruptValue { .. }),
            "expected CorruptValue, got {err:?}"
        );
    }

    /// A stored `GlobalSeq` position of 0 is impossible (`GlobalSeq >= 1`); a
    /// well-formed header carrying a zero position is corruption, and must map
    /// to `CorruptValue` rather than being resurrected as a valid position.
    #[cfg(feature = "projection")]
    #[tokio::test]
    async fn projection_hydrate_zero_position_is_corrupt() {
        use mnesis_store::checkpoint::CheckpointStore;
        use std::num::NonZeroU32;

        let (store, _dir) = temp_store();
        let id = sk("proj-zero");

        // `[schema=1][revision=1][position=0][payload]` — a valid
        // header shape but an impossible GlobalSeq.
        let mut value = Vec::new();
        value.extend_from_slice(&1u32.to_le_bytes());
        value.extend_from_slice(&1u64.to_be_bytes());
        value.extend_from_slice(&0u64.to_be_bytes());
        value.push(0xAB);
        store
            .storage
            .partitions
            .checkpoint_global()
            .insert(id.as_ref(), Slice::from(&value[..]))
            .unwrap();

        let err =
            CheckpointStore::<Vec<u8>, GlobalSeq>::hydrate_checkpoint(&store, &id, NonZeroU32::MIN)
                .await
                .expect_err("zero GlobalSeq must be corruption");
        assert!(
            matches!(err, FjallError::CorruptValue { .. }),
            "expected CorruptValue, got {err:?}"
        );
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// AtomicAppend white-box tests (issue #220). These reach the `pub(crate)`
// partition handles directly, so they live in-crate rather than in `tests/`:
// the freeze-gating guarantee is "nothing lands across ANY partition", which
// can only be proven by inspecting every partition. Gated on `import` so they
// run under the default-feature `nix flake check` gate via the self
// dev-dependency.
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(all(test, feature = "import"))]
#[allow(clippy::unwrap_used, reason = "test code")]
#[allow(clippy::panic, reason = "test code")]
mod atomic_append_tests {
    use super::*;
    use crate::store::read_test_helpers::{sk, temp_store};
    use crate::wire_key::decode_stream_version;
    use futures::{FutureExt, StreamExt};
    use mnesis_store::envelope::pending_envelope;
    use mnesis_store::import::{AtomicAppend, AtomicAppendError, InvalidRun, PlannedAppend};
    use mnesis_store::wake::WakeRegistration;
    use std::sync::Arc as StdArc;
    use tokio::sync::Barrier;

    fn pending(version: u64, payload: &[u8]) -> PendingEnvelope {
        pending_envelope(Version::new(version).unwrap())
            .event_type("E")
            .payload(payload.to_vec())
            .build()
            .unwrap()
    }

    fn planned(target: &str, expected: Option<u64>, versions: &[u64]) -> PlannedAppend {
        let (first, rest) = versions.split_first().unwrap();
        PlannedAppend {
            target: sk(target),
            expected_version: expected.and_then(Version::new),
            head: pending(*first, b"p"),
            tail: rest.iter().map(|n| pending(*n, b"p")).collect(),
        }
    }

    async fn read_versions(store: &FjallStore, id: &StreamKey) -> Vec<u64> {
        let mut stream = store.read_stream(id, Version::INITIAL).await.unwrap();
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            out.push(item.unwrap().version().as_u64());
        }
        out
    }

    // ── White-box partition probes ──────────────────────────────────────────

    fn row_count(ks: &fjall::SingleWriterTxKeyspace) -> usize {
        ks.inner().iter().count()
    }

    fn stream_counter(store: &FjallStore, id: &StreamKey) -> Option<u64> {
        store
            .storage
            .partitions
            .streams()
            .inner()
            .get(id.as_ref())
            .unwrap()
            .map(|v| decode_stream_version(&v).unwrap())
    }

    fn global_counter(store: &FjallStore) -> Option<u64> {
        store
            .storage
            .partitions
            .global()
            .inner()
            .get(b"global_seq")
            .unwrap()
            .map(|b| u64::from_le_bytes(<[u8; 8]>::try_from(b.as_ref()).unwrap()))
    }

    /// Event row counts and global counter, paired with stream/head checks below.
    fn partition_snapshot(store: &FjallStore) -> (usize, usize, Option<u64>) {
        (
            row_count(store.storage.partitions.events()),
            row_count(store.storage.partitions.events_global()),
            global_counter(store),
        )
    }

    // ── Category 1: sequence / protocol ─────────────────────────────────────

    #[tokio::test]
    async fn atomic_append_many_commits_all_runs() {
        let (store, _dir) = temp_store();
        let writes = vec![planned("a", None, &[1, 2]), planned("b", None, &[1])];
        store.atomic_append_many(&writes).await.unwrap();

        assert_eq!(read_versions(&store, &sk("a")).await, vec![1, 2]);
        assert_eq!(read_versions(&store, &sk("b")).await, vec![1]);
        // Three events total → events + events_global each hold 3 rows, and the
        // shared global counter advanced to 3.
        assert_eq!(row_count(store.storage.partitions.events()), 3);
        assert_eq!(row_count(store.storage.partitions.events_global()), 3);
        assert_eq!(global_counter(&store), Some(3));
        assert_eq!(stream_counter(&store, &sk("a")), Some(2));
        assert_eq!(stream_counter(&store, &sk("b")), Some(1));
    }

    #[tokio::test]
    async fn atomic_append_then_normal_append_shares_counters() {
        // The two append paths share the version + global counters: a normal
        // append must continue exactly where an atomic batch left off.
        let (store, _dir) = temp_store();
        store
            .atomic_append_many(&[planned("a", None, &[1, 2])])
            .await
            .unwrap();
        store
            .append(
                &sk("a"),
                Version::new(2),
                PendingBatch::new(&[pending(3, b"p")]).expect("non-empty"),
            )
            .await
            .unwrap();

        assert_eq!(read_versions(&store, &sk("a")).await, vec![1, 2, 3]);
        // global_seq is contiguous across the two paths: 1,2 (atomic) then 3.
        assert_eq!(global_counter(&store), Some(3));
        let mut all = store.read_all(None).await.unwrap();
        let mut seqs = Vec::new();
        while let Some(item) = all.next().await {
            seqs.push(item.unwrap().0.as_u64());
        }
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn empty_writes_commit_nothing() {
        let (store, _dir) = temp_store();
        store.atomic_append_many(&[]).await.unwrap();
        assert_eq!(partition_snapshot(&store), (0, 0, None));
    }

    // ── Category 2: lifecycle (write → close → reopen) ──────────────────────

    #[tokio::test]
    async fn atomic_append_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        {
            let store = FjallStore::builder(&path).open().unwrap();
            store
                .atomic_append_many(&[planned("a", None, &[1, 2]), planned("b", None, &[1])])
                .await
                .unwrap();
            store.close().await.unwrap();
        }
        let store = FjallStore::builder(&path).open().unwrap();
        assert_eq!(read_versions(&store, &sk("a")).await, vec![1, 2]);
        assert_eq!(read_versions(&store, &sk("b")).await, vec![1]);
        // A post-reopen normal append continues the global sequence (4th event
        // → global_seq 4), proving the counter persisted.
        store
            .append(
                &sk("a"),
                Version::new(2),
                PendingBatch::new(&[pending(3, b"p")]).expect("non-empty"),
            )
            .await
            .unwrap();
        assert_eq!(global_counter(&store), Some(4));
    }

    // ── Category 3: defensive boundary — the FREEZE GATE ────────────────────

    #[tokio::test]
    async fn conflict_rolls_back_every_partition() {
        // THE freeze-gating test (CLAUDE rule 1). Pre-seed "b" to v1 so the
        // second write (expecting fresh) conflicts. Write "a"'s clean run is
        // index 0; "b"'s conflict is index 1. A per-stream commit loop would
        // have committed "a" before failing "b"; the single write_tx must leave
        // Event counts, committed heads and the global counter unchanged.
        let (store, _dir) = temp_store();
        store
            .append(
                &sk("b"),
                None,
                PendingBatch::new(&[pending(1, b"seed")]).expect("non-empty"),
            )
            .await
            .unwrap();
        let before = partition_snapshot(&store);

        let writes = vec![planned("a", None, &[1, 2]), planned("b", None, &[1])];
        let err = store.atomic_append_many(&writes).await.unwrap_err();
        match err {
            AtomicAppendError::Conflict { index, actual } => {
                assert_eq!(index, 1);
                assert_eq!(actual, Version::new(1));
            }
            // AtomicAppendError is #[non_exhaustive] (public error enum); the
            // wildcard covers Store and any future variant.
            other => panic!("expected Conflict, got {other}"),
        }

        // Nothing landed anywhere: "a" has no events + no version counter, the
        // event/global row counts and the global seq counter are unchanged.
        assert_eq!(read_versions(&store, &sk("a")).await, Vec::<u64>::new());
        assert_eq!(stream_counter(&store, &sk("a")), None);
        assert_eq!(read_versions(&store, &sk("b")).await, vec![1], "b intact");
        assert_eq!(stream_counter(&store, &sk("b")), Some(1));
        assert_eq!(
            partition_snapshot(&store),
            before,
            "event counts and the global counter must match before the aborted import",
        );
    }

    #[tokio::test]
    async fn late_global_overflow_rolls_back_staged_rows_heads_and_wakes() {
        for mode in [AllIndex::Denormalized, AllIndex::Disabled] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let store = FjallStore::builder(&path).all_index(mode).open().unwrap();
            let before_global = u64::MAX.checked_sub(1).unwrap();
            {
                let mut tx = store.storage.write_tx();
                store.storage.partitions.set_global(&mut tx, before_global);
                tx.commit().unwrap();
            }
            let a = sk("a");
            let b = sk("b");
            let a_registration = store.register(Some(a.as_ref())).unwrap();
            let b_registration = store.register(Some(b.as_ref())).unwrap();
            let all_registration = store.register(None).unwrap();
            let a_wait = a_registration.arm();
            let b_wait = b_registration.arm();
            let all_wait = all_registration.arm();
            // The first run stages position MAX; planning the second then fails.
            let error = store
                .atomic_append_many(&[planned("a", None, &[1]), planned("b", None, &[1])])
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                AtomicAppendError::Store(FjallError::GlobalSeqOverflow)
            ));
            assert_eq!(partition_snapshot(&store), (0, 0, Some(before_global)));
            for id in [&a, &b] {
                assert_eq!(stream_counter(&store, id), None);
                assert_eq!(read_versions(&store, id).await, Vec::<u64>::new());
            }
            assert!(a_wait.now_or_never().is_none());
            assert!(b_wait.now_or_never().is_none());
            assert!(all_wait.now_or_never().is_none());
            store.close().await.unwrap();
            let reopened = FjallStore::builder(&path).all_index(mode).open().unwrap();
            assert_eq!(partition_snapshot(&reopened), (0, 0, Some(before_global)));
            let position = reopened
                .append(&a, None, PendingBatch::of(&pending(1, b"retry")))
                .await
                .unwrap();
            assert_eq!(position.as_u64(), u64::MAX);
            assert_eq!(read_versions(&reopened, &a).await, vec![1]);
            assert_eq!(stream_counter(&reopened, &a), Some(1));
            assert_eq!(stream_counter(&reopened, &b), None);
            let global_rows = usize::from(mode == AllIndex::Denormalized);
            assert_eq!(
                partition_snapshot(&reopened),
                (1, global_rows, Some(u64::MAX))
            );
            reopened.close().await.unwrap();
        }
    }

    async fn check_route_rejection(mode: AllIndex) {
        let directory = tempfile::tempdir().unwrap();
        let store = FjallStore::builder(directory.path())
            .all_index(mode)
            .open()
            .unwrap();
        store
            .atomic_append_many(&[planned("t", None, &[1])])
            .await
            .unwrap();
        let before = partition_snapshot(&store);
        for version in [1u64, 3, 5] {
            let target_registration = store.register(Some(b"t")).unwrap();
            let global_registration = store.register(None).unwrap();
            let target_wait = target_registration.arm();
            let global_wait = global_registration.arm();
            let writes = vec![
                planned("a", None, &[1]),
                planned("t", Some(1), &[2]),
                planned("b", None, &[1]),
                planned("t", version.checked_sub(1), &[version]),
            ];
            let failure = store.atomic_append_many(&writes).await.unwrap_err();
            assert!(
                matches!(failure, AtomicAppendError::InvalidRoute(error) if error.target == sk("t") && error.first_index == 1 && error.index == 3)
            );
            assert_eq!(partition_snapshot(&store), before);
            assert_eq!(read_versions(&store, &sk("t")).await, vec![1]);
            assert_eq!(stream_counter(&store, &sk("a")), None);
            assert_eq!(stream_counter(&store, &sk("b")), None);
            assert!(target_wait.now_or_never().is_none());
            assert!(global_wait.now_or_never().is_none());
        }
        assert_eq!(
            store
                .atomic_append_many(&[planned("t", Some(1), &[2])])
                .await
                .unwrap(),
            GlobalSeq::new(2)
        );
    }

    #[tokio::test]
    async fn non_injective_route_rejects_before_writes() {
        for mode in [AllIndex::Denormalized, AllIndex::Disabled] {
            check_route_rejection(mode).await;
        }
    }

    #[tokio::test]
    async fn defensive_non_sequential_run_is_invalid_input_and_rolls_back() {
        // The contract says the caller guarantees a contiguous run; fjall still
        // validates defensively. A run [1, 3] (internal gap) must be rejected
        // with nothing committed.
        let (store, _dir) = temp_store();
        let writes = vec![planned("a", None, &[1, 3])];
        let target_registration = store.register(Some(b"a")).unwrap();
        let global_registration = store.register(None).unwrap();
        let target_wait = target_registration.arm();
        let global_wait = global_registration.arm();
        let err = store.storage.atomic_append_many(&writes).await.unwrap_err();
        assert!(
            matches!(err, AtomicAppendError::InvalidRun(InvalidRun::NonSequential { index: 0, expected, actual }) if expected == Version::new(2).unwrap() && actual == Version::new(3).unwrap())
        );
        assert_eq!(partition_snapshot(&store), (0, 0, None));
        assert!(target_wait.now_or_never().is_none());
        assert!(global_wait.now_or_never().is_none());
        assert_eq!(
            store
                .atomic_append_many(&[planned("a", None, &[1])])
                .await
                .unwrap(),
            GlobalSeq::new(1)
        );
    }

    // ── Category 4: linearizability / isolation ─────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reader_sees_a_valid_prefix_during_atomic_append() {
        // A concurrent reader draining "a" while a multi-event atomic batch
        // commits must only ever observe a VALID gap-free prefix of [1,2,3] —
        // never a gap, reorder, duplicate, or phantom (e.g. "b"'s events). A
        // reader catching the stream mid-growth at [1] or [1,2] is fine: that is
        // a valid prefix, not a torn view. (The batch's *all-or-nothing*
        // guarantee is about the writer's committed/rolled-back state — proven
        // by `conflict_rolls_back_every_partition` and
        // `aborted_batch_never_exposes_its_writes_to_a_reader` — not about
        // mid-commit read isolation of a non-transactional scan, which fjall
        // does not promise and event sourcing does not need.)
        let (raw, _dir) = temp_store();
        let store = StdArc::new(raw);
        let barrier = StdArc::new(Barrier::new(2));

        let writer = StdArc::clone(&store);
        let wbarrier = StdArc::clone(&barrier);
        let handle = tokio::spawn(async move {
            wbarrier.wait().await;
            writer
                .atomic_append_many(&[planned("a", None, &[1, 2, 3]), planned("b", None, &[1])])
                .await
                .unwrap();
        });

        barrier.wait().await;
        // Poll the reader repeatedly to maximise the chance of catching the
        // stream mid-growth; every observation must be a contiguous 1..=len
        // prefix (no gap/reorder/dup) and never exceed the 3 appended events.
        for _ in 0..64u32 {
            let seen = read_versions(&store, &sk("a")).await;
            let valid_prefix: Vec<u64> = (1u64..).take(seen.len()).collect();
            assert_eq!(
                seen, valid_prefix,
                "concurrent read saw a torn (gapped/reordered) view, not a valid prefix",
            );
            assert!(
                seen.len() <= 3,
                "saw more than the 3 appended events: {seen:?}"
            );
        }
        handle.await.unwrap();
        assert_eq!(read_versions(&store, &sk("a")).await, vec![1, 2, 3]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn aborted_batch_never_exposes_its_writes_to_a_reader() {
        // The cross-partition rollback under a concurrent reader. "a" is seeded
        // to v1; a doomed batch tries to extend "a" to v3 while "b" (pre-seeded)
        // conflicts. A concurrent reader on "a" must NEVER see v2/v3, and "a"
        // must finish at exactly [1] — proving "a"'s would-be writes were rolled
        // back atomically rather than committed before "b" failed.
        let (raw, _dir) = temp_store();
        let store = StdArc::new(raw);
        store
            .append(
                &sk("a"),
                None,
                PendingBatch::new(&[pending(1, b"seed")]).expect("non-empty"),
            )
            .await
            .unwrap();
        store
            .append(
                &sk("b"),
                None,
                PendingBatch::new(&[pending(1, b"seed")]).expect("non-empty"),
            )
            .await
            .unwrap();

        let barrier = StdArc::new(Barrier::new(2));
        let writer = StdArc::clone(&store);
        let wbarrier = StdArc::clone(&barrier);
        let handle = tokio::spawn(async move {
            wbarrier.wait().await;
            let batch = vec![planned("a", Some(1), &[2, 3]), planned("b", None, &[1])];
            // Doomed: "b" is already at v1, so the batch must abort.
            writer.atomic_append_many(&batch).await.unwrap_err();
        });

        barrier.wait().await;
        for _ in 0..64u32 {
            let seen = read_versions(&store, &sk("a")).await;
            assert_eq!(
                seen,
                vec![1],
                "aborted batch leaked a write to the reader: {seen:?}"
            );
        }
        handle.await.unwrap();
        assert_eq!(read_versions(&store, &sk("a")).await, vec![1]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_read_all_never_sees_a_torn_atomic_batch() {
        // A one-shot $all reader racing a multi-stream atomic_append_many must
        // only ever observe a position-ordered view that is EITHER empty (batch
        // not yet committed) OR the WHOLE committed batch — never a torn subset,
        // never another stream's un-committed events. The batch's 4 events
        // ([a:1,2,3] + [b:1]) all land in ONE write_tx, so a snapshot-pinned
        // read_all cannot straddle the commit.
        let (raw, _dir) = temp_store();
        let store = StdArc::new(raw);
        let barrier = StdArc::new(Barrier::new(2));

        let writer = StdArc::clone(&store);
        let wbarrier = StdArc::clone(&barrier);
        let handle = tokio::spawn(async move {
            wbarrier.wait().await;
            writer
                .atomic_append_many(&[planned("a", None, &[1, 2, 3]), planned("b", None, &[1])])
                .await
                .unwrap();
        });

        barrier.wait().await;
        for _ in 0..64u32 {
            let mut all = store.read_all(None).await.unwrap();
            let mut positions = Vec::new();
            while let Some(item) = all.next().await {
                positions.push(item.unwrap().0.as_u64());
            }
            assert!(
                positions.is_empty() || positions == vec![1, 2, 3, 4],
                "read_all saw a torn view of an atomic batch: {positions:?}",
            );
        }
        handle.await.unwrap();

        // After the batch commits, read_all yields exactly the 4 events in order.
        let mut all = store.read_all(None).await.unwrap();
        let mut positions = Vec::new();
        while let Some(item) = all.next().await {
            positions.push(item.unwrap().0.as_u64());
        }
        assert_eq!(positions, vec![1, 2, 3, 4]);
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// StreamLister tests (issue #220) — gated on `export`.
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(all(test, feature = "export"))]
#[allow(clippy::unwrap_used, reason = "test code")]
mod stream_lister_tests {
    use super::*;
    use crate::store::read_test_helpers::{seed, sk, temp_store};
    use futures::StreamExt;
    use mnesis_store::export::StreamLister;
    use std::collections::HashSet;

    async fn list_ids(store: &FjallStore) -> HashSet<Vec<u8>> {
        let stream = store.list_streams().await.unwrap();
        stream
            .map(|r| r.unwrap().as_bytes().to_vec())
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect()
    }

    #[tokio::test]
    async fn lists_exactly_the_appended_ids() {
        let (store, _dir) = temp_store();
        seed(&store, &sk("alpha"), 1).await;
        seed(&store, &sk("beta"), 2).await;
        seed(&store, &sk("gamma"), 3).await;

        let ids = list_ids(&store).await;
        let expected: HashSet<Vec<u8>> = [b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()]
            .into_iter()
            .collect();
        assert_eq!(ids, expected);
    }

    #[tokio::test]
    async fn empty_store_lists_nothing() {
        let (store, _dir) = temp_store();
        assert!(list_ids(&store).await.is_empty());
    }

    #[tokio::test]
    async fn lists_each_stream_once_regardless_of_event_count() {
        // A 50-event stream is one id, not 50 — the lister scans the `streams`
        // partition (one row per stream), never the `events` partition.
        let (store, _dir) = temp_store();
        seed(&store, &sk("busy"), 50).await;
        let stream = store.list_streams().await.unwrap();
        let all: Vec<Vec<u8>> = stream
            .map(|r| r.unwrap().as_bytes().to_vec())
            .collect::<Vec<_>>()
            .await;
        assert_eq!(all, vec![b"busy".to_vec()]);
    }

    #[tokio::test]
    async fn list_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        {
            let store = FjallStore::builder(&path).open().unwrap();
            seed(&store, &sk("a"), 1).await;
            seed(&store, &sk("b"), 1).await;
            store.close().await.unwrap();
        }
        let store = FjallStore::builder(&path).open().unwrap();
        let ids = list_ids(&store).await;
        assert_eq!(
            ids,
            [b"a".to_vec(), b"b".to_vec()]
                .into_iter()
                .collect::<std::collections::HashSet<_>>()
        );
    }

    #[tokio::test]
    async fn handles_long_stream_ids() {
        // fjall keys are the raw id bytes; lsm-tree rejects an *empty* key, so
        // an empty stream id is unsupported at the `append` boundary (a
        // pre-existing adapter limitation, not the lister's). A long id is the
        // boundary the lister must round-trip faithfully.
        let (store, _dir) = temp_store();
        let long = "x".repeat(300);
        seed(&store, &sk(&long), 1).await;
        seed(&store, &sk("short"), 1).await;
        let ids = list_ids(&store).await;
        assert!(ids.contains(long.as_bytes()));
        assert!(ids.contains(b"short".as_slice()));
    }
}
