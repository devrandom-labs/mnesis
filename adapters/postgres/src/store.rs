use std::collections::VecDeque;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;
#[cfg(feature = "tracing")]
use std::time::Instant;

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::{BoxStream, try_unfold};
use mnesis::{ErrorId, Version};
use mnesis_store::StreamKey;
use mnesis_store::envelope::PersistedEnvelope;
use mnesis_store::error::{AppendError, AppendValidationError};
use mnesis_store::store::RawEventStore;
use mnesis_store::value::{EventType, Metadata, Payload, SchemaVersion};
use mnesis_store::wire;
#[cfg(all(test, target_pointer_width = "64"))]
use mnesis_store::{ErrorProvenance, StoreError};
use mnesis_store::{PendingBatch, PendingEnvelope};
use mnesis_wake::StreamNotifiers;
#[cfg(feature = "tracing")]
use sqlx::error::DatabaseError;
use sqlx::postgres::PgListener;
use sqlx::{Error as SqlxError, PgPool, Postgres, QueryBuilder};
use tokio::task::JoinHandle;

use crate::error::PostgresError;
use crate::hex;
use crate::page::{self, Order, PageRow};
use crate::position::PgAllPos;
use crate::{History, Limits, durability};

#[cfg(feature = "import")]
mod atomic;

mod inbox;

mod table;
pub use table::WHOLE_TABLE_LOCK_ABOVE_KEYS;

mod watermark;

#[cfg(feature = "snapshot")]
mod snapshot;

#[cfg(feature = "projection")]
mod checkpoint;

#[cfg(feature = "export")]
mod listing;

#[cfg(feature = "export")]
mod export;

/// The `LISTEN/NOTIFY` channel every store instance shares. The write side
/// (`notify_committed`) publishes on it; each store's listener task subscribes.
const NOTIFY_CHANNEL: &str = "mnesis_events";
const HINT_TIMEOUT: Duration = Duration::from_millis(250);

/// Shared, `Arc`-owned interior of a [`PostgresStore`].
///
/// One `Inner` is created per opened store; every [`PostgresStore`] clone shares
/// it. The `LISTEN/NOTIFY` listener task lives exactly as long as this `Inner`:
/// [`Drop`] aborts it, so the background connection is released when the last
/// clone of the store is dropped — a test that creates and drops many stores
/// does not leak one listener connection per store (the reason `PostgresStore`
/// is a thin `Arc<Inner>` handle rather than a bare `PgPool`).
struct Inner {
    pool: PgPool,
    limits: Limits,
    history: History,
    /// In-process wake registry. The `LISTEN/NOTIFY` listener task drives it:
    /// every `NOTIFY` becomes a `notifiers.wake(id)`, which rouses both the
    /// per-stream and `$all` armed registrations. Reusing this audited registry
    /// keeps `LISTEN/NOTIFY` a thin transport that merely *hints* "scan sooner".
    notifiers: Arc<StreamNotifiers>,
    /// The background `PgListener` task's handle. Aborted on drop so the task
    /// (and its dedicated connection) stops with the store. `None` only once
    /// [`PostgresStore::close`] has taken it to await the stopped task.
    listener_task: Option<JoinHandle<()>>,
    /// Whether the store opened `pool` itself, so `close` must also close it.
    /// A pool supplied by the caller stays open.
    owns_pool: bool,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Stop the listener task with the store. Its `PgListener` holds a
        // connection for the life of the task; aborting here prevents a
        // per-store connection leak across the many create/drop cycles the
        // tests perform.
        if let Some(listener) = &self.listener_task {
            listener.abort();
        }
    }
}

/// PostgreSQL-backed event store.
///
/// Implements [`RawEventStore`](mnesis_store::RawEventStore) and
/// [`WakeSource`](mnesis_store::wake::WakeSource). Open with
/// [`connect`](Self::connect) or [`from_pool`](Self::from_pool).
///
/// Clones share the pool, wake registry and one `LISTEN/NOTIFY` listener task
/// through an `Arc`.
#[derive(Clone)]
pub struct PostgresStore {
    inner: Arc<Inner>,
}

/// Omits the pool so connection settings never reach logs.
impl fmt::Debug for PostgresStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresStore")
            .field("history", &self.inner.history)
            .field("limits", &self.inner.limits)
            .finish_non_exhaustive()
    }
}

impl PostgresStore {
    /// Assemble a store from a pool: build the wake registry, spawn the single
    /// `LISTEN/NOTIFY` listener task, and wrap it all in the shared [`Inner`].
    ///
    /// Called by the constructors *after* the schema is validated.
    pub(crate) fn assemble(
        pool: PgPool,
        limits: Limits,
        history: History,
        owns_pool: bool,
    ) -> Self {
        let notifiers = StreamNotifiers::new();
        let listener_task = spawn_listener(pool.clone(), Arc::clone(&notifiers));
        Self {
            inner: Arc::new(Inner {
                pool,
                limits,
                history,
                notifiers,
                listener_task: Some(listener_task),
                owns_pool,
            }),
        }
    }

    /// Stop the `LISTEN/NOTIFY` task, then close the pool if this store opened it.
    ///
    /// Stores from [`connect`](Self::connect) and
    /// [`connect_with`](Self::connect_with) own their pool. Closing waits for
    /// connections leased by operations still in flight; streams left open fail
    /// on their next page. Stores from [`from_pool`](Self::from_pool) and
    /// [`from_pool_with_limits`](Self::from_pool_with_limits) leave the
    /// caller's pool open.
    ///
    /// # Errors
    /// Returns [`PostgresError::OutstandingHandles`] while other clones are
    /// live. That call consumes only its own handle: the remaining clones keep
    /// working and the last one can close. Returns
    /// [`PostgresError::ListenerTask`] if the listener panicked, after closing
    /// an owned pool.
    pub async fn close(self) -> Result<(), PostgresError> {
        let mut inner =
            Arc::try_unwrap(self.inner).map_err(|shared| PostgresError::OutstandingHandles {
                count: Arc::strong_count(&shared),
            })?;
        let stopped = stop_listener(inner.listener_task.take()).await;
        if inner.owns_pool {
            inner.pool.close().await;
        }
        stopped
    }

    /// The connection pool. `pub(crate)` for the sibling modules (`builder`,
    /// tests) that need the raw pool.
    pub(crate) fn pool(&self) -> &PgPool {
        &self.inner.pool
    }

    /// Identity to persist with this store's resume positions.
    #[must_use]
    pub fn history(&self) -> History {
        self.inner.history
    }

    /// The shared wake registry, driven by the `LISTEN/NOTIFY` listener task.
    /// `pub(crate)` so the `WakeSource` impl in [`crate::wake`] can delegate to
    /// it.
    pub(crate) fn wake_registry(&self) -> &Arc<StreamNotifiers> {
        &self.inner.notifiers
    }
}

/// Spawn the single background task that owns a [`PgListener`] and forwards each
/// `NOTIFY` into the store's [`StreamNotifiers`].
///
/// `PgListener` reconnects but cannot replay notifications lost during an outage.
/// The adapter's wake registration independently expires to trigger a rescan,
/// including when a transaction watermark advances without another notification.
/// Arm-before-confirm still prevents races with hints that do arrive.
fn spawn_listener(pool: PgPool, notifiers: Arc<StreamNotifiers>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            // Session failures are discharged by retry; pool closure terminates
            // ownership. Registration deadlines provide progress during recovery.
            let _ = listen(&pool, &notifiers).await.inspect_err(|error| {
                #[cfg(feature = "tracing")]
                tracing::warn!(name: "mnesis.postgres.listener",
                    outcome = if pool.is_closed() { "closed" } else { "retry" },
                    kind = match error {
                        SqlxError::PoolTimedOut => "pool_timeout",
                        SqlxError::PoolClosed => "pool_closed",
                        SqlxError::Io(_) => "connection",
                        SqlxError::Database(_) => "database",
                        _ => "other",
                    },
                    sqlstate = ?error.as_database_error().and_then(DatabaseError::code));
                #[cfg(not(feature = "tracing"))]
                let _ = error;
            });
            if pool.is_closed() {
                return;
            }
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(1)) => {},
                () = pool.close_event() => return,
            }
        }
    })
}

async fn listen(pool: &PgPool, notifiers: &StreamNotifiers) -> Result<(), SqlxError> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(NOTIFY_CHANNEL).await?;
    #[cfg(feature = "tracing")]
    tracing::info!(name: "mnesis.postgres.listener", outcome = "ready");
    loop {
        let Some(notification) = listener.try_recv().await? else {
            #[cfg(feature = "tracing")]
            tracing::info!(name: "mnesis.postgres.listener", outcome = "reconnected");
            continue;
        };
        if let Some(stream) = hex::decode(notification.payload()) {
            notifiers.wake(&stream);
        }
    }
}

// ---------------------------------------------------------------------------
// Per-event columns that reconstitute a `PersistedEnvelope`.
// NOTE: no `global_seq` — that is an `$all`-position concern, not an envelope one.
// ---------------------------------------------------------------------------

/// The per-event columns that reconstitute a [`PersistedEnvelope`].
///
/// No `global_seq` — it is an `$all`-position concern, not an envelope one.
/// The `$all` read (Task 6) pulls `txid`/`global_seq` separately to build
/// the [`PgAllPos`] tag.
#[derive(sqlx::FromRow)]
struct EventRow {
    version: String,
    event_type: Vec<u8>,
    // BIGINT: `SchemaVersion` is `NonZeroU32`, whose max exceeds `i32::MAX`, so
    // the column must be `i64` to store the full range (a conformance
    // requirement — the adapter must persist every valid `SchemaVersion`).
    schema_version: i64,
    payload: Vec<u8>,
    metadata: Option<Vec<u8>>,
}

/// `$all` row = the position columns plus a flattened [`EventRow`].
///
/// `#[sqlx(flatten)]` reads `EventRow`'s columns from the same flat
/// result row, so there is ONE envelope-column definition reused by both reads
/// — no hand repack.
#[derive(sqlx::FromRow)]
struct AllEventRow {
    /// The origin stream this event was appended to (`BYTEA` — matches
    /// `StreamKey`'s raw bytes). Surfaced on the `$all` read so a consumer can
    /// attribute/route each event without decoding its payload (#333).
    stream_id: Vec<u8>,
    /// Native xid8 is transferred as text to preserve its complete unsigned range.
    txid: String,
    global_seq: i64,
    #[sqlx(flatten)]
    event: EventRow,
}

// ---------------------------------------------------------------------------
// Pure helpers — no async, no DB
// ---------------------------------------------------------------------------

/// Rebuild the canonical, 16-byte-aligned V2 wire frame from a row, so a
/// postgres [`PersistedEnvelope`] is byte-identical to a fjall one.
///
/// `stream_label` is a diagnostic copy of the stream id for error messages.
fn row_to_envelope(
    row: EventRow,
    stream_label: ErrorId,
) -> Result<PersistedEnvelope, PostgresError> {
    let version = row
        .version
        .parse::<u64>()
        .ok()
        .and_then(Version::new)
        .ok_or_else(|| corrupt(stream_label, "version <= 0 or out of range"))?;

    let schema = u32::try_from(row.schema_version)
        .ok()
        .and_then(NonZeroU32::new)
        .map(SchemaVersion::new)
        .ok_or_else(|| corrupt(stream_label, "schema_version == 0 or out of range"))?;

    // The validating constructor is `from_bytes(Bytes)`, NOT `::new` —
    // `String`/`Vec<u8>` both impl `Into<Bytes>`, so `.into()` targets the
    // `Bytes` arg (audit fix: use `from_bytes`, not the non-existent `::new`).
    let event_type = EventType::from_bytes(Bytes::from(row.event_type))
        .map_err(|e| corrupt_value(stream_label, &e))?;
    let payload = Payload::from_bytes(Bytes::from(row.payload))
        .map_err(|e| corrupt_value(stream_label, &e))?;
    let metadata = row
        .metadata
        .map(|m| Metadata::from_bytes(Bytes::from(m)))
        .transpose()
        .map_err(|e| corrupt_value(stream_label, &e))?;

    // Rebuild the canonical, 16-byte-aligned V2 frame so a postgres envelope
    // is byte-identical to a fjall one. `encode_frame` owns the layout +
    // alignment; the frame carries NO global_seq (frame V2, #266) — global
    // position lives only on the `$all` stream's position tag.
    let frame =
        wire::encode_frame(schema, &event_type, &payload, metadata.as_ref()).map_err(|e| {
            PostgresError::Frame {
                stream_id: stream_label,
                version: version.as_u64(),
                reason: ErrorId::from_display(&e),
            }
        })?;

    PersistedEnvelope::try_new(
        version,
        frame.value,
        schema,
        frame.offsets.event_type,
        frame.offsets.payload,
        frame.offsets.metadata,
    )
    .map_err(|source| PostgresError::EnvelopeCorrupt {
        stream_id: stream_label,
        version: version.as_u64(),
        source,
    })
}

/// Build a [`PostgresError::CorruptRow`] from a fixed-string reason.
fn corrupt(stream_id: ErrorId, reason: &str) -> PostgresError {
    PostgresError::CorruptRow {
        stream_id,
        reason: ErrorId::from_display(&reason),
    }
}

/// Build a [`PostgresError::CorruptRow`] preserving a row-value error's **own**
/// message (rule 3 — don't `|_|`-discard the typed `ValueError` and substitute a
/// guessed reason like "payload too large" that may misreport the real cause;
/// `ValueError`'s `Display` already names the offending field and limit).
fn corrupt_value(stream_id: ErrorId, err: &impl core::fmt::Display) -> PostgresError {
    PostgresError::CorruptRow {
        stream_id,
        reason: ErrorId::from_display(err),
    }
}

// ---------------------------------------------------------------------------
// Transactional insert; core validation remains in mnesis-store.
// ---------------------------------------------------------------------------

/// Insert one validated envelope and return the `$all` position postgres assigned it.
///
/// `RETURNING global_seq, txid` costs nothing extra: both are already columns on
/// `events` (`global_seq` is `GENERATED ALWAYS AS IDENTITY`, `txid` defaults to
/// `pg_current_xact_id()`), so the position comes back from the same statement
/// that writes the row — never a counter read back afterwards, which a
/// concurrent append could make disagree.
///
/// Native transaction IDs use text transfer and unsigned parsing on both paths.
async fn insert_one(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: &StreamKey,
    number: i64,
    row: &PendingEnvelope,
) -> Result<(u64, u64), PostgresError> {
    let returned: Result<(i64, String), sqlx::Error> = sqlx::query_as(
        "INSERT INTO mnesis.events \
         (stream_id, version, event_type, schema_version, payload, metadata) \
         VALUES ($1, $2::pg_catalog.text::pg_catalog.numeric, $3, $4, $5, $6) \
         RETURNING global_seq, txid::pg_catalog.text",
    )
    .bind(number)
    .bind(row.version().as_u64().to_string())
    .bind(row.event_type().as_bytes())
    .bind(i64::from(row.schema_version()))
    .bind(row.payload())
    .bind(row.metadata())
    .fetch_one(&mut **tx)
    .await;

    match returned {
        Ok((global_seq, txid)) => {
            let seq = u64::try_from(global_seq).map_err(|_| PostgresError::CorruptRow {
                stream_id: ErrorId::from_display(id),
                reason: ErrorId::from_display(&"assigned global_seq is negative"),
            })?;
            let txid_u64 = txid.parse::<u64>().map_err(|_| PostgresError::CorruptRow {
                stream_id: ErrorId::from_display(id),
                reason: ErrorId::from_display(&"assigned txid out of range"),
            })?;
            Ok((txid_u64, seq))
        }
        Err(error) => Err(PostgresError::Sqlx(error)),
    }
}

/// Reuse the nonempty run structure without an optional last position.
async fn insert_run(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    id: &StreamKey,
    number: i64,
    envelopes: PendingBatch<'_>,
) -> Result<(u64, u64), PostgresError> {
    let mut assigned = insert_one(tx, id, number, envelopes.first()).await?;
    for row in envelopes.iter().skip(1) {
        assigned = insert_one(tx, id, number, row).await?;
    }
    Ok(assigned)
}

fn append_error(
    id: &StreamKey,
    expected: Option<Version>,
    error: PostgresError,
) -> AppendError<PostgresError> {
    if matches!(&error, PostgresError::Sqlx(source) if is_stream_conflict(source)) {
        #[cfg(feature = "tracing")]
        tracing::debug!(name: "mnesis.postgres.append", outcome = "conflict");
        return AppendError::Conflict {
            stream_id: ErrorId::from_display(id),
            expected,
            actual: None,
        };
    }
    AppendError::from_store(error)
}

/// A catalog key can exist without an event head. Invalid scalar data is not absence.
fn head_version(
    head: Option<&(i64, Option<String>)>,
    id: &StreamKey,
) -> Result<Option<Version>, PostgresError> {
    head.and_then(|value| value.1.as_deref())
        .map(|raw| {
            raw.parse::<u64>()
                .ok()
                .and_then(Version::new)
                .ok_or_else(|| corrupt(ErrorId::from_display(id), "invalid stored version"))
        })
        .transpose()
}

/// Map the kernel-neutral [`AppendValidationError`] (the append contract) into
/// this adapter's `AppendError`. Overflow is never a retry-eligible `Conflict`
/// (rule 3).
fn postgres_validation_err(
    id: &StreamKey,
    e: &AppendValidationError,
) -> AppendError<PostgresError> {
    match *e {
        AppendValidationError::Conflict {
            expected, actual, ..
        } => {
            #[cfg(feature = "tracing")]
            tracing::debug!(name: "mnesis.postgres.append", outcome = "conflict");
            AppendError::Conflict {
                stream_id: ErrorId::from_display(id),
                expected,
                actual,
            }
        }
        AppendValidationError::VersionOverflow => {
            AppendError::from_store(PostgresError::CorruptRow {
                stream_id: ErrorId::from_display(id),
                reason: ErrorId::from_display(&"version overflow"),
            })
        }
    }
}

// ---------------------------------------------------------------------------
// IO helpers
// ---------------------------------------------------------------------------

fn validate_sizes(
    id: &StreamKey,
    envelopes: PendingBatch<'_>,
    limits: Limits,
) -> Result<(), PostgresError> {
    for event in envelopes {
        let lengths = [
            id.as_bytes().len(),
            event.event_type().len(),
            event.payload().len(),
            event.metadata().map_or(0, <[u8]>::len),
        ];
        validate_bytes(&lengths, limits)?;
    }
    Ok(())
}

fn validate_bytes(lengths: &[usize], limits: Limits) -> Result<(), PostgresError> {
    let actual = lengths.iter().try_fold(32_i64, |total, &length| {
        let size = i64::try_from(length).map_err(|source| PostgresError::SizeOverflow {
            source: Some(source),
        })?;
        total
            .checked_add(size)
            .ok_or(PostgresError::SizeOverflow { source: None })
    })?;
    let limit = i64::from(limits.bytes.get());
    if actual > limit {
        return Err(PostgresError::RowLimit { actual, limit });
    }
    Ok(())
}

async fn stop_listener(listener_task: Option<JoinHandle<()>>) -> Result<(), PostgresError> {
    let Some(listener) = listener_task else {
        return Ok(());
    };
    listener.abort();
    match listener.await {
        Err(fault) if !fault.is_cancelled() => Err(PostgresError::ListenerTask(fault)),
        Ok(()) | Err(_) => Ok(()),
    }
}

#[cfg(test)]
#[tokio::test]
#[allow(
    clippy::panic,
    reason = "inject listener task panic to verify join fault classification"
)]
async fn stop_listener_reports_panicked_task_and_ignores_cancellation() {
    assert!(stop_listener(None).await.is_ok());

    let cancelled = tokio::spawn(std::future::pending::<()>());
    assert!(stop_listener(Some(cancelled)).await.is_ok());

    let panicked = tokio::spawn(async {
        panic!("simulated listener panic");
    });
    while !panicked.is_finished() {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        stop_listener(Some(panicked)).await,
        Err(PostgresError::ListenerTask(_))
    ));
}

#[cfg(all(test, target_pointer_width = "64"))]
#[test]
#[allow(
    clippy::unwrap_used,
    reason = "host-sized arithmetic boundary assertions"
)]
fn caller_byte_overflow_is_distinct_from_persisted_corruption() {
    assert!(matches!(
        validate_bytes(&[usize::MAX], Limits::default()),
        Err(PostgresError::SizeOverflow { source: Some(_) })
    ));
    assert!(matches!(
        validate_bytes(&[usize::try_from(i64::MAX).unwrap()], Limits::default()),
        Err(PostgresError::SizeOverflow { source: None })
    ));
}

#[cfg(all(test, target_pointer_width = "64"))]
#[test]
#[allow(clippy::unwrap_used, reason = "the refused lengths are the fixture")]
fn caller_byte_overflow_is_lasting_store_provenance() {
    let refused = |length| {
        validate_bytes(&[length], Limits::default())
            .unwrap_err()
            .provenance()
    };
    assert_eq!(refused(usize::MAX), ErrorProvenance::Store);
    assert_eq!(
        refused(usize::try_from(i64::MAX).unwrap()),
        ErrorProvenance::Store
    );
    assert_eq!(
        refused(usize::try_from(u32::MAX).unwrap()),
        ErrorProvenance::Store
    );
}

async fn read_key(
    conn: &mut sqlx::PgConnection,
    id: &(impl AsRef<[u8]> + Sync + ?Sized),
) -> Result<Option<i64>, PostgresError> {
    sqlx::query_scalar("SELECT number FROM mnesis.keys WHERE value OPERATOR(pg_catalog.=) $1")
        .bind(id.as_ref())
        .fetch_optional(conn)
        .await
        .map_err(PostgresError::Sqlx)
}

/// Read a key and its committed head without assigning a transaction ID.
async fn read_head(
    conn: &mut sqlx::PgConnection,
    id: &StreamKey,
) -> Result<Option<(i64, Option<String>)>, PostgresError> {
    sqlx::query_as(include_str!("store/head.sql"))
        .bind(id.as_bytes())
        .fetch_optional(conn)
        .await
        .map_err(PostgresError::Sqlx)
}

/// Resolve a missing binary key with native exact equality under hash collisions.
async fn create_key(
    conn: &mut sqlx::PgConnection,
    id: &(impl AsRef<[u8]> + Sync + ?Sized),
) -> Result<i64, PostgresError> {
    let inserted = sqlx::query_scalar(
        "INSERT INTO mnesis.keys (value) VALUES ($1) \
         ON CONFLICT ON CONSTRAINT keys_value_key DO NOTHING RETURNING number",
    )
    .bind(id.as_ref())
    .fetch_optional(&mut *conn)
    .await
    .map_err(PostgresError::Sqlx)?;
    if let Some(number) = inserted {
        return Ok(number);
    }
    // A new READ COMMITTED statement sees the concurrent winning key.
    read_key(conn, id)
        .await?
        .ok_or(PostgresError::Sqlx(sqlx::Error::RowNotFound))
}

/// Map a sqlx error to an `AppendError<PostgresError>` store variant.
fn store_err<E: Into<sqlx::Error>>(e: E) -> AppendError<PostgresError> {
    AppendError::from_store(PostgresError::Sqlx(e.into()))
}

/// Only the intended stream/version arbiter proves optimistic contention.
fn is_stream_conflict(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(db) if db.is_unique_violation()
        && db.try_downcast_ref::<sqlx::postgres::PgDatabaseError>().is_some_and(|native|
            native.schema() == Some("mnesis") && native.table() == Some("events")
            && native.constraint() == Some("events_stream_id_version_key")))
}

// ---------------------------------------------------------------------------
// `notify_committed` — fires pg_notify after a durable commit (Task 7 Step 1)
// ---------------------------------------------------------------------------

struct Append<'a> {
    stream: &'a StreamKey,
    number: Option<i64>,
    observed: Option<Version>,
    expected: Option<Version>,
}

impl PostgresStore {
    /// Validate and insert a whole batch in the caller's transaction. The
    /// returned position comes from the last event insert.
    async fn append_in(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        id: &StreamKey,
        expected_version: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<PgAllPos, AppendError<PostgresError>> {
        let head = read_head(tx, id).await.map_err(AppendError::from_store)?;
        let current = head_version(head.as_ref(), id).map_err(AppendError::from_store)?;
        self.append_at(
            tx,
            Append {
                stream: id,
                number: head.map(|row| row.0),
                observed: current,
                expected: expected_version,
            },
            envelopes,
            |error| append_error(id, expected_version, error),
        )
        .await
    }

    async fn append_at(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        append: Append<'_>,
        envelopes: PendingBatch<'_>,
        insert_error: impl FnOnce(PostgresError) -> AppendError<PostgresError>,
    ) -> Result<PgAllPos, AppendError<PostgresError>> {
        let current = append.observed.map_or(0, Version::as_u64);
        // Validate the complete run before the first write.
        mnesis_store::store::validate_append_versions(
            current,
            append.expected,
            envelopes,
            append.stream,
        )
        .map_err(|e| postgres_validation_err(append.stream, &e))?;
        let number = match append.number {
            Some(number) => number,
            None => create_key(tx, append.stream)
                .await
                .map_err(AppendError::from_store)?,
        };

        let assigned = insert_run(tx, append.stream, number, envelopes)
            .await
            .map_err(insert_error)?;

        Ok(PgAllPos::new(self.history(), assigned.0, assigned.1))
    }

    /// Fire `pg_notify('mnesis_events', <hex stream id>)` after a durable
    /// commit. Best-effort — a failed `NOTIFY` must not fail an already-durable
    /// append (the catch-up scan will still pick the event up on the next poll).
    pub(crate) async fn notify_committed(&self, stream: &[u8]) {
        self.wake_registry().wake(stream);
        let _ = tokio::time::timeout(HINT_TIMEOUT, self.publish_hint(stream)).await;
    }

    async fn publish_hint(&self, stream: &[u8]) {
        // NOTIFY permits fewer than 8000 bytes. Oversized IDs still use durable
        // fallback scans; avoid allocating a hint the server cannot accept.
        if stream.len() >= 4000 {
            return;
        }
        // The payload is the hex-encoded raw stream id (a `NOTIFY` payload must
        // be ASCII text, but a stream id is arbitrary bytes). The listener task
        // reverses this via `hex::decode` before calling `wake` — one shared,
        // unit-tested codec on both ends (see `crate::hex`).
        let payload = hex::encode(stream);
        let _ = sqlx::query("SELECT pg_notify($1, $2)")
            .bind(NOTIFY_CHANNEL)
            .bind(payload)
            .execute(self.pool())
            .await;
    }
}

// ---------------------------------------------------------------------------
// `RawEventStore` impl
// ---------------------------------------------------------------------------

// One allocation owns each async scan; rows and pool leases are page-bounded.
type Stream = BoxStream<'static, Result<PersistedEnvelope, PostgresError>>;
type AllStream =
    BoxStream<'static, Result<(PgAllPos, StreamKey, PersistedEnvelope), PostgresError>>;

fn stream_query(
    key: i64,
    lower: &str,
    upper: &str,
    after: Option<&str>,
    limits: Limits,
) -> QueryBuilder<Postgres> {
    let mut query = QueryBuilder::<Postgres>::new(page::START);
    query
        .push("stream_id = ")
        .push_bind(key)
        .push(" AND version >= ")
        .push_bind(lower)
        .push("::text::numeric")
        .push(" AND version <= ")
        .push_bind(upper)
        .push("::text::numeric");
    if let Some(position) = after {
        query
            .push(" AND version > ")
            .push_bind(position)
            .push("::text::numeric");
    }
    page::finish(&mut query, Order::Stream, limits);
    query
}

impl RawEventStore for PostgresStore {
    type Error = PostgresError;
    type Stream = Stream;
    type AllPosition = PgAllPos;
    type AllStream = AllStream;

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.append", level = "debug", skip_all)
    )]
    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        envelopes: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        validate_sizes(id, envelopes, self.inner.limits).map_err(AppendError::from_store)?;
        // Runs at the pool default (READ COMMITTED). That is sufficient here
        // ONLY because `UNIQUE(stream_id, version)` arbitrates two concurrent
        // appends racing on the same next version: the loser's INSERT fails with
        // SQLSTATE 23505, mapped to a retryable `Conflict`. The SELECT-MAX-then-
        // INSERT below is one transaction, so this holds without SERIALIZABLE —
        // but the guarantee lives in that UNIQUE constraint (see `schema.rs`); do
        // not drop it without raising the isolation level here.
        let mut tx = self.pool().begin().await.map_err(store_err)?;

        inbox::share(&mut tx, id)
            .await
            .map_err(AppendError::from_store)?;
        let position = self
            .append_in(&mut tx, id, expected_version, envelopes)
            .await?;
        durability::commit(tx)
            .await
            .map_err(AppendError::from_store)?;

        // Wake AFTER durable commit (WakeSource contract: wake post-commit).
        self.notify_committed(id.as_bytes()).await;
        Ok(position)
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.read_stream", level = "debug", skip_all)
    )]
    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let label = ErrorId::from_display(id);
        let mut connection = self.pool().acquire().await.map_err(PostgresError::Sqlx)?;
        let head = read_head(&mut connection, id).await?;
        drop(connection);
        let Some((number, Some(upper))) = head else {
            return Ok(futures::stream::empty().boxed());
        };
        let lower = from.as_u64().to_string();

        // Appends cannot later insert below this committed head. A fixed upper
        // bound gives a repeatable finite history without a retained transaction.
        let limits = self.inner.limits;
        let state = (
            self.pool().clone(),
            number,
            None,
            VecDeque::<PageRow<EventRow>>::new(),
            lower,
            upper,
        );
        Ok(try_unfold(
            state,
            move |(pool, key, after, mut rows, floor, ceiling)| async move {
                if rows.is_empty() {
                    #[cfg(feature = "tracing")]
                    let started = Instant::now();
                    let mut query = stream_query(key, &floor, &ceiling, after.as_deref(), limits);
                    rows = query
                        .build_query_as::<PageRow<EventRow>>()
                        .fetch_all(&pool)
                        .await
                        .map_err(PostgresError::Sqlx)?
                        .into();
                    #[cfg(feature = "tracing")]
                    tracing::debug!(name: "mnesis.postgres.page", outcome = "stream",
                        rows = rows.len(), elapsed = ?started.elapsed());
                }
                let Some(buffered) = rows.pop_front() else {
                    return Ok(None);
                };
                let row = buffered.into_value()?;
                let event = row_to_envelope(row, label)?;
                let next = event.version().as_u64().to_string();
                Ok(Some((event, (pool, key, Some(next), rows, floor, ceiling))))
            },
        )
        .boxed())
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.read_all", level = "debug", skip_all)
    )]
    async fn read_all(&self, from: Option<PgAllPos>) -> Result<Self::AllStream, Self::Error> {
        let history = self.history();
        from.map(|position| history.check(position.history()))
            .transpose()?;

        // Every transaction below this cutoff has already settled. Later
        // commits cannot extend this scan, and no old row can appear behind it.
        let upper: String = sqlx::query_scalar(
            "SELECT pg_catalog.pg_snapshot_xmin(pg_catalog.pg_current_snapshot())::text",
        )
        .fetch_one(self.pool())
        .await
        .map_err(PostgresError::Sqlx)?;
        #[cfg(feature = "tracing")]
        tracing::debug!(name: "mnesis.postgres.watermark", cutoff = %upper);
        let limits = self.inner.limits;
        let state = (
            self.pool().clone(),
            from,
            VecDeque::<PageRow<AllEventRow>>::new(),
            upper,
        );
        Ok(
            try_unfold(state, move |(pool, after, mut rows, ceiling)| async move {
                if rows.is_empty() {
                    #[cfg(feature = "tracing")]
                    let started = Instant::now();
                    let mut query = QueryBuilder::<Postgres>::new(page::START);
                    query
                        .push("txid OPERATOR(pg_catalog.<) ")
                        .push_bind(&ceiling)
                        .push("::text::xid8");
                    if let Some(position) = after {
                        if let Ok(sequence) = i64::try_from(position.seq()) {
                            query
                                .push(" AND (txid, global_seq) OPERATOR(pg_catalog.>) (")
                                .push_bind(position.txid().to_string())
                                .push("::text::xid8, ")
                                .push_bind(sequence)
                                .push(")");
                        } else {
                            query
                                .push(" AND txid OPERATOR(pg_catalog.>) ")
                                .push_bind(position.txid().to_string())
                                .push("::text::xid8");
                        }
                    }
                    page::finish(&mut query, Order::All, limits);
                    rows = query
                        .build_query_as::<PageRow<AllEventRow>>()
                        .fetch_all(&pool)
                        .await
                        .map_err(PostgresError::Sqlx)?
                        .into();
                    #[cfg(feature = "tracing")]
                    tracing::debug!(name: "mnesis.postgres.page", outcome = "all",
                        rows = rows.len(), elapsed = ?started.elapsed());
                }
                let Some(buffered) = rows.pop_front() else {
                    return Ok(None);
                };
                let row = buffered.into_value()?;
                let stream = StreamKey::from_bytes(row.stream_id);
                let row_label = ErrorId::from_display(&stream);
                let txid = row
                    .txid
                    .parse::<u64>()
                    .map_err(|_| corrupt(row_label, "txid out of range"))?;
                let seq = u64::try_from(row.global_seq)
                    .map_err(|_| corrupt(row_label, "global_seq out of range"))?;
                if seq == 0 {
                    return Err(corrupt(row_label, "global_seq is zero"));
                }
                let event = row_to_envelope(row.event, row_label)?;
                let position = PgAllPos::new(history, txid, seq);
                Ok(Some((
                    (position, stream, event),
                    (pool, Some(position), rows, ceiling),
                )))
            })
            .boxed(),
        )
    }
}
