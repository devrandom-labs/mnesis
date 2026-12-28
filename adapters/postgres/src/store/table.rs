//! State tables: revisioned rows guarded by transaction advisory locks.
//!
//! A row lock cannot protect an absent key or an unscanned range, so every
//! batch locks the names it touches before its first read. `READ COMMITTED`
//! then gives each later statement a view that includes the previous holder.
//!
//! Rows name their table by its number in `mnesis.keys`. A number is assigned by
//! the table's first put, so a table without one is empty.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Bound;

use bytes::Bytes;
use mnesis::{ErrorId, Id};
use mnesis_store::StreamKey;
use mnesis_store::table::{
    CommittedBatch, EntryHead, ExpiredCursor, ExpiredPage, ExpiryTick, KeyCondition,
    MAX_TABLE_SCAN_BYTES, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchesError, TableEntry, TableError, TableKey, TableMutation, TablePage, TableRange,
    TableRejection, check_all, validate_table_id,
};
use sqlx::error::DatabaseError;
use sqlx::{PgConnection, Postgres, QueryBuilder, Transaction};

use crate::durability;

use super::{PostgresError, PostgresStore, corrupt, corrupt_value, create_key, read_key};

#[cfg(feature = "projection")]
mod projection;

/// The most distinct keys a batch can name and still lock them one by one.
///
/// A batch whose conditions and mutations name more, or that contains a range
/// delete, takes a whole-table advisory lock. One batch therefore cannot exhaust
/// the server's shared lock table.
pub const WHOLE_TABLE_LOCK_ABOVE_KEYS: usize = 64;

/// `nextval` reached the end of a sequence that does not cycle.
const SEQUENCE_LIMIT_EXCEEDED: &str = "2200H";

/// A failed step of a batch, before the caller's error type is known.
#[derive(Debug, thiserror::Error)]
enum BatchError {
    #[error(transparent)]
    Store(#[from] PostgresError),
    #[error(transparent)]
    Rejected(#[from] TableRejection),
}

impl From<BatchError> for TableError<PostgresError> {
    fn from(error: BatchError) -> Self {
        match error {
            BatchError::Store(source) => Self::from_store(source),
            BatchError::Rejected(rejection) => Self::Rejected(rejection),
        }
    }
}

type BatchesError = TableBatchesError<PostgresError>;

fn table_error(table: &StreamKey, error: BatchError) -> BatchesError {
    match error {
        BatchError::Store(source) => TableBatchesError::from_store(source),
        BatchError::Rejected(rejection) => TableBatchesError::TableRejected {
            table: table.clone(),
            rejection,
        },
    }
}

/// A table with a valid id, and its diagnostic label.
#[derive(Clone, Copy)]
struct Target<'a> {
    id: &'a [u8],
    label: ErrorId,
}

impl<'a> Target<'a> {
    fn new(table: &'a impl Id) -> Result<Self, TableRejection> {
        Ok(Self {
            id: validate_table_id(table)?,
            label: ErrorId::from_display(table),
        })
    }

    fn revision(self, stored: i64) -> Result<NonZeroU64, PostgresError> {
        u64::try_from(stored)
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or_else(|| corrupt(self.label, "state table revision <= 0"))
    }

    /// The server renders expiry as text because it exceeds a signed integer.
    fn expiry(self, stored: Option<&str>) -> Result<Option<ExpiryTick>, PostgresError> {
        stored
            .map(|raw| raw.parse().map(ExpiryTick::from_raw))
            .transpose()
            .map_err(|source| corrupt_value(self.label, &source))
    }
}

fn to_i64(size: usize) -> Result<i64, PostgresError> {
    i64::try_from(size).map_err(|source| PostgresError::SizeOverflow {
        source: Some(source),
    })
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

/// One row. The server withholds `value` when `row_bytes` exceeds the limit.
#[derive(sqlx::FromRow)]
struct EntryRow {
    entry_key: Vec<u8>,
    revision: i64,
    expires_at: Option<String>,
    row_bytes: i64,
    value: Option<Vec<u8>>,
}

impl EntryRow {
    fn decode(self, table: Target<'_>, limit: i64) -> Result<TableEntry, PostgresError> {
        if self.row_bytes > limit {
            return Err(PostgresError::RowLimit {
                actual: self.row_bytes,
                limit,
            });
        }
        Ok(TableEntry {
            key: TableKey::try_from(self.entry_key)
                .map_err(|source| corrupt_value(table.label, &source))?,
            revision: table.revision(self.revision)?,
            expires_at: table.expiry(self.expires_at.as_deref())?,
            value: self
                .value
                .map(Bytes::from)
                .ok_or_else(|| corrupt(table.label, "state table value is absent"))?,
        })
    }
}

/// A scanned row. `in_page` holds for a leading run of rows; any other row only
/// shows that more of them match.
#[derive(sqlx::FromRow)]
struct PageRow {
    #[sqlx(flatten)]
    entry: EntryRow,
    in_page: bool,
}

/// Start a page query; callers append predicates, then [`finish_page`]. The
/// table number is a subquery because the planner then treats it as a constant
/// and reads the page in index order; a join would sort the whole table.
fn start_page(table: Target<'_>) -> QueryBuilder<Postgres> {
    let mut query = QueryBuilder::<Postgres>::new(
        "WITH candidates AS (SELECT entry_key, revision, expires_at, value, \
         pg_catalog.octet_length(entry_key)::pg_catalog.int8 \
         OPERATOR(pg_catalog.+) pg_catalog.octet_length(value)::pg_catalog.int8 AS row_bytes \
         FROM mnesis.state_entries WHERE table_id OPERATOR(pg_catalog.=) \
         (SELECT k.number FROM mnesis.keys k WHERE k.value OPERATOR(pg_catalog.=) ",
    );
    query.push_bind(table.id).push(")");
    query
}

/// Bound the page by rows and bytes on the server, so values beyond the page
/// are never transferred. The first row always belongs to the page.
fn finish_page(
    query: &mut QueryBuilder<Postgres>,
    order: &str,
    rows: ScanLimit,
    row_limit: i64,
) -> Result<(), PostgresError> {
    let page = to_i64(rows.get().get())?;
    let lookahead = page
        .checked_add(1)
        .ok_or(PostgresError::SizeOverflow { source: None })?;
    query
        .push(" ORDER BY ")
        .push(order)
        .push(" LIMIT ")
        .push_bind(lookahead)
        .push(
            "), ranked AS (SELECT *, pg_catalog.row_number() OVER w AS ordinal, \
             pg_catalog.sum(row_bytes) OVER w AS total_bytes FROM candidates WINDOW w AS (ORDER BY ",
        )
        .push(order)
        .push(
            " ROWS UNBOUNDED PRECEDING)), paged AS (SELECT *, \
             ordinal OPERATOR(pg_catalog.<=) ",
        )
        .push_bind(page)
        .push(" AND (ordinal OPERATOR(pg_catalog.=) 1 OR total_bytes OPERATOR(pg_catalog.<=) ")
        .push_bind(to_i64(MAX_TABLE_SCAN_BYTES)?)
        .push(
            ") AS in_page FROM ranked) \
             SELECT entry_key, revision, expires_at::pg_catalog.text AS expires_at, row_bytes, in_page, \
             CASE WHEN in_page AND row_bytes OPERATOR(pg_catalog.<=) ",
        )
        .push_bind(row_limit)
        .push(" THEN value END AS value FROM paged ORDER BY ordinal");
    Ok(())
}

fn push_range(query: &mut QueryBuilder<Postgres>, range: &TableRange) {
    let start = match range.start() {
        Bound::Included(key) => Some((" AND entry_key OPERATOR(pg_catalog.>=) ", key)),
        Bound::Excluded(key) => Some((" AND entry_key OPERATOR(pg_catalog.>) ", key)),
        Bound::Unbounded => None,
    };
    let end = match range.end() {
        Bound::Included(key) => Some((" AND entry_key OPERATOR(pg_catalog.<=) ", key)),
        Bound::Excluded(key) => Some((" AND entry_key OPERATOR(pg_catalog.<) ", key)),
        Bound::Unbounded => None,
    };
    for (predicate, key) in start.into_iter().chain(end) {
        query.push(predicate).push_bind(key.as_bytes());
    }
}

// ---------------------------------------------------------------------------
// Locks
// ---------------------------------------------------------------------------

/// Advisory locks for one transaction, as parallel columns. A row without a key
/// names its whole table.
#[derive(Default)]
struct Locks<'a> {
    tables: Vec<&'a [u8]>,
    keys: Vec<Option<&'a [u8]>>,
    exclusive: Vec<bool>,
}

/// The keys a batch can lock one by one, or `None` when it needs the table.
fn point_keys(batch: &TableBatch) -> Option<BTreeSet<&TableKey>> {
    let mut keys: BTreeSet<_> = batch.conditions().iter().map(|c| &c.key).collect();
    for mutation in batch.mutations() {
        match mutation {
            TableMutation::Put { key, .. } | TableMutation::Delete { key } => {
                keys.insert(key);
            }
            TableMutation::DeleteRange { .. } => return None,
        }
    }
    (keys.len() <= WHOLE_TABLE_LOCK_ABOVE_KEYS).then_some(keys)
}

impl<'a> Locks<'a> {
    fn push(&mut self, table: Target<'a>, key: Option<&'a [u8]>, exclusive: bool) {
        self.tables.push(table.id);
        self.keys.push(key);
        self.exclusive.push(exclusive);
    }

    fn whole_table(&mut self, table: Target<'a>) {
        self.push(table, None, true);
    }

    fn batch(&mut self, table: Target<'a>, batch: &'a TableBatch) {
        let Some(keys) = point_keys(batch) else {
            return self.whole_table(table);
        };
        self.push(table, None, false);
        for key in keys {
            self.push(table, Some(key.as_bytes()), true);
        }
    }

    /// Take every lock in one statement, ordered by lock id across all tables,
    /// so transactions with overlapping targets cannot deadlock on them. A hash
    /// collision only makes unrelated names wait for each other.
    async fn acquire(self, conn: &mut PgConnection) -> Result<(), PostgresError> {
        sqlx::query(
            "SELECT CASE WHEN exclusive \
                 THEN pg_catalog.pg_advisory_xact_lock(lock_id) \
                 ELSE pg_catalog.pg_advisory_xact_lock_shared(lock_id) END \
             FROM (SELECT lock_id, pg_catalog.bool_or(exclusive) AS exclusive \
                 FROM (SELECT CASE WHEN key_bytes IS NULL \
                         THEN pg_catalog.hash_record_extended(ROW(table_bytes), 727) \
                         ELSE pg_catalog.hash_record_extended(ROW(table_bytes, key_bytes), 719) \
                     END AS lock_id, exclusive \
                     FROM ROWS FROM (pg_catalog.unnest($1::pg_catalog.bytea[]), \
                         pg_catalog.unnest($2::pg_catalog.bytea[]), \
                         pg_catalog.unnest($3::pg_catalog.bool[])) \
                         AS raw(table_bytes, key_bytes, exclusive)) hashed \
                 GROUP BY lock_id ORDER BY lock_id ASC) ordered",
        )
        .bind(self.tables)
        .bind(self.keys)
        .bind(self.exclusive)
        .execute(conn)
        .await
        .map_err(PostgresError::Sqlx)?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Batch application; callers hold the batch's locks.
// ---------------------------------------------------------------------------

/// Current state of the rows that `conditions` name.
async fn heads(
    conn: &mut PgConnection,
    table: Target<'_>,
    number: i64,
    conditions: &[KeyCondition],
) -> Result<HashMap<Vec<u8>, EntryHead>, PostgresError> {
    let keys: Vec<&[u8]> = conditions.iter().map(|c| c.key.as_bytes()).collect();
    let rows: Vec<(Vec<u8>, i64, Option<String>)> = sqlx::query_as(
        "SELECT entry_key, revision, expires_at::pg_catalog.text FROM mnesis.state_entries \
         WHERE table_id OPERATOR(pg_catalog.=) $1 AND entry_key OPERATOR(pg_catalog.=) ANY ($2)",
    )
    .bind(number)
    .bind(keys)
    .fetch_all(conn)
    .await
    .map_err(PostgresError::Sqlx)?;
    rows.into_iter()
        .map(|(key, revision, expires_at)| {
            let head = EntryHead {
                revision: table.revision(revision)?,
                expires_at: table.expiry(expires_at.as_deref())?,
            };
            Ok((key, head))
        })
        .collect()
}

async fn check_conditions(
    conn: &mut PgConnection,
    table: Target<'_>,
    found: Option<i64>,
    conditions: &[KeyCondition],
) -> Result<(), BatchError> {
    let current = match found {
        Some(number) if !conditions.is_empty() => heads(conn, table, number, conditions).await?,
        _ => HashMap::new(),
    };
    check_all(conditions, |key| Ok(current.get(key.as_bytes()).copied()))
}

async fn put(
    conn: &mut PgConnection,
    number: i64,
    key: &TableKey,
    value: &Bytes,
    expires_at: Option<ExpiryTick>,
) -> Result<i64, BatchError> {
    let written: Result<i64, sqlx::Error> = sqlx::query_scalar(
        "INSERT INTO mnesis.state_entries (table_id, entry_key, revision, expires_at, value) \
         VALUES ($1, $2, pg_catalog.nextval('mnesis.state_revision_seq'::pg_catalog.regclass), \
         $3::pg_catalog.text::pg_catalog.numeric, $4) \
         ON CONFLICT (table_id, entry_key) DO UPDATE SET revision = EXCLUDED.revision, \
         expires_at = EXCLUDED.expires_at, value = EXCLUDED.value RETURNING revision",
    )
    .bind(number)
    .bind(key.as_bytes())
    .bind(expires_at.map(|tick| tick.as_raw().to_string()))
    .bind(value.as_ref())
    .fetch_one(conn)
    .await;
    match written {
        Ok(stored) => Ok(stored),
        Err(source) if is_sequence_exhausted(&source) => {
            Err(TableRejection::RevisionOverflow.into())
        }
        Err(source) => Err(PostgresError::Sqlx(source).into()),
    }
}

fn is_sequence_exhausted(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(DatabaseError::code)
        .is_some_and(|code| code == SEQUENCE_LIMIT_EXCEEDED)
}

async fn delete(
    conn: &mut PgConnection,
    number: i64,
    key: &TableKey,
) -> Result<u64, PostgresError> {
    sqlx::query(
        "DELETE FROM mnesis.state_entries WHERE table_id OPERATOR(pg_catalog.=) $1 \
         AND entry_key OPERATOR(pg_catalog.=) $2",
    )
    .bind(number)
    .bind(key.as_bytes())
    .execute(conn)
    .await
    .map(|done| done.rows_affected())
    .map_err(PostgresError::Sqlx)
}

async fn delete_range(
    conn: &mut PgConnection,
    number: i64,
    range: &TableRange,
) -> Result<u64, PostgresError> {
    let mut query = QueryBuilder::<Postgres>::new(
        "DELETE FROM mnesis.state_entries WHERE table_id OPERATOR(pg_catalog.=) ",
    );
    query.push_bind(number);
    push_range(&mut query, range);
    query
        .build()
        .execute(conn)
        .await
        .map(|done| done.rows_affected())
        .map_err(PostgresError::Sqlx)
}

/// Only a put gives a table its number; anything else leaves it unwritten.
fn has_put(batch: &TableBatch) -> bool {
    batch
        .mutations()
        .iter()
        .any(|mutation| matches!(mutation, TableMutation::Put { .. }))
}

/// The result for a table that was never written and gets no put: there is
/// nothing to delete.
const UNCHANGED: CommittedBatch = CommittedBatch {
    deleted_entries: 0,
    last_revision: None,
};

/// Run the mutations in order, once every precondition holds. After an error the
/// caller must drop the transaction, which undoes the steps already taken.
async fn mutate(
    conn: &mut PgConnection,
    table: Target<'_>,
    number: i64,
    batch: &TableBatch,
) -> Result<CommittedBatch, BatchError> {
    let mut deleted_entries = 0_u64;
    let mut last_revision = None;
    for mutation in batch.mutations() {
        let removed = match mutation {
            TableMutation::Put {
                key,
                value,
                expires_at,
            } => {
                let stored = put(conn, number, key, value, *expires_at).await?;
                last_revision = Some(table.revision(stored)?);
                continue;
            }
            TableMutation::Delete { key } => delete(conn, number, key).await?,
            TableMutation::DeleteRange { range } => delete_range(conn, number, range).await?,
        };
        deleted_entries = deleted_entries
            .checked_add(removed)
            .ok_or(PostgresError::SizeOverflow { source: None })?;
    }
    Ok(CommittedBatch {
        deleted_entries,
        last_revision,
    })
}

// ---------------------------------------------------------------------------
// Several tables in one transaction
// ---------------------------------------------------------------------------

/// Validate every table id in order, rejecting repeats.
fn distinct<'a>(
    tables: impl Iterator<Item = &'a StreamKey>,
) -> Result<Vec<Target<'a>>, BatchesError> {
    let mut seen = HashSet::new();
    tables
        .map(|table| {
            let target =
                Target::new(table).map_err(|rejection| table_error(table, rejection.into()))?;
            if !seen.insert(target.id) {
                return Err(TableBatchesError::DuplicateTable {
                    table: table.clone(),
                });
            }
            Ok(target)
        })
        .collect()
}

/// A cleared table is locked whole, which already covers any batch on it.
fn locks<'a>(
    cleared: &[Target<'a>],
    targets: &[Target<'a>],
    tables: &[ScopedTableBatch<'a>],
) -> Locks<'a> {
    let mut locks = Locks::default();
    let whole: HashSet<&[u8]> = cleared.iter().map(|target| target.id).collect();
    for target in cleared {
        locks.whole_table(*target);
    }
    for (target, scoped) in targets.iter().zip(tables) {
        if !whole.contains(target.id) {
            locks.batch(*target, scoped.batch);
        }
    }
    locks
}

/// Keys of the names a transaction writes, and those that have none yet.
#[derive(Default)]
struct Numbers<'a> {
    known: BTreeMap<&'a [u8], i64>,
    missing: BTreeSet<&'a [u8]>,
}

impl<'a> Numbers<'a> {
    /// Check every batch's conditions before any of them mutates.
    async fn resolve(
        conn: &mut PgConnection,
        targets: &[Target<'a>],
        tables: &[ScopedTableBatch<'a>],
    ) -> Result<Self, BatchesError> {
        let mut numbers = Self::default();
        for (target, scoped) in targets.iter().zip(tables) {
            let found = read_key(conn, target.id)
                .await
                .map_err(TableBatchesError::from_store)?;
            check_conditions(conn, *target, found, scoped.batch.conditions())
                .await
                .map_err(|error| table_error(scoped.table, error))?;
            if let Some(number) = found {
                numbers.known.insert(target.id, number);
            } else if has_put(scoped.batch) {
                numbers.missing.insert(target.id);
            }
        }
        Ok(numbers)
    }

    /// Creating a key waits for any transaction creating the same one. Byte
    /// order across all names keeps those waits free of cycles.
    async fn create_missing(&mut self, conn: &mut PgConnection) -> Result<(), PostgresError> {
        for name in std::mem::take(&mut self.missing) {
            self.known.insert(name, create_key(conn, name).await?);
        }
        Ok(())
    }

    async fn mutate(
        &self,
        conn: &mut PgConnection,
        targets: &[Target<'a>],
        tables: &[ScopedTableBatch<'a>],
    ) -> Result<Vec<CommittedBatch>, BatchesError> {
        let mut committed = Vec::with_capacity(tables.len());
        for (target, scoped) in targets.iter().zip(tables) {
            let result = match self.known.get(target.id) {
                Some(number) => mutate(conn, *target, *number, scoped.batch)
                    .await
                    .map_err(|error| table_error(scoped.table, error))?,
                None => UNCHANGED,
            };
            committed.push(result);
        }
        Ok(committed)
    }
}

impl PostgresStore {
    fn check_entry_sizes(&self, batch: &TableBatch) -> Result<(), BatchError> {
        let limit = usize::try_from(self.inner.limits.bytes.get()).map_err(|source| {
            PostgresError::SizeOverflow {
                source: Some(source),
            }
        })?;
        for mutation in batch.mutations() {
            let TableMutation::Put { key, value, .. } = mutation else {
                continue;
            };
            let actual = key.as_bytes().len().checked_add(value.len()).ok_or(
                TableRejection::EntryTooLarge {
                    actual: usize::MAX,
                    limit,
                },
            )?;
            if actual > limit {
                return Err(TableRejection::EntryTooLarge { actual, limit }.into());
            }
        }
        Ok(())
    }

    /// Check everything about scoped batches that needs no database.
    fn check_batches<'a>(
        &self,
        tables: &[ScopedTableBatch<'a>],
    ) -> Result<Vec<Target<'a>>, BatchesError> {
        let targets = distinct(tables.iter().map(|scoped| scoped.table))?;
        for scoped in tables {
            self.check_entry_sizes(scoped.batch)
                .map_err(|error| table_error(scoped.table, error))?;
        }
        Ok(targets)
    }

    /// Begin a table write. The locks come first: a statement before them could
    /// read rows that the previous holder is still changing.
    async fn begin_locked(
        &self,
        locks: Locks<'_>,
    ) -> Result<Transaction<'static, Postgres>, PostgresError> {
        let mut tx = self
            .pool()
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE")
            .await
            .map_err(PostgresError::Sqlx)?;
        locks.acquire(&mut tx).await?;
        Ok(tx)
    }

    /// Run a started page query, and report whether more rows match.
    async fn fetch_page(
        &self,
        table: Target<'_>,
        mut query: QueryBuilder<Postgres>,
        order: &str,
        rows: ScanLimit,
    ) -> Result<(Vec<TableEntry>, bool), PostgresError> {
        let limit = i64::from(self.inner.limits.bytes.get());
        finish_page(&mut query, order, rows, limit)?;
        let found: Vec<PageRow> = query
            .build_query_as()
            .fetch_all(self.pool())
            .await
            .map_err(PostgresError::Sqlx)?;
        let more = found.last().is_some_and(|row| !row.in_page);
        let entries = found
            .into_iter()
            .take_while(|row| row.in_page)
            .map(|row| row.entry.decode(table, limit))
            .collect::<Result<_, _>>()?;
        Ok((entries, more))
    }
}

impl StateTableStore for PostgresStore {
    type Error = PostgresError;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<PostgresError>> {
        let target = Target::new(table)?;
        let limit = i64::from(self.inner.limits.bytes.get());
        let row: Option<EntryRow> = sqlx::query_as(
            "SELECT e.entry_key, e.revision, e.expires_at::pg_catalog.text AS expires_at, sizes.row_bytes, \
             CASE WHEN sizes.row_bytes OPERATOR(pg_catalog.<=) $3 THEN e.value END AS value \
             FROM mnesis.state_entries e \
             CROSS JOIN LATERAL (SELECT pg_catalog.octet_length(e.entry_key)::pg_catalog.int8 \
                 OPERATOR(pg_catalog.+) pg_catalog.octet_length(e.value)::pg_catalog.int8 AS row_bytes) sizes \
             WHERE e.table_id OPERATOR(pg_catalog.=) \
                 (SELECT k.number FROM mnesis.keys k WHERE k.value OPERATOR(pg_catalog.=) $1) \
             AND e.entry_key OPERATOR(pg_catalog.=) $2",
        )
        .bind(target.id)
        .bind(key.as_bytes())
        .bind(limit)
        .fetch_optional(self.pool())
        .await
        .map_err(|source| TableError::from_store(PostgresError::Sqlx(source)))?;
        row.map(|found| found.decode(target, limit))
            .transpose()
            .map_err(TableError::from_store)
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<PostgresError>> {
        let target = Target::new(table)?;
        let mut query = start_page(target);
        push_range(&mut query, range);
        let (entries, more) = self
            .fetch_page(target, query, "entry_key", limit)
            .await
            .map_err(TableError::from_store)?;
        let next_after = entries
            .last()
            .filter(|_| more)
            .map(|entry| entry.key.clone());
        Ok(TablePage {
            entries,
            next_after,
        })
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<PostgresError>> {
        let target = Target::new(table)?;
        if after.is_some_and(|cursor| cursor.expires_at > as_of) {
            return Ok(ExpiredPage {
                entries: Vec::new(),
                next_after: None,
            });
        }
        let mut query = start_page(target);
        query
            .push(" AND expires_at IS NOT NULL AND expires_at OPERATOR(pg_catalog.<=) ")
            .push_bind(as_of.as_raw().to_string())
            .push("::pg_catalog.text::pg_catalog.numeric");
        if let Some(cursor) = after {
            query
                .push(" AND (expires_at, entry_key) OPERATOR(pg_catalog.>) (")
                .push_bind(cursor.expires_at.as_raw().to_string())
                .push("::pg_catalog.text::pg_catalog.numeric, ")
                .push_bind(cursor.key.as_bytes())
                .push(")");
        }
        let (entries, more) = self
            .fetch_page(target, query, "expires_at, entry_key", limit)
            .await
            .map_err(TableError::from_store)?;
        let next_after = entries.last().filter(|_| more).and_then(|entry| {
            entry.expires_at.map(|expires_at| ExpiredCursor {
                expires_at,
                key: entry.key.clone(),
            })
        });
        Ok(ExpiredPage {
            entries,
            next_after,
        })
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.table_batch", level = "debug", skip_all)
    )]
    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<PostgresError>> {
        let target = Target::new(table)?;
        self.check_entry_sizes(batch)?;
        let mut locks = Locks::default();
        locks.batch(target, batch);
        let mut tx = self
            .begin_locked(locks)
            .await
            .map_err(TableError::from_store)?;
        let found = read_key(&mut tx, target.id)
            .await
            .map_err(TableError::from_store)?;
        check_conditions(&mut tx, target, found, batch.conditions()).await?;
        let assigned = match found {
            None if has_put(batch) => Some(
                create_key(&mut tx, target.id)
                    .await
                    .map_err(TableError::from_store)?,
            ),
            known => known,
        };
        let committed = match assigned {
            Some(number) => mutate(&mut tx, target, number, batch).await?,
            None => UNCHANGED,
        };
        durability::commit(tx)
            .await
            .map_err(TableError::from_store)?;
        Ok(committed)
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.table_batches", level = "debug", skip_all)
    )]
    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, BatchesError> {
        if tables.is_empty() {
            return Ok(Vec::new());
        }
        let targets = self.check_batches(tables)?;
        let mut tx = self
            .begin_locked(locks(&[], &targets, tables))
            .await
            .map_err(TableBatchesError::from_store)?;
        let mut numbers = Numbers::resolve(&mut tx, &targets, tables).await?;
        numbers
            .create_missing(&mut tx)
            .await
            .map_err(TableBatchesError::from_store)?;
        let committed = numbers.mutate(&mut tx, &targets, tables).await?;
        durability::commit(tx)
            .await
            .map_err(TableBatchesError::from_store)?;
        Ok(committed)
    }

    /// [`WHOLE_TABLE_LOCK_ABOVE_KEYS`].
    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(WHOLE_TABLE_LOCK_ABOVE_KEYS)
    }
}
