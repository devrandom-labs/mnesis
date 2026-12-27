//! Operational state tables: revisioned key/value rows with optional expiry.
//!
//! Tables hold mutable, non-event-sourced state beside the event log. The store
//! never reads a clock: expiry is a caller-defined [`ExpiryTick`], and expired
//! rows stay readable until the caller deletes them. Every put is assigned a
//! store-wide revision that is never reused, so a revision precondition cannot
//! be satisfied by a deleted and recreated row.

use alloc::collections::BTreeSet;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use core::ops::{Bound, Deref, RangeBounds};

use bytes::Bytes;
use mnesis::Id;

use crate::checkpoint::{CheckpointRejection, CheckpointStore, CheckpointWrite};
use crate::store::Store;
use crate::stream_id::StreamKey;

/// Longest accepted table id, in bytes.
pub const MAX_TABLE_ID_LEN: usize = 4096;
/// Longest accepted row key, in bytes.
pub const MAX_TABLE_KEY_LEN: usize = 1024;
/// Most preconditions one batch may carry.
pub const MAX_TABLE_BATCH_CONDITIONS: usize = 512;
/// Most mutations one batch may carry.
pub const MAX_TABLE_BATCH_MUTATIONS: usize = 512;
/// Most rows one page may return.
pub const MAX_TABLE_SCAN_LIMIT: usize = 4096;
/// Most key and value bytes one page may return.
pub const MAX_TABLE_SCAN_BYTES: usize = 16 * 1024 * 1024;

/// A table id outside `1..=MAX_TABLE_ID_LEN` bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TableIdError {
    /// The id has no bytes.
    #[error("state table id must not be empty")]
    Empty,
    /// The id is longer than [`MAX_TABLE_ID_LEN`].
    #[error("state table id length {actual} exceeds maximum {MAX_TABLE_ID_LEN}")]
    TooLong {
        /// Rejected length.
        actual: usize,
    },
}

/// Borrow the id's bytes once their length is known to be valid.
///
/// # Errors
/// Rejects ids outside `1..=MAX_TABLE_ID_LEN` bytes.
pub fn validate_table_id(id: &impl Id) -> Result<&[u8], TableIdError> {
    match id.as_ref() {
        [] => Err(TableIdError::Empty),
        bytes if bytes.len() > MAX_TABLE_ID_LEN => Err(TableIdError::TooLong {
            actual: bytes.len(),
        }),
        bytes => Ok(bytes),
    }
}

/// A row key of `1..=MAX_TABLE_KEY_LEN` bytes, ordered as unsigned bytes.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableKey(Bytes);

/// Length and leading bytes in hex; `…` marks truncation. Raw key bytes are
/// never written, so a key cannot inject control characters into logs.
impl fmt::Debug for TableKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const SHOWN: usize = 8;
        write!(f, "TableKey(len={}, 0x", self.0.len())?;
        for byte in self.0.iter().take(SHOWN) {
            write!(f, "{byte:02x}")?;
        }
        f.write_str(if self.0.len() > SHOWN { "…)" } else { ")" })
    }
}

/// A row key outside `1..=MAX_TABLE_KEY_LEN` bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TableKeyError {
    /// The key has no bytes.
    #[error("state table key must not be empty")]
    Empty,
    /// The key is longer than [`MAX_TABLE_KEY_LEN`].
    #[error("state table key length {actual} exceeds maximum {MAX_TABLE_KEY_LEN}")]
    TooLong {
        /// Rejected length.
        actual: usize,
    },
}

const fn validate_key_len(actual: usize) -> Result<(), TableKeyError> {
    match actual {
        0 => Err(TableKeyError::Empty),
        1..=MAX_TABLE_KEY_LEN => Ok(()),
        _ => Err(TableKeyError::TooLong { actual }),
    }
}

impl TableKey {
    /// Validate and take ownership without copying.
    ///
    /// # Errors
    /// Rejects keys outside `1..=MAX_TABLE_KEY_LEN` bytes.
    pub fn try_from_bytes(bytes: Bytes) -> Result<Self, TableKeyError> {
        validate_key_len(bytes.len()).map(|()| Self(bytes))
    }

    /// Validate, then copy.
    ///
    /// # Errors
    /// Rejects keys outside `1..=MAX_TABLE_KEY_LEN` bytes.
    pub fn try_from_slice(slice: &[u8]) -> Result<Self, TableKeyError> {
        validate_key_len(slice.len()).map(|()| Self(Bytes::copy_from_slice(slice)))
    }

    /// The raw key bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consume into the backing [`Bytes`] without copying.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

impl AsRef<[u8]> for TableKey {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl TryFrom<Bytes> for TableKey {
    type Error = TableKeyError;

    fn try_from(bytes: Bytes) -> Result<Self, Self::Error> {
        Self::try_from_bytes(bytes)
    }
}

impl TryFrom<&[u8]> for TableKey {
    type Error = TableKeyError;

    fn try_from(slice: &[u8]) -> Result<Self, Self::Error> {
        Self::try_from_slice(slice)
    }
}

impl TryFrom<Vec<u8>> for TableKey {
    type Error = TableKeyError;

    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
        Self::try_from_bytes(bytes.into())
    }
}

/// A page size of `1..=MAX_TABLE_SCAN_LIMIT` rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScanLimit(NonZeroUsize);

/// A page size outside `1..=MAX_TABLE_SCAN_LIMIT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ScanLimitError {
    /// A page must be able to hold a row.
    #[error("state table scan limit must be non-zero")]
    Zero,
    /// The limit is greater than [`MAX_TABLE_SCAN_LIMIT`].
    #[error("state table scan limit {requested} exceeds {MAX_TABLE_SCAN_LIMIT}")]
    TooLarge {
        /// Rejected limit.
        requested: usize,
    },
}

impl ScanLimit {
    /// The largest page size, [`MAX_TABLE_SCAN_LIMIT`].
    pub const MAX: Self = Self(NonZeroUsize::MIN.saturating_add(MAX_TABLE_SCAN_LIMIT - 1));

    /// Validate a page size.
    ///
    /// # Errors
    /// Rejects zero and anything above [`MAX_TABLE_SCAN_LIMIT`].
    pub fn new(limit: usize) -> Result<Self, ScanLimitError> {
        let rows = NonZeroUsize::new(limit).ok_or(ScanLimitError::Zero)?;
        if rows > Self::MAX.0 {
            return Err(ScanLimitError::TooLarge { requested: limit });
        }
        Ok(Self(rows))
    }

    /// The page size in rows.
    #[must_use]
    pub const fn get(self) -> NonZeroUsize {
        self.0
    }
}

/// A point on the caller's expiry scale. The store only compares ticks; their
/// unit and epoch belong to the caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExpiryTick(u64);

impl ExpiryTick {
    /// Wrap a raw tick.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// The raw tick.
    #[must_use]
    pub const fn as_raw(self) -> u64 {
        self.0
    }
}

/// One stored row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableEntry {
    /// Row key.
    pub key: TableKey,
    /// Revision assigned by the put that wrote this row.
    pub revision: NonZeroU64,
    /// The row is expired at every tick greater than or equal to this one.
    pub expires_at: Option<ExpiryTick>,
    /// Row value.
    pub value: Bytes,
}

/// Rows in ascending key order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TablePage {
    /// The rows of this page.
    pub entries: Vec<TableEntry>,
    /// The last returned key, present only when more matching rows remain.
    /// Resume with it as an excluded start bound.
    pub next_after: Option<TableKey>,
}

/// Exclusive resume position in `(expires_at, key)` order.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExpiredCursor {
    /// Expiry of the last returned row.
    pub expires_at: ExpiryTick,
    /// Key of the last returned row.
    pub key: TableKey,
}

/// Expired rows in ascending `(expires_at, key)` order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpiredPage {
    /// The rows of this page.
    pub entries: Vec<TableEntry>,
    /// The last returned position, present only when more matching rows remain.
    pub next_after: Option<ExpiredCursor>,
}

/// What a batch requires of one row before it may commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpectedEntry {
    /// No row exists.
    Absent,
    /// The row exists at exactly this revision.
    Revision(NonZeroU64),
    /// The row exists at any revision.
    Present,
}

/// A precondition on one row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyCondition {
    /// Row to check.
    pub key: TableKey,
    /// Required state of that row.
    pub expected: ExpectedEntry,
}

/// Range bounds that cannot contain a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("state table range bounds are inverted or provably empty")]
pub struct TableRangeError;

/// A key range whose bounds are not inverted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableRange {
    start: Bound<TableKey>,
    end: Bound<TableKey>,
}

impl TableRange {
    /// Every key.
    #[must_use]
    pub const fn all() -> Self {
        Self {
            start: Bound::Unbounded,
            end: Bound::Unbounded,
        }
    }

    /// Validate a pair of bounds.
    ///
    /// # Errors
    /// Rejects a start above the end, and equal bounds unless both are included.
    pub fn new(start: Bound<TableKey>, end: Bound<TableKey>) -> Result<Self, TableRangeError> {
        let empty = match (&start, &end) {
            (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
            (Bound::Included(first), Bound::Included(last)) => first > last,
            (
                Bound::Included(first) | Bound::Excluded(first),
                Bound::Included(last) | Bound::Excluded(last),
            ) => first >= last,
        };
        if empty {
            return Err(TableRangeError);
        }
        Ok(Self { start, end })
    }

    /// Every key that starts with `prefix`; an empty prefix is every key.
    ///
    /// # Errors
    /// Rejects a prefix longer than [`MAX_TABLE_KEY_LEN`].
    pub fn prefix(prefix: &[u8]) -> Result<Self, TableKeyError> {
        if prefix.is_empty() {
            return Ok(Self::all());
        }
        Ok(Self {
            start: Bound::Included(TableKey::try_from_slice(prefix)?),
            end: prefix_end(prefix)?,
        })
    }

    /// Whether `key` lies within both bounds.
    #[must_use]
    pub fn contains(&self, key: &TableKey) -> bool {
        (self.start.as_ref(), self.end.as_ref()).contains(key)
    }

    /// Lower bound.
    #[must_use]
    pub const fn start(&self) -> &Bound<TableKey> {
        &self.start
    }

    /// Upper bound.
    #[must_use]
    pub const fn end(&self) -> &Bound<TableKey> {
        &self.end
    }
}

/// The smallest key above every key with this prefix: drop trailing `0xFF`
/// bytes, then increment the last one left. An all-`0xFF` prefix has none.
fn prefix_end(prefix: &[u8]) -> Result<Bound<TableKey>, TableKeyError> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if let Some(next) = last.checked_add(1) {
            end.push(next);
            return TableKey::try_from(end).map(Bound::Excluded);
        }
    }
    Ok(Bound::Unbounded)
}

/// One step of a batch. Steps run in declaration order, each seeing the
/// effects of those before it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableMutation {
    /// Insert or replace a row, assigning a fresh revision.
    Put {
        /// Row key.
        key: TableKey,
        /// Row value.
        value: Bytes,
        /// Replaces any earlier expiry, including with `None`.
        expires_at: Option<ExpiryTick>,
    },
    /// Remove a row if it exists.
    Delete {
        /// Row key.
        key: TableKey,
    },
    /// Remove every row in a range.
    DeleteRange {
        /// Keys to remove.
        range: TableRange,
    },
}

/// A batch that is malformed regardless of table contents.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TableBatchBuildError {
    /// Two preconditions name the same row.
    #[error("duplicate precondition on state table key {key:?}")]
    DuplicateConditionKey {
        /// The repeated key.
        key: TableKey,
    },
    /// More than [`MAX_TABLE_BATCH_CONDITIONS`] preconditions.
    #[error("state table batch preconditions ({count}) exceed {MAX_TABLE_BATCH_CONDITIONS}")]
    TooManyConditions {
        /// Rejected count.
        count: usize,
    },
    /// More than [`MAX_TABLE_BATCH_MUTATIONS`] mutations.
    #[error("state table batch mutations ({count}) exceed {MAX_TABLE_BATCH_MUTATIONS}")]
    TooManyMutations {
        /// Rejected count.
        count: usize,
    },
}

/// Collects preconditions and mutations; [`build`](Self::build) validates them.
#[derive(Clone, Debug, Default)]
pub struct TableBatchBuilder {
    conditions: Vec<KeyCondition>,
    mutations: Vec<TableMutation>,
}

impl TableBatchBuilder {
    /// An empty builder.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            conditions: Vec::new(),
            mutations: Vec::new(),
        }
    }

    /// Require a row state before the batch may commit.
    pub fn expect(&mut self, key: TableKey, expected: ExpectedEntry) -> &mut Self {
        self.conditions.push(KeyCondition { key, expected });
        self
    }

    /// Insert or replace a row.
    pub fn put(
        &mut self,
        key: TableKey,
        value: Bytes,
        expires_at: Option<ExpiryTick>,
    ) -> &mut Self {
        self.mutations.push(TableMutation::Put {
            key,
            value,
            expires_at,
        });
        self
    }

    /// Remove a row if it exists.
    pub fn delete(&mut self, key: TableKey) -> &mut Self {
        self.mutations.push(TableMutation::Delete { key });
        self
    }

    /// Remove every row in a range.
    pub fn delete_range(&mut self, range: TableRange) -> &mut Self {
        self.mutations.push(TableMutation::DeleteRange { range });
        self
    }

    /// Preconditions collected so far.
    #[must_use]
    pub const fn conditions_len(&self) -> usize {
        self.conditions.len()
    }

    /// Mutations collected so far.
    #[must_use]
    pub const fn mutations_len(&self) -> usize {
        self.mutations.len()
    }

    /// Validate the batch.
    ///
    /// # Errors
    /// Rejects too many preconditions or mutations, and repeated precondition keys.
    pub fn build(self) -> Result<TableBatch, TableBatchBuildError> {
        let Self {
            conditions,
            mutations,
        } = self;
        if conditions.len() > MAX_TABLE_BATCH_CONDITIONS {
            return Err(TableBatchBuildError::TooManyConditions {
                count: conditions.len(),
            });
        }
        if mutations.len() > MAX_TABLE_BATCH_MUTATIONS {
            return Err(TableBatchBuildError::TooManyMutations {
                count: mutations.len(),
            });
        }
        let mut seen = BTreeSet::new();
        if let Some(repeated) = conditions.iter().find(|c| !seen.insert(&c.key)) {
            return Err(TableBatchBuildError::DuplicateConditionKey {
                key: repeated.key.clone(),
            });
        }
        Ok(TableBatch {
            conditions,
            mutations,
        })
    }
}

/// A validated set of preconditions and ordered mutations for one table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableBatch {
    conditions: Vec<KeyCondition>,
    mutations: Vec<TableMutation>,
}

impl TableBatch {
    /// Start an empty batch.
    #[must_use]
    pub const fn builder() -> TableBatchBuilder {
        TableBatchBuilder::new()
    }

    /// Preconditions, all evaluated before any mutation.
    #[must_use]
    pub fn conditions(&self) -> &[KeyCondition] {
        &self.conditions
    }

    /// Mutations in execution order.
    #[must_use]
    pub fn mutations(&self) -> &[TableMutation] {
        &self.mutations
    }
}

/// What a committed batch did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedBatch {
    /// Rows removed by deletes, counted at the step that removed them.
    /// Rows replaced by a put are not counted.
    pub deleted_entries: u64,
    /// Revision of the last put, or `None` when the batch had no puts.
    pub last_revision: Option<NonZeroU64>,
}

/// A table operation rejected without changing storage.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TableRejection {
    /// A precondition did not hold.
    #[error("state table key conflict on {key:?}: expected {expected:?}, found {actual:?}")]
    Conflict {
        /// The row that was checked.
        key: TableKey,
        /// What the batch required.
        expected: ExpectedEntry,
        /// Revision found, or `None` when the row does not exist.
        actual: Option<NonZeroU64>,
    },
    /// The table id has an invalid length.
    #[error(transparent)]
    InvalidTableId(#[from] TableIdError),
    /// A put exceeds the adapter's combined key and value limit.
    #[error("state table entry size {actual} exceeds adapter limit {limit}")]
    EntryTooLarge {
        /// Key and value bytes.
        actual: usize,
        /// The adapter's limit.
        limit: usize,
    },
    /// The next revision cannot be represented; never wrap or reset it.
    #[error("state table revision counter overflowed")]
    RevisionOverflow,
}

/// Separate storage failures from proven non-mutating rejections.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TableError<E> {
    /// Storage failure. A failed commit may have taken effect, so callers must
    /// reload before retrying.
    #[error("state table storage failed")]
    Store(#[source] E),
    /// The operation was rejected without changing storage.
    #[error(transparent)]
    Rejected(#[from] TableRejection),
}

/// Revisioned rows grouped into independent tables.
///
/// Every method rejects a table id outside `1..=MAX_TABLE_ID_LEN` bytes. A table
/// that was never written is an empty table. Each read observes one consistent
/// state of its table. Reads return expired rows unchanged.
///
/// Pages stop at the requested row limit or before exceeding
/// [`MAX_TABLE_SCAN_BYTES`], whichever comes first, but always hold at least one
/// row when any matches. A [`TableMutation::Put`] whose combined key and value
/// byte length exceeds the adapter's entry ceiling ([`MAX_TABLE_SCAN_BYTES`] by
/// default, or lower when explicitly configured) is rejected with
/// [`TableRejection::EntryTooLarge`].
pub trait StateTableStore: Send + Sync {
    /// Adapter-specific storage failure.
    type Error: core::error::Error + Send + Sync + 'static;

    /// Read one row.
    fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> impl Future<Output = Result<Option<TableEntry>, TableError<Self::Error>>> + Send;

    /// Read rows in `range`, in ascending key order.
    fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> impl Future<Output = Result<TablePage, TableError<Self::Error>>> + Send;

    /// Read rows whose expiry is at or before `as_of`, in ascending
    /// `(expires_at, key)` order. `after` is exclusive.
    fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> impl Future<Output = Result<ExpiredPage, TableError<Self::Error>>> + Send;

    /// Check every precondition against the state before the batch, then apply
    /// its mutations in order, all atomically.
    ///
    /// Each put takes a revision greater than every revision the store has
    /// assigned before, in any table, including to rows since deleted.
    fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> impl Future<Output = Result<CommittedBatch, TableError<Self::Error>>> + Send;
}

macro_rules! forward_state_tables {
    ([$($bounds:tt)+], $handle:ty, $inner:path) => {
        impl<S: StateTableStore + $($bounds)+> StateTableStore for $handle {
            type Error = S::Error;

            fn get_entry(
                &self,
                table: &impl Id,
                key: &TableKey,
            ) -> impl Future<Output = Result<Option<TableEntry>, TableError<Self::Error>>> + Send {
                S::get_entry($inner(self), table, key)
            }

            fn scan_entries(
                &self,
                table: &impl Id,
                range: &TableRange,
                limit: ScanLimit,
            ) -> impl Future<Output = Result<TablePage, TableError<Self::Error>>> + Send {
                S::scan_entries($inner(self), table, range, limit)
            }

            fn scan_expired_entries(
                &self,
                table: &impl Id,
                as_of: ExpiryTick,
                after: Option<&ExpiredCursor>,
                limit: ScanLimit,
            ) -> impl Future<Output = Result<ExpiredPage, TableError<Self::Error>>> + Send {
                S::scan_expired_entries($inner(self), table, as_of, after, limit)
            }

            fn commit_table_batch(
                &self,
                table: &impl Id,
                batch: &TableBatch,
            ) -> impl Future<Output = Result<CommittedBatch, TableError<Self::Error>>> + Send {
                S::commit_table_batch($inner(self), table, batch)
            }
        }
    };
}

forward_state_tables!([?Sized], &S, Deref::deref);
forward_state_tables!([?Sized], Arc<S>, Deref::deref);
forward_state_tables!([Sized], Store<S>, Store::raw);

/// One table's batch within an atomic checkpoint commit.
#[derive(Clone, Copy, Debug)]
pub struct ScopedTableBatch<'a> {
    /// Target table.
    pub table: &'a StreamKey,
    /// Preconditions and mutations for that table.
    pub batch: &'a TableBatch,
}

/// A failed atomic checkpoint and table commit. Every variant except
/// [`Store`](Self::Store) proves that nothing changed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AtomicCheckpointError<E> {
    /// Storage failure; the commit outcome may be uncertain.
    #[error("atomic checkpoint + table storage failed")]
    Store(#[source] E),
    /// The checkpoint write was rejected.
    #[error(transparent)]
    CheckpointRejected(#[from] CheckpointRejection),
    /// A table is named twice among the batches, or twice among the clears.
    #[error("duplicate state table `{table}` in atomic checkpoint batch")]
    DuplicateTable {
        /// The repeated table.
        table: StreamKey,
    },
    /// One table's id or batch was rejected.
    #[error("state table `{table}` rejected batch: {rejection}")]
    TableRejected {
        /// The rejecting table.
        table: StreamKey,
        /// Why it was rejected.
        #[source]
        rejection: TableRejection,
    },
}

/// Commits a projection checkpoint together with the tables it maintains.
pub trait AtomicProjectionStore<P>:
    CheckpointStore<Vec<u8>, P> + StateTableStore<Error = <Self as CheckpointStore<Vec<u8>, P>>::Error>
{
    /// Atomically commit `checkpoint`, clear `tables_to_clear`, and apply every
    /// batch in `tables`.
    ///
    /// Clears are valid only with [`CheckpointMode::Rebuild`] and run before any
    /// batch, so preconditions on a cleared table see it empty. A table may
    /// appear in both lists, but at most once in each.
    ///
    /// [`CheckpointMode::Rebuild`]: crate::checkpoint::CheckpointMode::Rebuild
    fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, P>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> impl Future<
        Output = Result<NonZeroU64, AtomicCheckpointError<<Self as StateTableStore>::Error>>,
    > + Send;
}

macro_rules! forward_atomic_projection {
    ([$($bounds:tt)+], $handle:ty, $inner:path) => {
        impl<P, S: AtomicProjectionStore<P> + $($bounds)+> AtomicProjectionStore<P> for $handle {
            fn commit_checkpoint_with_tables(
                &self,
                checkpoint_id: &impl Id,
                checkpoint: CheckpointWrite<'_, Vec<u8>, P>,
                tables_to_clear: &[&StreamKey],
                tables: &[ScopedTableBatch<'_>],
            ) -> impl Future<
                Output = Result<NonZeroU64, AtomicCheckpointError<<Self as StateTableStore>::Error>>,
            > + Send {
                S::commit_checkpoint_with_tables(
                    $inner(self),
                    checkpoint_id,
                    checkpoint,
                    tables_to_clear,
                    tables,
                )
            }
        }
    };
}

forward_atomic_projection!([Sized], &S, Deref::deref);
forward_atomic_projection!([?Sized], Arc<S>, Deref::deref);
forward_atomic_projection!([Sized], Store<S>, Store::raw);
