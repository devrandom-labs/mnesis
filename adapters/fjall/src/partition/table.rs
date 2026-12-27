//! State-table layout: revisioned rows, their expiry index and the store-wide
//! revision counter.
//!
//! - `state_entries`: `[u16 BE id_len][id][key]` →
//!   `[u64 BE revision][u8 tag][u64 BE expires_at if tag = 1][value]`
//! - `state_expiry`: `[u16 BE id_len][id][u64 BE expires_at][key]` → empty
//! - `global`, key `state_rev`: `[u64 BE last assigned revision]`
//!
//! The length prefix keeps tables apart even when one id is a prefix of another.

use super::Partitions;
use crate::FjallError;
use bytes::Bytes;
use core::num::NonZeroU64;
use core::ops::Bound;
#[cfg(test)]
use fjall::SingleWriterTxKeyspace;
use fjall::{Readable, SingleWriterWriteTx, Slice};
use mnesis::{ErrorId, Id};
use mnesis_store::table::{
    ExpiredCursor, ExpiryTick, TableEntry, TableIdError, TableKey, TableRange, TableRejection,
    validate_table_id,
};

const STATE_REV_KEY: &str = "state_rev";

type KeyBounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

/// One validated table: the key prefix of its rows, and its diagnostic label.
pub struct TableScope {
    prefix: Vec<u8>,
    label: ErrorId,
}

/// `[revision][tag][expires_at?][value]`, or `None` when malformed.
fn decode_row(stored: &[u8]) -> Option<(NonZeroU64, Option<ExpiryTick>, &[u8])> {
    let (revision, tagged) = stored.split_first_chunk::<8>()?;
    let (expires_at, value) = match tagged.split_first()? {
        (0, value) => (None, value),
        (1, rest) => {
            let (tick, value) = rest.split_first_chunk::<8>()?;
            (Some(ExpiryTick::from_raw(u64::from_be_bytes(*tick))), value)
        }
        _ => return None,
    };
    let assigned = NonZeroU64::new(u64::from_be_bytes(*revision))?;
    Some((assigned, expires_at, value))
}

fn encode_row(revision: NonZeroU64, expires_at: Option<ExpiryTick>, value: &[u8]) -> Vec<u8> {
    let assigned = revision.get().to_be_bytes();
    expires_at.map_or_else(
        || [&assigned[..], &[0], value].concat(),
        |at| [&assigned[..], &[1], &at.as_raw().to_be_bytes(), value].concat(),
    )
}

impl TableScope {
    pub(crate) fn new(table: &impl Id) -> Result<Self, TableRejection> {
        let id = validate_table_id(table)?;
        let Ok(len) = u16::try_from(id.len()) else {
            return Err(TableIdError::TooLong { actual: id.len() }.into());
        };
        Ok(Self {
            prefix: [&len.to_be_bytes()[..], id].concat(),
            label: ErrorId::from_display(table),
        })
    }

    const fn corrupt(&self) -> FjallError {
        FjallError::CorruptValue {
            stream_id: self.label,
            version: None,
        }
    }

    fn row_key(&self, key: &TableKey) -> Vec<u8> {
        [self.prefix.as_slice(), key.as_bytes()].concat()
    }

    fn expiry_key(&self, at: ExpiryTick, key: &[u8]) -> Vec<u8> {
        [self.prefix.as_slice(), &at.as_raw().to_be_bytes(), key].concat()
    }

    /// The smallest key above every key of this table: the prefix without its
    /// trailing `0xFF` bytes, last byte incremented. The length half of the
    /// prefix is at most `0x1000`, so a byte below `0xFF` always remains.
    fn end(&self) -> Bound<Vec<u8>> {
        let mut end = self.prefix.clone();
        while let Some(last) = end.pop() {
            if let Some(next) = last.checked_add(1) {
                end.push(next);
                return Bound::Excluded(end);
            }
        }
        Bound::Unbounded
    }

    fn all(&self) -> KeyBounds {
        (Bound::Included(self.prefix.clone()), self.end())
    }

    fn row_bounds(&self, range: &TableRange) -> KeyBounds {
        let (first, last) = self.all();
        let start = match range.start().as_ref().map(|key| self.row_key(key)) {
            Bound::Unbounded => first,
            bounded => bounded,
        };
        let end = match range.end().as_ref().map(|key| self.row_key(key)) {
            Bound::Unbounded => last,
            bounded => bounded,
        };
        (start, end)
    }

    /// `None` when the cursor already lies past `as_of`: nothing can match, and
    /// the bounds would be inverted, which the engine's range scan panics on.
    fn expired_bounds(
        &self,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
    ) -> Option<KeyBounds> {
        if after.is_some_and(|cursor| cursor.expires_at > as_of) {
            return None;
        }
        let start = after.map_or_else(
            || Bound::Included(self.expiry_key(ExpiryTick::from_raw(0), &[])),
            |cursor| Bound::Excluded(self.expiry_key(cursor.expires_at, cursor.key.as_bytes())),
        );
        let end = as_of.as_raw().checked_add(1).map_or_else(
            || self.end(),
            |next| Bound::Excluded(self.expiry_key(ExpiryTick::from_raw(next), &[])),
        );
        Some((start, end))
    }

    fn entry(&self, key: TableKey, stored: Slice) -> Result<TableEntry, FjallError> {
        let bytes = Bytes::from(stored);
        let (revision, expires_at, value) = decode_row(&bytes).ok_or_else(|| self.corrupt())?;
        Ok(TableEntry {
            key,
            revision,
            expires_at,
            value: bytes.slice_ref(value),
        })
    }

    fn scanned_entry(&self, stored_key: Slice, stored: Slice) -> Result<TableEntry, FjallError> {
        let bytes = Bytes::from(stored_key);
        let key = bytes
            .strip_prefix(self.prefix.as_slice())
            .and_then(|key| TableKey::try_from_bytes(bytes.slice_ref(key)).ok())
            .ok_or_else(|| self.corrupt())?;
        self.entry(key, stored)
    }

    fn indexed_expiry(&self, stored_key: Slice) -> Result<ExpiredCursor, FjallError> {
        let bytes = Bytes::from(stored_key);
        bytes
            .strip_prefix(self.prefix.as_slice())
            .and_then(|rest| rest.split_first_chunk::<8>())
            .and_then(|(tick, key)| {
                Some(ExpiredCursor {
                    expires_at: ExpiryTick::from_raw(u64::from_be_bytes(*tick)),
                    key: TableKey::try_from_bytes(bytes.slice_ref(key)).ok()?,
                })
            })
            .ok_or_else(|| self.corrupt())
    }
}

impl Partitions {
    /// Last revision assigned in any table; `0` before the first put.
    pub(crate) fn state_revision(&self, tx: &impl Readable) -> Result<u64, FjallError> {
        let Some(stored) = tx.get(&self.global, STATE_REV_KEY)? else {
            return Ok(0);
        };
        stored
            .as_ref()
            .try_into()
            .ok()
            .and_then(|raw| NonZeroU64::new(u64::from_be_bytes(raw)))
            .map(NonZeroU64::get)
            .ok_or_else(|| FjallError::CorruptMeta {
                stream_id: ErrorId::from_display(&STATE_REV_KEY),
            })
    }

    pub(crate) fn set_state_revision(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        revision: NonZeroU64,
    ) {
        tx.insert(&self.global, STATE_REV_KEY, revision.get().to_be_bytes());
    }

    pub(crate) fn table_row(
        &self,
        tx: &impl Readable,
        scope: &TableScope,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, FjallError> {
        tx.get(&self.state_entries, scope.row_key(key))?
            .map(|stored| scope.entry(key.clone(), stored))
            .transpose()
    }

    /// Rows of `range` in key order.
    pub(crate) fn table_rows(
        &self,
        tx: &impl Readable,
        scope: &TableScope,
        range: &TableRange,
    ) -> impl Iterator<Item = Result<TableEntry, FjallError>> {
        tx.range(&self.state_entries, scope.row_bounds(range))
            .map(|row| {
                let (key, stored) = row.into_inner()?;
                scope.scanned_entry(key, stored)
            })
    }

    /// Rows due at `as_of` in `(expires_at, key)` order. `tx` serves both the
    /// index scan and the row lookups, so a disagreement between them is
    /// corruption, never a concurrent write.
    pub(crate) fn expired_rows(
        &self,
        tx: &impl Readable,
        scope: &TableScope,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
    ) -> impl Iterator<Item = Result<TableEntry, FjallError>> {
        scope
            .expired_bounds(as_of, after)
            .map(|bounds| tx.range(&self.state_expiry, bounds))
            .into_iter()
            .flatten()
            .map(|indexed| {
                let cursor = scope.indexed_expiry(indexed.key()?)?;
                self.table_row(tx, scope, &cursor.key)?
                    .filter(|entry| entry.expires_at == Some(cursor.expires_at))
                    .ok_or_else(|| scope.corrupt())
            })
    }

    /// Insert or replace a row, moving its index entry with it.
    pub(crate) fn put_row(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        scope: &TableScope,
        entry: &TableEntry,
    ) -> Result<(), FjallError> {
        let replaced = self.table_row(tx, scope, &entry.key)?;
        if let Some(old) = replaced.and_then(|row| row.expires_at) {
            tx.remove(
                &self.state_expiry,
                scope.expiry_key(old, entry.key.as_bytes()),
            );
        }
        if let Some(at) = entry.expires_at {
            tx.insert(
                &self.state_expiry,
                scope.expiry_key(at, entry.key.as_bytes()),
                [],
            );
        }
        tx.insert(
            &self.state_entries,
            scope.row_key(&entry.key),
            encode_row(entry.revision, entry.expires_at, &entry.value),
        );
        Ok(())
    }

    /// Remove a row and its index entry, and count the rows removed.
    pub(crate) fn delete_row(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        scope: &TableScope,
        key: &TableKey,
    ) -> Result<usize, FjallError> {
        let Some(row) = self.table_row(tx, scope, key)? else {
            return Ok(0);
        };
        if let Some(at) = row.expires_at {
            tx.remove(&self.state_expiry, scope.expiry_key(at, key.as_bytes()));
        }
        tx.remove(&self.state_entries, scope.row_key(key));
        Ok(1)
    }

    /// Remove every row of `range` with its index entries, and count them.
    pub(crate) fn delete_rows(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        scope: &TableScope,
        range: &TableRange,
    ) -> Result<usize, FjallError> {
        // Only keys outlive the scan, and as copies: a scanned key can share the
        // buffer of its whole block, values included.
        let doomed = self
            .table_rows(tx, scope, range)
            .map(|row| {
                row.map(|entry| {
                    let indexed = entry
                        .expires_at
                        .map(|at| scope.expiry_key(at, entry.key.as_bytes()));
                    (scope.row_key(&entry.key), indexed)
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let count = doomed.len();
        for (row, indexed) in doomed {
            tx.remove(&self.state_entries, row);
            if let Some(expiry) = indexed {
                tx.remove(&self.state_expiry, expiry);
            }
        }
        Ok(count)
    }

    /// Empty both keyspaces of this table without decoding a row, so a rebuild
    /// also discards rows that no longer decode.
    #[cfg(feature = "projection")]
    pub(crate) fn clear_table(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        scope: &TableScope,
    ) -> Result<(), FjallError> {
        for keyspace in [&self.state_entries, &self.state_expiry] {
            let doomed = tx
                .range(keyspace, scope.all())
                .map(|row| row.key().map(|key| key.to_vec()))
                .collect::<Result<Vec<_>, _>>()?;
            for key in doomed {
                tx.remove(keyspace, key);
            }
        }
        Ok(())
    }

    /// The `state_entries` keyspace, for white-box tests.
    #[cfg(test)]
    pub(crate) const fn state_entries(&self) -> &SingleWriterTxKeyspace {
        &self.state_entries
    }

    /// The `state_expiry` keyspace, for white-box tests.
    #[cfg(test)]
    pub(crate) const fn state_expiry(&self) -> &SingleWriterTxKeyspace {
        &self.state_expiry
    }
}
