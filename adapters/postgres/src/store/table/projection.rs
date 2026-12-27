//! A projection checkpoint and its tables, committed in one transaction.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::num::NonZeroU64;

use mnesis::Id;
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{CheckpointMode, CheckpointRejection, CheckpointWrite};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ScopedTableBatch, TableRange,
};

use crate::{PgAllPos, PostgresError, PostgresStore, durability};

use super::super::checkpoint::{Claim, WriteError};
use super::super::{create_key, read_key};
use super::{BatchError, Locks, Target, check_conditions, delete_range, has_put, mutate};

type AtomicError = AtomicCheckpointError<PostgresError>;

impl From<WriteError> for AtomicError {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Store(source) => Self::Store(source),
            WriteError::Rejected(rejection) => Self::CheckpointRejected(rejection),
        }
    }
}

fn table_error(table: &StreamKey, error: BatchError) -> AtomicError {
    match error {
        BatchError::Store(source) => AtomicCheckpointError::Store(source),
        BatchError::Rejected(rejection) => AtomicCheckpointError::TableRejected {
            table: table.clone(),
            rejection,
        },
    }
}

/// Validate every table id in order, rejecting repeats.
fn distinct<'a>(
    tables: impl Iterator<Item = &'a StreamKey>,
) -> Result<Vec<Target<'a>>, AtomicError> {
    let mut seen = HashSet::new();
    tables
        .map(|table| {
            let target =
                Target::new(table).map_err(|rejection| table_error(table, rejection.into()))?;
            if !seen.insert(target.id) {
                return Err(AtomicCheckpointError::DuplicateTable {
                    table: table.clone(),
                });
            }
            Ok(target)
        })
        .collect()
}

impl AtomicProjectionStore<PgAllPos> for PostgresStore {
    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.checkpoint_tables", level = "debug", skip_all)
    )]
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, PgAllPos>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicError> {
        self.check_checkpoint(checkpoint_id, &checkpoint)
            .map_err(AtomicCheckpointError::Store)?;
        if checkpoint.mode == CheckpointMode::Advance && !tables_to_clear.is_empty() {
            return Err(CheckpointRejection::InvalidRebuild.into());
        }
        let cleared = distinct(tables_to_clear.iter().copied())?;
        let targets = distinct(tables.iter().map(|scoped| scoped.table))?;
        for scoped in tables {
            self.check_entry_sizes(scoped.batch)
                .map_err(|error| table_error(scoped.table, error))?;
        }

        let mut tx = self
            .begin_locked(locks(&cleared, &targets, tables))
            .await
            .map_err(AtomicCheckpointError::Store)?;
        let mut claim = Claim::acquire(&mut tx, checkpoint_id, checkpoint, self.history()).await?;
        for target in cleared {
            let found = read_key(&mut tx, target.id)
                .await
                .map_err(AtomicCheckpointError::Store)?;
            if let Some(number) = found {
                delete_range(&mut tx, number, &TableRange::all())
                    .await
                    .map_err(AtomicCheckpointError::Store)?;
            }
        }
        let mut numbers = BTreeMap::new();
        let unkeyed = claim.missing_key();
        let mut missing: BTreeSet<_> = unkeyed.into_iter().collect();
        for (target, scoped) in targets.iter().zip(tables) {
            let found = read_key(&mut tx, target.id)
                .await
                .map_err(AtomicCheckpointError::Store)?;
            check_conditions(&mut tx, *target, found, scoped.batch.conditions())
                .await
                .map_err(|error| table_error(scoped.table, error))?;
            if let Some(number) = found {
                numbers.insert(target.id, number);
            } else if has_put(scoped.batch) {
                missing.insert(target.id);
            }
        }
        // Creating a key waits for any transaction creating the same one. Byte
        // order across tables and checkpoint keeps those waits free of cycles.
        for name in missing {
            let number = create_key(&mut tx, name)
                .await
                .map_err(AtomicCheckpointError::Store)?;
            if unkeyed == Some(name) {
                claim.assign_key(number);
            }
            numbers.insert(name, number);
        }
        for (target, scoped) in targets.into_iter().zip(tables) {
            let Some(number) = numbers.get(target.id).copied() else {
                // Never written and nothing to put, so there is nothing to delete.
                continue;
            };
            mutate(&mut tx, target, number, scoped.batch)
                .await
                .map_err(|error| table_error(scoped.table, error))?;
        }
        let revision = claim.save(&mut tx).await?;
        durability::commit(tx)
            .await
            .map_err(AtomicCheckpointError::Store)?;
        Ok(revision)
    }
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
