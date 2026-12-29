//! A projection checkpoint and its tables, committed in one transaction.

use std::num::NonZeroU64;

use mnesis::Id;
use mnesis_store::StreamKey;
use mnesis_store::checkpoint::{CheckpointMode, CheckpointRejection, CheckpointWrite};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, ScopedTableBatch, TableRange,
};

use crate::{PgAllPos, PostgresError, PostgresStore, durability};

use super::super::checkpoint::{Claim, WriteError};
use super::super::read_key;
use super::{BatchesError, Numbers, delete_range, distinct, locks, server_clock};

type AtomicError = AtomicCheckpointError<PostgresError>;

fn atomic(source: PostgresError) -> AtomicError {
    BatchesError::from_store(source).into()
}

impl From<WriteError> for AtomicError {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Store(source) => atomic(source),
            WriteError::Rejected(rejection) => Self::CheckpointRejected(rejection),
        }
    }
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
            .map_err(atomic)?;
        if checkpoint.mode == CheckpointMode::Advance && !tables_to_clear.is_empty() {
            return Err(CheckpointRejection::InvalidRebuild.into());
        }
        let cleared = distinct(tables_to_clear.iter().copied())?;
        let targets = self.check_batches(tables)?;

        let locks = locks(&cleared, &targets, tables);
        let (mut tx, _before_claim) = self.begin_locked(locks).await.map_err(atomic)?;
        let mut claim = Claim::acquire(&mut tx, checkpoint_id, checkpoint, self.history()).await?;
        for target in cleared {
            let found = read_key(&mut tx, target.id).await.map_err(atomic)?;
            if let Some(number) = found {
                delete_range(&mut tx, number, &TableRange::all())
                    .await
                    .map_err(atomic)?;
            }
        }
        // The claim can wait for the checkpoint row long after the table locks
        // were taken, so only a reading from here on is the commit's time.
        let store_now = server_clock(&mut tx).await.map_err(atomic)?;
        let mut numbers = Numbers::resolve(&mut tx, store_now, &targets, tables).await?;
        let unkeyed = claim.missing_key();
        numbers.missing.extend(unkeyed);
        numbers.create_missing(&mut tx).await.map_err(atomic)?;
        if let Some(number) = unkeyed.and_then(|name| numbers.known.get(name)) {
            claim.assign_key(*number);
        }
        numbers.mutate(&mut tx, store_now, &targets, tables).await?;
        let revision = claim.save(&mut tx).await?;
        durability::commit(tx).await.map_err(atomic)?;
        Ok(revision)
    }
}
