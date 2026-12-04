//! Commit a guarded append and its optional result in one Fjall writer.

use crate::plan;
use crate::store::{Storage, append_plan_err};
use crate::{FjallError, FjallStore, GlobalSeq};
use core::num::NonZeroU64;
use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandReceipt,
    CommandWrite, RecordedCommand, Recording,
};
use mnesis_store::{AppendError, PendingBatch, StreamKey};
use std::sync::Arc;

impl Storage {
    fn transfer(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, FjallError> {
        let mut tx = self.write_tx();
        let current = self.partitions.authority(&tx, stream)?;
        let change = AuthorityChange::compare(current.as_ref().map(|owner| owner.epoch), expected);
        if let AuthorityChange::Advanced(epoch) = change {
            self.partitions
                .set_authority(&mut tx, stream, current.as_ref(), epoch)?;
            tx.commit()?;
        } else {
            drop(tx);
        }
        Ok(change)
    }

    fn lookup(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<GlobalSeq>, FjallError> {
        let snapshot = self.db.read_tx();
        self.partitions.authority(&snapshot, stream)?.map_or_else(
            || Ok(CommandLookup::Missing),
            |owner| {
                self.partitions
                    .recorded(&snapshot, stream, owner.scope, key)
            },
        )
    }

    #[allow(
        clippy::significant_drop_tightening,
        reason = "commit consumes the writer; the writer must cover ownership, events and receipt"
    )]
    fn commit(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<GlobalSeq>, AppendError<FjallError>> {
        let mut tx = self.write_tx();
        let Some(owner) = self
            .partitions
            .authority(&tx, stream)
            .map_err(AppendError::Store)?
        else {
            return Ok(CommandCommit::StaleAuthority { current: None });
        };
        if let Recording::Record { key, .. } = &write.recording {
            match self
                .partitions
                .recorded(&tx, stream, owner.scope, *key)
                .map_err(AppendError::Store)?
            {
                CommandLookup::Recorded(record) => return Ok(CommandCommit::Replayed(record)),
                CommandLookup::FingerprintMismatch => {
                    return Ok(CommandCommit::FingerprintMismatch);
                }
                CommandLookup::Missing => {}
            }
        }
        if owner.epoch != write.epoch {
            return Ok(CommandCommit::StaleAuthority {
                current: Some(owner.epoch),
            });
        }

        let receipt = if let Some(batch) = write.events {
            let prepared = plan::prepare_run(batch).map_err(|e| append_plan_err(stream, &e))?;
            let position = self.stage_append(&mut tx, stream, write.expected, prepared)?;
            CommandReceipt {
                version: Some(batch.last().version()),
                position: Some(position),
            }
        } else {
            let version = Version::new(
                self.partitions
                    .read_version(&tx, stream)
                    .map_err(AppendError::Store)?,
            );
            if version != write.expected {
                return Err(AppendError::Conflict {
                    stream_id: ErrorId::from_display(stream),
                    expected: write.expected,
                    actual: version,
                });
            }
            CommandReceipt {
                version,
                position: None,
            }
        };

        if let Recording::Record { key, outcome } = write.recording {
            self.partitions.record(
                &mut tx,
                owner.scope,
                key,
                RecordedCommand { outcome, receipt },
            );
        }
        tx.commit()
            .map_err(|error| AppendError::Store(FjallError::Io(error)))?;
        if receipt.position.is_some() {
            self.notifiers.wake(stream.as_bytes());
        }
        Ok(CommandCommit::Committed(receipt))
    }
}

impl CommandInbox for FjallStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, FjallError> {
        let slot = self.executor.reserve().await?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        slot.submit(move || storage.transfer(&owned_stream, expected))
            .await?
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<GlobalSeq>, FjallError> {
        let slot = self.executor.reserve().await?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        slot.submit(move || storage.lookup(&owned_stream, key))
            .await?
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<GlobalSeq>, AppendError<FjallError>> {
        let slot = self.executor.reserve().await.map_err(AppendError::Store)?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        // Only admitted operations copy borrowed envelopes for the blocking worker.
        let CommandWrite {
            epoch,
            expected,
            events,
            recording,
        } = write;
        let owned_events = events.into_iter().flatten().cloned().collect::<Vec<_>>();
        slot.submit(move || {
            storage.commit(
                &owned_stream,
                CommandWrite {
                    epoch,
                    expected,
                    events: PendingBatch::new(&owned_events),
                    recording,
                },
            )
        })
        .await
        .map_err(AppendError::Store)?
    }
}
