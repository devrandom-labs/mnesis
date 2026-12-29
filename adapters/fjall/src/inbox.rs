//! Commit a guarded append and its optional result in one Fjall writer.

use crate::partition::PolicyRow;
use crate::plan;
use crate::store::{Storage, append_plan_err};
use crate::{FjallError, FjallStore, GlobalSeq};
use core::num::NonZeroU64;
use fjall::{Readable, SingleWriterWriteTx};
use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandReceipt,
    CommandWrite, GuardedCommit, GuardedWrite, InboxError, Policy, PolicyChange, PolicyInbox,
    PolicyRead, PolicyRevision, PolicyValue, RecordedCommand, Recording,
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

    fn commit(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<GlobalSeq>, AppendError<FjallError>> {
        let tx = self.write_tx();
        let Some(owner) = self
            .partitions
            .authority(&tx, stream)
            .map_err(AppendError::from_store)?
        else {
            return Ok(CommandCommit::StaleAuthority { current: None });
        };
        if let Recording::Record { key, .. } = &write.recording {
            match self
                .partitions
                .recorded(&tx, stream, owner.scope, *key)
                .map_err(AppendError::from_store)?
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

        self.stage_command(tx, stream, (owner.scope, None), write)
            .map(CommandCommit::Committed)
    }

    fn stage_command(
        &self,
        mut tx: SingleWriterWriteTx<'_>,
        stream: &StreamKey,
        (scope, known_head): (NonZeroU64, Option<u64>),
        write: CommandWrite<'_>,
    ) -> Result<CommandReceipt<GlobalSeq>, AppendError<FjallError>> {
        let receipt = if let Some(batch) = write.events {
            let prepared = plan::prepare_run(batch).map_err(|e| append_plan_err(stream, &e))?;
            let position = match known_head {
                Some(head) => {
                    self.stage_append_at(&mut tx, stream, (head, write.expected), prepared)
                }
                None => self.stage_append(&mut tx, stream, write.expected, prepared),
            }?;
            CommandReceipt {
                version: Some(batch.last().version()),
                position: Some(position),
            }
        } else {
            let head = match known_head {
                Some(head) => head,
                None => self
                    .partitions
                    .read_version(&tx, stream)
                    .map_err(AppendError::from_store)?,
            };
            let version = Version::new(head);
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
            self.partitions
                .record(&mut tx, scope, key, RecordedCommand { outcome, receipt });
        }
        tx.commit()
            .map_err(|error| AppendError::from_store(FjallError::Io(error)))?;
        if receipt.position.is_some() {
            self.notifiers.wake(stream.as_bytes());
        }
        Ok(receipt)
    }

    fn observe(
        &self,
        tx: &impl Readable,
        stream: &StreamKey,
        key: Option<CommandKey>,
        policy: Option<Policy>,
    ) -> Result<PolicyRead<GlobalSeq>, FjallError> {
        let authority = self.partitions.authority(tx, stream)?;
        let head = self.partitions.guarded_head(tx, stream)?;
        let command = key
            .map(|command| {
                authority.as_ref().map_or_else(
                    || Ok(CommandLookup::Missing),
                    |owner| self.partitions.recorded(tx, stream, owner.scope, command),
                )
            })
            .transpose()?;
        Ok(PolicyRead {
            epoch: authority.map(|owner| owner.epoch),
            head,
            policy,
            command,
        })
    }

    fn replace_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: &PolicyValue,
    ) -> Result<PolicyChange, FjallError> {
        let mut tx = self.write_tx();
        let current = self
            .partitions
            .policy(&tx, stream)?
            .map(|row| row.revision());
        let change = PolicyChange::compare(current, expected);
        if let PolicyChange::Applied(revision) = change {
            self.partitions.set_policy(&mut tx, stream, revision, value);
            tx.commit()?;
        } else {
            drop(tx);
        }
        Ok(change)
    }

    fn guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<GlobalSeq>, AppendError<FjallError>> {
        let tx = self.write_tx();
        let policy = self
            .partitions
            .policy(&tx, stream)
            .map_err(AppendError::from_store)?;
        if policy.as_ref().map(PolicyRow::revision) != expected_policy {
            let value = policy
                .map(|row| row.value(stream))
                .transpose()
                .map_err(AppendError::from_store)?;
            return self
                .observe(&tx, stream, Some(write.key), value)
                .map(GuardedCommit::StalePolicy)
                .map_err(AppendError::from_store);
        }
        let authority = self
            .partitions
            .authority(&tx, stream)
            .map_err(AppendError::from_store)?;
        let Some(owner) = authority
            .as_ref()
            .filter(|owner| owner.epoch == write.epoch)
        else {
            let current = authority.map(|owner| owner.epoch);
            return Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority {
                current,
            }));
        };
        let actual = self
            .partitions
            .guarded_head(&tx, stream)
            .map_err(AppendError::from_store)?;
        if actual < write.expected {
            return Ok(GuardedCommit::HeadRegressed { actual });
        }
        let result = match self
            .partitions
            .recorded(&tx, stream, owner.scope, write.key)
            .map_err(AppendError::from_store)?
        {
            CommandLookup::Recorded(record) => CommandCommit::Replayed(record),
            CommandLookup::FingerprintMismatch => CommandCommit::FingerprintMismatch,
            CommandLookup::Missing => {
                if actual != write.expected {
                    return Err(AppendError::Conflict {
                        stream_id: ErrorId::from_display(stream),
                        expected: write.expected,
                        actual,
                    });
                }
                let recording = write
                    .record
                    .map_or(Recording::Omit, |outcome| Recording::Record {
                        key: write.key,
                        outcome,
                    });
                CommandCommit::Committed(self.stage_command(
                    tx,
                    stream,
                    (owner.scope, Some(actual.map_or(0, Version::as_u64))),
                    CommandWrite {
                        epoch: write.epoch,
                        expected: write.expected,
                        events: write.events,
                        recording,
                    },
                )?)
            }
        };
        Ok(GuardedCommit::Checked(result))
    }
}

impl PolicyInbox for FjallStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<GlobalSeq>, InboxError<FjallError>> {
        let slot = self
            .executor
            .reserve()
            .await
            .map_err(InboxError::from_store)?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        slot.submit(move || {
            let snapshot = storage.db.read_tx();
            let policy = storage
                .partitions
                .policy(&snapshot, &owned_stream)?
                .map(|row| row.value(&owned_stream))
                .transpose()?;
            let observed = storage.observe(&snapshot, &owned_stream, key, policy);
            drop(snapshot);
            observed
        })
        .await
        .flatten()
        .map_err(InboxError::from_store)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<FjallError>> {
        let slot = self
            .executor
            .reserve()
            .await
            .map_err(InboxError::from_store)?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        slot.submit(move || storage.replace_policy(&owned_stream, expected, &value))
            .await
            .flatten()
            .map_err(InboxError::from_store)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<GlobalSeq>, AppendError<FjallError>> {
        let slot = self
            .executor
            .reserve()
            .await
            .map_err(AppendError::from_store)?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        let GuardedWrite {
            key,
            epoch,
            expected,
            events,
            record,
        } = write;
        let owned_events = events.into_iter().flatten().cloned().collect::<Vec<_>>();
        slot.submit(move || {
            storage.guarded(
                &owned_stream,
                expected_policy,
                GuardedWrite {
                    key,
                    epoch,
                    expected,
                    events: PendingBatch::new(&owned_events),
                    record,
                },
            )
        })
        .await
        .map_err(AppendError::from_store)?
    }
}

impl CommandInbox for FjallStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<FjallError>> {
        let slot = self
            .executor
            .reserve()
            .await
            .map_err(InboxError::from_store)?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        slot.submit(move || storage.transfer(&owned_stream, expected))
            .await
            .flatten()
            .map_err(InboxError::from_store)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<GlobalSeq>, InboxError<FjallError>> {
        let slot = self
            .executor
            .reserve()
            .await
            .map_err(InboxError::from_store)?;
        let storage = Arc::clone(&self.storage);
        let owned_stream = stream.clone();
        slot.submit(move || storage.lookup(&owned_stream, key))
            .await
            .flatten()
            .map_err(InboxError::from_store)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<GlobalSeq>, AppendError<FjallError>> {
        let slot = self
            .executor
            .reserve()
            .await
            .map_err(AppendError::from_store)?;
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
        .map_err(AppendError::from_store)?
    }
}
