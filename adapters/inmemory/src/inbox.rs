use core::num::NonZeroU64;
use std::collections::HashMap;

use mnesis::ErrorId;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandReceipt,
    CommandWrite, GuardedCommit, GuardedWrite, InboxError, Policy, PolicyChange, PolicyInbox,
    PolicyRead, PolicyRevision, PolicyValue, RecordedCommand, Recording,
};
use mnesis_store::{AppendError, StreamKey};

use crate::{InMemoryAllPos, InMemoryStore, InMemoryStoreError, Inner};

struct CommandRecord {
    fingerprint: [u8; 32],
    command: RecordedCommand<InMemoryAllPos>,
}

#[derive(Default)]
pub struct Inbox {
    epochs: HashMap<StreamKey, NonZeroU64>,
    records: HashMap<StreamKey, HashMap<[u8; 32], CommandRecord>>,
    policies: HashMap<StreamKey, Policy>,
}

impl Inbox {
    fn lookup(&self, stream: &StreamKey, key: CommandKey) -> CommandLookup<InMemoryAllPos> {
        match self
            .records
            .get(stream)
            .and_then(|records| records.get(&key.id))
        {
            None => CommandLookup::Missing,
            Some(record) if record.fingerprint == key.fingerprint => {
                CommandLookup::Recorded(record.command.clone())
            }
            Some(_) => CommandLookup::FingerprintMismatch,
        }
    }
}

impl Inner {
    fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<InMemoryAllPos>, InMemoryStoreError> {
        Ok(PolicyRead {
            epoch: self.inbox.epochs.get(stream).copied(),
            head: self.stream_version(stream)?,
            policy: self.inbox.policies.get(stream).cloned(),
            command: key.map(|command| self.inbox.lookup(stream, command)),
        })
    }

    fn commit_command(
        &mut self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        if let Recording::Record { key, .. } = &write.recording {
            match self.inbox.lookup(stream, *key) {
                CommandLookup::Recorded(record) => return Ok(CommandCommit::Replayed(record)),
                CommandLookup::FingerprintMismatch => {
                    return Ok(CommandCommit::FingerprintMismatch);
                }
                CommandLookup::Missing => {}
            }
        }

        let current = self.inbox.epochs.get(stream).copied();
        if current != Some(write.epoch) {
            return Ok(CommandCommit::StaleAuthority { current });
        }

        self.stage_command(stream, write)
            .map(CommandCommit::Committed)
    }

    fn stage_command(
        &mut self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandReceipt<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        let receipt = if let Some(events) = write.events {
            CommandReceipt {
                position: Some(self.append(stream, write.expected, events)?),
                version: Some(events.last().version()),
            }
        } else {
            let actual = self
                .stream_version(stream)
                .map_err(AppendError::from_store)?;
            if actual != write.expected {
                return Err(AppendError::Conflict {
                    stream_id: ErrorId::from_display(stream),
                    expected: write.expected,
                    actual,
                });
            }
            CommandReceipt {
                version: actual,
                position: None,
            }
        };

        if let Recording::Record { key, outcome } = write.recording {
            self.inbox
                .records
                .entry(stream.clone())
                .or_default()
                .insert(
                    key.id,
                    CommandRecord {
                        fingerprint: key.fingerprint,
                        command: RecordedCommand { outcome, receipt },
                    },
                );
        }
        Ok(receipt)
    }

    fn commit_guarded(
        &mut self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        let revision = self
            .inbox
            .policies
            .get(stream)
            .map(|policy| policy.revision);
        if revision != expected_policy {
            return self
                .read_policy(stream, Some(write.key))
                .map(GuardedCommit::StalePolicy)
                .map_err(AppendError::from_store);
        }
        let current = self.inbox.epochs.get(stream).copied();
        if current != Some(write.epoch) {
            return Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority {
                current,
            }));
        }
        let actual = self
            .stream_version(stream)
            .map_err(AppendError::from_store)?;
        if actual < write.expected {
            return Ok(GuardedCommit::HeadRegressed { actual });
        }
        let result = match self.inbox.lookup(stream, write.key) {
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
                    stream,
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

impl InMemoryStore {
    fn wake_command(&self, stream: &StreamKey, result: &CommandCommit<InMemoryAllPos>) {
        if matches!(result, CommandCommit::Committed(receipt) if receipt.position.is_some()) {
            self.notifiers.wake(stream.as_ref());
        }
    }
}

impl CommandInbox for InMemoryStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<InMemoryStoreError>> {
        let mut guard = self.inner.lock().await;
        let change = AuthorityChange::compare(guard.inbox.epochs.get(stream).copied(), expected);
        if let AuthorityChange::Advanced(epoch) = change {
            guard.inbox.epochs.insert(stream.clone(), epoch);
        }
        drop(guard);
        Ok(change)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
        Ok(self.inner.lock().await.inbox.lookup(stream, key))
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        let result = self.inner.lock().await.commit_command(stream, write)?;
        self.wake_command(stream, &result);
        Ok(result)
    }
}

impl PolicyInbox for InMemoryStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
        let read = self.inner.lock().await.read_policy(stream, key);
        read.map_err(InboxError::from_store)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<InMemoryStoreError>> {
        let mut guard = self.inner.lock().await;
        let current = guard
            .inbox
            .policies
            .get(stream)
            .map(|policy| policy.revision);
        let change = PolicyChange::compare(current, expected);
        if let PolicyChange::Applied(revision) = change {
            guard
                .inbox
                .policies
                .insert(stream.clone(), Policy { revision, value });
        }
        drop(guard);
        Ok(change)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        let result = self
            .inner
            .lock()
            .await
            .commit_guarded(stream, expected_policy, write)?;
        if let GuardedCommit::Checked(commit) = &result {
            self.wake_command(stream, commit);
        }
        Ok(result)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "tests")]
mod tests {
    use super::*;
    use bytes::Bytes;
    use futures::{FutureExt, StreamExt};
    use mnesis::Version;
    use mnesis_store::envelope::pending_envelope;
    use mnesis_store::inbox::CommandOutcome;
    use mnesis_store::wake::{WakeRegistration, WakeSource};
    use mnesis_store::{Payload, PendingBatch, RawEventStore, SchemaVersion};

    #[tokio::test]
    async fn overflow_during_staging_publishes_no_events_record_or_wake() {
        let store = InMemoryStore::new();
        let stream = StreamKey::from_slice(b"overflow");
        let registration = store.register(Some(stream.as_ref())).unwrap();
        let first = InMemoryAllPos::new(u64::MAX - 1).unwrap();
        store.inner.lock().await.next_global_seq = first;
        let authority = store.transfer_authority(&stream, None).await.unwrap();
        assert_eq!(authority, AuthorityChange::Advanced(NonZeroU64::MIN));
        let key = CommandKey {
            id: [1; 32],
            fingerprint: [2; 32],
        };
        let recording = Recording::Record {
            key,
            outcome: CommandOutcome {
                schema: SchemaVersion::INITIAL,
                payload: Payload::from_bytes(Bytes::from_static(b"ok")).unwrap(),
            },
        };
        let pending = [Version::INITIAL, Version::new(2).unwrap()].map(|version| {
            pending_envelope(version)
                .event_type("E")
                .payload(Bytes::new())
                .build()
                .unwrap()
        });
        let write = |events| CommandWrite {
            epoch: NonZeroU64::MIN,
            expected: None,
            events: Some(events),
            recording: recording.clone(),
        };
        let failed_wake = registration.arm();
        let result = store
            .commit_command(&stream, write(PendingBatch::new(&pending).unwrap()))
            .await;
        assert!(matches!(
            result,
            Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow))
        ));
        assert!(failed_wake.now_or_never().is_none());
        assert!(matches!(
            store.lookup_command(&stream, key).await.unwrap(),
            CommandLookup::Missing
        ));
        assert!(store.read_all(None).await.unwrap().next().await.is_none());

        // A partial stream append would reject this expected empty head. A
        // partial counter advance would change the returned position or fail.
        let success_wake = registration.arm();
        let retry = store
            .commit_command(&stream, write(PendingBatch::of(&pending[0])))
            .await
            .unwrap();
        assert!(matches!(retry, CommandCommit::Committed(CommandReceipt {
            version: Some(Version::INITIAL), position: Some(position)
        }) if position == first));
        assert_eq!(success_wake.now_or_never(), Some(()));
    }
}
