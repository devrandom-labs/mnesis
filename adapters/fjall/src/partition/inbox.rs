//! Command metadata in the existing point-read keyspace. A stream receives one
//! stable numeric namespace on its first transfer. Receipt keys stay fixed size
//! even for a maximum-length stream ID. Retain namespaces and receipts forever.
//!
//! Receipt metadata and payload have separate keys in one transaction. This
//! lets the writer move an owned payload into Fjall and the reader reuse it.

use super::Partitions;
use crate::{FjallError, GlobalSeq};
use core::num::NonZeroU64;
use fjall::{Readable, SingleWriterWriteTx, Slice};
use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    CommandKey, CommandLookup, CommandOutcome, CommandReceipt, MAX_POLICY_BYTES, Policy,
    PolicyRevision, PolicyValue, RecordedCommand,
};
use mnesis_store::{Payload, SchemaVersion, StreamKey};

const LAST_SCOPE: &[u8] = b"command_scopes";

fn corrupt(stream: &StreamKey) -> FjallError {
    FjallError::CorruptMeta {
        stream_id: ErrorId::from_display(stream),
    }
}

pub struct Authority {
    pub(crate) scope: NonZeroU64,
    pub(crate) epoch: NonZeroU64,
}

fn authority_key(stream: &StreamKey) -> Result<Vec<u8>, FjallError> {
    crate::limits::validate_key(stream.as_bytes(), crate::MAX_STREAM_ID_LEN)?;
    Ok([b"A", stream.as_bytes()].concat())
}

fn command_key(tag: u8, scope: NonZeroU64, id: &[u8; 32]) -> [u8; 41] {
    let mut key = [0; 41];
    key[0] = tag;
    key[1..9].copy_from_slice(&scope.get().to_be_bytes());
    key[9..].copy_from_slice(id);
    key
}

fn nonzero(bytes: &[u8], stream: &StreamKey) -> Result<NonZeroU64, FjallError> {
    let word = bytes.try_into().map_err(|_| corrupt(stream))?;
    NonZeroU64::new(u64::from_be_bytes(word)).ok_or_else(|| corrupt(stream))
}

pub struct PolicyRow {
    revision: PolicyRevision,
    row: Slice,
}

impl PolicyRow {
    pub(crate) const fn revision(&self) -> PolicyRevision {
        self.revision
    }

    pub(crate) fn value(&self, stream: &StreamKey) -> Result<Policy, FjallError> {
        let value = PolicyValue::from_slice(&self.row[8..]).map_err(|_| corrupt(stream))?;
        Ok(Policy {
            revision: self.revision,
            value,
        })
    }
}

impl Partitions {
    pub(crate) fn policy(
        &self,
        tx: &impl Readable,
        stream: &StreamKey,
    ) -> Result<Option<PolicyRow>, FjallError> {
        crate::limits::validate_key(stream.as_bytes(), crate::MAX_STREAM_ID_LEN)?;
        tx.get(&self.global, [b"Q", stream.as_bytes()].concat())?
            .map(|row| {
                let (prefix, body) = row
                    .split_first_chunk::<8>()
                    .ok_or_else(|| corrupt(stream))?;
                if body.len() > MAX_POLICY_BYTES {
                    return Err(corrupt(stream));
                }
                let revision = PolicyRevision::new(nonzero(prefix, stream)?);
                Ok(PolicyRow { revision, row })
            })
            .transpose()
    }

    pub(crate) fn set_policy(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        stream: &StreamKey,
        revision: PolicyRevision,
        value: &PolicyValue,
    ) {
        // The caller already validated the same stream key during comparison.
        let key = [b"Q", stream.as_bytes()].concat();
        let row = [&revision.get().to_be_bytes()[..], value.as_slice()].concat();
        tx.insert(&self.global, key, row);
    }

    pub(crate) fn authority(
        &self,
        tx: &impl Readable,
        stream: &StreamKey,
    ) -> Result<Option<Authority>, FjallError> {
        tx.get(&self.global, authority_key(stream)?)?
            .map(|value| {
                let (scope, epoch) = value
                    .split_first_chunk::<8>()
                    .ok_or_else(|| corrupt(stream))?;
                Ok(Authority {
                    scope: nonzero(scope, stream)?,
                    epoch: nonzero(epoch, stream)?,
                })
            })
            .transpose()
    }

    pub(crate) fn set_authority(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        stream: &StreamKey,
        existing: Option<&Authority>,
        epoch: NonZeroU64,
    ) -> Result<(), FjallError> {
        let scope = if let Some(owner) = existing {
            owner.scope
        } else {
            let last = tx.get(&self.global, LAST_SCOPE)?;
            let next = match last {
                None => NonZeroU64::MIN,
                Some(value) => nonzero(&value, stream)?
                    .checked_add(1)
                    .ok_or(FjallError::CommandScopeExhausted)?,
            };
            tx.insert(&self.global, LAST_SCOPE, next.get().to_be_bytes());
            next
        };
        let mut row = [0; 16];
        row[..8].copy_from_slice(&scope.get().to_be_bytes());
        row[8..].copy_from_slice(&epoch.get().to_be_bytes());
        tx.insert(&self.global, authority_key(stream)?, row);
        Ok(())
    }

    pub(crate) fn recorded(
        &self,
        tx: &impl Readable,
        stream: &StreamKey,
        scope: NonZeroU64,
        key: CommandKey,
    ) -> Result<CommandLookup<GlobalSeq>, FjallError> {
        let Some(row) = tx.get(&self.global, command_key(b'R', scope, &key.id))? else {
            return Ok(CommandLookup::Missing);
        };
        let (fingerprint, fields) = row
            .split_first_chunk::<32>()
            .ok_or_else(|| corrupt(stream))?;
        let (schema_bytes, counters) = fields
            .split_first_chunk::<4>()
            .ok_or_else(|| corrupt(stream))?;
        let (version_bytes, last_bytes) = counters
            .split_first_chunk::<8>()
            .ok_or_else(|| corrupt(stream))?;
        let position_bytes = last_bytes.try_into().map_err(|_| corrupt(stream))?;
        let schema = SchemaVersion::from_u32(u32::from_be_bytes(*schema_bytes))
            .map_err(FjallError::CommandOutcome)?;
        let version = Version::new(u64::from_be_bytes(*version_bytes));
        let position = GlobalSeq::new(u64::from_be_bytes(position_bytes));
        if position.is_some() && version.is_none() {
            return Err(corrupt(stream));
        }
        if fingerprint != &key.fingerprint {
            return Ok(CommandLookup::FingerprintMismatch);
        }
        let payload = tx
            .get(&self.global, command_key(b'P', scope, &key.id))?
            .ok_or_else(|| corrupt(stream))?;
        Ok(CommandLookup::Recorded(RecordedCommand {
            outcome: CommandOutcome {
                schema,
                payload: Payload::from_bytes(payload.into()).map_err(FjallError::CommandOutcome)?,
            },
            receipt: CommandReceipt { version, position },
        }))
    }

    pub(crate) fn record(
        &self,
        tx: &mut SingleWriterWriteTx<'_>,
        scope: NonZeroU64,
        key: CommandKey,
        result: RecordedCommand<GlobalSeq>,
    ) {
        let RecordedCommand { outcome, receipt } = result;
        let mut header = [0; 52];
        header[..32].copy_from_slice(&key.fingerprint);
        header[32..36].copy_from_slice(&outcome.schema.get().to_be_bytes());
        header[36..44].copy_from_slice(&receipt.version.map_or(0, Version::as_u64).to_be_bytes());
        header[44..].copy_from_slice(&receipt.position.map_or(0, GlobalSeq::as_u64).to_be_bytes());
        tx.insert(&self.global, command_key(b'R', scope, &key.id), header);
        tx.insert(
            &self.global,
            command_key(b'P', scope, &key.id),
            Slice::from(outcome.payload.into_bytes()),
        );
    }
}
