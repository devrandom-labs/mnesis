use std::num::NonZeroU64;

use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    CommandCommit, CommandKey, CommandLookup, CommandWrite, GuardedCommit, GuardedWrite,
    InboxError, MAX_POLICY_BYTES, Policy, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue, Recording,
};
use mnesis_store::{AppendError, StreamKey};
use sqlx::{PgConnection, Row};

use crate::{Limits, PgAllPos, PostgresError, PostgresStore, durability};

use super::super::create_key;
use super::{
    authority, corrupt, corrupt_value, head_version, lookup, read_head, transaction, validate_bytes,
};

struct Metadata {
    number: i64,
    revision: PolicyRevision,
    length: usize,
}

impl Metadata {
    fn decode(row: &sqlx::postgres::PgRow, stream: &StreamKey) -> Result<Self, PostgresError> {
        let label = ErrorId::from_display(stream);
        let stored: i32 = row.try_get("length").map_err(PostgresError::Sqlx)?;
        let length = usize::try_from(stored).map_err(|e| corrupt_value(label, &e))?;
        if length > MAX_POLICY_BYTES {
            return Err(corrupt(label, "policy exceeds the storage cap"));
        }
        let revision = row
            .try_get::<&str, _>("revision")
            .map_err(PostgresError::Sqlx)?
            .parse::<NonZeroU64>()
            .map_err(|e| corrupt_value(label, &e))?;
        Ok(Self {
            number: row.try_get("stream").map_err(PostgresError::Sqlx)?,
            revision: PolicyRevision::new(revision),
            length,
        })
    }
}

async fn policy_row(
    conn: &mut PgConnection,
    stream: &StreamKey,
    limit: Option<i64>,
) -> Result<Option<sqlx::postgres::PgRow>, PostgresError> {
    let cap = i32::try_from(MAX_POLICY_BYTES).map_err(|source| PostgresError::SizeOverflow {
        source: Some(source),
    })?;
    sqlx::query(
        "SELECT p.stream, p.revision::pg_catalog.text AS revision, pg_catalog.octet_length(p.value) AS length, \
         CASE WHEN pg_catalog.octet_length(p.value) OPERATOR(pg_catalog.<=) $3 \
           AND (pg_catalog.octet_length(p.value)::pg_catalog.int8 \
                OPERATOR(pg_catalog.+) pg_catalog.octet_length(k.value) \
                OPERATOR(pg_catalog.+) 32) OPERATOR(pg_catalog.<=) $2 THEN p.value END AS value \
         FROM mnesis.inbox_policies p JOIN mnesis.keys k ON k.number OPERATOR(pg_catalog.=) p.stream \
         WHERE k.value OPERATOR(pg_catalog.=) $1",
    )
    .bind(stream.as_bytes())
    .bind(limit)
    .bind(cap)
    .fetch_optional(conn)
    .await
    .map_err(PostgresError::Sqlx)
}

async fn metadata(
    conn: &mut PgConnection,
    stream: &StreamKey,
) -> Result<Option<Metadata>, PostgresError> {
    policy_row(conn, stream, None)
        .await?
        .map(|row| Metadata::decode(&row, stream))
        .transpose()
}

async fn read_value(
    conn: &mut PgConnection,
    stream: &StreamKey,
    limits: Limits,
) -> Result<Option<Policy>, PostgresError> {
    policy_row(conn, stream, Some(i64::from(limits.bytes.get())))
        .await?
        .map(|row| {
            let metadata = Metadata::decode(&row, stream)?;
            validate_bytes(&[stream.as_bytes().len(), metadata.length], limits)?;
            let body: Option<&[u8]> = row.try_get("value").map_err(PostgresError::Sqlx)?;
            let label = ErrorId::from_display(stream);
            let raw = body.ok_or_else(|| corrupt(label, "policy value missing"))?;
            let value = PolicyValue::from_slice(raw).map_err(|e| corrupt_value(label, &e))?;
            Ok(Policy {
                revision: metadata.revision,
                value,
            })
        })
        .transpose()
}

async fn replace(
    conn: &mut PgConnection,
    (number, stream): (i64, &StreamKey),
    current: Option<PolicyRevision>,
    revision: PolicyRevision,
    value: &PolicyValue,
) -> Result<(), PostgresError> {
    let next = revision.get().to_string();
    let written: bool = if let Some(previous) = current {
        sqlx::query_scalar(
            "UPDATE mnesis.inbox_policies SET revision=$2::pg_catalog.text::pg_catalog.numeric, value=$3 \
             WHERE stream OPERATOR(pg_catalog.=) $1 \
               AND revision OPERATOR(pg_catalog.=) $4::pg_catalog.text::pg_catalog.numeric \
             RETURNING stream OPERATOR(pg_catalog.=) $1 \
               AND revision OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.numeric \
               AND value OPERATOR(pg_catalog.=) $3 \
               AND EXISTS (SELECT FROM mnesis.keys k WHERE k.number OPERATOR(pg_catalog.=) $1 \
                           AND k.value OPERATOR(pg_catalog.=) $5)",
        )
        .bind(number)
        .bind(next)
        .bind(value.as_slice())
        .bind(previous.get().to_string())
        .bind(stream.as_bytes())
        .fetch_one(conn).await
    } else {
        sqlx::query_scalar(
            "INSERT INTO mnesis.inbox_policies (stream,revision,value) \
             VALUES ($1,$2::pg_catalog.text::pg_catalog.numeric,$3) \
             RETURNING stream OPERATOR(pg_catalog.=) $1 \
               AND revision OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.numeric \
               AND value OPERATOR(pg_catalog.=) $3 \
               AND EXISTS (SELECT FROM mnesis.keys k WHERE k.number OPERATOR(pg_catalog.=) $1 \
                           AND k.value OPERATOR(pg_catalog.=) $4)",
        )
        .bind(number)
        .bind(next)
        .bind(value.as_slice())
        .bind(stream.as_bytes())
        .fetch_one(conn).await
    }
    .map_err(PostgresError::Sqlx)?;
    if !written {
        return Err(PostgresError::Schema {
            reason: ErrorId::from_display(&"policy write returned different data"),
        });
    }
    Ok(())
}

impl PostgresStore {
    async fn observe_policy(
        &self,
        conn: &mut PgConnection,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<PgAllPos>, PostgresError> {
        let policy = read_value(conn, stream, self.inner.limits).await?;
        let epoch = authority(conn, stream).await?.map(|owner| owner.epoch);
        let stored = read_head(conn, stream).await?;
        let head = head_version(stored.as_ref(), stream)?;
        let command = match key {
            Some(command) => {
                Some(lookup(conn, stream, command, self.inner.limits, self.history()).await?)
            }
            None => None,
        };
        Ok(PolicyRead {
            epoch,
            head,
            policy,
            command,
        })
    }

    async fn policy_view(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<PgAllPos>, PostgresError> {
        validate_bytes(&[stream.as_bytes().len()], self.inner.limits)?;
        let mut view = self
            .pool()
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(PostgresError::Sqlx)?;
        let observed = self.observe_policy(&mut view, stream, key).await?;
        view.rollback().await.map_err(PostgresError::Sqlx)?;
        Ok(observed)
    }

    async fn replace_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, PostgresError> {
        validate_bytes(&[stream.as_bytes().len()], self.inner.limits)?;
        let mut tx = transaction(self, stream).await?;
        let prior = metadata(&mut tx, stream).await?;
        let current = prior.as_ref().map(|row| row.revision);
        let change = PolicyChange::compare(current, expected);
        if let PolicyChange::Applied(revision) = change {
            validate_bytes(
                &[stream.as_bytes().len(), value.as_slice().len()],
                self.inner.limits,
            )?;
            let number = match prior {
                Some(row) => row.number,
                None => create_key(&mut tx, stream).await?,
            };
            replace(&mut tx, (number, stream), current, revision, &value).await?;
            durability::commit(tx).await?;
        }
        Ok(change)
    }
}

impl PolicyInbox for PostgresStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<PgAllPos>, InboxError<PostgresError>> {
        self.policy_view(stream, key)
            .await
            .map_err(InboxError::from_store)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<PostgresError>> {
        self.replace_policy(stream, expected, value)
            .await
            .map_err(InboxError::from_store)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<PgAllPos>, AppendError<PostgresError>> {
        validate_bytes(&[stream.as_bytes().len()], self.inner.limits)
            .map_err(AppendError::from_store)?;
        let mut tx = transaction(self, stream)
            .await
            .map_err(AppendError::from_store)?;
        let revision = metadata(&mut tx, stream)
            .await
            .map_err(AppendError::from_store)?
            .map(|row| row.revision);
        if revision != expected_policy {
            return self
                .observe_policy(&mut tx, stream, Some(write.key))
                .await
                .map(GuardedCommit::StalePolicy)
                .map_err(AppendError::from_store);
        }
        let installed = authority(&mut tx, stream)
            .await
            .map_err(AppendError::from_store)?;
        let Some(owner) = installed.filter(|owner| owner.epoch == write.epoch) else {
            let current = installed.map(|owner| owner.epoch);
            return Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority {
                current,
            }));
        };
        let head = read_head(&mut tx, stream)
            .await
            .map_err(AppendError::from_store)?;
        let actual = head_version(head.as_ref(), stream).map_err(AppendError::from_store)?;
        if actual < write.expected {
            return Ok(GuardedCommit::HeadRegressed { actual });
        }
        let result = match lookup(
            &mut tx,
            stream,
            write.key,
            self.inner.limits,
            self.history(),
        )
        .await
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
                let receipt = self
                    .stage_command(
                        tx,
                        stream,
                        (owner, Some(actual.map_or(0, Version::as_u64))),
                        CommandWrite {
                            epoch: write.epoch,
                            expected: write.expected,
                            events: write.events,
                            recording,
                        },
                    )
                    .await?;
                CommandCommit::Committed(receipt)
            }
        };
        Ok(GuardedCommit::Checked(result))
    }
}
