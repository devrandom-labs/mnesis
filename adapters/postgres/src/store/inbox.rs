//! Guard ownership, optional outcome and events in one durable transaction.

use std::num::{NonZeroU32, NonZeroU64};

use bytes::Bytes;
use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, RecordedCommand, Recording,
};
use mnesis_store::{AppendError, Payload, SchemaVersion, StreamKey};
use sqlx::{PgConnection, Postgres, Transaction};

use crate::{History, Limits, PgAllPos, PostgresError, PostgresStore, durability};

use super::{
    append_error, corrupt, corrupt_value, create_key, head_version, insert_run,
    postgres_validation_err, read_head, validate_bytes, validate_sizes,
};

enum Access {
    Append,
    Command,
}

impl Access {
    async fn lock(self, conn: &mut PgConnection, stream: &StreamKey) -> Result<(), PostgresError> {
        // An advisory lock allocates no xid. A successor must observe its
        // predecessor before the first operation that can assign its $all xid.
        // Hash collisions serialize unrelated streams but never alias their data.
        sqlx::query(
            "SELECT CASE WHEN $2 THEN pg_catalog.pg_advisory_xact_lock_shared(k) \
             ELSE pg_catalog.pg_advisory_xact_lock(k) END \
             FROM (SELECT pg_catalog.hash_record_extended(ROW($1::bytea), 358) AS k) AS stream",
        )
        .bind(stream.as_bytes())
        .bind(matches!(self, Self::Append))
        .execute(conn)
        .await
        .map_err(PostgresError::Sqlx)?;
        Ok(())
    }
}

/// Ordinary appends still race against other ordinary appends at the unique
/// version constraint. The shared lock orders them against eventless commands.
pub(super) async fn share(
    conn: &mut PgConnection,
    stream: &StreamKey,
) -> Result<(), PostgresError> {
    Access::Append.lock(conn, stream).await
}

async fn transaction(
    store: &PostgresStore,
    stream: &StreamKey,
) -> Result<Transaction<'static, Postgres>, PostgresError> {
    // The statement after waiting for the lock needs a fresh committed view.
    let mut tx = store
        .pool()
        .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
        .await
        .map_err(PostgresError::Sqlx)?;
    Access::Command.lock(&mut tx, stream).await?;
    Ok(tx)
}

async fn authority(
    conn: &mut PgConnection,
    stream: &StreamKey,
) -> Result<Option<NonZeroU64>, PostgresError> {
    let current: Option<String> = sqlx::query_scalar(
        "SELECT a.epoch::text FROM mnesis.authorities a JOIN mnesis.keys k ON k.number=a.stream \
         WHERE k.value OPERATOR(pg_catalog.=) $1",
    )
    .bind(stream.as_bytes())
    .fetch_optional(conn)
    .await
    .map_err(PostgresError::Sqlx)?;
    current
        .map(|raw| {
            raw.parse()
                .map_err(|e| corrupt_value(ErrorId::from_display(stream), &e))
        })
        .transpose()
}

#[derive(sqlx::FromRow)]
struct Record {
    matches: bool,
    schema_version: i64,
    bytes: i64,
    payload: Option<Vec<u8>>,
    version: Option<String>,
    txid: Option<String>,
    global_seq: Option<i64>,
    history: Option<[u8; 16]>,
}

impl Record {
    fn lookup(
        self,
        stream: &StreamKey,
        limit: i64,
        history: History,
    ) -> Result<CommandLookup<PgAllPos>, PostgresError> {
        if !self.matches {
            return Ok(CommandLookup::FingerprintMismatch);
        }
        if self.bytes > limit {
            return Err(PostgresError::RowLimit {
                actual: self.bytes,
                limit,
            });
        }
        let label = ErrorId::from_display(stream);
        let version = self
            .version
            .map(|v| {
                let number = v.parse::<u64>().map_err(|e| corrupt_value(label, &e))?;
                Version::new(number).ok_or_else(|| corrupt(label, "zero command receipt version"))
            })
            .transpose()?;
        let position = match (self.txid, self.global_seq, self.history) {
            (Some(t), Some(s), Some(h)) if s > 0 && version.is_some() => {
                history.check(History::new(h))?;
                Some(PgAllPos::new(
                    history,
                    t.parse().map_err(|e| corrupt_value(label, &e))?,
                    u64::try_from(s).map_err(|e| corrupt_value(label, &e))?,
                ))
            }
            (None, None, None) => None,
            _ => return Err(corrupt(label, "invalid persisted command position")),
        };
        let schema = u32::try_from(self.schema_version)
            .ok()
            .and_then(NonZeroU32::new)
            .map(SchemaVersion::new)
            .ok_or_else(|| corrupt(label, "invalid command outcome schema"))?;
        let body = self
            .payload
            .ok_or_else(|| corrupt(label, "command outcome missing"))?;
        let payload =
            Payload::from_bytes(Bytes::from(body)).map_err(|e| corrupt_value(label, &e))?;
        Ok(CommandLookup::Recorded(RecordedCommand {
            outcome: CommandOutcome { schema, payload },
            receipt: CommandReceipt { version, position },
        }))
    }
}

async fn lookup(
    conn: &mut PgConnection,
    stream: &StreamKey,
    key: CommandKey,
    limits: Limits,
    history: History,
) -> Result<CommandLookup<PgAllPos>, PostgresError> {
    let limit = i64::from(limits.bytes.get());
    let row = sqlx::query_as::<_,Record>(
        "SELECT c.fingerprint = $3 AS matches, c.schema_version, c.version::text, \
         c.txid::text, c.global_seq, c.history, \
         pg_catalog.octet_length(k.value)::bigint + pg_catalog.octet_length(c.payload)::bigint + 96 AS bytes, \
         CASE WHEN c.fingerprint = $3 AND pg_catalog.octet_length(k.value)::bigint \
         + pg_catalog.octet_length(c.payload)::bigint + 96 <= $4 THEN c.payload END AS payload \
         FROM mnesis.commands c JOIN mnesis.keys k ON k.number=c.stream \
         WHERE k.value OPERATOR(pg_catalog.=) $1 AND c.id=$2",
    )
    .bind(stream.as_bytes()).bind(key.id.as_slice()).bind(key.fingerprint.as_slice()).bind(limit)
    .fetch_optional(conn).await.map_err(PostgresError::Sqlx)?;
    row.map_or(Ok(CommandLookup::Missing), |r| {
        r.lookup(stream, limit, history)
    })
}

async fn record(
    conn: &mut PgConnection,
    number: i64,
    key: CommandKey,
    outcome: &CommandOutcome,
    receipt: CommandReceipt<PgAllPos>,
) -> Result<(), PostgresError> {
    let seq = receipt
        .position
        .map(|p| i64::try_from(p.seq()))
        .transpose()
        .map_err(|e| PostgresError::SizeOverflow { source: Some(e) })?;
    sqlx::query(
        "INSERT INTO mnesis.commands (stream,id,fingerprint,schema_version,payload,version,txid,global_seq,history) \
         VALUES ($1,$2,$3,$4,$5,$6::text::numeric,$7::text::xid8,$8,$9)",
    )
    .bind(number).bind(key.id.as_slice()).bind(key.fingerprint.as_slice())
    .bind(i64::from(outcome.schema.get())).bind(outcome.payload.as_slice())
    .bind(receipt.version.map(|v|v.as_u64().to_string()))
    .bind(receipt.position.map(|p|p.txid().to_string())).bind(seq)
    .bind(receipt.position.map(|p| *p.history().as_bytes()))
    .execute(conn).await.map_err(PostgresError::Sqlx)?;
    Ok(())
}

impl CommandInbox for PostgresStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, PostgresError> {
        validate_bytes(&[stream.as_bytes().len()], self.inner.limits)?;
        let mut tx = transaction(self, stream).await?;
        let current = authority(&mut tx, stream).await?;
        let change = AuthorityChange::compare(current, expected);
        if let AuthorityChange::Advanced(epoch) = change {
            let number = create_key(&mut tx, stream).await?;
            sqlx::query(
                "INSERT INTO mnesis.authorities (stream,epoch) VALUES ($1,$2::text::numeric) \
                          ON CONFLICT (stream) DO UPDATE SET epoch=EXCLUDED.epoch",
            )
            .bind(number)
            .bind(epoch.to_string())
            .execute(&mut *tx)
            .await
            .map_err(PostgresError::Sqlx)?;
            durability::commit(tx).await?;
        }
        Ok(change)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<PgAllPos>, PostgresError> {
        let mut conn = self.pool().acquire().await.map_err(PostgresError::Sqlx)?;
        lookup(&mut conn, stream, key, self.inner.limits, self.history()).await
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<PgAllPos>, AppendError<PostgresError>> {
        let mut tx = transaction(self, stream)
            .await
            .map_err(AppendError::Store)?;
        if let Recording::Record { key, .. } = &write.recording {
            match lookup(&mut tx, stream, *key, self.inner.limits, self.history())
                .await
                .map_err(AppendError::Store)?
            {
                CommandLookup::Recorded(value) => return Ok(CommandCommit::Replayed(value)),
                CommandLookup::FingerprintMismatch => {
                    return Ok(CommandCommit::FingerprintMismatch);
                }
                CommandLookup::Missing => {}
            }
        }
        let current = authority(&mut tx, stream)
            .await
            .map_err(AppendError::Store)?;
        if current != Some(write.epoch) {
            return Ok(CommandCommit::StaleAuthority { current });
        }
        let head = read_head(&mut tx, stream)
            .await
            .map_err(AppendError::Store)?;
        let actual = head_version(head.as_ref(), stream).map_err(AppendError::Store)?;
        let (number, _) = head.ok_or_else(|| {
            AppendError::Store(corrupt(
                ErrorId::from_display(stream),
                "missing authority stream",
            ))
        })?;
        if let Recording::Record { outcome, .. } = &write.recording {
            validate_bytes(
                &[
                    stream.as_bytes().len(),
                    64,
                    outcome.payload.as_slice().len(),
                ],
                self.inner.limits,
            )
            .map_err(AppendError::Store)?;
        }
        let receipt = if let Some(batch) = write.events {
            validate_sizes(stream, batch, self.inner.limits).map_err(AppendError::Store)?;
            mnesis_store::store::validate_append_versions(
                actual.map_or(0, Version::as_u64),
                write.expected,
                batch,
                stream,
            )
            .map_err(|e| postgres_validation_err(stream, &e))?;
            let (txid, seq) = insert_run(&mut tx, stream, number, batch)
                .await
                .map_err(|e| append_error(stream, write.expected, e))?;
            CommandReceipt {
                version: Some(batch.last().version()),
                position: Some(PgAllPos::new(self.history(), txid, seq)),
            }
        } else {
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
            record(&mut tx, number, key, &outcome, receipt)
                .await
                .map_err(AppendError::Store)?;
        }
        durability::commit(tx).await.map_err(AppendError::Store)?;
        if receipt.position.is_some() {
            self.notify_committed(stream.as_bytes()).await;
        }
        Ok(CommandCommit::Committed(receipt))
    }
}
