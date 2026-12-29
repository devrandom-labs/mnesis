//! Guard ownership, optional outcome and events in one durable transaction.

use std::num::{NonZeroU32, NonZeroU64};

use bytes::Bytes;
use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, InboxError, RecordedCommand, Recording,
};
use mnesis_store::{AppendError, Payload, SchemaVersion, StreamKey};
use sqlx::{PgConnection, Postgres, Transaction};

use crate::{History, Limits, PgAllPos, PostgresError, PostgresStore, durability};

use super::{
    Append, corrupt, corrupt_value, create_key, head_version, read_head, validate_bytes,
    validate_sizes,
};

mod policy;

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
             FROM (SELECT pg_catalog.hash_record_extended(ROW($1::pg_catalog.bytea), 358) AS k) AS stream",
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

#[derive(Clone, Copy)]
struct Owner {
    number: i64,
    epoch: NonZeroU64,
}

async fn authority(
    conn: &mut PgConnection,
    stream: &StreamKey,
) -> Result<Option<Owner>, PostgresError> {
    let current: Option<(i64,String)> = sqlx::query_as(
        "SELECT a.stream, a.epoch::pg_catalog.text FROM mnesis.authorities a JOIN mnesis.keys k ON k.number OPERATOR(pg_catalog.=) a.stream \
         WHERE k.value OPERATOR(pg_catalog.=) $1",
    )
    .bind(stream.as_bytes())
    .fetch_optional(conn)
    .await
    .map_err(PostgresError::Sqlx)?;
    current
        .map(|(number, raw)| {
            let epoch = raw
                .parse()
                .map_err(|e| corrupt_value(ErrorId::from_display(stream), &e))?;
            Ok(Owner { number, epoch })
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
    let row = sqlx::query_as::<_, Record>(include_str!("command_lookup.sql"))
        .bind(stream.as_bytes())
        .bind(key.id.as_slice())
        .bind(key.fingerprint.as_slice())
        .bind(limit)
        .fetch_optional(conn)
        .await
        .map_err(PostgresError::Sqlx)?;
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
    let written: bool = sqlx::query_scalar(
        "INSERT INTO mnesis.commands (stream,id,fingerprint,schema_version,payload,version,txid,global_seq,history) \
         VALUES ($1,$2,$3,$4,$5,$6::pg_catalog.text::pg_catalog.numeric,$7::pg_catalog.text::pg_catalog.xid8,$8,$9) \
         RETURNING stream OPERATOR(pg_catalog.=) $1 AND id OPERATOR(pg_catalog.=) $2 \
         AND fingerprint OPERATOR(pg_catalog.=) $3",
    )
    .bind(number).bind(key.id.as_slice()).bind(key.fingerprint.as_slice())
    .bind(i64::from(outcome.schema.get())).bind(outcome.payload.as_slice())
    .bind(receipt.version.map(|v|v.as_u64().to_string()))
    .bind(receipt.position.map(|p|p.txid().to_string())).bind(seq)
    .bind(receipt.position.map(|p| *p.history().as_bytes()))
    .fetch_one(conn).await.map_err(PostgresError::Sqlx)?;
    if !written {
        return Err(PostgresError::Schema {
            reason: ErrorId::from_display(&"command insert returned a different identity"),
        });
    }
    Ok(())
}

impl PostgresStore {
    async fn advance_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, PostgresError> {
        validate_bytes(&[stream.as_bytes().len()], self.inner.limits)?;
        let mut tx = transaction(self, stream).await?;
        let current = authority(&mut tx, stream).await?;
        let change = AuthorityChange::compare(current.map(|owner| owner.epoch), expected);
        if let AuthorityChange::Advanced(epoch) = change {
            let number = match current {
                Some(owner) => owner.number,
                None => create_key(&mut tx, stream).await?,
            };
            let written: bool = sqlx::query_scalar(
                "INSERT INTO mnesis.authorities (stream,epoch) VALUES ($1,$2::pg_catalog.text::pg_catalog.numeric) \
                          ON CONFLICT (stream) DO UPDATE SET epoch=EXCLUDED.epoch \
                          RETURNING stream OPERATOR(pg_catalog.=) $1 AND epoch OPERATOR(pg_catalog.=) $2::pg_catalog.text::pg_catalog.numeric",
            )
            .bind(number)
            .bind(epoch.to_string())
            .fetch_one(&mut *tx)
            .await
            .map_err(PostgresError::Sqlx)?;
            if !written {
                return Err(PostgresError::Schema {
                    reason: ErrorId::from_display(
                        &"authority write returned a different identity or epoch",
                    ),
                });
            }
            durability::commit(tx).await?;
        }
        Ok(change)
    }

    async fn recorded_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<PgAllPos>, PostgresError> {
        let mut conn = self.pool().acquire().await.map_err(PostgresError::Sqlx)?;
        lookup(&mut conn, stream, key, self.inner.limits, self.history()).await
    }
}

impl CommandInbox for PostgresStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<PostgresError>> {
        self.advance_authority(stream, expected)
            .await
            .map_err(InboxError::from_store)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<PgAllPos>, InboxError<PostgresError>> {
        self.recorded_command(stream, key)
            .await
            .map_err(InboxError::from_store)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<PgAllPos>, AppendError<PostgresError>> {
        let mut tx = transaction(self, stream)
            .await
            .map_err(AppendError::from_store)?;
        if let Recording::Record { key, .. } = &write.recording {
            match lookup(&mut tx, stream, *key, self.inner.limits, self.history())
                .await
                .map_err(AppendError::from_store)?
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
            .map_err(AppendError::from_store)?;
        let Some(owner) = current.filter(|owner| owner.epoch == write.epoch) else {
            return Ok(CommandCommit::StaleAuthority {
                current: current.map(|owner| owner.epoch),
            });
        };
        self.stage_command(tx, stream, (owner, None), write)
            .await
            .map(CommandCommit::Committed)
    }
}

impl PostgresStore {
    async fn stage_command(
        &self,
        mut tx: Transaction<'_, Postgres>,
        stream: &StreamKey,
        (owner, known_head): (Owner, Option<u64>),
        write: CommandWrite<'_>,
    ) -> Result<CommandReceipt<PgAllPos>, AppendError<PostgresError>> {
        if let Recording::Record { outcome, .. } = &write.recording {
            validate_bytes(
                &[
                    stream.as_bytes().len(),
                    64,
                    outcome.payload.as_slice().len(),
                ],
                self.inner.limits,
            )
            .map_err(AppendError::from_store)?;
        }
        let receipt = if let Some(batch) = write.events {
            validate_sizes(stream, batch, self.inner.limits).map_err(AppendError::from_store)?;
            let position = match known_head {
                Some(head) => {
                    self.append_at(
                        &mut tx,
                        Append {
                            stream,
                            number: Some(owner.number),
                            observed: Version::new(head),
                            expected: write.expected,
                        },
                        batch,
                        AppendError::from_store,
                    )
                    .await
                }
                None => self.append_in(&mut tx, stream, write.expected, batch).await,
            }?;
            CommandReceipt {
                version: Some(batch.last().version()),
                position: Some(position),
            }
        } else {
            let actual = if let Some(head) = known_head {
                Version::new(head)
            } else {
                let stored = read_head(&mut tx, stream)
                    .await
                    .map_err(AppendError::from_store)?;
                head_version(stored.as_ref(), stream).map_err(AppendError::from_store)?
            };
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
            record(&mut tx, owner.number, key, &outcome, receipt)
                .await
                .map_err(AppendError::from_store)?;
        }
        durability::commit(tx)
            .await
            .map_err(AppendError::from_store)?;
        if receipt.position.is_some() {
            self.notify_committed(stream.as_bytes()).await;
        }
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::{CommandLookup, History, PgAllPos, PostgresError, Record, StreamKey, Version};

    const HISTORY: History = History::new([3; 16]);
    // command_lookup.sql returns the stream length, payload length and 96 bytes.
    const ROW_BYTES: i64 = 1 + 1 + 96;

    fn row() -> Record {
        Record {
            matches: true,
            schema_version: 1,
            bytes: ROW_BYTES,
            payload: Some(vec![7]),
            version: Some(u64::MAX.to_string()),
            txid: Some("42".to_owned()),
            global_seq: Some(1),
            history: Some(*HISTORY.as_bytes()),
        }
    }

    fn decode(record: Record, limit: i64) -> Result<CommandLookup<PgAllPos>, PostgresError> {
        record.lookup(&StreamKey::from_slice(b"s"), limit, HISTORY)
    }

    #[test]
    fn receipt_at_byte_limit_preserves_maximum_version_and_first_sequence() {
        let decoded = decode(row(), ROW_BYTES);
        assert!(matches!(decoded, Ok(CommandLookup::Recorded(saved))
            if saved.receipt.version == Version::new(u64::MAX)
                && saved.receipt.position == Some(PgAllPos::new(HISTORY, 42, 1))
                && saved.outcome.payload.as_slice() == [7]));
    }

    #[test]
    fn oversized_receipt_reports_size_when_query_withholds_payload() {
        let record = Record {
            payload: None,
            ..row()
        };
        let decoded = decode(record, ROW_BYTES - 1);
        assert!(
            matches!(decoded, Err(PostgresError::RowLimit { actual, limit })
            if actual == ROW_BYTES && limit == ROW_BYTES - 1)
        );
    }

    #[test]
    fn position_requires_both_a_positive_sequence_and_a_stream_version() {
        for record in [
            Record {
                global_seq: Some(0),
                ..row()
            },
            Record {
                version: None,
                ..row()
            },
        ] {
            let decoded = decode(record, ROW_BYTES + 1);
            assert!(matches!(decoded, Err(PostgresError::CorruptRow { .. })));
        }
    }

    #[test]
    fn receipt_version_above_u64_range_reports_corruption() {
        let record = Record {
            version: Some((u128::from(u64::MAX) + 1).to_string()),
            ..row()
        };
        let decoded = decode(record, ROW_BYTES + 1);
        assert!(matches!(decoded, Err(PostgresError::CorruptRow { .. })));
    }
}
