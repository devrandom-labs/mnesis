//! Conditional projection state; aggregate caches cannot write this table.

use std::num::{NonZeroU32, NonZeroU64};

use mnesis::{ErrorId, Id};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointRejection, CheckpointStore, CheckpointWrite,
};
use sqlx::PgConnection;

use crate::{History, durability};

use super::{
    PgAllPos, PostgresError, PostgresStore, corrupt, corrupt_value, create_key, read_key,
    validate_bytes,
};

#[derive(sqlx::FromRow)]
struct Metadata {
    revision: String,
    schema_version: i64,
    txid: String,
    global_seq: String,
    history: [u8; 16],
}

impl Metadata {
    fn validate(
        &self,
        id: &impl Id,
        history: History,
    ) -> Result<(NonZeroU64, NonZeroU32, PgAllPos), PostgresError> {
        history.check(History::new(self.history))?;
        let label = ErrorId::from_display(id);
        let number = |value: &str| {
            value
                .parse()
                .map_err(|source| corrupt_value(label, &source))
        };
        let revision = NonZeroU64::new(number(&self.revision)?)
            .ok_or_else(|| corrupt(label, "zero checkpoint revision"))?;
        let schema = NonZeroU32::new(
            u32::try_from(self.schema_version).map_err(|source| corrupt_value(label, &source))?,
        )
        .ok_or_else(|| corrupt(label, "zero checkpoint schema"))?;
        let position = PgAllPos::new(history, number(&self.txid)?, number(&self.global_seq)?);
        Ok((revision, schema, position))
    }
}

#[derive(sqlx::FromRow)]
struct Row {
    #[sqlx(flatten)]
    metadata: Metadata,
    size: i64,
    state: Option<Vec<u8>>,
}

impl Row {
    fn hydrate(
        self,
        id: &impl Id,
        schema: NonZeroU32,
        limit: i64,
        history: History,
    ) -> Result<CheckpointHydrated<Vec<u8>, PgAllPos>, PostgresError> {
        let (revision, stored_schema, position) = self.metadata.validate(id, history)?;
        if stored_schema != schema {
            return Ok(CheckpointHydrated::Stale {
                revision,
                stored_schema,
            });
        }
        if self.size > limit {
            return Err(PostgresError::RowLimit {
                actual: self.size,
                limit,
            });
        }
        let state = self.state.ok_or_else(|| {
            corrupt(
                ErrorId::from_display(id),
                "matching checkpoint body is absent",
            )
        })?;
        Ok(CheckpointHydrated::Found {
            revision,
            position,
            state,
        })
    }
}

async fn lock(
    connection: &mut PgConnection,
    key: i64,
    id: &impl Id,
    history: History,
) -> Result<Option<(NonZeroU64, NonZeroU32, PgAllPos)>, PostgresError> {
    sqlx::query_as::<_, Metadata>(
        "SELECT revision::pg_catalog.text AS revision, schema_version, txid::pg_catalog.text AS txid, \
         global_seq::pg_catalog.text AS global_seq, history \
         FROM mnesis.checkpoints WHERE key OPERATOR(pg_catalog.=) $1 FOR UPDATE",
    )
    .bind(key)
    .fetch_optional(connection)
    .await
    .map_err(PostgresError::Sqlx)?
    .map(|value| value.validate(id, history))
    .transpose()
}

/// A failed step of a checkpoint write, before the caller's error type is known.
#[derive(Debug, thiserror::Error)]
pub(super) enum WriteError {
    #[error(transparent)]
    Store(#[from] PostgresError),
    #[error(transparent)]
    Rejected(#[from] CheckpointRejection),
}

impl From<WriteError> for CheckpointError<PostgresError> {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Store(source) => Self::from_store(source),
            WriteError::Rejected(rejection) => Self::Rejected(rejection),
        }
    }
}

/// A validated write whose checkpoint row, if any, stays locked by the caller's
/// transaction until [`save`](Self::save). Claiming inserts nothing.
pub(super) struct Claim<'a, I> {
    id: &'a I,
    write: CheckpointWrite<'a, Vec<u8>, PgAllPos>,
    history: History,
    key: Option<i64>,
    exists: bool,
    revision: NonZeroU64,
}

impl<'a, I: Id> Claim<'a, I> {
    pub(super) async fn acquire(
        conn: &mut PgConnection,
        id: &'a I,
        write: CheckpointWrite<'a, Vec<u8>, PgAllPos>,
        history: History,
    ) -> Result<Self, WriteError> {
        let key = read_key(conn, id).await?;
        let current = match key {
            Some(number) => lock(conn, number, id, history).await?,
            None => None,
        };
        let revision = write.next_revision(current)?;
        Ok(Self {
            id,
            write,
            history,
            key,
            exists: current.is_some(),
            revision,
        })
    }

    /// The checkpoint's name while it has no key yet.
    #[cfg(feature = "projection")]
    pub(super) fn missing_key(&self) -> Option<&'a [u8]> {
        self.key.is_none().then(|| self.id.as_ref())
    }

    /// Use a key the caller created for [`missing_key`](Self::missing_key).
    #[cfg(feature = "projection")]
    pub(super) const fn assign_key(&mut self, created: i64) {
        self.key = Some(created);
    }

    pub(super) async fn save(self, conn: &mut PgConnection) -> Result<NonZeroU64, WriteError> {
        let key = match self.key {
            Some(number) => number,
            None => create_key(conn, self.id).await?,
        };
        let statement = if self.exists {
            "UPDATE mnesis.checkpoints SET revision = $2::pg_catalog.text::pg_catalog.numeric, \
             schema_version = $3, txid = $4::pg_catalog.text::pg_catalog.numeric, \
             global_seq = $5::pg_catalog.text::pg_catalog.numeric, state = $6, history = $7 \
             WHERE key OPERATOR(pg_catalog.=) $1 RETURNING key"
        } else {
            "INSERT INTO mnesis.checkpoints (key, revision, schema_version, txid, global_seq, state, history) \
             VALUES ($1, $2::pg_catalog.text::pg_catalog.numeric, $3, $4::pg_catalog.text::pg_catalog.numeric, \
             $5::pg_catalog.text::pg_catalog.numeric, $6, $7) \
             ON CONFLICT (key) DO NOTHING RETURNING key"
        };
        let saved = sqlx::query(statement)
            .bind(key)
            .bind(self.revision.get().to_string())
            .bind(i64::from(self.write.schema_version.get()))
            .bind(self.write.position.txid().to_string())
            .bind(self.write.position.seq().to_string())
            .bind(self.write.state)
            .bind(self.write.position.history().as_bytes())
            .fetch_optional(&mut *conn)
            .await
            .map_err(PostgresError::Sqlx)?;
        if saved.is_none() {
            // A lost creation observes the winner. Suppression with no winner
            // must never acknowledge a write, even when revision policy permits it.
            let winner = lock(conn, key, self.id, self.history).await?;
            self.write.next_revision(winner)?;
            return Err(PostgresError::Sqlx(sqlx::Error::RowNotFound).into());
        }
        Ok(self.revision)
    }
}

impl PostgresStore {
    /// Check everything about a checkpoint write that needs no database.
    pub(super) fn check_checkpoint(
        &self,
        id: &impl Id,
        write: &CheckpointWrite<'_, Vec<u8>, PgAllPos>,
    ) -> Result<(), PostgresError> {
        self.history().check(write.position.history())?;
        validate_bytes(
            &[id.as_ref().len(), write.state.len(), 16],
            self.inner.limits,
        )
    }
}

impl CheckpointStore<Vec<u8>, PgAllPos> for PostgresStore {
    type Error = PostgresError;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<Vec<u8>, PgAllPos>, PostgresError> {
        let limit = i64::from(self.inner.limits.bytes.get());
        let row = sqlx::query_as::<_, Row>(
            "SELECT c.revision::pg_catalog.text AS revision, c.schema_version, c.txid::pg_catalog.text AS txid, \
             c.global_seq::pg_catalog.text AS global_seq, c.history, sizes.size, \
             CASE WHEN c.schema_version OPERATOR(pg_catalog.=) $2 AND c.history OPERATOR(pg_catalog.=) $4 \
                 AND sizes.size OPERATOR(pg_catalog.<=) $3 THEN c.state END AS state \
             FROM mnesis.checkpoints c JOIN mnesis.keys k ON k.number OPERATOR(pg_catalog.=) c.key \
             CROSS JOIN LATERAL (SELECT pg_catalog.octet_length(k.value)::pg_catalog.int8 \
                 OPERATOR(pg_catalog.+) pg_catalog.octet_length(c.state)::pg_catalog.int8 \
                 OPERATOR(pg_catalog.+) 48 AS size) sizes \
             WHERE k.value OPERATOR(pg_catalog.=) $1",
        )
        .bind(id.as_ref()).bind(i64::from(schema_version.get())).bind(limit).bind(self.history().as_bytes())
        .fetch_optional(self.pool()).await.map_err(PostgresError::Sqlx)?;
        row.map_or_else(
            || Ok(CheckpointHydrated::Absent),
            |value| value.hydrate(id, schema_version, limit, self.history()),
        )
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.checkpoint", level = "debug", skip_all)
    )]
    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, PgAllPos>,
    ) -> Result<NonZeroU64, CheckpointError<PostgresError>> {
        self.check_checkpoint(id, &write)
            .map_err(CheckpointError::from_store)?;
        let mut tx = self
            .pool()
            .begin()
            .await
            .map_err(|source| CheckpointError::from_store(PostgresError::Sqlx(source)))?;
        let revision = Claim::acquire(&mut tx, id, write, self.history())
            .await?
            .save(&mut tx)
            .await?;
        durability::commit(tx)
            .await
            .map_err(CheckpointError::from_store)?;
        Ok(revision)
    }
}
