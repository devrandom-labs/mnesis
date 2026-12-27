//! A settled `$all` head: wait out overlapping writers, then read the last event.

use std::num::NonZeroU64;
use std::time::Duration;

use mnesis::ErrorId;
use mnesis_store::store::AllWatermarkStore;

use super::{PgAllPos, PostgresError, PostgresStore, corrupt, corrupt_value};

const SETTLE_POLL: Duration = Duration::from_millis(2);

impl PostgresStore {
    /// The transaction ID bounding every append completed before this call,
    /// returned once no transaction below it is still running.
    async fn settled_cutoff(&self) -> Result<String, PostgresError> {
        let (cutoff, settled): (String, bool) = sqlx::query_as(
            "SELECT pg_catalog.pg_snapshot_xmax(s)::pg_catalog.text, \
             pg_catalog.pg_snapshot_xmin(s) OPERATOR(pg_catalog.>=) pg_catalog.pg_snapshot_xmax(s) \
             FROM (SELECT pg_catalog.pg_current_snapshot() AS s) snap",
        )
        .fetch_one(self.pool())
        .await
        .map_err(PostgresError::Sqlx)?;
        if settled {
            return Ok(cutoff);
        }
        loop {
            // Each poll returns its connection, so waiting never holds one.
            tokio::time::sleep(SETTLE_POLL).await;
            let now_settled: bool = sqlx::query_scalar(
                "SELECT pg_catalog.pg_snapshot_xmin(pg_catalog.pg_current_snapshot()) \
                 OPERATOR(pg_catalog.>=) $1::pg_catalog.text::pg_catalog.xid8",
            )
            .bind(&cutoff)
            .fetch_one(self.pool())
            .await
            .map_err(PostgresError::Sqlx)?;
            if now_settled {
                return Ok(cutoff);
            }
        }
    }
}

/// Waits for every transaction that was running when the call began, including
/// unrelated ones that hold a transaction ID on the same server. Bound the wait
/// with a caller timeout; dropping the future changes nothing.
impl AllWatermarkStore for PostgresStore {
    async fn await_readable_head(&self) -> Result<Option<PgAllPos>, PostgresError> {
        let cutoff = self.settled_cutoff().await?;
        // Qualified columns keep the order numeric: a bare `txid` would name the
        // text output column.
        let head: Option<(String, i64)> = sqlx::query_as(
            "SELECT e.txid::pg_catalog.text, e.global_seq FROM mnesis.events e \
             WHERE e.txid OPERATOR(pg_catalog.<) $1::pg_catalog.text::pg_catalog.xid8 \
             ORDER BY e.txid DESC, e.global_seq DESC LIMIT 1",
        )
        .bind(&cutoff)
        .fetch_optional(self.pool())
        .await
        .map_err(PostgresError::Sqlx)?;
        head.map(|(transaction, sequence)| {
            let label = ErrorId::from_display(&"$all");
            let txid = transaction
                .parse()
                .map_err(|source| corrupt_value(label, &source))?;
            let seq = u64::try_from(sequence)
                .ok()
                .and_then(NonZeroU64::new)
                .ok_or_else(|| corrupt(label, "global_seq <= 0"))?
                .get();
            Ok(PgAllPos::new(self.history(), txid, seq))
        })
        .transpose()
    }
}
