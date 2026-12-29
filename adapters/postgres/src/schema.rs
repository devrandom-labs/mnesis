use std::sync::LazyLock;

use mnesis::ErrorId;
use sqlx::migrate::{Migrate, Migrator};
use sqlx::{Connection, PgConnection, PgPool, Postgres, QueryBuilder};

use crate::error::PostgresError;
use crate::{History, durability, history, session};

static MIGRATIONS: LazyLock<Migrator> = LazyLock::new(|| {
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.dangerous_set_table_name("mnesis._sqlx_migrations");
    migrator.create_schema("mnesis");
    // The caller holds SQLx's native lock across both migration phases.
    migrator.set_locking(false);
    migrator
});
const SHAPE: &str = include_str!("schema.sql");
const POLICY_PREDECESSOR: i64 = 6;
const POLICY_VERSION: i64 = 7;
const STATE_TABLES_VERSION: i64 = 8;

/// Run explicit, checked-in migrations with a scoped administrative connection.
pub async fn migrate(pool: &PgPool) -> Result<(), PostgresError> {
    let mut connection = pool.acquire().await.map_err(PostgresError::Sqlx)?;
    // Closing the session releases the migration lock, including on cancellation.
    connection.close_on_drop();
    durability::validate(&mut connection).await?;
    connection.lock().await.map_err(PostgresError::Migration)?;
    // Preserve the established per-step commits through schema 6.
    MIGRATIONS
        .run_direct(Some(POLICY_PREDECESSOR), &mut *connection, false)
        .await
        .map_err(PostgresError::Migration)?;

    let mut upgrade = connection
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ WRITE")
        .await
        .map_err(PostgresError::Sqlx)?;
    catalog_path(&mut upgrade).await?;
    validate_predecessor(&mut upgrade).await?;
    validate_applied_policy(&mut upgrade).await?;
    validate_applied_state_tables(&mut upgrade).await?;
    history::load(&mut upgrade).await?;
    // SQLx applies later migrations and records their checksums within this transaction.
    MIGRATIONS
        .run_direct(None, &mut *upgrade, false)
        .await
        .map_err(PostgresError::Migration)?;
    durability::flush_constraints(&mut upgrade).await?;
    validate_current(&mut upgrade).await?;
    durability::commit_flushed(upgrade).await
}

pub async fn validate_pool(pool: &PgPool) -> Result<History, PostgresError> {
    let mut connection = pool.acquire().await.map_err(PostgresError::Sqlx)?;
    connection.close_on_drop();
    session::validate(&mut connection).await?;
    validate(&mut connection).await
}

async fn validate(connection: &mut PgConnection) -> Result<History, PostgresError> {
    durability::validate(connection).await?;
    let mut view = connection
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await
        .map_err(PostgresError::Sqlx)?;
    let history = validate_current(&mut view).await?;
    view.rollback().await.map_err(PostgresError::Sqlx)?;
    Ok(history)
}

async fn catalog_path(connection: &mut PgConnection) -> Result<(), PostgresError> {
    // Catalog validation compares native identities using PostgreSQL operators and types.
    sqlx::query("SET LOCAL search_path TO pg_catalog")
        .execute(connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    Ok(())
}

async fn validate_migrations(connection: &mut PgConnection) -> Result<(), PostgresError> {
    let ready: bool =
        sqlx::query_scalar("SELECT pg_catalog.to_regclass('mnesis._sqlx_migrations') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await
            .map_err(PostgresError::Sqlx)?;
    if !ready {
        return Err(incompatible(
            "schema is not migrated; run PostgresStore::migrate with the migration role",
        ));
    }
    // One extra byte/row preserves rejection of overlong digests and unknown versions.
    let checksum = MIGRATIONS
        .iter()
        .map(|migration| migration.checksum.len())
        .max()
        .and_then(|length| length.checked_add(1))
        .ok_or_else(|| incompatible("embedded migration checksums have no finite bound"))?;
    let rows = MIGRATIONS
        .iter()
        .count()
        .checked_add(1)
        .ok_or_else(|| incompatible("embedded migration count has no finite bound"))?;
    let mut query =
        QueryBuilder::<Postgres>::new("SELECT version, success, pg_catalog.substr(checksum, 1, ");
    query
        .push(checksum)
        .push(") FROM mnesis._sqlx_migrations ORDER BY version LIMIT ")
        .push(rows);
    let applied: Vec<(i64, bool, Vec<u8>)> = query
        .build_query_as()
        .fetch_all(&mut *connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if applied.len() != MIGRATIONS.iter().count()
        || !applied
            .iter()
            .zip(MIGRATIONS.iter())
            .all(|(actual, known)| {
                actual.0 == known.version && actual.1 && actual.2 == known.checksum.as_ref()
            })
    {
        return Err(incompatible(
            "migration version, checksum or completion differs; use a compatible binary or repair the upgrade",
        ));
    }
    Ok(())
}

async fn validate_predecessor(connection: &mut PgConnection) -> Result<(), PostgresError> {
    validate_shape(connection, "mnesis.events").await?;
    let snapshots: bool = sqlx::query_scalar(include_str!("snapshot.sql"))
        .fetch_one(&mut *connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if !snapshots {
        return Err(incompatible(
            "snapshot columns, bounds, logging, primary key or identity reference differ",
        ));
    }
    let checkpoints: bool = sqlx::query_scalar(include_str!("checkpoint.sql"))
        .fetch_one(&mut *connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if !checkpoints {
        return Err(incompatible(
            "checkpoint columns, bounds, logging, primary key or identity reference differ",
        ));
    }
    let inbox: bool = sqlx::query_scalar(include_str!("inbox.sql"))
        .fetch_one(&mut *connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if !inbox {
        return Err(incompatible(
            "command outcome or authority storage differs from the required schema",
        ));
    }
    Ok(())
}

/// Reject drift in an already installed policy table before a later migration.
/// The preceding migration run always leaves the metadata table in place.
async fn validate_applied_policy(connection: &mut PgConnection) -> Result<(), PostgresError> {
    let applied: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM mnesis._sqlx_migrations \
         WHERE version OPERATOR(pg_catalog.=) $1 AND success)",
    )
    .bind(POLICY_VERSION)
    .fetch_one(&mut *connection)
    .await
    .map_err(PostgresError::Sqlx)?;
    if applied {
        validate_policy(connection).await?;
    }
    Ok(())
}

async fn validate_policy(connection: &mut PgConnection) -> Result<(), PostgresError> {
    let policies: bool = sqlx::query_scalar(include_str!("policy.sql"))
        .fetch_one(connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if !policies {
        return Err(incompatible(
            "inbox policy storage differs from the required schema",
        ));
    }
    Ok(())
}

/// Reject structural drift in an already installed state table before step 9.
async fn validate_applied_state_tables(connection: &mut PgConnection) -> Result<(), PostgresError> {
    let applied: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM mnesis._sqlx_migrations \
         WHERE version OPERATOR(pg_catalog.=) $1 AND success)",
    )
    .bind(STATE_TABLES_VERSION)
    .fetch_one(&mut *connection)
    .await
    .map_err(PostgresError::Sqlx)?;
    if applied {
        validate_state_table_shape(connection).await?;
    }
    Ok(())
}

async fn validate_state_table_shape(connection: &mut PgConnection) -> Result<(), PostgresError> {
    let tables: bool = sqlx::query_scalar(include_str!("state_table.sql"))
        .fetch_one(connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if !tables {
        return Err(incompatible(
            "state table or revision sequence storage differs from the required schema",
        ));
    }
    Ok(())
}

async fn validate_state_tables(connection: &mut PgConnection) -> Result<(), PostgresError> {
    validate_state_table_shape(connection).await?;
    let autovacuum: bool = sqlx::query_scalar(include_str!("state_table_autovacuum.sql"))
        .fetch_one(connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if !autovacuum {
        return Err(incompatible(
            "state table autovacuum storage options differ from the required schema",
        ));
    }
    Ok(())
}

async fn validate_current(connection: &mut PgConnection) -> Result<History, PostgresError> {
    catalog_path(connection).await?;
    validate_migrations(connection).await?;
    validate_predecessor(connection).await?;
    validate_policy(connection).await?;
    validate_state_tables(connection).await?;
    history::load(connection).await
}

async fn validate_shape(connection: &mut PgConnection, table: &str) -> Result<(), PostgresError> {
    let valid: bool = sqlx::query_scalar(SHAPE)
        .bind(table)
        .fetch_one(connection)
        .await
        .map_err(PostgresError::Sqlx)?;
    if !valid {
        return Err(incompatible(
            "events columns, defaults, constraints or watermark index differ from the required schema",
        ));
    }
    Ok(())
}

fn incompatible(reason: &str) -> PostgresError {
    PostgresError::Schema {
        reason: ErrorId::from_display(&reason),
    }
}

#[cfg(test)]
mod tests {
    use super::catalog_path;
    use sqlx::{Connection, PgConnection};

    #[tokio::test]
    async fn catalog_validation_uses_a_transaction_local_search_path()
    -> Result<(), Box<dyn std::error::Error>> {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            return Ok(());
        };
        let mut connection = PgConnection::connect(&url).await?;
        sqlx::query("SET search_path TO public")
            .execute(&mut connection)
            .await?;
        let mut transaction = connection.begin().await?;
        catalog_path(&mut transaction).await?;
        let during: String = sqlx::query_scalar("SHOW search_path")
            .fetch_one(&mut *transaction)
            .await?;
        assert_eq!(during, "pg_catalog");
        transaction.commit().await?;
        let after: String = sqlx::query_scalar("SHOW search_path")
            .fetch_one(&mut connection)
            .await?;
        assert_eq!(after, "public");
        Ok(())
    }
}
