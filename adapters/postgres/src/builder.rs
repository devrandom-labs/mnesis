use core::num::NonZeroU32;
use core::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use crate::Limits;
use crate::error::PostgresError;
use crate::schema;
use crate::session::{PostgresSessionLimits, SessionProfile};
use crate::store::PostgresStore;

const MIGRATION_CONNECTIONS: u32 = 1;
const MIN_RUNTIME_CONNECTIONS: u32 = 2;
const STANDARD_ACQUIRE_TIMEOUT: Duration = Duration::from_millis(1_500);
/// Finite ceiling (`1 year`) preventing `Instant::now() + acquire_timeout` arithmetic
/// overflow inside `sqlx` when callers pass an unbounded timeout such as [`Duration::MAX`].
const ACQUIRE_LIMIT_CEILING: Duration = Duration::from_hours(8_760);

/// A connection pool capacity of at least two.
///
/// Each store dedicates one connection to `LISTEN/NOTIFY`, so a smaller pool
/// could never serve a query. `SQLx` reserves memory for every slot when the pool
/// opens; choose a size the server's `max_connections` can accommodate.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct PostgresPoolSize(NonZeroU32);

impl PostgresPoolSize {
    /// Two connections: the listener and one query.
    pub const MIN: Self = Self(NonZeroU32::MIN.saturating_add(1));

    /// Ten connections.
    pub const DEFAULT: Self = Self(NonZeroU32::MIN.saturating_add(9));

    /// Returns `None` when `max_connections` is below [`MIN`](Self::MIN).
    #[must_use]
    pub const fn new(max_connections: u32) -> Option<Self> {
        match NonZeroU32::new(max_connections) {
            Some(size) if size.get() >= Self::MIN.get() => Some(Self(size)),
            Some(_) | None => None,
        }
    }

    /// The capacity as a plain integer.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }
}

impl Default for PostgresPoolSize {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Connection pool settings for [`PostgresStore::connect_with`].
///
/// Callers configure the pool without depending on `sqlx`. For native options
/// beyond these, build a pool and use [`PostgresStore::from_pool`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresPoolConfig {
    /// Most connections open at once, including the dedicated listener.
    pub max_connections: PostgresPoolSize,
    /// Longest wait for a connection, including establishing a new one. Set it
    /// below the shortest deadline of any caller, so the caller learns that its
    /// call never started instead of giving up first.
    pub acquire_timeout: Duration,
    /// Server-side limits for each connection. They apply to a setting the
    /// server, role or URL leaves disabled; a configured one stays.
    pub session: PostgresSessionLimits,
}

impl PostgresPoolConfig {
    /// [`PostgresPoolSize::DEFAULT`] connections, a 1.5-second acquire timeout
    /// and [`PostgresSessionLimits::standard`] (`1.5 s + 2.5 s = 4.0 s < 5.0 s`
    /// default caller timeout).
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_connections: PostgresPoolSize::DEFAULT,
            acquire_timeout: STANDARD_ACQUIRE_TIMEOUT,
            session: PostgresSessionLimits::standard(),
        }
    }
}

impl Default for PostgresPoolConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Clamp `acquire_timeout` so `Instant::now() + timeout` inside `sqlx` cannot overflow.
fn bounded_acquire_timeout(acquire_timeout: Duration) -> Duration {
    acquire_timeout.min(ACQUIRE_LIMIT_CEILING)
}

/// Pool options that apply `profile` to every new session, including
/// replacements for lost connections.
fn guarded_pool_options(
    max_connections: u32,
    acquire_timeout: Duration,
    profile: SessionProfile,
) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(bounded_acquire_timeout(acquire_timeout))
        .after_connect(move |connection, _metadata| Box::pin(profile.apply(connection)))
}

/// Whether an administrator applied [`PostgresStore::AUTOVACUUM_SQL`], judged by
/// its busiest table.
#[cfg(feature = "tracing")]
const IS_TUNED_SQL: &str = "SELECT EXISTS (SELECT FROM pg_catalog.pg_class c, \
     LATERAL pg_catalog.pg_options_to_table(c.reloptions) AS opt \
     WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass('mnesis.checkpoints') \
     AND opt.option_name OPERATOR(pg_catalog.=) 'autovacuum_vacuum_threshold')";

/// Make an untuned production database visible without refusing it.
#[cfg(feature = "tracing")]
async fn report_tuning(pool: &PgPool) {
    match sqlx::query_scalar::<_, bool>(IS_TUNED_SQL)
        .fetch_one(pool)
        .await
    {
        Ok(true) => {}
        Ok(false) => tracing::info!(name: "mnesis.postgres.tuning", outcome = "untuned",
            "recommended autovacuum settings are not applied; see PostgresStore::AUTOVACUUM_SQL"),
        // Advice only: the connection already served schema validation.
        Err(_) => tracing::debug!(name: "mnesis.postgres.tuning", outcome = "unknown"),
    }
}

impl PostgresStore {
    /// The storage parameters this adapter recommends, for an operator to
    /// review and run. Idempotent. Not part of the versioned schema.
    pub const AUTOVACUUM_SQL: &'static str = include_str!("../tuning/autovacuum.sql");

    /// Run [`AUTOVACUUM_SQL`](Self::AUTOVACUUM_SQL) with an administrative
    /// pool. Safe to repeat, and safe while clients are connected: setting
    /// these parameters does not block reads or writes.
    ///
    /// # Errors
    /// [`PostgresError::Sqlx`] if a statement fails. The statements are sent
    /// together and run in one transaction, so a failure changes no setting.
    pub async fn tune_autovacuum(pool: &PgPool) -> Result<(), PostgresError> {
        sqlx::raw_sql(Self::AUTOVACUUM_SQL)
            .execute(pool)
            .await
            .map_err(PostgresError::Sqlx)?;
        Ok(())
    }

    /// Install or upgrade the owned schema using an administrative pool.
    /// Stop old clients before upgrading. Runtime open
    /// validates the installed schema without requiring DDL permissions.
    ///
    /// # Errors
    /// Earlier migration steps can commit before a later step fails. Transactional
    /// upgrade steps (schemas 7 through 9) are validated before their shared commit.
    /// On [`PostgresError::CommitUnknown`] or cancellation, check the installed
    /// schema and migration records before retrying.
    pub async fn migrate(pool: &PgPool) -> Result<(), PostgresError> {
        schema::migrate(pool).await
    }

    /// Install or upgrade the owned schema through one administrative connection.
    ///
    /// Like [`migrate`](Self::migrate), but opens its own connection to `url` and
    /// closes it before returning. A session `synchronous_commit` of `off` is
    /// raised to `on`, and an unbounded (`0`) `idle_in_transaction_session_timeout`
    /// is raised to `30s`; every other configured setting is kept.
    ///
    /// # Errors
    /// Returns connection errors and every error of [`migrate`](Self::migrate),
    /// with the same partial-progress and retry rules.
    pub async fn migrate_url(url: &str) -> Result<(), PostgresError> {
        let pool = guarded_pool_options(
            MIGRATION_CONNECTIONS,
            STANDARD_ACQUIRE_TIMEOUT,
            SessionProfile::Migration,
        )
        .connect(url)
        .await
        .map_err(PostgresError::Sqlx)?;
        let outcome = schema::migrate(&pool).await;
        pool.close().await;
        outcome
    }

    /// Connect to `url` with [`PostgresPoolConfig::standard`] and default
    /// [`Limits`], and validate the explicitly migrated schema.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`connect_with`](Self::connect_with).
    pub async fn connect(url: &str) -> Result<Self, PostgresError> {
        Self::connect_with(url, PostgresPoolConfig::standard(), Limits::default()).await
    }

    /// Connect to `url` with explicit pool settings and resource limits, and
    /// validate the explicitly migrated schema.
    ///
    /// Every pooled session with `synchronous_commit` set to `off` is raised to
    /// `on`, and every limit of [`PostgresPoolConfig::session`] that a session
    /// leaves disabled (`0`) is set; explicit non-off and non-zero settings are
    /// kept. The store owns this pool: shut it down with [`close`](Self::close).
    ///
    /// # Errors
    ///
    /// Returns connection, durability or schema-validation errors. The pool is
    /// closed before a validation error returns.
    pub async fn connect_with(
        url: &str,
        pool_config: PostgresPoolConfig,
        limits: Limits,
    ) -> Result<Self, PostgresError> {
        let pool = guarded_pool_options(
            pool_config.max_connections.get(),
            pool_config.acquire_timeout,
            SessionProfile::Runtime(pool_config.session),
        )
        .connect(url)
        .await
        .map_err(PostgresError::Sqlx)?;
        let opened = Self::open(pool.clone(), limits, true).await;
        if opened.is_err() {
            pool.close().await;
            return opened;
        }
        #[cfg(feature = "tracing")]
        report_tuning(&pool).await;
        opened
    }

    /// Build from an existing pool without changing the schema.
    ///
    /// Prefer this when the caller already holds a `PgPool` (e.g. a shared
    /// pool across multiple stores in an application). The pool must accommodate
    /// the dedicated listener alongside data queries. Its session settings are
    /// used as configured, and [`close`](Self::close) leaves it open.
    ///
    /// Opening checks that one connection enforces every limit of
    /// [`PostgresSessionLimits`]. That is one connection, not the pool: call
    /// [`PostgresSessionLimits::apply`] in the pool's `after_connect` to make it
    /// true for all of them.
    ///
    /// # Errors
    ///
    /// Returns [`PostgresError::PoolCapacity`] for an undersized pool,
    /// [`PostgresError::SessionLimits`] for a session without limits, or a
    /// database or schema-validation error if the installed schema is unusable.
    pub async fn from_pool(pool: PgPool) -> Result<Self, PostgresError> {
        Self::from_pool_with_limits(pool, Limits::default()).await
    }

    /// Build from a shared pool with explicit read/write resource limits.
    ///
    /// # Errors
    /// Returns the errors of [`from_pool`](Self::from_pool).
    pub async fn from_pool_with_limits(
        pool: PgPool,
        limits: Limits,
    ) -> Result<Self, PostgresError> {
        Self::open(pool, limits, false).await
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "mnesis.postgres.open", level = "debug", skip_all)
    )]
    async fn open(pool: PgPool, limits: Limits, owns_pool: bool) -> Result<Self, PostgresError> {
        let capacity = pool.options().get_max_connections();
        if capacity < MIN_RUNTIME_CONNECTIONS {
            return Err(PostgresError::PoolCapacity { actual: capacity });
        }
        let history = schema::validate_pool(&pool).await?;
        Ok(Self::assemble(pool, limits, history, owns_pool))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_acquire_timeout_clamps_overflowing_durations_and_preserves_smaller_ones() {
        assert_eq!(
            bounded_acquire_timeout(Duration::from_secs(5)),
            Duration::from_secs(5)
        );
        assert_eq!(
            bounded_acquire_timeout(Duration::MAX),
            ACQUIRE_LIMIT_CEILING
        );
    }
}
