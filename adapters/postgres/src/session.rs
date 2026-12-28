//! Limits the server enforces on a session, so no store call waits forever.
//!
//! PostgreSQL disables each of these settings at zero, which is the default:
//! [client connection defaults](https://www.postgresql.org/docs/current/runtime-config-client.html)
//! and [connection settings](https://www.postgresql.org/docs/current/runtime-config-connection.html).

use core::time::Duration;

use sqlx::PgConnection;

use crate::PostgresError;

const LOCK_TIMEOUT: &str = "lock_timeout";
const STATEMENT_TIMEOUT: &str = "statement_timeout";
const IDLE_IN_TRANSACTION: &str = "idle_in_transaction_session_timeout";
const CLIENT_CHECK_INTERVAL: &str = "client_connection_check_interval";

const NANOS_PER_MILLI: u32 = 1_000_000;

/// How `current_setting` renders a disabled limit.
const DISABLED: &str = "0";

/// Replace a setting only while it holds its unsafe value. `false` keeps the
/// change for the session and leaves the server's reset value alone.
const RAISE_SQL: &str = "SELECT pg_catalog.set_config(name, safe, false) \
     FROM ROWS FROM (pg_catalog.unnest($1::pg_catalog.text[]), \
         pg_catalog.unnest($2::pg_catalog.text[]), \
         pg_catalog.unnest($3::pg_catalog.text[])) AS guard(name, unsafe, safe) \
     WHERE pg_catalog.current_setting(name) OPERATOR(pg_catalog.=) unsafe";

/// Limits the server enforces on a session. Each one bounds a wait that is
/// otherwise unlimited.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PostgresSessionLimits {
    lock_timeout: Duration,
    statement_timeout: Duration,
    idle_in_transaction: Duration,
    client_check_interval: Duration,
}

/// Session limits the server could not enforce as asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresSessionLimitsError {
    /// PostgreSQL reads zero as "no limit".
    #[error("{setting} is zero, which disables the limit")]
    Zero {
        /// The PostgreSQL setting.
        setting: &'static str,
    },
    /// The server counts these settings in milliseconds.
    #[error("{setting} is not a whole number of milliseconds")]
    FractionalMillisecond {
        /// The PostgreSQL setting.
        setting: &'static str,
    },
    /// The server's largest value is `i32::MAX` milliseconds.
    #[error("{setting} exceeds the server's largest value")]
    TooLong {
        /// The PostgreSQL setting.
        setting: &'static str,
        /// Why the value does not fit.
        #[source]
        source: core::num::TryFromIntError,
    },
    /// The statement would always end before its lock wait did.
    #[error(
        "lock_timeout {lock_timeout:?} is not shorter than statement_timeout {statement_timeout:?}"
    )]
    LockNotShorterThanStatement {
        /// The rejected lock wait.
        lock_timeout: Duration,
        /// The statement limit it must stay below.
        statement_timeout: Duration,
    },
}

fn check(setting: &'static str, limit: Duration) -> Result<(), PostgresSessionLimitsError> {
    if limit.is_zero() {
        return Err(PostgresSessionLimitsError::Zero { setting });
    }
    if !limit.subsec_nanos().is_multiple_of(NANOS_PER_MILLI) {
        return Err(PostgresSessionLimitsError::FractionalMillisecond { setting });
    }
    i32::try_from(limit.as_millis())
        .map(|_| ())
        .map_err(|source| PostgresSessionLimitsError::TooLong { setting, source })
}

impl PostgresSessionLimits {
    /// # Errors
    /// Rejects a zero value for any limit (PostgreSQL reads zero as "no
    /// limit"), a value that is not a whole number of milliseconds or exceeds
    /// `i32::MAX` of them, and a `lock_timeout` that is not shorter than
    /// `statement_timeout`.
    pub fn new(
        lock_timeout: Duration,
        statement_timeout: Duration,
        idle_in_transaction: Duration,
        client_check_interval: Duration,
    ) -> Result<Self, PostgresSessionLimitsError> {
        let limits = Self {
            lock_timeout,
            statement_timeout,
            idle_in_transaction,
            client_check_interval,
        };
        limits
            .settings()
            .into_iter()
            .try_for_each(|(setting, limit)| check(setting, limit))?;
        if lock_timeout >= statement_timeout {
            return Err(PostgresSessionLimitsError::LockNotShorterThanStatement {
                lock_timeout,
                statement_timeout,
            });
        }
        Ok(limits)
    }

    /// Lock wait 1 s, statement 2.5 s, idle in transaction 30 s, client check
    /// every 1 s. Combined with `PostgresPoolConfig::standard()`'s 1.5 s
    /// `acquire_timeout`, worst-case serial `acquire + statement` is `4.0 s`,
    /// ending strictly before a 5 s caller deadline gives up.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            lock_timeout: Duration::from_secs(1),
            statement_timeout: Duration::from_millis(2_500),
            idle_in_transaction: Duration::from_secs(30),
            client_check_interval: Duration::from_secs(1),
        }
    }

    const fn settings(self) -> [(&'static str, Duration); 4] {
        [
            (LOCK_TIMEOUT, self.lock_timeout),
            (STATEMENT_TIMEOUT, self.statement_timeout),
            (IDLE_IN_TRANSACTION, self.idle_in_transaction),
            (CLIENT_CHECK_INTERVAL, self.client_check_interval),
        ]
    }

    /// Set each limit this session leaves disabled; a configured one stays.
    ///
    /// Call this from `after_connect` of a pool you pass to
    /// [`PostgresStore::from_pool`](crate::PostgresStore::from_pool), which
    /// refuses a session without limits.
    ///
    /// # Errors
    /// Returns the error of the `SELECT` that applies the settings.
    pub async fn apply(self, connection: &mut PgConnection) -> Result<(), sqlx::Error> {
        raise(connection, self.guards()).await
    }

    fn guards(self) -> impl Iterator<Item = Guard> {
        self.settings()
            .into_iter()
            .map(|(name, limit)| Guard::limit(name, limit))
    }
}

impl Default for PostgresSessionLimits {
    fn default() -> Self {
        Self::standard()
    }
}

/// A setting, the value that makes it unsafe, and its replacement.
struct Guard {
    name: &'static str,
    unsafe_value: &'static str,
    safe_value: String,
}

impl Guard {
    /// An asynchronous commit is acknowledged before it is durable.
    fn durable_commit() -> Self {
        Self {
            name: "synchronous_commit",
            unsafe_value: "off",
            safe_value: "on".to_owned(),
        }
    }

    fn limit(name: &'static str, limit: Duration) -> Self {
        Self {
            name,
            unsafe_value: DISABLED,
            safe_value: format!("{}ms", limit.as_millis()),
        }
    }
}

async fn raise(
    connection: &mut PgConnection,
    guards: impl IntoIterator<Item = Guard>,
) -> Result<(), sqlx::Error> {
    let mut names = Vec::new();
    let mut unsafe_values = Vec::new();
    let mut safe_values = Vec::new();
    for guard in guards {
        names.push(guard.name);
        unsafe_values.push(guard.unsafe_value);
        safe_values.push(guard.safe_value);
    }
    sqlx::query(RAISE_SQL)
        .bind(names)
        .bind(unsafe_values)
        .bind(safe_values)
        .execute(connection)
        .await?;
    Ok(())
}

/// What the adapter guarantees about every session it opens itself.
#[derive(Clone, Copy)]
pub enum SessionProfile {
    /// Store calls: durable commits and every limit.
    Runtime(PostgresSessionLimits),
    /// Schema changes can run far longer than a store call, so only durable
    /// commits and a bounded idle transaction.
    Migration,
}

impl SessionProfile {
    pub async fn apply(self, connection: &mut PgConnection) -> Result<(), sqlx::Error> {
        let limits = match self {
            Self::Runtime(limits) => limits.guards().collect::<Vec<_>>(),
            Self::Migration => vec![Guard::limit(
                IDLE_IN_TRANSACTION,
                PostgresSessionLimits::standard().idle_in_transaction,
            )],
        };
        raise(
            connection,
            core::iter::once(Guard::durable_commit()).chain(limits),
        )
        .await
    }
}

/// Refuse a session that leaves any limit disabled.
pub async fn validate(connection: &mut PgConnection) -> Result<(), PostgresError> {
    let names = PostgresSessionLimits::standard()
        .settings()
        .map(|(name, _limit)| name);
    let disabled: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_catalog.current_setting(name) OPERATOR(pg_catalog.=) $2 \
         FROM pg_catalog.unnest($1::pg_catalog.text[]) WITH ORDINALITY AS asked(name, ordinal) \
         ORDER BY ordinal",
    )
    .bind(names.as_slice())
    .bind(DISABLED)
    .fetch_all(connection)
    .await
    .map_err(PostgresError::Sqlx)?;
    names
        .into_iter()
        .zip(disabled)
        .find_map(|(setting, unlimited)| unlimited.then_some(setting))
        .map_or(Ok(()), |setting| {
            Err(PostgresError::SessionLimits { setting })
        })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);
    const LARGEST: Duration = Duration::from_millis(2_147_483_647);

    /// `limit` in each position, the others valid. A lock limit needs a longer
    /// statement limit and the reverse.
    fn in_each_position(
        limit: Duration,
    ) -> [Result<PostgresSessionLimits, PostgresSessionLimitsError>; 4] {
        let second = Duration::from_secs(1);
        [
            PostgresSessionLimits::new(limit, LARGEST, second, second),
            PostgresSessionLimits::new(MS, limit, second, second),
            PostgresSessionLimits::new(MS, second, limit, second),
            PostgresSessionLimits::new(MS, second, second, limit),
        ]
    }

    const SETTINGS: [&str; 4] = [
        LOCK_TIMEOUT,
        STATEMENT_TIMEOUT,
        IDLE_IN_TRANSACTION,
        CLIENT_CHECK_INTERVAL,
    ];

    #[test]
    fn zero_session_limit_is_rejected() {
        for (outcome, setting) in in_each_position(Duration::ZERO).into_iter().zip(SETTINGS) {
            assert_eq!(outcome, Err(PostgresSessionLimitsError::Zero { setting }));
        }
    }

    #[test]
    fn fraction_of_a_millisecond_is_rejected() {
        for limit in [Duration::from_micros(999), MS + Duration::from_nanos(1)] {
            for (outcome, setting) in in_each_position(limit).into_iter().zip(SETTINGS) {
                assert_eq!(
                    outcome,
                    Err(PostgresSessionLimitsError::FractionalMillisecond { setting })
                );
            }
        }
    }

    #[test]
    fn one_millisecond_is_the_shortest_limit() {
        let limits = PostgresSessionLimits::new(MS, 2 * MS, MS, MS).unwrap();
        assert_eq!(
            limits.settings().map(|(_, limit)| limit),
            [MS, 2 * MS, MS, MS]
        );
    }

    #[test]
    fn largest_server_value_is_accepted_and_the_next_is_not() {
        assert!(PostgresSessionLimits::new(MS, LARGEST, LARGEST, LARGEST).is_ok());
        for (outcome, setting) in in_each_position(LARGEST + MS).into_iter().zip(SETTINGS) {
            assert!(matches!(
                outcome,
                Err(PostgresSessionLimitsError::TooLong { setting: rejected, .. })
                    if rejected == setting
            ));
        }
    }

    #[test]
    fn lock_limit_must_be_shorter_than_the_statement_limit() {
        let second = Duration::from_secs(1);
        assert!(
            PostgresSessionLimits::new(Duration::from_millis(999), second, second, second).is_ok()
        );
        assert_eq!(
            PostgresSessionLimits::new(second, second, second, second),
            Err(PostgresSessionLimitsError::LockNotShorterThanStatement {
                lock_timeout: second,
                statement_timeout: second,
            })
        );
    }

    #[test]
    fn standard_limits_end_before_a_five_second_caller_gives_up() {
        let millis = Duration::from_millis;
        assert_eq!(
            PostgresSessionLimits::standard()
                .settings()
                .map(|(_, limit)| limit),
            [millis(1_000), millis(2_500), millis(30_000), millis(1_000)]
        );
    }

    #[test]
    fn standard_limits_pass_their_own_validation() {
        let PostgresSessionLimits {
            lock_timeout,
            statement_timeout,
            idle_in_transaction,
            client_check_interval,
        } = PostgresSessionLimits::standard();
        assert_eq!(
            PostgresSessionLimits::new(
                lock_timeout,
                statement_timeout,
                idle_in_transaction,
                client_check_interval,
            ),
            Ok(PostgresSessionLimits::default())
        );
    }
}
