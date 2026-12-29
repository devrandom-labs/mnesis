//! Pools whose sessions `PostgresStore::from_pool` accepts.

use mnesis_postgres::PostgresSessionLimits;
use sqlx::postgres::PgPoolOptions;

/// Fresh options that apply the standard limits to each connection. A later
/// `after_connect` replaces this one, so it must apply them itself.
pub fn pool_options() -> PgPoolOptions {
    PgPoolOptions::new().after_connect(|connection, _metadata| {
        Box::pin(PostgresSessionLimits::standard().apply(connection))
    })
}
