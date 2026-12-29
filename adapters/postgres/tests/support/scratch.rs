//! A migrated database of its own, for tests that change its shape or settings.

use mnesis_postgres::PostgresStore;
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, PgPool};

use super::{database, limits};

pub struct Scratch {
    name: String,
    /// Administrative sessions of the scratch database.
    pub control: PgPool,
    pub options: PgConnectOptions,
    server: PgPool,
}

impl Scratch {
    /// Replaces what an interrupted run left behind, so `test` must be unique
    /// to one test. `None` without a live database.
    pub async fn create(test: &str) -> Option<Self> {
        let address: PgConnectOptions = database::url()?.parse().unwrap();
        let name = format!("mnesis_scratch_{test}");
        let server = limits::pool_options()
            .max_connections(1)
            .connect_with(address.clone())
            .await
            .unwrap();
        drop_database(&server, &name).await;
        // The name is a constant of the calling test, not input.
        sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&server)
            .await
            .unwrap();
        let options = address.database(&name);
        let control = limits::pool_options()
            .max_connections(4)
            .connect_with(options.clone())
            .await
            .unwrap();
        PostgresStore::migrate(&control).await.unwrap();
        Some(Self {
            name,
            control,
            options,
            server,
        })
    }

    pub async fn remove(self) {
        self.control.close().await;
        drop_database(&self.server, &self.name).await;
        self.server.close().await;
    }
}

async fn drop_database(server: &PgPool, name: &str) {
    sqlx::raw_sql(AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {name} WITH (FORCE)"
    )))
    .execute(server)
    .await
    .unwrap();
}
