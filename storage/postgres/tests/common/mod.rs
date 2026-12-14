//! Common utilities for Postgres storage tests

use ankurah::Component;
use ankurah_storage_postgres::Postgres;
use anyhow::Result;
use bb8_postgres::PostgresConnectionManager;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::{postgres, testcontainers::runners::AsyncRunner};
use tracing::Level;

// Re-export proto for tests that need Attested, Event, etc.
pub use ankurah::proto;

/// PostgreSQL connection pool retained by inspection-oriented integration
/// tests.
pub type TestPool = bb8::Pool<PostgresConnectionManager<tokio_postgres::NoTls>>;

/// Album model used by multiple postgres tests
#[derive(Component, Debug, Serialize, Deserialize)]
pub struct Album {
    pub name: String,
    pub year: String,
}

// Initialize tracing for tests
#[ctor::ctor]
fn init_tracing() {
    if let Ok(level) = std::env::var("LOG_LEVEL") {
        tracing_subscriber::fmt().with_max_level(Level::from_str(&level).unwrap()).with_test_writer().init();
    } else {
        tracing_subscriber::fmt().with_max_level(Level::INFO).with_test_writer().init();
    }
}

pub async fn create_postgres_container() -> Result<(ContainerAsync<postgres::Postgres>, Postgres)> {
    let (container, storage_engine, _pool) = create_postgres_container_with_pool().await?;
    Ok((container, storage_engine))
}

/// Start a test PostgreSQL server and retain a pool for inspecting the
/// engine-private physical schema.
pub async fn create_postgres_container_with_pool() -> Result<(ContainerAsync<postgres::Postgres>, Postgres, TestPool)> {
    create_postgres_container_with_locale("C").await
}

/// Select a database locale explicitly when testing the ordering contract.
pub async fn create_postgres_container_with_locale(locale: &str) -> Result<(ContainerAsync<postgres::Postgres>, Postgres, TestPool)> {
    let container: ContainerAsync<postgres::Postgres> = postgres::Postgres::default()
        .with_db_name("ankurah")
        .with_user("postgres")
        .with_password("postgres")
        .with_init_sql(include_str!("../pg_init.sql").to_string().into_bytes())
        .with_env_var("POSTGRES_INITDB_ARGS", format!("--locale={locale} --encoding=UTF8"))
        .start()
        .await
        .unwrap();

    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(5432).await?;
    let manager = PostgresConnectionManager::new_from_stringlike(
        format!("host={host} port={port} user=postgres password=postgres dbname=ankurah"),
        tokio_postgres::NoTls,
    )?;
    let pool = bb8::Pool::builder().build(manager).await?;

    let storage_engine = Postgres::new(pool.clone()).await?;

    Ok((container, storage_engine, pool))
}
