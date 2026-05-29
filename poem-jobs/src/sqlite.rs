use crate::{PoemJobsError, Result};
use exn::ResultExt;
use sqlx::{Executor, SqlitePool, sqlite::SqlitePoolOptions};

const MIGRATION_0001: &str = include_str!("../migrations//20260529034341_create_poem_jobs.sql");

#[derive(Debug, Clone)]
pub struct SqliteBackend {
    pool: SqlitePool,
}

impl SqliteBackend {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await
            .or_raise(|| PoemJobsError::new("failed to connect sqlite"))?;

        Ok(Self { pool })
    }

    #[must_use]
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    #[must_use]
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn migrate(&self) -> Result<()> {
        self.pool
            .execute(MIGRATION_0001)
            .await
            .or_raise(|| PoemJobsError::new("failed to execute migrate"))?;

        Ok(())
    }
}
