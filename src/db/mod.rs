use anyhow::Result;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use sqlx::types::chrono::Utc;
use std::str::FromStr;
use taskdb::JobState;
use thiserror::Error;

pub mod snark_jobs;
pub mod stark_jobs;
pub mod workers;

#[derive(Error, Debug)]
pub enum DbError {
    #[error("SQL Migration error")]
    MigrateErr(#[from] sqlx::migrate::MigrateError),

    #[error("SQL error {0}")]
    SqlErr(sqlx::Error),

    #[error("SQL Database locked {0}")]
    SqlDatabaseLocked(anyhow::Error),

    #[error("SQL Unique violation {0}")]
    SqlUniqueViolation(sqlx::Error),

    #[error("SQL Pool timed out {0}")]
    SqlPoolTimedOut(sqlx::Error),

    #[error("Job {0} not found")]
    JobNotFound(String),

    #[error("Duplicate job id {0}")]
    DuplicateJobId(String),

    #[error("Worker {0} already exists")]
    WorkerAlreadyExists(String),

    #[error("Worker {0} not found")]
    WorkerNotFound(String),

    #[error("Unexpected error: {0}")]
    UnexpectedError(String),
}

impl From<sqlx::Error> for DbError {
    fn from(e: sqlx::Error) -> Self {
        if let sqlx::Error::Database(ref db_err) = e {
            let msg = db_err.message().to_string();
            if msg.contains("database is locked") {
                return DbError::SqlDatabaseLocked(anyhow::anyhow!(msg));
            }
            if db_err.is_unique_violation() {
                return DbError::SqlUniqueViolation(e);
            }
        }
        match e {
            sqlx::Error::PoolTimedOut => DbError::SqlPoolTimedOut(e),
            _ => DbError::SqlErr(e),
        }
    }
}

#[derive(Clone)]
pub struct HanchoDB {
    pool: SqlitePool,
}

#[derive(sqlx::FromRow, Debug)]
pub struct ExecStats {
    pub image_id: String,
    pub input_id: String,
    pub cycle_count: i32,
    pub segments: i32,
    pub total_cycles: i32,
}

#[derive(sqlx::FromRow, Debug)]
pub struct RetryJobEntry {
    pub id: String,
    pub parent_job: String,
    pub state: JobState,
    pub last_update: Option<String>,
}

impl HanchoDB {
    pub async fn new(db_path: &str) -> Result<HanchoDB, DbError> {
        let opts = SqliteConnectOptions::from_str(db_path)?
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .create_if_missing(true)
            .busy_timeout(std::time::Duration::from_secs(5));

        let pool = SqlitePoolOptions::new()
            // set timeouts to None for sqlite in-memory:
            // https://github.com/launchbadge/sqlx/issues/1647
            .max_lifetime(None)
            .idle_timeout(None)
            .min_connections(1)
            // Limit the DB to a single connection to prevent database-locked
            // this does effectively make the DB single threaded but it should be
            // a non-issue with the low DB contention
            .max_connections(1);

        let pool = pool.connect_with(opts).await?;

        sqlx::migrate!("./migrations").run(&pool).await?;

        Ok(HanchoDB { pool })
    }

    #[cfg(test)]
    pub async fn from(pool: &SqlitePool) -> Result<HanchoDB, DbError> {
        Ok(HanchoDB { pool: pool.clone() })
    }

    async fn new_retry_job(
        &self,
        job_id: String,
        parent_id: String,
        state: JobState,
        last_update: Option<String>,
    ) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO job_retries (id, parent_job, state, last_update) VALUES ($1, $2, $3, $4)",
        )
        .bind(job_id)
        .bind(parent_id)
        .bind(state)
        .bind(last_update)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_retry_jobs(&self, parent_id: String) -> Result<Vec<RetryJobEntry>, DbError> {
        let res: Vec<RetryJobEntry> =
            sqlx::query_as("SELECT * FROM job_retries WHERE parent_job = $1")
                .bind(parent_id.clone())
                .fetch_all(&self.pool)
                .await?;

        Ok(res)
    }

    async fn set_retry_job_state(&self, job_id: String, state: JobState) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE job_retries SET state = $1, last_update = $2 WHERE id = $2")
            .bind(state)
            .bind(job_id.clone())
            .bind(Utc::now())
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::JobNotFound(job_id));
        }

        Ok(())
    }
}
