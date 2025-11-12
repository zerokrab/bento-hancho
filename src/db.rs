use crate::cluster_manager::ClusterId;
use axum::async_trait;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use std::path::PathBuf;
use std::str::FromStr;
use taskdb::JobState;
use thiserror::Error;
use uuid::Uuid;

#[derive(Error, Debug)]
pub enum DbError {
    #[error("SQL error {0}")]
    SqlErr(sqlx::Error),

    #[error("SQL Database locked {0}")]
    SqlDatabaseLocked(anyhow::Error),

    #[error("SQL Unique violation {0}")]
    SqlUniqueViolation(sqlx::Error),

    #[error("SQL Pool timed out {0}")]
    SqlPoolTimedOut(sqlx::Error),

    #[error("SQL Migration error")]
    MigrateErr(#[from] sqlx::migrate::MigrateError),

    #[error("Job {0} not found")]
    JobNotFound(String),

    #[error("Cluster {0} not found")]
    ClusterNotFound(u32),
}

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct JobEntry {
    pub id: String,
    pub cluster_id: u32,
    pub state: JobState,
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

#[async_trait]
pub trait ManagerDb {
    async fn new_job(
        &self,
        job_id: String,
        cluster_id: ClusterId,
        state: &JobState,
    ) -> Result<(), DbError>;
    async fn get_job(&self, job_id: String) -> Result<JobEntry, DbError>;
    async fn get_cluster_jobs(&self, cluster_id: ClusterId) -> Result<Vec<JobEntry>, DbError>;

    async fn update_job_state(&self, job_id: String, job_state: &JobState) -> Result<(), DbError>;
    async fn remove_job(&self, job_id: String) -> Result<(), DbError>;
}

#[derive(Clone)]
pub struct SQLiteDB {
    pool: SqlitePool,
}

impl SQLiteDB {
    pub async fn new(db_path: PathBuf) -> Result<SQLiteDB, DbError> {
        let opts = SqliteConnectOptions::from_str(&db_path.to_string_lossy())?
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

        Ok(SQLiteDB { pool })
    }

    pub async fn from(pool: &SqlitePool) -> Result<SQLiteDB, DbError> {
        Ok(SQLiteDB { pool: pool.clone() })
    }
}

#[async_trait]
impl ManagerDb for SQLiteDB {
    async fn new_job(
        &self,
        job_id: String,
        cluster_id: ClusterId,
        state: &JobState,
    ) -> Result<(), DbError> {
        sqlx::query("INSERT INTO jobs (id, cluster_id, state) VALUES ($1, $2, $3)")
            .bind(job_id)
            .bind(cluster_id)
            .bind(state)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn get_job(&self, job_id: String) -> Result<JobEntry, DbError> {
        let res: Option<JobEntry> = sqlx::query_as("SELECT * FROM jobs WHERE id = $1")
            .bind(job_id.clone())
            .fetch_optional(&self.pool)
            .await?;

        if let Some(job) = res {
            Ok(job)
        } else {
            Err(DbError::JobNotFound(job_id))
        }
    }

    async fn get_cluster_jobs(&self, cluster_id: ClusterId) -> Result<Vec<JobEntry>, DbError> {
        let res = sqlx::query_as("SELECT * FROM jobs WHERE cluster_id = $1")
            .bind(cluster_id)
            .fetch_all(&self.pool)
            .await?;

        Ok(res)
    }

    async fn update_job_state(&self, job_id: String, job_state: &JobState) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE jobs SET state = $1 WHERE id = $2")
            .bind(job_state)
            .bind(job_id.clone())
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::JobNotFound(job_id));
        }

        Ok(())
    }

    async fn remove_job(&self, job_id: String) -> Result<(), DbError> {
        sqlx::query("DELETE FROM jobs WHERE id = $1")
            .bind(job_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test]
    async fn create_job(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();
        let job_id = String::from("test");

        db.new_job(job_id.clone(), 1, &JobState::Running)
            .await
            .unwrap();

        let job = db.get_job(job_id.clone()).await.unwrap();
        assert_eq!(job.state, JobState::Running);
        assert_eq!(job.cluster_id, 1);

        db.update_job_state(job_id.clone(), &JobState::Done)
            .await
            .unwrap();

        let job = db.get_job(job_id).await.unwrap();
        assert_eq!(job.state, JobState::Done);
        assert_eq!(job.cluster_id, 1);
    }
}
