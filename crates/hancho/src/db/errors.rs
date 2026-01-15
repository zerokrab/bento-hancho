use crate::db::types::{BentoUuid, JobRequestId};
use thiserror::Error;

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

    #[error("Job request {0} not found")]
    JobRequestNotFound(JobRequestId),

    #[error("Worker job {0} not found")]
    WorkerJobNotFound(BentoUuid),

    #[error("Duplicate job id {0}")]
    DuplicateJobRequestId(JobRequestId),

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
