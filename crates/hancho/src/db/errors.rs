use crate::db::types::{BentoUuid, JobRequestId};
use thiserror::Error;

// `DuplicateJobRequestId` and `WorkerAlreadyExists` were removed; they were never constructed in the codebase.
#[derive(Error, Debug)]
pub enum HanchoDbErr {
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

    #[error("Worker {0} not found")]
    WorkerNotFound(String),

    #[error("Unexpected error: {0}")]
    UnexpectedError(String),
}

impl From<sqlx::Error> for HanchoDbErr {
    fn from(e: sqlx::Error) -> Self {
        if let sqlx::Error::Database(ref db_err) = e {
            let msg = db_err.message().to_string();
            if msg.contains("database is locked") {
                return Self::SqlDatabaseLocked(anyhow::anyhow!(msg));
            }
            if db_err.is_unique_violation() {
                return Self::SqlUniqueViolation(e);
            }
        }
        match e {
            sqlx::Error::PoolTimedOut => Self::SqlPoolTimedOut(e),
            _ => Self::SqlErr(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::HanchoDbErr;
    use crate::db::HanchoSQLiteDB;
    use crate::db::types::{BentoJobState, JobParams, JobRequest, JobStatus, ProofType};
    use sqlx::SqlitePool;
    use sqlx::error::{DatabaseError, ErrorKind};
    use sqlx::types::Json;
    use std::fmt;

    #[derive(Debug)]
    struct DatabaseLockedTestErr;

    impl fmt::Display for DatabaseLockedTestErr {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("database is locked")
        }
    }

    impl std::error::Error for DatabaseLockedTestErr {}

    impl DatabaseError for DatabaseLockedTestErr {
        fn message(&self) -> &str {
            "database is locked"
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }
    }

    #[test]
    fn from_sqlx_maps_database_locked_message() {
        let e = sqlx::Error::database(DatabaseLockedTestErr);
        let converted = HanchoDbErr::from(e);
        assert!(matches!(converted, HanchoDbErr::SqlDatabaseLocked(_)));
    }

    #[test]
    fn from_sqlx_maps_pool_timed_out() {
        let e = sqlx::Error::PoolTimedOut;
        let converted = HanchoDbErr::from(e);
        assert!(matches!(converted, HanchoDbErr::SqlPoolTimedOut(_)));
    }

    #[test]
    fn from_sqlx_maps_other_errors_to_sql_err() {
        let e = sqlx::Error::RowNotFound;
        let converted = HanchoDbErr::from(e);
        assert!(matches!(
            converted,
            HanchoDbErr::SqlErr(sqlx::Error::RowNotFound)
        ));
    }

    #[sqlx::test]
    async fn from_sqlx_maps_unique_violation(pool: SqlitePool) -> anyhow::Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let request = JobRequest {
            id: "dup-id".to_string(),
            user_id: String::new(),
            state: BentoJobState::Running,
            created_at: chrono::DateTime::default(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: JobParams::Stark {
                image_id: String::new(),
                input_id: String::new(),
                assumptions: Json::default(),
                exec_only: false,
                exec_cycle_limit: None,
            },
            status: JobStatus::Stark {
                status: BentoJobState::Running,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        };
        db.insert_job_request(&request).await?;
        let err = db.insert_job_request(&request).await.unwrap_err();
        assert!(matches!(err, HanchoDbErr::SqlUniqueViolation(_)));
        Ok(())
    }
}
