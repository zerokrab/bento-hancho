use crate::db::{DbError, HanchoDB};
use taskdb::JobState;

#[derive(sqlx::Type, Clone, Copy, Debug, PartialEq)]
pub enum CompressType {
    None,
    Groth16,
    Blake3Groth16,
}

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct SnarkJobEntry {
    pub id: String,
    pub session_id: String,
    pub compression_type: CompressType,
    pub worker_id: String,
    pub state: JobState,
    pub last_update: Option<String>,
    pub retries: u32,
}

impl HanchoDB {
    pub async fn new_snark_job(&self, job: &SnarkJobEntry) -> Result<(), DbError> {
        let res = sqlx::query("SELECT * FROM snark_jobs WHERE id = $1")
            .bind(&job.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::DuplicateJobId(job.id.clone()));
        }

        sqlx::query("INSERT INTO jobs (id, session_id, worker_id, state, last_update, retries) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
            .bind(&job.id)
            .bind(&job.session_id)
            .bind(&job.worker_id)
            .bind(&job.state)
            .bind(&job.last_update)
            .bind(job.retries)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn get_snark_job(&self, job_id: &str) -> Result<SnarkJobEntry, DbError> {
        let res: Option<SnarkJobEntry> = sqlx::query_as("SELECT * FROM jobs WHERE id = $1")
            .bind(&job_id)
            .fetch_optional(&self.pool)
            .await?;

        if let Some(job) = res {
            Ok(job)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    pub async fn update_snark_job_status(
        &self,
        job_id: &str,
        state: JobState,
    ) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE snark_job SET state = $1 WHERE id = $2")
            .bind(&state)
            .bind(&job_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::JobNotFound(job_id.to_string()));
        }

        Ok(())
    }
}
