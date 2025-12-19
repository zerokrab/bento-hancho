use crate::db::{DbError, HanchoDB};
use taskdb::JobState;

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct StarkJobEntry {
    pub id: String,
    pub image_id: String,
    pub input_id: String,
    pub exec_only: bool,
    pub worker_id: String,
    pub state: JobState,
    pub last_update: Option<String>,
    pub retries: u32,
}

impl HanchoDB {
    pub(crate) async fn new_stark_job(&self, job: &StarkJobEntry) -> Result<(), DbError> {
        let res = sqlx::query("SELECT * FROM stark_jobs WHERE id = $1")
            .bind(&job.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::DuplicateJobId(job.id.clone()));
        }

        sqlx::query("INSERT INTO jobs (id, image_id, input_id, exec_only, worker_id, state, last_update, retries) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
            .bind(&job.id)
            .bind(&job.image_id)
            .bind(&job.input_id)
            .bind(job.exec_only)
            .bind(&job.worker_id)
            .bind(&job.state)
            .bind(&job.last_update)
            .bind(job.retries)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub(crate) async fn get_stark_job(&self, job_id: &str) -> Result<StarkJobEntry, DbError> {
        let res: Option<StarkJobEntry> = sqlx::query_as("SELECT * FROM jobs WHERE id = $1")
            .bind(&job_id)
            .fetch_optional(&self.pool)
            .await?;

        if let Some(job) = res {
            Ok(job)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    pub async fn update_stark_job_status(
        &self,
        job_id: &str,
        state: JobState,
    ) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE stark_job SET state = $1 WHERE id = $2")
            .bind(&state)
            .bind(job_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::JobNotFound(job_id.to_string()));
        }

        Ok(())
    }
}
