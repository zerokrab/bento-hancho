use crate::db::{DbError, SQLiteDB};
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

impl SQLiteDB {
    pub(crate) async fn new_stark_job(
        &self,
        job: &StarkJobEntry,
        internal_id: Option<String>,
    ) -> Result<(), DbError> {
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

        if let Some(internal_id) = internal_id {
            self.new_job_mapping(&job.id, &internal_id).await?;
        }

        Ok(())
    }

    pub(crate) async fn new_job_mapping(
        &self,
        job_id: &str,
        internal_id: &str,
    ) -> Result<(), DbError> {
        sqlx::query("INSERT INTO job_mappings (job_id, internal_id) VALUES ($1, $2)")
            .bind(job_id)
            .bind(internal_id)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub(crate) async fn get_job(&self, job_id: String) -> Result<StarkJobEntry, DbError> {
        let res: Option<StarkJobEntry> = sqlx::query_as("SELECT * FROM jobs WHERE id = $1")
            .bind(job_id.clone())
            .fetch_optional(&self.pool)
            .await?;

        if let Some(job) = res {
            Ok(job)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }
}
