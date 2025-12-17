use crate::db::{DbError, SQLiteDB};
use taskdb::JobState;
use workflow_common::CompressType;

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

impl SQLiteDB {
    pub async fn new_snark_job(
        &self,
        job: &SnarkJobEntry,
        internal_id: Option<String>,
    ) -> Result<(), DbError> {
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

        if let Some(internal_id) = internal_id {
            self.new_job_mapping(&job.id, &internal_id).await?;
        }

        Ok(())
    }
}
