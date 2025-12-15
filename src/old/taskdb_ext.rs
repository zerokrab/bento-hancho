use crate::db::{DbError, JobEntry};
use sqlx::PgPool;
use taskdb::JobState;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
pub struct TaskDbJob {
    pub(crate) id: Uuid,
    pub(crate) state: JobState,
}

pub async fn get_all_running_jobs(
    pool: &PgPool,
    api_key: String,
) -> Result<Vec<TaskDbJob>, DbError> {
    let res: Vec<TaskDbJob> = sqlx::query_as("SELECT id, state FROM jobs WHERE user_id = $1")
        .bind(api_key)
        .fetch_all(pool)
        .await?;

    Ok(res)
}
