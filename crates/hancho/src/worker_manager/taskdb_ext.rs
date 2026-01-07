use serde::Deserialize;
use sqlx::PgPool;

#[derive(Debug, Deserialize, Clone, Default)]
pub struct WorkerJobState {
    pub(crate) running_jobs: u32,
    pub(crate) completed_jobs: u32,
    pub(crate) failed_jobs: u32,
}

pub async fn get_job_counts(pool: &PgPool) -> Result<WorkerJobState, anyhow::Error> {
    let running_jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = 'running'")
        .fetch_one(pool)
        .await?;

    let failed_jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = 'failed'")
        .fetch_one(pool)
        .await?;

    let completed_jobs: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = 'completed'")
            .fetch_one(pool)
            .await?;

    Ok(WorkerJobState {
        running_jobs: running_jobs as u32,
        failed_jobs: failed_jobs as u32,
        completed_jobs: completed_jobs as u32,
    })
}
