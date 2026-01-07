use crate::worker_manager::worker::WorkerJobState;
use sqlx::PgPool;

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
        running: running_jobs as u32,
        failed: failed_jobs as u32,
        completed: completed_jobs as u32,
    })
}
