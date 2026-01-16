use crate::db::types::BentoUuid;
use crate::metrics::worker::{WorkerMetrics, sqlx_execute_with_metrics};
use crate::worker_registry::worker::WorkerJobState;
use anyhow::Context;
use anyhow::Result;
use sqlx::PgPool;
use std::sync::Arc;
use taskdb::JobState;
use uuid::Uuid;
use workflow_common::ExecutorResp;

const DEFAULT_USER_ID: &str = "";

pub trait BentoTaskDB {
    async fn get_job_state(&self, job_id: &BentoUuid) -> Result<JobState>;
    async fn get_job_counts(&self) -> Result<WorkerJobState>;
    async fn get_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp>;
}

#[derive(Clone)]
pub struct TaskDbPool {
    worker_id: String,
    pool: PgPool,
    metrics: Option<Arc<WorkerMetrics>>,
}

impl TaskDbPool {
    pub fn new(worker_id: String, pool: PgPool, metrics: Option<Arc<WorkerMetrics>>) -> Self {
        Self {
            worker_id,
            pool,
            metrics,
        }
    }
}

impl BentoTaskDB for TaskDbPool {
    async fn get_job_state(&self, job_id: &BentoUuid) -> Result<JobState> {
        let job_id = Uuid::parse_str(job_id)?;

        let row: JobState = sqlx_execute_with_metrics(
            sqlx::query_scalar("SELECT state FROM jobs WHERE id = $1 AND user_id = $2")
                .bind(&job_id)
                .bind(DEFAULT_USER_ID)
                .fetch_one(&self.pool),
            self.metrics.clone(),
            &self.worker_id,
        )
        .await?;

        Ok(row)
    }

    async fn get_job_counts(&self) -> Result<WorkerJobState> {
        let running_jobs: i64 = sqlx_execute_with_metrics(
            sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = 'running'")
                .fetch_one(&self.pool),
            self.metrics.clone(),
            &self.worker_id,
        )
        .await?;

        let failed_jobs: i64 = sqlx_execute_with_metrics(
            sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = 'failed'")
                .fetch_one(&self.pool),
            self.metrics.clone(),
            &self.worker_id,
        )
        .await?;

        let completed_jobs: i64 = sqlx_execute_with_metrics(
            sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = 'completed'")
                .fetch_one(&self.pool),
            self.metrics.clone(),
            &self.worker_id,
        )
        .await?;

        Ok(WorkerJobState {
            running: running_jobs as u32,
            failed: failed_jobs as u32,
            completed: completed_jobs as u32,
        })
    }

    // Modified from https://github.com/boundless-xyz/boundless/blob/095308eac91bebd151326d205e4b936a720a18a9/bento/crates/api/src/helpers.rs#L94-L103
    async fn get_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp> {
        let uuid = Uuid::parse_str(job_id).context("Unable to parse job id as uuid")?;

        let res: sqlx::types::Json<ExecutorResp> = sqlx_execute_with_metrics(
            sqlx::query_scalar("SELECT output FROM tasks WHERE job_id = $1 AND task_id = 'init'")
                .bind(uuid)
                .fetch_one(&self.pool),
            self.metrics.clone(),
            &self.worker_id,
        )
        .await
        .context("Failed to get task output as exec response")?;

        Ok(res.0)
    }
}
