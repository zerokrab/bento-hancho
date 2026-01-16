use crate::db::types::BentoUuid;
use crate::metrics::worker::{WorkerMetrics, sqlx_execute_with_metrics};
use crate::worker_registry::worker::WorkerJobState;
use anyhow::Context;
use anyhow::Result;
use sqlx::PgPool;
use std::sync::Arc;
use taskdb::JobState;
use thiserror::Error;
use uuid::Uuid;
use workflow_common::ExecutorResp;

const DEFAULT_USER_ID: &str = "";
const MAX_RETRIES: usize = 5;

#[derive(Error, Debug)]
pub enum BentoTaskDbErr {
    #[error("Failed to connect to worker taskdb")]
    ConnectionFailed,
    #[error("sqlx error: {0}")]
    SqlxError(sqlx::Error),
    #[error("Internal error: {0}")]
    InternalErr(anyhow::Error),
}

impl From<sqlx::Error> for BentoTaskDbErr {
    fn from(e: sqlx::Error) -> Self {
        BentoTaskDbErr::SqlxError(e)
    }
}

impl From<anyhow::Error> for BentoTaskDbErr {
    fn from(e: anyhow::Error) -> Self {
        BentoTaskDbErr::InternalErr(e)
    }
}

pub trait BentoTaskDB {
    async fn get_job_state(&self, job_id: &BentoUuid) -> Result<JobState, BentoTaskDbErr>;
    async fn get_job_counts(&self) -> Result<WorkerJobState, BentoTaskDbErr>;
    async fn get_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, BentoTaskDbErr>;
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

impl TaskDbPool {
    async fn with_retry<F, Fut, T>(&self, mut op: F) -> Result<T, BentoTaskDbErr>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, BentoTaskDbErr>>,
    {
        let mut attempts = 0;

        loop {
            attempts += 1;
            match op().await {
                Ok(res) => {
                    return Ok(res);
                }
                Err(e) => {
                    if attempts >= MAX_RETRIES {
                        return Err(BentoTaskDbErr::ConnectionFailed);
                    } else {
                        tracing::warn!("Failed to connect to taskdb, retrying (err={})", e);
                    }
                }
            }
        }
    }

    async fn get_job_count(&self, state: JobState) -> Result<i64, BentoTaskDbErr> {
        let res: Result<i64, sqlx::Error> = sqlx_execute_with_metrics(
            sqlx::query_scalar("SELECT COUNT(*) FROM jobs WHERE state = $1")
                .bind(state)
                .fetch_one(&self.pool),
            self.metrics.clone(),
            &self.worker_id,
        )
        .await;

        match res {
            Ok(count) => Ok(count),
            Err(e) => Err(BentoTaskDbErr::SqlxError(e)),
        }
    }
}

impl BentoTaskDB for TaskDbPool {
    async fn get_job_state(&self, job_id: &BentoUuid) -> Result<JobState, BentoTaskDbErr> {
        let job_id = Uuid::parse_str(job_id).expect("Failed to parse UUID");

        self.with_retry(|| async move {
            let res: Result<JobState, sqlx::Error> = sqlx_execute_with_metrics(
                sqlx::query_scalar("SELECT state FROM jobs WHERE id = $1 AND user_id = $2")
                    .bind(&job_id)
                    .bind(DEFAULT_USER_ID)
                    .fetch_one(&self.pool),
                self.metrics.clone(),
                &self.worker_id,
            )
            .await;

            return match res {
                Ok(state) => Ok(state),
                Err(e) => Err(BentoTaskDbErr::SqlxError(e)),
            };
        })
        .await
    }

    async fn get_job_counts(&self) -> Result<WorkerJobState, BentoTaskDbErr> {
        let running_jobs = self
            .with_retry(move || self.get_job_count(JobState::Running))
            .await?;

        let failed_jobs = self
            .with_retry(move || self.get_job_count(JobState::Failed))
            .await?;

        let done_jobs = self
            .with_retry(move || self.get_job_count(JobState::Done))
            .await?;

        Ok(WorkerJobState {
            running: running_jobs as u32,
            failed: failed_jobs as u32,
            done: done_jobs as u32,
        })
    }

    // Modified from https://github.com/boundless-xyz/boundless/blob/095308eac91bebd151326d205e4b936a720a18a9/bento/crates/api/src/helpers.rs#L94-L103
    // TODO: Add retry logic here
    async fn get_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, BentoTaskDbErr> {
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
