use crate::db::types::BentoUuid;
use crate::metrics::worker::{WorkerMetrics, sqlx_execute_with_metrics};
use crate::worker_registry::worker::WorkerJobState;
pub(crate) use crate::worker_registry::worker::errors::WorkerErr;
use anyhow::Context;
use anyhow::Result;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use taskdb::JobState;
use uuid::Uuid;
use workflow_common::ExecutorResp;

const DEFAULT_TASKDB_USER_ID: &str = "";
const TASKDB_MAX_RETRIES: usize = 5;

pub trait BentoTaskDB {
    async fn get_job_state(&self, job_id: &BentoUuid) -> Result<JobState, WorkerErr>;
    async fn get_job_counts(&self) -> Result<WorkerJobState, WorkerErr>;
    async fn get_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, WorkerErr>;
}

#[derive(Clone)]
pub struct TaskDbPool {
    worker_id: String,
    url: String,
    pool: PgPool,
    metrics: Option<Arc<WorkerMetrics>>,
}

impl TaskDbPool {
    pub async fn new(
        worker_id: String,
        url: &str,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(url)
            .await
            .context(format!(
                "Failed to connect to worker {} taskdb ({})",
                worker_id, url
            ))?;

        Ok(Self {
            worker_id,
            url: url.to_string(),
            pool,
            metrics,
        })
    }
}

impl TaskDbPool {
    async fn with_retry<F, Fut, T>(&self, mut op: F) -> Result<T, WorkerErr>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, WorkerErr>>,
    {
        let mut attempts = 0;

        loop {
            attempts += 1;
            match op().await {
                Ok(res) => {
                    return Ok(res);
                }
                Err(e) => {
                    if attempts >= TASKDB_MAX_RETRIES {
                        return Err(WorkerErr::TaskDbConnectionFailed);
                    } else {
                        tracing::warn!(
                            "Failed to connect to taskdb, retrying (url={} err={})",
                            self.url,
                            e
                        );
                    }
                }
            }
        }
    }

    async fn get_job_count(&self, state: JobState) -> Result<i64, WorkerErr> {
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
            Err(e) => Err(WorkerErr::TaskDbSqlxError(e)),
        }
    }
}

impl BentoTaskDB for TaskDbPool {
    async fn get_job_state(&self, job_id: &BentoUuid) -> Result<JobState, WorkerErr> {
        let job_id = Uuid::parse_str(job_id).expect("Failed to parse UUID");

        self.with_retry(|| async move {
            let res: Result<JobState, sqlx::Error> = sqlx_execute_with_metrics(
                sqlx::query_scalar("SELECT state FROM jobs WHERE id = $1 AND user_id = $2")
                    .bind(&job_id)
                    .bind(DEFAULT_TASKDB_USER_ID)
                    .fetch_one(&self.pool),
                self.metrics.clone(),
                &self.worker_id,
            )
            .await;

            return match res {
                Ok(state) => Ok(state),
                Err(e) => Err(WorkerErr::TaskDbSqlxError(e)),
            };
        })
        .await
    }

    async fn get_job_counts(&self) -> Result<WorkerJobState, WorkerErr> {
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
    async fn get_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, WorkerErr> {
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
