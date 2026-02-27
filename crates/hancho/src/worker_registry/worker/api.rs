use crate::db::types::{BentoJobState, BentoUuid, JobStatus, ProofType};
use crate::metrics::worker::{WorkerMetrics, sqlx_execute_with_metrics};
use crate::worker_registry::worker::errors::WorkerErr;
use anyhow::{Context, Result};
use async_trait::async_trait;
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use taskdb::JobState;
use tracing::instrument;
use uuid::Uuid;
use workflow_common::{CompressType, ExecutorResp};

const MAX_REQUEST_RETRIES: usize = 5;
const DEFAULT_TASKDB_USER_ID: &str = "";

#[async_trait]
pub trait BentoAPI: Send + Sync + 'static {
    async fn new(
        worker_id: &str,
        taskdb_url: &str,
        api_url: &str,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self>
    where
        Self: Sized;
    async fn create_stark_job(
        &self,
        user_id: &str,
        reqs: &ProofReq,
    ) -> Result<BentoUuid, WorkerErr>;

    async fn create_snark_job(
        &self,
        user_id: &str,
        compression: CompressType,
        reqs: &SnarkReq,
    ) -> Result<BentoUuid, WorkerErr>;

    async fn get_job_status(&self, job_id: &BentoUuid, proof_type: ProofType) -> Result<JobStatus>;
    async fn get_taskdb_job_state(&self, job_id: &BentoUuid) -> Result<BentoJobState, WorkerErr>;
    async fn get_taskdb_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, WorkerErr>;
}

#[derive(Clone)]
pub struct BentoClient {
    worker_id: String,
    api_url: String,
    pool: PgPool,
    metrics: Option<Arc<WorkerMetrics>>,
}

impl BentoClient {
    async fn bento_api_with_retry<F, Fut, T>(mut op: F) -> Result<T, WorkerErr>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, WorkerErr>>,
    {
        let mut attempts = 0;
        loop {
            attempts += 1;
            match op().await {
                Ok(res) => return Ok(res),
                Err(e) => {
                    if attempts >= MAX_REQUEST_RETRIES {
                        tracing::warn!("Bento API request failed, no more retries. err={}", e);
                        return Err(WorkerErr::BentoApiConnectionFailed);
                    }

                    tracing::debug!("Bento API request failed, retrying. err={}", e);
                }
            }
        }
    }

    async fn taskdb_with_retry<F, Fut, T>(mut op: F) -> Result<T, WorkerErr>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, WorkerErr>>,
    {
        let mut attempts = 0;

        loop {
            attempts += 1;
            match op().await {
                Ok(res) => return Ok(res),
                Err(e) => {
                    if attempts >= MAX_REQUEST_RETRIES {
                        tracing::warn!("Taskdb request failed, no more retries. err={e}");
                        return Err(WorkerErr::TaskDbConnectionFailed);
                    }

                    tracing::debug!("Taskdb request failed, retrying. err={}", e);
                }
            }
        }
    }

    #[instrument(skip(self), name = "")]
    async fn get_stark_job_status(&self, job_id: &str) -> Result<SessionStatusRes> {
        tracing::debug!("Requesting stark job status");
        let client = Client::from_parts(self.api_url.clone(), String::new(), risc0_zkvm::VERSION)?;

        let session = SessionId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status from worker")?;

        Ok(status)
    }

    #[instrument(skip(self), name = "")]
    async fn get_snark_job_status(&self, job_id: &str) -> Result<SnarkStatusRes> {
        tracing::debug!("Requesting snark job status");
        let client = Client::from_parts(self.api_url.clone(), String::new(), risc0_zkvm::VERSION)?;

        let session = SnarkId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status")?;

        Ok(status)
    }
}

#[async_trait]
impl BentoAPI for BentoClient {
    async fn new(
        worker_id: &str,
        taskdb_url: &str,
        api_url: &str,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(taskdb_url)
            .await
            .context(format!("Failed to connect to taskdb ({taskdb_url})",))?;
        Ok(Self {
            worker_id: worker_id.to_string(),
            api_url: String::from(api_url),
            pool,
            metrics,
        })
    }

    #[instrument(skip_all, name = "", fields(url = self.api_url.clone(), user_id = user_id.clone(), type = "stark"))]
    async fn create_stark_job(
        &self,
        user_id: &str,
        reqs: &ProofReq,
    ) -> Result<BentoUuid, WorkerErr> {
        tracing::trace!("Requesting stark job on {}", self.api_url);
        Self::bento_api_with_retry(|| async move {
            let client = Client::from_parts(
                self.api_url.clone(),
                user_id.to_string(),
                risc0_zkvm::VERSION,
            )?;

            let res = client
                .create_session(
                    reqs.img.clone(),
                    reqs.input.clone(),
                    reqs.assumptions.clone(),
                    reqs.execute_only,
                )
                .await;

            match res {
                Ok(session) => Ok(BentoUuid::from(session.uuid)),
                Err(e) => Err(WorkerErr::BentoApiErr(e)),
            }
        })
        .await
    }

    #[instrument(skip_all, name = "", fields(url = self.api_url.clone(), user_id = user_id.clone(), type = "snark"))]
    async fn create_snark_job(
        &self,
        user_id: &str,
        compression: CompressType,
        reqs: &SnarkReq,
    ) -> Result<BentoUuid, WorkerErr> {
        tracing::debug!("Requesting snark job on {}", self.api_url);
        Self::bento_api_with_retry(|| async move {
            let client = Client::from_parts(
                self.api_url.clone(),
                user_id.to_string(),
                risc0_zkvm::VERSION,
            )?;

            match compression {
                CompressType::Groth16 => {
                    let session = client
                        .create_snark(reqs.session_id.clone())
                        .await
                        .context("Failed to submit groth16 job to worker")?;

                    Ok(session.uuid)
                }
                CompressType::Blake3Groth16 => {
                    let id = client
                        .shrink_bitvm2(reqs.session_id.clone())
                        .await
                        .context("Failed to submit blake3_groth16 job to worker")?;
                    Ok(id.uuid)
                }
                CompressType::None => panic!("Unsupported compression type"),
            }
        })
        .await
    }

    async fn get_job_status(&self, job_id: &BentoUuid, proof_type: ProofType) -> Result<JobStatus> {
        match proof_type {
            ProofType::Stark => {
                let status = self.get_stark_job_status(job_id).await?;
                Ok(status.into())
            }
            ProofType::Snark => {
                let status = self.get_snark_job_status(job_id).await?;
                Ok(status.into())
            }
        }
    }

    #[instrument(skip(self), name = "")]
    async fn get_taskdb_job_state(&self, job_id: &BentoUuid) -> Result<BentoJobState, WorkerErr> {
        tracing::trace!("Requesting taskdb job state");
        let job_id = Uuid::parse_str(job_id).expect("Failed to parse UUID");

        Self::taskdb_with_retry(|| async move {
            let res: Result<JobState, sqlx::Error> = sqlx_execute_with_metrics(
                sqlx::query_scalar("SELECT state FROM jobs WHERE id = $1 AND user_id = $2")
                    .bind(job_id)
                    .bind(DEFAULT_TASKDB_USER_ID)
                    .fetch_one(&self.pool),
                self.metrics.clone(),
                &self.worker_id,
            )
            .await;

            match res {
                Ok(state) => Ok(state.into()),
                Err(e) => Err(WorkerErr::TaskDbSqlxErr(e)),
            }
        })
        .await
    }

    // Modified from https://github.com/boundless-xyz/boundless/blob/095308eac91bebd151326d205e4b936a720a18a9/bento/crates/api/src/helpers.rs#L94-L103
    // TODO: Add retry logic here
    #[instrument(skip(self), name = "")]
    async fn get_taskdb_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, WorkerErr> {
        tracing::trace!("Fetching exec stats from taskdb");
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
