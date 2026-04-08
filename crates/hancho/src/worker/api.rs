use crate::db::types::{BentoJobState, BentoUuid, ProofRequestStatus, ProofType, WorkerId};
use crate::metrics::worker::{WorkerMetrics, sqlx_execute_with_metrics};
use crate::worker::WorkerConfig;
use crate::worker::errors::WorkerErr;
use anyhow::{Context, Result};
use async_trait::async_trait;
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use reqwest::StatusCode;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::any::Any;
use std::future::Future;
use std::sync::Arc;
use taskdb::{JobState, SqlxError};
use tracing::instrument;
use uuid::Uuid;
use workflow_common::{CompressType, ExecutorResp};

const MAX_REQUEST_RETRIES: usize = 5;

#[async_trait]
pub trait BentoAPI: Send + Sync + 'static {
    fn as_any(&self) -> &dyn Any;

    async fn new(
        worker_id: &str,
        taskdb_url: &str,
        api_url: &str,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self, WorkerErr>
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

    async fn get_job_status(
        &self,
        job_id: &BentoUuid,
        user_id: &str,
        proof_type: ProofType,
    ) -> Result<ProofRequestStatus>;
    async fn get_taskdb_job_state(&self, job_id: &BentoUuid) -> Result<BentoJobState, WorkerErr>;
    async fn get_taskdb_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, WorkerErr>;
    async fn ping(&self) -> Result<(), WorkerErr>;
}

/// Builds [`Arc<dyn BentoAPI>`] for a worker (production [`BentoClient`] or test mocks).
#[async_trait]
pub trait BentoApiFactory: Send + Sync {
    async fn create_client(
        &self,
        worker_id: &WorkerId,
        cfg: &WorkerConfig,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Arc<dyn BentoAPI>, WorkerErr>;
}

/// Production factory using [`BentoClient`].
pub struct ProductionBentoApiFactory;

#[async_trait]
impl BentoApiFactory for ProductionBentoApiFactory {
    async fn create_client(
        &self,
        worker_id: &WorkerId,
        cfg: &WorkerConfig,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Arc<dyn BentoAPI>, WorkerErr> {
        Ok(Arc::new(
            BentoClient::new(worker_id, &cfg.taskdb_url, &cfg.api_url, metrics).await?,
        ))
    }
}

#[derive(Clone)]
pub struct BentoClient {
    worker_id: String,
    api_url: String,
    pool: PgPool,
    metrics: Option<Arc<WorkerMetrics>>,
}

impl BentoClient {
    async fn bento_api_with_retry<F, Fut, T, E>(
        &self,
        request_type: &str,
        mut op: F,
    ) -> Result<T, E>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        let mut attempts = 0;
        loop {
            attempts += 1;
            let start = std::time::Instant::now();
            let result = op().await;
            let duration = start.elapsed();

            if let Some(metrics) = &self.metrics {
                metrics.observe_external_request_duration(
                    &self.worker_id,
                    "bento_api",
                    request_type,
                    duration.as_secs_f64(),
                );
                let status = if result.is_ok() { "success" } else { "failure" };
                metrics.inc_external_request_count(
                    &self.worker_id,
                    "bento_api",
                    request_type,
                    status,
                );
            }

            match result {
                Ok(res) => return Ok(res),
                Err(e) => {
                    if attempts >= MAX_REQUEST_RETRIES {
                        tracing::warn!("Bento API request failed, no more retries. err={}", e);
                        return Err(e);
                    }

                    tracing::debug!("Bento API request failed, retrying. err={}", e);
                }
            }
        }
    }

    async fn taskdb_with_retry<F, Fut, T>(mut op: F) -> Result<T, WorkerErr>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, SqlxError>>,
    {
        let mut attempts = 0;

        loop {
            attempts += 1;
            match op().await {
                Ok(res) => return Ok(res),
                Err(e) => {
                    if attempts >= MAX_REQUEST_RETRIES {
                        tracing::warn!("Taskdb request failed, no more retries. err={e}");
                        return Err(WorkerErr::TaskDbSqlxErr(e));
                    }

                    tracing::debug!("Taskdb request failed, retrying. err={}", e);
                }
            }
        }
    }

    #[instrument(skip(self, job_id), name = "")]
    async fn get_stark_job_status(&self, job_id: &str, user_id: &str) -> Result<SessionStatusRes> {
        tracing::debug!("Requesting stark job status");
        let api_url = self.api_url.clone();
        let job_id = job_id.to_string();
        let user_id = user_id.to_string();

        let status = self
            .bento_api_with_retry("get_job_status_stark", || {
                let api_url = api_url.clone();
                let job_id = job_id.clone();
                let user_id = user_id.clone();

                async move {
                    let client = Client::from_parts(api_url, user_id, risc0_zkvm::VERSION)?;
                    let session = SessionId::new(job_id);
                    session.status(&client).await
                }
            })
            .await
            .context("Failed to get session status from worker")?;

        Ok(status)
    }

    #[instrument(skip(self, job_id), name = "")]
    async fn get_snark_job_status(&self, job_id: &str, user_id: &str) -> Result<SnarkStatusRes> {
        tracing::debug!("Requesting snark job status");
        let api_url = self.api_url.clone();
        let job_id = job_id.to_string();
        let user_id = user_id.to_string();

        let status = self
            .bento_api_with_retry("get_job_status_snark", || {
                let api_url = api_url.clone();
                let job_id = job_id.clone();
                let user_id = user_id.clone();

                async move {
                    let client = Client::from_parts(api_url, user_id, risc0_zkvm::VERSION)?;
                    let session = SnarkId::new(job_id);
                    session.status(&client).await
                }
            })
            .await
            .context("Failed to get session status")?;

        Ok(status)
    }
}

#[async_trait]
impl BentoAPI for BentoClient {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn new(
        worker_id: &str,
        taskdb_url: &str,
        api_url: &str,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self, WorkerErr> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(taskdb_url)
            .await
            .map_err(|e| WorkerErr::TaskDbConnectionFailed {
                url: taskdb_url.to_string(),
                source: e,
            })?;

        Ok(Self {
            worker_id: worker_id.to_string(),
            api_url: String::from(api_url),
            pool,
            metrics,
        })
    }

    #[instrument(skip_all, name = "", fields(url = self.api_url.clone(), user_id = user_id, type = "stark"))]
    async fn create_stark_job(
        &self,
        user_id: &str,
        reqs: &ProofReq,
    ) -> Result<BentoUuid, WorkerErr> {
        tracing::trace!("Requesting stark job");
        self.bento_api_with_retry("create_stark_job", || async move {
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
                Err(e) => Err(e),
            }
        })
        .await
        .map_err(WorkerErr::BentoApiErr)
    }

    #[instrument(skip_all, name = "", fields(url = self.api_url.clone(), user_id = user_id, type = "snark"))]
    async fn create_snark_job(
        &self,
        user_id: &str,
        compression: CompressType,
        reqs: &SnarkReq,
    ) -> Result<BentoUuid, WorkerErr> {
        tracing::debug!("Requesting snark job");
        self.bento_api_with_retry("create_snark_job", || async move {
            let client = Client::from_parts(
                self.api_url.clone(),
                user_id.to_string(),
                risc0_zkvm::VERSION,
            )?;

            match compression {
                CompressType::Groth16 => {
                    let session = client.create_snark(reqs.session_id.clone()).await?;
                    Ok(session.uuid)
                }
                CompressType::Blake3Groth16 => {
                    let id = client.shrink_bitvm2(reqs.session_id.clone()).await?;
                    Ok(id.uuid)
                }
                CompressType::None => panic!("Unsupported compression type"),
            }
        })
        .await
        .map_err(WorkerErr::BentoApiErr)
    }

    async fn get_job_status(
        &self,
        job_id: &BentoUuid,
        user_id: &str,
        proof_type: ProofType,
    ) -> Result<ProofRequestStatus> {
        match proof_type {
            ProofType::Stark => {
                let status = self.get_stark_job_status(job_id, user_id).await?;
                Ok(status.into())
            }
            ProofType::Snark => {
                let status = self.get_snark_job_status(job_id, user_id).await?;
                Ok(status.into())
            }
        }
    }

    async fn get_taskdb_job_state(&self, job_id: &BentoUuid) -> Result<BentoJobState, WorkerErr> {
        tracing::trace!("Requesting taskdb job state");
        let job_id = Uuid::parse_str(job_id).expect("Failed to parse UUID");

        Self::taskdb_with_retry(|| async move {
            let res: Result<JobState, sqlx::Error> = sqlx_execute_with_metrics(
                sqlx::query_scalar("SELECT state FROM jobs WHERE id = $1")
                    .bind(job_id)
                    .fetch_one(&self.pool),
                self.metrics.clone(),
                &self.worker_id,
                "get_taskdb_job_state",
            )
            .await;

            match res {
                Ok(state) => Ok(state.into()),
                Err(e) => Err(e),
            }
        })
        .await
    }

    // Modified from https://github.com/boundless-xyz/boundless/blob/095308eac91bebd151326d205e4b936a720a18a9/bento/crates/api/src/helpers.rs#L94-L103
    #[instrument(skip(self), name = "")]
    async fn get_taskdb_exec_stats(&self, job_id: &BentoUuid) -> Result<ExecutorResp, WorkerErr> {
        tracing::trace!("Fetching exec stats from taskdb");
        let uuid = Uuid::parse_str(job_id).context("Unable to parse job id as uuid")?;

        Self::taskdb_with_retry(|| async move {
            let res: Result<sqlx::types::Json<ExecutorResp>, sqlx::Error> =
                sqlx_execute_with_metrics(
                    sqlx::query_scalar(
                        "SELECT output FROM tasks WHERE job_id = $1 AND task_id = 'init'",
                    )
                    .bind(uuid)
                    .fetch_one(&self.pool),
                    self.metrics.clone(),
                    &self.worker_id,
                    "get_taskdb_exec_stats",
                )
                .await;

            match res {
                Ok(stats) => Ok(stats.0),
                Err(e) => Err(e),
            }
        })
        .await
    }

    #[instrument(skip(self), name = "", fields(url = self.api_url.clone()))]
    async fn ping(&self) -> Result<(), WorkerErr> {
        tracing::trace!("Pinging rest_api");
        let url = format!("{}/health", self.api_url);
        let start = std::time::Instant::now();
        let result = reqwest::get(url.clone()).await;
        let duration = start.elapsed();

        if let Some(metrics) = &self.metrics {
            let status_label = match &result {
                Ok(res) if res.status() == StatusCode::OK => "success",
                _ => "failure",
            };

            metrics.observe_external_request_duration(
                &self.worker_id,
                "bento_api",
                "ping",
                duration.as_secs_f64(),
            );
            metrics.inc_external_request_count(&self.worker_id, "bento_api", "ping", status_label);
        }

        let res = result.context("Failed to ping bento API")?;

        match res.status() {
            StatusCode::OK => Ok(()),
            _ => Err(WorkerErr::PingFailed(res.status())),
        }
    }
}
