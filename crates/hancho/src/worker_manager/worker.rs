use crate::worker_manager::taskdb;
use anyhow::{Context, Result};
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(sqlx::FromRow, Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct WorkerConfig {
    pub id: String,
    pub api_url: String,
    pub taskdb_url: String,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct WorkerJobState {
    pub running: u32,
    pub completed: u32,
    pub failed: u32,
}

#[derive(Clone, Serialize)]
pub struct Worker {
    #[serde(flatten)]
    pub cfg: WorkerConfig,
    #[serde(skip)]
    taskdb_pool: PgPool,
    #[serde(flatten)]
    pub jobs: WorkerJobState,
}

impl Worker {
    pub async fn new(cfg: &WorkerConfig) -> Result<Self> {
        let pool = PgPool::connect(&cfg.taskdb_url).await.context(format!(
            "Failed to connect to worker {} taskdb ({})",
            cfg.id, cfg.taskdb_url
        ))?;

        Ok(Self {
            cfg: cfg.clone(),
            taskdb_pool: pool,
            jobs: WorkerJobState {
                running: 0,
                completed: 0,
                failed: 0,
            },
        })
    }

    #[cfg(test)]
    pub fn from(cfg: &WorkerConfig, state: &WorkerJobState, taskdb_pool: PgPool) -> Self {
        Self {
            cfg: cfg.clone(),
            taskdb_pool,
            jobs: state.clone(),
        }
    }

    pub async fn refresh_job_count(&mut self) -> Result<()> {
        let res = taskdb::get_job_counts(&self.taskdb_pool).await?;
        self.jobs.running = res.running;
        self.jobs.completed = res.completed;
        self.jobs.failed = res.completed;

        Ok(())
    }
    pub async fn create_stark_job(&self, api_key: &str, reqs: &ProofReq) -> Result<SessionId> {
        let client = Client::from_parts(
            self.cfg.api_url.clone(),
            api_key.to_string(),
            risc0_zkvm::VERSION,
        )?;

        let session = client
            .create_session(
                reqs.img.clone(),
                reqs.input.clone(),
                reqs.assumptions.clone(),
                reqs.execute_only,
            )
            .await
            .context("Failed to submit job to worker")?;

        Ok(session)
    }

    pub async fn create_snark_job(&self, api_key: &str, reqs: &SnarkReq) -> Result<SnarkId> {
        let client = Client::from_parts(
            self.cfg.api_url.clone(),
            api_key.to_string(),
            risc0_zkvm::VERSION,
        )?;

        let session = client
            .create_snark(reqs.session_id.clone())
            .await
            .context("Failed to submit job to worker")?;

        Ok(session)
    }

    pub async fn get_stark_job_status(
        &self,
        api_key: &str,
        job_id: &str,
    ) -> Result<SessionStatusRes> {
        let client = Client::from_parts(
            self.cfg.api_url.clone(),
            api_key.to_string(),
            risc0_zkvm::VERSION,
        )?;

        let session = SessionId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status from worker")?;

        Ok(status)
    }

    pub async fn get_snark_job_status(
        &self,
        api_key: &str,
        job_id: &str,
    ) -> Result<SnarkStatusRes> {
        let client = Client::from_parts(
            self.cfg.api_url.clone(),
            api_key.to_string(),
            risc0_zkvm::VERSION,
        )?;

        let session = SnarkId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status")?;

        Ok(status)
    }
}
