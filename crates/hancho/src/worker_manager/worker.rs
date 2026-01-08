use crate::worker_manager::{WorkerTrait, taskdb};
use anyhow::{Context, Result};
use async_trait::async_trait;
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

#[async_trait]
impl WorkerTrait for Worker {
    async fn new(cfg: &WorkerConfig) -> Result<Self> {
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

    // #[cfg(test)]
    // pub fn from(cfg: &WorkerConfig, state: &WorkerJobState, taskdb_pool: PgPool) -> Self {
    //     Self {
    //         cfg: cfg.clone(),
    //         taskdb_pool,
    //         jobs: state.clone(),
    //     }
    // }

    fn get_job_count(&self) -> WorkerJobState {
        self.jobs.clone()
    }

    async fn refresh_job_count(&mut self) -> Result<()> {
        let res = taskdb::get_job_counts(&self.taskdb_pool).await?;
        self.jobs.running = res.running;
        self.jobs.completed = res.completed;
        self.jobs.failed = res.completed;

        Ok(())
    }
    async fn create_stark_job(&self, api_key: &str, reqs: &ProofReq) -> Result<SessionId> {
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

    async fn create_snark_job(&self, api_key: &str, reqs: &SnarkReq) -> Result<SnarkId> {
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

    async fn get_stark_job_status(&self, api_key: &str, job_id: &str) -> Result<SessionStatusRes> {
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

    async fn get_snark_job_status(&self, api_key: &str, job_id: &str) -> Result<SnarkStatusRes> {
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

#[cfg(test)]
pub mod mock_worker {
    use crate::worker_manager::WorkerTrait;
    use crate::worker_manager::worker::{WorkerConfig, WorkerJobState};
    use async_trait::async_trait;
    use bonsai_sdk::non_blocking::{SessionId, SnarkId};
    use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
    use uuid::Uuid;

    #[derive(Clone)]
    pub struct MockWorker {
        cfg: WorkerConfig,
        jobs: WorkerJobState,
    }

    #[async_trait]
    impl WorkerTrait for MockWorker {
        async fn new(cfg: &WorkerConfig) -> anyhow::Result<Self>
        where
            Self: Sized,
        {
            Ok(Self {
                cfg: cfg.clone(),
                jobs: Default::default(),
            })
        }

        fn get_job_count(&self) -> WorkerJobState {
            self.jobs.clone()
        }

        async fn refresh_job_count(&mut self) -> anyhow::Result<()> {
            // Do nothing
            Ok(())
        }

        async fn create_stark_job(
            &self,
            api_key: &str,
            reqs: &ProofReq,
        ) -> anyhow::Result<SessionId> {
            let uuid = Uuid::new_v4();

            let session = SessionId::new(uuid.to_string());

            Ok(session)
        }

        async fn create_snark_job(
            &self,
            api_key: &str,
            reqs: &SnarkReq,
        ) -> anyhow::Result<SnarkId> {
            let uuid = Uuid::new_v4();
            let snark = SnarkId::new(uuid.to_string());
            Ok(snark)
        }

        async fn get_stark_job_status(
            &self,
            api_key: &str,
            job_id: &str,
        ) -> anyhow::Result<SessionStatusRes> {
            Ok(SessionStatusRes {
                status: "RUNNING".to_string(),
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            })
        }

        async fn get_snark_job_status(
            &self,
            api_key: &str,
            job_id: &str,
        ) -> anyhow::Result<SnarkStatusRes> {
            Ok(SnarkStatusRes {
                status: "RUNNING".to_string(),
                output: None,
                error_msg: None,
            })
        }
    }

    impl MockWorker {
        pub fn set_job_state(&mut self, jobs: WorkerJobState) {
            self.jobs = jobs
        }
    }
}
