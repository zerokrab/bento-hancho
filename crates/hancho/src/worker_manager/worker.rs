use crate::db::HanchoDB;
use crate::db::types::{ExecStats, JobParams};
use crate::metrics::worker::WorkerMetrics;
use crate::worker_manager::{WorkerTrait, taskdb_ext};
use anyhow::{Context, Result};
use async_trait::async_trait;
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use taskdb::JobState;
use uuid::Uuid;

#[derive(sqlx::FromRow, Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct WorkerConfig {
    pub id: String,
    pub api_url: String,
    pub taskdb_url: String,
    pub max_mhz: u32,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct WorkerJobState {
    pub running: u32,
    pub completed: u32,
    pub failed: u32,
}

#[derive(Clone, Serialize)]
pub struct Worker<DB> {
    #[serde(flatten)]
    pub cfg: WorkerConfig,
    #[serde(flatten)]
    pub jobs: WorkerJobState,
    #[serde(skip)]
    db: Arc<DB>,
    #[serde(skip)]
    taskdb_pool: PgPool,
    #[serde(skip)]
    metrics: Option<Arc<WorkerMetrics>>,
}

#[async_trait]
impl<DB: HanchoDB + Send + Sync> WorkerTrait<DB> for Worker<DB> {
    async fn new(
        cfg: &WorkerConfig,
        db: Arc<DB>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self> {
        let pool = PgPool::connect(&cfg.taskdb_url).await.context(format!(
            "Failed to connect to worker {} taskdb ({})",
            cfg.id, cfg.taskdb_url
        ))?;

        Ok(Self {
            cfg: cfg.clone(),
            db,
            taskdb_pool: pool,
            jobs: WorkerJobState {
                running: 0,
                completed: 0,
                failed: 0,
            },
            metrics,
        })
    }

    fn get_job_count(&self) -> WorkerJobState {
        self.jobs.clone()
    }

    async fn refresh_job_state(&mut self) -> Result<()> {
        let running_jobs = self
            .db
            .get_worker_running_jobs(&self.cfg.id)
            .await
            .context("Querying worker running jobs failed")?;

        for job in running_jobs {
            let status = self.fetch_job_status(&job.id, &job.user_id).await?;

            match status {
                JobState::Running => {
                    // Do nothing
                }
                JobState::Done => {
                    if job.state == JobState::Running {
                        let exec_stats =
                            taskdb_ext::get_exec_stats(&self.taskdb_pool, &job.id).await?;

                        match job.params {
                            JobParams::Stark(params) => {
                                self.db
                                    .new_exec_stats(&ExecStats {
                                        image_id: params.image_id,
                                        input_id: params.input_id,
                                        cycle_count: exec_stats.user_cycles as i32,
                                        segments: exec_stats.segments as i32,
                                        total_cycles: exec_stats.total_cycles as i32,
                                    })
                                    .await?;
                            }
                            JobParams::Snark(_) => { /* Do nothing */ }
                        }

                        self.db.update_job_status(&job.id, status).await?;
                    }
                }
                JobState::Failed => {
                    self.db.update_job_status(&job.id, status).await?;
                }
            }
        }

        let res = taskdb_ext::get_job_counts(&self.taskdb_pool).await?;
        self.jobs.running = res.running;
        self.jobs.completed = res.completed;
        self.jobs.failed = res.completed;

        if let Some(metrics) = &self.metrics {
            metrics.set_jobs_counts(
                self.cfg.id.clone(),
                self.jobs.running,
                self.jobs.completed,
                self.jobs.failed,
            );
        }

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

impl<D: HanchoDB + Sync + Send> Worker<D> {
    async fn fetch_job_status(&self, job_id: &str, user_id: &str) -> Result<JobState> {
        let job_id = Uuid::parse_str(job_id)?;
        let state = taskdb::get_job_state(&self.taskdb_pool, &job_id, user_id).await?;

        Ok(state)
    }
}

#[cfg(test)]
pub mod mock_worker {
    use crate::db::HanchoDB;
    use crate::metrics::worker::WorkerMetrics;
    use crate::worker_manager::WorkerTrait;
    use crate::worker_manager::worker::{WorkerConfig, WorkerJobState};
    use async_trait::async_trait;
    use bonsai_sdk::non_blocking::{SessionId, SnarkId};
    use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
    use std::sync::Arc;
    use uuid::Uuid;

    #[derive(Clone)]
    pub struct MockWorker<DB> {
        cfg: WorkerConfig,
        jobs: WorkerJobState,
        db: Arc<DB>,
    }

    #[async_trait]
    impl<DB: HanchoDB + Sync + Send> WorkerTrait<DB> for MockWorker<DB> {
        async fn new(
            cfg: &WorkerConfig,
            db: Arc<DB>,
            metrics: Option<Arc<WorkerMetrics>>,
        ) -> anyhow::Result<Self>
        where
            Self: Sized,
        {
            Ok(Self {
                cfg: cfg.clone(),
                jobs: Default::default(),
                db,
            })
        }

        fn get_job_count(&self) -> WorkerJobState {
            self.jobs.clone()
        }

        async fn refresh_job_state(&mut self) -> anyhow::Result<()> {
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

    impl<DB: HanchoDB> MockWorker<DB> {
        pub fn set_job_state(&mut self, jobs: WorkerJobState) {
            self.jobs = jobs
        }
    }
}
