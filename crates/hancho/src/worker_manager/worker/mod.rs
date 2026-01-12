mod bento;
mod taskdb;

use crate::db::HanchoDB;
use crate::db::types::{ExecStats, JobParams};
use crate::metrics::worker::{WorkerMetrics};
use crate::worker_manager::worker::taskdb::TaskDbPool;
use crate::worker_manager::{WorkerTrait};
use ::taskdb::JobState;
use anyhow::{Context, Result};
use async_trait::async_trait;
use bonsai_sdk::non_blocking::{SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;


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
    taskdb_pool: TaskDbPool,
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
        let pg_pool = PgPool::connect(&cfg.taskdb_url).await.context(format!(
            "Failed to connect to worker {} taskdb ({})",
            cfg.id, cfg.taskdb_url
        ))?;

        let taskdb_pool = TaskDbPool::new(cfg.id.clone(), pg_pool, metrics.clone());

        metrics.clone().map(|m| {
            m.inc_worker_count();
            m.set_expected_cycles(&cfg.id, cfg.max_mhz);
        });

        Ok(Self {
            cfg: cfg.clone(),
            db,
            taskdb_pool,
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
            let status = self
                .taskdb_pool
                .get_job_status(&job.id, &job.user_id)
                .await?;

            match status {
                JobState::Running => {
                    // Do nothing
                }
                JobState::Done => {
                    if job.state == JobState::Running {
                        let exec_stats = self.taskdb_pool.get_exec_stats(&job.id).await?;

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

                        let duration = Utc::now() - job.created_at;

                        let actual_mhz =
                            (exec_stats.total_cycles / 1_000_000) / (duration.num_seconds() as u64);

                        self.metrics
                            .clone()
                            .map(|m| m.set_actual_cycles(&self.cfg.id, actual_mhz as u32));
                    }
                }
                JobState::Failed => {
                    self.db.update_job_status(&job.id, status).await?;
                }
            }
        }

        let res = self.taskdb_pool.get_job_counts().await?;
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
    // TODO: Update internal job state in each of these methods
    async fn create_stark_job(&self, api_key: &str, reqs: &ProofReq) -> Result<SessionId> {
        bento::create_stark_job(&self.cfg.api_url, api_key, reqs).await
    }

    async fn create_snark_job(&self, api_key: &str, reqs: &SnarkReq) -> Result<SnarkId> {
        bento::create_snark_job(&self.cfg.api_url, api_key, reqs).await
    }

    async fn get_stark_job_status(&self, api_key: &str, job_id: &str) -> Result<SessionStatusRes> {
        bento::get_stark_job_status(&self.cfg.api_url, api_key, job_id).await
    }

    async fn get_snark_job_status(&self, api_key: &str, job_id: &str) -> Result<SnarkStatusRes> {
        bento::get_snark_job_status(&self.cfg.api_url, api_key, job_id).await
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
            _metrics: Option<Arc<WorkerMetrics>>,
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
            _api_key: &str,
            _reqs: &ProofReq,
        ) -> anyhow::Result<SessionId> {
            let uuid = Uuid::new_v4();

            let session = SessionId::new(uuid.to_string());

            Ok(session)
        }

        async fn create_snark_job(
            &self,
            _api_key: &str,
            _reqs: &SnarkReq,
        ) -> anyhow::Result<SnarkId> {
            let uuid = Uuid::new_v4();
            let snark = SnarkId::new(uuid.to_string());
            Ok(snark)
        }

        async fn get_stark_job_status(
            &self,
            _api_key: &str,
            _job_id: &str,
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
            _api_key: &str,
            _job_id: &str,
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
