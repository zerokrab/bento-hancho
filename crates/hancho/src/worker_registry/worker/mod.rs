mod bento;
#[cfg(test)]
pub mod mock;
mod taskdb;

use crate::db::HanchoDB;
use crate::db::types::{
    ExecStats, JobParams, JobRequestId, JobStatus, SessionStats, SnarkStatus, StarkStatus, WorkerId,
};
use crate::job_queue::{JobUpdate, JobUpdateState};
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::taskdb::TaskDbPool;
use ::taskdb::JobState;
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use workflow_common::CompressType;

#[async_trait]
pub trait WorkerTrait<DB: HanchoDB> {
    async fn new(
        cfg: &WorkerConfig,
        db: Arc<DB>,
        job_updates: Sender<JobUpdate>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self>
    where
        Self: Sized;
    async fn refresh_job_state(&mut self) -> Result<()>;
    async fn run_job(&self, job_id: &JobRequestId) -> Result<()>;
    async fn get_job_status(&self, job_id: &JobRequestId) -> Result<JobStatus>;
    fn running_jobs(&self) -> u32;
}

#[derive(sqlx::FromRow, Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct WorkerConfig {
    pub id: WorkerId,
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

#[derive(Serialize)]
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
    job_updates: Sender<JobUpdate>,
    #[serde(skip)]
    metrics: Option<Arc<WorkerMetrics>>,
}

#[async_trait]
impl<DB: HanchoDB + Send + Sync> WorkerTrait<DB> for Worker<DB> {
    async fn new(
        cfg: &WorkerConfig,
        db: Arc<DB>,
        job_updates: Sender<JobUpdate>,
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
            job_updates,
            metrics,
        })
    }

    async fn refresh_job_state(&mut self) -> Result<()> {
        let running_jobs = self
            .db
            .get_running_worker_jobs(&self.cfg.id)
            .await
            .context("Querying worker running jobs failed")?;

        for job in running_jobs {
            let state = self.taskdb_pool.get_job_state(&job.id).await?;

            match state {
                JobState::Running => { /* Do nothing */ }
                JobState::Done => {
                    if job.state == JobState::Running {
                        let exec_stats = self.taskdb_pool.get_exec_stats(&job.id).await?;
                        let request = self.db.get_job_request(&job.request_id).await?;

                        match request.params {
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

                        self.db.update_worker_job_state(&job.id, state).await?;
                        self.job_updates
                            .send(JobUpdate {
                                request_id: job.id,
                                state: JobUpdateState::Done,
                            })
                            .await?;

                        let duration = Utc::now() - job.created_at;

                        let actual_mhz =
                            (exec_stats.total_cycles / 1_000_000) / (duration.num_seconds() as u64);

                        self.metrics
                            .clone()
                            .map(|m| m.set_actual_cycles(&self.cfg.id, actual_mhz as u32));
                    }
                }
                JobState::Failed => {
                    self.db.update_worker_job_state(&job.id, state).await?;
                    self.job_updates
                        .send(JobUpdate {
                            request_id: job.request_id,
                            state: JobUpdateState::Failed,
                        })
                        .await?;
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

    async fn run_job(&self, job_id: &JobRequestId) -> Result<()> {
        let job = self.db.get_job_request(&job_id).await?;

        let bento_job_id = match job.params {
            JobParams::Stark(params) => {
                let reqs = ProofReq {
                    img: params.image_id,
                    input: params.input_id,
                    assumptions: params.assumptions.0,
                    execute_only: params.exec_only,
                    exec_cycle_limit: params.exec_cycle_limit,
                };

                let session =
                    bento::create_stark_job(&self.cfg.api_url, &job.user_id, &reqs).await?;

                session.uuid
            }

            JobParams::Snark(params) => {
                let reqs = SnarkReq {
                    session_id: params.session_id,
                };

                match params.compression {
                    CompressType::Groth16 => {
                        let res =
                            bento::create_snark_job(&self.cfg.api_url, &job.user_id, &reqs).await?;
                        res.uuid
                    }
                    CompressType::Blake3Groth16 => {
                        todo!("Blake3Groth16 compression not yet supported");
                    }
                    _ => {
                        return Err(anyhow!("Unexpected compression type"));
                    }
                }
            }
        };

        self.db
            .new_worker_job(&self.cfg.id, &bento_job_id, &job.id)
            .await?;

        Ok(())
    }
    async fn get_job_status(&self, job_id: &JobRequestId) -> Result<JobStatus> {
        let job = self.db.get_job_request(job_id).await?;

        match job.params {
            JobParams::Stark(_) => {
                let res = bento::get_stark_job_status(&self.cfg.api_url, job_id).await?;
                let status = StarkStatus {
                    status: res.status,
                    receipt_url: res.receipt_url,
                    error_msg: res.error_msg,
                    state: res.state,
                    elapsed_time: res.elapsed_time,
                    stats: res.stats.map(|s| SessionStats {
                        segments: s.segments,
                        total_cycles: s.total_cycles,
                        cycles: s.cycles,
                    }),
                };

                Ok(JobStatus::Stark(status))
            }
            JobParams::Snark(_) => {
                let res = bento::get_snark_job_status(&self.cfg.api_url, job_id).await?;
                let status = SnarkStatus {
                    status: res.status,
                    output: res.output,
                    error_msg: res.error_msg,
                };
                Ok(JobStatus::Snark(status))
            }
        }
    }

    fn running_jobs(&self) -> u32 {
        self.jobs.running
    }
}
