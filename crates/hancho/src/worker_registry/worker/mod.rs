mod bento;
#[cfg(test)]
pub mod mock;
mod taskdb;

use crate::db::HanchoDB;
use crate::db::types::{ExecStats, JobParams, JobRequestId, WorkerId};
use crate::job_queue::{JobUpdate, JobUpdateState};
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::taskdb::TaskDbPool;
use ::taskdb::JobState;
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use chrono::Utc;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::sync::mpsc::Sender;
use workflow_common::CompressType;

const TASKDB_POLL_INTERVAL: Duration = Duration::from_secs(10);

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
    async fn start_monitor(&self) -> Result<()>;
    async fn run_job(&self, job_id: &JobRequestId) -> Result<()>;
    async fn running_jobs(&self) -> u32;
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

pub struct Worker<DB> {
    pub cfg: WorkerConfig,
    pub job_state: Arc<RwLock<WorkerJobState>>,
    db: Arc<DB>,
    taskdb_pool: Arc<TaskDbPool>,
    job_updates: Sender<JobUpdate>,
    metrics: Option<Arc<WorkerMetrics>>,
}

impl<DB> Serialize for Worker<DB> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut state = serializer.serialize_struct("Worker", 7)?;
        let job_state = self.job_state.blocking_read();
        state.serialize_field("id", &self.cfg.id)?;
        state.serialize_field("api_url", &self.cfg.api_url)?;
        state.serialize_field("taskdb_url", &self.cfg.taskdb_url)?;
        state.serialize_field("max_mhz", &self.cfg.max_mhz)?;
        state.serialize_field("running_jobs", &job_state.running)?;
        state.serialize_field("completed_jobs", &job_state.completed)?;
        state.serialize_field("failed_jobs", &job_state.failed)?;
        state.end()
    }
}

#[async_trait]
impl<DB: HanchoDB + Send + Sync + 'static> WorkerTrait<DB> for Worker<DB> {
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
            taskdb_pool: Arc::new(taskdb_pool),
            job_state: Arc::new(RwLock::new(WorkerJobState {
                running: 0,
                completed: 0,
                failed: 0,
            })),
            job_updates,
            metrics,
        })
    }

    async fn refresh_job_state(&mut self) -> Result<()> {
        refresh_job_state_internal(
            self.job_state.clone(),
            &self.cfg.id,
            self.db.clone(),
            self.taskdb_pool.clone(),
            self.job_updates.clone(),
            self.metrics.clone(),
        )
        .await
    }

    async fn start_monitor(&self) -> Result<()> {
        let job_state = self.job_state.clone();
        let worker_id = self.cfg.id.clone();
        let db = self.db.clone();
        let taskdb_pool = self.taskdb_pool.clone();
        let job_updates = self.job_updates.clone();
        let metrics = self.metrics.clone();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(TASKDB_POLL_INTERVAL);

            loop {
                match refresh_job_state_internal(
                    job_state.clone(),
                    &worker_id,
                    db.clone(),
                    taskdb_pool.clone(),
                    job_updates.clone(),
                    metrics.clone(),
                )
                .await
                {
                    Ok(_) => {
                        tracing::debug!("Worker {} job state refreshed", worker_id);
                    }
                    Err(e) => tracing::error!("Failed to refresh worker job state: {}", e),
                }
                interval.tick().await;
            }
        });

        Ok(())
    }

    async fn run_job(&self, job_id: &JobRequestId) -> Result<()> {
        tracing::debug!("Worker {} starting job for request {}", self.cfg.id, job_id);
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

    async fn running_jobs(&self) -> u32 {
        self.job_state.read().await.running
    }
}

async fn refresh_job_state_internal<DB: HanchoDB>(
    job_state: Arc<RwLock<WorkerJobState>>,
    worker_id: &WorkerId,
    db: Arc<DB>,
    taskdb_pool: Arc<TaskDbPool>,
    job_updates: Sender<JobUpdate>,
    metrics: Option<Arc<WorkerMetrics>>,
) -> Result<()> {
    let running_jobs = db
        .get_running_worker_jobs(&worker_id)
        .await
        .context("Querying worker running jobs failed")?;

    for job in running_jobs {
        let state = taskdb_pool.get_job_state(&job.id).await?;

        match state {
            JobState::Running => { /* Do nothing */ }
            JobState::Done => {
                if job.state == JobState::Running {
                    let exec_stats = taskdb_pool.get_exec_stats(&job.id).await?;
                    let request = db.get_job_request(&job.request_id).await?;

                    match request.params {
                        JobParams::Stark(params) => {
                            db.new_exec_stats(&ExecStats {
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

                    db.update_worker_job_state(&job.id, state).await?;
                    job_updates
                        .send(JobUpdate {
                            request_id: job.id,
                            state: JobUpdateState::Done,
                        })
                        .await?;

                    let duration = Utc::now() - job.created_at;

                    let actual_mhz =
                        (exec_stats.total_cycles / 1_000_000) / (duration.num_seconds() as u64);

                    metrics
                        .clone()
                        .map(|m| m.set_actual_cycles(&worker_id, actual_mhz as u32));
                }
            }
            JobState::Failed => {
                db.update_worker_job_state(&job.id, state).await?;
                job_updates
                    .send(JobUpdate {
                        request_id: job.request_id,
                        state: JobUpdateState::Failed,
                    })
                    .await?;
            }
        }
    }

    let res = taskdb_pool.get_job_counts().await?;
    let mut job_state = job_state.write().await;
    job_state.running = res.running;
    job_state.completed = res.completed;
    job_state.failed = res.completed;

    if let Some(metrics) = &metrics {
        metrics.set_jobs_counts(worker_id.clone(), res.running, res.completed, res.failed);
    }

    tracing::debug!(
        "Worker {} job state refreshed (running={}, completed={}, failed={}",
        worker_id,
        res.running,
        res.completed,
        res.failed
    );

    Ok(())
}
