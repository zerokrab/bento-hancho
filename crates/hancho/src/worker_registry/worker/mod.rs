mod bento;
pub mod errors;
#[cfg(test)]
pub mod mock;
mod taskdb;

use crate::db::HanchoDB;
use crate::db::types::{ExecStats, JobParams, JobRequestId, WorkerId};
use crate::job_queue::WorkerUpdate;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::taskdb::{BentoTaskDB, TaskDbPool, WorkerErr};
use ::taskdb::JobState;
use anyhow::{Context, Result};
use async_trait::async_trait;
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use chrono::{DateTime, Utc};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::sync::mpsc::Sender;

const TASKDB_POLL_INTERVAL: Duration = Duration::from_secs(10);

#[async_trait]
pub trait WorkerTrait<DB: HanchoDB> {
    async fn new(
        cfg: &WorkerConfig,
        db: Arc<DB>,
        job_updates: Sender<WorkerUpdate>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self>
    where
        Self: Sized;
    fn id(&self) -> WorkerId;
    async fn refresh_job_state(&mut self) -> Result<(), WorkerErr>;
    async fn start_monitor(&self) -> Result<(), WorkerErr>;
    async fn run_job(&self, job_id: &JobRequestId) -> Result<(), WorkerErr>;
    async fn running_jobs(&self) -> u32;
}

#[derive(sqlx::FromRow, Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct WorkerConfig {
    pub id: WorkerId,
    pub api_url: String,
    pub taskdb_url: String,
    pub max_cycles: u32,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct WorkerJobState {
    pub running: u32,
    pub done: u32,
    pub failed: u32,
}

pub struct Worker<DB> {
    pub cfg: WorkerConfig,
    pub job_state: Arc<RwLock<WorkerJobState>>,
    db: Arc<DB>,
    taskdb_pool: Arc<TaskDbPool>,
    job_updates: Sender<WorkerUpdate>,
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
        state.serialize_field("max_cycles", &self.cfg.max_cycles)?;
        state.serialize_field("running_jobs", &job_state.running)?;
        state.serialize_field("completed_jobs", &job_state.done)?;
        state.serialize_field("failed_jobs", &job_state.failed)?;
        state.end()
    }
}

#[async_trait]
impl<DB: HanchoDB + Send + Sync + 'static> WorkerTrait<DB> for Worker<DB> {
    async fn new(
        cfg: &WorkerConfig,
        db: Arc<DB>,
        job_updates: Sender<WorkerUpdate>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self> {
        let pg_pool = PgPool::connect(&cfg.taskdb_url).await.context(format!(
            "Failed to connect to worker {} taskdb ({})",
            cfg.id, cfg.taskdb_url
        ))?;

        let taskdb_pool = TaskDbPool::new(cfg.id.clone(), pg_pool, metrics.clone());

        metrics.clone().map(|m| {
            m.inc_worker_count();
            m.set_expected_cycles(&cfg.id, cfg.max_cycles);
        });

        Ok(Self {
            cfg: cfg.clone(),
            db,
            taskdb_pool: Arc::new(taskdb_pool),
            job_state: Arc::new(RwLock::new(WorkerJobState {
                running: 0,
                done: 0,
                failed: 0,
            })),
            job_updates,
            metrics,
        })
    }

    fn id(&self) -> WorkerId {
        self.cfg.id.clone()
    }

    async fn refresh_job_state(&mut self) -> Result<(), WorkerErr> {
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

    async fn start_monitor(&self) -> Result<(), WorkerErr> {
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

    async fn run_job(&self, job_id: &JobRequestId) -> Result<(), WorkerErr> {
        tracing::debug!("Worker {} starting job for request {}", self.cfg.id, job_id);
        let request = self.db.get_job_request(&job_id).await?;

        let (bento_job_id, expected_by) = match request.params {
            JobParams::Stark(params) => {
                let reqs = ProofReq {
                    img: params.image_id.clone(),
                    input: params.input_id.clone(),
                    assumptions: params.assumptions.0,
                    execute_only: params.exec_only,
                    exec_cycle_limit: params.exec_cycle_limit,
                };

                let expected_by = if !params.exec_only {
                    match self
                        .db
                        .get_exec_stats(&params.image_id, &params.input_id)
                        .await?
                    {
                        Some(stats) => Some(compute_expected_completion(
                            Utc::now(),
                            stats.total_cycles,
                            self.cfg.max_cycles,
                        )),
                        _ => None,
                    }
                } else {
                    None
                };

                (
                    bento::create_stark_job(&self.cfg.api_url, &request.user_id, &reqs).await?,
                    expected_by,
                )
            }

            JobParams::Snark(params) => {
                let reqs = SnarkReq {
                    session_id: params.session_id,
                };

                (
                    bento::create_snark_job(
                        &self.cfg.api_url,
                        &request.user_id,
                        params.compression,
                        &reqs,
                    )
                    .await?,
                    None,
                )
            }
        };

        self.db
            .insert_worker_job(&self.cfg.id, &bento_job_id, &request.id, expected_by)
            .await?;

        Ok(())
    }

    async fn running_jobs(&self) -> u32 {
        self.job_state.read().await.running
    }
}

async fn refresh_job_state_internal<DB: HanchoDB, T: BentoTaskDB>(
    job_state: Arc<RwLock<WorkerJobState>>,
    worker_id: &WorkerId,
    db: Arc<DB>,
    taskdb_pool: Arc<T>,
    job_updates: Sender<WorkerUpdate>,
    metrics: Option<Arc<WorkerMetrics>>,
) -> Result<(), WorkerErr> {
    let running_jobs = db
        .get_running_worker_jobs(&worker_id)
        .await
        .context("Querying worker running jobs failed")?;

    for job in running_jobs {
        let state = taskdb_pool.get_job_state(&job.id).await;

        match state {
            Ok(JobState::Running) => {
                if let Some(expected_by) = job.expected_by {
                    if expected_by <= Utc::now() {
                        tracing::debug!(
                            "Job {} on worker {} should have completed by {}, marking failed",
                            job.id,
                            job.worker_id,
                            expected_by
                        );
                        db.update_worker_job_state(&job.id, JobState::Failed)
                            .await?;
                        job_updates
                            .send(WorkerUpdate::JobFailed(job.request_id.clone()))
                            .await?;
                    } else {
                        tracing::debug!(
                            "Job {} on worker {} is still running, expected to complete at {}",
                            job.id,
                            job.worker_id,
                            expected_by
                        );
                    }
                } else {
                    tracing::warn!(
                        "Job {} on worker {} has no expected completion time",
                        job.id,
                        job.worker_id
                    );
                }
            }
            Ok(JobState::Done) => {
                if job.state == JobState::Running {
                    tracing::debug!(
                        "Job {} on worker {} completed, marking done",
                        job.id,
                        job.worker_id
                    );
                    let exec_stats = taskdb_pool.get_exec_stats(&job.id).await?;
                    let request = db.get_job_request(&job.request_id).await?;

                    match request.params {
                        JobParams::Stark(params) => {
                            db.insert_exec_stats(&ExecStats {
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

                    db.update_worker_job_state(&job.id, JobState::Done).await?;
                    job_updates
                        .send(WorkerUpdate::JobDone(job.request_id.clone()))
                        .await?;

                    let duration = Utc::now() - job.created_at;

                    let actual_cycles = if duration.num_seconds() == 0 {
                        0
                    } else {
                        exec_stats.total_cycles / duration.num_seconds() as u64
                    };

                    metrics
                        .clone()
                        .map(|m| m.set_actual_cycles(&worker_id, actual_cycles as u32));
                }
            }
            Ok(JobState::Failed) => {
                tracing::debug!(
                    "Job {} on worker {} failed, marking failed",
                    job.id,
                    job.worker_id
                );
                db.update_worker_job_state(&job.id, JobState::Failed)
                    .await?;
                job_updates
                    .send(WorkerUpdate::JobFailed(job.request_id.clone()))
                    .await?;
            }
            Err(WorkerErr::TaskDbConnectionFailed) => {
                tracing::error!("Worker {} taskdb connection failed", worker_id);
                job_updates
                    .send(WorkerUpdate::WorkerOffline(worker_id.clone()))
                    .await?;

                return Err(WorkerErr::TaskDbConnectionFailed);
            }
            Err(e) => {
                tracing::error!("Failed to query job state. worker={} err={}", worker_id, e);
            }
        }
    }

    let res = taskdb_pool.get_job_counts().await?;
    let mut job_state = job_state.write().await;
    job_state.running = res.running;
    job_state.done = res.done;
    job_state.failed = res.done;

    if let Some(metrics) = &metrics {
        metrics.set_jobs_counts(worker_id.clone(), res.running, res.done, res.failed);
    }

    tracing::debug!(
        "Worker {} job state refreshed (running={}, completed={}, failed={})",
        worker_id,
        res.running,
        res.done,
        res.failed
    );

    Ok(())
}

fn compute_expected_completion(
    start_time: DateTime<Utc>,
    job_cycles: i32,
    worker_cycle_capacity: u32,
) -> DateTime<Utc> {
    let duration = job_cycles as f64 / worker_cycle_capacity as f64;
    start_time + Duration::from_secs_f64(duration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HanchoSQLiteDB;
    use crate::test_helpers::{init_job_request, init_logger, init_worker_job};
    use crate::worker_registry::worker::mock::{MockTaskDbPool, MockWorker};
    use sqlx::SqlitePool;
    use tokio::sync::mpsc::Receiver;

    async fn init_worker_db<DB: HanchoDB + Send + Sync>(
        db: Arc<DB>,
        tx: Sender<WorkerUpdate>,
    ) -> Result<MockWorker<DB>> {
        let worker_config = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "".to_string(),
            taskdb_url: "".to_string(),
            max_cycles: 1000,
        };
        let worker = MockWorker::new(&worker_config, db.clone(), tx.clone(), None).await?;
        db.insert_worker(&worker_config).await?;

        Ok(worker)
    }

    async fn init_test(
        pool: SqlitePool,
    ) -> Result<(
        Arc<HanchoSQLiteDB>,
        Sender<WorkerUpdate>,
        Receiver<WorkerUpdate>,
        Arc<RwLock<WorkerJobState>>,
        MockWorker<HanchoSQLiteDB>,
        MockTaskDbPool,
    )> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool).await?);
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);

        let worker = init_worker_db(db.clone(), tx.clone()).await?;

        let job_state = Arc::new(RwLock::new(WorkerJobState::default()));
        let taskdb_pool = MockTaskDbPool::new();

        Ok((db, tx, rx, job_state, worker, taskdb_pool))
    }

    #[test]
    fn compute_completion_time() {
        struct TestCase {
            job_cycles: i32,
            worker_cycle_capacity: u32,
            expected_diff: Duration,
        }

        let test_cases = vec![
            TestCase {
                job_cycles: 1_000_000,
                worker_cycle_capacity: 1_000_000,
                expected_diff: Duration::from_secs(1),
            },
            TestCase {
                job_cycles: 1_000_000_000,
                worker_cycle_capacity: 5_000_000,
                expected_diff: Duration::from_secs(200),
            },
            TestCase {
                job_cycles: 5_000_000,
                worker_cycle_capacity: 2_500_000,
                expected_diff: Duration::from_secs(2),
            },
        ];

        let start_time = Utc::now();

        for test in test_cases {
            let expected = start_time + test.expected_diff;
            let actual = compute_expected_completion(
                start_time,
                test.job_cycles,
                test.worker_cycle_capacity,
            );
            assert_eq!(
                expected,
                actual,
                "Failed test: job_cycles: {} worker_cap: {}, expected_diff: {} actual_diff: {}",
                test.job_cycles,
                test.worker_cycle_capacity,
                test.expected_diff.as_secs(),
                (actual - start_time).num_seconds()
            );
        }
    }

    #[sqlx::test]
    async fn refresh_job_state_done(pool: SqlitePool) -> Result<()> {
        let (db, tx, mut rx, job_state, worker, mut taskdb_pool) = init_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;
        init_worker_job(&worker.id(), &request.id, db.as_ref(), None).await?;

        taskdb_pool.set_next_job_state(Ok(JobState::Done));
        taskdb_pool.set_next_exec_stats(10, 1000);

        refresh_job_state_internal(
            job_state,
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            tx.clone(),
            None,
        )
        .await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(update, WorkerUpdate::JobDone(request.id.clone()));

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_failed(pool: SqlitePool) -> Result<()> {
        let (db, tx, mut rx, job_state, worker, mut taskdb_pool) = init_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;
        init_worker_job(&worker.id(), &request.id, db.as_ref(), None).await?;

        taskdb_pool.set_next_job_state(Ok(JobState::Failed));

        refresh_job_state_internal(
            job_state,
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            tx.clone(),
            None,
        )
        .await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(update, WorkerUpdate::JobFailed(request.id.clone()));

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_timeout(pool: SqlitePool) -> Result<()> {
        let (db, tx, mut rx, job_state, worker, mut taskdb_pool) = init_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;
        init_worker_job(
            &worker.id(),
            &request.id,
            db.as_ref(),
            Some(Utc::now() - Duration::from_secs(10)),
        )
        .await?;

        taskdb_pool.set_next_job_state(Ok(JobState::Running));
        taskdb_pool.set_next_exec_stats(10, 1000);

        refresh_job_state_internal(
            job_state,
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            tx.clone(),
            None,
        )
        .await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(update, WorkerUpdate::JobFailed(request.id.clone()));

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_connection_failed(pool: SqlitePool) -> Result<()> {
        let (db, tx, mut rx, job_state, worker, mut taskdb_pool) = init_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;
        init_worker_job(
            &worker.id(),
            &request.id,
            db.as_ref(),
            Some(Utc::now() - Duration::from_secs(10)),
        )
        .await?;

        taskdb_pool.set_next_job_state(Err(WorkerErr::TaskDbConnectionFailed));

        let err = refresh_job_state_internal(
            job_state,
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            tx.clone(),
            None,
        )
        .await;

        assert!(err.is_err());
        match err {
            Err(WorkerErr::TaskDbConnectionFailed) => {}
            _ => panic!("Expected TaskDbConnectionFailed error"),
        }

        let update = rx.recv().await.unwrap();

        assert_eq!(update, WorkerUpdate::WorkerOffline(worker.id()));

        Ok(())
    }
}
