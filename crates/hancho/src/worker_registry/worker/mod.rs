mod bento;
pub mod errors;
#[cfg(test)]
pub mod mock;
mod taskdb;

use crate::db::HanchoDB;
use crate::db::types::{BentoJobState, ExecStats, JobParams, JobRequestId, WorkerId};
use crate::job_queue::WorkerUpdate;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::bento::{BentoAPI, BentoClient};
use crate::worker_registry::worker::taskdb::{BentoTaskDB, TaskDbPool, WorkerErr};
use ::taskdb::JobState;
use anyhow::{Context, Result};
use async_trait::async_trait;
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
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
    // async fn refresh_job_state(&mut self) -> Result<(), WorkerErr>;
    async fn start_monitor(&self) -> Result<(), WorkerErr>;
    async fn run_job(&self, job_id: &JobRequestId) -> Result<(), WorkerErr>; // TODO: Replace with DB query
    async fn running_jobs(&self) -> Result<u32, WorkerErr>;
    // async fn running_jobs(&self) -> u32;
}

#[derive(sqlx::FromRow, Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct WorkerConfig {
    pub id: WorkerId,
    pub api_url: String,
    pub taskdb_url: String,
    pub max_cycles: u32,
}

pub struct Worker<DB> {
    pub cfg: WorkerConfig,
    db: Arc<DB>,
    taskdb_pool: Arc<TaskDbPool>,
    bento_client: Arc<BentoClient>,
    job_updates: Sender<WorkerUpdate>,
    metrics: Option<Arc<WorkerMetrics>>,
}

#[async_trait]
impl<DB: HanchoDB + Send + Sync + 'static> WorkerTrait<DB> for Worker<DB> {
    async fn new(
        cfg: &WorkerConfig,
        db: Arc<DB>,
        job_updates: Sender<WorkerUpdate>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self> {
        let taskdb_pool = TaskDbPool::new(cfg.id.clone(), &cfg.taskdb_url, metrics.clone()).await?;
        let bento_api = BentoClient::new(&cfg.api_url);

        metrics.clone().map(|m| {
            m.inc_worker_count();
            m.set_expected_cycles(&cfg.id, cfg.max_cycles);
        });

        Ok(Self {
            cfg: cfg.clone(),
            db,
            taskdb_pool: Arc::new(taskdb_pool),
            bento_client: Arc::new(bento_api),
            job_updates,
            metrics,
        })
    }

    fn id(&self) -> WorkerId {
        self.cfg.id.clone()
    }

    async fn start_monitor(&self) -> Result<(), WorkerErr> {
        let worker_id = self.cfg.id.clone();
        let db = self.db.clone();
        let taskdb_pool = self.taskdb_pool.clone();
        let bento_client = self.bento_client.clone();
        let job_updates = self.job_updates.clone();
        let metrics = self.metrics.clone();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(TASKDB_POLL_INTERVAL);

            loop {
                match refresh_job_state_internal(
                    &worker_id,
                    db.clone(),
                    taskdb_pool.clone(),
                    bento_client.clone(),
                    job_updates.clone(),
                    metrics.clone(),
                )
                .await
                {
                    Ok(_) => {}
                    Err(e) => tracing::error!("Failed to refresh worker job state: {}", e),
                }
                interval.tick().await;
            }
        });

        tracing::debug!("Started monitor for worker {}", &self.cfg.id);

        Ok(())
    }

    async fn run_job(&self, job_id: &JobRequestId) -> Result<(), WorkerErr> {
        tracing::debug!("Worker {} starting job for request {}", self.cfg.id, job_id);
        let request = self.db.get_job_request(&job_id).await?;

        let (bento_job_id, expected_by) = match request.params {
            JobParams::Stark {
                image_id,
                input_id,
                assumptions,
                exec_only,
                exec_cycle_limit,
            } => {
                let reqs = ProofReq {
                    img: image_id.clone(),
                    input: input_id.clone(),
                    assumptions: assumptions.0,
                    execute_only: exec_only,
                    exec_cycle_limit,
                };

                let expected_by = if !exec_only {
                    match self.db.get_exec_stats(&image_id, &input_id).await? {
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
                    self.bento_client
                        .create_stark_job(&request.user_id, &reqs)
                        .await?,
                    expected_by,
                )
            }

            JobParams::Snark {
                session_id,
                compression,
            } => {
                let reqs = SnarkReq { session_id };

                (
                    self.bento_client
                        .create_snark_job(&request.user_id, compression, &reqs)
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

    async fn running_jobs(&self) -> Result<u32, WorkerErr> {
        let res = self.db.count_running_worker_jobs(&self.cfg.id).await;

        match res {
            Ok(count) => Ok(count),
            Err(e) => {
                tracing::warn!(
                    "Failed to get worker {} running job count from DB",
                    self.cfg.id
                );
                Err(e.into())
            }
        }
    }
}

async fn refresh_job_state_internal<DB: HanchoDB, T: BentoTaskDB, B: BentoAPI>(
    worker_id: &WorkerId,
    db: Arc<DB>,
    taskdb_pool: Arc<T>,
    bento_api: Arc<B>,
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
                if job.is_overdue() {
                    tracing::debug!(
                        "Job {} on worker {} should have completed by {}, marking failed",
                        job.id,
                        job.worker_id,
                        job.expected_by.unwrap_or(DateTime::<Utc>::MIN_UTC)
                    );
                    db.update_worker_job_state(&job.id, BentoJobState::FAILED)
                        .await?;
                    job_updates
                        .send(WorkerUpdate::JobTimeout(job.request_id.clone()))
                        .await?;
                }
            }
            Ok(JobState::Done) => {
                tracing::debug!(
                    "Job {} (request {}) on worker {} completed, marking done",
                    job.id,
                    job.request_id,
                    job.worker_id
                );

                let exec_stats = taskdb_pool.get_exec_stats(&job.id).await?;
                let request = db.get_job_request(&job.request_id).await?;

                if let JobParams::Stark {
                    image_id, input_id, ..
                } = request.params
                {
                    db.insert_exec_stats(&ExecStats {
                        image_id,
                        input_id,
                        cycle_count: exec_stats.user_cycles as i32,
                        segments: exec_stats.segments as i32,
                        total_cycles: exec_stats.total_cycles as i32,
                    })
                    .await?;
                };

                let status_update = bento_api
                    .get_job_status(&job.id, request.proof_type)
                    .await?;

                db.update_worker_job_state(&job.id, BentoJobState::SUCCEEDED)
                    .await?;

                job_updates
                    .send(WorkerUpdate::JobSucceeded(
                        job.request_id.clone(),
                        status_update,
                    ))
                    .await?;

                metrics.clone().map(|m| {
                    m.set_actual_cycles(&worker_id, job.created_at, exec_stats.total_cycles)
                });
            }
            Ok(JobState::Failed) => {
                let request = db.get_job_request(&job.request_id).await?;

                let status_update = bento_api
                    .get_job_status(&job.id, request.proof_type)
                    .await?;

                tracing::debug!(
                    "Job {} on worker {} failed, marking failed",
                    job.id,
                    job.worker_id
                );

                db.update_worker_job_state(&job.id, BentoJobState::FAILED)
                    .await?;

                job_updates
                    .send(WorkerUpdate::JobFailed(
                        job.request_id.clone(),
                        status_update,
                    ))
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

    tracing::debug!("Refreshed job state for worker {}", worker_id,);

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
    use crate::db::{HanchoSQLiteDB, JobStatus};
    use crate::db::types::BentoJobState;
    use crate::test_helpers::{init_job_request, init_logger, init_worker_job};
    use crate::worker_registry::worker::bento::mock::MockBentoApi;
    use crate::worker_registry::worker::mock::{MockTaskDbPool, MockWorker};
    use bonsai_sdk::responses::{SessionStatusRes, SnarkStatusRes};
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
        MockWorker<HanchoSQLiteDB>,
        MockTaskDbPool,
        MockBentoApi,
    )> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool).await?);
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        let worker = init_worker_db(db.clone(), tx.clone()).await?;

        let taskdb_pool = MockTaskDbPool::new();
        let bento_api = MockBentoApi::new();

        Ok((db, tx, rx, worker, taskdb_pool, bento_api))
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
        let (db, tx, mut rx, worker, mut taskdb_pool, mut bento_api) = init_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;
        init_worker_job(&worker.id(), &request.id, db.as_ref(), None).await?;

        taskdb_pool.set_next_job_state(Ok(JobState::Done));
        taskdb_pool.set_next_exec_stats(10, 1000);
        let status_update = SessionStatusRes {
            status: "SUCCEEDED".to_string(),
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };
        bento_api.set_next_stark_job_status(status_update);

        refresh_job_state_internal(
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            Arc::new(bento_api),
            tx.clone(),
            None,
        )
        .await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(
            update,
            WorkerUpdate::JobSucceeded(
                request.id.clone(),
                JobStatus::Stark {
                    status: BentoJobState::SUCCEEDED,
                    receipt_url: None,
                    error_msg: None,
                    state: None,
                    elapsed_time: None,
                    stats: None,
                }
            )
        );

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_failed(pool: SqlitePool) -> Result<()> {
        let (db, tx, mut rx, worker, mut taskdb_pool, mut bento_api) = init_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;
        init_worker_job(&worker.id(), &request.id, db.as_ref(), None).await?;

        taskdb_pool.set_next_job_state(Ok(JobState::Failed));
        bento_api.set_next_stark_job_status(SessionStatusRes {
            status: "FAILED".to_string(),
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        });

        refresh_job_state_internal(
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            Arc::new(bento_api),
            tx.clone(),
            None,
        )
        .await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(
            update,
            WorkerUpdate::JobFailed(
                request.id.clone(),
                JobStatus::Stark {
                    status: BentoJobState::FAILED,
                    receipt_url: None,
                    error_msg: None,
                    state: None,
                    elapsed_time: None,
                    stats: None,
                }
            )
        );

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_timeout(pool: SqlitePool) -> Result<()> {
        let (db, tx, mut rx, worker, mut taskdb_pool, mut bento_client) = init_test(pool).await?;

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
        bento_client.set_next_stark_job_status(SessionStatusRes {
            status: "FAILED".to_string(),
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        });

        refresh_job_state_internal(
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            Arc::new(bento_client),
            tx.clone(),
            None,
        )
        .await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(update, WorkerUpdate::JobTimeout(request.id.clone()));

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_connection_failed(pool: SqlitePool) -> Result<()> {
        let (db, tx, mut rx, worker, mut taskdb_pool, bento_api) = init_test(pool).await?;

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
            &worker.id(),
            db.clone(),
            Arc::new(taskdb_pool),
            Arc::new(bento_api),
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
