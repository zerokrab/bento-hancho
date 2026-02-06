pub mod api;
pub mod errors;

use crate::db::HanchoSQLiteDB;
use crate::db::types::{BentoJobState, ExecStats, JobParams, JobRequestId, WorkerId};
use crate::job_queue::JobQueueMsg;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::api::BentoAPI;
use crate::worker_registry::worker::errors::WorkerErr;
use anyhow::{Context, Result, anyhow};
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::sqlite::{SqliteArgumentValue, SqliteTypeInfo, SqliteValueRef};
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::spawn;
use tokio::sync::mpsc::Sender;
use tokio::sync::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub enum WorkerState {
    Online,
    Offline,
}

impl FromStr for WorkerState {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "Online" => Ok(Self::Online),
            "Offline" => Ok(Self::Offline),
            _ => Err("Unexpected input for worker state".into()),
        }
    }
}

impl Display for WorkerState {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Online => write!(f, "Online"),
            Self::Offline => write!(f, "Offline"),
        }
    }
}

impl sqlx::Type<sqlx::Sqlite> for WorkerState {
    fn type_info() -> SqliteTypeInfo {
        <String as sqlx::Type<sqlx::Sqlite>>::type_info()
    }
}

impl<'q> sqlx::Encode<'q, sqlx::Sqlite> for WorkerState {
    fn encode_by_ref(
        &self,
        args: &mut Vec<SqliteArgumentValue<'q>>,
    ) -> std::result::Result<IsNull, BoxDynError> {
        args.push(SqliteArgumentValue::Text(std::borrow::Cow::Owned(
            self.to_string(),
        )));
        Ok(IsNull::No)
    }
}

impl<'r> sqlx::Decode<'r, sqlx::Sqlite> for WorkerState {
    fn decode(value: SqliteValueRef<'r>) -> std::result::Result<Self, BoxDynError> {
        let s = <String as sqlx::Decode<sqlx::Sqlite>>::decode(value)?;
        s.parse().map_err(Into::into)
    }
}

#[derive(sqlx::FromRow, Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct WorkerConfig {
    pub api_url: String,
    pub taskdb_url: String,
    pub max_cycles: u32,
}

pub struct Worker<B> {
    pub id: WorkerId,
    pub cfg: RwLock<WorkerConfig>,
    pub bento_client: Arc<B>,
    db: Arc<HanchoSQLiteDB>,
    job_updates: Sender<JobQueueMsg>,
    metrics: Option<Arc<WorkerMetrics>>,
    monitor_cancel: Mutex<Option<CancellationToken>>,
}

impl<B: BentoAPI> Worker<B> {
    pub async fn new(
        id: &WorkerId,
        cfg: &WorkerConfig,
        db: Arc<HanchoSQLiteDB>,
        job_updates: Sender<JobQueueMsg>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self, WorkerErr> {
        let bento_api =
            Arc::new(B::new(&id, &cfg.taskdb_url, &cfg.api_url, metrics.clone()).await?);

        if let Some(metrics) = &metrics {
            metrics.inc_worker_count();
            metrics.set_expected_cycles(&id, cfg.max_cycles);
        }

        Ok(Self {
            id: id.clone(),
            cfg: RwLock::new(cfg.clone()),
            db,
            bento_client: bento_api,
            job_updates,
            metrics,
            monitor_cancel: Mutex::new(None),
        })
    }

    pub async fn start_monitor(self: Arc<Self>, poll_interval_secs: u64) -> Result<(), WorkerErr> {
        let cancel_token = CancellationToken::new();
        let child_token = cancel_token.child_token();

        let inner_self = self.clone();

        spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(poll_interval_secs));

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        match inner_self.clone().refresh_job_state_internal()
                        .await
                        {
                            Ok(_) => {
                                tracing::debug!("Refreshed job state for worker {}", inner_self.id);
                            }
                            Err(e) => tracing::error!("Failed to refresh worker job state: {}", e),
                        }
                    }
                    _ = child_token.cancelled() => {
                        tracing::debug!("Monitor for worker {} cancelled", inner_self.id);
                        break;
                    }
                }
            }
        });

        self.monitor_cancel.lock().await.replace(cancel_token);

        Ok(())
    }

    pub async fn refresh_job_state_internal(self: Arc<Self>) -> Result<(), WorkerErr> {
        let running_jobs = self
            .db
            .get_running_worker_jobs(&self.id)
            .await
            .context("Querying worker running jobs failed")?;

        for job in running_jobs {
            tracing::debug!("Refreshing state of job {}", job.id);
            let state = self.bento_client.get_taskdb_job_state(&job.id).await;
            match state {
                Ok(BentoJobState::Running) => {
                    if job.expected_by.is_none() {
                        tracing::warn!(
                            "Job {} on worker {} has no expected completion time",
                            job.id,
                            self.id
                        );
                    }

                    if job.is_overdue() {
                        tracing::debug!(
                            "Job {} on worker {} should have completed by {}, marking failed",
                            job.id,
                            job.worker_id,
                            job.expected_by.unwrap_or(DateTime::<Utc>::MIN_UTC)
                        );
                        self.db
                            .update_worker_job_state(&job.id, BentoJobState::Failed)
                            .await?;
                        self.job_updates
                            .send(JobQueueMsg::JobTimeout(job.request_id.clone()))
                            .await?;
                    }
                }
                Ok(BentoJobState::Succeeded) => {
                    tracing::debug!(
                        "Job {} (request {}) on worker {} completed, marking done",
                        job.id,
                        job.request_id,
                        job.worker_id
                    );

                    let exec_stats = self.bento_client.get_taskdb_exec_stats(&job.id).await?;
                    let request = self.db.get_job_request(&job.request_id).await?;

                    if let JobParams::Stark {
                        image_id, input_id, ..
                    } = request.params
                    {
                        self.db
                            .insert_exec_stats(&ExecStats {
                                image_id,
                                input_id,
                                cycle_count: exec_stats.user_cycles as i32,
                                segments: exec_stats.segments as i32,
                                total_cycles: exec_stats.total_cycles as i32,
                            })
                            .await?;
                    }

                    let status_update = self
                        .bento_client
                        .get_job_status(&job.id, request.proof_type)
                        .await?;

                    self.db
                        .update_worker_job_state(&job.id, BentoJobState::Succeeded)
                        .await?;

                    self.job_updates
                        .send(JobQueueMsg::JobSucceeded(
                            job.request_id.clone(),
                            status_update,
                        ))
                        .await?;

                    if let Some(metrics) = &self.metrics {
                        metrics.set_actual_cycles(
                            &self.id,
                            job.created_at,
                            exec_stats.total_cycles,
                        );
                    }
                }
                Ok(BentoJobState::Failed) => {
                    let request = self.db.get_job_request(&job.request_id).await?;

                    let status_update = self
                        .bento_client
                        .get_job_status(&job.id, request.proof_type)
                        .await?;

                    tracing::debug!(
                        "Job {} on worker {} failed, marking failed",
                        job.id,
                        job.worker_id
                    );

                    self.db
                        .update_worker_job_state(&job.id, BentoJobState::Failed)
                        .await?;

                    self.job_updates
                        .send(JobQueueMsg::JobFailed(
                            job.request_id.clone(),
                            Some(status_update),
                        ))
                        .await?;
                }
                Err(e) => {
                    let update = match e {
                        WorkerErr::TaskDbConnectionFailed => {
                            tracing::error!("Worker {} taskdb connection failed", self.id);
                            JobQueueMsg::WorkerOffline(self.id.clone())
                        }
                        WorkerErr::InternalErr(e) => {
                            tracing::error!("Worker {} internal error: {e}", self.id);
                            self.db
                                .update_worker_job_state(&job.id, BentoJobState::Failed)
                                .await?;
                            JobQueueMsg::JobFailed(job.request_id.clone(), None)
                        }
                        WorkerErr::TaskDbSqlxErr(e) => {
                            tracing::error!("Worker {} taskdb error: {e}", self.id);
                            self.db
                                .update_worker_job_state(&job.id, BentoJobState::Failed)
                                .await?;
                            JobQueueMsg::JobFailed(job.request_id.clone(), None)
                        }
                        WorkerErr::BentoApiConnectionFailed => {
                            tracing::error!("Worker {} bento api connection failed", self.id);
                            JobQueueMsg::WorkerOffline(self.id.clone())
                        }
                        e => {
                            tracing::error!("Worker {} unexpected error: {e}", self.id);
                            self.db
                                .update_worker_job_state(&job.id, BentoJobState::Failed)
                                .await?;
                            JobQueueMsg::JobFailed(job.request_id.clone(), None)
                        }
                    };

                    self.job_updates.send(update).await?;
                }
            }
        }
        Ok(())
    }

    pub async fn run_job(&self, request_id: &JobRequestId) -> Result<(), WorkerErr> {
        tracing::debug!("Worker {} starting job for request {}", self.id, request_id);
        let request = self.db.get_job_request(request_id).await?;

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

                let expected_by = if exec_only {
                    None
                } else if let Some(stats) = self.db.get_exec_stats(&image_id, &input_id).await? {
                    let max_cycles = {
                        let cfg = self.cfg.read().await;
                        cfg.max_cycles
                    };

                    Some(compute_expected_completion(
                        Utc::now(),
                        stats.total_cycles,
                        max_cycles,
                    ))
                } else {
                    tracing::warn!("No exec stats found for request {request_id}");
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
            .insert_worker_job(&self.id, &bento_job_id, &request.id, expected_by)
            .await?;

        Ok(())
    }

    pub async fn running_jobs(&self) -> Result<u32, WorkerErr> {
        let res = self.db.count_running_worker_jobs(&self.id).await;

        match res {
            Ok(count) => Ok(count),
            Err(e) => {
                tracing::warn!("Failed to get worker {} running job count from DB", self.id);
                Err(e.into())
            }
        }
    }

    pub async fn update_config(self: Arc<Self>, new_config: WorkerConfig) -> Result<(), WorkerErr> {
        let mut cfg = self.cfg.write().await;
        *cfg = new_config;

        Ok(())
    }

    pub async fn shutdown(self: Arc<Self>) -> Result<(), WorkerErr> {
        tracing::debug!("Shutting down worker {}", self.id);
        self.monitor_cancel
            .lock()
            .await
            .take()
            .ok_or(WorkerErr::InternalErr(anyhow!(
                "Cannot shutdown worker monitor, has not been started"
            )))?
            .cancel();
        Ok(())
    }
}

fn compute_expected_completion(
    start_time: DateTime<Utc>,
    job_cycles: i32,
    worker_cycle_capacity: u32,
) -> DateTime<Utc> {
    let duration = f64::from(job_cycles) / f64::from(worker_cycle_capacity);
    start_time + Duration::from_secs_f64(duration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HanchoSQLiteDB;
    use crate::db::types::{BentoJobState, BentoUuid, JobStatus};
    use crate::mock_uuid;
    use crate::test_helpers::bento_api_mock::MockBentoClient;
    use crate::test_helpers::{init_job_request, init_logger, init_worker_job};
    use bonsai_sdk::responses::SessionStatusRes;
    use sqlx::SqlitePool;
    use tokio::sync::mpsc::Receiver;

    async fn init_worker_db<B>(
        db: Arc<HanchoSQLiteDB>,
        tx: Sender<JobQueueMsg>,
    ) -> Result<Worker<B>>
    where
        B: BentoAPI,
    {
        let id = WorkerId::from("worker1");
        let worker_config = WorkerConfig {
            api_url: "".to_string(),
            taskdb_url: "".to_string(),
            max_cycles: 1000,
        };
        let worker = Worker::new(&id, &worker_config, db.clone(), tx.clone(), None).await?;
        db.insert_worker(&id, &worker_config).await?;

        Ok(worker)
    }

    async fn init_test(
        pool: SqlitePool,
    ) -> Result<(
        Arc<HanchoSQLiteDB>,
        Sender<JobQueueMsg>,
        Receiver<JobQueueMsg>,
        Arc<Worker<MockBentoClient>>,
    )> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);
        let (tx, rx) = tokio::sync::mpsc::channel(10);
        let worker = Arc::new(init_worker_db(db.clone(), tx.clone()).await?);

        Ok((db, tx, rx, worker))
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
    async fn shutdown_worker(pool: SqlitePool) -> Result<()> {
        let (_, _, _, worker) = init_test(pool).await?;

        worker.clone().start_monitor(10).await?;
        assert!(worker.monitor_cancel.lock().await.is_some());

        worker.clone().shutdown().await?;
        assert!(worker.monitor_cancel.lock().await.is_none());

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_done(pool: SqlitePool) -> Result<()> {
        let (db, _, mut rx, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = init_job_request("request1", db.clone()).await?;
        init_worker_job(&worker.id, &request.id, &job_id, db.clone(), None).await?;

        let bento_api = worker.bento_client.clone();

        bento_api.set_next_job_id(&job_id).await;
        bento_api
            .set_next_job_state(&job_id, Ok(BentoJobState::Succeeded))
            .await;
        bento_api.set_next_exec_stats(&job_id, 10, 1000).await;

        let status_update = SessionStatusRes {
            status: "SUCCEEDED".to_string(),
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };
        bento_api
            .set_next_stark_job_status(&job_id, status_update)
            .await;

        worker.refresh_job_state_internal().await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(
            update,
            JobQueueMsg::JobSucceeded(
                request.id.clone(),
                JobStatus::Stark {
                    status: BentoJobState::Succeeded,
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
        let (db, _, mut rx, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = init_job_request("request1", db.clone()).await?;
        init_worker_job(&worker.id, &request.id, &job_id, db.clone(), None).await?;

        let bento_api = worker.bento_client.clone();

        bento_api.set_next_job_id(&job_id).await;
        bento_api
            .set_next_job_state(&job_id, Ok(BentoJobState::Failed))
            .await;
        bento_api
            .set_next_stark_job_status(
                &job_id,
                SessionStatusRes {
                    status: "FAILED".to_string(),
                    receipt_url: None,
                    error_msg: None,
                    state: None,
                    elapsed_time: None,
                    stats: None,
                },
            )
            .await;

        worker.refresh_job_state_internal().await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(
            update,
            JobQueueMsg::JobFailed(
                request.id.clone(),
                Some(JobStatus::Stark {
                    status: BentoJobState::Failed,
                    receipt_url: None,
                    error_msg: None,
                    state: None,
                    elapsed_time: None,
                    stats: None,
                })
            )
        );

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_timeout(pool: SqlitePool) -> Result<()> {
        let (db, _, mut rx, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = init_job_request("request1", db.clone()).await?;
        init_worker_job(
            &worker.id,
            &request.id,
            &job_id,
            db.clone(),
            Some(Utc::now() - Duration::from_secs(10)),
        )
        .await?;

        let bento_api = worker.bento_client.clone();

        bento_api
            .set_next_job_state(&job_id, Ok(BentoJobState::Running))
            .await;
        bento_api.set_next_exec_stats(&job_id, 10, 1000).await;
        bento_api
            .set_next_stark_job_status(
                &job_id,
                SessionStatusRes {
                    status: "FAILED".to_string(),
                    receipt_url: None,
                    error_msg: None,
                    state: None,
                    elapsed_time: None,
                    stats: None,
                },
            )
            .await;

        worker.refresh_job_state_internal().await?;
        tracing::info!("Waiting for job update...");
        let update = rx.recv().await.unwrap();
        assert_eq!(update, JobQueueMsg::JobTimeout(request.id.clone()));

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_state_connection_failed(pool: SqlitePool) -> Result<()> {
        let (db, _, mut rx, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = init_job_request("request1", db.clone()).await?;
        init_worker_job(
            &worker.id,
            &request.id,
            &job_id,
            db.clone(),
            Some(Utc::now() - Duration::from_secs(10)),
        )
        .await?;

        let bento_api = worker.bento_client.clone();

        bento_api.set_next_job_id(&job_id).await;

        bento_api
            .set_next_job_state(&job_id, Err(WorkerErr::TaskDbConnectionFailed))
            .await;

        worker.clone().refresh_job_state_internal().await?;

        let update = rx.recv().await.unwrap();

        assert_eq!(update, JobQueueMsg::WorkerOffline(worker.id.clone()));

        Ok(())
    }
}
