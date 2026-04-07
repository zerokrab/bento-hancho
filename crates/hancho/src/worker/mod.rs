pub mod api;
pub mod errors;

use crate::db::HanchoSQLiteDB;
use crate::db::types::{
    BentoJobState, ExecStats, JobParams, JobRequestId, WorkerId, WorkerJobEntry,
};
use crate::job_queue::JobQueueMsg;
use crate::metrics::worker::WorkerMetrics;
use crate::worker::api::BentoAPI;
use crate::worker::errors::WorkerErr;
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
use tracing::instrument;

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

pub struct Worker {
    pub id: WorkerId,
    pub cfg: RwLock<WorkerConfig>,
    pub bento_client: Arc<dyn BentoAPI>,
    db: Arc<HanchoSQLiteDB>,
    job_updates: Sender<JobQueueMsg>,
    metrics: Option<Arc<WorkerMetrics>>,
    monitor_cancel: Mutex<Option<CancellationToken>>,
    timeout_multiplier: f64,
}

impl Worker {
    #[instrument(skip_all, name = "", fields(worker_id = id.clone()))]
    pub async fn new(
        id: &WorkerId,
        cfg: &WorkerConfig,
        db: Arc<HanchoSQLiteDB>,
        job_updates: Sender<JobQueueMsg>,
        metrics: Option<Arc<WorkerMetrics>>,
        timeout_multiplier: f64,
        bento_client: Arc<dyn BentoAPI>,
    ) -> Result<Self, WorkerErr> {
        // Ensure API is reachable
        bento_client.clone().ping().await?;

        if let Some(metrics) = &metrics {
            metrics.set_expected_cycles(id, cfg.max_cycles);
        }

        Ok(Self {
            id: id.clone(),
            cfg: RwLock::new(cfg.clone()),
            db,
            bento_client,
            job_updates,
            metrics,
            monitor_cancel: Mutex::new(None),
            timeout_multiplier,
        })
    }

    #[instrument(skip_all, name = "", fields(worker_id = self.id.clone()))]
    pub async fn start_monitor(self: Arc<Self>, poll_interval_secs: u64) -> Result<(), WorkerErr> {
        let cancel_token = CancellationToken::new();
        let child_token = cancel_token.child_token();

        let inner_self = self.clone();

        spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(poll_interval_secs));

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        match inner_self.clone().refresh_jobs()
                        .await
                        {
                            Ok(_) => {}
                            Err(e) => tracing::error!("Failed to refresh worker job state: {}", e),
                        }
                    }
                    _ = child_token.cancelled() => {
                        tracing::debug!("Monitor cancelled");
                        break;
                    }
                }
            }
        });

        self.monitor_cancel.lock().await.replace(cancel_token);

        Ok(())
    }

    #[instrument(skip_all, name = "", fields(worker_id = self.id.clone()))]
    pub async fn refresh_jobs(self: Arc<Self>) -> Result<(), WorkerErr> {
        let running_jobs = self
            .db
            .get_running_worker_jobs(&self.id)
            .await
            .context("Querying worker running jobs failed")?;

        for job in running_jobs {
            self.clone().refresh_job(&job).await?;
        }
        Ok(())
    }
    #[instrument(skip_all, name = "", fields(job_id = job.id.clone()))]
    async fn refresh_job(self: Arc<Self>, job: &WorkerJobEntry) -> Result<(), WorkerErr> {
        tracing::debug!("Refreshing job state");
        let state = self.bento_client.get_taskdb_job_state(&job.id).await;
        match state {
            Ok(BentoJobState::Running) => {
                tracing::debug!("Job is still running");
                if job.is_overdue(self.timeout_multiplier, Utc::now()) {
                    tracing::debug!(
                        "Job should have completed by {}, marking failed",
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
                tracing::debug!("Job completed, marking done",);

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
                    .get_job_status(&job.id, &request.user_id, request.proof_type)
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
                    metrics.set_actual_cycles(&self.id, job.created_at, exec_stats.total_cycles);
                }
            }
            Ok(BentoJobState::Failed) => {
                let request = self.db.get_job_request(&job.request_id).await?;

                let status_update = self
                    .bento_client
                    .get_job_status(&job.id, &request.user_id, request.proof_type)
                    .await?;

                tracing::debug!("Job failed");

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
            Err(err) => {
                tracing::error!("{}", err);
                let update = match err {
                    WorkerErr::InternalErr(_) => {
                        self.db
                            .update_worker_job_state(&job.id, BentoJobState::Failed)
                            .await?;
                        JobQueueMsg::JobFailed(job.request_id.clone(), None)
                    }
                    WorkerErr::TaskDbSqlxErr(_) => JobQueueMsg::WorkerOffline(self.id.clone()),
                    WorkerErr::BentoApiConnectionFailed => {
                        JobQueueMsg::WorkerOffline(self.id.clone())
                    }
                    _ => {
                        self.db
                            .update_worker_job_state(&job.id, BentoJobState::Failed)
                            .await?;
                        JobQueueMsg::JobFailed(job.request_id.clone(), None)
                    }
                };

                self.job_updates.send(update).await?;
            }
        }
        Ok(())
    }

    #[instrument(skip(self), name = "", fields(worker_id = self.id.clone(), request_id = request_id.clone()))]
    pub async fn run_job(&self, request_id: &JobRequestId) -> Result<(), WorkerErr> {
        tracing::debug!("Starting new job");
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
                    tracing::warn!(
                        "No exec stats found. Job will not have an expected completion time."
                    );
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

    #[instrument(skip_all, name = "", fields(worker_id = self.id.clone()))]
    pub async fn running_jobs(&self) -> Result<u32, WorkerErr> {
        let res = self.db.count_running_worker_jobs(&self.id).await;

        match res {
            Ok(count) => Ok(count),
            Err(e) => {
                tracing::warn!("Failed to get worker running job count from DB");
                Err(e.into())
            }
        }
    }

    pub async fn update_config(self: Arc<Self>, new_config: WorkerConfig) -> Result<(), WorkerErr> {
        let mut cfg = self.cfg.write().await;
        *cfg = new_config;

        Ok(())
    }

    #[instrument(skip_all, fields(worker_id = self.id.clone()), name = "")]
    pub async fn shutdown(self: Arc<Self>) -> Result<(), WorkerErr> {
        tracing::debug!("Worker shutting down");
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
    use crate::db::types::{BentoJobState, BentoUuid, ExecStats, JobRequest, JobStatus, ProofType};
    use crate::mock_uuid;
    use crate::test_helpers::bento_api_mock::MockBentoClient;
    use crate::test_helpers::{init_job_request, init_logger, init_worker_job};
    use crate::worker::api::BentoAPI;
    use bonsai_sdk::responses::SessionStatusRes;
    use sqlx::SqlitePool;
    use taskdb::SqlxError;
    use tokio::sync::mpsc::Receiver;
    use workflow_common::CompressType;

    async fn init_worker_db(db: Arc<HanchoSQLiteDB>, tx: Sender<JobQueueMsg>) -> Result<Worker> {
        let id = WorkerId::from("worker1");
        let worker_config = WorkerConfig {
            api_url: "".to_string(),
            taskdb_url: "".to_string(),
            max_cycles: 1000,
        };
        let bento_client: Arc<dyn BentoAPI> = Arc::new(
            MockBentoClient::new(&id, &worker_config.taskdb_url, &worker_config.api_url, None)
                .await?,
        );
        let worker = Worker::new(
            &id,
            &worker_config,
            db.clone(),
            tx.clone(),
            None,
            2.0,
            bento_client,
        )
        .await?;
        db.upsert_worker(&id, &worker_config).await?;

        Ok(worker)
    }

    async fn init_test(
        pool: SqlitePool,
    ) -> Result<(
        Arc<HanchoSQLiteDB>,
        Sender<JobQueueMsg>,
        Receiver<JobQueueMsg>,
        Arc<Worker>,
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

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);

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

        worker.refresh_jobs().await?;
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

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);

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

        worker.refresh_jobs().await?;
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

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);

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

        worker.refresh_jobs().await?;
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

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);

        bento_api.set_next_job_id(&job_id).await;

        bento_api
            .set_next_job_state(
                &job_id,
                Err(WorkerErr::TaskDbSqlxErr(SqlxError::PoolClosed)),
            )
            .await;

        worker.clone().refresh_jobs().await?;

        let update = rx.recv().await.unwrap();

        assert_eq!(update, JobQueueMsg::WorkerOffline(worker.id.clone()));

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Worker::run_job tests
    // -----------------------------------------------------------------------

    #[sqlx::test]
    async fn run_job_stark_exec_only_sets_no_expected_by(pool: SqlitePool) -> Result<()> {
        let (db, _, _, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = JobRequest {
            id: "request1".to_string(),
            user_id: String::new(),
            state: BentoJobState::Running,
            created_at: DateTime::default(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: JobParams::Stark {
                image_id: "img1".to_string(),
                input_id: "inp1".to_string(),
                assumptions: sqlx::types::Json::default(),
                exec_only: true,
                exec_cycle_limit: None,
            },
            status: JobStatus::Stark {
                status: BentoJobState::Running,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        };
        db.insert_job_request(&request).await?;

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);
        bento_api.set_next_job_id(&job_id).await;

        worker.run_job(&request.id).await?;

        let worker_job = db.get_worker_job(&job_id).await?;
        assert_eq!(
            worker_job.expected_by, None,
            "exec_only jobs must not have an expected_by"
        );

        Ok(())
    }

    #[sqlx::test]
    async fn run_job_stark_with_exec_stats_sets_expected_by(pool: SqlitePool) -> Result<()> {
        let (db, _, _, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let image_id = "img1".to_string();
        let input_id = "inp1".to_string();

        // Pre-seed exec stats so expected_by will be computed.
        db.insert_exec_stats(&ExecStats {
            image_id: image_id.clone(),
            input_id: input_id.clone(),
            cycle_count: 1_000,
            segments: 1,
            total_cycles: 1_000,
        })
        .await?;

        let request = JobRequest {
            id: "request1".to_string(),
            user_id: String::new(),
            state: BentoJobState::Running,
            created_at: DateTime::default(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: JobParams::Stark {
                image_id: image_id.clone(),
                input_id: input_id.clone(),
                assumptions: sqlx::types::Json::default(),
                exec_only: false,
                exec_cycle_limit: None,
            },
            status: JobStatus::Stark {
                status: BentoJobState::Running,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        };
        db.insert_job_request(&request).await?;

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);
        bento_api.set_next_job_id(&job_id).await;

        worker.run_job(&request.id).await?;

        let worker_job = db.get_worker_job(&job_id).await?;
        assert!(
            worker_job.expected_by.is_some(),
            "job with exec stats must have an expected_by"
        );

        Ok(())
    }

    #[sqlx::test]
    async fn run_job_stark_no_exec_stats_sets_no_expected_by(pool: SqlitePool) -> Result<()> {
        let (db, _, _, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = JobRequest {
            id: "request1".to_string(),
            user_id: String::new(),
            state: BentoJobState::Running,
            created_at: DateTime::default(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: JobParams::Stark {
                image_id: "img-no-stats".to_string(),
                input_id: "inp-no-stats".to_string(),
                assumptions: sqlx::types::Json::default(),
                exec_only: false,
                exec_cycle_limit: None,
            },
            status: JobStatus::Stark {
                status: BentoJobState::Running,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        };
        db.insert_job_request(&request).await?;

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);
        bento_api.set_next_job_id(&job_id).await;

        worker.run_job(&request.id).await?;

        let worker_job = db.get_worker_job(&job_id).await?;
        assert_eq!(
            worker_job.expected_by, None,
            "job without exec stats must not have an expected_by"
        );

        Ok(())
    }

    #[sqlx::test]
    async fn run_job_snark_creates_job_with_no_expected_by(pool: SqlitePool) -> Result<()> {
        let (db, _, _, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = JobRequest {
            id: "request1".to_string(),
            user_id: String::new(),
            state: BentoJobState::Running,
            created_at: DateTime::default(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Snark,
            params: JobParams::Snark {
                session_id: "session1".to_string(),
                compression: CompressType::Groth16,
            },
            status: JobStatus::Snark {
                status: BentoJobState::Running,
                output: None,
                error_msg: None,
            },
        };
        db.insert_job_request(&request).await?;

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);
        bento_api.set_next_job_id(&job_id).await;

        worker.run_job(&request.id).await?;

        let worker_job = db.get_worker_job(&job_id).await?;
        assert_eq!(
            worker_job.expected_by, None,
            "snark jobs must not have an expected_by"
        );

        Ok(())
    }

    #[sqlx::test]
    async fn run_job_propagates_api_error(pool: SqlitePool) -> Result<()> {
        let (db, _, _, worker) = init_test(pool).await?;

        let request = JobRequest {
            id: "request1".to_string(),
            user_id: String::new(),
            state: BentoJobState::Running,
            created_at: DateTime::default(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: JobParams::Stark {
                image_id: "img1".to_string(),
                input_id: "inp1".to_string(),
                assumptions: sqlx::types::Json::default(),
                exec_only: false,
                exec_cycle_limit: None,
            },
            status: JobStatus::Stark {
                status: BentoJobState::Running,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        };
        db.insert_job_request(&request).await?;

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);
        bento_api
            .set_create_job_error(WorkerErr::BentoApiConnectionFailed)
            .await;

        match worker.run_job(&request.id).await {
            Err(WorkerErr::BentoApiConnectionFailed) => {}
            Err(e) => panic!("expected BentoApiConnectionFailed, got: {e}"),
            Ok(_) => panic!("expected run_job to fail with API error"),
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // Worker::new failure paths
    // -----------------------------------------------------------------------

    #[sqlx::test]
    async fn worker_new_ping_failed_returns_error(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);
        let (tx, _rx) = tokio::sync::mpsc::channel(10);
        let id = WorkerId::from("worker-ping-fail");
        let cfg = WorkerConfig {
            api_url: String::new(),
            taskdb_url: String::new(),
            max_cycles: 1000,
        };

        let mock = MockBentoClient::new(&id, &cfg.taskdb_url, &cfg.api_url, None).await?;
        mock.set_ping_error(WorkerErr::BentoApiConnectionFailed)
            .await;

        let bento_client: Arc<dyn BentoAPI> = Arc::new(mock);

        match Worker::new(&id, &cfg, db, tx, None, 2.0, bento_client).await {
            Err(WorkerErr::BentoApiConnectionFailed) => {}
            Err(e) => panic!("expected BentoApiConnectionFailed from ping, got: {e}"),
            Ok(_) => panic!("Worker::new must fail when ping fails"),
        }

        Ok(())
    }

    // -----------------------------------------------------------------------
    // refresh_job error arm tests
    // -----------------------------------------------------------------------

    #[sqlx::test]
    async fn refresh_job_bento_api_connection_failed_sends_worker_offline(
        pool: SqlitePool,
    ) -> Result<()> {
        let (db, _, mut rx, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = init_job_request("request1", db.clone()).await?;
        init_worker_job(&worker.id, &request.id, &job_id, db.clone(), None).await?;

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);
        bento_api
            .set_next_job_state(&job_id, Err(WorkerErr::BentoApiConnectionFailed))
            .await;

        worker.clone().refresh_jobs().await?;

        let update = rx.recv().await.unwrap();
        assert_eq!(update, JobQueueMsg::WorkerOffline(worker.id.clone()));

        Ok(())
    }

    #[sqlx::test]
    async fn refresh_job_internal_err_marks_job_failed_and_sends_job_failed(
        pool: SqlitePool,
    ) -> Result<()> {
        let (db, _, mut rx, worker) = init_test(pool).await?;
        let job_id: BentoUuid = mock_uuid!(1);

        let request = init_job_request("request1", db.clone()).await?;
        init_worker_job(&worker.id, &request.id, &job_id, db.clone(), None).await?;

        let bento_api = MockBentoClient::from_dyn_bento(&worker.bento_client);
        bento_api
            .set_next_job_state(
                &job_id,
                Err(WorkerErr::InternalErr(anyhow::anyhow!("synthetic error"))),
            )
            .await;

        worker.clone().refresh_jobs().await?;

        let update = rx.recv().await.unwrap();
        assert_eq!(
            update,
            JobQueueMsg::JobFailed(request.id.clone(), None),
            "InternalErr arm must send JobFailed with no status"
        );

        // DB state must reflect Failed.
        let jobs = db.get_running_worker_jobs(&worker.id).await?;
        assert!(
            jobs.is_empty(),
            "job must be marked Failed and no longer running"
        );

        Ok(())
    }
}
