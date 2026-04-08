use crate::db::HanchoSQLiteDB;
use crate::db::types::{
    BentoJobState, BentoUuid, ProofRequest, ProofRequestId, ProofRequestParams, ProofRequestStatus,
    ProofType, WorkerId,
};
use crate::worker::WorkerConfig;
use crate::worker_registry::WorkerRegistry;
use anyhow::Result;
use chrono::{DateTime, Utc};
use sqlx::types::Json;
use std::sync::{Arc, Once};
use std::time::Duration;
use tokio::sync::mpsc::Receiver;
use uuid::Uuid;
use workflow_common::CompressType;

static INIT: Once = Once::new();

pub fn init_logger() {
    INIT.call_once(|| {
        tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::DEBUG)
            .try_init()
            .ok();
    });
}

pub async fn init_worker_db(id: u32, db: &HanchoSQLiteDB) -> Result<(WorkerId, WorkerConfig)> {
    let worker_id = WorkerId::from(format!("worker{id}"));
    let config = WorkerConfig {
        api_url: format!("http://worker{id}"),
        taskdb_url: format!("postgresql://worker{id}"),
        max_cycles: 1000,
    };

    db.upsert_worker(&worker_id, &config).await?;

    Ok((worker_id, config))
}

pub async fn init_worker_registry(
    id: u32,
    register: &WorkerRegistry,
) -> Result<(WorkerId, WorkerConfig)> {
    let worker_id = WorkerId::from(format!("worker{id}"));
    let config = WorkerConfig {
        api_url: format!("http://{id}"),
        taskdb_url: format!("postgresql://{id}"),
        max_cycles: 1000,
    };

    register.register_worker(&worker_id, &config).await?;

    Ok((worker_id, config))
}

pub async fn init_proof_request(id: &str, db: Arc<HanchoSQLiteDB>) -> Result<ProofRequest> {
    init_stark_proof_request(id, "", "", false, db).await
}

/// Insert a Stark job request with explicit `image_id`, `input_id`, and
/// `exec_only` flag. All other fields are fixed test defaults.
pub async fn init_stark_proof_request(
    id: &str,
    image_id: &str,
    input_id: &str,
    exec_only: bool,
    db: Arc<HanchoSQLiteDB>,
) -> Result<ProofRequest> {
    let request = ProofRequest {
        id: id.to_string(),
        user_id: String::new(),
        state: BentoJobState::Running,
        created_at: DateTime::default(),
        last_updated: None,
        retries: 0,
        proof_type: ProofType::Stark,
        params: ProofRequestParams::Stark {
            image_id: image_id.to_string(),
            input_id: input_id.to_string(),
            assumptions: Json::default(),
            exec_only,
            exec_cycle_limit: None,
        },
        status: ProofRequestStatus::Stark {
            status: BentoJobState::Running,
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        },
    };

    db.insert_proof_request(&request).await?;

    Ok(request)
}

/// Insert a Snark job request. All other fields are fixed test defaults.
pub async fn init_snark_proof_request(
    id: &str,
    session_id: &str,
    compression: CompressType,
    db: Arc<HanchoSQLiteDB>,
) -> Result<ProofRequest> {
    let request = ProofRequest {
        id: id.to_string(),
        user_id: String::new(),
        state: BentoJobState::Running,
        created_at: DateTime::default(),
        last_updated: None,
        retries: 0,
        proof_type: ProofType::Snark,
        params: ProofRequestParams::Snark {
            session_id: session_id.to_string(),
            compression,
        },
        status: ProofRequestStatus::Snark {
            status: BentoJobState::Running,
            output: None,
            error_msg: None,
        },
    };

    db.insert_proof_request(&request).await?;

    Ok(request)
}

pub async fn init_worker_job(
    worker_id: &WorkerId,
    request_id: &ProofRequestId,
    job_id: &BentoUuid,
    db: Arc<HanchoSQLiteDB>,
    expected_by: Option<DateTime<Utc>>,
) -> Result<()> {
    db.insert_worker_job(worker_id, job_id, request_id, expected_by)
        .await?;

    Ok(())
}

pub async fn wait_for_channel<T>(c: &mut Receiver<T>) -> Result<Option<T>> {
    tracing::debug!("Waiting for channel...");
    let res: Option<T> =
        tokio::time::timeout(Duration::from_secs(30), async { c.recv().await }).await?;

    Ok(res)
}
pub mod bento_api_mock {
    use super::*;
    use crate::metrics::worker::WorkerMetrics;
    use crate::worker::api::{BentoAPI, BentoApiFactory};
    use crate::worker::errors::WorkerErr;
    use anyhow::anyhow;
    use async_trait::async_trait;
    use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
    use std::collections::{HashMap, VecDeque};
    use tokio::sync::Mutex;
    use workflow_common::{CompressType, ExecutorResp};

    pub struct MockBentoClient {
        job_ids: Mutex<VecDeque<BentoUuid>>,
        stark_statuses: Mutex<HashMap<BentoUuid, VecDeque<SessionStatusRes>>>,
        snark_statuses: Mutex<HashMap<BentoUuid, VecDeque<SnarkStatusRes>>>,
        taskdb_job_states: Mutex<HashMap<BentoUuid, VecDeque<Result<BentoJobState, WorkerErr>>>>,
        taskdb_exec_stats: Mutex<HashMap<BentoUuid, VecDeque<ExecutorResp>>>,
        /// When `Some`, `ping()` returns this error instead of `Ok(())`.
        ping_error: Mutex<Option<WorkerErr>>,
        /// When `Some`, `create_stark_job` / `create_snark_job` return this error.
        pub create_job_error: Mutex<Option<WorkerErr>>,
    }

    impl MockBentoClient {
        /// Downcast `Arc<dyn BentoAPI>` when the backing is this mock (tests).
        pub fn from_dyn_bento(b: &Arc<dyn BentoAPI>) -> &MockBentoClient {
            b.as_ref()
                .as_any()
                .downcast_ref::<MockBentoClient>()
                .expect("expected MockBentoClient")
        }

        pub async fn set_next_job_id(&self, uuid: &BentoUuid) {
            self.job_ids.lock().await.push_back(uuid.clone());
        }

        pub async fn set_job_ids(&self, ids: Vec<BentoUuid>) {
            let mut dq = self.job_ids.lock().await;
            ids.iter().for_each(|id| dq.push_back(id.clone()));
        }
        pub async fn set_next_stark_job_status(
            &self,
            job_id: &BentoUuid,
            status: SessionStatusRes,
        ) {
            let mut map = self.stark_statuses.lock().await;

            if map.contains_key(job_id) {
                let queue = map.get_mut(job_id).unwrap();
                queue.push_back(status);
            } else {
                map.insert(job_id.clone(), VecDeque::from(vec![status]));
            }
        }

        pub async fn set_next_snark_job_status(&self, job_id: &BentoUuid, status: SnarkStatusRes) {
            let mut map = self.snark_statuses.lock().await;

            if map.contains_key(job_id) {
                let queue = map.get_mut(job_id).unwrap();
                queue.push_back(status);
            } else {
                map.insert(job_id.clone(), VecDeque::from(vec![status]));
            }
        }

        pub async fn set_next_job_state(
            &self,
            job_id: &BentoUuid,
            state: Result<BentoJobState, WorkerErr>,
        ) {
            let mut map = self.taskdb_job_states.lock().await;

            if map.contains_key(job_id) {
                let queue = map.get_mut(job_id).unwrap();
                queue.push_back(state);
            } else {
                map.insert(job_id.clone(), VecDeque::from(vec![state]));
            }
        }

        pub async fn set_job_states(
            &self,
            job_id: &BentoUuid,
            states: Vec<Result<BentoJobState, WorkerErr>>,
        ) {
            let mut map = self.taskdb_job_states.lock().await;
            map.insert(job_id.clone(), VecDeque::from(states));
        }

        /// Make the next `ping()` call return `Err(err)`.
        pub async fn set_ping_error(&self, err: WorkerErr) {
            *self.ping_error.lock().await = Some(err);
        }

        /// Make `create_stark_job` / `create_snark_job` return `Err(err)`.
        pub async fn set_create_job_error(&self, err: WorkerErr) {
            *self.create_job_error.lock().await = Some(err);
        }

        pub async fn set_next_exec_stats(&self, job_id: &BentoUuid, segments: u64, cycles: u64) {
            let mut map = self.taskdb_exec_stats.lock().await;

            if map.contains_key(job_id) {
                let queue = map.get_mut(job_id).unwrap();
                queue.push_back(ExecutorResp {
                    segments,
                    user_cycles: cycles,
                    total_cycles: cycles,
                    assumption_count: 0,
                    povw_log_id: None,
                    povw_job_number: None,
                });
            } else {
                map.insert(
                    job_id.clone(),
                    VecDeque::from(vec![ExecutorResp {
                        segments,
                        user_cycles: cycles,
                        total_cycles: cycles,
                        assumption_count: 0,
                        povw_log_id: None,
                        povw_job_number: None,
                    }]),
                );
            }
        }
    }

    #[async_trait]
    impl BentoAPI for MockBentoClient {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn new(
            _worker_id: &str,
            _taskdb_url: &str,
            _api_url: &str,
            _metrics: Option<Arc<WorkerMetrics>>,
        ) -> Result<Self, WorkerErr>
        where
            Self: Sized,
        {
            Ok(Self {
                job_ids: Mutex::new(VecDeque::new()),
                stark_statuses: Mutex::new(HashMap::new()),
                snark_statuses: Mutex::new(HashMap::new()),
                taskdb_job_states: Mutex::new(HashMap::new()),
                taskdb_exec_stats: Mutex::new(HashMap::new()),
                ping_error: Mutex::new(None),
                create_job_error: Mutex::new(None),
            })
        }

        async fn create_stark_job(
            &self,
            _user_id: &str,
            _reqs: &ProofReq,
        ) -> Result<BentoUuid, WorkerErr> {
            if let Some(err) = self.create_job_error.lock().await.take() {
                return Err(err);
            }
            let mut ids = self.job_ids.lock().await;
            match ids.is_empty() {
                true => Ok(Uuid::new_v4().to_string()),
                false => Ok(ids.pop_front().unwrap()),
            }
        }

        async fn create_snark_job(
            &self,
            _user_id: &str,
            _compression: CompressType,
            _reqs: &SnarkReq,
        ) -> Result<BentoUuid, WorkerErr> {
            if let Some(err) = self.create_job_error.lock().await.take() {
                return Err(err);
            }
            let mut ids = self.job_ids.lock().await;
            if ids.is_empty() {
                Ok(Uuid::new_v4().to_string())
            } else {
                Ok(ids.pop_front().unwrap())
            }
        }

        async fn get_job_status(
            &self,
            _job_id: &BentoUuid,
            _user_id: &str,
            proof_type: ProofType,
        ) -> Result<ProofRequestStatus> {
            match proof_type {
                ProofType::Stark => {
                    let mut map = self.stark_statuses.lock().await;
                    let queue = map.get_mut(_job_id).unwrap();
                    let status = queue.pop_front().ok_or_else(|| {
                        WorkerErr::InternalErr(anyhow!("No next job status in mock"))
                    })?;
                    Ok(status.into())
                }
                ProofType::Snark => {
                    let mut map = self.snark_statuses.lock().await;
                    let queue = map.get_mut(_job_id).unwrap();
                    let status = queue.pop_front().ok_or_else(|| {
                        WorkerErr::InternalErr(anyhow!("No next job status in mock"))
                    })?;
                    Ok(status.into())
                }
            }
        }

        async fn get_taskdb_job_state(
            &self,
            _job_id: &BentoUuid,
        ) -> Result<BentoJobState, WorkerErr> {
            let mut map = self.taskdb_job_states.lock().await;
            let queue = map.get_mut(_job_id).unwrap();
            queue
                .pop_front()
                .ok_or_else(|| WorkerErr::InternalErr(anyhow!("No next job state in mock")))?
        }

        async fn get_taskdb_exec_stats(
            &self,
            _job_id: &BentoUuid,
        ) -> Result<ExecutorResp, WorkerErr> {
            let mut map = self.taskdb_exec_stats.lock().await;
            let queue = map.get_mut(_job_id).unwrap();
            Ok(queue
                .pop_front()
                .ok_or_else(|| WorkerErr::InternalErr(anyhow!("No next exec_stats in mock")))?)
        }

        async fn ping(&self) -> Result<(), WorkerErr> {
            if let Some(err) = self.ping_error.lock().await.take() {
                return Err(err);
            }
            Ok(())
        }
    }

    pub struct MockBentoApiFactory;

    #[async_trait]
    impl BentoApiFactory for MockBentoApiFactory {
        async fn create_client(
            &self,
            worker_id: &WorkerId,
            cfg: &WorkerConfig,
            metrics: Option<Arc<WorkerMetrics>>,
        ) -> Result<Arc<dyn BentoAPI>, WorkerErr> {
            Ok(Arc::new(
                MockBentoClient::new(worker_id, &cfg.taskdb_url, &cfg.api_url, metrics).await?,
            ))
        }
    }

    /// A factory that returns an error for the specified worker ID, simulating a
    /// ping failure. All other workers get a normal `MockBentoClient`.
    pub struct FailingBentoApiFactory {
        fail_id: WorkerId,
    }

    impl FailingBentoApiFactory {
        pub fn fail_for_id(id: WorkerId) -> Self {
            Self { fail_id: id }
        }
    }

    #[async_trait]
    impl BentoApiFactory for FailingBentoApiFactory {
        async fn create_client(
            &self,
            worker_id: &WorkerId,
            cfg: &WorkerConfig,
            metrics: Option<Arc<WorkerMetrics>>,
        ) -> Result<Arc<dyn BentoAPI>, WorkerErr> {
            if worker_id == &self.fail_id {
                return Err(WorkerErr::BentoApiConnectionFailed);
            }
            Ok(Arc::new(
                MockBentoClient::new(worker_id, &cfg.taskdb_url, &cfg.api_url, metrics).await?,
            ))
        }
    }
}

#[macro_export]
macro_rules! mock_uuid {
    ($num:expr) => {{ BentoUuid::from(format!("00000000-0000-0000-0000-{:012x}", $num)) }};
}
