use crate::db::types::{
    BentoJobState, BentoUuid, JobParams, JobRequest, JobRequestId, JobStatus, ProofType, WorkerId,
};
use crate::db::{HanchoDB, HanchoSQLiteDB};
use crate::worker_registry::WorkerRegistry;
use crate::worker_registry::worker::WorkerConfig;
use crate::worker_registry::worker::api::BentoAPI;
use anyhow::Result;
use chrono::{DateTime, Utc};
use std::sync::{Arc, Once};
use std::time::Duration;
use tokio::sync::mpsc::Receiver;
use uuid::Uuid;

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
pub async fn init_worker<B>(id: &str, register: &WorkerRegistry<B>) -> Result<WorkerConfig>
where
    B: BentoAPI,
{
    let config = WorkerConfig {
        id: id.to_string(),
        api_url: format!("http://{id}"),
        taskdb_url: format!("postgresql://{id}"),
        max_cycles: 1000,
    };

    register.register_worker(&config).await?;

    Ok(config)
}

pub async fn init_job_request(id: &str, db: Arc<HanchoSQLiteDB>) -> Result<JobRequest> {
    let request = JobRequest {
        id: id.to_string(),
        user_id: "".to_string(),
        state: BentoJobState::Running,
        created_at: Default::default(),
        last_updated: None,
        retries: 0,
        proof_type: ProofType::Stark,
        params: JobParams::Stark {
            image_id: "".to_string(),
            input_id: "".to_string(),
            assumptions: Default::default(),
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

    Ok(request)
}

pub async fn init_worker_job(
    worker_id: &WorkerId,
    request_id: &JobRequestId,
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
    use crate::worker_registry::worker::errors::WorkerErr;
    use anyhow::anyhow;
    use async_trait::async_trait;
    use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
    use std::collections::{HashMap, VecDeque};
    use tokio::sync::Mutex;
    use workflow_common::{CompressType, ExecutorResp};

    pub struct MockBentoClient {
        next_job_id: Mutex<VecDeque<BentoUuid>>,
        next_stark_status: Mutex<HashMap<BentoUuid, VecDeque<SessionStatusRes>>>,
        next_snark_status: Mutex<HashMap<BentoUuid, VecDeque<SnarkStatusRes>>>,
        next_taskdb_job_state:
            Mutex<HashMap<BentoUuid, VecDeque<Result<BentoJobState, WorkerErr>>>>,
        next_taskdb_exec_stats: Mutex<HashMap<BentoUuid, VecDeque<ExecutorResp>>>,
    }

    impl MockBentoClient {
        pub async fn set_next_job_id(&self, uuid: &BentoUuid) {
            self.next_job_id.lock().await.push_back(uuid.clone());
        }

        pub async fn set_job_ids(&self, ids: Vec<BentoUuid>) {
            let mut dq = self.next_job_id.lock().await;
            ids.iter().for_each(|id| dq.push_back(id.clone()));
        }
        pub async fn set_next_stark_job_status(
            &self,
            job_id: &BentoUuid,
            status: SessionStatusRes,
        ) {
            let mut map = self.next_stark_status.lock().await;

            match map.contains_key(job_id) {
                true => {
                    let queue = map.get_mut(job_id).unwrap();
                    queue.push_back(status);
                }
                false => {
                    map.insert(job_id.clone(), VecDeque::from(vec![status]));
                }
            }
        }

        pub async fn set_next_snark_job_status(&self, job_id: &BentoUuid, status: SnarkStatusRes) {
            let mut map = self.next_snark_status.lock().await;

            match map.contains_key(job_id) {
                true => {
                    let queue = map.get_mut(job_id).unwrap();
                    queue.push_back(status);
                }
                false => {
                    map.insert(job_id.clone(), VecDeque::from(vec![status]));
                }
            }
        }

        pub async fn set_next_job_state(
            &self,
            job_id: &BentoUuid,
            state: Result<BentoJobState, WorkerErr>,
        ) {
            let mut map = self.next_taskdb_job_state.lock().await;

            match map.contains_key(job_id) {
                true => {
                    let queue = map.get_mut(job_id).unwrap();
                    queue.push_back(state);
                }
                false => {
                    map.insert(job_id.clone(), VecDeque::from(vec![state]));
                }
            }
        }

        pub async fn set_job_states(
            &self,
            job_id: &BentoUuid,
            states: Vec<Result<BentoJobState, WorkerErr>>,
        ) {
            let mut map = self.next_taskdb_job_state.lock().await;
            map.insert(job_id.clone(), VecDeque::from(states));
        }

        pub async fn set_next_exec_stats(&self, job_id: &BentoUuid, segments: u64, cycles: u64) {
            let mut map = self.next_taskdb_exec_stats.lock().await;

            match map.contains_key(job_id) {
                true => {
                    let queue = map.get_mut(job_id).unwrap();
                    queue.push_back(ExecutorResp {
                        segments,
                        user_cycles: cycles,
                        total_cycles: cycles,
                        assumption_count: 0,
                        povw_log_id: None,
                        povw_job_number: None,
                    });
                }
                false => {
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
    }

    #[async_trait]
    impl BentoAPI for MockBentoClient {
        async fn new(
            _worker_id: &str,
            _taskdb_url: &str,
            _api_url: &str,
            _metrics: Option<Arc<WorkerMetrics>>,
        ) -> Result<Self>
        where
            Self: Sized,
        {
            Ok(Self {
                next_job_id: Mutex::new(VecDeque::new()),
                next_stark_status: Mutex::new(HashMap::new()),
                next_snark_status: Mutex::new(HashMap::new()),
                next_taskdb_job_state: Mutex::new(HashMap::new()),
                next_taskdb_exec_stats: Mutex::new(HashMap::new()),
            })
        }

        async fn create_stark_job(
            &self,
            _user_id: &str,
            _reqs: &ProofReq,
        ) -> Result<BentoUuid, WorkerErr> {
            let mut ids = self.next_job_id.lock().await;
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
            let mut ids = self.next_job_id.lock().await;
            match ids.is_empty() {
                true => Ok(Uuid::new_v4().to_string()),
                false => Ok(ids.pop_front().unwrap()),
            }
        }

        async fn get_job_status(
            &self,
            _job_id: &BentoUuid,
            proof_type: ProofType,
        ) -> Result<JobStatus> {
            match proof_type {
                ProofType::Stark => {
                    let mut map = self.next_stark_status.lock().await;
                    let queue = map.get_mut(_job_id).unwrap();
                    let status = queue.pop_front().ok_or_else(|| {
                        WorkerErr::InternalErr(anyhow!("No next job status in mock"))
                    })?;
                    Ok(status.into())
                }
                ProofType::Snark => {
                    let mut map = self.next_snark_status.lock().await;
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
            let mut map = self.next_taskdb_job_state.lock().await;
            let queue = map.get_mut(_job_id).unwrap();
            queue
                .pop_front()
                .ok_or_else(|| WorkerErr::InternalErr(anyhow!("No next job state in mock")))?
        }

        async fn get_taskdb_exec_stats(
            &self,
            _job_id: &BentoUuid,
        ) -> Result<ExecutorResp, WorkerErr> {
            let mut map = self.next_taskdb_exec_stats.lock().await;
            let queue = map.get_mut(_job_id).unwrap();
            Ok(queue
                .pop_front()
                .ok_or_else(|| WorkerErr::InternalErr(anyhow!("No next exec_stats in mock")))?)
        }
    }
}

#[macro_export]
macro_rules! mock_uuid {
    ($num:expr) => {{ BentoUuid::from(format!("00000000-0000-0000-0000-{:012x}", $num)) }};
}
