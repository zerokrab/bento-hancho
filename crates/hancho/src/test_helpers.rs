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
    db: Arc<HanchoSQLiteDB>,
    expected_by: Option<DateTime<Utc>>,
) -> Result<BentoUuid> {
    let job_id = Uuid::new_v4().to_string();
    db.insert_worker_job(worker_id, &job_id, request_id, expected_by)
        .await?;

    Ok(job_id)
}

pub async fn wait_for_channel<T>(c: &mut Receiver<T>) -> Result<Option<T>> {
    tracing::debug!("Waiting for channel...");
    let res: Option<T> =
        tokio::time::timeout(Duration::from_secs(30), async { c.recv().await }).await?;

    Ok(res)
}
pub mod bento_api_mock {
    use super::*;
    use anyhow::anyhow;
    use std::collections::VecDeque;

    use crate::metrics::worker::WorkerMetrics;
    use crate::worker_registry::worker::errors::WorkerErr;
    use async_trait::async_trait;
    use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
    use tokio::sync::Mutex;
    use workflow_common::{CompressType, ExecutorResp};

    pub struct MockBentoClient {
        next_stark_status: Mutex<VecDeque<SessionStatusRes>>,
        next_snark_status: Mutex<VecDeque<SnarkStatusRes>>,
        next_taskdb_job_state: Mutex<VecDeque<Result<BentoJobState, WorkerErr>>>,
        next_taskdb_exec_stats: Mutex<VecDeque<ExecutorResp>>,
    }

    impl MockBentoClient {

        pub async fn set_next_stark_job_status(&self, status: SessionStatusRes) {
            self.next_stark_status.lock().await.push_back(status);
        }

        pub async fn set_next_snark_job_status(&self, status: SnarkStatusRes) {
            self.next_snark_status.lock().await.push_back(status);
        }

        pub async fn set_next_job_state(&self, state: Result<BentoJobState, WorkerErr>) {
            self.next_taskdb_job_state.lock().await.push_back(state);
        }

        pub async fn set_next_exec_stats(&self, segments: u64, cycles: u64) {
            self.next_taskdb_exec_stats
                .lock()
                .await
                .push_back(ExecutorResp {
                    segments,
                    user_cycles: cycles,
                    total_cycles: cycles,
                    assumption_count: 0,
                    povw_log_id: None,
                    povw_job_number: None,
                })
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
                next_stark_status: Mutex::new(VecDeque::new()),
                next_snark_status: Mutex::new(VecDeque::new()),
                next_taskdb_job_state: Mutex::new(VecDeque::new()),
                next_taskdb_exec_stats: Mutex::new(VecDeque::new()),
            })
        }

        async fn create_stark_job(
            &self,
            _user_id: &str,
            _reqs: &ProofReq,
        ) -> Result<BentoUuid, WorkerErr> {
            Ok(Uuid::new_v4().to_string())
        }

        async fn create_snark_job(
            &self,
            _user_id: &str,
            _compression: CompressType,
            _reqs: &SnarkReq,
        ) -> Result<BentoUuid, WorkerErr> {
            Ok(Uuid::new_v4().to_string())
        }

        async fn get_job_status(
            &self,
            _job_id: &BentoUuid,
            proof_type: ProofType,
        ) -> Result<JobStatus> {
            match proof_type {
                ProofType::Stark => {
                    let status = self
                        .next_stark_status
                        .lock()
                        .await
                        .pop_front()
                        .ok_or(anyhow!("Mock stark job status not set"))?;
                    Ok(status.into())
                }
                ProofType::Snark => {
                    let status = self
                        .next_snark_status
                        .lock()
                        .await
                        .pop_front()
                        .ok_or(anyhow!("Mock snark job status not set"))?;
                    Ok(status.into())
                }
            }
        }

        async fn get_taskdb_job_state(
            &self,
            _job_id: &BentoUuid,
        ) -> Result<BentoJobState, WorkerErr> {
            self.next_taskdb_job_state
                .lock()
                .await
                .pop_front()
                .unwrap_or_else(|| {
                    Err(WorkerErr::TaskDbInternalErr(anyhow!(
                        "Next taskdb state not set"
                    )))
                })
        }

        async fn get_taskdb_exec_stats(
            &self,
            _job_id: &BentoUuid,
        ) -> Result<ExecutorResp, WorkerErr> {
            self.next_taskdb_exec_stats.lock().await.pop_front().ok_or(
                WorkerErr::TaskDbInternalErr(anyhow!("Next exec stats not set")),
            )
        }
    }
}
