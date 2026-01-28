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
        state: BentoJobState::RUNNING,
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
            status: BentoJobState::RUNNING,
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
