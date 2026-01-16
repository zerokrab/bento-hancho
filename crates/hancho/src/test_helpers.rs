use crate::db::HanchoDB;
use crate::db::types::{
    BentoUuid, JobParams, JobRequest, JobRequestId, JobStatus, StarkParams, StarkStatus, WorkerId,
};
use crate::worker_registry::WorkerRegistry;
use crate::worker_registry::worker::{WorkerConfig, WorkerTrait};
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::sync::Once;
use taskdb::JobState;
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
pub async fn init_worker<W, DB>(id: &str, register: &WorkerRegistry<W, DB>) -> Result<WorkerConfig>
where
    DB: HanchoDB + Send + Sync,
    W: WorkerTrait<DB> + Send + Sync + Serialize + 'static,
{
    let config = WorkerConfig {
        id: format!("worker{id}"),
        api_url: format!("http://worker{id}"),
        taskdb_url: format!("postgresql://worker{id}"),
        max_cycles: 1000,
    };

    register.register_worker(&config).await?;

    Ok(config)
}

pub async fn init_job_request<DB>(id: &str, db: &DB) -> Result<JobRequest>
where
    DB: HanchoDB + Send + Sync + 'static,
{
    let request = JobRequest {
        id: id.to_string(),
        user_id: "".to_string(),
        state: JobState::Running,
        created_at: Default::default(),
        last_updated: None,
        retries: 0,
        params: JobParams::Stark(StarkParams {
            image_id: "".to_string(),
            input_id: "".to_string(),
            assumptions: Default::default(),
            exec_only: false,
            exec_cycle_limit: None,
        }),
        status: JobStatus::Stark(StarkStatus {
            status: "RUNNING".to_string(),
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        }),
    };

    db.new_job_request(&request).await?;

    Ok(request)
}

pub async fn init_worker_job<DB>(
    worker_id: &WorkerId,
    request_id: &JobRequestId,
    db: &DB,
    expected_by: Option<DateTime<Utc>>,
) -> Result<BentoUuid>
where
    DB: HanchoDB + Send + Sync + 'static,
{
    let job_id = Uuid::new_v4().to_string();
    db.new_worker_job(worker_id, &job_id, request_id, expected_by)
        .await?;

    Ok(job_id)
}
