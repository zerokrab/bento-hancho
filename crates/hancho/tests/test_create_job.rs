mod common;

use crate::common::init_logger;
use crate::common::jobs::wait_for_request_status_change;
use anyhow::Result;
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use hancho::db::types::BentoJobState;
use hancho::db::{HanchoSQLiteDB, JobStatus};
use hancho::job_queue::JobQueue;
use hancho::test_helpers::bento_api_mock::MockBentoClient;
use hancho::test_helpers::init_worker;
use hancho::worker_registry::WorkerRegistry;
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use workflow_common::CompressType;

async fn setup_test() -> Result<(Arc<WorkerRegistry<MockBentoClient>>, Arc<JobQueue>)> {
    init_logger("sqlx=info,debug");

    let pool = SqlitePool::connect("sqlite::memory:").await?;
    sqlx::migrate!("./migrations").run(&pool).await?;

    let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

    let (queue_tx, queue_rx) = tokio::sync::mpsc::channel(100);
    let (registry_tx, registry_rx) = tokio::sync::mpsc::channel(100);

    let worker_registry =
        Arc::new(WorkerRegistry::new(db.clone(), Duration::from_secs(1), queue_tx, None).await?);

    let job_queue = Arc::new(JobQueue::new(db.clone(), registry_tx));

    job_queue.clone().start_monitor(queue_rx).await;
    worker_registry.clone().start_monitor(registry_rx).await;

    Ok((worker_registry, job_queue))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_create_stark_job() -> Result<()> {
    let (worker_registry, job_queue): (Arc<WorkerRegistry<MockBentoClient>>, Arc<JobQueue>) =
        setup_test().await?;

    init_worker("worker1", &worker_registry).await?;

    let reqs = ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let worker_client = worker_registry
        .workers
        .read()
        .await
        .get("worker1")
        .unwrap()
        .bento_client
        .clone();

    worker_client
        .set_next_job_state(Ok(BentoJobState::Running))
        .await;
    worker_client
        .set_next_job_state(Ok(BentoJobState::Succeeded))
        .await;

    worker_client.set_next_exec_stats(100, 1000).await;

    worker_client
        .set_next_stark_job_status(SessionStatusRes {
            status: "SUCCEEDED".to_string(),
            error_msg: None,
            state: None,
            elapsed_time: Some(100.0),
            receipt_url: Some("http://receipt".to_string()),
            stats: None,
        })
        .await;

    let request_id = job_queue.create_stark_job(&reqs, "").await?;

    wait_for_request_status_change(&request_id, job_queue.clone()).await?;

    let status = job_queue.get_request_status(&request_id).await?;

    assert_eq!(
        status,
        JobStatus::Stark {
            status: BentoJobState::Succeeded,
            receipt_url: Some("http://receipt".to_string()),
            error_msg: None,
            state: None,
            elapsed_time: Some(100.0),
            stats: None,
        }
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_create_snark_job() -> Result<()> {
    let (worker_registry, job_queue): (Arc<WorkerRegistry<MockBentoClient>>, Arc<JobQueue>) =
        setup_test().await?;

    init_worker("worker1", &worker_registry).await?;

    let reqs = SnarkReq {
        session_id: "some_uuid".to_string(),
    };

    let worker_client = worker_registry
        .workers
        .read()
        .await
        .get("worker1")
        .unwrap()
        .bento_client
        .clone();

    worker_client
        .set_next_job_state(Ok(BentoJobState::Running))
        .await;
    worker_client
        .set_next_job_state(Ok(BentoJobState::Succeeded))
        .await;

    worker_client.set_next_exec_stats(100, 1000).await;

    worker_client
        .set_next_snark_job_status(SnarkStatusRes {
            status: "SUCCEEDED".to_string(),
            output: Some("http://receipt".to_string()),
            error_msg: None,
        })
        .await;

    let request_id = job_queue
        .create_groth16_job(&reqs, CompressType::Groth16, "")
        .await?;

    wait_for_request_status_change(&request_id, job_queue.clone()).await?;

    let status = job_queue.get_request_status(&request_id).await?;

    assert_eq!(
        status,
        JobStatus::Snark {
            status: BentoJobState::Succeeded,
            output: Some("http://receipt".to_string()),
            error_msg: None,
        }
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_retry_failed_job() -> Result<()> {
    let (worker_registry, job_queue): (Arc<WorkerRegistry<MockBentoClient>>, Arc<JobQueue>) =
        setup_test().await?;

    init_worker("worker1", &worker_registry).await?;
    init_worker("worker2", &worker_registry).await?;

    let reqs = ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let worker1_client = worker_registry
        .workers
        .read()
        .await
        .get("worker1")
        .unwrap()
        .bento_client
        .clone();
    worker1_client
        .set_next_job_state(Ok(BentoJobState::Running))
        .await;
    worker1_client
        .set_next_job_state(Ok(BentoJobState::Failed))
        .await;

    let worker2_client = worker_registry
        .workers
        .read()
        .await
        .get("worker2")
        .unwrap()
        .bento_client
        .clone();
    worker2_client
        .set_next_job_state(Ok(BentoJobState::Running))
        .await;
    worker2_client
        .set_next_job_state(Ok(BentoJobState::Succeeded))
        .await;
    worker2_client.set_next_exec_stats(100, 1000).await;
    worker2_client
        .set_next_stark_job_status(SessionStatusRes {
            status: "SUCCEEDED".to_string(),
            error_msg: None,
            state: None,
            elapsed_time: Some(100.0),
            receipt_url: Some("http://receipt".to_string()),
            stats: None,
        })
        .await;

    let request_id = job_queue.create_stark_job(&reqs, "").await?;

    wait_for_request_status_change(&request_id, job_queue.clone()).await?;

    let status = job_queue.get_request_status(&request_id).await?;

    assert_eq!(
        status,
        JobStatus::Stark {
            status: BentoJobState::Succeeded,
            receipt_url: Some("http://receipt".to_string()),
            error_msg: None,
            state: None,
            elapsed_time: Some(100.0),
            stats: None,
        }
    );

    Ok(())
}
