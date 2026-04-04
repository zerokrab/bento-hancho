mod common;

use crate::common::{setup_test, wait_for_request_status_change};
use anyhow::Result;
use bonsai_sdk::responses::{ProofReq, SessionStatusRes};
use hancho::db::types::{BentoJobState, BentoUuid, JobStatus};
use hancho::mock_uuid;
use hancho::test_helpers::bento_api_mock::MockBentoClient;
use hancho::test_helpers::init_worker_registry;
use hancho::worker::WorkerState;
use hancho::worker::errors::WorkerErr;
use std::array;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_retry_failed_state_job() -> Result<()> {
    let ctx = setup_test().await?;

    init_worker_registry(1, &ctx.worker_registry).await?;
    init_worker_registry(2, &ctx.worker_registry).await?;

    let job1_id = mock_uuid!(1);
    let job2_id = mock_uuid!(2);

    let reqs = ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let bento1 = ctx
        .worker_registry
        .workers
        .read()
        .await
        .get("worker1")
        .unwrap()
        .bento_client
        .clone();
    let worker1_client = MockBentoClient::from_dyn_bento(&bento1);

    worker1_client.set_job_ids(vec![job1_id.clone()]).await;
    worker1_client
        .set_job_states(
            &job1_id,
            vec![Ok(BentoJobState::Running), Ok(BentoJobState::Failed)],
        )
        .await;

    worker1_client
        .set_next_stark_job_status(
            &job1_id,
            SessionStatusRes {
                status: "FAILED".to_string(),
                error_msg: Some("error".to_string()),
                state: None,
                elapsed_time: None,
                receipt_url: None,
                stats: None,
            },
        )
        .await;

    let bento2 = ctx
        .worker_registry
        .workers
        .read()
        .await
        .get("worker2")
        .unwrap()
        .bento_client
        .clone();
    let worker2_client = MockBentoClient::from_dyn_bento(&bento2);

    worker2_client.set_job_ids(vec![job2_id.clone()]).await;
    worker2_client
        .set_job_states(
            &job2_id,
            vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
        )
        .await;
    worker2_client
        .set_next_exec_stats(&job2_id, 100, 1000)
        .await;
    worker2_client
        .set_next_stark_job_status(
            &job2_id,
            SessionStatusRes {
                status: "SUCCEEDED".to_string(),
                error_msg: None,
                state: None,
                elapsed_time: Some(100.0),
                receipt_url: Some("http://receipt".to_string()),
                stats: None,
            },
        )
        .await;

    let request_id = ctx.job_queue.create_stark_request(&reqs, "").await?;

    wait_for_request_status_change(&request_id, ctx.job_queue.clone()).await?;

    let status = ctx.job_queue.get_request_status(&request_id).await?;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_max_retries_fail_permanently() -> Result<()> {
    let ctx = setup_test().await?;

    init_worker_registry(1, &ctx.worker_registry).await?;

    let job1_id = mock_uuid!(1);
    let job2_id = mock_uuid!(2);
    let job3_id = mock_uuid!(3);

    let reqs = ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let bento = ctx
        .worker_registry
        .workers
        .read()
        .await
        .get("worker1")
        .unwrap()
        .bento_client
        .clone();
    let worker_client = MockBentoClient::from_dyn_bento(&bento);

    worker_client
        .set_job_ids(vec![job1_id.clone(), job2_id.clone(), job3_id.clone()])
        .await;

    for job_id in [&job1_id, &job2_id, &job3_id] {
        worker_client
            .set_job_states(
                job_id,
                vec![Ok(BentoJobState::Running), Ok(BentoJobState::Failed)],
            )
            .await;
        worker_client
            .set_next_stark_job_status(
                job_id,
                SessionStatusRes {
                    status: "FAILED".to_string(),
                    error_msg: Some("worker error".to_string()),
                    state: None,
                    elapsed_time: None,
                    receipt_url: None,
                    stats: None,
                },
            )
            .await;
    }

    let request_id = ctx.job_queue.create_stark_request(&reqs, "").await?;

    wait_for_request_status_change(&request_id, ctx.job_queue.clone()).await?;

    let status = ctx.job_queue.get_request_status(&request_id).await?;

    assert_eq!(
        status,
        JobStatus::Stark {
            status: BentoJobState::Failed,
            receipt_url: None,
            error_msg: Some("worker error".to_string()),
            state: None,
            elapsed_time: None,
            stats: None,
        }
    );

    let jobs = ctx.db.get_worker_jobs_by_request_id(&request_id).await?;
    assert_eq!(jobs.len(), 3);
    assert!(jobs.iter().all(|j| j.state == BentoJobState::Failed));

    let request = ctx.db.get_job_request(&request_id).await?;
    assert_eq!(request.state, BentoJobState::Failed);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_worker_offline_jobs_requeued_and_db_verified() -> Result<()> {
    let ctx = setup_test().await?;

    let (worker1_id, _) = init_worker_registry(1, &ctx.worker_registry).await?;
    let (worker2_id, _) = init_worker_registry(2, &ctx.worker_registry).await?;

    let reqs = ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let job1_id = mock_uuid!(1);
    let job2_id = mock_uuid!(2);

    let bento1 = ctx
        .worker_registry
        .workers
        .read()
        .await
        .get(&worker1_id)
        .unwrap()
        .bento_client
        .clone();
    let worker1_client = MockBentoClient::from_dyn_bento(&bento1);
    worker1_client.set_job_ids(vec![job1_id.clone()]).await;
    worker1_client
        .set_job_states(
            &job1_id,
            vec![
                Ok(BentoJobState::Running),
                Err(WorkerErr::BentoApiConnectionFailed),
            ],
        )
        .await;

    let bento2 = ctx
        .worker_registry
        .workers
        .read()
        .await
        .get(&worker2_id)
        .unwrap()
        .bento_client
        .clone();
    let worker2_client = MockBentoClient::from_dyn_bento(&bento2);
    worker2_client.set_job_ids(vec![job2_id.clone()]).await;
    worker2_client
        .set_job_states(
            &job2_id,
            vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
        )
        .await;
    worker2_client
        .set_next_exec_stats(&job2_id, 100, 1000)
        .await;
    worker2_client
        .set_next_stark_job_status(
            &job2_id,
            SessionStatusRes {
                status: "SUCCEEDED".to_string(),
                error_msg: None,
                state: None,
                elapsed_time: Some(100.0),
                receipt_url: Some("http://receipt".to_string()),
                stats: None,
            },
        )
        .await;

    let request_id = ctx.job_queue.create_stark_request(&reqs, "").await?;

    wait_for_request_status_change(&request_id, ctx.job_queue.clone()).await?;

    assert_eq!(
        ctx.db.get_worker_state(&worker1_id).await?,
        WorkerState::Offline
    );
    assert!(
        ctx.db
            .get_running_worker_jobs(&worker1_id)
            .await?
            .is_empty()
    );

    let jobs = ctx.db.get_worker_jobs_by_request_id(&request_id).await?;
    assert_eq!(jobs.len(), 2);

    let w1 = jobs
        .iter()
        .find(|j| j.worker_id == worker1_id)
        .expect("worker1 job entry");
    let w2 = jobs
        .iter()
        .find(|j| j.worker_id == worker2_id)
        .expect("worker2 job entry");
    assert_eq!(w1.state, BentoJobState::Failed);
    assert_eq!(w2.state, BentoJobState::Succeeded);

    let status = ctx.job_queue.get_request_status(&request_id).await?;
    assert_eq!(status.status(), BentoJobState::Succeeded);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_retry_on_job_timeout() -> Result<()> {
    let ctx = setup_test().await?;

    let (worker1_id, _) = init_worker_registry(1, &ctx.worker_registry).await?;

    let job1_id = mock_uuid!(1);
    let job2_id = mock_uuid!(2);
    let job3_id = mock_uuid!(3);

    // Perform preflight to capture exec stats

    let reqs = ProofReq {
        img: "image".to_string(),
        input: "input".to_string(),
        assumptions: vec![],
        execute_only: true,
        exec_cycle_limit: None,
    };

    let bento = ctx
        .worker_registry
        .workers
        .read()
        .await
        .get(&worker1_id)
        .unwrap()
        .bento_client
        .clone();
    let worker_client = MockBentoClient::from_dyn_bento(&bento);

    worker_client
        .set_job_ids(vec![job1_id.clone(), job2_id.clone(), job3_id.clone()])
        .await;

    worker_client
        .set_job_states(
            &job1_id,
            vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
        )
        .await;

    worker_client.set_next_exec_stats(&job1_id, 10, 1000).await;

    worker_client
        .set_next_stark_job_status(
            &job1_id,
            SessionStatusRes {
                status: "SUCCEEDED".to_string(),
                error_msg: None,
                state: None,
                elapsed_time: Some(100.0),
                receipt_url: Some("http://receipt".to_string()),
                stats: None,
            },
        )
        .await;

    let request1_id = ctx.job_queue.create_stark_request(&reqs, "").await?;

    wait_for_request_status_change(&request1_id, ctx.job_queue.clone()).await?;

    let status = ctx.job_queue.get_request_status(&request1_id).await?;

    assert_eq!(status.status(), BentoJobState::Succeeded);

    // Run prove job, allow timeout

    let reqs = ProofReq {
        img: "image".to_string(),
        input: "input".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let timeout_states: [Result<BentoJobState, WorkerErr>; 50] =
        array::from_fn(|_| Ok(BentoJobState::Running));

    worker_client
        .set_job_states(&job2_id, timeout_states.into_iter().collect())
        .await;
    worker_client
        .set_job_states(
            &job3_id,
            vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
        )
        .await;

    worker_client.set_next_exec_stats(&job3_id, 1, 1).await;

    worker_client
        .set_next_stark_job_status(
            &job3_id,
            SessionStatusRes {
                status: "SUCCEEDED".to_string(),
                error_msg: None,
                state: None,
                elapsed_time: Some(100.0),
                receipt_url: Some("http://receipt".to_string()),
                stats: None,
            },
        )
        .await;

    let request2_id = ctx.job_queue.create_stark_request(&reqs, "").await?;

    wait_for_request_status_change(&request2_id, ctx.job_queue.clone()).await?;

    // Check expected_by is not None
    let job = ctx.db.get_worker_job(&job2_id).await?;
    assert!(job.expected_by.is_some());

    // Check that 2nd job is created
    let jobs = ctx.db.get_worker_jobs_by_request_id(&request2_id).await?;
    assert_eq!(jobs.len(), 2);

    // Check final job leads to request succeeding
    let status = ctx.job_queue.get_request_status(&request2_id).await?;
    assert_eq!(status.status(), BentoJobState::Succeeded);

    Ok(())
}
