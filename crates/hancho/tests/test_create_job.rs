mod common;

use crate::common::{setup_test, wait_for_terminal_state};
use anyhow::Result;
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use hancho::db::types::{BentoJobState, BentoUuid, JobStatus};
use hancho::mock_uuid;
use hancho::test_helpers::bento_api_mock::MockBentoClient;
use hancho::test_helpers::init_worker_registry;
use workflow_common::CompressType;

#[tokio::test(flavor = "multi_thread")]
async fn test_create_stark_job() -> Result<()> {
    let ctx = setup_test().await?;

    init_worker_registry(1, &ctx.worker_registry).await?;

    let reqs = ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let job_id: BentoUuid = mock_uuid!(1);

    {
        let binding = ctx.worker_registry.workers.read().await;
        let worker_client =
            MockBentoClient::from_dyn_bento(&binding.get("worker1").unwrap().bento_client);
        worker_client.set_job_ids(vec![job_id.clone()]).await;
        worker_client
            .set_job_states(
                &job_id,
                vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
            )
            .await;
        worker_client.set_next_exec_stats(&job_id, 100, 1000).await;
        worker_client
            .set_next_stark_job_status(
                &job_id,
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
    } // read guard dropped here before job dispatch

    let request_id = ctx.job_queue.create_stark_request(&reqs, "").await?;

    wait_for_terminal_state(&request_id, ctx.job_queue.clone(), ctx.completion.clone()).await?;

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

#[tokio::test(flavor = "multi_thread")]
async fn test_create_stark_job_exec_only() -> Result<()> {
    let ctx = setup_test().await?;

    init_worker_registry(1, &ctx.worker_registry).await?;

    let job1_id = mock_uuid!(1);
    let job2_id = mock_uuid!(2);

    {
        let binding = ctx.worker_registry.workers.read().await;
        let worker_client =
            MockBentoClient::from_dyn_bento(&binding.get("worker1").unwrap().bento_client);
        worker_client
            .set_job_ids(vec![job1_id.clone(), job2_id.clone()])
            .await;
        worker_client
            .set_job_states(
                &job1_id,
                vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
            )
            .await;
        worker_client.set_next_exec_stats(&job1_id, 100, 1000).await;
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
        worker_client
            .set_job_states(
                &job2_id,
                vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
            )
            .await;
        worker_client.set_next_exec_stats(&job2_id, 100, 1000).await;
        worker_client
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
    } // read guard dropped before job dispatch

    // Initial job, exec only
    let reqs = ProofReq {
        img: "image".to_string(),
        input: "input".to_string(),
        assumptions: vec![],
        execute_only: true,
        exec_cycle_limit: None,
    };

    let request_id = ctx.job_queue.create_stark_request(&reqs, "").await?;

    wait_for_terminal_state(&request_id, ctx.job_queue.clone(), ctx.completion.clone()).await?;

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

    // Second job, prove with same image/input
    let reqs = ProofReq {
        img: "image".to_string(),
        input: "input".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    };

    let request_id = ctx.job_queue.create_stark_request(&reqs, "").await?;
    wait_for_terminal_state(&request_id, ctx.job_queue.clone(), ctx.completion.clone()).await?;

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

    let jobs = ctx.db.get_worker_jobs_by_request_id(&request_id).await?;
    assert_eq!(jobs.len(), 1);
    assert!(jobs.first().unwrap().expected_by.is_some());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_create_snark_job() -> Result<()> {
    let ctx = setup_test().await?;

    init_worker_registry(1, &ctx.worker_registry).await?;

    let job_id = mock_uuid!(1);

    {
        let binding = ctx.worker_registry.workers.read().await;
        let worker_client =
            MockBentoClient::from_dyn_bento(&binding.get("worker1").unwrap().bento_client);
        worker_client.set_job_ids(vec![job_id.clone()]).await;
        worker_client
            .set_job_states(
                &job_id,
                vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
            )
            .await;
        worker_client.set_next_exec_stats(&job_id, 100, 1000).await;
        worker_client
            .set_next_snark_job_status(
                &job_id,
                SnarkStatusRes {
                    status: "SUCCEEDED".to_string(),
                    output: Some("http://receipt".to_string()),
                    error_msg: None,
                },
            )
            .await;
    } // read guard dropped before job dispatch

    let reqs = SnarkReq {
        session_id: "some_uuid".to_string(),
    };

    let request_id = ctx
        .job_queue
        .create_snark_request(&reqs, CompressType::Groth16, "")
        .await?;

    wait_for_terminal_state(&request_id, ctx.job_queue.clone(), ctx.completion.clone()).await?;

    let status = ctx.job_queue.get_request_status(&request_id).await?;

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
async fn test_create_snark_blake3_job() -> Result<()> {
    let ctx = setup_test().await?;

    init_worker_registry(1, &ctx.worker_registry).await?;

    let job_id = mock_uuid!(1);

    let workers = ctx.worker_registry.workers.read().await;
    let worker_client =
        MockBentoClient::from_dyn_bento(&workers.get("worker1").unwrap().bento_client);

    worker_client.set_job_ids(vec![job_id.clone()]).await;
    worker_client
        .set_job_states(
            &job_id,
            vec![Ok(BentoJobState::Running), Ok(BentoJobState::Succeeded)],
        )
        .await;
    worker_client.set_next_exec_stats(&job_id, 100, 1000).await;
    worker_client
        .set_next_snark_job_status(
            &job_id,
            SnarkStatusRes {
                status: "SUCCEEDED".to_string(),
                output: Some("http://receipt".to_string()),
                error_msg: None,
            },
        )
        .await;

    let reqs = SnarkReq {
        session_id: "some_uuid".to_string(),
    };

    let request_id = ctx
        .job_queue
        .create_snark_request(&reqs, CompressType::Blake3Groth16, "")
        .await?;

    wait_for_terminal_state(&request_id, ctx.job_queue.clone(), ctx.completion.clone()).await?;

    let status = ctx.job_queue.get_request_status(&request_id).await?;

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
