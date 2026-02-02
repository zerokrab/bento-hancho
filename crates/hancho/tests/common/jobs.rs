use anyhow::{Context, Result, anyhow};
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{SessionStatusRes, SnarkStatusRes};
use hancho::api::client::HanchoClient;
use hancho::db::errors::HanchoDbErr;
use hancho::db::types::{BentoJobState, BentoUuid, JobRequestId, WorkerId};
use hancho::db::{HanchoDB, HanchoSQLiteDB};
use hancho::job_queue::JobQueue;
use risc0_zkvm::compute_image_id;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::error::Elapsed;
use tokio::time::sleep;

const JOB_WAIT_TIMEOUT_SECS: u64 = 60;

async fn find_worker_running_job(
    client: &HanchoClient,
    job_id: JobRequestId,
) -> anyhow::Result<WorkerId> {
    let stats = client.get_workers_stats().await?;

    for s in stats {
        if s.running_jobs.contains(&job_id) {
            return Ok(s.cfg.id.clone());
        }
    }

    Err(anyhow!("Job ID not found in worker stats"))
}

pub async fn wait_for_stark_job_completion(
    client: &Client,
    request: &JobRequestId,
) -> Result<SessionStatusRes> {
    let session = SessionId::new(request.clone());

    let res: Result<SessionStatusRes> =
        tokio::time::timeout(Duration::from_secs(JOB_WAIT_TIMEOUT_SECS), async {
            loop {
                let status = session.status(client).await?;

                match status.status.as_str() {
                    "RUNNING" => {}
                    _ => return Ok(status),
                }
                tracing::info!("Waiting for job to change state...");
                sleep(Duration::from_secs(1)).await;
            }
        })
        .await?;

    res
}

pub async fn wait_for_snark_job_completion(
    client: &Client,
    request: &JobRequestId,
) -> Result<SnarkStatusRes> {
    let snark_id = SnarkId::new(request.clone());

    let res: Result<SnarkStatusRes> =
        tokio::time::timeout(Duration::from_secs(JOB_WAIT_TIMEOUT_SECS), async {
            loop {
                let status = snark_id.status(client).await?;

                match status.status.as_str() {
                    "RUNNING" => {}
                    _ => return Ok(status),
                }
                tracing::info!("Waiting for job to change state...");
                sleep(Duration::from_secs(1)).await;
            }
        })
        .await?;

    res
}

pub async fn create_stark_job(bonsai_client: &Client) -> Result<SessionId> {
    let image_path =
        "tests/sample-job/34a5c9394fb2fd3298ece07c16ec2ed009f6029a360f90f4e93933b55e2184d4.elf";
    let input_path =
        "tests/sample-job/32aae2218d9de591ac26a2620c0bcd23dd045d8c001589e008e3b8670ef7fded.input";

    tracing::debug!("Loading image from {image_path:?}");
    let elf = std::fs::read(image_path)
        .with_context(|| format!("Failed to load image file: {image_path:?}"))?;
    tracing::debug!("Loading image from {input_path:?}");
    let input = std::fs::read(input_path)
        .with_context(|| format!("Failed to load input file: {input_path:?}"))?;

    // Compute the image_id, then upload the ELF with the image_id as its key.
    let image_id = hex::encode(compute_image_id(&elf)?);
    bonsai_client.upload_img(&image_id, elf.to_vec()).await?;

    // Prepare input data and upload it.
    let input_id = bonsai_client.upload_input(input).await?;

    let assumptions: Vec<String> = vec![];
    let execute_only = false;

    // Start a session running the prover
    let session = bonsai_client
        .create_session(image_id, input_id, assumptions, execute_only)
        .await?;

    tracing::info!("Created stark job: {}", session.uuid);

    Ok(session)
}

pub async fn create_snark_job(bonsai_client: &Client, session_id: &str) -> Result<SnarkId> {
    let res = bonsai_client.create_snark(session_id.to_string()).await?;

    tracing::info!("Created snark job: {}", res.uuid);

    Ok(res)
}

pub async fn wait_for_request_status_change(
    request_id: &JobRequestId,
    job_queue: Arc<JobQueue>,
) -> std::result::Result<BentoJobState, Elapsed> {
    let res = tokio::time::timeout(Duration::from_secs(JOB_WAIT_TIMEOUT_SECS), async {
        let mut interval = tokio::time::interval(Duration::from_secs(1));

        loop {
            let status = job_queue.get_request_status(request_id).await.unwrap();

            match status.status() {
                BentoJobState::Failed => return Ok(BentoJobState::Failed),
                BentoJobState::Succeeded => return Ok(BentoJobState::Succeeded),
                BentoJobState::Running => {
                    tracing::info!("Request {request_id} still running")
                }
            }

            interval.tick().await;
        }
    })
    .await?;

    res
}

pub async fn wait_for_job_completion(job_id: &BentoUuid, db: Arc<HanchoSQLiteDB>) -> Result<()> {
    let res = tokio::time::timeout(Duration::from_secs(JOB_WAIT_TIMEOUT_SECS), async {
        let mut interval = tokio::time::interval(Duration::from_secs(1));

        // Wait for job to exist in DB
        loop {
            match db.get_worker_job(job_id).await {
                Ok(_) => break,
                Err(HanchoDbErr::WorkerJobNotFound(..)) => {}
                Err(e) => return Err(anyhow!(e)),
            }

            tracing::info!("Waiting for {job_id} to exist in DB");

            interval.tick().await;
        }

        // Wait for job to change from "running" state
        loop {
            let state = match db.get_worker_job(job_id).await {
                Ok(status) => status.state,
                Err(e) => return Err(anyhow!(e)),
            };

            if state != BentoJobState::Running {
                return Ok(());
            } else {
                tracing::info!("Waiting for job {job_id} to complete. Current state: {state}...");
            }

            interval.tick().await;
        }
    })
    .await?;

    res
}
