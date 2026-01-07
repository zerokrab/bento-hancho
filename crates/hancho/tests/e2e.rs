use anyhow::{Context, Result, anyhow};
use bonsai_sdk::non_blocking::{Client, SessionId};
use hancho::api::client as hancho_client;
use risc0_zkvm::compute_image_id;
use serde::Serialize;

#[derive(Serialize)]
struct WorkerInfo {
    id: &'static str,
    rest_api: &'static str,
    taskdb: &'static str,
}

const HANCHO_URL: &str = "http://localhost:8000";

const WORKER1: WorkerInfo = WorkerInfo {
    id: "worker1",
    rest_api: "http://worker1-rest_api:8081",
    taskdb: "postgresql://worker:password@worker1-postgres:8541",
};
const WORKER2: WorkerInfo = WorkerInfo {
    id: "worker2",
    rest_api: "http://worker2-rest_api:8081",
    taskdb: "postgresql://worker:password@worker2-postgres:8542",
};

const WORKER3: WorkerInfo = WorkerInfo {
    id: "worker3",
    rest_api: "http://worker3-rest_api:8081",
    taskdb: "postgresql://worker:password@worker3-postgres:8543",
};

async fn setup_workers(client: &reqwest::Client) -> Result<()> {
    let state = hancho_client::get_workers_state(client, HANCHO_URL).await?;

    if state.is_empty() {
        hancho_client::register_worker(
            &client,
            HANCHO_URL,
            WORKER1.id,
            WORKER1.rest_api,
            WORKER1.taskdb,
        )
        .await?;
        hancho_client::register_worker(
            &client,
            HANCHO_URL,
            WORKER2.id,
            WORKER2.rest_api,
            WORKER2.taskdb,
        )
        .await?;
        hancho_client::register_worker(
            &client,
            HANCHO_URL,
            WORKER3.id,
            WORKER3.rest_api,
            WORKER3.taskdb,
        )
        .await?;
    } else if state.len() != 3 {
        return Err(anyhow!("unexpected number of workers: {}", state.len()));
    }

    Ok(())
}

async fn create_stark_job(client: &Client) -> Result<SessionId> {
    let image_path =
        "tests/sample-job/34a5c9394fb2fd3298ece07c16ec2ed009f6029a360f90f4e93933b55e2184d4.elf";
    let input_path =
        "tests/sample-job/32aae2218d9de591ac26a2620c0bcd23dd045d8c001589e008e3b8670ef7fded.input";

    tracing::debug!("Loading image from {image_path:?}");
    let elf = std::fs::read(&image_path)
        .with_context(|| format!("Failed to load image file: {image_path:?}"))?;
    tracing::debug!("Loading image from {input_path:?}");
    let input = std::fs::read(&input_path)
        .with_context(|| format!("Failed to load input file: {input_path:?}"))?;

    // Compute the image_id, then upload the ELF with the image_id as its key.
    let image_id = hex::encode(compute_image_id(&elf)?);
    client.upload_img(&image_id, elf.to_vec()).await?;

    // Prepare input data and upload it.
    let input_id = client.upload_input(input).await?;

    let assumptions: Vec<String> = vec![];
    let execute_only = false;

    // Start a session running the prover
    let session = client
        .create_session(image_id, input_id, assumptions, execute_only)
        .await?;

    Ok(session)
}

#[tokio::test]
async fn test_create_stark_job() -> Result<()> {
    let http_client = reqwest::Client::new();
    setup_workers(&http_client).await?;

    // Call hancho /sessions/create with job info
    let bonsai_client =
        Client::from_parts(HANCHO_URL.to_string(), "".to_string(), risc0_zkvm::VERSION)?;
    let session = create_stark_job(&bonsai_client).await?;

    // Query status with /sessions/status/:job_id
    let _ = session.status(&bonsai_client).await?;

    Ok(())
}
