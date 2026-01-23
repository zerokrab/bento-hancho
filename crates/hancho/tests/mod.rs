use crate::docker::{setup_docker_manager, setup_docker_worker};
use crate::utils::{create_stark_job, wait_for_stark_job_completion};
use anyhow::{Result, anyhow};
use bonsai_sdk::non_blocking::Client;
use hancho::api::client::HanchoClient;
use hancho::db::WorkerId;
use serde::Serialize;
use std::sync::Once;
use std::time::Duration;
use tokio::time::sleep;

mod docker;
mod test_simple_job;
mod utils;

pub const HANCHO_URL: &str = "http://localhost:8000";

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

#[derive(Serialize)]
struct WorkerInfo {
    id: &'static str,
    api_url: &'static str,
    taskdb_url: &'static str,
    max_cycles: u32,
}

const WORKER1: WorkerInfo = WorkerInfo {
    id: "worker1",
    api_url: "http://worker1-rest_api:8081",
    taskdb_url: "postgresql://worker:password@worker1-postgres:5401/taskdb",
    max_cycles: 1000,
};
const WORKER2: WorkerInfo = WorkerInfo {
    id: "worker2",
    api_url: "http://worker2-rest_api:8081",
    taskdb_url: "postgresql://worker:password@worker2-postgres:5402/taskdb",
    max_cycles: 1000,
};

const WORKER3: WorkerInfo = WorkerInfo {
    id: "worker3",
    api_url: "http://worker3-rest_api:8081",
    taskdb_url: "postgresql://worker:password@worker3-postgres:5403/taskdb",
    max_cycles: 1000,
};

pub async fn setup_workers(client: &HanchoClient, count: u32) -> Result<()> {
    let state = client.get_workers_stats().await?;

    if state.is_empty() {
        tracing::info!("No worker state found, will initialize");

        match count {
            1 => {
                client
                    .register_worker(
                        WORKER1.id,
                        WORKER1.api_url,
                        WORKER1.taskdb_url,
                        WORKER1.max_cycles,
                    )
                    .await?;
            }
            2 => {
                client
                    .register_worker(
                        WORKER1.id,
                        WORKER1.api_url,
                        WORKER1.taskdb_url,
                        WORKER1.max_cycles,
                    )
                    .await?;

                client
                    .register_worker(
                        WORKER2.id,
                        WORKER2.api_url,
                        WORKER2.taskdb_url,
                        WORKER2.max_cycles,
                    )
                    .await?;
            }
            3 => {
                client
                    .register_worker(
                        WORKER1.id,
                        WORKER1.api_url,
                        WORKER1.taskdb_url,
                        WORKER1.max_cycles,
                    )
                    .await?;

                client
                    .register_worker(
                        WORKER2.id,
                        WORKER2.api_url,
                        WORKER2.taskdb_url,
                        WORKER2.max_cycles,
                    )
                    .await?;
                client
                    .register_worker(
                        WORKER3.id,
                        WORKER3.api_url,
                        WORKER3.taskdb_url,
                        WORKER3.max_cycles,
                    )
                    .await?;
            }
            _ => return Err(anyhow!("Unexpected number of workers to register")),
        }
    } else {
        return Err(anyhow!("Workers already initialized"));
    }

    Ok(())
}
