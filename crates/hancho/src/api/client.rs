use crate::api::admin_api::{WORKER_REGISTER_PATH, WORKER_STATUS_PATH};
use crate::worker_registry::worker::WorkerConfig;
use anyhow::{Context, anyhow};
use reqwest::Url;
use serde_json::json;
use std::str::FromStr;

pub async fn register_worker(
    client: &reqwest::Client,
    hancho_url: &str,
    worker_id: &str,
    rest_api_url: &str,
    taskdb_url: &str,
) -> anyhow::Result<()> {
    let url = Url::from_str(hancho_url)?.join(WORKER_REGISTER_PATH)?;

    let worker_cfg =
        json!({"id": worker_id, "rest_api_url": rest_api_url, "taskdb_url": taskdb_url});

    let resp = client.put(url).json(&worker_cfg).send().await?;

    if !resp.status().is_success() {
        Err(anyhow!(
            "Registering worker {} failed with status {}",
            worker_id,
            resp.status()
        ))
    } else {
        Ok(())
    }
}

pub async fn get_workers_state(
    client: &reqwest::Client,
    hancho_url: &str,
) -> anyhow::Result<Vec<WorkerConfig>> {
    let url = Url::from_str(hancho_url)?.join(WORKER_STATUS_PATH)?;

    let resp = client.get(url.clone()).send().await?;

    if !resp.status().is_success() {
        return Err(anyhow!(
            "Fetching worker state at {} failed with status {}",
            url,
            resp.status(),
        ));
    }

    let state: Vec<WorkerConfig> = resp
        .json()
        .await
        .context("Failed to deserialize worker state response")?;

    Ok(state)
}
