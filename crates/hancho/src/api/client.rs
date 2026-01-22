use crate::api::admin_api::{WORKER_REGISTER_PATH, WORKER_STATS_PATH};
use crate::worker_registry::WorkerStats;
use anyhow::{Context, anyhow};
use reqwest::Url;
use serde_json::json;
use std::str::FromStr;

pub struct HanchoClient {
    client: reqwest::Client,
    base_url: String,
}

impl HanchoClient {
    pub fn new(url: String) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: url,
        }
    }

    pub async fn register_worker(
        &self,
        worker_id: &str,
        api_url: &str,
        taskdb_url: &str,
        max_cycles: u32,
    ) -> anyhow::Result<()> {
        let url = Url::from_str(&self.base_url)?.join(WORKER_REGISTER_PATH)?;

        let worker_cfg = json!({"id": worker_id, "api_url": api_url, "taskdb_url": taskdb_url, "max_cycles": max_cycles});

        let resp = self.client.put(url).json(&worker_cfg).send().await?;

        if !resp.status().is_success() {
            Err(anyhow!(
                "Registering worker {} failed. Status: {} Msg: {}",
                worker_id,
                resp.status(),
                resp.text().await?
            ))
        } else {
            Ok(())
        }
    }

    pub async fn get_workers_stats(&self) -> anyhow::Result<Vec<WorkerStats>> {
        let url = Url::from_str(&self.base_url)?.join(WORKER_STATS_PATH)?;

        let resp = self.client.get(url.clone()).send().await?;

        if !resp.status().is_success() {
            return Err(anyhow!(
                "Fetching worker state at {} failed with status {}: {}",
                url,
                resp.status(),
                resp.text().await?
            ));
        }

        let state: Vec<WorkerStats> = resp
            .json()
            .await
            .context("Failed to deserialize worker state response")?;

        Ok(state)
    }
}
