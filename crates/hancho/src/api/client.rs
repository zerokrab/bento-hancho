use crate::worker_registry::WorkerInfo;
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
        let path = format!("/workers/{}", worker_id);
        let url = Url::from_str(&self.base_url)?.join(&path)?;

        let worker_cfg = json!({
            "api_url": api_url,
            "taskdb_url": taskdb_url,
            "max_cycles": max_cycles
        });

        let resp = self.client.put(url).json(&worker_cfg).send().await?;

        if resp.status().is_success() {
            Ok(())
        } else {
            Err(anyhow!(
                "Registering worker {} failed. Status: {} Msg: {}",
                worker_id,
                resp.status(),
                resp.text().await?
            ))
        }
    }

    pub async fn get_workers_stats(&self) -> anyhow::Result<Vec<WorkerInfo>> {
        let url = Url::from_str(&self.base_url)?.join("/workers")?;

        let resp = self.client.get(url.clone()).send().await?;

        if !resp.status().is_success() {
            return Err(anyhow!(
                "Fetching worker state at {} failed with status {}: {}",
                url,
                resp.status(),
                resp.text().await?
            ));
        }

        let state: Vec<WorkerInfo> = resp
            .json()
            .await
            .context("Failed to deserialize worker state response")?;

        Ok(state)
    }
}
