use serde::Serialize;
use url::Url;

pub struct WorkerManager {}

#[derive(Debug, Serialize)]
pub struct WorkerState {
    
}

impl WorkerManager {

    pub async fn new() -> Result<Self, anyhow::Error> {
        Ok(Self {})
    }
    pub async fn register_worker(&self, worker_id: String, rest_api: Url, taskdb: Url) -> Result<i32, anyhow::Error> {
        todo!()
    }

    pub async fn get_workers_status(&self) -> Result<Vec<WorkerState>, anyhow::Error> {
        todo!()
    }
}