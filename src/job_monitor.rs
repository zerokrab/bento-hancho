use crate::db::HanchoDB;
use std::sync::Arc;

pub struct JobMonitor {
    db: Arc<HanchoDB>,
}

impl JobMonitor {
    pub fn new(db: Arc<HanchoDB>) -> Result<Self, anyhow::Error> {
        Ok(Self { db })
    }

    pub async fn monitor_job(&self, worker_id: String, job_id: String) {
        todo!()
    }
}
