use crate::db::SQLiteDB;
use bonsai_sdk::responses::SnarkReq;
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkStatusRes};
use std::sync::Arc;
use uuid::Uuid;

pub struct JobMonitor {
    db: Arc<SQLiteDB>,
}

impl JobMonitor {
    pub fn new(db: Arc<SQLiteDB>) -> Result<Self, anyhow::Error> {
        Ok(Self { db })
    }

    pub async fn monitor_job(&self, worker_id: String, job_id: String) {
        todo!()
    }
}
