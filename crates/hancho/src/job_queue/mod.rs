mod worker_updates;

use crate::db::HanchoDB;
use crate::db::types::{
    JobParams, JobRequest, JobRequestId, JobStatus, SnarkParams, SnarkStatus, StarkParams,
    StarkStatus,
};
pub(crate) use crate::job_queue::worker_updates::WorkerUpdate;
use crate::job_queue::worker_updates::handle_worker_update;
use crate::worker_registry::WorkerRegistry;
use crate::worker_registry::worker::WorkerTrait;
use anyhow::{Context, Result};
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use chrono::Utc;
use serde::Serialize;
use std::sync::Arc;
use taskdb::JobState;
use tokio::spawn;
use tokio::sync::mpsc::Receiver;
use uuid::Uuid;
use workflow_common::CompressType;

const MAX_RETRIES: usize = 3;

pub struct JobQueue<DB: HanchoDB, W: WorkerTrait<DB>> {
    db: Arc<DB>,
    worker_registry: Arc<WorkerRegistry<W, DB>>,
    job_updates: Option<Receiver<WorkerUpdate>>,
}

impl<DB, W> JobQueue<DB, W>
where
    DB: HanchoDB + Send + Sync + 'static,
    W: WorkerTrait<DB> + Send + Sync + Serialize + 'static,
{
    pub fn new(
        db: Arc<DB>,
        worker_registry: Arc<WorkerRegistry<W, DB>>,
        job_updates: Receiver<WorkerUpdate>,
    ) -> Self {
        Self {
            db,
            worker_registry,
            job_updates: Some(job_updates),
        }
    }

    pub async fn create_stark_job(&self, reqs: &ProofReq, api_key: &str) -> Result<JobRequestId> {
        let request_id = Uuid::new_v4().to_string();
        let request = JobRequest {
            id: request_id.to_string(),
            user_id: api_key.to_string(),
            state: JobState::Running,
            created_at: Utc::now(),
            last_updated: None,
            retries: 0,
            params: JobParams::Stark(StarkParams {
                image_id: reqs.img.clone(),
                input_id: reqs.input.clone(),
                assumptions: Default::default(),
                exec_only: reqs.execute_only,
                exec_cycle_limit: reqs.exec_cycle_limit,
            }),
            status: JobStatus::Stark(StarkStatus {
                status: "RUNNING".to_string(),
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            }),
        };

        self.db
            .insert_job_request(&request)
            .await
            .context("Failed to insert job into database")?;

        self.worker_registry.allocate_job(&request_id).await?;

        tracing::debug!("Successfully created stark job request {}", request_id);

        Ok(request_id)
    }

    pub async fn create_groth16_job(
        &self,
        reqs: &SnarkReq,
        compression: CompressType,
        api_key: &str,
    ) -> Result<JobRequestId> {
        let request_id = Uuid::new_v4().to_string();
        let request = JobRequest {
            id: request_id.clone(),
            user_id: api_key.to_string(),
            state: JobState::Running,
            created_at: Utc::now(),
            last_updated: None,
            retries: 0,
            params: JobParams::Snark(SnarkParams {
                session_id: reqs.session_id.clone(),
                compression,
            }),
            status: JobStatus::Snark(SnarkStatus{
                status: "RUNNING".to_string(),
                output: None,
                error_msg: None,
            }),
        };

        self.db
            .insert_job_request(&request)
            .await
            .context("Failed to insert job into database")?;

        self.worker_registry.allocate_job(&request_id).await?;

        tracing::debug!("Successfully created groth16 job request {}", request_id);

        Ok(request_id)
    }

    pub async fn get_request_status(&self, job_id: &JobRequestId) -> Result<JobStatus> {
        let job = self.db.get_job_request(job_id).await?;

        Ok(job.status)
    }

    pub async fn start_monitor(&mut self) -> Result<()> {
        let mut updates = self
            .job_updates
            .take()
            .expect("Job updates receiver already taken");
        let db = self.db.clone();
        let worker_registry = self.worker_registry.clone();

        spawn(async move {
            while let Some(update) = updates.recv().await {
                handle_worker_update(&update, db.as_ref(), worker_registry.as_ref()).await;
            }
        });

        tracing::debug!("Started job queue monitor");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HanchoSQLiteDB;
    use crate::test_helpers::{init_logger, init_worker};
    use crate::worker_registry::worker::mock::MockWorker;
    use anyhow::Result;
    use sqlx::SqlitePool;
    use tokio::sync::mpsc::Sender;

    pub async fn setup_test(
        pool: SqlitePool,
    ) -> anyhow::Result<(
        Arc<HanchoSQLiteDB>,
        Arc<WorkerRegistry<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB>>,
        JobQueue<HanchoSQLiteDB, MockWorker<HanchoSQLiteDB>>,
        Sender<WorkerUpdate>,
    )> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool).await?);
        let (sender, receiver) = tokio::sync::mpsc::channel(100);
        let registry: Arc<WorkerRegistry<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB>> =
            Arc::new(WorkerRegistry::new(db.clone(), sender.clone(), None).await?);
        let queue = JobQueue::new(db.clone(), registry.clone(), receiver);

        Ok((db, registry, queue, sender))
    }

    #[sqlx::test]
    async fn create_stark_job(pool: SqlitePool) -> Result<()> {
        let (db, registry, queue, _) = setup_test(pool).await?;

        init_worker("worker1", &registry).await?;

        let reqs = ProofReq {
            img: "".to_string(),
            input: "".to_string(),
            assumptions: vec![],
            execute_only: false,
            exec_cycle_limit: None,
        };

        let request_id = queue.create_stark_job(&reqs, "").await?;

        let _ = db.get_job_request(&request_id).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request_id).await?;
        assert_eq!(jobs.len(), 1);

        Ok(())
    }

    #[sqlx::test]
    async fn create_snark_job(pool: SqlitePool) -> Result<()> {
        let (db, registry, queue, _) = setup_test(pool).await?;

        init_worker("worker1", &registry).await?;

        let reqs = SnarkReq {
            session_id: "".to_string(),
        };

        let request_id = queue
            .create_groth16_job(&reqs, CompressType::Groth16, "")
            .await?;

        let _ = db.get_job_request(&request_id).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request_id).await?;
        assert_eq!(jobs.len(), 1);

        Ok(())
    }
}
