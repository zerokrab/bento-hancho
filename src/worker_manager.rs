use crate::db::HanchoDB;
use crate::db::snark_jobs::{CompressType, SnarkJobEntry};
use crate::db::stark_jobs::StarkJobEntry;
use crate::job_monitor::JobMonitor;
use crate::taskdb_ext;
use anyhow::Context;
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use serde::Serialize;
use sqlx::PgPool;
use std::sync::Arc;
use taskdb::JobState;

const JOB_STATUS_POLLING_INTERVAL: u64 = 10;
pub struct WorkerManager {
    db: Arc<HanchoDB>,
    job_monitor: Arc<JobMonitor>,
}

#[derive(sqlx::FromRow, Debug, Serialize)]
pub struct Worker {
    pub id: String,
    pub rest_api: String,
    pub task_db: String,
    pub running_jobs: i32,
    pub completed_jobs: i32,
    pub failed_jobs: i32,
}

impl WorkerManager {
    pub async fn new(
        db: Arc<HanchoDB>,
        job_monitor: Arc<JobMonitor>,
    ) -> Result<Self, anyhow::Error> {
        Ok(Self { db, job_monitor })
    }
    pub async fn register_worker(
        &self,
        worker_id: String,
        rest_api_url: String,
        taskdb_url: String,
    ) -> Result<(), anyhow::Error> {
        self.db
            .new_worker(worker_id.clone(), rest_api_url, taskdb_url.clone())
            .await?;

        let db = self.db.clone();
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(JOB_STATUS_POLLING_INTERVAL));

            let taskdb_pool = PgPool::connect(&taskdb_url).await.unwrap();

            loop {
                interval.tick().await;

                let update = taskdb_ext::get_job_counts(&taskdb_pool).await;

                match update {
                    Ok(update) => {
                        let res = db.update_worker_job_count(worker_id.clone(), update).await;

                        match res {
                            Ok(_) => tracing::debug!("Updated worker {worker_id} job state"),
                            Err(e) => tracing::error!("Failed to update worker job state: {e}"),
                        }
                    }
                    Err(e) => tracing::error!(
                        "Failed to get job state from taskdb for worker {worker_id}: {e}"
                    ),
                }
            }
        });

        Ok(())
    }

    pub async fn get_workers_job_statuses(&self) -> Result<Vec<Worker>, anyhow::Error> {
        let workers = self.db.get_workers().await?;

        Ok(workers)
    }

    pub async fn create_stark_job(
        &self,
        reqs: ProofReq,
        api_key: String,
    ) -> Result<String, anyhow::Error> {
        let worker = self.db.select_worker().await?;

        let client = Client::from_parts(worker.rest_api, api_key, risc0_zkvm::VERSION)?;

        let session = client
            .create_session(
                reqs.img.clone(),
                reqs.input.clone(),
                reqs.assumptions,
                reqs.execute_only,
            )
            .await
            .context("Failed to submit job to worker")?;

        let job = StarkJobEntry {
            id: session.uuid.to_string(),
            image_id: reqs.img,
            input_id: reqs.input,
            exec_only: reqs.execute_only,
            worker_id: worker.id.clone(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
        };

        self.db
            .new_stark_job(&job)
            .await
            .context("Failed to insert job into database")?;

        self.job_monitor.monitor_job(worker.id, job.id).await;

        Ok(session.uuid.to_string())
    }

    pub async fn create_groth16_job(
        &self,
        reqs: SnarkReq,
        api_key: String,
    ) -> Result<String, anyhow::Error> {
        let worker = self.db.select_worker().await?;

        let client = Client::from_parts(worker.rest_api, api_key, risc0_zkvm::VERSION)?;

        let session = client
            .create_snark(reqs.session_id.clone())
            .await
            .context("Failed to submit job to worker")?;

        let job = SnarkJobEntry {
            id: session.uuid.to_string(),
            session_id: reqs.session_id.clone(),
            compression_type: CompressType::Groth16,
            worker_id: worker.id.clone(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
        };

        self.db
            .new_snark_job(&job)
            .await
            .context("Failed to insert job into database")?;

        self.job_monitor.monitor_job(worker.id, job.id).await;

        Ok(session.uuid)
    }

    pub async fn create_blake3_groth16_job(
        &self,
        reqs: SnarkReq,
        api_key: String,
    ) -> Result<String, anyhow::Error> {
        let worker = self.db.select_worker().await?;

        let client = Client::from_parts(worker.rest_api, api_key, risc0_zkvm::VERSION)?;

        let session = client
            .create_snark(reqs.session_id.clone())
            .await
            .context("Failed to submit job to worker")?;

        let job = SnarkJobEntry {
            id: session.uuid.to_string(),
            session_id: reqs.session_id.clone(),
            compression_type: CompressType::Blake3Groth16,
            worker_id: worker.id.clone(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
        };

        self.db
            .new_snark_job(&job)
            .await
            .context("Failed to insert job into database")?;

        self.job_monitor.monitor_job(worker.id, job.id).await;

        Ok(session.uuid)
    }

    // TODO: If Done/Failed return cached response instead of querying
    pub async fn get_stark_job_status(
        &self,
        api_key: &str,
        job_id: &str,
        worker_id: &str,
    ) -> Result<SessionStatusRes, anyhow::Error> {
        let worker = self
            .db
            .get_worker(worker_id)
            .await
            .context("Failed to lookup worker in database")?;

        let client = Client::from_parts(worker.rest_api, api_key.to_string(), risc0_zkvm::VERSION)
            .context("Failed to create bonsai client")?;

        let session = SessionId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status")?;

        Ok(status)
    }

    pub async fn get_groth16_job_status(
        &self,
        api_key: &str,
        job_id: &str,
        worker_id: &str,
    ) -> Result<SnarkStatusRes, anyhow::Error> {
        let worker = self
            .db
            .get_worker(worker_id)
            .await
            .context("Failed to lookup worker in database")?;

        let client = Client::from_parts(worker.rest_api, api_key.to_string(), risc0_zkvm::VERSION)
            .context("Failed to create bonsai client")?;

        let session = SnarkId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status")?;

        Ok(status)
    }
}
