pub(crate) use crate::db::{JobEntry, SQLiteDB, Worker};
use crate::job_monitor::JobMonitor;
use crate::taskdb_ext;
use anyhow::Context;
use bonsai_sdk::non_blocking::Client;
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use sqlx::PgPool;
use std::sync::Arc;
use taskdb::JobState;
use uuid::Uuid;

const JOB_STATUS_POLLING_INTERVAL: u64 = 10;
pub struct WorkerManager {
    db: Arc<SQLiteDB>,
    job_monitor: Arc<JobMonitor>,
}

impl WorkerManager {
    pub async fn new(
        db: Arc<SQLiteDB>,
        job_monitor: Arc<JobMonitor>,
    ) -> Result<Self, anyhow::Error> {
        // TODO: Init state on startup

        Ok(Self {
            db,
            job_monitor,
            // worker_state: Arc::new(RwLock::new(HashMap::new())),
        })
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
                            Err(e) => tracing::error!("Failed to update worker job state: {e}")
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
        let worker = self.db.allocate_job().await?;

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

        let job = JobEntry {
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
            .new_job(&job)
            .await
            .context("Failed to insert job into database")?;

        self.job_monitor.monitor_job(worker.id, job.id).await;

        Ok(session.uuid.to_string())
    }

    pub async fn create_groth16_job(
        &self,
        reqs: SnarkReq,
        api_key: String,
    ) -> Result<Uuid, anyhow::Error> {
        todo!()
    }

    pub async fn create_blake3_groth16_job(
        &self,
        reqs: SnarkReq,
        api_key: String,
    ) -> Result<Uuid, anyhow::Error> {
        todo!()
    }

    pub async fn get_stark_job_status(
        &self,
        job_id: Uuid,
    ) -> Result<SessionStatusRes, anyhow::Error> {
        todo!()
    }

    pub async fn get_groth16_job_status(
        &self,
        job_id: Uuid,
    ) -> Result<SnarkStatusRes, anyhow::Error> {
        todo!()
    }

    pub async fn get_blake3_groth16_job_status(
        &self,
        job_id: Uuid,
    ) -> Result<SnarkStatusRes, anyhow::Error> {
        todo!()
    }
}
