use crate::db::HanchoDB;
use crate::db::types::{
    JobParams, JobRequest, JobRequestId, JobStatus, SnarkParams, SnarkStatus, StarkParams,
    StarkStatus,
};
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

#[derive(Clone, Debug, PartialEq)]
pub enum JobUpdateState {
    Done,
    Failed,
}
#[derive(Clone, Debug)]
pub struct JobUpdate {
    pub request_id: JobRequestId,
    pub state: JobUpdateState,
}

pub struct JobQueue<DB: HanchoDB, W: WorkerTrait<DB>> {
    db: Arc<DB>,
    worker_registry: Arc<WorkerRegistry<W, DB>>,
    job_updates: Option<Receiver<JobUpdate>>,
}

impl<DB, W> JobQueue<DB, W>
where
    DB: HanchoDB + Send + Sync + 'static,
    W: WorkerTrait<DB> + Send + Sync + Serialize + 'static,
{
    pub fn new(
        db: Arc<DB>,
        worker_registry: Arc<WorkerRegistry<W, DB>>,
        job_updates: Receiver<JobUpdate>,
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
            status: JobStatus::Stark(StarkStatus::default()),
        };

        self.db
            .new_job_request(&request)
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
            status: JobStatus::Snark(SnarkStatus::default()),
        };

        self.db
            .new_job_request(&request)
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
                tracing::debug!(
                    "Handling job update. State={:?} RequestId={}",
                    update.state,
                    update.request_id
                );
                match update.state {
                    JobUpdateState::Done => {
                        db.update_job_request_state(&update.request_id, JobState::Done)
                            .await
                            .expect("Failed to update job state");
                    }
                    JobUpdateState::Failed => {
                        let jobs = db.get_worker_jobs_by_request_id(&update.request_id).await;
                        match jobs {
                            Ok(jobs) => {
                                if jobs.len() >= MAX_RETRIES {
                                    tracing::error!(
                                        "Max retries reached for job {}",
                                        update.request_id
                                    );

                                    db.update_job_request_state(
                                        &update.request_id,
                                        JobState::Failed,
                                    )
                                    .await
                                    .expect("Failed to update job state");
                                } else {
                                    let res =
                                        worker_registry.allocate_job(&update.request_id).await;
                                    match res {
                                        Ok(_) => {
                                            tracing::debug!(
                                                "Reallocated request {} for retry",
                                                update.request_id
                                            );
                                        }
                                        Err(e) => tracing::error!(
                                            "Failed to reallocate job {}: {}",
                                            update.request_id,
                                            e
                                        ),
                                    }
                                }
                            }
                            Err(e) => tracing::error!(
                                "Failed to get worker jobs from db for request {}: {}",
                                update.request_id,
                                e
                            ),
                        }
                    }
                }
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
    use crate::test_helpers::{init_job_request, init_logger, init_worker, init_worker_job};
    use crate::worker_registry::worker::mock::MockWorker;
    use anyhow::Result;
    use sqlx::SqlitePool;
    use tokio::sync::mpsc::Sender;

    async fn setup_test(
        pool: SqlitePool,
    ) -> Result<(
        Arc<HanchoSQLiteDB>,
        Arc<WorkerRegistry<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB>>,
        JobQueue<HanchoSQLiteDB, MockWorker<HanchoSQLiteDB>>,
        Sender<JobUpdate>,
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

    #[sqlx::test]
    async fn monitor_handle_done(pool: SqlitePool) -> Result<()> {
        let (db, _, mut queue, sender) = setup_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;

        queue.start_monitor().await?;

        sender
            .send(JobUpdate {
                request_id: request.id.clone(),
                state: JobUpdateState::Done,
            })
            .await?;
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        let res = db.get_job_request(&request.id).await?;
        assert_eq!(res.state, JobState::Done);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_with_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, mut queue, sender) = setup_test(pool).await?;

        init_worker("worker1", &registry).await?;

        let request = init_job_request("request1", db.as_ref()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        queue.start_monitor().await?;
        sender
            .send(JobUpdate {
                request_id: request.id.clone(),
                state: JobUpdateState::Failed,
            })
            .await?;
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, JobState::Running);

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 1);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_no_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, mut queue, sender) = setup_test(pool).await?;

        let worker = init_worker("worker1", &registry).await?;
        let request = init_job_request("request1", db.as_ref()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        queue.start_monitor().await?;

        for _ in 0..MAX_RETRIES {
            init_worker_job(&worker.id, &request.id, &*db, None).await?;
        }

        sender
            .send(JobUpdate {
                request_id: request.id.clone(),
                state: JobUpdateState::Failed,
            })
            .await?;

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, JobState::Failed);

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 3);

        Ok(())
    }
}
