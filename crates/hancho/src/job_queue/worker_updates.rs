use crate::db::HanchoSQLiteDB;
use crate::db::types::{BentoJobState, JobRequestId, JobStatus, WorkerId};
use crate::job_queue::MAX_RETRIES;
use crate::worker_registry::WorkerRegistryMsg;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;

#[derive(Debug, PartialEq)]
pub enum JobQueueMsg {
    // Job successful, request can be completed
    JobSucceeded(JobRequestId, JobStatus),
    // Job failed, may be retried. Status included if available
    JobFailed(JobRequestId, Option<JobStatus>),
    // Job has exceeded the expected duration
    JobTimeout(JobRequestId),
    // Worker is unreachable, retry all running jobs
    WorkerOffline(WorkerId),
}

pub async fn handle_worker_update(
    update: &JobQueueMsg,
    db: Arc<HanchoSQLiteDB>,
    registry_tx: Sender<WorkerRegistryMsg>,
) {
    match update {
        JobQueueMsg::JobSucceeded(request_id, status) => {
            tracing::debug!(
                "Handling JobDone worker update (request: {}, status: {:?})",
                request_id,
                status
            );
            db.update_job_request_state_and_status(request_id, status)
                .await
                .expect("Failed to update job state");
        }
        JobQueueMsg::JobFailed(request_id, status) => {
            tracing::debug!(
                "Handling JobFailed worker update (request_id={})",
                request_id
            );

            let jobs = db.get_worker_jobs_by_request_id(request_id).await;

            match jobs {
                Ok(jobs) => {
                    if jobs.len() >= MAX_RETRIES {
                        tracing::warn!("Max retries reached for job {}", request_id);

                        match status {
                            Some(status) => db
                                .update_job_request_state_and_status(request_id, status)
                                .await
                                .expect("Failed to update job state"),
                            None => db
                                .update_job_request_state(request_id, BentoJobState::Failed)
                                .await
                                .expect("Failed to update job state"),
                        }
                    } else {
                        let res = registry_tx
                            .send(WorkerRegistryMsg::RunJob(request_id.clone()))
                            .await;
                        match res {
                            Ok(()) => {
                                tracing::debug!("Reallocated request {} for retry", request_id);
                            }
                            Err(e) => {
                                tracing::error!("Failed to reallocate job {}: {}", request_id, e);
                            }
                        }
                    }
                }
                Err(e) => tracing::error!(
                    "Failed to get worker jobs from db for request {}: {}",
                    request_id,
                    e
                ),
            }
        }
        JobQueueMsg::WorkerOffline(worker_id) => {
            tracing::debug!("Worker {} reported as being offline", worker_id);
            match registry_tx
                .send(WorkerRegistryMsg::DeregisterWorker(worker_id.clone()))
                .await
            {
                Ok(()) => {}
                Err(e) => tracing::error!("Failed to deregister worker {}: {}", worker_id, e),
            }

            match db.get_running_worker_jobs(worker_id).await {
                Ok(jobs) => {
                    for job in jobs {
                        db.update_worker_job_state(&job.id, BentoJobState::Failed)
                            .await
                            .expect("Failed to update job state");

                        match registry_tx
                            .send(WorkerRegistryMsg::RunJob(job.request_id.clone()))
                            .await
                        {
                            Ok(()) => {}
                            Err(e) => tracing::error!(
                                "Failed to reallocate job {}: {}",
                                job.request_id,
                                e
                            ),
                        }
                    }
                }
                Err(e) => tracing::error!(
                    "Failed to get running worker jobs for worker {}: {}",
                    worker_id,
                    e
                ),
            }
        }
        JobQueueMsg::JobTimeout(request_id) => {
            let jobs = db.get_worker_jobs_by_request_id(request_id).await;

            match jobs {
                Ok(jobs) => {
                    if jobs.len() >= MAX_RETRIES {
                        tracing::error!("Max retries reached for job {}", request_id);

                        db.update_job_request_state(request_id, BentoJobState::Failed)
                            .await
                            .expect("Failed to update job state");
                    } else {
                        let res = registry_tx
                            .send(WorkerRegistryMsg::RunJob(request_id.clone()))
                            .await;
                        match res {
                            Ok(()) => {
                                tracing::debug!("Reallocated request {} for retry", request_id);
                            }
                            Err(e) => {
                                tracing::error!("Failed to reallocate job {}: {}", request_id, e);
                            }
                        }
                    }
                }
                Err(e) => tracing::error!(
                    "Failed to get worker jobs from db for request {}: {}",
                    request_id,
                    e
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::types::BentoJobState;
    use crate::db::types::BentoUuid;
    use crate::job_queue::tests::setup_test;
    use crate::mock_uuid;
    use crate::test_helpers::{init_job_request, init_worker, init_worker_job, wait_for_channel};
    use anyhow::Result;
    use sqlx::SqlitePool;

    #[sqlx::test]
    async fn monitor_handle_done(pool: SqlitePool) -> Result<()> {
        let (db, _, _, _) = setup_test(pool).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let request = init_job_request("request1", db.clone()).await?;

        handle_worker_update(
            &JobQueueMsg::JobSucceeded(
                request.id.clone(),
                JobStatus::Snark {
                    status: BentoJobState::Succeeded,
                    output: None,
                    error_msg: None,
                },
            ),
            db.clone(),
            tx,
        )
        .await;

        assert!(rx.is_empty());

        let res = db.get_job_request(&request.id).await?;
        assert_eq!(res.state, BentoJobState::Succeeded);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_with_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        let worker_id = WorkerId::from("worker1");
        init_worker(&worker_id, &registry).await?;

        let request = init_job_request("request1", db.clone()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        let status = JobStatus::Stark {
            status: BentoJobState::Failed,
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };

        handle_worker_update(
            &JobQueueMsg::JobFailed(request.id.clone(), Some(status)),
            db.clone(),
            tx,
        )
        .await;

        let msg = wait_for_channel(&mut rx).await?;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request.id.clone())));
        assert!(rx.is_empty());

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Running);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_max_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(1);

        let worker_id = WorkerId::from("worker1");
        init_worker(&worker_id, &registry).await?;
        let request = init_job_request("request1", db.clone()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        for i in 0..MAX_RETRIES {
            init_worker_job(
                &worker_id,
                &request.id,
                &mock_uuid!(i + 1),
                db.clone(),
                None,
            )
            .await?;
        }

        let status = JobStatus::Stark {
            status: BentoJobState::Failed,
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };

        handle_worker_update(
            &JobQueueMsg::JobFailed(request.id.clone(), Some(status)),
            db.clone(),
            tx,
        )
        .await;

        assert!(rx.is_empty());

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Failed);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_worker_offline(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);

        let worker1_id = WorkerId::from("worker1");
        init_worker(&worker1_id, &registry).await?;
        let worker2_id = WorkerId::from("worker2");
        init_worker(&worker2_id, &registry).await?;

        let request1 = init_job_request("request1", db.clone()).await?;
        let request2 = init_job_request("request2", db.clone()).await?;

        init_worker_job(&worker1_id, &request1.id, &mock_uuid!(1), db.clone(), None).await?;
        init_worker_job(&worker1_id, &request2.id, &mock_uuid!(2), db.clone(), None).await?;

        handle_worker_update(
            &JobQueueMsg::WorkerOffline(worker1_id.clone()),
            db.clone(),
            tx,
        )
        .await;

        let msg = wait_for_channel(&mut rx).await?;
        assert_eq!(
            msg,
            Some(WorkerRegistryMsg::DeregisterWorker(worker1_id.clone()))
        );

        let msg = wait_for_channel(&mut rx).await?;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request1.id.clone())));

        let msg = wait_for_channel(&mut rx).await?;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request2.id.clone())));

        assert!(rx.is_empty());

        let worker1_jobs = db.get_running_worker_jobs(&worker1_id).await?;
        assert_eq!(worker1_jobs.len(), 0);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_job_timeout(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        let worker_id = WorkerId::from("worker1");
        init_worker(&worker_id, &registry).await?;

        let request = init_job_request("request1", db.clone()).await?;

        init_worker_job(&worker_id, &request.id, &mock_uuid!(1), db.clone(), None).await?;

        handle_worker_update(&JobQueueMsg::JobTimeout(request.id.clone()), db.clone(), tx).await;

        let msg = wait_for_channel(&mut rx).await?;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request.id.clone())));
        assert!(rx.is_empty());

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Running);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_job_timeout_max_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(1);

        let worker_id = WorkerId::from("worker1");
        init_worker(&worker_id, &registry).await?;

        let request = init_job_request("request1", db.clone()).await?;

        for i in 0..MAX_RETRIES {
            init_worker_job(
                &worker_id,
                &request.id,
                &mock_uuid!(i + 1),
                db.clone(),
                None,
            )
            .await?;
        }

        handle_worker_update(&JobQueueMsg::JobTimeout(request.id.clone()), db.clone(), tx).await;

        assert!(rx.is_empty());

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Failed);

        Ok(())
    }
}
