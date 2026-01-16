use crate::db::HanchoDB;
use crate::db::types::{JobRequestId, WorkerId};
use crate::job_queue::MAX_RETRIES;
use crate::worker_registry::WorkerRegistry;
use crate::worker_registry::worker::WorkerTrait;
use serde::Serialize;
use taskdb::JobState;

#[derive(Debug, PartialEq)]
pub enum WorkerUpdate {
    JobDone(JobRequestId),
    JobFailed(JobRequestId),
    WorkerOffline(WorkerId),
}

pub async fn handle_worker_update<DB, W>(
    update: &WorkerUpdate,
    db: &DB,
    worker_registry: &WorkerRegistry<W, DB>,
) where
    DB: HanchoDB + Send + Sync,
    W: WorkerTrait<DB> + Send + Sync + Serialize + 'static,
{
    match update {
        WorkerUpdate::JobDone(request_id) => {
            tracing::debug!("Handling JobDone worker update (request_id={})", request_id);
            db.update_job_request_state(&request_id, JobState::Done)
                .await
                .expect("Failed to update job state");
        }
        WorkerUpdate::JobFailed(request_id) => {
            tracing::debug!(
                "Handling JobFailed worker update (request_id={})",
                request_id
            );
            let jobs = db.get_worker_jobs_by_request_id(&request_id).await;
            match jobs {
                Ok(jobs) => {
                    if jobs.len() >= MAX_RETRIES {
                        tracing::error!("Max retries reached for job {}", request_id);

                        db.update_job_request_state(&request_id, JobState::Failed)
                            .await
                            .expect("Failed to update job state");
                    } else {
                        let res = worker_registry.allocate_job(&request_id).await;
                        match res {
                            Ok(_) => {
                                tracing::debug!("Reallocated request {} for retry", request_id);
                            }
                            Err(e) => {
                                tracing::error!("Failed to reallocate job {}: {}", request_id, e)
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
        WorkerUpdate::WorkerOffline(worker_id) => {
            match worker_registry.deregister_worker(&worker_id).await {
                Ok(_) => {}
                Err(e) => tracing::error!("Failed to deregister worker {}: {}", worker_id, e),
            }

            match db.get_running_worker_jobs(&worker_id).await {
                Ok(jobs) => {
                    for job in jobs {
                        db.update_worker_job_state(&job.id, JobState::Failed)
                            .await
                            .expect("Failed to update job state");

                        match worker_registry.allocate_job(&job.request_id).await {
                            Ok(_) => {}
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job_queue::tests::setup_test;
    use crate::test_helpers::{init_job_request, init_worker, init_worker_job};
    use sqlx::SqlitePool;

    #[sqlx::test]
    async fn monitor_handle_done(pool: SqlitePool) -> anyhow::Result<()> {
        let (db, worker_registry, mut queue, sender) = setup_test(pool).await?;

        let request = init_job_request("request1", db.as_ref()).await?;

        handle_worker_update(
            &WorkerUpdate::JobDone(request.id.clone()),
            db.as_ref(),
            worker_registry.as_ref(),
        )
        .await;

        let res = db.get_job_request(&request.id).await?;
        assert_eq!(res.state, JobState::Done);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_with_retries(pool: SqlitePool) -> anyhow::Result<()> {
        let (db, registry, mut queue, sender) = setup_test(pool).await?;

        init_worker("worker1", &registry).await?;

        let request = init_job_request("request1", db.as_ref()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        handle_worker_update(
            &WorkerUpdate::JobFailed(request.id.clone()),
            db.as_ref(),
            registry.as_ref(),
        )
        .await;

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, JobState::Running);

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 1);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_no_retries(pool: SqlitePool) -> anyhow::Result<()> {
        let (db, registry, mut queue, sender) = setup_test(pool).await?;

        let worker = init_worker("worker1", &registry).await?;
        let request = init_job_request("request1", db.as_ref()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        for _ in 0..MAX_RETRIES {
            init_worker_job(&worker.id, &request.id, &*db, None).await?;
        }

        handle_worker_update(
            &WorkerUpdate::JobFailed(request.id.clone()),
            db.as_ref(),
            registry.as_ref(),
        )
        .await;

        let request = db.get_job_request(&request.id).await?;
        assert_eq!(request.state, JobState::Failed);

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 3);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_worker_offline(pool: SqlitePool) -> anyhow::Result<()> {
        let (db, registry, mut queue, sender) = setup_test(pool).await?;

        let worker1 = init_worker("worker1", &registry).await?;
        let worker2 = init_worker("worker2", &registry).await?;

        let request1 = init_job_request("request1", db.as_ref()).await?;
        let request2 = init_job_request("request2", db.as_ref()).await?;

        init_worker_job(&worker1.id, &request1.id, &*db, None).await?;
        init_worker_job(&worker1.id, &request2.id, &*db, None).await?;

        handle_worker_update(
            &WorkerUpdate::WorkerOffline(worker1.id.clone()),
            db.as_ref(),
            registry.as_ref(),
        )
        .await;

        let worker1_jobs = db.get_running_worker_jobs(&worker1.id).await?;
        assert_eq!(worker1_jobs.len(), 0);

        let worker2_jobs = db.get_running_worker_jobs(&worker2.id).await?;
        assert_eq!(worker2_jobs.len(), 2);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_only_worker_offline(pool: SqlitePool) -> anyhow::Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;

        let worker = init_worker("worker1", &registry).await?;

        let request = init_job_request("request1", db.as_ref()).await?;
        init_worker_job(&worker.id, &request.id, &*db, None).await?;

        handle_worker_update(
            &WorkerUpdate::WorkerOffline(worker.id.clone()),
            db.as_ref(),
            registry.as_ref(),
        )
        .await;

        let worker_jobs = db.get_running_worker_jobs(&worker.id).await?;
        assert_eq!(worker_jobs.len(), 0);

        Ok(())
    }
}
