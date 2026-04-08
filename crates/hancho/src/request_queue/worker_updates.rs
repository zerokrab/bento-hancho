use crate::db::HanchoSQLiteDB;
use crate::db::types::{BentoJobState, ProofRequestId, ProofRequestStatus, WorkerId};
use crate::worker_registry::WorkerRegistryMsg;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use tracing::instrument;

#[derive(Debug, PartialEq)]
pub enum RequestQueueMsg {
    // Worker job succeeded; proof request can be completed
    JobSucceeded(ProofRequestId, ProofRequestStatus),
    // Worker job failed; proof request may be retried. Status included if available
    JobFailed(ProofRequestId, Option<ProofRequestStatus>),
    // Worker job has exceeded the expected duration
    JobTimeout(ProofRequestId),
    // Worker is unreachable; retry all running jobs for its proof requests
    WorkerOffline(WorkerId),
}

pub async fn handle_worker_update(
    update: &RequestQueueMsg,
    db: Arc<HanchoSQLiteDB>,
    registry_tx: Sender<WorkerRegistryMsg>,
    max_retries: usize,
) {
    match update {
        RequestQueueMsg::JobSucceeded(request_id, status) => {
            handle_job_succeeded(request_id, status, db.clone()).await;
        }
        RequestQueueMsg::JobFailed(request_id, status) => {
            handle_job_failed(
                request_id,
                status,
                db.clone(),
                registry_tx.clone(),
                max_retries,
            )
            .await;
        }
        RequestQueueMsg::WorkerOffline(worker_id) => {
            handle_worker_offline(worker_id, db.clone(), registry_tx.clone()).await;
        }
        RequestQueueMsg::JobTimeout(request_id) => {
            handle_job_timeout(request_id, db.clone(), registry_tx.clone(), max_retries).await;
        }
    }
}

#[instrument(skip(status, db), name = "")]
async fn handle_job_succeeded(
    request_id: &ProofRequestId,
    status: &ProofRequestStatus,
    db: Arc<HanchoSQLiteDB>,
) {
    tracing::debug!("Worker reported job succeeded");
    db.update_proof_request_state_and_status(request_id, status)
        .await
        .expect("Failed to update proof request state");
}

#[instrument(skip(status, db, registry_tx), name = "")]
async fn handle_job_failed(
    request_id: &ProofRequestId,
    status: &Option<ProofRequestStatus>,
    db: Arc<HanchoSQLiteDB>,
    registry_tx: Sender<WorkerRegistryMsg>,
    max_retries: usize,
) {
    tracing::debug!("Worker reported job failure");

    let jobs = db.get_worker_jobs_by_request_id(request_id).await;

    match jobs {
        Ok(jobs) => {
            if jobs.len() >= max_retries {
                tracing::warn!("Max retries reached for proof request");

                match status {
                    Some(status) => db
                        .update_proof_request_state_and_status(request_id, status)
                        .await
                        .expect("Failed to update proof request state"),
                    None => db
                        .update_proof_request_state(request_id, BentoJobState::Failed)
                        .await
                        .expect("Failed to update proof request state"),
                }
            } else {
                let res = registry_tx
                    .send(WorkerRegistryMsg::RunJob(request_id.clone()))
                    .await;
                match res {
                    Ok(()) => {
                        tracing::debug!("Reallocated proof request for retry");
                    }
                    Err(e) => {
                        tracing::error!("Failed to reallocate proof request. err={e}");
                    }
                }
            }
        }
        Err(e) => tracing::error!("Failed to get worker jobs from db for proof request err={e}"),
    }
}

#[instrument(skip(db, registry_tx), name = "")]
async fn handle_worker_offline(
    worker_id: &WorkerId,
    db: Arc<HanchoSQLiteDB>,
    registry_tx: Sender<WorkerRegistryMsg>,
) {
    tracing::debug!("Worker reported as being offline");
    match registry_tx
        .send(WorkerRegistryMsg::DeregisterWorker(worker_id.clone()))
        .await
    {
        Ok(()) => {}
        Err(e) => tracing::error!("Failed to deregister worker err={e}"),
    }

    match db.get_running_worker_jobs(worker_id).await {
        Ok(jobs) => {
            for job in jobs {
                db.update_worker_job_state(&job.id, BentoJobState::Failed)
                    .await
                    .expect("Failed to update worker job state");

                match registry_tx
                    .send(WorkerRegistryMsg::RunJob(job.request_id.clone()))
                    .await
                {
                    Ok(()) => {}
                    Err(e) => tracing::error!("Failed to reallocate proof request. err={e}",),
                }
            }
        }
        Err(e) => tracing::error!("Failed to get running worker jobs for worker. err={e}",),
    }
}

#[instrument(skip(db, registry_tx), name = "")]
async fn handle_job_timeout(
    request_id: &ProofRequestId,
    db: Arc<HanchoSQLiteDB>,
    registry_tx: Sender<WorkerRegistryMsg>,
    max_retries: usize,
) {
    let jobs = db.get_worker_jobs_by_request_id(request_id).await;

    match jobs {
        Ok(jobs) => {
            if jobs.len() >= max_retries {
                tracing::error!("Max job retries reached for proof request");

                db.update_proof_request_state(request_id, BentoJobState::Failed)
                    .await
                    .expect("Failed to update proof request state");
            } else {
                let res = registry_tx
                    .send(WorkerRegistryMsg::RunJob(request_id.clone()))
                    .await;
                match res {
                    Ok(()) => {
                        tracing::debug!(
                            "Reallocated proof request for retry {} of {}",
                            jobs.len(),
                            max_retries
                        );
                    }
                    Err(e) => {
                        tracing::error!("Failed to run new worker job for proof request. err={e}");
                    }
                }
            }
        }
        Err(e) => tracing::error!("Failed to get worker jobs from db for proof request. err={e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::types::BentoJobState;
    use crate::db::types::BentoUuid;
    use crate::mock_uuid;
    use crate::request_queue::tests::setup_test;
    use crate::test_helpers::{
        init_proof_request, init_worker_job, init_worker_registry, wait_for_channel,
    };
    use anyhow::Result;
    use sqlx::SqlitePool;

    #[sqlx::test]
    async fn monitor_handle_done(pool: SqlitePool) -> Result<()> {
        let (db, _, _, _) = setup_test(pool).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let request = init_proof_request("request1", db.clone()).await?;

        handle_worker_update(
            &RequestQueueMsg::JobSucceeded(
                request.id.clone(),
                ProofRequestStatus::Snark {
                    status: BentoJobState::Succeeded,
                    output: None,
                    error_msg: None,
                },
            ),
            db.clone(),
            tx,
            3,
        )
        .await;

        assert!(rx.is_empty());

        let res = db.get_proof_request(&request.id).await?;
        assert_eq!(res.state, BentoJobState::Succeeded);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_with_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        init_worker_registry(1, &registry).await?;

        let request = init_proof_request("request1", db.clone()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        let status = ProofRequestStatus::Stark {
            status: BentoJobState::Failed,
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };

        handle_worker_update(
            &RequestQueueMsg::JobFailed(request.id.clone(), Some(status)),
            db.clone(),
            tx,
            3,
        )
        .await;

        let msg = wait_for_channel(&mut rx).await?;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request.id.clone())));
        assert!(rx.is_empty());

        let request = db.get_proof_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Running);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_max_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(1);

        let worker_id = WorkerId::from("worker1");
        init_worker_registry(1, &registry).await?;
        let request = init_proof_request("request1", db.clone()).await?;

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 0);

        const TEST_MAX_RETRIES: usize = 3;
        for i in 0..TEST_MAX_RETRIES {
            init_worker_job(
                &worker_id,
                &request.id,
                &mock_uuid!(i + 1),
                db.clone(),
                None,
            )
            .await?;
        }

        let status = ProofRequestStatus::Stark {
            status: BentoJobState::Failed,
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };

        handle_worker_update(
            &RequestQueueMsg::JobFailed(request.id.clone(), Some(status)),
            db.clone(),
            tx,
            TEST_MAX_RETRIES,
        )
        .await;

        assert!(rx.is_empty());

        let request = db.get_proof_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Failed);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_failed_none_status_at_max_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(1);

        let worker_id = WorkerId::from("worker1");
        init_worker_registry(1, &registry).await?;
        let request = init_proof_request("request1", db.clone()).await?;

        const TEST_MAX_RETRIES: usize = 3;
        for i in 0..TEST_MAX_RETRIES {
            init_worker_job(
                &worker_id,
                &request.id,
                &mock_uuid!(i + 1),
                db.clone(),
                None,
            )
            .await?;
        }

        // Send JobFailed with None status — exercises the branch that calls
        // update_proof_request_state directly instead of update_proof_request_state_and_status.
        handle_worker_update(
            &RequestQueueMsg::JobFailed(request.id.clone(), None),
            db.clone(),
            tx,
            TEST_MAX_RETRIES,
        )
        .await;

        // No retry should have been dispatched to the registry.
        assert!(rx.is_empty());

        // Request must be marked Failed even though no ProofRequestStatus was provided.
        let request = db.get_proof_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Failed);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_worker_offline(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(10);

        let (worker1_id, _) = init_worker_registry(1, &registry).await?;
        let (_, _) = init_worker_registry(2, &registry).await?;

        let request1 = init_proof_request("request1", db.clone()).await?;
        let request2 = init_proof_request("request2", db.clone()).await?;

        init_worker_job(&worker1_id, &request1.id, &mock_uuid!(1), db.clone(), None).await?;
        init_worker_job(&worker1_id, &request2.id, &mock_uuid!(2), db.clone(), None).await?;

        handle_worker_update(
            &RequestQueueMsg::WorkerOffline(worker1_id.clone()),
            db.clone(),
            tx,
            3,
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
        init_worker_registry(1, &registry).await?;

        let request = init_proof_request("request1", db.clone()).await?;

        init_worker_job(&worker_id, &request.id, &mock_uuid!(1), db.clone(), None).await?;

        handle_worker_update(
            &RequestQueueMsg::JobTimeout(request.id.clone()),
            db.clone(),
            tx,
            3,
        )
        .await;

        let msg = wait_for_channel(&mut rx).await?;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request.id.clone())));
        assert!(rx.is_empty());

        let request = db.get_proof_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Running);

        Ok(())
    }

    #[sqlx::test]
    async fn monitor_handle_job_timeout_max_retries(pool: SqlitePool) -> Result<()> {
        let (db, registry, _, _) = setup_test(pool).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(1);

        let worker_id = WorkerId::from("worker1");
        init_worker_registry(1, &registry).await?;

        let request = init_proof_request("request1", db.clone()).await?;

        const TEST_MAX_RETRIES: usize = 3;
        for i in 0..TEST_MAX_RETRIES {
            init_worker_job(
                &worker_id,
                &request.id,
                &mock_uuid!(i + 1),
                db.clone(),
                None,
            )
            .await?;
        }

        handle_worker_update(
            &RequestQueueMsg::JobTimeout(request.id.clone()),
            db.clone(),
            tx,
            TEST_MAX_RETRIES,
        )
        .await;

        assert!(rx.is_empty());

        let request = db.get_proof_request(&request.id).await?;
        assert_eq!(request.state, BentoJobState::Failed);

        Ok(())
    }
}
