mod worker_updates;

use crate::db::HanchoSQLiteDB;
use crate::db::types::{
    BentoJobState, ProofRequest, ProofRequestId, ProofRequestParams, ProofRequestStatus, ProofType,
};
use crate::metrics::Metrics;
pub(crate) use crate::request_queue::worker_updates::RequestQueueMsg;
use crate::request_queue::worker_updates::handle_worker_update;
use crate::worker_registry::WorkerRegistryMsg;
use anyhow::{Context, Result};
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use chrono::Utc;
use std::sync::Arc;
use tokio::spawn;
use tokio::sync::mpsc::{Receiver, Sender};
use tracing::instrument;
use uuid::Uuid;
use workflow_common::CompressType;

pub struct RequestQueue {
    db: Arc<HanchoSQLiteDB>,
    registry_tx: Sender<WorkerRegistryMsg>,
    max_retries: usize,
}

impl RequestQueue {
    pub fn new(
        db: Arc<HanchoSQLiteDB>,
        registry_tx: Sender<WorkerRegistryMsg>,
        max_retries: usize,
    ) -> Self {
        Self {
            db,
            registry_tx,
            max_retries,
        }
    }

    pub async fn create_stark_request(
        &self,
        reqs: &ProofReq,
        api_key: &str,
    ) -> Result<ProofRequestId> {
        let request_id = Uuid::new_v4().to_string();
        let request = ProofRequest {
            id: request_id.to_string(),
            user_id: api_key.to_string(),
            state: BentoJobState::Running,
            created_at: Utc::now(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: ProofRequestParams::Stark {
                image_id: reqs.img.clone(),
                input_id: reqs.input.clone(),
                assumptions: reqs.assumptions.clone().into(),
                exec_only: reqs.execute_only,
                exec_cycle_limit: reqs.exec_cycle_limit,
            },
            status: ProofRequestStatus::Stark {
                status: BentoJobState::Running,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        };

        self.db
            .insert_proof_request(&request)
            .await
            .context("Failed to insert proof request into database")?;

        self.registry_tx
            .send(WorkerRegistryMsg::RunJob(request_id.clone()))
            .await?;

        tracing::info!("Initiated stark proof request: {}", request.params,);

        Ok(request_id)
    }

    pub async fn create_snark_request(
        &self,
        reqs: &SnarkReq,
        compression: CompressType,
        api_key: &str,
    ) -> Result<ProofRequestId> {
        let request_id = Uuid::new_v4().to_string();
        let request = ProofRequest {
            id: request_id.clone(),
            user_id: api_key.to_string(),
            state: BentoJobState::Running,
            created_at: Utc::now(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Snark,
            params: ProofRequestParams::Snark {
                session_id: reqs.session_id.clone(),
                compression,
            },
            status: ProofRequestStatus::Snark {
                status: BentoJobState::Running,
                output: None,
                error_msg: None,
            },
        };

        self.db
            .insert_proof_request(&request)
            .await
            .context("Failed to insert proof request into database")?;

        self.registry_tx
            .send(WorkerRegistryMsg::RunJob(request_id.clone()))
            .await?;

        tracing::info!(
            "Initiated snark proof request {request_id} ({})",
            request.params
        );

        Ok(request_id)
    }

    #[instrument(skip(self), name = "")]
    pub async fn get_request_status(
        &self,
        request_id: &ProofRequestId,
    ) -> Result<ProofRequestStatus> {
        tracing::trace!("Getting proof request status for {request_id}");
        let request = self.db.get_proof_request(request_id).await?;

        Ok(request.status)
    }

    pub async fn sync_metrics(&self, metrics: &Metrics) {
        match self.db.get_request_state_counts().await {
            Ok(counts) => {
                for (state, count) in counts {
                    metrics.request_queue.set_request_state_count(&state, count);
                }
            }
            Err(e) => {
                tracing::error!("Failed to sync request metrics: {e}");
            }
        }
    }

    pub fn start_monitor(self: Arc<Self>, mut queue_rx: Receiver<RequestQueueMsg>) {
        let db = self.db.clone();
        let registry_tx = self.registry_tx.clone();
        let max_retries = self.max_retries;

        spawn(async move {
            while let Some(update) = queue_rx.recv().await {
                handle_worker_update(&update, db.clone(), registry_tx.clone(), max_retries).await;
            }
        });

        tracing::debug!("Started request queue monitor");
    }

    /// Test-only variant of `start_monitor` that calls `notify.notify_waiters()` after
    /// each message is fully processed (i.e. after the DB write has committed).
    /// This allows integration tests to block on `Notify` instead of polling, without
    /// the notify/DB ordering race that arises from intercepting the channel externally.
    #[doc(hidden)]
    pub fn start_monitor_with_notify(
        self: Arc<Self>,
        mut queue_rx: Receiver<RequestQueueMsg>,
        notify: Arc<tokio::sync::Notify>,
    ) {
        let db = self.db.clone();
        let registry_tx = self.registry_tx.clone();
        let max_retries = self.max_retries;

        spawn(async move {
            while let Some(update) = queue_rx.recv().await {
                handle_worker_update(&update, db.clone(), registry_tx.clone(), max_retries).await;
                notify.notify_waiters();
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HanchoSQLiteDB;
    use crate::db::errors::HanchoDbErr;
    use crate::metrics::Metrics;
    use crate::test_helpers::bento_api_mock::MockBentoApiFactory;
    use crate::test_helpers::{init_logger, init_proof_request, init_worker_registry};
    use crate::worker_registry::WorkerRegistry;
    use anyhow::Result;
    use sqlx::SqlitePool;
    use std::time::Duration;

    pub async fn setup_test(
        pool: SqlitePool,
    ) -> Result<(
        Arc<HanchoSQLiteDB>,
        Arc<WorkerRegistry>,
        RequestQueue,
        Receiver<WorkerRegistryMsg>,
    )> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let (registry_tx, registry_rx) = tokio::sync::mpsc::channel(100);
        let (queue_tx, _) = tokio::sync::mpsc::channel(100);

        let registry: Arc<WorkerRegistry> = Arc::new(
            WorkerRegistry::new(
                db.clone(),
                Duration::MAX.as_secs(),
                2.0,
                queue_tx,
                None,
                Arc::new(MockBentoApiFactory),
            )
            .await?,
        );
        let queue = RequestQueue::new(db.clone(), registry_tx, 3);

        Ok((db, registry, queue, registry_rx))
    }

    #[sqlx::test]
    async fn create_stark_job(pool: SqlitePool) -> Result<()> {
        let (db, registry, queue, mut registry_rx) = setup_test(pool).await?;

        init_worker_registry(1, &registry).await?;

        let reqs = ProofReq {
            img: "".to_string(),
            input: "".to_string(),
            assumptions: vec![],
            execute_only: false,
            exec_cycle_limit: None,
        };

        let request_id = queue.create_stark_request(&reqs, "").await?;

        let _ = db.get_proof_request(&request_id).await?;

        let msg = registry_rx.recv().await;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request_id.clone())));

        Ok(())
    }

    #[sqlx::test]
    async fn create_snark_job(pool: SqlitePool) -> Result<()> {
        let (db, registry, queue, mut registry_rx) = setup_test(pool).await?;

        init_worker_registry(1, &registry).await?;

        let reqs = SnarkReq {
            session_id: "".to_string(),
        };

        let request_id = queue
            .create_snark_request(&reqs, CompressType::Groth16, "")
            .await?;

        let _ = db.get_proof_request(&request_id).await?;

        let msg = registry_rx.recv().await;
        assert_eq!(msg, Some(WorkerRegistryMsg::RunJob(request_id.clone())));

        Ok(())
    }

    #[sqlx::test]
    async fn get_request_status_returns_status_for_existing_request(
        pool: SqlitePool,
    ) -> Result<()> {
        let (db, _, queue, _) = setup_test(pool).await?;

        let request = init_proof_request("request1", db.clone()).await?;

        let status = queue.get_request_status(&request.id).await?;

        assert_eq!(status, request.status);

        Ok(())
    }

    #[sqlx::test]
    async fn get_request_status_returns_err_for_nonexistent_request(
        pool: SqlitePool,
    ) -> Result<()> {
        let (_, _, queue, _) = setup_test(pool).await?;

        let err = queue
            .get_request_status(&"nonexistent-id".to_string())
            .await
            .expect_err("expected Err for nonexistent proof request id");

        let db_err = err
            .downcast_ref::<HanchoDbErr>()
            .expect("expected HanchoDbErr");

        assert!(
            matches!(db_err, HanchoDbErr::ProofRequestNotFound(_)),
            "expected ProofRequestNotFound, got {db_err:?}"
        );

        Ok(())
    }

    #[sqlx::test]
    async fn sync_metrics_sets_gauge_counts_for_known_states(pool: SqlitePool) -> Result<()> {
        let (db, _, queue, _) = setup_test(pool).await?;

        init_proof_request("request1", db.clone()).await?;
        init_proof_request("request2", db.clone()).await?;

        let metrics = Metrics::new();
        queue.sync_metrics(&metrics).await;

        // Both requests start in Running state; gauge for Running must be 2.
        let running_gauge = metrics.request_queue.request_state_counts.get_or_create(
            &crate::metrics::request_queue::RequestStateLabels {
                state: BentoJobState::Running.to_string(),
            },
        );
        assert_eq!(running_gauge.get(), 2);

        Ok(())
    }

    #[sqlx::test]
    async fn sync_metrics_does_not_propagate_db_errors(pool: SqlitePool) -> Result<()> {
        let (_, _, queue, _) = setup_test(pool.clone()).await?;

        // Close the pool so the DB query inside sync_metrics fails.
        pool.close().await;

        let metrics = Metrics::new();
        // Must return without panicking — errors are swallowed and only logged.
        queue.sync_metrics(&metrics).await;

        Ok(())
    }
}
