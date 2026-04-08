use crate::db::HanchoSQLiteDB;
use crate::db::errors::HanchoDbErr;
use crate::db::types::{ProofRequestId, WorkerId};
use crate::metrics::Metrics;
use crate::metrics::worker::WorkerMetrics;
use crate::request_queue::RequestQueueMsg;
use crate::worker::api::{BentoAPI, BentoApiFactory};
use crate::worker::errors::WorkerErr;
use crate::worker::{Worker, WorkerConfig, WorkerState};
use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use tokio::spawn;
use tokio::sync::RwLock;
use tokio::sync::mpsc::{Receiver, Sender};
use tracing::instrument;

type WorkerMap = Arc<RwLock<HashMap<WorkerId, Arc<Worker>>>>;

pub struct WorkerRegistry {
    db: Arc<HanchoSQLiteDB>,
    pub workers: WorkerMap,
    worker_poll_interval_secs: u64,
    timeout_multiplier: f64,
    queue_tx: Sender<RequestQueueMsg>,
    metrics: Option<Arc<WorkerMetrics>>,
    bento_factory: Arc<dyn BentoApiFactory>,
}

#[derive(Serialize, Deserialize)]
pub struct WorkerStats {
    pub id: WorkerId,
    pub cfg: WorkerConfig,
    pub running_jobs: Vec<ProofRequestId>,
}

#[derive(Serialize, Deserialize)]
pub struct WorkerInfo {
    pub id: WorkerId,
    pub config: WorkerConfig,
    pub is_online: bool,
    pub running_jobs: Vec<ProofRequestId>,
}

#[derive(Debug, PartialEq)]
pub enum WorkerRegistryMsg {
    // Initiate a job to fulfill the request on an available worker.
    RunJob(ProofRequestId),
    // Mark a worker as `Offline`, don't allocate future jobs
    DeregisterWorker(WorkerId),
}

#[derive(Debug, Error)]
pub enum WorkerRegistryErr {
    #[error("Worker with id {0} already registered")]
    WorkerAlreadyRegistered(WorkerId),

    #[error("Failed to initialize worker: {0}")]
    WorkerInitializationFailed(#[from] WorkerErr),

    #[error("Worker with id {0} does not exist")]
    WorkerDoesNotExist(WorkerId),

    #[error("No workers online")]
    NoWorkersOnline,

    #[error("Database error: {0}")]
    DatabaseError(#[from] HanchoDbErr),

    #[error("Unexpected internal error: {0}")]
    InternalErr(#[from] anyhow::Error),
}

impl WorkerRegistry {
    pub async fn sync_metrics(&self, metrics: &Metrics) {
        match self.db.get_worker_state_counts().await {
            Ok((online, offline)) => {
                metrics.worker.set_worker_state_counts(online, offline);
            }
            Err(e) => {
                tracing::error!("Failed to sync worker state metrics: {e}");
            }
        }

        match self.db.get_worker_job_state_counts().await {
            Ok(counts) => {
                for (worker_id, state, count) in counts {
                    metrics
                        .worker
                        .set_worker_job_state_count(&worker_id, &state, count);
                }
            }
            Err(e) => {
                tracing::error!("Failed to sync worker job metrics: {e}");
            }
        }
    }

    /// Returns true if at least one worker is currently online.
    pub async fn has_online_worker(&self) -> Result<bool, WorkerRegistryErr> {
        let (online, _offline) = self.db.get_worker_state_counts().await?;
        Ok(online > 0)
    }

    pub async fn new(
        db: Arc<HanchoSQLiteDB>,
        worker_poll_interval_secs: u64,
        timeout_multiplier: f64,
        queue_tx: Sender<RequestQueueMsg>,
        metrics: Option<Arc<WorkerMetrics>>,
        bento_factory: Arc<dyn BentoApiFactory>,
    ) -> Result<Self, WorkerRegistryErr> {
        let map = Arc::new(RwLock::new(HashMap::new()));

        let configs = db.get_all_worker_configs().await?;

        for (id, cfg) in configs {
            if db.get_worker_state(&id).await? == WorkerState::Offline {
                tracing::debug!("Worker {} is offline, skipping", id);
                continue;
            }

            let worker_metrics = metrics.clone();

            let bento_client: Arc<dyn BentoAPI> = match bento_factory
                .create_client(&id, &cfg, worker_metrics.clone())
                .await
            {
                Ok(c) => c,
                Err(_) => {
                    tracing::debug!("Worker {} ping failed, removing", id);
                    db.remove_worker(&id).await?;
                    continue;
                }
            };

            if let Ok(worker) = Worker::new(
                &id,
                &cfg,
                db.clone(),
                queue_tx.clone(),
                worker_metrics,
                timeout_multiplier,
                bento_client,
            )
            .await
            {
                let worker = Arc::new(worker);

                match worker
                    .clone()
                    .start_monitor(worker_poll_interval_secs)
                    .await
                {
                    Ok(()) => {}
                    Err(e) => return Err(WorkerRegistryErr::WorkerInitializationFailed(e)),
                }

                map.write().await.insert(id, worker);
            } else {
                tracing::debug!("Worker {} ping failed, removing", id);
                db.remove_worker(&id).await?;
            }
        }

        Ok(Self {
            db,
            workers: map,
            worker_poll_interval_secs,
            timeout_multiplier,
            queue_tx,
            metrics,
            bento_factory,
        })
    }

    pub fn start_monitor(self: Arc<Self>, mut registry_rx: Receiver<WorkerRegistryMsg>) {
        spawn(async move {
            while let Some(update) = registry_rx.recv().await {
                match update {
                    WorkerRegistryMsg::DeregisterWorker(worker_id) => {
                        if let Err(e) = self.deregister_worker(&worker_id).await {
                            tracing::error!("Failed to deregister worker {worker_id}. err={e}");
                        }
                    }
                    WorkerRegistryMsg::RunJob(request_id) => {
                        if let Err(e) = self.allocate_job(&request_id).await {
                            tracing::error!(
                                "Failed to handle RunJob message for request {request_id}. err={e}",
                            );
                        }
                    }
                }
            }
        });
    }
    #[instrument(skip_all, name = "", fields(worker_id = id))]
    pub async fn register_worker(
        &self,
        id: &WorkerId,
        config: &WorkerConfig,
    ) -> Result<(), WorkerRegistryErr> {
        // If worker is already online, just update their config
        if let Some(worker) = self.workers.write().await.get_mut(id) {
            worker.clone().update_config(config.clone()).await?;
            self.db.upsert_worker(id, config).await?;

            tracing::info!(
                "Re-registered worker (api_url={}, taskdb_url={}, max_cycles={})",
                config.api_url,
                config.taskdb_url,
                config.max_cycles
            );
        }

        let bento_client = self
            .bento_factory
            .create_client(id, config, self.metrics.clone())
            .await?;

        let worker = Arc::new(
            Worker::new(
                id,
                config,
                self.db.clone(),
                self.queue_tx.clone(),
                self.metrics.clone(),
                self.timeout_multiplier,
                bento_client,
            )
            .await?,
        );

        worker
            .clone()
            .start_monitor(self.worker_poll_interval_secs)
            .await?;

        self.workers.write().await.insert(id.clone(), worker);
        self.db.upsert_worker(id, config).await?;

        tracing::info!(
            "Registered worker (api_url={}, taskdb_url={}, max_cycles={})",
            config.api_url,
            config.taskdb_url,
            config.max_cycles
        );

        Ok(())
    }

    #[instrument(skip(self), name = "")]
    pub async fn deregister_worker(&self, worker_id: &WorkerId) -> Result<(), WorkerRegistryErr> {
        let worker = self
            .workers
            .write()
            .await
            .remove(worker_id)
            .ok_or(WorkerRegistryErr::WorkerDoesNotExist(worker_id.clone()))?;

        if let Err(e) = worker.shutdown().await {
            tracing::error!("Worker shutdown failed. err={e}");
        }

        self.db
            .update_worker_state(worker_id, WorkerState::Offline)
            .await?;

        tracing::info!("Deregistered worker");
        Ok(())
    }

    async fn get_worker_least_running_jobs(&self, exclusions: Vec<WorkerId>) -> Option<WorkerId> {
        let map = self.workers.read().await;

        let mut candiates = vec![];

        for (id, worker) in map.iter() {
            if !exclusions.contains(id) {
                let count = worker.running_jobs().await.unwrap_or(u32::MAX);
                candiates.push((id, count));
            }
        }

        candiates
            .iter()
            .min_by_key(|(_, count)| count)
            .map(|(id, _)| WorkerId::from((*id).clone()))
    }

    pub async fn select_available_worker(
        &self,
        exclusions: Vec<WorkerId>,
    ) -> Result<String, WorkerRegistryErr> {
        let worker_id = if let Some(id) = self.get_worker_least_running_jobs(exclusions).await {
            id
        } else {
            tracing::warn!("No new workers available for job retry");

            self.get_worker_least_running_jobs(vec![]).await.ok_or(
                WorkerRegistryErr::InternalErr(anyhow!("Worker selection failed")),
            )?
        };

        Ok(worker_id)
    }

    pub async fn get_workers_stats(&self) -> Result<Vec<WorkerStats>, WorkerRegistryErr> {
        let mut stats = vec![];
        for (id, cfg) in self.db.get_all_worker_configs().await? {
            stats.push(WorkerStats {
                id: id.clone(),
                cfg: cfg.clone(),
                running_jobs: self
                    .db
                    .get_running_worker_jobs(&id)
                    .await?
                    .iter()
                    .map(|w| w.request_id.clone())
                    .collect(),
            });
        }

        Ok(stats)
    }

    pub async fn get_workers_info(&self) -> Result<Vec<WorkerInfo>, WorkerRegistryErr> {
        let mut infos = vec![];
        for (id, cfg) in self.db.get_all_worker_configs().await? {
            let state = self.db.get_worker_state(&id).await?;
            let running_jobs = self
                .db
                .get_running_worker_jobs(&id)
                .await?
                .iter()
                .map(|w| w.request_id.clone())
                .collect();
            infos.push(WorkerInfo {
                id: id.clone(),
                config: cfg,
                is_online: state == WorkerState::Online,
                running_jobs,
            });
        }
        Ok(infos)
    }

    pub async fn get_worker_info(
        &self,
        id: &WorkerId,
    ) -> Result<Option<WorkerInfo>, WorkerRegistryErr> {
        let cfg = match self.db.get_worker_config(id).await {
            Ok(c) => c,
            Err(HanchoDbErr::WorkerNotFound(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let state = self.db.get_worker_state(id).await?;
        let running_jobs = self
            .db
            .get_running_worker_jobs(id)
            .await?
            .iter()
            .map(|w| w.request_id.clone())
            .collect();
        Ok(Some(WorkerInfo {
            id: id.clone(),
            config: cfg,
            is_online: state == WorkerState::Online,
            running_jobs,
        }))
    }

    /// Thin test shim — exposes the private `allocate_job` for unit tests without
    /// changing its visibility in production builds.
    #[cfg(test)]
    pub(crate) async fn allocate_job_for_test(
        &self,
        request_id: &ProofRequestId,
    ) -> Result<(), WorkerRegistryErr> {
        self.allocate_job(request_id).await
    }

    async fn allocate_job(&self, request_id: &ProofRequestId) -> Result<(), WorkerRegistryErr> {
        if self.workers.read().await.is_empty() {
            return Err(WorkerRegistryErr::NoWorkersOnline);
        }

        let prev_jobs = self.db.get_worker_jobs_by_request_id(request_id).await?;

        let prev_workers: Vec<WorkerId> = prev_jobs.iter().map(|j| j.worker_id.clone()).collect();

        let worker_id = self.select_available_worker(prev_workers).await?;

        tracing::debug!("Selected worker {} for next job", worker_id);

        let workers = self.workers.read().await;
        let worker = workers
            .get(&worker_id)
            .ok_or_else(|| anyhow!("worker ID not found"))?;

        let res = worker.run_job(request_id).await;

        drop(workers);

        match res {
            Ok(()) => {
                tracing::debug!(
                    "Successfully allocated request {} to worker {}",
                    request_id,
                    worker_id
                );
                Ok(())
            }
            Err(WorkerErr::BentoApiErr(e)) => {
                tracing::error!(
                    "Failed to allocate job {} to worker {}: {} Removing worker from registry.",
                    request_id,
                    worker_id,
                    e
                );
                self.deregister_worker(&worker_id).await?;
                Ok(())
            }
            Err(WorkerErr::TaskDbSqlxErr(e)) => {
                tracing::error!(
                    "Failed to allocate job {} to worker {}. Removing worker from registry. err={}",
                    request_id,
                    worker_id,
                    e
                );
                self.deregister_worker(&worker_id).await?;
                Ok(())
            }
            Err(e) => {
                tracing::error!(
                    "Failed to allocate job {} to worker {}: {}",
                    request_id,
                    worker_id,
                    e
                );
                Err(e.into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HanchoSQLiteDB;
    use crate::db::types::BentoUuid;
    use crate::mock_uuid;
    use crate::test_helpers::bento_api_mock::{MockBentoApiFactory, MockBentoClient};
    use crate::test_helpers::{
        init_proof_request, init_worker_db, init_worker_job, init_worker_registry,
    };
    use crate::worker::errors::WorkerErr;
    use anyhow::Result;
    use bonsai_sdk::SdkErr;
    use sqlx::SqlitePool;
    use std::time::Duration;
    use tokio::sync::mpsc;

    #[sqlx::test]
    async fn register_deregister_worker(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let (sender, _) = mpsc::channel(100);
        let registry: WorkerRegistry = WorkerRegistry::new(
            Arc::new(db.clone()),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
            Arc::new(MockBentoApiFactory),
        )
        .await?;

        // Register a brand new worker
        let (worker_id, _) = init_worker_registry(1, &registry).await?;
        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);
        assert_eq!(workers.first().unwrap().0, worker_id);

        // Re-registering the same worker should not fail
        let (_, _) = init_worker_registry(1, &registry).await?;
        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);

        // Re-registering the same worker with new config should update config
        let new_config = WorkerConfig {
            api_url: "http://new".to_string(),
            taskdb_url: "postgresql://new".to_string(),
            max_cycles: 10,
        };
        registry.register_worker(&worker_id, &new_config).await?;
        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);
        let config = db.get_worker_config(&worker_id).await?;
        assert_eq!(config, new_config);

        // Deregister a worker should take it offline, but keep it in the db
        registry.deregister_worker(&worker_id).await?;
        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);
        let state = db.get_worker_state(&worker_id).await?;
        assert_eq!(state, WorkerState::Offline);

        // Registering a previously registered (offline) worker should succeed
        registry.register_worker(&worker_id, &config).await?;
        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);
        let state = db.get_worker_state(&worker_id).await?;
        assert_eq!(state, WorkerState::Online);

        registry.deregister_worker(&worker_id).await?;

        Ok(())
    }

    #[sqlx::test]
    async fn load_workers_on_startup(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let worker_id = "worker1".to_string();
        let config = WorkerConfig {
            api_url: "http://".to_string(),
            taskdb_url: "postgresql://".to_string(),
            max_cycles: 100,
        };
        db.upsert_worker(&worker_id, &config).await?;

        let (sender, _) = mpsc::channel(100);
        let registry: WorkerRegistry = WorkerRegistry::new(
            Arc::new(db.clone()),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
            Arc::new(MockBentoApiFactory),
        )
        .await?;

        let map = registry.workers.read().await;
        let worker = map.get("worker1").unwrap();

        assert_eq!(*worker.cfg.read().await, config);

        Ok(())
    }

    #[sqlx::test]
    async fn select_worker(pool: SqlitePool) -> Result<()> {
        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);
        let (sender, _) = mpsc::channel(100);
        let registry: WorkerRegistry = WorkerRegistry::new(
            db.clone(),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
            Arc::new(MockBentoApiFactory),
        )
        .await?;

        let (worker1_id, _) = init_worker_registry(1, &registry).await?;
        let (worker2_id, _) = init_worker_registry(2, &registry).await?;

        init_proof_request("request1", db.clone()).await?;
        init_worker_job(
            &worker1_id,
            &String::from("request1"),
            &mock_uuid!(1),
            db.clone(),
            None,
        )
        .await?;

        let res = registry.select_available_worker(vec![]).await?;
        assert_eq!(res, worker2_id);

        let res = registry
            .select_available_worker(vec![worker2_id.clone()])
            .await?;
        assert_eq!(res, worker1_id);

        init_worker_job(
            &worker1_id,
            &ProofRequestId::from("request1"),
            &mock_uuid!(2),
            db.clone(),
            None,
        )
        .await?;
        init_worker_job(
            &worker2_id,
            &ProofRequestId::from("request1"),
            &mock_uuid!(3),
            db.clone(),
            None,
        )
        .await?;

        let res = registry
            .select_available_worker(vec![worker1_id.clone(), worker2_id.clone()])
            .await?;
        assert_eq!(res, worker2_id);

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // Helper: build a fresh empty registry from a pool.
    // ---------------------------------------------------------------------------
    async fn make_registry(pool: &SqlitePool) -> Result<(WorkerRegistry, Arc<HanchoSQLiteDB>)> {
        let db = Arc::new(HanchoSQLiteDB::from(pool)?);
        let (sender, _) = mpsc::channel(100);
        let registry = WorkerRegistry::new(
            db.clone(),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
            Arc::new(MockBentoApiFactory),
        )
        .await?;
        Ok((registry, db))
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::new — Offline workers are skipped on startup
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn new_skips_offline_workers_on_startup(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        // Seed one Online and one Offline worker directly into the DB.
        let (online_id, online_cfg) = init_worker_db(1, &db).await?;
        let (offline_id, offline_cfg) = init_worker_db(2, &db).await?;
        db.update_worker_state(&offline_id, WorkerState::Offline)
            .await?;

        let (sender, _) = mpsc::channel(100);
        let registry = WorkerRegistry::new(
            Arc::new(db),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
            Arc::new(MockBentoApiFactory),
        )
        .await?;

        let map = registry.workers.read().await;

        // Online worker is loaded.
        let w = map
            .get(&online_id)
            .expect("online worker must be in registry");
        assert_eq!(*w.cfg.read().await, online_cfg);

        // Offline worker is not loaded.
        assert!(
            !map.contains_key(&offline_id),
            "offline worker must not be in registry; offline_cfg={:?}",
            offline_cfg
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::new — Unreachable worker (ping fails) is removed from DB
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn new_removes_ping_failed_worker_from_db(pool: SqlitePool) -> Result<()> {
        use crate::test_helpers::bento_api_mock::FailingBentoApiFactory;

        let db = HanchoSQLiteDB::from(&pool)?;

        // Seed two workers. worker1 pings fine; worker2 will fail.
        let (good_id, _) = init_worker_db(1, &db).await?;
        let (bad_id, _) = init_worker_db(2, &db).await?;

        let (sender, _) = mpsc::channel(100);
        let registry = WorkerRegistry::new(
            Arc::new(db.clone()),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
            // Factory that fails create_client for worker2.
            Arc::new(FailingBentoApiFactory::fail_for_id(bad_id.clone())),
        )
        .await?;

        // The good worker is in the in-memory map.
        assert!(registry.workers.read().await.contains_key(&good_id));

        // The failing worker was removed from DB (remove_worker called).
        let configs = db.get_all_worker_configs().await?;
        let ids: Vec<_> = configs.iter().map(|(id, _)| id.clone()).collect();
        assert!(
            !ids.contains(&bad_id),
            "ping-failed worker must have been removed from DB"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::deregister_worker — nonexistent worker returns WorkerDoesNotExist
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn deregister_nonexistent_worker_returns_error(pool: SqlitePool) -> Result<()> {
        let (registry, _) = make_registry(&pool).await?;

        let err = registry
            .deregister_worker(&WorkerId::from("ghost"))
            .await
            .expect_err("expected error for nonexistent worker");

        match err {
            WorkerRegistryErr::WorkerDoesNotExist(id) => {
                assert_eq!(id, "ghost");
            }
            other => panic!("expected WorkerDoesNotExist, got: {other}"),
        }

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::allocate_job — NoWorkersOnline when registry is empty
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn allocate_job_returns_no_workers_online_when_empty(pool: SqlitePool) -> Result<()> {
        let (registry, db) = make_registry(&pool).await?;

        init_proof_request("req1", db.clone()).await?;

        let err = registry
            .allocate_job_for_test(&ProofRequestId::from("req1"))
            .await
            .expect_err("expected NoWorkersOnline");

        match err {
            WorkerRegistryErr::NoWorkersOnline => {}
            other => panic!("expected NoWorkersOnline, got: {other}"),
        }

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::allocate_job — BentoApiErr auto-deregisters the worker
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn allocate_job_bento_api_err_deregisters_worker(pool: SqlitePool) -> Result<()> {
        let (registry, db) = make_registry(&pool).await?;
        let (worker_id, _) = init_worker_registry(1, &registry).await?;

        // Configure the mock client to fail create_stark_job with BentoApiErr.
        {
            let workers = registry.workers.read().await;
            let worker = workers.get(&worker_id).unwrap();
            let mock = MockBentoClient::from_dyn_bento(&worker.bento_client);
            *mock.create_job_error.lock().await = Some(WorkerErr::BentoApiErr(
                SdkErr::InternalServerErr("simulated bento api error".into()),
            ));
        }

        init_proof_request("req1", db.clone()).await?;

        // allocate_job should swallow the error and deregister the worker.
        registry
            .allocate_job_for_test(&ProofRequestId::from("req1"))
            .await?;

        // Worker must be removed from the in-memory map.
        assert!(
            !registry.workers.read().await.contains_key(&worker_id),
            "worker must have been deregistered after BentoApiErr"
        );

        // Worker state in DB must be Offline.
        let state = db.get_worker_state(&worker_id).await?;
        assert_eq!(
            state,
            WorkerState::Offline,
            "worker DB state must be Offline after BentoApiErr deregistration"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::allocate_job — TaskDbSqlxErr auto-deregisters the worker
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn allocate_job_taskdb_sqlx_err_deregisters_worker(pool: SqlitePool) -> Result<()> {
        let (registry, db) = make_registry(&pool).await?;
        let (worker_id, _) = init_worker_registry(1, &registry).await?;

        // Configure the mock client to fail create_stark_job with TaskDbSqlxErr.
        {
            let workers = registry.workers.read().await;
            let worker = workers.get(&worker_id).unwrap();
            let mock = MockBentoClient::from_dyn_bento(&worker.bento_client);
            *mock.create_job_error.lock().await =
                Some(WorkerErr::TaskDbSqlxErr(sqlx::Error::RowNotFound));
        }

        init_proof_request("req1", db.clone()).await?;

        // allocate_job should swallow the error and deregister the worker.
        registry
            .allocate_job_for_test(&ProofRequestId::from("req1"))
            .await?;

        // Worker must be gone from in-memory map.
        assert!(
            !registry.workers.read().await.contains_key(&worker_id),
            "worker must have been deregistered after TaskDbSqlxErr"
        );

        // Worker state in DB must be Offline.
        let state = db.get_worker_state(&worker_id).await?;
        assert_eq!(
            state,
            WorkerState::Offline,
            "worker DB state must be Offline after TaskDbSqlxErr deregistration"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::has_online_worker — false when no workers registered
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn has_online_worker_returns_false_when_empty(pool: SqlitePool) -> Result<()> {
        let (registry, _) = make_registry(&pool).await?;

        assert!(
            !registry.has_online_worker().await?,
            "has_online_worker must be false for an empty registry"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::has_online_worker — true with one worker, false after deregister
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn has_online_worker_reflects_registration_state(pool: SqlitePool) -> Result<()> {
        let (registry, _) = make_registry(&pool).await?;

        let (worker_id, _) = init_worker_registry(1, &registry).await?;
        assert!(
            registry.has_online_worker().await?,
            "has_online_worker must be true after registering a worker"
        );

        registry.deregister_worker(&worker_id).await?;
        assert!(
            !registry.has_online_worker().await?,
            "has_online_worker must be false after deregistering the only worker"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::get_workers_stats — returns stats for all registered workers
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn get_workers_stats_returns_correct_data(pool: SqlitePool) -> Result<()> {
        let (registry, db) = make_registry(&pool).await?;

        let (w1_id, _) = init_worker_registry(1, &registry).await?;
        let (w2_id, _) = init_worker_registry(2, &registry).await?;

        // Give worker1 one running job.
        init_proof_request("req1", db.clone()).await?;
        init_worker_job(
            &w1_id,
            &ProofRequestId::from("req1"),
            &mock_uuid!(1),
            db.clone(),
            None,
        )
        .await?;

        let stats = registry.get_workers_stats().await?;
        assert_eq!(stats.len(), 2, "should return stats for both workers");

        let w1_stats = stats.iter().find(|s| s.id == w1_id).expect("w1 stats");
        let w2_stats = stats.iter().find(|s| s.id == w2_id).expect("w2 stats");

        assert_eq!(
            w1_stats.running_jobs.len(),
            1,
            "worker1 should have 1 running job"
        );
        assert_eq!(
            w2_stats.running_jobs.len(),
            0,
            "worker2 should have 0 running jobs"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::get_workers_info — is_online reflects Online/Offline state
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn get_workers_info_correct_is_online_field(pool: SqlitePool) -> Result<()> {
        let (registry, _) = make_registry(&pool).await?;

        let (w1_id, _) = init_worker_registry(1, &registry).await?;
        let (w2_id, _) = init_worker_registry(2, &registry).await?;
        registry.deregister_worker(&w2_id).await?;

        let infos = registry.get_workers_info().await?;
        assert_eq!(infos.len(), 2);

        let w1_info = infos.iter().find(|i| i.id == w1_id).expect("w1 info");
        let w2_info = infos.iter().find(|i| i.id == w2_id).expect("w2 info");

        assert!(w1_info.is_online, "worker1 must be online");
        assert!(
            !w2_info.is_online,
            "worker2 must be offline after deregistration"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::get_worker_info — Ok(None) for unknown worker ID
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn get_worker_info_returns_none_for_unknown_id(pool: SqlitePool) -> Result<()> {
        let (registry, _) = make_registry(&pool).await?;

        let result = registry
            .get_worker_info(&WorkerId::from("does-not-exist"))
            .await?;
        assert!(
            result.is_none(),
            "get_worker_info must return None for an unknown ID"
        );

        Ok(())
    }

    // ---------------------------------------------------------------------------
    // WorkerRegistry::get_worker_info — Ok(Some) with correct data for known worker
    // ---------------------------------------------------------------------------
    #[sqlx::test]
    async fn get_worker_info_returns_correct_data_for_known_worker(pool: SqlitePool) -> Result<()> {
        let (registry, db) = make_registry(&pool).await?;

        let (w1_id, w1_cfg) = init_worker_registry(1, &registry).await?;

        init_proof_request("req1", db.clone()).await?;
        init_worker_job(
            &w1_id,
            &ProofRequestId::from("req1"),
            &mock_uuid!(1),
            db.clone(),
            None,
        )
        .await?;

        let info = registry
            .get_worker_info(&w1_id)
            .await?
            .expect("expected Some for a known worker");

        assert_eq!(info.id, w1_id);
        assert_eq!(info.config, w1_cfg);
        assert!(info.is_online, "registered worker must be online");
        assert_eq!(info.running_jobs.len(), 1, "should report one running job");

        Ok(())
    }
}
