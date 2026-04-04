use crate::db::HanchoSQLiteDB;
use crate::db::errors::HanchoDbErr;
use crate::db::types::{JobRequestId, WorkerId};
use crate::job_queue::JobQueueMsg;
use crate::metrics::Metrics;
use crate::metrics::worker::WorkerMetrics;
use crate::worker::api::BentoAPI;
use crate::worker::errors::WorkerErr;
use crate::worker::{Worker, WorkerConfig, WorkerState};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use tokio::spawn;
use tokio::sync::RwLock;
use tokio::sync::mpsc::{Receiver, Sender};
use tracing::instrument;

type WorkerMap<W> = Arc<RwLock<HashMap<WorkerId, Arc<W>>>>;

pub struct WorkerRegistry<B: BentoAPI> {
    db: Arc<HanchoSQLiteDB>,
    pub workers: WorkerMap<Worker<B>>,
    worker_poll_interval_secs: u64,
    timeout_multiplier: f64,
    queue_tx: Sender<JobQueueMsg>,
    metrics: Option<Arc<WorkerMetrics>>,
}

#[derive(Serialize, Deserialize)]
pub struct WorkerStats {
    pub id: WorkerId,
    pub cfg: WorkerConfig,
    pub running_jobs: Vec<JobRequestId>,
}

#[derive(Serialize, Deserialize)]
pub struct WorkerInfo {
    pub id: WorkerId,
    pub config: WorkerConfig,
    pub is_online: bool,
    pub running_jobs: Vec<JobRequestId>,
}

#[derive(Debug, PartialEq)]
pub enum WorkerRegistryMsg {
    // Initiate a job to fulfill the request on an available worker.
    RunJob(JobRequestId),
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

impl<B> WorkerRegistry<B>
where
    B: BentoAPI,
{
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
        queue_tx: Sender<JobQueueMsg>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self, WorkerRegistryErr> {
        let map = Arc::new(RwLock::new(HashMap::new()));

        let configs = db.get_all_worker_configs().await?;

        for (id, cfg) in configs {
            if db.get_worker_state(&id).await? == WorkerState::Offline {
                tracing::debug!("Worker {} is offline, skipping", id);
                continue;
            }

            let worker_metrics = metrics.clone();

            if let Ok(worker) = Worker::<B>::new(
                &id,
                &cfg,
                db.clone(),
                queue_tx.clone(),
                worker_metrics,
                timeout_multiplier,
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

        let worker = Arc::new(
            Worker::new(
                id,
                config,
                self.db.clone(),
                self.queue_tx.clone(),
                self.metrics.clone(),
                self.timeout_multiplier,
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
            Err(HanchoDbErr::SqlErr(sqlx::Error::RowNotFound)) => return Ok(None),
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

    async fn allocate_job(&self, request_id: &JobRequestId) -> Result<(), WorkerRegistryErr> {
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

#[async_trait]
pub trait WorkerRegistryAPI: Send + Sync + 'static {
    async fn register_worker(
        &self,
        id: &WorkerId,
        config: &WorkerConfig,
    ) -> Result<(), WorkerRegistryErr>;

    async fn deregister_worker(&self, worker_id: &WorkerId) -> Result<(), WorkerRegistryErr>;

    async fn get_workers_info(&self) -> Result<Vec<WorkerInfo>, WorkerRegistryErr>;

    async fn get_worker_info(&self, id: &WorkerId)
    -> Result<Option<WorkerInfo>, WorkerRegistryErr>;

    async fn has_online_worker(&self) -> Result<bool, WorkerRegistryErr>;

    async fn sync_metrics(&self, metrics: &Metrics);
}

// Blanket impl: delegates every trait method to the concrete inherent method.
// If new methods are added to WorkerRegistry, keep their signatures compatible
// with this trait to avoid a manual override here.
#[async_trait]
impl<B: BentoAPI> WorkerRegistryAPI for WorkerRegistry<B> {
    async fn register_worker(
        &self,
        id: &WorkerId,
        config: &WorkerConfig,
    ) -> Result<(), WorkerRegistryErr> {
        WorkerRegistry::register_worker(self, id, config).await
    }

    async fn deregister_worker(&self, worker_id: &WorkerId) -> Result<(), WorkerRegistryErr> {
        WorkerRegistry::deregister_worker(self, worker_id).await
    }

    async fn get_workers_info(&self) -> Result<Vec<WorkerInfo>, WorkerRegistryErr> {
        WorkerRegistry::get_workers_info(self).await
    }

    async fn get_worker_info(
        &self,
        id: &WorkerId,
    ) -> Result<Option<WorkerInfo>, WorkerRegistryErr> {
        WorkerRegistry::get_worker_info(self, id).await
    }

    async fn has_online_worker(&self) -> Result<bool, WorkerRegistryErr> {
        WorkerRegistry::has_online_worker(self).await
    }

    async fn sync_metrics(&self, metrics: &Metrics) {
        WorkerRegistry::sync_metrics(self, metrics).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HanchoSQLiteDB;
    use crate::db::types::BentoUuid;
    use crate::mock_uuid;
    use crate::test_helpers::bento_api_mock::MockBentoClient;
    use crate::test_helpers::{init_job_request, init_worker_job, init_worker_registry};
    use anyhow::Result;
    use sqlx::SqlitePool;
    use std::time::Duration;
    use tokio::sync::mpsc;

    #[sqlx::test]
    async fn register_deregister_worker(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let (sender, _) = mpsc::channel(100);
        let registry: WorkerRegistry<MockBentoClient> = WorkerRegistry::<MockBentoClient>::new(
            Arc::new(db.clone()),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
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
        let registry: WorkerRegistry<MockBentoClient> = WorkerRegistry::<MockBentoClient>::new(
            Arc::new(db.clone()),
            Duration::MAX.as_secs(),
            2.0,
            sender,
            None,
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
        let registry: WorkerRegistry<MockBentoClient> =
            WorkerRegistry::new(db.clone(), Duration::MAX.as_secs(), 2.0, sender, None).await?;

        let (worker1_id, _) = init_worker_registry(1, &registry).await?;
        let (worker2_id, _) = init_worker_registry(2, &registry).await?;

        init_job_request("request1", db.clone()).await?;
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
            &JobRequestId::from("request1"),
            &mock_uuid!(2),
            db.clone(),
            None,
        )
        .await?;
        init_worker_job(
            &worker2_id,
            &JobRequestId::from("request1"),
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
}
