use crate::db::HanchoDB;
use crate::db::types::{JobRequestId, WorkerId};
use crate::job_queue::WorkerUpdate;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::errors::WorkerErr;
use crate::worker_registry::worker::{WorkerConfig, WorkerTrait};
use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::sync::mpsc::Sender;

pub mod worker;

type WorkerMap<W> = Arc<RwLock<HashMap<WorkerId, W>>>;
pub struct WorkerRegistry<W: WorkerTrait<DB>, DB: HanchoDB> {
    db: Arc<DB>,
    workers: WorkerMap<W>,
    job_updates: Sender<WorkerUpdate>,
    metrics: Option<Arc<WorkerMetrics>>,
}

#[derive(Serialize, Deserialize)]
pub struct WorkerStats {
    pub cfg: WorkerConfig,
    pub running_jobs: Vec<JobRequestId>,
}

impl<W, DB> WorkerRegistry<W, DB>
where
    W: WorkerTrait<DB> + Sync + Send + Serialize + 'static,
    DB: HanchoDB + Sync + Send,
{
    pub async fn new(
        db: Arc<DB>,
        job_updates: Sender<WorkerUpdate>,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Result<Self, anyhow::Error> {
        let map = Arc::new(RwLock::new(HashMap::new()));

        let configs = db.get_all_worker_configs().await?;

        for cfg in configs {
            let id = cfg.id.clone();
            let worker_metrics = metrics.clone();
            let mut worker = W::new(&cfg, db.clone(), job_updates.clone(), worker_metrics).await?;

            worker
                .refresh_job_state()
                .await
                .context("Failed to refresh job count during worker initialization")?;

            map.write().await.insert(id, worker);
        }

        Ok(Self {
            db,
            workers: map,
            job_updates,
            metrics,
        })
    }
    pub async fn register_worker(&self, config: &WorkerConfig) -> Result<(), anyhow::Error> {
        let worker_metrics = self.metrics.clone();
        let worker: W = W::new(
            config,
            self.db.clone(),
            self.job_updates.clone(),
            worker_metrics,
        )
        .await?;

        worker.start_monitor().await?;

        self.db.insert_worker(config).await?;

        self.workers.write().await.insert(config.id.clone(), worker);

        tracing::debug!(
            "Registered worker {} (api_url={}, taskdb_url={}, max_cycles={})",
            config.id,
            config.api_url,
            config.taskdb_url,
            config.max_cycles
        );

        Ok(())
    }

    pub async fn deregister_worker(&self, worker_id: &WorkerId) -> Result<(), anyhow::Error> {
        self.workers.write().await.remove(worker_id);
        self.db.remove_worker(worker_id).await?;

        if let Some(metrics) = &self.metrics {
            metrics.dec_worker_count();
        }

        tracing::debug!("Deregistered worker {}", worker_id);
        Ok(())
    }

    async fn get_worker_least_running_jobs(&self, exclusions: Vec<WorkerId>) -> Option<WorkerId> {
        let map = self.workers.read().await;

        let mut candiates = vec![];

        for (id, worker) in map.iter() {
            if !exclusions.contains(&id) {
                let count = worker.running_jobs().await;
                candiates.push((id, count));
            }
        }

        candiates
            .iter()
            .min_by_key(|(_, count)| count)
            .map(|(id, _)| WorkerId::from((*id).clone()))
    }

    pub async fn select_available_worker(&self, exclusions: Vec<WorkerId>) -> Result<String> {
        let worker_id = match self.get_worker_least_running_jobs(exclusions).await {
            Some(id) => id,
            None => {
                tracing::warn!("No new workers available for job retry");

                let id = self
                    .get_worker_least_running_jobs(vec![])
                    .await
                    .ok_or(anyhow!("No workers in db"))?;

                id.clone()
            }
        };

        tracing::debug!("Selected worker {} for next job", worker_id);

        Ok(worker_id.clone())
    }

    pub async fn get_workers_stats(&self) -> Result<Vec<WorkerStats>> {
        let mut stats = vec![];
        for cfg in self.db.get_all_worker_configs().await? {
            stats.push(WorkerStats {
                cfg: cfg.clone(),
                running_jobs: self
                    .db
                    .get_running_worker_jobs(&cfg.id)
                    .await?
                    .iter()
                    .map(|w| w.request_id.clone())
                    .collect(),
            });
        }

        Ok(stats)
    }

    pub async fn allocate_job(&self, job_id: &JobRequestId) -> Result<()> {
        let prev_jobs = self.db.get_worker_jobs_by_request_id(&job_id).await?;

        let prev_workers: Vec<WorkerId> = prev_jobs.iter().map(|j| j.worker_id.clone()).collect();

        let worker_id = self.select_available_worker(prev_workers).await?;

        let mut workers = self.workers.write().await;
        let worker = workers
            .get_mut(&worker_id)
            .ok_or(anyhow!("worker ID not found"))?;

        let res = worker.run_job(job_id).await;

        match res {
            Ok(_) => {
                tracing::debug!("Allocated job {} to worker {}", job_id, worker_id);
                Ok(())
            }
            Err(e @ WorkerErr::BentoApiConnectionFailed)
            | Err(e @ WorkerErr::TaskDbConnectionFailed) => {
                tracing::error!(
                    "Failed to allocate job {} to worker {}: {} Removing worker from registry.",
                    job_id,
                    worker_id,
                    e
                );
                self.deregister_worker(&worker_id).await?;
                Ok(())
            }
            Err(e) => {
                tracing::error!(
                    "Failed to allocate job {} to worker {}: {}",
                    job_id,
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
    use crate::test_helpers::{init_job_request, init_worker, init_worker_job};
    use crate::worker_registry::worker::WorkerJobState;
    use crate::worker_registry::worker::mock::MockWorker;
    use anyhow::Result;
    use sqlx::SqlitePool;
    use tokio::sync::mpsc;

    #[sqlx::test]
    async fn register_worker(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;
        let (sender, _) = mpsc::channel(100);
        let registry: WorkerRegistry<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB> =
            WorkerRegistry::new(Arc::new(db.clone()), sender, None).await?;

        let worker = init_worker("worker1", &registry).await?;

        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);
        assert_eq!(workers.first().unwrap().id, worker.id);

        Ok(())
    }

    #[sqlx::test]
    async fn select_worker(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;
        let (sender, _) = mpsc::channel(100);
        let registry: WorkerRegistry<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB> =
            WorkerRegistry::new(Arc::new(db.clone()), sender, None).await?;

        let worker1 = init_worker("worker1", &registry).await?;
        let worker2 = init_worker("worker2", &registry).await?;

        let worker1_state = WorkerJobState {
            running: 1,
            done: 0,
            failed: 0,
        };

        let worker2_state = WorkerJobState {
            running: 0,
            done: 0,
            failed: 0,
        };

        registry
            .workers
            .write()
            .await
            .get_mut(&worker1.id)
            .unwrap()
            .set_job_state(worker1_state);

        registry
            .workers
            .write()
            .await
            .get_mut(&worker2.id)
            .unwrap()
            .set_job_state(worker2_state);

        let res = registry.select_available_worker(vec![]).await?;
        assert_eq!(res, worker2.id);

        let res = registry
            .select_available_worker(vec![worker2.id.clone()])
            .await?;
        assert_eq!(res, worker1.id);

        init_job_request("request1", &db).await?;
        init_worker_job(&worker1.id, &JobRequestId::from("request1"), &db, None).await?;
        init_worker_job(&worker2.id, &JobRequestId::from("request1"), &db, None).await?;

        let res = registry
            .select_available_worker(vec![worker1.id.clone(), worker2.id.clone()])
            .await?;
        assert_eq!(res, worker2.id);

        Ok(())
    }
}
