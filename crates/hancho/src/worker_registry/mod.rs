use crate::db::HanchoDB;
use crate::db::types::{JobRequestId, WorkerId};
use crate::job_queue::JobUpdate;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::{WorkerConfig, WorkerTrait};
use anyhow::{Context, Result, anyhow};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::sync::mpsc::Sender;

pub(crate) mod worker;

const WORKER_POLL_INTERVAL: Duration = Duration::from_secs(10);

type WorkerMap<W> = Arc<RwLock<HashMap<String, W>>>;
pub struct WorkerRegistry<W: WorkerTrait<DB>, DB: HanchoDB> {
    db: Arc<DB>,
    workers: WorkerMap<W>,
    job_updates: Sender<JobUpdate>,
    metrics: Option<Arc<WorkerMetrics>>,
}

impl<W, DB> WorkerRegistry<W, DB>
where
    W: WorkerTrait<DB> + Sync + Send + 'static,
    DB: HanchoDB + Sync + Send,
{
    pub async fn new(
        db: Arc<DB>,
        job_updates: Sender<JobUpdate>,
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
        let mut worker: W = W::new(
            config,
            self.db.clone(),
            self.job_updates.clone(),
            worker_metrics,
        )
        .await?;

        worker
            .refresh_job_state()
            .await
            .context("Failed to refresh job count during worker initialization")?;

        self.workers.write().await.insert(config.id.clone(), worker);

        self.db.new_worker(config).await?;

        tracing::debug!(
            "Registered worker {} (api_url={}, taskdb_url={}, max_mhz={})",
            config.id,
            config.api_url,
            config.taskdb_url,
            config.max_mhz
        );

        self.start_worker_monitor(&config.id).await?;

        Ok(())
    }

    pub async fn start_worker_monitor(&self, worker_id: &str) -> Result<()> {
        let workers = self.workers.clone();
        let worker_id = worker_id.to_owned();

        tracing::debug!("Starting worker monitor..");

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(WORKER_POLL_INTERVAL);

            loop {
                interval.tick().await;

                match workers
                    .write()
                    .await
                    .get_mut(&worker_id)
                    .ok_or("Worker not found")
                    .map(async |w| w.refresh_job_state().await)
                {
                    Ok(_) => {
                        tracing::debug!("Refreshed worker {worker_id} state")
                    }
                    Err(e) => {
                        tracing::error!("Failed to refresh worker: {e}");
                    }
                }
            }
        });

        Ok(())
    }

    pub async fn select_available_worker(&self, exclusions: Vec<WorkerId>) -> Result<String> {
        let map = self.workers.read().await;

        let res = map
            .iter()
            .filter(|w| !exclusions.contains(&w.0))
            .min_by_key(|(_, w)| w.running_jobs());

        let worker_id = match res {
            Some((id, _)) => id.clone(),
            None => {
                tracing::warn!("No new workers available for job retry");
                let (id, _) = map
                    .iter()
                    .min_by_key(|(_, w)| w.running_jobs())
                    .ok_or(anyhow!("No workers in db"))?;

                id.clone()
            }
        };

        tracing::debug!("Selected worker {} for next job", worker_id);

        Ok(worker_id.clone())
    }

    pub async fn get_all_workers(&self) -> Vec<W> {
        todo!()
    }

    pub async fn allocate_job(&self, job_id: &JobRequestId) -> Result<()> {
        let prev_jobs = self.db.get_worker_jobs_by_request_id(&job_id).await?;

        let prev_workers: Vec<WorkerId> = prev_jobs.iter().map(|j| j.worker_id.clone()).collect();

        let worker_id = self.select_available_worker(prev_workers).await?;

        let mut workers = self.workers.write().await;
        let worker = workers
            .get_mut(&worker_id)
            .ok_or(anyhow!("worker ID not found"))?;

        worker.run_job(job_id).await?;

        tracing::debug!("Allocated job {} to worker {}", job_id, worker_id);

        Ok(())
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
            completed: 0,
            failed: 0,
        };

        let worker2_state = WorkerJobState {
            running: 0,
            completed: 0,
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
        init_worker_job(&worker1.id, &JobRequestId::from("request1"), &db).await?;
        init_worker_job(&worker2.id, &JobRequestId::from("request1"), &db).await?;

        let res = registry
            .select_available_worker(vec![worker1.id.clone(), worker2.id.clone()])
            .await?;
        assert_eq!(res, worker2.id);

        Ok(())
    }
}
