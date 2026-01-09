pub(crate) mod taskdb_ext;
pub(crate) mod worker;

use crate::db::HanchoDB;
use crate::db::types::{JobEntry, JobType};
use crate::worker_manager::worker::{WorkerConfig, WorkerJobState};
use ::taskdb::JobState;
use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use bonsai_sdk::non_blocking::{SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::task::JoinSet;

const WORKER_POLL_INTERVAL: Duration = Duration::from_secs(10);

#[async_trait]
pub trait WorkerTrait<DB: HanchoDB> {
    async fn new(cfg: &WorkerConfig, db: Arc<DB>) -> Result<Self>
    where
        Self: Sized;
    fn get_job_count(&self) -> WorkerJobState;
    async fn refresh_job_state(&mut self) -> Result<()>;
    async fn create_stark_job(&self, api_key: &str, reqs: &ProofReq) -> Result<SessionId>;
    async fn create_snark_job(&self, api_key: &str, reqs: &SnarkReq) -> Result<SnarkId>;
    async fn get_stark_job_status(&self, api_key: &str, job_id: &str) -> Result<SessionStatusRes>;
    async fn get_snark_job_status(&self, api_key: &str, job_id: &str) -> Result<SnarkStatusRes>;
}

type WorkerMap<W> = Arc<RwLock<HashMap<String, W>>>;
pub struct WorkerManager<W: WorkerTrait<DB>, DB: HanchoDB> {
    db: Arc<DB>,
    workers: WorkerMap<W>,
}

impl<W, DB> WorkerManager<W, DB>
where
    W: WorkerTrait<DB> + Sync + Send + Clone + 'static,
    DB: HanchoDB + Sync + Send,
{
    pub async fn new(db: Arc<DB>) -> Result<Self, anyhow::Error> {
        let map = Arc::new(RwLock::new(HashMap::new()));

        let configs = db.get_all_worker_configs().await?;

        for cfg in configs {
            let id = cfg.id.clone();
            let mut worker = W::new(&cfg, db.clone()).await?;

            worker
                .refresh_job_state()
                .await
                .context("Failed to refresh job count during worker initialization")?;

            map.write().await.insert(id, worker);
        }

        Ok(Self { db, workers: map })
    }
    pub async fn register_worker(&self, config: &WorkerConfig) -> Result<(), anyhow::Error> {
        let mut worker: W = W::new(config, self.db.clone()).await?;

        worker
            .refresh_job_state()
            .await
            .context("Failed to refresh job count during worker initialization")?;

        self.workers.write().await.insert(config.id.clone(), worker);

        self.db.new_worker(config).await?;

        tracing::debug!(
            "Registered worker {} (api_url={}, taskdb_url={})",
            config.id,
            config.api_url,
            config.taskdb_url
        );

        self.start_worker_monitor(&config.id).await?;

        Ok(())
    }

    pub async fn start_worker_monitor(&self, worker_id: &str) -> Result<()> {
        let workers = self.workers.clone();
        let worker_id = worker_id.to_owned();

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

    // TODO: Try using async streams instead
    pub async fn refresh_worker_job_counts(&self) -> Result<()> {
        let mut tasks = JoinSet::new();

        let ids: Vec<String> = {
            let map = self.workers.read().await;
            map.keys().cloned().collect()
        };

        for i in ids {
            let map = Arc::clone(&self.workers);
            tasks.spawn(async move {
                let mut map = map.write().await;
                map.get_mut(&i).unwrap().refresh_job_state().await
            });
        }

        while let Some(join_result) = tasks.join_next().await {
            match join_result {
                Ok(task_result) => match task_result {
                    Ok(_) => {}
                    Err(e) => return Err(e),
                },
                Err(join_error) => {
                    return Err(anyhow!(join_error));
                }
            }
        }

        Ok(())
    }

    pub async fn select_available_worker(&self) -> Result<String> {
        self.refresh_worker_job_counts().await?;

        let map = self.workers.read().await;

        let (id, _) = map
            .iter()
            .min_by_key(|(_, w)| w.get_job_count().running)
            .ok_or(anyhow!("No workers"))?;

        Ok(id.clone())
    }

    pub async fn get_all_workers(&self) -> Vec<W> {
        self.workers.read().await.values().cloned().collect()
    }

    pub async fn create_stark_job(
        &self,
        reqs: &ProofReq,
        api_key: &str,
    ) -> Result<String, anyhow::Error> {
        let worker_id = self.select_available_worker().await?;

        let map = self.workers.read().await;
        let worker = map.get(&worker_id).ok_or(anyhow!("Worker not found"))?;

        let session = worker.create_stark_job(api_key, &reqs).await?;

        let job = JobEntry {
            id: session.uuid.to_string(),
            job_type: JobType::Stark,
            worker_id: worker_id.clone(),
            user_id: api_key.to_string(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
            image_id: Some(reqs.img.clone()),
            input_id: Some(reqs.input.clone()),
            exec_only: Some(reqs.execute_only),
            session_id: None,
        };

        self.db
            .new_job(&job)
            .await
            .context("Failed to insert job into database")?;

        // TODO: Start to monitor job

        tracing::debug!(
            "Allocated stark job {} to worker {}",
            session.uuid,
            worker_id
        );

        Ok(session.uuid.to_string())
    }

    pub async fn create_groth16_job(
        &self,
        reqs: &SnarkReq,
        api_key: &str,
    ) -> Result<String, anyhow::Error> {
        let worker_id = self.select_available_worker().await?;

        let map = self.workers.read().await;
        let worker = map.get(&worker_id).ok_or(anyhow!("Worker not found"))?;

        let session = worker.create_snark_job(api_key, &reqs).await?;

        let job = JobEntry {
            id: session.uuid.to_string(),
            job_type: JobType::Groth16,
            worker_id: worker_id.clone(),
            user_id: api_key.to_string(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
            image_id: None,
            input_id: None,
            exec_only: None,
            session_id: Some(reqs.session_id.clone()),
        };

        self.db
            .new_job(&job)
            .await
            .context("Failed to insert job into database")?;

        // TODO: Start to monitor job

        tracing::debug!(
            "Allocated snark job {} to worker {}",
            session.uuid,
            worker_id
        );

        Ok(session.uuid)
    }

    pub async fn create_blake3_groth16_job(
        &self,
        reqs: &SnarkReq,
        api_key: &str,
    ) -> Result<String, anyhow::Error> {
        let worker_id = self.select_available_worker().await?;

        let map = self.workers.read().await;
        let worker = map.get(&worker_id).ok_or(anyhow!("Worker not found"))?;

        let session = worker.create_snark_job(api_key, &reqs).await?;

        let job = JobEntry {
            id: session.uuid.to_string(),
            job_type: JobType::Groth16Blake3,
            worker_id: worker_id.clone(),
            user_id: api_key.to_string(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
            image_id: None,
            input_id: None,
            exec_only: None,
            session_id: Some(reqs.session_id.clone()),
        };

        self.db
            .new_job(&job)
            .await
            .context("Failed to insert job into database")?;

        // TODO: Start to monitor job
        //self.start_job_monitor();

        tracing::debug!(
            "Allocated snark+blake3 job {} to worker {}",
            session.uuid,
            worker_id
        );

        Ok(session.uuid)
    }

    // TODO: If Done/Failed return cached response instead of querying
    pub async fn get_stark_job_status(
        &self,
        api_key: &str,
        job_id: &str,
    ) -> Result<SessionStatusRes, anyhow::Error> {
        let job = self.db.get_job(job_id).await?;

        let map = self.workers.read().await;
        let worker = map.get(&job.worker_id).ok_or(anyhow!("Worker not found"))?;

        let status = worker.get_stark_job_status(api_key, job_id).await?;

        Ok(status)
    }

    pub async fn get_snark_job_status(
        &self,
        api_key: &str,
        job_id: &str,
    ) -> Result<SnarkStatusRes, anyhow::Error> {
        let job = self.db.get_job(job_id).await?;

        let map = self.workers.read().await;
        let worker = map.get(&job.worker_id).ok_or(anyhow!("Worker not found"))?;

        let status = worker.get_snark_job_status(api_key, job_id).await?;

        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HanchoSQLiteDB;
    use crate::worker_manager::worker::mock_worker::MockWorker;
    use anyhow::Result;
    use sqlx::SqlitePool;

    #[sqlx::test]
    async fn register_worker(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;
        let wm: WorkerManager<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB> =
            WorkerManager::new(Arc::new(db.clone())).await?;

        let worker_config = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };

        wm.register_worker(&worker_config).await?;

        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);
        assert_eq!(workers.first().unwrap().id, worker_config.id);

        Ok(())
    }

    #[sqlx::test]
    async fn select_worker(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;
        let wm: WorkerManager<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB> =
            WorkerManager::new(Arc::new(db.clone())).await?;

        let worker1_config = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };

        wm.register_worker(&worker1_config).await?;

        let worker2_config = WorkerConfig {
            id: "worker2".to_string(),
            api_url: "http://worker2".to_string(),
            taskdb_url: "postgres://worker2".to_string(),
        };

        wm.register_worker(&worker2_config).await?;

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

        wm.workers
            .write()
            .await
            .get_mut(&worker1_config.id)
            .unwrap()
            .set_job_state(worker1_state);

        wm.workers
            .write()
            .await
            .get_mut(&worker2_config.id)
            .unwrap()
            .set_job_state(worker2_state);

        let res = wm.select_available_worker().await?;

        assert_eq!(res, worker2_config.id);

        Ok(())
    }

    #[sqlx::test]
    async fn get_stark_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;
        let wm: WorkerManager<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB> =
            WorkerManager::new(Arc::new(db.clone())).await?;

        let worker1_config = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };

        wm.register_worker(&worker1_config).await?;

        let job_req = ProofReq {
            img: "".to_string(),
            input: "".to_string(),
            assumptions: vec![],
            execute_only: false,
            exec_cycle_limit: None,
        };

        let job_id = wm.create_stark_job(&job_req, "").await?;

        let _ = wm.get_stark_job_status("", &job_id).await?;

        Ok(())
    }

    #[sqlx::test]
    async fn get_snark_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;
        let wm: WorkerManager<MockWorker<HanchoSQLiteDB>, HanchoSQLiteDB> =
            WorkerManager::new(Arc::new(db.clone())).await?;

        let worker1_config = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };

        wm.register_worker(&worker1_config).await?;

        let job_req = SnarkReq {
            session_id: "".to_string(),
        };

        let job_id = wm.create_groth16_job(&job_req, "").await?;

        let _ = wm.get_snark_job_status("", &job_id).await?;

        Ok(())
    }
}
