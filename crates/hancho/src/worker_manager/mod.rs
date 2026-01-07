pub(crate) mod taskdb;
pub(crate) mod worker;

use std::collections::HashMap;
pub use worker::Worker;

use crate::db::HanchoDB;
use crate::db::snark_jobs::{CompressType, SnarkJobEntry};
use crate::db::stark_jobs::StarkJobEntry;
use crate::worker_manager::worker::WorkerConfig;
use ::taskdb::JobState;
use anyhow::{Context, Result, anyhow};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::task::JoinSet;

type WorkerMap = Arc<RwLock<HashMap<String, Worker>>>;
pub struct WorkerManager {
    db: Arc<HanchoDB>,
    workers: WorkerMap,
}

impl WorkerManager {
    pub async fn new(db: Arc<HanchoDB>) -> Result<Self, anyhow::Error> {
        let map = Arc::new(RwLock::new(HashMap::new()));

        let configs = db.get_all_workers().await?;

        for cfg in configs {
            let id = cfg.id.clone();
            let mut worker = Worker::new(&cfg).await?;

            worker
                .refresh_job_count()
                .await
                .context("Failed to refresh job count during worker initialization")?;

            map.write().await.insert(id, worker);
        }

        Ok(Self { db, workers: map })
    }
    pub async fn register_worker(&self, config: &WorkerConfig) -> Result<(), anyhow::Error> {
        let mut worker = Worker::new(config).await?;

        worker
            .refresh_job_count()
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

        Ok(())
    }

    // pub fn start_worker_monitor(
    //     &self,
    //     worker_id: &str,
    //     taskdb_url: &str,
    //     poll_interval: u64,
    // ) -> anyhow::Result<()> {
    //     let db = self.db.clone();
    //     let worker_id = worker_id.to_string();
    //     let taskdb_url = taskdb_url.to_string();
    //
    //     tokio::spawn(async move {
    //         let mut interval = tokio::time::interval(std::time::Duration::from_secs(poll_interval));
    //
    //         let taskdb_pool = PgPool::connect(&taskdb_url).await.unwrap();
    //
    //         loop {
    //             interval.tick().await;
    //
    //             let update = taskdb_ext::get_job_counts(&taskdb_pool).await;
    //
    //             match update {
    //                 Ok(update) => {
    //                     let res = db.update_worker_job_count(&worker_id, &update).await;
    //
    //                     match res {
    //                         Ok(_) => tracing::debug!("Updated worker {worker_id} job state"),
    //                         Err(e) => tracing::error!("Failed to update worker job state: {e}"),
    //                     }
    //                 }
    //                 Err(e) => tracing::error!(
    //                     "Failed to get job state from taskdb for worker {worker_id}: {e}"
    //                 ),
    //             }
    //         }
    //     });
    //
    //     Ok(())
    // }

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
                map.get_mut(&i).unwrap().refresh_job_count().await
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
            .min_by_key(|(_, w)| w.jobs.running)
            .ok_or(anyhow!("No workers"))?;

        Ok(id.clone())
    }

    pub async fn get_all_workers(&self) -> Vec<Worker> {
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

        let job = StarkJobEntry {
            id: session.uuid.to_string(),
            image_id: reqs.img.clone(),
            input_id: reqs.input.clone(),
            exec_only: reqs.execute_only,
            worker_id: worker_id.clone(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
        };

        self.db
            .new_stark_job(&job)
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

        let job = SnarkJobEntry {
            id: session.uuid.to_string(),
            session_id: reqs.session_id.clone(),
            compression_type: CompressType::Groth16,
            worker_id: worker_id.clone(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
        };

        self.db
            .new_snark_job(&job)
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

        let job = SnarkJobEntry {
            id: session.uuid.to_string(),
            session_id: reqs.session_id.clone(),
            compression_type: CompressType::Blake3Groth16,
            worker_id: worker_id.clone(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
        };

        self.db
            .new_snark_job(&job)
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
        let job = self.db.get_stark_job(job_id).await?;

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
        let job = self.db.get_snark_job(job_id).await?;

        let map = self.workers.read().await;
        let worker = map.get(&job.worker_id).ok_or(anyhow!("Worker not found"))?;

        let status = worker.get_snark_job_status(api_key, job_id).await?;

        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use bonsai_sdk::responses::CreateSessRes;
    use httpmock::Method::{GET, POST};
    use httpmock::{Mock, MockServer};
    use sqlx::SqlitePool;
    use uuid::Uuid;

    fn mock_create_stark<'a>(server: &'a MockServer, job_req: &ProofReq, uuid: String) -> Mock<'a> {
        server.mock(|when, then| {
            when.method(POST)
                .path("/sessions/create")
                .json_body_obj(job_req);
            then.status(200).json_body_obj(&CreateSessRes { uuid });
        })
    }

    fn mock_get_stark_status<'a>(
        server: &'a MockServer,
        uuid: String,
        status: &SessionStatusRes,
    ) -> Mock<'a> {
        server.mock(|when, then| {
            when.method(GET).path(&format!("/sessions/status/{}", uuid));
            then.status(200).json_body_obj(&status);
        })
    }

    fn mock_create_snark(server: &MockServer, uuid: String) -> Mock {
        server.mock(|when, then| {
            when.method(POST).path("/snark/create");
            then.status(200).json_body_obj(&CreateSessRes { uuid });
        })
    }

    fn mock_get_snark_status<'a>(
        server: &'a MockServer,
        uuid: String,
        status: &SnarkStatusRes,
    ) -> Mock<'a> {
        server.mock(|when, then| {
            when.method(GET).path(&format!("/snark/status/{}", uuid));
            then.status(200).json_body_obj(&status);
        })
    }

    #[sqlx::test]
    async fn register_worker(pool: SqlitePool) -> Result<()> {
        let db = HanchoDB::from(&pool).await?;
        let wm = WorkerManager::new(Arc::new(db.clone())).await?;

        let worker_config = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };

        wm.register_worker(&worker_config).await?;

        let workers = db.get_all_workers().await?;
        assert_eq!(workers.len(), 1);
        assert_eq!(workers.first().unwrap().id, worker_config.id);

        Ok(())
    }

    // TODO: Fix test. Currently requires worker to have actual postgres connection to update job state.
    // #[sqlx::test]
    // async fn select_worker(pool: SqlitePool) -> Result<()> {
    //     let db = HanchoDB::from(&pool).await?;
    //     let wm = WorkerManager::new(Arc::new(db.clone())).await?;
    //
    //     let worker1_config = WorkerConfig {
    //         id: "worker1".to_string(),
    //         api_url: "http://worker1".to_string(),
    //         taskdb_url: "postgres://worker1".to_string(),
    //     };
    //
    //     let worker1_state = WorkerJobState {
    //         running: 1,
    //         completed: 0,
    //         failed: 0,
    //     };
    //
    //     let worker2_config = WorkerConfig {
    //         id: "worker2".to_string(),
    //         api_url: "http://worker2".to_string(),
    //         taskdb_url: "postgres://worker2".to_string(),
    //     };
    //
    //     let worker2_state = WorkerJobState {
    //         running: 0,
    //         completed: 0,
    //         failed: 0,
    //     };
    //
    //     wm.register_worker(&worker1_config)
    //         .await?;
    //     wm.register_worker(&worker2_config)
    //         .await?;
    //
    //     let workers = wm.workers.write().await;
    //
    //
    // }

    #[sqlx::test]
    async fn get_stark_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoDB::from(&pool).await?;
        let wm = WorkerManager::new(Arc::new(db.clone())).await?;

        let mock_server = MockServer::start();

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

        let uuid = Uuid::new_v4().to_string();

        let create_res = mock_create_stark(&mock_server, &job_req, uuid.clone());

        wm.create_stark_job(&job_req, "").await?;
        create_res.assert();

        let status = SessionStatusRes {
            status: "RUNNING".to_string(),
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };

        let status_res = mock_get_stark_status(&mock_server, uuid.clone(), &status);

        wm.get_stark_job_status("", &uuid).await?;
        status_res.assert();

        Ok(())
    }

    #[sqlx::test]
    async fn get_snark_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoDB::from(&pool).await?;
        let wm = WorkerManager::new(Arc::new(db.clone())).await?;

        let mock_server = MockServer::start();

        let worker1_config = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };

        wm.register_worker(&worker1_config).await?;

        let job_req = SnarkReq {
            session_id: "".to_string(),
        };

        let uuid = Uuid::new_v4().to_string();

        let create_res = mock_create_snark(&mock_server, uuid.clone());
        wm.create_groth16_job(&job_req, "").await?;
        create_res.assert();

        let status = SnarkStatusRes {
            status: "RUNNING".to_string(),
            output: None,
            error_msg: None,
        };

        let status_res = mock_get_snark_status(&mock_server, uuid.clone(), &status);
        wm.get_snark_job_status("", &uuid).await?;
        status_res.assert();

        Ok(())
    }
}
