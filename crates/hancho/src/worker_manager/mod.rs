pub(crate) mod taskdb_ext;

use crate::db::HanchoDB;
use crate::db::snark_jobs::{CompressType, SnarkJobEntry};
use crate::db::stark_jobs::StarkJobEntry;
use anyhow::Context;
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use taskdb::JobState;

pub struct WorkerManager {
    db: Arc<HanchoDB>,
}

#[derive(sqlx::FromRow, Debug, Serialize, Deserialize)]
pub struct Worker {
    pub id: String,
    pub rest_api: String,
    pub task_db: String,
    pub running_jobs: i32,
    pub completed_jobs: i32,
    pub failed_jobs: i32,
}
impl WorkerManager {
    pub async fn new(db: Arc<HanchoDB>) -> Result<Self, anyhow::Error> {
        Ok(Self { db })
    }
    pub async fn register_worker(
        &self,
        worker_id: &str,
        rest_api_url: &str,
        taskdb_url: &str,
    ) -> Result<(), anyhow::Error> {
        self.db
            .new_worker(worker_id, rest_api_url, taskdb_url)
            .await?;

        tracing::debug!(
            "Registered worker {} (rest_api_url={}, task_db_url={})",
            worker_id,
            rest_api_url,
            taskdb_url
        );

        Ok(())
    }

    pub fn start_worker_monitor(
        &self,
        worker_id: &str,
        taskdb_url: &str,
        poll_interval: u64,
    ) -> anyhow::Result<()> {
        let db = self.db.clone();
        let worker_id = worker_id.to_string();
        let taskdb_url = taskdb_url.to_string();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(poll_interval));

            let taskdb_pool = PgPool::connect(&taskdb_url).await.unwrap();

            loop {
                interval.tick().await;

                let update = taskdb_ext::get_job_counts(&taskdb_pool).await;

                match update {
                    Ok(update) => {
                        let res = db.update_worker_job_count(&worker_id, &update).await;

                        match res {
                            Ok(_) => tracing::debug!("Updated worker {worker_id} job state"),
                            Err(e) => tracing::error!("Failed to update worker job state: {e}"),
                        }
                    }
                    Err(e) => tracing::error!(
                        "Failed to get job state from taskdb for worker {worker_id}: {e}"
                    ),
                }
            }
        });

        Ok(())
    }

    pub async fn get_workers_job_statuses(&self) -> Result<Vec<Worker>, anyhow::Error> {
        let workers = self.db.get_workers().await?;

        Ok(workers)
    }

    pub async fn create_stark_job(
        &self,
        reqs: ProofReq,
        api_key: String,
    ) -> Result<String, anyhow::Error> {
        let worker = self.db.select_worker().await?;

        let client = Client::from_parts(worker.rest_api, api_key, risc0_zkvm::VERSION)?;

        let session = client
            .create_session(
                reqs.img.clone(),
                reqs.input.clone(),
                reqs.assumptions,
                reqs.execute_only,
            )
            .await
            .context("Failed to submit job to worker")?;

        let job = StarkJobEntry {
            id: session.uuid.to_string(),
            image_id: reqs.img,
            input_id: reqs.input,
            exec_only: reqs.execute_only,
            worker_id: worker.id.clone(),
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
            worker.id
        );

        Ok(session.uuid.to_string())
    }

    pub async fn create_groth16_job(
        &self,
        reqs: SnarkReq,
        api_key: String,
    ) -> Result<String, anyhow::Error> {
        let worker = self.db.select_worker().await?;

        let client = Client::from_parts(worker.rest_api, api_key, risc0_zkvm::VERSION)?;

        let session = client
            .create_snark(reqs.session_id.clone())
            .await
            .context("Failed to submit job to worker")?;

        let job = SnarkJobEntry {
            id: session.uuid.to_string(),
            session_id: reqs.session_id.clone(),
            compression_type: CompressType::Groth16,
            worker_id: worker.id.clone(),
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
            worker.id
        );

        Ok(session.uuid)
    }

    pub async fn create_blake3_groth16_job(
        &self,
        reqs: SnarkReq,
        api_key: String,
    ) -> Result<String, anyhow::Error> {
        let worker = self.db.select_worker().await?;

        let client = Client::from_parts(worker.rest_api, api_key, risc0_zkvm::VERSION)?;

        let session = client
            .create_snark(reqs.session_id.clone())
            .await
            .context("Failed to submit job to worker")?;

        let job = SnarkJobEntry {
            id: session.uuid.to_string(),
            session_id: reqs.session_id.clone(),
            compression_type: CompressType::Blake3Groth16,
            worker_id: worker.id.clone(),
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
            "Allocated snark+blake3 job {} to worker {}",
            session.uuid,
            worker.id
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

        let worker = self
            .db
            .get_worker(&job.worker_id)
            .await
            .context("Failed to lookup worker in database")?;

        let client = Client::from_parts(worker.rest_api, api_key.to_string(), risc0_zkvm::VERSION)
            .context("Failed to create bonsai client")?;

        let session = SessionId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status")?;

        Ok(status)
    }

    pub async fn get_groth16_job_status(
        &self,
        api_key: &str,
        job_id: &str,
    ) -> Result<SnarkStatusRes, anyhow::Error> {
        let job = self.db.get_snark_job(job_id).await?;

        let worker = self
            .db
            .get_worker(&job.worker_id)
            .await
            .context("Failed to lookup worker in database")?;

        let client = Client::from_parts(worker.rest_api, api_key.to_string(), risc0_zkvm::VERSION)
            .context("Failed to create bonsai client")?;

        let session = SnarkId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status")?;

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

        wm.register_worker("test", "http://localhost:8080", "http://localhost:8081")
            .await?;

        let worker = db.get_worker("test").await?;
        assert_eq!(worker.rest_api, "http://localhost:8080");
        assert_eq!(worker.task_db, "http://localhost:8081");

        Ok(())
    }

    #[sqlx::test]
    async fn get_stark_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoDB::from(&pool).await?;
        let wm = WorkerManager::new(Arc::new(db.clone())).await?;

        let mock_server = MockServer::start();

        wm.register_worker("test", &mock_server.base_url(), "http://localhost:8081")
            .await?;

        let job_req = ProofReq {
            img: "".to_string(),
            input: "".to_string(),
            assumptions: vec![],
            execute_only: false,
            exec_cycle_limit: None,
        };

        let uuid = Uuid::new_v4().to_string();

        let create_res = mock_create_stark(&mock_server, &job_req, uuid.clone());

        wm.create_stark_job(job_req, uuid.clone()).await?;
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

        wm.register_worker("test", &mock_server.base_url(), "http://localhost:8081")
            .await?;

        let job_req = SnarkReq {
            session_id: "".to_string(),
        };

        let uuid = Uuid::new_v4().to_string();

        let create_res = mock_create_snark(&mock_server, uuid.clone());
        wm.create_groth16_job(job_req, uuid.clone()).await?;
        create_res.assert();

        let status = SnarkStatusRes {
            status: "RUNNING".to_string(),
            output: None,
            error_msg: None,
        };

        let status_res = mock_get_snark_status(&mock_server, uuid.clone(), &status);
        wm.get_groth16_job_status("", &uuid).await?;
        status_res.assert();

        Ok(())
    }
}
