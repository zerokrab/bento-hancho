use crate::db::types::BentoJobState;
pub use crate::db::types::{
    BentoUuid, ExecStats, JobParams, JobRequest, JobRequestId, JobStatus, WorkerId, WorkerJobEntry,
};
use crate::worker_registry::worker::WorkerConfig;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use errors::HanchoDbErr;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use std::str::FromStr;

pub(crate) mod errors;
pub(crate) mod types;

#[derive(Clone)]
pub struct HanchoSQLiteDB {
    pool: SqlitePool,
}

#[async_trait]
pub trait HanchoDB: Send + Sync + 'static {
    async fn insert_worker(&self, config: &WorkerConfig) -> Result<(), HanchoDbErr>;

    async fn remove_worker(&self, worker_id: &WorkerId) -> Result<(), HanchoDbErr>;

    async fn get_worker_config(&self, worker_id: &WorkerId) -> Result<WorkerConfig, HanchoDbErr>;

    async fn get_all_worker_configs(&self) -> Result<Vec<WorkerConfig>, HanchoDbErr>;

    async fn insert_job_request(&self, job: &JobRequest) -> Result<(), HanchoDbErr>;

    async fn get_job_request(&self, job_id: &JobRequestId) -> Result<JobRequest, HanchoDbErr>;

    async fn update_job_request_state(
        &self,
        job_id: &JobRequestId,
        state: BentoJobState,
    ) -> Result<(), HanchoDbErr>;

    async fn update_job_request_state_and_status(
        &self,
        job_id: &JobRequestId,
        status: &JobStatus,
    ) -> Result<(), HanchoDbErr>;

    async fn insert_worker_job(
        &self,
        worker_id: &WorkerId,
        job_id: &BentoUuid,
        request_id: &JobRequestId,
        expected_by: Option<DateTime<Utc>>,
    ) -> Result<(), HanchoDbErr>;

    async fn get_worker_job(&self, job_id: &BentoUuid) -> Result<WorkerJobEntry, HanchoDbErr>;

    async fn get_worker_jobs_by_request_id(
        &self,
        request_id: &JobRequestId,
    ) -> Result<Vec<WorkerJobEntry>, HanchoDbErr>;

    async fn get_running_worker_jobs(
        &self,
        worker_id: &WorkerId,
    ) -> Result<Vec<WorkerJobEntry>, HanchoDbErr>;

    async fn count_running_worker_jobs(&self, worker_id: &WorkerId) -> Result<u32, HanchoDbErr>;

    async fn update_worker_job_state(
        &self,
        job_id: &BentoUuid,
        state: BentoJobState,
    ) -> Result<(), HanchoDbErr>;

    async fn insert_exec_stats(&self, stats: &ExecStats) -> Result<(), HanchoDbErr>;

    async fn get_exec_stats(
        &self,
        image_id: &str,
        input_id: &str,
    ) -> Result<Option<ExecStats>, HanchoDbErr>;
}

impl HanchoSQLiteDB {
    pub async fn new(db_path: &str) -> Result<HanchoSQLiteDB, HanchoDbErr> {
        let opts = SqliteConnectOptions::from_str(db_path)?
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .create_if_missing(true)
            .busy_timeout(std::time::Duration::from_secs(5));

        let pool = SqlitePoolOptions::new()
            // set timeouts to None for sqlite in-memory:
            // https://github.com/launchbadge/sqlx/issues/1647
            .max_lifetime(None)
            .idle_timeout(None)
            .min_connections(1)
            // Limit the DB to a single connection to prevent database-locked
            // this does effectively make the DB single threaded but it should be
            // a non-issue with the low DB contention
            .max_connections(1);

        let pool = pool.connect_with(opts).await?;

        sqlx::migrate!("./migrations").run(&pool).await?;

        Ok(HanchoSQLiteDB { pool })
    }

    #[cfg(test)]
    pub async fn from(pool: &SqlitePool) -> Result<HanchoSQLiteDB, HanchoDbErr> {
        Ok(HanchoSQLiteDB { pool: pool.clone() })
    }
}

#[async_trait]
impl HanchoDB for HanchoSQLiteDB {
    async fn insert_worker(&self, config: &WorkerConfig) -> Result<(), HanchoDbErr> {
        let res: Option<WorkerConfig> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(&config.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(HanchoDbErr::WorkerAlreadyExists(config.id.to_string()));
        }

        sqlx::query(
            "INSERT INTO workers (id, api_url, taskdb_url, max_cycles) VALUES ($1, $2, $3, $4)",
        )
        .bind(&config.id)
        .bind(&config.api_url)
        .bind(&config.taskdb_url)
        .bind(&config.max_cycles)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn remove_worker(&self, worker_id: &WorkerId) -> Result<(), HanchoDbErr> {
        let res = sqlx::query("DELETE FROM workers WHERE id = $1")
            .bind(&worker_id)
            .execute(&self.pool)
            .await;

        match res {
            Ok(_) => Ok(()),
            Err(e) => Err(HanchoDbErr::SqlErr(e)),
        }
    }

    async fn get_worker_config(&self, worker_id: &WorkerId) -> Result<WorkerConfig, HanchoDbErr> {
        let res: Option<WorkerConfig> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(&worker_id)
            .fetch_optional(&self.pool)
            .await?;

        if let Some(worker) = res {
            Ok(worker)
        } else {
            Err(HanchoDbErr::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    async fn get_all_worker_configs(&self) -> Result<Vec<WorkerConfig>, HanchoDbErr> {
        let res: Vec<WorkerConfig> = sqlx::query_as("SELECT * FROM workers")
            .fetch_all(&self.pool)
            .await?;

        Ok(res)
    }

    async fn insert_job_request(&self, request: &JobRequest) -> Result<(), HanchoDbErr> {
        let job_params =
            serde_json::to_string(&request.params).expect("Failed to serialize job params");
        let job_status =
            serde_json::to_string(&request.status).expect("Failed to serialize job status");

        sqlx::query("INSERT INTO requests (id, user_id, state, created_at, last_updated, retries, proof_type, params, status) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)")
            .bind(&request.id)
            .bind(&request.user_id)
            .bind(&request.state.to_string())
            .bind(&request.created_at)
            .bind(&request.last_updated)
            .bind(request.retries)
            .bind(&request.proof_type.to_string())
            .bind(&job_params)
            .bind(&job_status)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn get_job_request(&self, job_id: &JobRequestId) -> Result<JobRequest, HanchoDbErr> {
        let row = sqlx::query("SELECT * FROM requests WHERE id = $1")
            .bind(&job_id)
            .fetch_optional(&self.pool)
            .await?;

        let job = match row {
            Some(row) => JobRequest::from_row(&row),
            None => return Err(HanchoDbErr::JobRequestNotFound(job_id.to_string())),
        };

        Ok(job)
    }

    async fn update_job_request_state(
        &self,
        job_id: &JobRequestId,
        state: BentoJobState,
    ) -> Result<(), HanchoDbErr> {
        let res = sqlx::query("UPDATE requests SET state = $1, last_updated = $2 WHERE id = $3")
            .bind(&state)
            .bind(Utc::now())
            .bind(&job_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(HanchoDbErr::JobRequestNotFound(job_id.to_string()));
        }

        Ok(())
    }

    async fn update_job_request_state_and_status(
        &self,
        request_id: &JobRequestId,
        status: &JobStatus,
    ) -> Result<(), HanchoDbErr> {
        let state = match status {
            // Yes, status == state, blame bento
            JobStatus::Stark { status, .. } => status,
            JobStatus::Snark { status, .. } => status,
        };

        let status = serde_json::to_string(&status).or(Err(HanchoDbErr::UnexpectedError(
            "Json encoding failed".into(),
        )))?;

        let res = sqlx::query(
            "UPDATE requests SET status = $1, state= $2, last_updated = $3 WHERE id = $4",
        )
        .bind(&status)
        .bind(state)
        .bind(Utc::now())
        .bind(request_id)
        .execute(&self.pool)
        .await?;

        if res.rows_affected() == 0 {
            return Err(HanchoDbErr::JobRequestNotFound(request_id.clone()));
        }

        Ok(())
    }

    async fn insert_worker_job(
        &self,
        worker_id: &WorkerId,
        job_id: &BentoUuid,
        request_id: &JobRequestId,
        expected_by: Option<DateTime<Utc>>,
    ) -> Result<(), HanchoDbErr> {
        let job = WorkerJobEntry {
            id: job_id.clone(),
            worker_id: worker_id.clone(),
            request_id: request_id.clone(),
            state: BentoJobState::RUNNING,
            created_at: Utc::now(),
            expected_by,
            last_updated: None,
        };

        sqlx::query("INSERT INTO worker_jobs (id, worker_id, request_id, state, created_at, expected_by, last_updated) VALUES ($1, $2, $3, $4, $5, $6, $7)")
            .bind(&job.id)
            .bind(&job.worker_id)
            .bind(&job.request_id)
            .bind(&job.state.to_string())
            .bind(&job.created_at)
            .bind(&job.expected_by)
            .bind(&job.last_updated)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn get_worker_job(&self, job_id: &BentoUuid) -> Result<WorkerJobEntry, HanchoDbErr> {
        let job = sqlx::query_as("SELECT * FROM worker_jobs WHERE id = $1")
            .bind(&job_id)
            .fetch_optional(&self.pool)
            .await?;

        match job {
            Some(job) => Ok(job),
            None => Err(HanchoDbErr::WorkerJobNotFound(job_id.clone())),
        }
    }

    async fn get_worker_jobs_by_request_id(
        &self,
        request_id: &JobRequestId,
    ) -> Result<Vec<WorkerJobEntry>, HanchoDbErr> {
        let res: Vec<WorkerJobEntry> =
            sqlx::query_as("SELECT * FROM worker_jobs WHERE request_id = $1")
                .bind(request_id)
                .fetch_all(&self.pool)
                .await?;

        Ok(res)
    }

    async fn get_running_worker_jobs(
        &self,
        worker_id: &WorkerId,
    ) -> Result<Vec<WorkerJobEntry>, HanchoDbErr> {
        let jobs: Vec<WorkerJobEntry> =
            sqlx::query_as("SELECT * FROM worker_jobs WHERE state = $1 AND worker_id = $2")
                .bind(BentoJobState::RUNNING)
                .bind(worker_id)
                .fetch_all(&self.pool)
                .await?;

        Ok(jobs)
    }

    async fn count_running_worker_jobs(&self, worker_id: &WorkerId) -> Result<u32, HanchoDbErr> {
        let count = sqlx::query_scalar(
            "SELECT COUNT(*) FROM worker_jobs WHERE state = $1 AND worker_id = $2",
        )
        .bind(BentoJobState::RUNNING)
        .bind(worker_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(count)
    }

    async fn update_worker_job_state(
        &self,
        job_id: &BentoUuid,
        state: BentoJobState,
    ) -> Result<(), HanchoDbErr> {
        let res = sqlx::query("UPDATE worker_jobs SET state = $1, last_updated = $2 WHERE id = $3")
            .bind(state)
            .bind(Utc::now())
            .bind(job_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(HanchoDbErr::WorkerJobNotFound(job_id.clone()));
        }

        Ok(())
    }

    async fn insert_exec_stats(&self, stats: &ExecStats) -> Result<(), HanchoDbErr> {
        sqlx::query("INSERT INTO exec_stats (image_id, input_id, cycle_count, segments, total_cycles) VALUES ($1, $2, $3, $4, $5)")
            .bind(&stats.image_id)
            .bind(&stats.input_id)
            .bind(&stats.cycle_count)
            .bind(&stats.segments)
            .bind(&stats.total_cycles)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn get_exec_stats(
        &self,
        image_id: &str,
        input_id: &str,
    ) -> Result<Option<ExecStats>, HanchoDbErr> {
        let res = sqlx::query_as("SELECT * FROM exec_stats WHERE image_id = $1 AND input_id = $2")
            .bind(image_id)
            .bind(input_id)
            .fetch_optional(&self.pool)
            .await?;

        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    use crate::db::types::{
        BentoJobState, BentoUuid, ExecStats, JobParams, JobRequest, JobStatus, ProofType,
    };
    use crate::db::{HanchoDB, HanchoSQLiteDB};
    use crate::test_helpers::init_logger;
    use crate::worker_registry::worker::WorkerConfig;
    use anyhow::Result;
    use chrono::Utc;
    use sqlx::SqlitePool;
    use std::str::FromStr;

    fn create_worker_config(id: u32) -> WorkerConfig {
        WorkerConfig {
            id: format!("worker{id}"),
            api_url: format!("http://worker{id}"),
            taskdb_url: format!("postgresql://worker{id}"),
            max_cycles: 1000,
        }
    }

    fn create_job_request(id: &str) -> JobRequest {
        JobRequest {
            id: id.to_string(),
            user_id: "".to_string(),
            state: BentoJobState::RUNNING,
            created_at: Utc::now(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: JobParams::Stark {
                image_id: "".to_string(),
                input_id: "".to_string(),
                assumptions: Default::default(),
                exec_only: false,
                exec_cycle_limit: None,
            },
            status: JobStatus::Stark {
                status: BentoJobState::RUNNING,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        }
    }

    #[sqlx::test]
    async fn insert_get_remove_workers(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);
        let worker2 = create_worker_config(2);

        db.insert_worker(&worker1).await?;
        db.insert_worker(&worker2).await?;

        let res = db.get_worker_config(&worker1.id).await?;
        assert_eq!(res, worker1);

        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 2);

        db.remove_worker(&worker1.id).await?;

        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_job_request(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);
        let worker2 = create_worker_config(2);
        db.insert_worker(&worker1).await?;
        db.insert_worker(&worker2).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(res, job1);
        assert_eq!(res.state, BentoJobState::RUNNING);

        Ok(())
    }

    #[sqlx::test]
    async fn update_request_state(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);
        db.insert_worker(&worker1).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(job1.state, res.state);

        db.update_job_request_state(&job1.id, BentoJobState::SUCCEEDED)
            .await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(BentoJobState::SUCCEEDED, res.state);

        Ok(())
    }

    #[sqlx::test]
    async fn update_request_state_and_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);
        db.insert_worker(&worker1).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(job1.state, res.state);
        assert_eq!(job1.status, res.status);

        let new_status = JobStatus::Stark {
            status: BentoJobState::FAILED,
            receipt_url: Some(String::from("receipt")),
            error_msg: Some(String::from("error")),
            state: None,
            elapsed_time: None,
            stats: None,
        };

        db.update_job_request_state_and_status(&job1.id, &new_status)
            .await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(BentoJobState::FAILED, res.state);
        assert_eq!(new_status, res.status);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_worker_jobs(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);
        db.insert_worker(&worker1).await?;

        let request = create_job_request("job1");
        db.insert_job_request(&request).await?;

        let job_id1 = BentoUuid::from_str("00000000-0000-0000-0000-000000000001")?;
        let job_id2 = BentoUuid::from_str("00000000-0000-0000-0000-000000000002")?;

        db.insert_worker_job(&worker1.id, &job_id1, &request.id, None)
            .await?;

        db.insert_worker_job(&worker1.id, &job_id2, &request.id, None)
            .await?;

        let worker_job = db.get_worker_job(&job_id1).await?;
        assert_eq!(worker_job.id, job_id1);
        assert_eq!(worker_job.request_id, request.id);

        let jobs = db.get_worker_jobs_by_request_id(&request.id).await?;
        assert_eq!(jobs.len(), 2);

        Ok(())
    }

    #[sqlx::test]
    async fn update_and_get_running_worker_jobs(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);
        db.insert_worker(&worker1).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let worker_job_id1 = BentoUuid::from_str("00000000-0000-0000-0000-000000000001")?;
        let worker_job_id2 = BentoUuid::from_str("00000000-0000-0000-0000-000000000002")?;
        let worker_job_id3 = BentoUuid::from_str("00000000-0000-0000-0000-000000000003")?;

        db.insert_worker_job(&worker1.id, &worker_job_id1, &job1.id, None)
            .await?;
        db.insert_worker_job(&worker1.id, &worker_job_id2, &job1.id, None)
            .await?;
        db.insert_worker_job(&worker1.id, &worker_job_id3, &job1.id, None)
            .await?;

        let res = db.get_running_worker_jobs(&worker1.id).await?;
        assert_eq!(res.len(), 3);

        let count = db.count_running_worker_jobs(&worker1.id).await?;
        assert_eq!(count, 3);

        db.update_worker_job_state(&worker_job_id2, BentoJobState::FAILED)
            .await?;

        let res = db.get_running_worker_jobs(&worker1.id).await?;
        assert_eq!(res.len(), 2);

        let count = db.count_running_worker_jobs(&worker1.id).await?;
        assert_eq!(count, 2);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_exec_stats(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let image_id = "image";
        let input_id = "input";

        let stats = ExecStats {
            image_id: image_id.to_string(),
            input_id: input_id.to_string(),
            cycle_count: 1000,
            segments: 5,
            total_cycles: 1100,
        };

        db.insert_exec_stats(&stats).await?;

        let res = db.get_exec_stats(image_id, input_id).await?;

        assert_eq!(res, Some(stats));

        Ok(())
    }
}
