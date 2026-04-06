use crate::db::types::BentoJobState;
use crate::db::types::{
    BentoUuid, ExecStats, JobRequest, JobRequestId, JobStatus, WorkerId, WorkerJobEntry,
};
use crate::worker::{WorkerConfig, WorkerState};
use chrono::{DateTime, Utc};
use errors::HanchoDbErr;
use sqlx::Row;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqliteRow};
use std::str::FromStr;

pub mod errors;
pub mod types;

#[derive(Clone)]
pub struct HanchoSQLiteDB {
    pool: SqlitePool,
}

impl HanchoSQLiteDB {
    pub async fn new(db_path: &str) -> Result<Self, HanchoDbErr> {
        let opts = SqliteConnectOptions::from_str(db_path)?
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .create_if_missing(true)
            .busy_timeout(std::time::Duration::from_secs(5));

        let pool = SqlitePool::connect_with(opts).await?;

        sqlx::migrate!("./migrations").run(&pool).await?;

        Ok(Self { pool })
    }

    #[doc(hidden)]
    pub fn from(pool: &SqlitePool) -> Result<Self, HanchoDbErr> {
        Ok(Self { pool: pool.clone() })
    }

    pub async fn upsert_worker(
        &self,
        id: &WorkerId,
        config: &WorkerConfig,
    ) -> Result<(), HanchoDbErr> {
        sqlx::query(
            r"
                    INSERT INTO workers (id, state, api_url, taskdb_url, max_cycles)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT(id) DO UPDATE SET
                        state = excluded.state,
                        api_url = excluded.api_url,
                        taskdb_url = excluded.taskdb_url,
                        max_cycles = excluded.max_cycles;
                ",
        )
        .bind(id)
        .bind(&WorkerState::Online)
        .bind(&config.api_url)
        .bind(&config.taskdb_url)
        .bind(config.max_cycles)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_worker_state(&self, worker_id: &WorkerId) -> Result<WorkerState, HanchoDbErr> {
        let res: Option<SqliteRow> = sqlx::query("SELECT state FROM workers WHERE id = $1")
            .bind(worker_id)
            .fetch_optional(&self.pool)
            .await?;

        match res {
            Some(row) => Ok(row.get("state")),
            None => Err(HanchoDbErr::WorkerNotFound(worker_id.to_string())),
        }
    }

    pub async fn get_worker_state_counts(&self) -> Result<(i64, i64), HanchoDbErr> {
        let rows: Vec<SqliteRow> =
            sqlx::query("SELECT state, COUNT(*) as count FROM workers GROUP BY state")
                .fetch_all(&self.pool)
                .await?;

        let mut online = 0_i64;
        let mut offline = 0_i64;

        for row in rows {
            let state: WorkerState = row.get("state");
            let count: i64 = row.get("count");

            match state {
                WorkerState::Online => online = count,
                WorkerState::Offline => offline = count,
            }
        }

        Ok((online, offline))
    }

    pub async fn get_worker_job_state_counts(
        &self,
    ) -> Result<Vec<(WorkerId, BentoJobState, i64)>, HanchoDbErr> {
        let rows: Vec<SqliteRow> = sqlx::query(
            "SELECT worker_id, state, COUNT(*) as count FROM worker_jobs GROUP BY worker_id, state",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut counts = Vec::new();

        for row in rows {
            let worker_id: WorkerId = row.get("worker_id");
            let state: BentoJobState = row.get("state");
            let count: i64 = row.get("count");

            counts.push((worker_id, state, count));
        }

        Ok(counts)
    }

    pub async fn get_request_state_counts(&self) -> Result<Vec<(BentoJobState, i64)>, HanchoDbErr> {
        let rows: Vec<SqliteRow> =
            sqlx::query("SELECT state, COUNT(*) as count FROM requests GROUP BY state")
                .fetch_all(&self.pool)
                .await?;

        let mut counts = Vec::new();

        for row in rows {
            let state: BentoJobState = row.get("state");
            let count: i64 = row.get("count");

            counts.push((state, count));
        }

        Ok(counts)
    }

    pub async fn update_worker_state(
        &self,
        worker_id: &WorkerId,
        state: WorkerState,
    ) -> Result<(), HanchoDbErr> {
        let res = sqlx::query("UPDATE workers SET state = $1 WHERE id = $2")
            .bind(state)
            .bind(worker_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            Err(HanchoDbErr::WorkerNotFound(worker_id.to_string()))
        } else {
            Ok(())
        }
    }

    pub async fn get_worker_config(
        &self,
        worker_id: &WorkerId,
    ) -> Result<WorkerConfig, HanchoDbErr> {
        let res: Option<WorkerConfig> =
            sqlx::query_as("SELECT id, api_url, taskdb_url, max_cycles FROM workers WHERE id = $1")
                .bind(worker_id)
                .fetch_optional(&self.pool)
                .await?;

        if let Some(worker) = res {
            Ok(worker)
        } else {
            Err(HanchoDbErr::WorkerNotFound(worker_id.to_string()))
        }
    }

    pub async fn get_all_worker_configs(
        &self,
    ) -> Result<Vec<(WorkerId, WorkerConfig)>, HanchoDbErr> {
        let rows: Vec<SqliteRow> =
            sqlx::query("SELECT id, api_url, taskdb_url, max_cycles FROM workers")
                .fetch_all(&self.pool)
                .await?;

        let res: Vec<(WorkerId, WorkerConfig)> = rows
            .into_iter()
            .map(|row| {
                let id: WorkerId = row.try_get("id")?;
                let api_url: String = row.try_get("api_url")?;
                let taskdb_url: String = row.try_get("taskdb_url")?;
                let max_cycles: u32 = row.try_get("max_cycles")?;

                Ok((
                    id,
                    WorkerConfig {
                        api_url,
                        taskdb_url,
                        max_cycles,
                    },
                ))
            })
            .collect::<Result<_, HanchoDbErr>>()?;

        Ok(res)
    }

    pub async fn remove_worker(&self, worker_id: &WorkerId) -> Result<(), HanchoDbErr> {
        let res = sqlx::query("DELETE FROM workers WHERE id = $1")
            .bind(worker_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            Err(HanchoDbErr::WorkerNotFound(worker_id.to_string()))
        } else {
            Ok(())
        }
    }

    pub async fn insert_job_request(&self, request: &JobRequest) -> Result<(), HanchoDbErr> {
        let job_params =
            serde_json::to_string(&request.params).expect("Failed to serialize job params");
        let job_status =
            serde_json::to_string(&request.status).expect("Failed to serialize job status");

        let res = sqlx::query("INSERT INTO requests (id, user_id, state, created_at, last_updated, retries, proof_type, params, status) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)")
            .bind(&request.id)
            .bind(&request.user_id)
            .bind(request.state.to_string())
            .bind(request.created_at)
            .bind(request.last_updated)
            .bind(request.retries)
            .bind(request.proof_type.to_string())
            .bind(&job_params)
            .bind(&job_status)
            .execute(&self.pool)
            .await;

        match res {
            Ok(_) => Ok(()),
            Err(sqlx::Error::Database(db_err)) if db_err.is_unique_violation() => {
                Err(HanchoDbErr::DuplicateJobRequestId(request.id.clone()))
            }
            Err(err) => Err(err.into()),
        }
    }

    pub async fn get_job_request(&self, job_id: &JobRequestId) -> Result<JobRequest, HanchoDbErr> {
        let row = sqlx::query("SELECT * FROM requests WHERE id = $1")
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await?;

        let job = match row {
            Some(row) => JobRequest::from_row(&row),
            None => return Err(HanchoDbErr::JobRequestNotFound(job_id.to_string())),
        };

        Ok(job)
    }

    pub async fn update_job_request_state(
        &self,
        job_id: &JobRequestId,
        state: BentoJobState,
    ) -> Result<(), HanchoDbErr> {
        let res = sqlx::query("UPDATE requests SET state = $1, last_updated = $2 WHERE id = $3")
            .bind(&state)
            .bind(Utc::now())
            .bind(job_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(HanchoDbErr::JobRequestNotFound(job_id.to_string()));
        }

        Ok(())
    }

    pub async fn update_job_request_state_and_status(
        &self,
        request_id: &JobRequestId,
        status: &JobStatus,
    ) -> Result<(), HanchoDbErr> {
        let state = status.status();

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

    pub async fn insert_worker_job(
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
            state: BentoJobState::Running,
            created_at: Utc::now(),
            expected_by,
            last_updated: None,
        };

        sqlx::query("INSERT INTO worker_jobs (id, worker_id, request_id, state, created_at, expected_by, last_updated) VALUES ($1, $2, $3, $4, $5, $6, $7)")
            .bind(&job.id)
            .bind(&job.worker_id)
            .bind(&job.request_id)
            .bind(job.state.to_string())
            .bind(job.created_at)
            .bind(job.expected_by)
            .bind(&job.last_updated)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn get_worker_job(&self, job_id: &BentoUuid) -> Result<WorkerJobEntry, HanchoDbErr> {
        let job = sqlx::query_as("SELECT * FROM worker_jobs WHERE id = $1")
            .bind(job_id)
            .fetch_optional(&self.pool)
            .await?;

        match job {
            Some(job) => Ok(job),
            None => Err(HanchoDbErr::WorkerJobNotFound(job_id.clone())),
        }
    }

    pub async fn get_worker_jobs_by_request_id(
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

    pub async fn get_running_worker_jobs(
        &self,
        worker_id: &WorkerId,
    ) -> Result<Vec<WorkerJobEntry>, HanchoDbErr> {
        let jobs: Vec<WorkerJobEntry> =
            sqlx::query_as("SELECT * FROM worker_jobs WHERE state = $1 AND worker_id = $2")
                .bind(BentoJobState::Running)
                .bind(worker_id)
                .fetch_all(&self.pool)
                .await?;

        Ok(jobs)
    }

    pub async fn count_running_worker_jobs(
        &self,
        worker_id: &WorkerId,
    ) -> Result<u32, HanchoDbErr> {
        let count = sqlx::query_scalar(
            "SELECT COUNT(*) FROM worker_jobs WHERE state = $1 AND worker_id = $2",
        )
        .bind(BentoJobState::Running)
        .bind(worker_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(count)
    }

    pub async fn update_worker_job_state(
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

    pub async fn insert_exec_stats(&self, stats: &ExecStats) -> Result<(), HanchoDbErr> {
        sqlx::query("INSERT OR IGNORE INTO exec_stats (image_id, input_id, cycle_count, segments, total_cycles) VALUES ($1, $2, $3, $4, $5)")
            .bind(&stats.image_id)
            .bind(&stats.input_id)
            .bind(stats.cycle_count)
            .bind(stats.segments)
            .bind(stats.total_cycles)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn get_exec_stats(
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
    use super::errors::HanchoDbErr;
    use crate::db::HanchoSQLiteDB;
    use crate::db::types::{
        BentoJobState, BentoUuid, ExecStats, JobParams, JobRequest, JobRequestId, JobStatus,
        ProofType,
    };
    use crate::mock_uuid;
    use crate::test_helpers::{init_job_request, init_logger, init_worker_db, init_worker_job};
    use crate::worker::WorkerState;
    use anyhow::Result;
    use chrono::Utc;
    use sqlx::SqlitePool;
    use std::str::FromStr;
    use std::sync::Arc;
    use workflow_common::CompressType;

    fn create_job_request(id: &str) -> JobRequest {
        JobRequest {
            id: id.to_string(),
            user_id: "".to_string(),
            state: BentoJobState::Running,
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
                status: BentoJobState::Running,
                receipt_url: None,
                error_msg: None,
                state: None,
                elapsed_time: None,
                stats: None,
            },
        }
    }

    #[sqlx::test]
    async fn upsert_remove_workers(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let (worker1_id, worker1_cfg) = init_worker_db(1, &db).await?;
        let (worker2_id, _) = init_worker_db(2, &db).await?;

        let res = db.get_worker_config(&worker1_id).await?;
        assert_eq!(res, worker1_cfg);

        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 2);

        // Upsert worker that already exists, should update config
        db.upsert_worker(&worker2_id, &worker1_cfg).await?;
        let res = db.get_worker_config(&worker2_id).await?;
        assert_eq!(res, worker1_cfg);

        // Create a request + job
        let req_id = JobRequestId::from("request1");
        init_job_request(&req_id, db.clone()).await?;
        let job1_id = mock_uuid!(1);
        init_worker_job(&worker2_id, &req_id, &job1_id, db.clone(), None).await?;
        let jobs = db.get_worker_jobs_by_request_id(&req_id).await?;
        assert_eq!(jobs.len(), 1);

        // Remove worker, should remove associated jobs as well
        db.remove_worker(&worker2_id).await?;
        let res = db.get_all_worker_configs().await?;
        assert_eq!(res.len(), 1);
        let jobs = db.get_worker_jobs_by_request_id(&req_id).await?;
        assert_eq!(jobs.len(), 0);

        Ok(())
    }

    #[sqlx::test]
    async fn update_worker_state(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        let (worker1_id, _) = init_worker_db(1, &db).await?;

        let res = db.get_worker_state(&worker1_id).await?;
        assert_eq!(res, WorkerState::Online);

        db.update_worker_state(&worker1_id, WorkerState::Offline)
            .await?;

        let res = db.get_worker_state(&worker1_id).await?;
        assert_eq!(res, WorkerState::Offline);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_stark_job_request(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        let (_, _) = init_worker_db(1, &db).await?;
        let (_, _) = init_worker_db(2, &db).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(res, job1);
        assert_eq!(res.state, BentoJobState::Running);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_snark_job_request(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        let (_, _) = init_worker_db(1, &db).await?;

        let job = JobRequest {
            id: "snark_job1".to_string(),
            user_id: "".to_string(),
            state: BentoJobState::Running,
            created_at: Utc::now(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Snark,
            params: JobParams::Snark {
                session_id: "test-session".to_string(),
                compression: CompressType::Groth16,
            },
            status: JobStatus::Snark {
                status: BentoJobState::Running,
                output: None,
                error_msg: None,
            },
        };

        db.insert_job_request(&job).await?;

        let res = db.get_job_request(&job.id).await?;
        assert_eq!(res.proof_type, ProofType::Snark);
        assert_eq!(res.params, job.params);
        assert_eq!(res.status, job.status);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_job_request_rejects_duplicate_request_id(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        let request = create_job_request("duplicate-id");
        db.insert_job_request(&request).await?;

        let duplicate_err = db
            .insert_job_request(&request)
            .await
            .expect_err("duplicate request ids should be rejected");
        match duplicate_err {
            HanchoDbErr::DuplicateJobRequestId(id) => assert_eq!(id, request.id),
            other => panic!("expected DuplicateJobRequestId, got {other:?}"),
        }

        Ok(())
    }

    #[sqlx::test]
    async fn update_request_state(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        let (_, _) = init_worker_db(1, &db).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(job1.state, res.state);

        db.update_job_request_state(&job1.id, BentoJobState::Succeeded)
            .await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(BentoJobState::Succeeded, res.state);

        Ok(())
    }

    #[sqlx::test]
    async fn update_request_state_and_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        let (_, _) = init_worker_db(1, &db).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(job1.state, res.state);
        assert_eq!(job1.status, res.status);

        let new_status = JobStatus::Stark {
            status: BentoJobState::Failed,
            receipt_url: Some(String::from("receipt")),
            error_msg: Some(String::from("error")),
            state: None,
            elapsed_time: None,
            stats: None,
        };

        db.update_job_request_state_and_status(&job1.id, &new_status)
            .await?;

        let res = db.get_job_request(&job1.id).await?;
        assert_eq!(BentoJobState::Failed, res.state);
        assert_eq!(new_status, res.status);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_worker_jobs(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

        let (worker1_id, _) = init_worker_db(1, &db).await?;

        let request = create_job_request("job1");
        db.insert_job_request(&request).await?;

        let job_id1 = BentoUuid::from_str("00000000-0000-0000-0000-000000000001")?;
        let job_id2 = BentoUuid::from_str("00000000-0000-0000-0000-000000000002")?;

        db.insert_worker_job(&worker1_id, &job_id1, &request.id, None)
            .await?;

        db.insert_worker_job(&worker1_id, &job_id2, &request.id, None)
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

        let db = HanchoSQLiteDB::from(&pool)?;

        let (worker1_id, _) = init_worker_db(1, &db).await?;

        let job1 = create_job_request("job1");
        db.insert_job_request(&job1).await?;

        let worker_job_id1 = BentoUuid::from_str("00000000-0000-0000-0000-000000000001")?;
        let worker_job_id2 = BentoUuid::from_str("00000000-0000-0000-0000-000000000002")?;
        let worker_job_id3 = BentoUuid::from_str("00000000-0000-0000-0000-000000000003")?;

        db.insert_worker_job(&worker1_id, &worker_job_id1, &job1.id, None)
            .await?;
        db.insert_worker_job(&worker1_id, &worker_job_id2, &job1.id, None)
            .await?;
        db.insert_worker_job(&worker1_id, &worker_job_id3, &job1.id, None)
            .await?;

        let res = db.get_running_worker_jobs(&worker1_id).await?;
        assert_eq!(res.len(), 3);

        let count = db.count_running_worker_jobs(&worker1_id).await?;
        assert_eq!(count, 3);

        db.update_worker_job_state(&worker_job_id2, BentoJobState::Failed)
            .await?;

        let res = db.get_running_worker_jobs(&worker1_id).await?;
        assert_eq!(res.len(), 2);

        let count = db.count_running_worker_jobs(&worker1_id).await?;
        assert_eq!(count, 2);

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_exec_stats(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;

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

        // Should be able to insert same stats without error
        let stats = ExecStats {
            image_id: image_id.to_string(),
            input_id: input_id.to_string(),
            cycle_count: 1000,
            segments: 5,
            total_cycles: 1100,
        };

        db.insert_exec_stats(&stats).await?;

        Ok(())
    }
}

#[cfg(test)]
mod not_found_tests {
    use crate::db::HanchoSQLiteDB;
    use crate::db::errors::HanchoDbErr;
    use crate::db::types::{BentoJobState, BentoUuid, JobStatus};
    use crate::worker::WorkerState;
    use anyhow::Result;
    use sqlx::SqlitePool;

    #[sqlx::test]
    async fn get_worker_state_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let id = "nonexistent".to_string();
        let err = db.get_worker_state(&id).await.unwrap_err();
        assert!(matches!(err, HanchoDbErr::WorkerNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn update_worker_state_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let id = "ghost".to_string();
        let err = db
            .update_worker_state(&id, WorkerState::Offline)
            .await
            .unwrap_err();
        assert!(matches!(err, HanchoDbErr::WorkerNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn get_worker_config_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let id = "no_such".to_string();
        let err = db.get_worker_config(&id).await.unwrap_err();
        assert!(matches!(err, HanchoDbErr::WorkerNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn remove_worker_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let id = "phantom".to_string();
        let err = db.remove_worker(&id).await.unwrap_err();
        assert!(matches!(err, HanchoDbErr::WorkerNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn get_job_request_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let id = "missing_id".to_string();
        let err = db.get_job_request(&id).await.unwrap_err();
        assert!(matches!(err, HanchoDbErr::JobRequestNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn update_job_request_state_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let id = "ghost_id".to_string();
        let err = db
            .update_job_request_state(&id, BentoJobState::Succeeded)
            .await
            .unwrap_err();
        assert!(matches!(err, HanchoDbErr::JobRequestNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn update_job_request_state_and_status_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let id = "ghost_id".to_string();
        let status = JobStatus::Stark {
            status: BentoJobState::Running,
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        };
        let err = db
            .update_job_request_state_and_status(&id, &status)
            .await
            .unwrap_err();
        assert!(matches!(err, HanchoDbErr::JobRequestNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn get_worker_job_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let missing = BentoUuid::from("00000000-0000-0000-0000-00000000dead");
        let err = db.get_worker_job(&missing).await.unwrap_err();
        assert!(matches!(err, HanchoDbErr::WorkerJobNotFound(_)));
        Ok(())
    }

    #[sqlx::test]
    async fn update_worker_job_state_not_found(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool)?;
        let missing = BentoUuid::from("00000000-0000-0000-0000-00000000dead");
        let err = db
            .update_worker_job_state(&missing, BentoJobState::Failed)
            .await
            .unwrap_err();
        assert!(matches!(err, HanchoDbErr::WorkerJobNotFound(_)));
        Ok(())
    }
}
