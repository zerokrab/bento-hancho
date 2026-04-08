use crate::db::types::BentoJobState;
use crate::db::types::{
    BentoUuid, ExecStats, ProofRequest, ProofRequestId, ProofRequestStatus, WorkerId,
    WorkerJobEntry,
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

    pub async fn insert_proof_request(&self, request: &ProofRequest) -> Result<(), HanchoDbErr> {
        let job_params = serde_json::to_string(&request.params)
            .expect("Failed to serialize proof request params");
        let job_status = serde_json::to_string(&request.status)
            .expect("Failed to serialize proof request status");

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
                Err(HanchoDbErr::DuplicateProofRequestId(request.id.clone()))
            }
            Err(err) => Err(err.into()),
        }
    }

    pub async fn get_proof_request(
        &self,
        request_id: &ProofRequestId,
    ) -> Result<ProofRequest, HanchoDbErr> {
        let row = sqlx::query("SELECT * FROM requests WHERE id = $1")
            .bind(request_id)
            .fetch_optional(&self.pool)
            .await?;

        let request = match row {
            Some(row) => ProofRequest::from_row(&row),
            None => return Err(HanchoDbErr::ProofRequestNotFound(request_id.to_string())),
        };

        Ok(request)
    }

    pub async fn update_proof_request_state(
        &self,
        request_id: &ProofRequestId,
        state: BentoJobState,
    ) -> Result<(), HanchoDbErr> {
        let res = sqlx::query("UPDATE requests SET state = $1, last_updated = $2 WHERE id = $3")
            .bind(&state)
            .bind(Utc::now())
            .bind(request_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(HanchoDbErr::ProofRequestNotFound(request_id.to_string()));
        }

        Ok(())
    }

    pub async fn update_proof_request_state_and_status(
        &self,
        request_id: &ProofRequestId,
        status: &ProofRequestStatus,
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
            return Err(HanchoDbErr::ProofRequestNotFound(request_id.clone()));
        }

        Ok(())
    }

    pub async fn insert_worker_job(
        &self,
        worker_id: &WorkerId,
        job_id: &BentoUuid,
        request_id: &ProofRequestId,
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
        request_id: &ProofRequestId,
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
        BentoJobState, BentoUuid, ExecStats, ProofRequest, ProofRequestId, ProofRequestParams,
        ProofRequestStatus, ProofType,
    };
    use crate::mock_uuid;
    use crate::test_helpers::{init_logger, init_proof_request, init_worker_db, init_worker_job};
    use crate::worker::WorkerState;
    use anyhow::Result;
    use chrono::Utc;
    use sqlx::SqlitePool;
    use std::str::FromStr;
    use std::sync::Arc;
    use workflow_common::CompressType;

    fn create_proof_request(id: &str) -> ProofRequest {
        ProofRequest {
            id: id.to_string(),
            user_id: "".to_string(),
            state: BentoJobState::Running,
            created_at: Utc::now(),
            last_updated: None,
            retries: 0,
            proof_type: ProofType::Stark,
            params: ProofRequestParams::Stark {
                image_id: "".to_string(),
                input_id: "".to_string(),
                assumptions: Default::default(),
                exec_only: false,
                exec_cycle_limit: None,
            },
            status: ProofRequestStatus::Stark {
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

        db.remove_worker(&worker1_id).await?;
        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 1);

        Ok(())
    }

    #[sqlx::test]
    async fn get_proof_request_not_found(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let err = db
            .get_proof_request(&ProofRequestId::from("non-existent"))
            .await
            .unwrap_err();

        assert!(matches!(err, HanchoDbErr::ProofRequestNotFound(_)));

        Ok(())
    }

    #[sqlx::test]
    async fn insert_proof_request_duplicate(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let request = create_proof_request("request1");
        db.insert_proof_request(&request).await?;

        let err = db.insert_proof_request(&request).await.unwrap_err();
        assert!(matches!(err, HanchoDbErr::DuplicateProofRequestId(_)));

        Ok(())
    }

    #[sqlx::test]
    async fn get_proof_request_after_insert(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let request = create_proof_request("request1");
        db.insert_proof_request(&request).await?;

        let result = db.get_proof_request(&request.id).await?;
        assert_eq!(result.id, request.id);
        assert_eq!(result.state, BentoJobState::Running);

        Ok(())
    }

    #[sqlx::test]
    async fn update_proof_request_state(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let request = create_proof_request("request1");
        db.insert_proof_request(&request).await?;

        db.update_proof_request_state(&request.id, BentoJobState::Succeeded)
            .await?;

        let result = db.get_proof_request(&request.id).await?;
        assert_eq!(result.state, BentoJobState::Succeeded);

        Ok(())
    }

    #[sqlx::test]
    async fn update_proof_request_state_not_found(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let err = db
            .update_proof_request_state(
                &ProofRequestId::from("non-existent"),
                BentoJobState::Succeeded,
            )
            .await
            .unwrap_err();

        assert!(matches!(err, HanchoDbErr::ProofRequestNotFound(_)));

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_worker_job(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let (worker_id, _) = init_worker_db(1, &db).await?;
        let request = init_proof_request("request1", db.clone()).await?;

        init_worker_job(&worker_id, &request.id, &mock_uuid!(1), db.clone(), None).await?;

        let job = db.get_worker_job(&mock_uuid!(1)).await?;
        assert_eq!(job.request_id, request.id);
        assert_eq!(job.worker_id, worker_id);
        assert_eq!(job.state, BentoJobState::Running);

        Ok(())
    }

    #[sqlx::test]
    async fn count_running_worker_jobs(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let (worker_id, _) = init_worker_db(1, &db).await?;

        let request1 = init_proof_request("request1", db.clone()).await?;
        let request2 = init_proof_request("request2", db.clone()).await?;

        init_worker_job(&worker_id, &request1.id, &mock_uuid!(1), db.clone(), None).await?;
        init_worker_job(&worker_id, &request2.id, &mock_uuid!(2), db.clone(), None).await?;

        let count = db.count_running_worker_jobs(&worker_id).await?;
        assert_eq!(count, 2);

        db.update_worker_job_state(&mock_uuid!(1), BentoJobState::Succeeded)
            .await?;
        let count = db.count_running_worker_jobs(&worker_id).await?;
        assert_eq!(count, 1);

        Ok(())
    }

    #[sqlx::test]
    async fn get_exec_stats_returns_none_if_not_found(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let res = db.get_exec_stats("img", "input").await?;
        assert!(res.is_none());

        Ok(())
    }

    #[sqlx::test]
    async fn insert_and_get_exec_stats(pool: SqlitePool) -> Result<()> {
        init_logger();

        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let stats = ExecStats {
            image_id: "img".to_string(),
            input_id: "input".to_string(),
            cycle_count: 100,
            segments: 10,
            total_cycles: 1000,
        };

        db.insert_exec_stats(&stats).await?;

        let result = db.get_exec_stats("img", "input").await?;
        assert!(result.is_some());
        let result = result.unwrap();
        assert_eq!(result.cycle_count, 100);

        Ok(())
    }
}
