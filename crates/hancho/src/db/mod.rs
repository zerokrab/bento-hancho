use crate::db::types::{ExecStats, JobEntry, JobParams};
use crate::worker_manager::worker::WorkerConfig;
use async_trait::async_trait;
use chrono::Utc;
use errors::DbError;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions, SqliteRow};
use std::str::FromStr;
use taskdb::JobState;

mod errors;
pub(crate) mod types;

#[derive(Clone)]
pub struct HanchoSQLiteDB {
    pool: SqlitePool,
}

#[async_trait]
pub trait HanchoDB {
    async fn new_job(&self, job: &JobEntry) -> Result<(), DbError>;

    async fn get_job(&self, job_id: &str) -> Result<JobEntry, DbError>;

    async fn get_worker_running_jobs(&self, worker_id: &str) -> Result<Vec<JobEntry>, DbError>;

    async fn update_job_status(&self, job_id: &str, state: JobState) -> Result<(), DbError>;

    async fn new_worker(&self, config: &WorkerConfig) -> Result<(), DbError>;

    async fn get_worker_config(&self, worker_id: &str) -> Result<WorkerConfig, DbError>;

    async fn get_all_worker_configs(&self) -> Result<Vec<WorkerConfig>, DbError>;

    async fn new_exec_stats(&self, stats: &ExecStats) -> Result<(), DbError>;

    async fn get_exec_stats(
        &self,
        image_id: &str,
        input_id: &str,
    ) -> Result<Option<ExecStats>, DbError>;

    // async fn new_retry_job(
    //     &self,
    //     job_id: &str,
    //     parent_id: &str,
    //     state: JobState,
    //     last_update: Option<String>,
    // ) -> Result<(), DbError>;
    //
    // async fn get_retry_jobs(&self, parent_id: String) -> Result<Vec<RetryJobEntry>, DbError>;
    //
    // async fn set_retry_job_state(&self, job_id: String, state: JobState) -> Result<(), DbError>;
}

impl HanchoSQLiteDB {
    pub async fn new(db_path: &str) -> Result<HanchoSQLiteDB, DbError> {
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
    pub async fn from(pool: &SqlitePool) -> Result<HanchoSQLiteDB, DbError> {
        Ok(HanchoSQLiteDB { pool: pool.clone() })
    }
}

#[async_trait]
impl HanchoDB for HanchoSQLiteDB {
    async fn new_job(&self, job: &JobEntry) -> Result<(), DbError> {
        let res = sqlx::query("SELECT * FROM jobs where id = $1")
            .bind(&job.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::DuplicateJobId(job.id.clone()));
        }

        let (job_type, job_params) = match &job.params {
            JobParams::Stark(params) => (
                "Stark",
                serde_json::to_string(&params).expect("Failed to serialize stark params"),
            ),
            JobParams::Snark(params) => (
                "Snark",
                serde_json::to_string(&params).expect("Failed to serialize snark params"),
            ),
        };

        sqlx::query("INSERT INTO jobs (id, worker_id, user_id, job_type, state, created_at, last_update, retries, params) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)")
            .bind(&job.id)
            .bind(&job.worker_id)
            .bind(&job.user_id)
            .bind(&job_type)
            .bind(&job.state)
            .bind(&job.created_at)
            .bind(&job.last_update)
            .bind(job.retries)
            .bind(&job_params)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn get_job(&self, job_id: &str) -> Result<JobEntry, DbError> {
        let row = sqlx::query("SELECT * FROM jobs WHERE id = $1")
            .bind(&job_id)
            .fetch_optional(&self.pool)
            .await?;

        let job = match row {
            Some(row) => JobEntry::from_row(&row),
            None => return Err(DbError::JobNotFound(job_id.to_string())),
        };

        Ok(job)
    }

    async fn get_worker_running_jobs(&self, worker_id: &str) -> Result<Vec<JobEntry>, DbError> {
        let res: Vec<SqliteRow> =
            sqlx::query("SELECT * FROM jobs WHERE worker_id = $1 AND state = 'running'")
                .bind(worker_id)
                .fetch_all(&self.pool)
                .await?;

        let jobs: Vec<JobEntry> = res
            .into_iter()
            .map(|row| JobEntry::from_row(&row))
            .collect();

        Ok(jobs)
    }

    async fn update_job_status(&self, job_id: &str, state: JobState) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        let row = sqlx::query("SELECT * FROM jobs WHERE id = $1")
            .bind(&job_id)
            .fetch_optional(&self.pool)
            .await?;

        let job = match row {
            Some(row) => JobEntry::from_row(&row),
            None => return Err(DbError::JobNotFound(job_id.to_string())),
        };

        if job.state != state {
            let timestamp = Utc::now();

            sqlx::query("UPDATE jobs SET state = $1, last_update = $2 WHERE id = $3")
                .bind(state)
                .bind(timestamp)
                .bind(&job.id)
                .execute(&mut *tx)
                .await?;

            tx.commit().await?;

            tracing::debug!(
                "Job {} state changed to {:?} (worker: {})",
                job.id,
                job.state,
                job.worker_id
            );
        }

        Ok(())
    }

    async fn new_worker(&self, config: &WorkerConfig) -> Result<(), DbError> {
        let res: Option<WorkerConfig> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(&config.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::WorkerAlreadyExists(config.id.to_string()));
        }

        sqlx::query(
            "INSERT INTO workers (id, api_url, taskdb_url, max_mhz) VALUES ($1, $2, $3, $4)",
        )
        .bind(&config.id)
        .bind(&config.api_url)
        .bind(&config.taskdb_url)
        .bind(&config.max_mhz)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_worker_config(&self, worker_id: &str) -> Result<WorkerConfig, DbError> {
        let res: Option<WorkerConfig> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(&worker_id)
            .fetch_optional(&self.pool)
            .await?;

        if let Some(worker) = res {
            Ok(worker)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    async fn get_all_worker_configs(&self) -> Result<Vec<WorkerConfig>, DbError> {
        let res: Vec<WorkerConfig> = sqlx::query_as("SELECT * FROM workers")
            .fetch_all(&self.pool)
            .await?;

        Ok(res)
    }

    async fn new_exec_stats(&self, stats: &ExecStats) -> Result<(), DbError> {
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
    ) -> Result<Option<ExecStats>, DbError> {
        let res = sqlx::query_as("SELECT * FROM exec_stats WHERE image_id = $1 AND input_id = $2")
            .bind(image_id)
            .bind(input_id)
            .fetch_optional(&self.pool)
            .await?;

        Ok(res)
    }

    // async fn new_retry_job(
    //     &self,
    //     job_id: String,
    //     parent_id: String,
    //     state: JobState,
    //     last_update: Option<String>,
    // ) -> Result<(), DbError> {
    //     sqlx::query(
    //         "INSERT INTO job_retries (id, parent_job, state, last_update) VALUES ($1, $2, $3, $4)",
    //     )
    //     .bind(job_id)
    //     .bind(parent_id)
    //     .bind(state)
    //     .bind(last_update)
    //     .execute(&self.pool)
    //     .await?;
    //
    //     Ok(())
    // }
    //
    // async fn get_retry_jobs(&self, parent_id: String) -> Result<Vec<RetryJobEntry>, DbError> {
    //     let res: Vec<RetryJobEntry> =
    //         sqlx::query_as("SELECT * FROM job_retries WHERE parent_job = $1")
    //             .bind(parent_id.clone())
    //             .fetch_all(&self.pool)
    //             .await?;
    //
    //     Ok(res)
    // }
    //
    // async fn set_retry_job_state(&self, job_id: String, state: JobState) -> Result<(), DbError> {
    //     let res = sqlx::query("UPDATE job_retries SET state = $1, last_update = $2 WHERE id = $2")
    //         .bind(state)
    //         .bind(job_id.clone())
    //         .bind(Utc::now())
    //         .execute(&self.pool)
    //         .await?;
    //
    //     if res.rows_affected() == 0 {
    //         return Err(DbError::JobNotFound(job_id));
    //     }
    //
    //     Ok(())
    // }
}

#[cfg(test)]
mod tests {
    use crate::db::types::{JobEntry, JobType};
    use crate::db::{HanchoDB, HanchoSQLiteDB};
    use crate::worker_manager::worker::WorkerConfig;
    use anyhow::Result;
    use sqlx::SqlitePool;
    use taskdb::JobState;

    fn create_worker_config(id: u32) -> WorkerConfig {
        WorkerConfig {
            id: format!("worker{id}"),
            api_url: format!("http://worker{id}"),
            taskdb_url: format!("postgresql://worker{id}"),
        }
    }

    #[sqlx::test]
    async fn insert_and_get_jobs(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);

        let worker2 = create_worker_config(2);

        db.new_worker(&worker1).await?;
        db.new_worker(&worker2).await?;

        let job1 = JobEntry {
            id: "job1".to_string(),
            job_type: JobType::Stark,
            worker_id: worker1.id.clone(),
            user_id: "".to_string(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
            image_id: None,
            input_id: None,
            exec_only: None,
            session_id: None,
        };

        db.new_job(&job1).await?;

        let res = db.get_job(&job1.id).await?;
        assert_eq!(res, job1);

        let job2 = JobEntry {
            id: "job2".to_string(),
            job_type: JobType::Stark,
            worker_id: "worker1".to_string(),
            user_id: "".to_string(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
            image_id: None,
            input_id: None,
            exec_only: None,
            session_id: None,
        };

        db.new_job(&job2).await?;

        let worker1_jobs = db.get_worker_running_jobs(&worker1.id).await?;
        assert_eq!(worker1_jobs.len(), 2);
        let worker2_jobs = db.get_worker_running_jobs(&worker2.id).await?;
        assert_eq!(worker2_jobs.len(), 0);

        Ok(())
    }

    #[sqlx::test]
    async fn update_job_status(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);

        db.new_worker(&worker1).await?;

        let job1 = JobEntry {
            id: "job1".to_string(),
            job_type: JobType::Stark,
            worker_id: worker1.id.clone(),
            user_id: "".to_string(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
            image_id: None,
            input_id: None,
            exec_only: None,
            session_id: None,
        };

        db.new_job(&job1).await?;

        let res = db.get_job(&job1.id).await?;
        assert_eq!(job1.state, res.state);

        db.update_job_status(&job1.id, JobState::Done).await?;

        let res = db.get_job(&job1.id).await?;
        assert_eq!(JobState::Done, res.state);

        Ok(())
    }
    #[sqlx::test]
    async fn insert_and_get_workers(pool: SqlitePool) -> Result<()> {
        let db = HanchoSQLiteDB::from(&pool).await?;

        let worker1 = create_worker_config(1);
        let worker2 = create_worker_config(2);

        db.new_worker(&worker1).await?;
        db.new_worker(&worker2).await?;

        let res = db.get_worker_config(worker1.id.as_str()).await?;
        assert_eq!(res, worker1);

        let workers = db.get_all_worker_configs().await?;
        assert_eq!(workers.len(), 2);

        Ok(())
    }
}
