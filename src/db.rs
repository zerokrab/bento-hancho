use anyhow::Result;
use sqlx::Row;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use sqlx::types::chrono::Utc;
use std::path::PathBuf;
use std::str::FromStr;
use taskdb::JobState;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum DbError {
    #[error("SQL Migration error")]
    MigrateErr(#[from] sqlx::migrate::MigrateError),

    #[error("SQL error {0}")]
    SqlErr(sqlx::Error),

    #[error("SQL Database locked {0}")]
    SqlDatabaseLocked(anyhow::Error),

    #[error("SQL Unique violation {0}")]
    SqlUniqueViolation(sqlx::Error),

    #[error("SQL Pool timed out {0}")]
    SqlPoolTimedOut(sqlx::Error),

    #[error("No available slots to assign worker")]
    NoAvailableSlots,

    #[error("Job {0} not found")]
    JobNotFound(String),

    #[error("Duplicate job id {0}")]
    DuplicateJobId(String),
}

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct JobEntry {
    pub id: String,
    pub image_id: String,
    pub input_id: String,
    pub exec_only: bool,
    pub worker_id: String,
    pub state: JobState,
    pub last_update: Option<String>,
    pub retries: u32,
}

impl From<sqlx::Error> for DbError {
    fn from(e: sqlx::Error) -> Self {
        if let sqlx::Error::Database(ref db_err) = e {
            let msg = db_err.message().to_string();
            if msg.contains("database is locked") {
                return DbError::SqlDatabaseLocked(anyhow::anyhow!(msg));
            }
            if db_err.is_unique_violation() {
                return DbError::SqlUniqueViolation(e);
            }
        }
        match e {
            sqlx::Error::PoolTimedOut => DbError::SqlPoolTimedOut(e),
            _ => DbError::SqlErr(e),
        }
    }
}

#[derive(Clone)]
pub struct SQLiteDB {
    pool: SqlitePool,
}

#[derive(sqlx::FromRow, Debug)]
pub struct Worker {
    pub id: String,
    pub rest_api: String,
    pub task_db: String,
}
#[derive(sqlx::FromRow, Debug)]
pub struct Slot {
    pub id: u32,
    pub worker_id: Option<String>,
}

#[derive(sqlx::FromRow, Debug)]
pub struct ExecStats {
    pub image_id: String,
    pub input_id: String,
    pub cycle_count: i32,
    pub segments: i32,
    pub total_cycles: i32,
}

#[derive(sqlx::FromRow, Debug)]
pub struct RetryJobEntry {
    pub id: String,
    pub parent_job: String,
    pub state: JobState,
    pub last_update: Option<String>,
}

impl SQLiteDB {
    pub async fn new(db_path: PathBuf) -> Result<SQLiteDB, DbError> {
        let opts = SqliteConnectOptions::from_str(&db_path.to_string_lossy())?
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

        Ok(SQLiteDB { pool })
    }

    pub async fn from(pool: &SqlitePool) -> Result<SQLiteDB, DbError> {
        Ok(SQLiteDB { pool: pool.clone() })
    }

    pub async fn new_worker(
        &self,
        worker_id: String,
        rest_api: String,
        task_db: String,
    ) -> Result<(), DbError> {
        sqlx::query("INSERT INTO workers (id, rest_api, task_db) VALUES ($1, $2, $3)")
            .bind(worker_id)
            .bind(rest_api)
            .bind(task_db)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn get_worker(&self, worker_id: String) -> Result<Worker, DbError> {
        let res: Option<Worker> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(worker_id.clone())
            .fetch_optional(&self.pool)
            .await?;

        if let Some(worker) = res {
            Ok(worker)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    pub async fn init_slots(&self, num_slots: u32) -> Result<(), DbError> {
        for slot_id in 0..num_slots {
            let slot: Option<Slot> = sqlx::query_as("SELECT * FROM SLOTS WHERE id = $1")
                .bind(slot_id)
                .fetch_optional(&self.pool)
                .await?;

            // Create slot if it doesn't exist, otherwise do nothing
            if slot.is_none() {
                sqlx::query("INSERT INTO SLOTS (id) VALUES ($1)")
                    .bind(slot_id)
                    .execute(&self.pool)
                    .await?;
            }
        }

        Ok(())
    }

    pub async fn get_slots(&self) -> Result<Vec<Slot>, DbError> {
        let res: Vec<Slot> = sqlx::query_as("SELECT * FROM SLOTS")
            .fetch_all(&self.pool)
            .await?;

        Ok(res)
    }

    pub async fn assign_slot(&self, worker_id: String) -> Result<u32, DbError> {
        let res = sqlx::query(
            r#"
                UPDATE SLOTS
                SET worker_id = $1
                WHERE id = (
                    SELECT id FROM SLOTS WHERE worker_id IS NULL LIMIT 1
                )
                RETURNING id
                "#,
        )
        .bind(worker_id)
        .fetch_optional(&self.pool)
        .await?;

        if res.is_none() {
            Err(DbError::NoAvailableSlots)
        } else {
            Ok(res.unwrap().get("id"))
        }
    }

    async fn new_job(&self, job: &JobEntry) -> Result<(), DbError> {
        let res = sqlx::query("SELECT * FROM jobs WHERE id = $1")
            .bind(&job.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::DuplicateJobId(job.id.clone()));
        }

        sqlx::query("INSERT INTO jobs (id, image_id, input_id, exec_only, worker_id, state, last_update, retries) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
            .bind(&job.id)
            .bind(&job.image_id)
            .bind(&job.input_id)
            .bind(job.exec_only)
            .bind(&job.worker_id)
            .bind(&job.state)
            .bind(&job.last_update)
            .bind(job.retries)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn get_job(&self, job_id: String) -> Result<JobEntry, DbError> {
        let res: Option<JobEntry> = sqlx::query_as("SELECT * FROM jobs WHERE id = $1")
            .bind(job_id.clone())
            .fetch_optional(&self.pool)
            .await?;

        if let Some(job) = res {
            Ok(job)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    async fn set_job_state(&self, job_id: String, state: JobState) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE jobs SET state = $1 WHERE id = $2")
            .bind(state)
            .bind(job_id.clone())
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::JobNotFound(job_id));
        }

        Ok(())
    }

    async fn new_exec_stats(
        &self,
        image_id: String,
        input_id: String,
        cycle_count: i32,
        segments: i32,
        total_cycles: i32,
    ) -> Result<(), DbError> {
        sqlx::query("INSERT INTO exec_stats (image_id, input_id, cycle_count, segments, total_cycles) VALUES ($1, $2, $3, $4, $5)")
            .bind(image_id)
            .bind(input_id)
            .bind(cycle_count)
            .bind(segments)
            .bind(total_cycles)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    async fn get_preflight_cycle_count(
        &self,
        image_id: String,
        input_id: String,
    ) -> Result<i32, DbError> {
        let res: Option<ExecStats> = sqlx::query_as(
            "SELECT * FROM exec_stats WHERE image_id = $1 AND input_id = $2",
        )
        .bind(image_id.clone())
        .bind(input_id.clone())
        .fetch_optional(&self.pool)
        .await?;

        if let Some(stats) = res {
            Ok(stats.cycle_count)
        } else {
            Err(DbError::JobNotFound(format!(
                "Image: {image_id}, Input: {input_id}"
            )))
        }
    }

    async fn new_retry_job(
        &self,
        job_id: String,
        parent_id: String,
        state: JobState,
        last_update: Option<String>,
    ) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO job_retries (id, parent_job, state, last_update) VALUES ($1, $2, $3, $4)",
        )
        .bind(job_id)
        .bind(parent_id)
        .bind(state)
        .bind(last_update)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    async fn get_retry_jobs(&self, parent_id: String) -> Result<Vec<RetryJobEntry>, DbError> {
        let res: Vec<RetryJobEntry> =
            sqlx::query_as("SELECT * FROM job_retries WHERE parent_job = $1")
                .bind(parent_id.clone())
                .fetch_all(&self.pool)
                .await?;

        Ok(res)
    }

    async fn set_retry_job_state(&self, job_id: String, state: JobState) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE job_retries SET state = $1, last_update = $2 WHERE id = $2")
            .bind(state)
            .bind(job_id.clone())
            .bind(Utc::now())
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::JobNotFound(job_id));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test]
    async fn create_worker(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();
        let worker_id = String::from("test");
        db.new_worker(
            worker_id.clone(),
            String::from("http://localhost:8080"),
            String::from("http://localhost:8081"),
        )
        .await
        .unwrap();

        let worker = db.get_worker(worker_id.clone()).await.unwrap();
        assert_eq!(worker.id, worker_id);
    }

    #[sqlx::test]
    async fn init_slots(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();
        db.init_slots(4).await.unwrap();

        let slots = db.get_slots().await.unwrap();
        assert_eq!(slots.len(), 4);

        let mut exp_id = 0;
        for slot in slots {
            assert_eq!(slot.worker_id, None);
            assert_eq!(slot.id, exp_id);
            exp_id += 1;
        }
    }

    #[sqlx::test]
    async fn assign_slot(pool: SqlitePool) {
        let worker_id = String::from("test");

        let db = SQLiteDB::from(&pool).await.unwrap();
        db.init_slots(1).await.unwrap();
        db.assign_slot(worker_id.clone()).await.unwrap();

        let slots = db.get_slots().await.unwrap();
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0].worker_id, Some(worker_id));
    }

    #[sqlx::test]
    async fn reinit_slots(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();
        // First init (empty)
        db.init_slots(4).await.unwrap();

        let slots = db.get_slots().await.unwrap();
        assert_eq!(slots.len(), 4);

        // Assign slot to worker
        let worker_id = String::from("test");
        let slot_id = db.assign_slot(worker_id.clone()).await.unwrap();

        let slots = db.get_slots().await.unwrap();
        let slot = slots.get(slot_id as usize).unwrap();
        assert_eq!(slot.id, slot_id);

        // Re-init and validate
        db.init_slots(4).await.unwrap();

        let slots = db.get_slots().await.unwrap();
        let slot = slots.get(slot_id as usize).unwrap();
        assert_eq!(slot.id, slot_id);
    }

    #[sqlx::test]
    async fn create_job(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();

        let job = JobEntry {
            id: String::from("job-id"),
            image_id: String::from("image-id"),
            input_id: String::from("input-id"),
            exec_only: false,
            worker_id: String::from("worker-id"),
            state: JobState::Running,
            last_update: None,
            retries: 3,
        };

        db.new_job(&job).await.unwrap();

        let res = db.get_job(job.id.clone()).await.unwrap();
        assert_eq!(res.image_id, job.image_id);
        assert_eq!(res.input_id, job.input_id);
        assert_eq!(res.exec_only, job.exec_only);
        assert_eq!(res.retries, job.retries);
        assert_eq!(res.worker_id, job.worker_id);
        assert_eq!(res.state, job.state);
        assert_eq!(res.last_update, job.last_update);
        assert_eq!(res.retries, job.retries);
    }

    #[sqlx::test]
    async fn update_job_state(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();

        let job = JobEntry {
            id: String::from("job-id"),
            image_id: String::from("image-id"),
            input_id: String::from("input-id"),
            exec_only: false,
            worker_id: String::from("worker-id"),
            state: JobState::Running,
            last_update: None,
            retries: 3,
        };

        db.new_job(&job).await.expect("Failed to create job");

        db.set_job_state(job.id.clone(), JobState::Done)
            .await
            .unwrap();

        let job = db.get_job(job.id).await.unwrap();
        assert_eq!(job.state, JobState::Done);
    }

    #[sqlx::test]
    async fn new_retry_job(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();
        let parent_id = String::from("parent-id");
        let job_id1 = String::from("job-id1");
        let job_id2 = String::from("job-id2");
        let job1_state = JobState::Done;
        let job2_state = JobState::Running;
        let last_update = Some(String::from("2022-01-01T00:00:00Z"));

        db.new_retry_job(
            job_id1.clone(),
            parent_id.clone(),
            job1_state,
            last_update.clone(),
        )
        .await
        .unwrap();

        db.new_retry_job(
            job_id2.clone(),
            parent_id.clone(),
            job2_state,
            last_update.clone(),
        )
        .await
        .unwrap();

        let jobs = db.get_retry_jobs(parent_id.clone()).await.unwrap();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].state, JobState::Done);
        assert_eq!(jobs[0].last_update, last_update);
        assert_eq!(jobs[1].state, JobState::Running);
        assert_eq!(jobs[1].last_update, last_update);

        db.set_retry_job_state(job_id2.clone(), JobState::Done)
            .await
            .unwrap();

        let jobs = db.get_retry_jobs(parent_id.clone()).await.unwrap();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].state, JobState::Done);
        assert_eq!(jobs[0].last_update, last_update);
        assert_eq!(jobs[1].state, JobState::Done);
        assert_ne!(jobs[1].last_update, last_update);
    }

    #[sqlx::test]
    async fn test_get_preflight_cycle_count(pool: SqlitePool) {
        let db = SQLiteDB::from(&pool).await.unwrap();
        let image_id = String::from("image-id");
        let input_id = String::from("input-id");
        let cycle_count = 123;

        db.new_exec_stats(image_id.clone(), input_id.clone(), cycle_count, 1, 1).await.unwrap();
        assert_eq!(db.get_preflight_cycle_count(image_id.clone(), input_id.clone()).await.unwrap(), cycle_count);
    }
}
