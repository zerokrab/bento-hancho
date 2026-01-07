use crate::db::{DbError, ExecStats, HanchoDB};
use taskdb::JobState;

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct StarkJobEntry {
    pub id: String,
    pub image_id: String,
    pub input_id: String,
    pub exec_only: bool,
    pub worker_id: String,
    pub state: JobState,
    pub last_update: Option<String>,
    pub retries: u32,
}

impl HanchoDB {
    pub(crate) async fn new_stark_job(&self, job: &StarkJobEntry) -> Result<(), DbError> {
        let res = sqlx::query("SELECT * FROM stark_jobs WHERE id = $1")
            .bind(&job.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::DuplicateJobId(job.id.clone()));
        }

        sqlx::query("INSERT INTO stark_jobs (id, image_id, input_id, exec_only, worker_id, state, last_update, retries) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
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

    pub(crate) async fn get_stark_job(&self, job_id: &str) -> Result<StarkJobEntry, DbError> {
        let res: Option<StarkJobEntry> = sqlx::query_as("SELECT * FROM stark_jobs WHERE id = $1")
            .bind(&job_id)
            .fetch_optional(&self.pool)
            .await?;

        if let Some(job) = res {
            Ok(job)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    pub async fn update_stark_job_status(
        &self,
        job_id: &str,
        state: JobState,
    ) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE stark_jobs SET state = $1 WHERE id = $2")
            .bind(&state)
            .bind(job_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::JobNotFound(job_id.to_string()));
        }

        Ok(())
    }

    pub(crate) async fn new_exec_stats(
        &self,
        image_id: String,
        input_id: String,
        cycle_count: i32,
        segments: i32,
        total_cycles: i32,
    ) -> anyhow::Result<(), DbError> {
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
    ) -> anyhow::Result<i32, DbError> {
        let res: Option<ExecStats> =
            sqlx::query_as("SELECT * FROM exec_stats WHERE image_id = $1 AND input_id = $2")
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker_manager::worker::WorkerConfig;
    use anyhow::Result;
    use sqlx::SqlitePool;

    #[sqlx::test]
    async fn create_update_stark_job(pool: SqlitePool) -> Result<()> {
        let db = HanchoDB::from(&pool).await?;
        let worker1 = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };
        db.new_worker(&worker1).await?;

        let job_entry = StarkJobEntry {
            id: "job_id".to_string(),
            image_id: "".to_string(),
            input_id: "".to_string(),
            exec_only: false,
            worker_id: worker1.id.clone(),
            state: JobState::Running,
            last_update: None,
            retries: 0,
        };

        db.new_stark_job(&job_entry).await?;

        let res = db.get_stark_job("job_id").await?;

        assert_eq!(job_entry, res);

        db.update_stark_job_status("job_id", JobState::Done).await?;

        let res = db.get_stark_job("job_id").await?;

        assert_eq!(res.state, JobState::Done);

        Ok(())
    }

    #[sqlx::test]
    async fn test_get_preflight_cycle_count(pool: SqlitePool) {
        let db = HanchoDB::from(&pool).await.unwrap();
        let image_id = String::from("image-id");
        let input_id = String::from("input-id");
        let cycle_count = 123;

        db.new_exec_stats(image_id.clone(), input_id.clone(), cycle_count, 1, 1)
            .await
            .unwrap();
        assert_eq!(
            db.get_preflight_cycle_count(image_id.clone(), input_id.clone())
                .await
                .unwrap(),
            cycle_count
        );
    }
}
