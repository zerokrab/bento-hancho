use crate::db::{DbError, HanchoDB};
use crate::worker_manager::Worker;
use crate::worker_manager::taskdb_ext::WorkerJobState;

impl HanchoDB {
    pub async fn new_worker(
        &self,
        worker_id: &str,
        rest_api: &str,
        task_db: &str,
    ) -> Result<(), DbError> {
        let res: Option<Worker> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(&worker_id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::WorkerAlreadyExists(worker_id.to_string()));
        }

        sqlx::query("INSERT INTO workers (id, rest_api, task_db) VALUES ($1, $2, $3)")
            .bind(&worker_id)
            .bind(&rest_api)
            .bind(&task_db)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn get_worker(&self, worker_id: &str) -> Result<Worker, DbError> {
        let res: Option<Worker> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(&worker_id)
            .fetch_optional(&self.pool)
            .await?;

        if let Some(worker) = res {
            Ok(worker)
        } else {
            Err(DbError::SqlErr(sqlx::Error::RowNotFound))
        }
    }

    pub async fn get_workers(&self) -> Result<Vec<Worker>, DbError> {
        let res: Vec<Worker> = sqlx::query_as("SELECT * FROM workers")
            .fetch_all(&self.pool)
            .await?;

        Ok(res)
    }

    pub async fn update_worker_job_count(
        &self,
        worker_id: &str,
        update: &WorkerJobState,
    ) -> Result<(), DbError> {
        let res = sqlx::query("UPDATE workers SET running_jobs = running_jobs + $1, completed_jobs = completed_jobs + $2, failed_jobs = failed_jobs + $3 WHERE id = $4")
            .bind(&update.running_jobs)
            .bind(&update.completed_jobs)
            .bind(&update.failed_jobs)
            .bind(&worker_id)
            .execute(&self.pool)
            .await?;

        if res.rows_affected() == 0 {
            return Err(DbError::WorkerNotFound(worker_id.to_string()));
        }

        Ok(())
    }

    pub async fn select_worker(&self) -> anyhow::Result<Worker, DbError> {
        let mut tx = self.pool.begin().await?;

        let res: Option<Worker> =
            sqlx::query_as("SELECT * FROM workers ORDER BY running_jobs ASC LIMIT 1")
                .fetch_optional(&mut *tx)
                .await?;

        if let Some(worker) = res {
            sqlx::query("UPDATE workers SET running_jobs = running_jobs + 1 WHERE id = $1")
                .bind(&worker.id)
                .execute(&mut *tx)
                .await?;

            tx.commit().await?;
            Ok(worker)
        } else {
            Err(DbError::UnexpectedError(String::from(
                "No workers in database",
            )))
        }
    }
}

#[cfg(test)]

mod tests {
    use super::*;
    use anyhow::Result;
    use sqlx::SqlitePool;

    #[sqlx::test]
    async fn select_workers(pool: SqlitePool) -> Result<()> {
        let db = HanchoDB::from(&pool).await?;

        let worker1_id = "worker1".to_string();
        let worker2_id = "worker2".to_string();
        db.new_worker(&worker1_id, "http://rest", "postgresql://taskdb")
            .await?;
        db.new_worker(&worker2_id, "http://rest", "postgresql://taskdb")
            .await?;

        let worker1_count = WorkerJobState {
            running_jobs: 1,
            completed_jobs: 0,
            failed_jobs: 0,
        };
        db.update_worker_job_count(&worker1_id, &worker1_count)
            .await?;

        let selected = db.select_worker().await?;
        assert_eq!(selected.id, worker2_id);

        let worker2_count = WorkerJobState {
            running_jobs: 10,
            completed_jobs: 0,
            failed_jobs: 0,
        };
        db.update_worker_job_count(&worker2_id, &worker2_count)
            .await?;

        let selected = db.select_worker().await?;
        assert_eq!(selected.id, worker1_id);

        Ok(())
    }
}
