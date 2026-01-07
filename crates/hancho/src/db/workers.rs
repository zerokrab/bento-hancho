use crate::db::{DbError, HanchoDB};
use crate::worker_manager::worker::WorkerConfig;

impl HanchoDB {
    pub async fn new_worker(&self, config: &WorkerConfig) -> Result<(), DbError> {
        let res: Option<WorkerConfig> = sqlx::query_as("SELECT * FROM workers WHERE id = $1")
            .bind(&config.id)
            .fetch_optional(&self.pool)
            .await?;

        if res.is_some() {
            return Err(DbError::WorkerAlreadyExists(config.id.to_string()));
        }

        sqlx::query("INSERT INTO workers (id, api_url, taskdb_url) VALUES ($1, $2, $3)")
            .bind(&config.id)
            .bind(&config.api_url)
            .bind(&config.taskdb_url)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    pub async fn get_worker(&self, worker_id: &str) -> Result<WorkerConfig, DbError> {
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

    pub async fn get_all_workers(&self) -> Result<Vec<WorkerConfig>, DbError> {
        let res: Vec<WorkerConfig> = sqlx::query_as("SELECT * FROM workers")
            .fetch_all(&self.pool)
            .await?;

        Ok(res)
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

        let worker1 = WorkerConfig {
            id: "worker1".to_string(),
            api_url: "http://worker1".to_string(),
            taskdb_url: "postgres://worker1".to_string(),
        };

        let worker2 = WorkerConfig {
            id: "worker2".to_string(),
            api_url: "http://worker2".to_string(),
            taskdb_url: "postgres://worker2".to_string(),
        };

        db.new_worker(&worker1).await?;
        db.new_worker(&worker2).await?;

        let res = db.get_worker(&worker1.id).await?;

        assert_eq!(res, worker1);

        Ok(())
    }
}
