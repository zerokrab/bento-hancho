use crate::db::{DbError, ManagerDb, SQLiteDB};
use crate::taskdb_ext;
use crate::taskdb_ext::TaskDbJob;
use anyhow::{Context, anyhow};
use bonsai_sdk::non_blocking::{SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use futures::future::try_join_all;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::collections::HashMap;
use std::path::PathBuf;
use taskdb::JobState;
use thiserror::Error;
use tokio::fs;

// TODO: Will need to support multiple priorities...
const API_KEY: &str = "v1:reserved:1000";
const DB_MAX_CONNECTIONS: u32 = 10;

pub(crate) type ClusterId = u32;

#[derive(Error, Debug)]
pub enum ClusterManagerErr {
    #[error("Unknown cluster ID")]
    UnknownId,
    #[error("Database error: {0}")]
    DbError(DbError),
}

#[derive(Serialize, Deserialize, sqlx::Type, PartialEq, Debug, Clone)]
pub enum ClusterState {
    Online,
    Offline,
}

#[derive(Deserialize)]
pub struct ClusterConfig {
    id: ClusterId,
    endpoint: String,
    db_url: String,
}
struct Cluster {
    id: ClusterId,
    client: bonsai_sdk::non_blocking::Client,
    db_pool: PgPool,

}

pub struct ClusterManager {
    clusters: HashMap<ClusterId, Cluster>,
    db: SQLiteDB,
}

impl From<DbError> for ClusterManagerErr {
    fn from(e: DbError) -> Self {
        ClusterManagerErr::DbError(e)
    }
}

pub async fn load_configs(path: PathBuf) -> Result<Vec<ClusterConfig>, anyhow::Error> {
    let str = fs::read_to_string(&path).await?;

    let cfgs: Vec<ClusterConfig> = serde_json::from_str(&str)?;

    Ok(cfgs)
}

impl ClusterManager {
    pub async fn new(
        cluster_cfgs: Vec<ClusterConfig>,
        db: SQLiteDB,
    ) -> Result<Self, anyhow::Error> {
        let mut map = HashMap::new();

        for cluster in cluster_cfgs {
            let client = bonsai_sdk::non_blocking::Client::from_parts(
                cluster.endpoint.clone(),
                String::from(API_KEY),
                risc0_zkvm::VERSION,
            )?;

            let db_pool = PgPoolOptions::new()
                .max_connections(DB_MAX_CONNECTIONS)
                .connect(&cluster.db_url)
                .await
                .context("Failed to initialize postgresql pool")?;

            map.insert(
                cluster.id,
                Cluster {
                    id: cluster.id,
                    client,
                    db_pool,
                },
            );
        }

        Ok(ClusterManager { clusters: map, db })
    }

    #[cfg(test)]
    fn from_cluster(cluster: Cluster, db: SQLiteDB) -> ClusterManager {
        let mut clusters = HashMap::new();

        clusters.insert(cluster.id, cluster);

        ClusterManager { clusters, db }
    }

    pub async fn refresh_job_state(&self, cluster_id: ClusterId) -> Result<(), ClusterManagerErr> {
        let cluster = self
            .clusters
            .get(&cluster_id)
            .ok_or_else(|| ClusterManagerErr::UnknownId)?;

        let running_jobs =
            taskdb_ext::get_all_running_jobs(&cluster.db_pool, String::from(API_KEY)).await?;

        let mut running_jobs_map = running_jobs
            .into_iter()
            .map(|j| (j.id.to_string(), j))
            .collect::<HashMap<String, TaskDbJob>>();

        let known_jobs = self.db.get_cluster_jobs(cluster_id).await?;

        for kj in &known_jobs {
            if let Some(rj) = running_jobs_map.get(&kj.id) {
                if kj.state != rj.state {
                    self.db.update_job_state(kj.id.clone(), &rj.state).await?; // TODO: Batch db txs
                    running_jobs_map.remove(&kj.id);
                }
            } else {
                self.db.remove_job(kj.id.clone()).await?;
            }
        }

        let futures = running_jobs_map
            .iter()
            .map(|(_, j)| self.db.new_job(String::from(j.id), cluster_id, &j.state));
        try_join_all(futures).await?;

        Ok(())
    }

    pub async fn refresh_all(&self) -> Result<(), ClusterManagerErr> {
        let futures = self.clusters.values().map(|c| self.refresh_job_state(c.id));
        try_join_all(futures).await?;

        Ok(())
    }
    async fn select_cluster(&self) -> Result<ClusterId, anyhow::Error> {
        let futures = self.clusters.iter().map(|(key, cluster)| async move {
            let jobs = taskdb::get_concurrent_jobs(&cluster.db_pool, API_KEY).await?;
            Ok::<_, anyhow::Error>((key, jobs))
        });

        let results = try_join_all(futures).await?;

        let selected_cluster = results.iter().min_by_key(|(_, value)| value);

        if let Some((id, _)) = selected_cluster {
            Ok(**id)
        } else {
            Err(anyhow::anyhow!("Unable to select cluster"))
        }
    }

    pub async fn allocate_stark_job(&self, reqs: ProofReq) -> Result<SessionId, anyhow::Error> {
        let cluster = self.select_cluster().await?;

        let session_id = self
            .clusters
            .get(&cluster)
            .ok_or(anyhow!("Invalid cluster id"))?
            .client
            .create_session(reqs.img, reqs.input, reqs.assumptions, reqs.execute_only)
            .await?;

        self.db
            .new_job(session_id.uuid.clone(), cluster, &JobState::Running)
            .await
            .context("Failed to insert stark job into db")?;

        Ok(session_id)
    }

    pub async fn allocate_groth16_job(&self, reqs: SnarkReq) -> Result<SnarkId, anyhow::Error> {
        let cluster = self.select_cluster().await?;

        let snark_id = self
            .clusters
            .get(&cluster)
            .ok_or(anyhow!("Invalid cluster id"))?
            .client
            .create_snark(reqs.session_id)
            .await?;

        self.db
            .new_job(snark_id.uuid.clone(), cluster, &JobState::Running)
            .await
            .context("Failed to insert snark job into db")?;

        Ok(snark_id)
    }

    pub async fn get_stark_status(
        &self,
        job_id: String,
    ) -> Result<SessionStatusRes, anyhow::Error> {
        let cluster_id = self.db.get_job(job_id.clone()).await?.cluster_id;
        let cluster = self
            .clusters
            .get(&cluster_id)
            .ok_or(anyhow!("Invalid cluster id"))?;
        let res = SessionId::new(job_id).status(&cluster.client).await?;

        Ok(res)
    }

    pub async fn get_groth16_status(
        &self,
        job_id: String,
    ) -> Result<SnarkStatusRes, anyhow::Error> {
        let cluster_id = self.db.get_job(job_id.clone()).await?.cluster_id;
        let cluster = self
            .clusters
            .get(&cluster_id)
            .ok_or(anyhow!("Invalid cluster id"))?;
        let res = SnarkId::new(job_id).status(&cluster.client).await?;

        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use httpmock::prelude::*;
    use sqlx::{PgPool, Sqlite};
    use uuid::Uuid;
    use workflow_common::AUX_WORK_TYPE;

    #[sqlx::test(migrations = "boundless/bento/crates/taskdb/migrations")]
    async fn refresh_all(pool: PgPool) -> anyhow::Result<()> {
        let mgr_db = SQLiteDB::new("./test.db".into()).await?;
        let cluster = Cluster {
            id: 1,
            client: bonsai_sdk::non_blocking::Client::from_parts(
                "http://localhost:8080".parse()?,
                String::from(API_KEY),
                risc0_zkvm::VERSION,
            )?,
            db_pool: pool.clone(),
        };

        let mgr = ClusterManager::from_cluster(cluster, mgr_db.clone());

        let task_def = serde_json::json!({"init": "test"});

        let job_2 = Uuid::new_v4();

        let stream = taskdb::create_stream(&pool, "exec", 1, 1.0, API_KEY)
            .await
            .unwrap();
        let job_1 = taskdb::create_job(&pool, &stream, &task_def, 1, 30, API_KEY)
            .await
            .unwrap();
        mgr_db
            .new_job(job_2.to_string(), 1, &JobState::Running)
            .await?;

        mgr.refresh_all().await?;

        let jobs = mgr_db.get_cluster_jobs(1).await?;
        assert_eq!(jobs.len(), 1);

        let job = jobs.first().unwrap();
        assert_eq!(job.id, job_1.to_string());
        assert_eq!(job.state, JobState::Running);

        Ok(())
    }
}
