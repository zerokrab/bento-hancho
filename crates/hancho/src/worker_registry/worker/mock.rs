use crate::db::types::{BentoUuid, JobRequestId};
use crate::db::{HanchoDB, HanchoSQLiteDB};
use crate::job_queue::JobUpdate;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::{WorkerConfig, WorkerJobState, WorkerTrait};
use async_trait::async_trait;
use serde::Serialize;
use serde::ser::SerializeStruct;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use uuid::Uuid;

#[derive(Clone, Serialize)]
pub struct MockWorker<DB> {
    cfg: WorkerConfig,
    jobs: WorkerJobState,
    db: Arc<DB>,
}

impl Serialize for MockWorker<HanchoSQLiteDB> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut state = serializer.serialize_struct("MockWorker", 2)?;
        state.serialize_field("id", &self.cfg.id)?;
        state.serialize_field("running_jobs", &self.jobs.running)?;
        state.end()
    }
}

#[async_trait]
impl<DB: HanchoDB + Sync + Send> WorkerTrait<DB> for MockWorker<DB> {
    async fn new(
        cfg: &WorkerConfig,
        db: Arc<DB>,
        _job_updates: Sender<JobUpdate>,
        _metrics: Option<Arc<WorkerMetrics>>,
    ) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(Self {
            cfg: cfg.clone(),
            jobs: Default::default(),
            db,
        })
    }

    async fn refresh_job_state(&mut self) -> anyhow::Result<()> {
        // Do nothing
        Ok(())
    }

    async fn start_monitor(&self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn run_job(&self, request_id: &JobRequestId) -> anyhow::Result<()> {
        let uuid = BentoUuid::from(Uuid::new_v4());
        self.db
            .new_worker_job(&self.cfg.id, &uuid, request_id)
            .await?;
        Ok(())
    }

    async fn running_jobs(&self) -> u32 {
        self.jobs.running
    }
}

impl<DB: HanchoDB> MockWorker<DB> {
    pub fn set_job_state(&mut self, jobs: WorkerJobState) {
        self.jobs = jobs
    }
}
