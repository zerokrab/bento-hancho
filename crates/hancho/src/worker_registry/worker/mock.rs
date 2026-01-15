use crate::db::HanchoDB;
use crate::db::types::{BentoUuid, JobRequestId, StarkStatus};
use crate::job_queue::JobUpdate;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::{JobStatus, WorkerConfig, WorkerJobState, WorkerTrait};
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use uuid::Uuid;

#[derive(Clone)]
pub struct MockWorker<DB> {
    cfg: WorkerConfig,
    jobs: WorkerJobState,
    db: Arc<DB>,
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

    async fn run_job(&self, request_id: &JobRequestId) -> anyhow::Result<()> {
        let uuid = BentoUuid::from(Uuid::new_v4());
        self.db
            .new_worker_job(&self.cfg.id, &uuid, request_id)
            .await?;
        Ok(())
    }

    async fn get_job_status(&self, _job_id: &JobRequestId) -> anyhow::Result<JobStatus> {
        Ok(JobStatus::Stark(StarkStatus {
            status: "".to_string(),
            receipt_url: None,
            error_msg: None,
            state: None,
            elapsed_time: None,
            stats: None,
        }))
    }

    fn running_jobs(&self) -> u32 {
        self.jobs.running
    }
}

impl<DB: HanchoDB> MockWorker<DB> {
    pub fn set_job_state(&mut self, jobs: WorkerJobState) {
        self.jobs = jobs
    }
}
