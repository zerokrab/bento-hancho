use crate::db::types::{BentoUuid, JobRequestId, WorkerId};
use crate::db::{HanchoDB, HanchoSQLiteDB};
use crate::job_queue::WorkerUpdate;
use crate::metrics::worker::WorkerMetrics;
use crate::worker_registry::worker::taskdb::{BentoTaskDB, BentoTaskDbErr};
use crate::worker_registry::worker::{WorkerConfig, WorkerJobState, WorkerTrait};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use serde::Serialize;
use serde::ser::SerializeStruct;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use uuid::Uuid;
use workflow_common::ExecutorResp;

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
        _job_updates: Sender<WorkerUpdate>,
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

    fn id(&self) -> WorkerId {
        self.cfg.id.clone()
    }

    async fn refresh_job_state(&mut self) -> Result<()> {
        // Do nothing
        Ok(())
    }

    async fn start_monitor(&self) -> Result<()> {
        Ok(())
    }

    async fn run_job(&self, request_id: &JobRequestId) -> Result<()> {
        let uuid = BentoUuid::from(Uuid::new_v4());
        self.db
            .insert_worker_job(&self.cfg.id, &uuid, request_id, None)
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

pub struct MockTaskDbPool {
    next_job_state: Option<taskdb::JobState>,
    next_exec_stats: Option<ExecutorResp>,
}

impl MockTaskDbPool {
    pub fn new() -> Self {
        Self {
            next_job_state: None,
            next_exec_stats: None,
        }
    }

    pub fn set_next_job_state(&mut self, state: taskdb::JobState) {
        self.next_job_state = Some(state);
    }

    pub fn set_next_exec_stats(&mut self, segments: u64, cycles: u64) {
        self.next_exec_stats = Some(ExecutorResp {
            segments,
            user_cycles: cycles,
            total_cycles: cycles,
            assumption_count: 0,
            povw_log_id: None,
            povw_job_number: None,
        })
    }
}

impl BentoTaskDB for MockTaskDbPool {
    async fn get_job_state(&self, _job_id: &BentoUuid) -> Result<taskdb::JobState, BentoTaskDbErr> {
        match &self.next_job_state {
            Some(state) => match state {
                taskdb::JobState::Running => Ok(taskdb::JobState::Running),
                taskdb::JobState::Done => Ok(taskdb::JobState::Done),
                taskdb::JobState::Failed => Ok(taskdb::JobState::Failed),
            },
            None => Err(BentoTaskDbErr::InternalErr(anyhow!(
                "No next job state set"
            ))),
        }
    }

    async fn get_job_counts(&self) -> Result<WorkerJobState, BentoTaskDbErr> {
        Ok(WorkerJobState::default())
    }

    async fn get_exec_stats(&self, _job_id: &BentoUuid) -> Result<ExecutorResp, BentoTaskDbErr> {
        self.next_exec_stats.clone().ok_or_else(|| {
            BentoTaskDbErr::InternalErr(anyhow!("No next exec stats set for mock worker"))
        })
    }
}
