use crate::db::errors::HanchoDbErr;
use crate::job_queue::JobQueueMsg;
use thiserror::Error;
use tokio::sync::mpsc::error::SendError;

#[derive(Error, Debug)]
pub enum WorkerErr {
    #[error("Internal database error: {0}")]
    DatabaseErr(HanchoDbErr),
    #[error("Failed to send job update: {0}")]
    ChannelSendFailed(SendError<JobQueueMsg>),
    #[error("Failed to connect to worker rest api")]
    BentoApiConnectionFailed,
    #[error("Request to bento api failed: {0}")]
    BentoApiErr(#[from] bonsai_sdk::SdkErr),
    #[error("Failed to connect to worker taskdb")]
    TaskDbConnectionFailed,
    #[error("sqlx error: {0}")]
    TaskDbSqlxErr(sqlx::Error),
    #[error("Internal error: {0}")]
    InternalErr(anyhow::Error),
}

impl From<sqlx::Error> for WorkerErr {
    fn from(e: sqlx::Error) -> Self {
        WorkerErr::TaskDbSqlxErr(e)
    }
}

impl From<anyhow::Error> for WorkerErr {
    fn from(e: anyhow::Error) -> Self {
        WorkerErr::InternalErr(e)
    }
}

impl From<HanchoDbErr> for WorkerErr {
    fn from(e: HanchoDbErr) -> Self {
        WorkerErr::DatabaseErr(e)
    }
}

impl From<SendError<JobQueueMsg>> for WorkerErr {
    fn from(e: SendError<JobQueueMsg>) -> Self {
        WorkerErr::ChannelSendFailed(e)
    }
}
