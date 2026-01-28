use crate::db::errors::HanchoDbErr;
use crate::job_queue::JobQueueMessage;
use thiserror::Error;
use tokio::sync::mpsc::error::SendError;

#[derive(Error, Debug)]
pub enum WorkerErr {
    #[error("Internal database error: {0}")]
    HanchoDbError(HanchoDbErr),
    #[error("Failed to send job update: {0}")]
    ChannelSendFailed(SendError<JobQueueMessage>),
    #[error("Failed to connect to worker rest api")]
    BentoApiConnectionFailed,
    #[error("Request to bento api failed: {0}")]
    BentoApiError(#[from] bonsai_sdk::SdkErr),
    #[error("Failed to connect to worker taskdb")]
    TaskDbConnectionFailed,
    #[error("sqlx error: {0}")]
    TaskDbSqlxError(sqlx::Error),
    #[error("Internal error: {0}")]
    TaskDbInternalErr(anyhow::Error),
}

impl From<sqlx::Error> for WorkerErr {
    fn from(e: sqlx::Error) -> Self {
        WorkerErr::TaskDbSqlxError(e)
    }
}

impl From<anyhow::Error> for WorkerErr {
    fn from(e: anyhow::Error) -> Self {
        WorkerErr::TaskDbInternalErr(e)
    }
}

impl From<HanchoDbErr> for WorkerErr {
    fn from(e: HanchoDbErr) -> Self {
        WorkerErr::HanchoDbError(e)
    }
}

impl From<SendError<JobQueueMessage>> for WorkerErr {
    fn from(e: SendError<JobQueueMessage>) -> Self {
        WorkerErr::ChannelSendFailed(e)
    }
}
