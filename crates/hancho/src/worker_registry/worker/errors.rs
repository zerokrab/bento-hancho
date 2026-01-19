use thiserror::Error;
use tokio::sync::mpsc::error::SendError;
use crate::db::errors::HanchoDbErr;
use crate::job_queue::WorkerUpdate;

#[derive(Error, Debug)]
pub enum WorkerErr {
    #[error("Internal database error: {0}")]
    HanchoDbError(HanchoDbErr),
    #[error("Failed to send job update: {0}")]
    ChannelSendFailed(SendError<WorkerUpdate>),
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

impl From<SendError<WorkerUpdate>> for WorkerErr {
    fn from(e: SendError<WorkerUpdate>) -> Self {
        WorkerErr::ChannelSendFailed(e)
    }
}