use crate::db::errors::HanchoDbErr;
use crate::request_queue::RequestQueueMsg;
use thiserror::Error;
use tokio::sync::mpsc::error::SendError;

#[derive(Error, Debug)]
pub enum WorkerErr {
    #[error("Internal database error: {0}")]
    DatabaseErr(HanchoDbErr),
    #[error("Failed to send job update: {0}")]
    ChannelSendFailed(SendError<RequestQueueMsg>),
    #[error("Failed to connect to worker rest api")]
    BentoApiConnectionFailed,
    #[error("Request to bento api failed: {0}")]
    BentoApiErr(#[from] bonsai_sdk::SdkErr),
    #[error("Taskdb connection failed, url={url}: {source}")]
    TaskDbConnectionFailed { url: String, source: sqlx::Error },

    #[error("Taskdb error: {0}")]
    TaskDbSqlxErr(sqlx::Error),
    #[error("Ping failed, status code: {0}")]
    PingFailed(reqwest::StatusCode),
    #[error("Internal error: {0}")]
    InternalErr(anyhow::Error),
}

impl From<sqlx::Error> for WorkerErr {
    fn from(e: sqlx::Error) -> Self {
        Self::TaskDbSqlxErr(e)
    }
}

impl From<anyhow::Error> for WorkerErr {
    fn from(e: anyhow::Error) -> Self {
        Self::InternalErr(e)
    }
}

impl From<HanchoDbErr> for WorkerErr {
    fn from(e: HanchoDbErr) -> Self {
        Self::DatabaseErr(e)
    }
}

impl From<SendError<RequestQueueMsg>> for WorkerErr {
    fn from(e: SendError<RequestQueueMsg>) -> Self {
        Self::ChannelSendFailed(e)
    }
}
