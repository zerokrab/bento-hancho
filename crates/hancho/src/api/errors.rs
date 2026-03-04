use crate::worker_registry::WorkerRegistryErr;
use anyhow::Error as AnyhowErr;
use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use taskdb::TaskDbErr;
use thiserror::Error;

#[derive(Debug, Deserialize, Serialize)]
pub struct ErrMsg {
    pub r#type: String,
    pub msg: String,
}
impl ErrMsg {
    pub fn new(r#type: &str, msg: &str) -> Self {
        Self {
            r#type: r#type.into(),
            msg: msg.into(),
        }
    }
}
impl std::fmt::Display for ErrMsg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "error_type: {} msg: {}", self.r#type, self.msg)
    }
}

#[derive(Error, Debug)]
pub enum AppError {
    #[error("The provided imageid already exists: {0}")]
    ImgAlreadyExists(String),

    #[error("The image id does not match the computed id, req: {0} comp: {1}")]
    ImageIdMismatch(String, String),

    #[error("The provided inputid already exists: {0}")]
    InputAlreadyExists(String),

    #[error("receipt does not exist: {0}")]
    ReceiptMissing(String),

    #[error("Database error")]
    DbError(#[from] TaskDbErr),

    #[error("Registration error: {0}")]
    RegistrationErr(#[from] WorkerRegistryErr),

    #[error("Internal error: {0}")]
    InternalErr(AnyhowErr),
}

impl AppError {
    fn type_str(&self) -> String {
        match self {
            Self::ImgAlreadyExists(_) => "ImgAlreadyExists",
            Self::ImageIdMismatch(_, _) => "ImageIdMismatch",
            Self::InputAlreadyExists(_) => "InputAlreadyExists",
            Self::ReceiptMissing(_) => "ReceiptMissing",
            Self::DbError(_) => "DbError",
            Self::InternalErr(_) => "InternalErr",
            Self::RegistrationErr(WorkerRegistryErr::NoWorkersOnline) => "NoWorkersOnline",
            Self::RegistrationErr(_) => "RegistrationErr",
        }
        .into()
    }
}

impl From<AnyhowErr> for AppError {
    fn from(err: AnyhowErr) -> Self {
        Self::InternalErr(err)
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let code = match &self {
            Self::ImageIdMismatch(_, _) => StatusCode::BAD_REQUEST,
            Self::ImgAlreadyExists(_) | Self::InputAlreadyExists(_) => StatusCode::NO_CONTENT,
            Self::ReceiptMissing(_) => StatusCode::NOT_FOUND,
            Self::RegistrationErr(WorkerRegistryErr::WorkerDoesNotExist(_)) => {
                StatusCode::NOT_FOUND
            }
            Self::RegistrationErr(WorkerRegistryErr::NoWorkersOnline) => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Self::RegistrationErr(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::InternalErr(_) | Self::DbError(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };

        match self {
            Self::ImgAlreadyExists(_) => tracing::debug!("Image exists: {code}, {self:?}"),
            _ => tracing::error!("Api error ({code}): {self}"),
        }

        (
            code,
            Json(ErrMsg {
                r#type: self.type_str(),
                msg: self.to_string(),
            }),
        )
            .into_response()
    }
}
