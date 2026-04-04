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

    #[error("The provided receipt id already exists: {0}")]
    ReceiptAlreadyExists(String),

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
    pub(crate) fn type_str(&self) -> String {
        match self {
            Self::ImgAlreadyExists(_) => "ImgAlreadyExists",
            Self::ImageIdMismatch(_, _) => "ImageIdMismatch",
            Self::InputAlreadyExists(_) => "InputAlreadyExists",
            Self::ReceiptAlreadyExists(_) => "ReceiptAlreadyExists",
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
            Self::ImgAlreadyExists(_)
            | Self::InputAlreadyExists(_)
            | Self::ReceiptAlreadyExists(_) => StatusCode::NO_CONTENT,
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
            Self::ImgAlreadyExists(_)
            | Self::InputAlreadyExists(_)
            | Self::ReceiptAlreadyExists(_) => {
                tracing::debug!("Api 204 already-exists ({}): {self:?}", self.type_str());
            }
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

#[cfg(test)]
mod tests {
    use super::{AppError, ErrMsg};
    use crate::db::types::WorkerId;
    use crate::worker_registry::WorkerRegistryErr;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use taskdb::TaskDbErr;

    async fn assert_err_msg_response(
        err: AppError,
        expected_status: StatusCode,
        expected_type: &str,
    ) {
        let resp = err.into_response();
        assert_eq!(resp.status(), expected_status);
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let msg: ErrMsg = serde_json::from_slice(&body).expect("JSON body");
        assert_eq!(msg.r#type, expected_type);
        assert!(
            !msg.msg.is_empty(),
            "msg must be non-empty for {expected_type}"
        );
    }

    #[tokio::test]
    async fn img_already_exists_into_response() {
        assert_err_msg_response(
            AppError::ImgAlreadyExists("img1".into()),
            StatusCode::NO_CONTENT,
            "ImgAlreadyExists",
        )
        .await;
    }

    #[tokio::test]
    async fn input_already_exists_into_response() {
        assert_err_msg_response(
            AppError::InputAlreadyExists("in1".into()),
            StatusCode::NO_CONTENT,
            "InputAlreadyExists",
        )
        .await;
    }

    #[tokio::test]
    async fn receipt_already_exists_into_response() {
        assert_err_msg_response(
            AppError::ReceiptAlreadyExists("r1".into()),
            StatusCode::NO_CONTENT,
            "ReceiptAlreadyExists",
        )
        .await;
    }

    #[tokio::test]
    async fn image_id_mismatch_into_response() {
        assert_err_msg_response(
            AppError::ImageIdMismatch("req".into(), "comp".into()),
            StatusCode::BAD_REQUEST,
            "ImageIdMismatch",
        )
        .await;
    }

    #[tokio::test]
    async fn receipt_missing_into_response() {
        assert_err_msg_response(
            AppError::ReceiptMissing("rid".into()),
            StatusCode::NOT_FOUND,
            "ReceiptMissing",
        )
        .await;
    }

    #[tokio::test]
    async fn registration_err_worker_does_not_exist_into_response() {
        let wid: WorkerId = "missing".into();
        assert_err_msg_response(
            AppError::RegistrationErr(WorkerRegistryErr::WorkerDoesNotExist(wid)),
            StatusCode::NOT_FOUND,
            "RegistrationErr",
        )
        .await;
    }

    #[tokio::test]
    async fn registration_err_no_workers_online_into_response() {
        assert_err_msg_response(
            AppError::RegistrationErr(WorkerRegistryErr::NoWorkersOnline),
            StatusCode::SERVICE_UNAVAILABLE,
            "NoWorkersOnline",
        )
        .await;
    }

    #[tokio::test]
    async fn registration_err_catch_all_into_response() {
        let wid: WorkerId = "dup".into();
        assert_err_msg_response(
            AppError::RegistrationErr(WorkerRegistryErr::WorkerAlreadyRegistered(wid)),
            StatusCode::INTERNAL_SERVER_ERROR,
            "RegistrationErr",
        )
        .await;
    }

    #[tokio::test]
    async fn internal_err_into_response() {
        assert_err_msg_response(
            AppError::InternalErr(anyhow::anyhow!("boom")),
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalErr",
        )
        .await;
    }

    #[tokio::test]
    async fn db_error_into_response() {
        assert_err_msg_response(
            AppError::DbError(TaskDbErr::InternalErr("db fail".into())),
            StatusCode::INTERNAL_SERVER_ERROR,
            "DbError",
        )
        .await;
    }

    #[test]
    fn type_str_matches_all_variants() {
        assert_eq!(
            AppError::ImgAlreadyExists("a".into()).type_str(),
            "ImgAlreadyExists"
        );
        assert_eq!(
            AppError::ImageIdMismatch("a".into(), "b".into()).type_str(),
            "ImageIdMismatch"
        );
        assert_eq!(
            AppError::InputAlreadyExists("a".into()).type_str(),
            "InputAlreadyExists"
        );
        assert_eq!(
            AppError::ReceiptAlreadyExists("a".into()).type_str(),
            "ReceiptAlreadyExists"
        );
        assert_eq!(
            AppError::ReceiptMissing("a".into()).type_str(),
            "ReceiptMissing"
        );
        assert_eq!(
            AppError::DbError(TaskDbErr::InternalErr("x".into())).type_str(),
            "DbError"
        );
        assert_eq!(
            AppError::InternalErr(anyhow::anyhow!("x")).type_str(),
            "InternalErr"
        );
        assert_eq!(
            AppError::RegistrationErr(WorkerRegistryErr::NoWorkersOnline).type_str(),
            "NoWorkersOnline"
        );
        assert_eq!(
            AppError::RegistrationErr(WorkerRegistryErr::WorkerDoesNotExist("w".into())).type_str(),
            "RegistrationErr"
        );
        assert_eq!(
            AppError::RegistrationErr(WorkerRegistryErr::WorkerAlreadyRegistered("w".into()))
                .type_str(),
            "RegistrationErr"
        );
    }

    #[test]
    fn err_msg_display_format() {
        let m = ErrMsg {
            r#type: "T".into(),
            msg: "hello".into(),
        };
        assert_eq!(format!("{m}"), "error_type: T msg: hello");
    }
}
