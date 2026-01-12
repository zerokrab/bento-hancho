pub(crate) use crate::api::AppState;
use crate::api::capture_http_request_metrics;
use crate::db::HanchoDB;
use crate::db::types::{ExecStats, JobParams};
use anyhow::{Context, Error as AnyhowErr, Result, anyhow};
use axum::{
    Json, Router, async_trait,
    body::{Body, to_bytes},
    extract::{FromRequestParts, Host, Path, State},
    http::{StatusCode, request::Parts},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use bonsai_sdk::responses::{
    CreateSessRes, ImgUploadRes, ProofReq, ReceiptDownload, SessionStatusRes, SnarkReq,
    SnarkStatusRes, UploadRes,
};
use prometheus_client::encoding::text::encode;
use risc0_zkvm::compute_image_id;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use taskdb::{JobState, TaskDbErr};
use thiserror::Error;
use uuid::Uuid;
use workflow_common::s3::{
    BLAKE3_GROTH16_BUCKET_DIR, ELF_BUCKET_DIR, GROTH16_BUCKET_DIR, INPUT_BUCKET_DIR,
    PREFLIGHT_JOURNALS_BUCKET_DIR, RECEIPT_BUCKET_DIR, STARK_BUCKET_DIR, WORK_RECEIPTS_BUCKET_DIR,
};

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

#[derive(Debug, Deserialize, Serialize)]
pub struct WorkReceiptInfo {
    pub key: String,
    /// PoVW log ID if PoVW is enabled, None otherwise
    pub povw_log_id: Option<String>,
    /// PoVW job number if PoVW is enabled, None otherwise
    pub povw_job_number: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct WorkReceiptList {
    pub receipts: Vec<WorkReceiptInfo>,
}

pub struct ExtractApiKey(pub String);

#[async_trait]
impl<S> FromRequestParts<S> for ExtractApiKey
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let Some(api_key_header) = parts.headers.get("x-api-key") else {
            return Ok(ExtractApiKey(USER_ID.to_string()));
            // return Err((StatusCode::UNAUTHORIZED, "Missing x-api-key header"));
        };

        let api_key_str = match api_key_header.to_str() {
            Ok(res) => res,
            Err(err) => {
                tracing::error!("Failed to deserialize x-api-key header: {err}");
                return Err((StatusCode::INTERNAL_SERVER_ERROR, ""));
            }
        };

        return Ok(ExtractApiKey(api_key_str.to_string()));
    }
}

#[derive(Error, Debug)]
pub enum AppError {
    #[error("the image name is invalid: {0}")]
    ImageInvalid(String),

    #[error("The provided imageid already exists: {0}")]
    ImgAlreadyExists(String),

    #[error("The image id does not match the computed id, req: {0} comp: {1}")]
    ImageIdMismatch(String, String),

    #[error("The provided inputid already exists: {0}")]
    InputAlreadyExists(String),

    #[error("The provided receiptid already exists: {0}")]
    ReceiptAlreadyExists(String),

    #[error("receipt does not exist: {0}")]
    ReceiptMissing(String),

    #[error("preflight journal does not exist: {0}")]
    JournalMissing(String),

    #[error("Database error")]
    DbError(#[from] TaskDbErr),

    #[error("internal error")]
    InternalErr(AnyhowErr),
}

impl AppError {
    fn type_str(&self) -> String {
        match self {
            Self::ImageInvalid(_) => "ImageInvalid",
            Self::ImgAlreadyExists(_) => "ImgAlreadyExists",
            Self::ImageIdMismatch(_, _) => "ImageIdMismatch",
            Self::InputAlreadyExists(_) => "InputAlreadyExists",
            Self::ReceiptAlreadyExists(_) => "ReceiptAlreadyExists",
            Self::ReceiptMissing(_) => "ReceiptMissing",
            Self::JournalMissing(_) => "JournalMissing",
            Self::DbError(_) => "DbError",
            Self::InternalErr(_) => "InternalErr",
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
        let code = match self {
            Self::ImageInvalid(_) | Self::ImageIdMismatch(_, _) => StatusCode::BAD_REQUEST,
            Self::ImgAlreadyExists(_)
            | Self::InputAlreadyExists(_)
            | Self::ReceiptAlreadyExists(_) => StatusCode::NO_CONTENT,
            Self::ReceiptMissing(_) | Self::JournalMissing(_) => StatusCode::NOT_FOUND,
            Self::InternalErr(_) | Self::DbError(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };

        match self {
            Self::ImgAlreadyExists(_) => tracing::debug!("Image exists: {code}, {self:?}"),
            _ => tracing::error!("api error, code {code}: {self:?}"),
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

// TODO: Add authn/z to get a userID
const USER_ID: &str = "default_user";
// No limit on upload size given API is trusted.
const MAX_UPLOAD_SIZE: usize = usize::MAX;

pub(crate) const IMAGE_UPLOAD_PATH: &str = "/images/upload/:image_id";
async fn image_upload(
    State(state): State<Arc<AppState>>,
    Path(image_id): Path<String>,
    Host(hostname): Host,
) -> Result<Json<ImgUploadRes>, AppError> {
    let new_img_key = format!("{ELF_BUCKET_DIR}/{image_id}");
    if state
        .s3_client
        .object_exists(&new_img_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ImgAlreadyExists(image_id));
    }

    Ok(Json(ImgUploadRes {
        url: format!("http://{hostname}/images/upload/{image_id}"),
    }))
}

async fn image_upload_put(
    State(state): State<Arc<AppState>>,
    Path(image_id): Path<String>,
    body: Body,
) -> Result<(), AppError> {
    let new_img_key = format!("{ELF_BUCKET_DIR}/{image_id}");
    if state
        .s3_client
        .object_exists(&new_img_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ImgAlreadyExists(image_id));
    }

    let body_bytes = to_bytes(body, MAX_UPLOAD_SIZE)
        .await
        .context("Failed to convert body to bytes")?;

    let comp_img_id = compute_image_id(&body_bytes)
        .context("Failed to compute image id")?
        .to_string();
    if comp_img_id != image_id {
        return Err(AppError::ImageIdMismatch(image_id, comp_img_id));
    }

    state
        .s3_client
        .write_buf_to_s3(&new_img_key, body_bytes.to_vec())
        .await
        .context("Failed to upload image to object store")?;

    Ok(())
}

pub(crate) const INPUT_UPLOAD_PATH: &str = "/inputs/upload";
async fn input_upload(
    State(state): State<Arc<AppState>>,
    Host(hostname): Host,
) -> Result<Json<UploadRes>, AppError> {
    let input_id = Uuid::new_v4();

    let new_img_key = format!("{INPUT_BUCKET_DIR}/{input_id}");
    if state
        .s3_client
        .object_exists(&new_img_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::InputAlreadyExists(input_id.to_string()));
    }

    Ok(Json(UploadRes {
        url: format!("http://{hostname}/inputs/upload/{input_id}"),
        uuid: input_id.to_string(),
    }))
}

pub(crate) const INPUT_UPLOAD_PUT_PATH: &str = "/inputs/upload/:input_id";
async fn input_upload_put(
    State(state): State<Arc<AppState>>,
    Path(input_id): Path<String>,
    body: Body,
) -> Result<(), AppError> {
    let new_input_key = format!("{INPUT_BUCKET_DIR}/{input_id}");
    if state
        .s3_client
        .object_exists(&new_input_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::InputAlreadyExists(input_id.to_string()));
    }

    // TODO: Support streaming uploads
    let body_bytes = to_bytes(body, MAX_UPLOAD_SIZE)
        .await
        .context("Failed to convert body to bytes")?;
    state
        .s3_client
        .write_buf_to_s3(&new_input_key, body_bytes.to_vec())
        .await
        .context("Failed to upload input to object store")?;

    Ok(())
}

pub(crate) const RECEIPT_UPLOAD_PATH: &str = "/receipts/upload";
async fn receipt_upload(
    State(state): State<Arc<AppState>>,
    Host(hostname): Host,
) -> Result<Json<UploadRes>, AppError> {
    let receipt_id = Uuid::new_v4();
    let new_receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{receipt_id}.bincode");
    if state
        .s3_client
        .object_exists(&new_receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::InputAlreadyExists(receipt_id.to_string()));
    }

    Ok(Json(UploadRes {
        url: format!("http://{hostname}/receipts/upload/{receipt_id}"),
        uuid: receipt_id.to_string(),
    }))
}

pub(crate) const RECEIPT_UPLOAD_PUT_PATH: &str = "/receipts/upload/:receipt_id";
async fn receipt_upload_put(
    State(state): State<Arc<AppState>>,
    Path(receipt_id): Path<String>,
    body: Body,
) -> Result<(), AppError> {
    let new_receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{receipt_id}.bincode");
    if state
        .s3_client
        .object_exists(&new_receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::InputAlreadyExists(receipt_id.to_string()));
    }

    // TODO: Support streaming uploads
    let body_bytes = to_bytes(body, MAX_UPLOAD_SIZE)
        .await
        .context("Failed to convert body to bytes")?;
    state
        .s3_client
        .write_buf_to_s3(&new_receipt_key, body_bytes.to_vec())
        .await
        .context("Failed to upload receipt to object store")?;

    Ok(())
}

// Stark routes

pub(crate) const STARK_PROVING_START_PATH: &str = "/sessions/create";
async fn prove_stark(
    State(state): State<Arc<AppState>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Json(stark_req): Json<ProofReq>,
) -> Result<Json<CreateSessRes>, AppError> {
    let job_id = state
        .worker_manager
        .create_stark_job(&stark_req, &api_key)
        .await
        .context("Failed to create new start job")?;

    Ok(Json(CreateSessRes {
        uuid: job_id.to_string(),
    }))
}

const STARK_STATUS_PATH: &str = "/sessions/status/:job_id";
async fn stark_status(
    State(state): State<Arc<AppState>>,
    Host(hostname): Host,
    Path(job_id): Path<Uuid>,
    ExtractApiKey(api_key): ExtractApiKey,
) -> Result<Json<SessionStatusRes>, AppError> {
    let job_id = job_id.to_string();

    let job_entry = state
        .db
        .get_job(&job_id)
        .await
        .context("Failed to lookup job in database")?;

    let status = state
        .worker_manager
        .get_stark_job_status(&api_key, &job_id)
        .await?;

    match status.status.as_ref() {
        "RUNNING" => Ok(Json(status)),
        "SUCCEEDED" => {
            if job_entry.state == JobState::Running {
                state
                    .db
                    .update_job_status(&job_id, JobState::Done)
                    .await
                    .context("Failed to update job status")?;

                let stats = status
                    .stats
                    .as_ref()
                    .context("Stark status missing stats")?;

                match job_entry.params {
                    JobParams::Stark(params) => {
                        let exec_stats = ExecStats {
                            image_id: params.image_id,
                            input_id: params.input_id,
                            cycle_count: stats.cycles as i32,
                            segments: stats.segments as i32,
                            total_cycles: stats.total_cycles as i32,
                        };

                        state
                            .db
                            .new_exec_stats(&exec_stats)
                            .await
                            .context("Failed to store exec stats")?;
                    }
                    JobParams::Snark(_) => {
                        return Err(AppError::InternalErr(anyhow!(
                            "Job is snark, expected stark"
                        )));
                    }
                }
            }

            Ok(Json(status))
        }
        "FAILED" => {
            if job_entry.state == JobState::Running {
                state
                    .db
                    .update_job_status(&job_id, JobState::Failed)
                    .await
                    .context("Failed to update job status")?;
            }

            Ok(Json(status))
        }
        status => Err(AppError::InternalErr(anyhow!(
            "unexpected job status: {status}"
        ))),
    }
}

const GET_STARK_PATH: &str = "/receipts/stark/receipt/:job_id";

async fn stark_download(
    State(state): State<Arc<AppState>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .s3_client
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .s3_client
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const RECEIPT_DOWNLOAD_PATH: &str = "/receipts/:job_id";
async fn receipt_download(
    State(state): State<Arc<AppState>>,
    Path(job_id): Path<Uuid>,
    Host(hostname): Host,
) -> Result<Json<ReceiptDownload>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .s3_client
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    Ok(Json(ReceiptDownload {
        url: format!("http://{hostname}/receipts/stark/receipt/{job_id}"),
    }))
}

const GET_JOURNAL_PATH: &str = "/sessions/exec_only_journal/:job_id";
async fn preflight_journal(
    State(state): State<Arc<AppState>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let journal_key = format!("{PREFLIGHT_JOURNALS_BUCKET_DIR}/{job_id}.bin");
    if !state
        .s3_client
        .object_exists(&journal_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .s3_client
        .read_buf_from_s3(&journal_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

// Snark routes

const SNARK_START_PATH: &str = "/snark/create";
async fn prove_groth16(
    State(state): State<Arc<AppState>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Json(start_req): Json<SnarkReq>,
) -> Result<Json<CreateSessRes>, AppError> {
    let job_id = state
        .worker_manager
        .create_groth16_job(&start_req, &api_key)
        .await
        .context("Failed to create new groth16 job")?;

    Ok(Json(CreateSessRes {
        uuid: job_id.to_string(),
    }))
}

const BLAKE3_GROTH16_START_PATH: &str = "/shrink_bitvm2/create";
async fn prove_blake3_groth16(
    State(state): State<Arc<AppState>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Json(snark_req): Json<SnarkReq>,
) -> Result<Json<CreateSessRes>, AppError> {
    let job_id = state
        .worker_manager
        .create_blake3_groth16_job(&snark_req, &api_key)
        .await
        .context("Failed to create new blake3_groth16 job")?;

    Ok(Json(CreateSessRes {
        uuid: job_id.to_string(),
    }))
}

const BLAKE3_GROTH16_STATUS_PATH: &str = "/shrink_bitvm2/status/:job_id";
async fn blake3_groth16_status(
    State(state): State<Arc<AppState>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Path(job_id): Path<Uuid>,
    Host(hostname): Host,
) -> Result<Json<SnarkStatusRes>, AppError> {
    let job_id = job_id.to_string();

    let job_entry = state
        .db
        .get_job(&job_id)
        .await
        .context("Failed to lookup job in database")?;

    let status = state
        .worker_manager
        .get_snark_job_status(&api_key, &job_id)
        .await
        .context("Failed to get job status")?;

    match status.status.as_ref() {
        "RUNNING" => Ok(Json(status)),
        "SUCCEEDED" => {
            if job_entry.state == JobState::Running {
                state
                    .db
                    .update_job_status(&job_id, JobState::Done)
                    .await
                    .context("Failed to update job status")?;
            }

            Ok(Json(status))
        }
        "FAILED" => {
            if job_entry.state == JobState::Running {
                state
                    .db
                    .update_job_status(&job_id, JobState::Failed)
                    .await
                    .context("Failed to update job status")?;
            }

            Ok(Json(status))
        }
        status => Err(AppError::InternalErr(anyhow!(
            "unexpected job status: {status}"
        ))),
    }
}

const SNARK_STATUS_PATH: &str = "/snark/status/:job_id";
async fn groth16_status(
    State(state): State<Arc<AppState>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Path(job_id): Path<Uuid>,
    Host(hostname): Host,
) -> Result<Json<SnarkStatusRes>, AppError> {
    let job_id = job_id.to_string();
    let job_entry = state
        .db
        .get_job(&job_id)
        .await
        .context("Failed to lookup job in database")?;

    let status = state
        .worker_manager
        .get_snark_job_status(&api_key, &job_id)
        .await
        .context("Failed to get job status")?;
    match status.status.as_ref() {
        "RUNNING" => Ok(Json(status)),
        "SUCCEEDED" => {
            if job_entry.state == JobState::Running {
                state
                    .db
                    .update_job_status(&job_id, JobState::Done)
                    .await
                    .context("Failed to update job status")?;
            }

            Ok(Json(status))
        }
        "FAILED" => {
            if job_entry.state == JobState::Running {
                state
                    .db
                    .update_job_status(&job_id, JobState::Failed)
                    .await
                    .context("Failed to update job status")?;
            }

            Ok(Json(status))
        }
        status => Err(AppError::InternalErr(anyhow!(
            "unexpected job status: {status}"
        ))),
    }
}

const GET_GROTH16_PATH: &str = "/receipts/groth16/receipt/:job_id";
async fn groth16_download(
    State(state): State<Arc<AppState>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{GROTH16_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .s3_client
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .s3_client
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const GET_BLAKE3_GROTH16_PATH: &str = "/receipts/shrink_bitvm2/receipt/:job_id";
async fn blake3_groth16_download(
    State(state): State<Arc<AppState>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{BLAKE3_GROTH16_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .s3_client
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .s3_client
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const GET_WORK_RECEIPT_PATH: &str = "/work-receipts/:receipt_id";
async fn get_work_receipt(
    State(state): State<Arc<AppState>>,
    Path(receipt_id): Path<String>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{WORK_RECEIPTS_BUCKET_DIR}/{receipt_id}.bincode");
    if !state
        .s3_client
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(receipt_id));
    }

    let receipt = state
        .s3_client
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const LIST_WORK_RECEIPTS_PATH: &str = "/work-receipts";
async fn list_work_receipts(
    State(state): State<Arc<AppState>>,
) -> Result<Json<WorkReceiptList>, AppError> {
    // List all objects in the work receipts bucket
    let objects = state
        .s3_client
        .list_objects(Some(WORK_RECEIPTS_BUCKET_DIR))
        .await
        .context("Failed to list work receipt objects")?;

    tracing::info!("Found {} objects in work receipts bucket", objects.len());
    let mut receipts = Vec::new();

    for object_key in objects {
        tracing::debug!("Processing object {}", object_key);
        // Extract the receipt ID from the object key
        // Object keys are in format: "work_receipts/{receipt_id}.bincode"
        if let Some(receipt_id) = object_key.strip_prefix(&format!("{WORK_RECEIPTS_BUCKET_DIR}/"))
            && receipt_id.ends_with(".bincode")
            && !receipt_id.ends_with("_povw.bincode")
        {
            let receipt_id = receipt_id.trim_end_matches(".bincode");

            // Try to extract POVW information from the stored receipt
            let mut povw_log_id = None;
            let mut povw_job_number = None;

            // First check if there's a metadata file (this should exist for all receipts)
            let metadata_key = format!("{WORK_RECEIPTS_BUCKET_DIR}/{receipt_id}_metadata.json");
            if let Ok(metadata_bytes) = state.s3_client.read_buf_from_s3(&metadata_key).await {
                if let Ok(metadata) = serde_json::from_slice::<serde_json::Value>(&metadata_bytes) {
                    povw_log_id = metadata
                        .get("povw_log_id")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());
                    povw_job_number = metadata
                        .get("povw_job_number")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());

                    tracing::debug!(
                        "Found metadata for {}: log_id={:?}, job_number={:?}",
                        receipt_id,
                        povw_log_id,
                        povw_job_number
                    );
                }
            } else {
                tracing::debug!("No metadata file found for receipt: {}", receipt_id);
            }

            // Check if there's a corresponding POVW receipt
            let povw_key = format!("{WORK_RECEIPTS_BUCKET_DIR}/{receipt_id}_povw.bincode");
            let has_povw_receipt = state
                .s3_client
                .object_exists(&povw_key)
                .await
                .unwrap_or(false);

            if has_povw_receipt {
                tracing::debug!("POVW receipt found for: {}", receipt_id);

                // If we don't have metadata but have a POVW receipt, try to extract from the receipt
                if povw_log_id.is_none() || povw_job_number.is_none() {
                    match state
                        .s3_client
                        .read_from_s3::<risc0_zkvm::GenericReceipt<
                            risc0_zkvm::WorkClaim<risc0_zkvm::ReceiptClaim>,
                        >>(&povw_key)
                        .await
                    {
                        Ok(_receipt) => {
                            tracing::debug!(
                                    "Successfully parsed POVW receipt for: {}",
                                    receipt_id
                                );
                            // For now, use receipt_id as fallback values
                            // TODO: Extract actual POVW metadata from receipt when available
                            if povw_log_id.is_none() {
                                povw_log_id = Some(receipt_id.to_string());
                            }
                            if povw_job_number.is_none() {
                                povw_job_number = Some(receipt_id.to_string());
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                    "Failed to parse POVW receipt for {}: {}",
                                    receipt_id,
                                    err
                                );
                            // Still mark as having POVW but without metadata
                            if povw_log_id.is_none() {
                                povw_log_id = Some(receipt_id.to_string());
                            }
                            if povw_job_number.is_none() {
                                povw_job_number = Some(receipt_id.to_string());
                            }
                        }
                    }
                }
            } else {
                tracing::debug!("No POVW receipt found for: {}", receipt_id);
            }

            receipts.push(WorkReceiptInfo {
                key: receipt_id.to_string(),
                povw_log_id,
                povw_job_number,
            });
        }
    }

    tracing::info!("Listed {} work receipts from bucket", receipts.len());
    Ok(Json(WorkReceiptList { receipts }))
}

// Health check endpoint for Docker Compose
pub(crate) const HEALTH_PATH: &str = "/health";
async fn health_check() -> StatusCode {
    StatusCode::OK
}

pub(crate) const GET_METRICS_PATH: &str = "/metrics";
async fn get_metrics(State(state): State<Arc<AppState>>) -> Result<String, AppError> {
    let mut buffer = String::new();

    encode(&mut buffer, &state.metrics.registry).unwrap();

    Ok(buffer)
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route(HEALTH_PATH, get(health_check))
        .route(IMAGE_UPLOAD_PATH, get(image_upload))
        .route(IMAGE_UPLOAD_PATH, put(image_upload_put))
        .route(INPUT_UPLOAD_PATH, get(input_upload))
        .route(INPUT_UPLOAD_PUT_PATH, put(input_upload_put))
        .route(RECEIPT_UPLOAD_PATH, get(receipt_upload))
        .route(RECEIPT_UPLOAD_PUT_PATH, put(receipt_upload_put))
        .route(STARK_PROVING_START_PATH, post(prove_stark))
        .route(STARK_STATUS_PATH, get(stark_status))
        .route(GET_STARK_PATH, get(stark_download))
        .route(RECEIPT_DOWNLOAD_PATH, get(receipt_download))
        .route(GET_JOURNAL_PATH, get(preflight_journal))
        .route(SNARK_START_PATH, post(prove_groth16))
        .route(SNARK_STATUS_PATH, get(groth16_status))
        .route(BLAKE3_GROTH16_START_PATH, post(prove_blake3_groth16))
        .route(BLAKE3_GROTH16_STATUS_PATH, get(blake3_groth16_status))
        .route(GET_GROTH16_PATH, get(groth16_download))
        .route(GET_BLAKE3_GROTH16_PATH, get(blake3_groth16_download))
        .route(GET_WORK_RECEIPT_PATH, get(get_work_receipt))
        .route(LIST_WORK_RECEIPTS_PATH, get(list_work_receipts))
        .route(GET_METRICS_PATH, get(get_metrics))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            capture_http_request_metrics,
        ))
        .with_state(state)
}
