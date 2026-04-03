pub use crate::api::AppState;
use crate::api::errors::AppError;
use crate::db::types::JobStatus;
use crate::worker::api::BentoAPI;
use crate::worker_registry::WorkerRegistryErr;
use anyhow::{Context, Result, anyhow};
use axum::{
    Json, Router, async_trait,
    body::{Body, to_bytes},
    extract::{FromRequestParts, Host, Path, State},
    http::{StatusCode, request::Parts},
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
use uuid::Uuid;
use workflow_common::CompressType;
use workflow_common::s3::{
    BLAKE3_GROTH16_BUCKET_DIR, ELF_BUCKET_DIR, GROTH16_BUCKET_DIR, INPUT_BUCKET_DIR,
    PREFLIGHT_JOURNALS_BUCKET_DIR, RECEIPT_BUCKET_DIR, STARK_BUCKET_DIR, WORK_RECEIPTS_BUCKET_DIR,
};

/// Rewrites the scheme+host of `url` to `external_base`, preserving path/query/fragment.
/// Returns the original URL unchanged if `external_base` is `None` or parsing fails.
fn rewrite_s3_url(url: Option<String>, external_base: Option<&url::Url>) -> Option<String> {
    let url = url?;
    let Some(base) = external_base else {
        return Some(url);
    };

    let parsed = match url::Url::parse(&url) {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!("Failed to parse S3 URL for rewriting (returning original): {e}");
            return Some(url);
        }
    };

    let mut rewritten = base.clone();
    rewritten.set_path(parsed.path());
    rewritten.set_query(parsed.query());
    rewritten.set_fragment(parsed.fragment());

    Some(rewritten.to_string())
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

/// Returns the receipt base id (without `.bincode`) for a work-receipt object key, or `None` if the
/// key should be skipped (wrong prefix, not a receipt object, or `_povw.bincode` sidecar).
pub(crate) fn work_receipt_base_id_from_key<'a>(
    object_key: &'a str,
    bucket_prefix: &str,
) -> Option<&'a str> {
    let rid = object_key.strip_prefix(&format!("{bucket_prefix}/"))?;
    if !rid.ends_with(".bincode") || rid.ends_with("_povw.bincode") {
        return None;
    }
    Some(rid.trim_end_matches(".bincode"))
}

/// Pure POVW metadata enrichment for `/work-receipts` listing.
pub(crate) fn parse_work_receipt_list_entry(
    object_key: &str,
    bucket_prefix: &str,
    metadata_json: Option<&[u8]>,
    has_povw_receipt: bool,
) -> Option<WorkReceiptInfo> {
    let receipt_id = object_key.strip_prefix(&format!("{bucket_prefix}/"))?;
    if !receipt_id.ends_with(".bincode") || receipt_id.ends_with("_povw.bincode") {
        return None;
    }
    let receipt_id = receipt_id.trim_end_matches(".bincode");

    let mut povw_log_id = None;
    let mut povw_job_number = None;

    if let Some(bytes) = metadata_json {
        if let Ok(metadata) = serde_json::from_slice::<serde_json::Value>(bytes) {
            povw_log_id = metadata
                .get("povw_log_id")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            povw_job_number = metadata
                .get("povw_job_number")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
        }
    }

    if has_povw_receipt && (povw_log_id.is_none() || povw_job_number.is_none()) {
        if povw_log_id.is_none() {
            povw_log_id = Some(receipt_id.to_string());
        }
        if povw_job_number.is_none() {
            povw_job_number = Some(receipt_id.to_string());
        }
    }

    Some(WorkReceiptInfo {
        key: receipt_id.to_string(),
        povw_log_id,
        povw_job_number,
    })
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

// TODO: Add authn/z to get a userID
const USER_ID: &str = "default_user";
// No limit on upload size given API is trusted.
const MAX_UPLOAD_SIZE: usize = usize::MAX;

pub(crate) const IMAGE_UPLOAD_PATH: &str = "/images/upload/:image_id";
async fn image_upload<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(image_id): Path<String>,
    Host(hostname): Host,
) -> Result<Json<ImgUploadRes>, AppError> {
    let new_img_key = format!("{ELF_BUCKET_DIR}/{image_id}");
    if state
        .require_s3()?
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

async fn image_upload_put<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(image_id): Path<String>,
    body: Body,
) -> Result<(), AppError> {
    let new_img_key = format!("{ELF_BUCKET_DIR}/{image_id}");
    if state
        .require_s3()?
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
        .require_s3()?
        .write_buf_to_s3(&new_img_key, body_bytes.to_vec())
        .await
        .context("Failed to upload image to object store")?;

    Ok(())
}

pub(crate) const INPUT_UPLOAD_PATH: &str = "/inputs/upload";
async fn input_upload<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Host(hostname): Host,
) -> Result<Json<UploadRes>, AppError> {
    let input_id = Uuid::new_v4();

    let new_img_key = format!("{INPUT_BUCKET_DIR}/{input_id}");
    if state
        .require_s3()?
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
async fn input_upload_put<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(input_id): Path<String>,
    body: Body,
) -> Result<(), AppError> {
    let new_input_key = format!("{INPUT_BUCKET_DIR}/{input_id}");
    if state
        .require_s3()?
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
        .require_s3()?
        .write_buf_to_s3(&new_input_key, body_bytes.to_vec())
        .await
        .context("Failed to upload input to object store")?;

    Ok(())
}

pub(crate) const RECEIPT_UPLOAD_PATH: &str = "/receipts/upload";
async fn receipt_upload<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Host(hostname): Host,
) -> Result<Json<UploadRes>, AppError> {
    let receipt_id = Uuid::new_v4();
    let new_receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{receipt_id}.bincode");
    if state
        .require_s3()?
        .object_exists(&new_receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptAlreadyExists(receipt_id.to_string()));
    }

    Ok(Json(UploadRes {
        url: format!("http://{hostname}/receipts/upload/{receipt_id}"),
        uuid: receipt_id.to_string(),
    }))
}

pub(crate) const RECEIPT_UPLOAD_PUT_PATH: &str = "/receipts/upload/:receipt_id";
async fn receipt_upload_put<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(receipt_id): Path<String>,
    body: Body,
) -> Result<(), AppError> {
    let new_receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{receipt_id}.bincode");
    if state
        .require_s3()?
        .object_exists(&new_receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptAlreadyExists(receipt_id.to_string()));
    }

    // TODO: Support streaming uploads
    let body_bytes = to_bytes(body, MAX_UPLOAD_SIZE)
        .await
        .context("Failed to convert body to bytes")?;
    state
        .require_s3()?
        .write_buf_to_s3(&new_receipt_key, body_bytes.to_vec())
        .await
        .context("Failed to upload receipt to object store")?;

    Ok(())
}

// Stark routes

pub(crate) const STARK_PROVING_START_PATH: &str = "/sessions/create";
async fn prove_stark<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Json(stark_req): Json<ProofReq>,
) -> Result<Json<CreateSessRes>, AppError> {
    if !state
        .worker_registry
        .has_online_worker()
        .await
        .map_err(AppError::RegistrationErr)?
    {
        return Err(AppError::RegistrationErr(
            WorkerRegistryErr::NoWorkersOnline,
        ));
    }
    let job_id = state
        .job_queue
        .create_stark_request(&stark_req, &api_key)
        .await
        .context("Failed to create new start job")?;

    Ok(Json(CreateSessRes {
        uuid: job_id.to_string(),
    }))
}

const STARK_STATUS_PATH: &str = "/sessions/status/:job_id";
async fn stark_status<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Host(_hostname): Host,
    Path(job_id): Path<Uuid>,
    ExtractApiKey(_api_key): ExtractApiKey,
) -> Result<Json<SessionStatusRes>, AppError> {
    let job_id = job_id.to_string();

    let status = state.job_queue.get_request_status(&job_id).await?;

    if let JobStatus::Stark {
        status,
        receipt_url,
        error_msg,
        state: job_state,
        elapsed_time,
        stats,
    } = status
    {
        let receipt_url = rewrite_s3_url(receipt_url, state.s3_external_url.as_ref());
        Ok(Json(SessionStatusRes {
            status: status.to_string(),
            receipt_url,
            error_msg,
            state: job_state,
            elapsed_time,
            stats: stats.map(|s| bonsai_sdk::responses::SessionStats {
                segments: s.segments,
                total_cycles: s.total_cycles,
                cycles: s.cycles,
            }),
        }))
    } else {
        Err(AppError::InternalErr(anyhow!("Job is not a stark job")))
    }
}

const GET_STARK_PATH: &str = "/receipts/stark/receipt/:job_id";

async fn stark_download<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .require_s3()?
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .require_s3()?
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const RECEIPT_DOWNLOAD_PATH: &str = "/receipts/:job_id";
async fn receipt_download<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(job_id): Path<Uuid>,
    Host(hostname): Host,
) -> Result<Json<ReceiptDownload>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{STARK_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .require_s3()?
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
async fn preflight_journal<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let journal_key = format!("{PREFLIGHT_JOURNALS_BUCKET_DIR}/{job_id}.bin");
    if !state
        .require_s3()?
        .object_exists(&journal_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .require_s3()?
        .read_buf_from_s3(&journal_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

// Snark routes

pub(crate) const SNARK_START_PATH: &str = "/snark/create";
async fn prove_groth16<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Json(start_req): Json<SnarkReq>,
) -> Result<Json<CreateSessRes>, AppError> {
    if !state
        .worker_registry
        .has_online_worker()
        .await
        .map_err(AppError::RegistrationErr)?
    {
        return Err(AppError::RegistrationErr(
            WorkerRegistryErr::NoWorkersOnline,
        ));
    }
    let job_id = state
        .job_queue
        .create_snark_request(&start_req, CompressType::Groth16, &api_key)
        .await
        .context("Failed to create new groth16 job")?;

    Ok(Json(CreateSessRes {
        uuid: job_id.to_string(),
    }))
}

pub(crate) const BLAKE3_GROTH16_START_PATH: &str = "/shrink_bitvm2/create";
async fn prove_blake3_groth16<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    ExtractApiKey(api_key): ExtractApiKey,
    Json(snark_req): Json<SnarkReq>,
) -> Result<Json<CreateSessRes>, AppError> {
    if !state
        .worker_registry
        .has_online_worker()
        .await
        .map_err(AppError::RegistrationErr)?
    {
        return Err(AppError::RegistrationErr(
            WorkerRegistryErr::NoWorkersOnline,
        ));
    }
    let job_id = state
        .job_queue
        .create_snark_request(&snark_req, CompressType::Blake3Groth16, &api_key)
        .await
        .context("Failed to create new blake3_groth16 job")?;

    Ok(Json(CreateSessRes {
        uuid: job_id.to_string(),
    }))
}

const BLAKE3_GROTH16_STATUS_PATH: &str = "/shrink_bitvm2/status/:job_id";
async fn blake3_groth16_status<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    ExtractApiKey(_api_key): ExtractApiKey,
    Path(job_id): Path<Uuid>,
    Host(_hostname): Host,
) -> Result<Json<SnarkStatusRes>, AppError> {
    let job_id = job_id.to_string();

    let status = state
        .job_queue
        .get_request_status(&job_id)
        .await
        .context("Failed to get job status")?;

    if let JobStatus::Snark {
        status,
        output,
        error_msg,
    } = status
    {
        let output = rewrite_s3_url(output, state.s3_external_url.as_ref());
        Ok(Json(SnarkStatusRes {
            status: status.to_string(),
            output,
            error_msg,
        }))
    } else {
        Err(AppError::InternalErr(anyhow!("Job is not a snark job")))
    }
}

const SNARK_STATUS_PATH: &str = "/snark/status/:job_id";
async fn groth16_status<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    ExtractApiKey(_api_key): ExtractApiKey,
    Path(job_id): Path<Uuid>,
    Host(_hostname): Host,
) -> Result<Json<SnarkStatusRes>, AppError> {
    let job_id = job_id.to_string();

    let status = state
        .job_queue
        .get_request_status(&job_id)
        .await
        .context("Failed to get job status")?;

    if let JobStatus::Snark {
        status,
        output,
        error_msg,
    } = status
    {
        let output = rewrite_s3_url(output, state.s3_external_url.as_ref());
        Ok(Json(SnarkStatusRes {
            status: status.to_string(),
            output,
            error_msg,
        }))
    } else {
        Err(AppError::InternalErr(anyhow!("Job is not a snark job")))
    }
}

const GET_GROTH16_PATH: &str = "/receipts/groth16/receipt/:job_id";
async fn groth16_download<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{GROTH16_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .require_s3()?
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .require_s3()?
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const GET_BLAKE3_GROTH16_PATH: &str = "/receipts/shrink_bitvm2/receipt/:job_id";
async fn blake3_groth16_download<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(job_id): Path<Uuid>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{RECEIPT_BUCKET_DIR}/{BLAKE3_GROTH16_BUCKET_DIR}/{job_id}.bincode");
    if !state
        .require_s3()?
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(job_id.to_string()));
    }

    let receipt = state
        .require_s3()?
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const GET_WORK_RECEIPT_PATH: &str = "/work-receipts/:receipt_id";
async fn get_work_receipt<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(receipt_id): Path<String>,
) -> Result<Vec<u8>, AppError> {
    let receipt_key = format!("{WORK_RECEIPTS_BUCKET_DIR}/{receipt_id}.bincode");
    if !state
        .require_s3()?
        .object_exists(&receipt_key)
        .await
        .context("Failed to check if object exists")?
    {
        return Err(AppError::ReceiptMissing(receipt_id));
    }

    let receipt = state
        .require_s3()?
        .read_buf_from_s3(&receipt_key)
        .await
        .context("Failed to read from object store")?;

    Ok(receipt)
}

const LIST_WORK_RECEIPTS_PATH: &str = "/work-receipts";
async fn list_work_receipts<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
) -> Result<Json<WorkReceiptList>, AppError> {
    let s3 = state.require_s3()?;
    let objects = s3
        .list_objects(Some(WORK_RECEIPTS_BUCKET_DIR))
        .await
        .context("Failed to list work receipt objects")?;

    tracing::info!("Found {} objects in work receipts bucket", objects.len());
    let mut receipts = Vec::new();

    for object_key in objects {
        tracing::debug!("Processing object {}", object_key);
        let Some(base_id) = work_receipt_base_id_from_key(&object_key, WORK_RECEIPTS_BUCKET_DIR)
        else {
            continue;
        };

        let metadata_key = format!("{WORK_RECEIPTS_BUCKET_DIR}/{base_id}_metadata.json");
        let metadata_bytes = s3.read_buf_from_s3(&metadata_key).await.ok();
        let povw_key = format!("{WORK_RECEIPTS_BUCKET_DIR}/{base_id}_povw.bincode");
        let has_povw_receipt = s3.object_exists(&povw_key).await.unwrap_or(false);

        if let Some(info) = parse_work_receipt_list_entry(
            &object_key,
            WORK_RECEIPTS_BUCKET_DIR,
            metadata_bytes.as_deref(),
            has_povw_receipt,
        ) {
            tracing::debug!(
                "Work receipt entry {}: povw_log_id={:?}, povw_job_number={:?}",
                info.key,
                info.povw_log_id,
                info.povw_job_number
            );
            receipts.push(info);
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
async fn get_metrics<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
) -> Result<String, AppError> {
    state.worker_registry.sync_metrics(&state.metrics).await;
    state.job_queue.sync_metrics(&state.metrics).await;

    let mut buffer = String::new();

    encode(&mut buffer, &state.metrics.registry).unwrap();

    Ok(buffer)
}

pub fn router<B: BentoAPI>(state: Arc<AppState<B>>) -> Router {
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
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::{parse_work_receipt_list_entry, rewrite_s3_url, work_receipt_base_id_from_key};
    use workflow_common::s3::WORK_RECEIPTS_BUCKET_DIR;

    fn base_url(s: &str) -> url::Url {
        url::Url::parse(s).expect("test base URL must be valid")
    }

    #[test]
    fn happy_path_rewrites_scheme_host_preserves_path_and_query() {
        let internal =
            Some("http://10.0.0.5:9000/receipts/stark/receipt/abc.bincode?foo=bar".to_string());
        let base = base_url("https://s3.example.com");
        let result = rewrite_s3_url(internal, Some(&base));
        assert_eq!(
            result,
            Some("https://s3.example.com/receipts/stark/receipt/abc.bincode?foo=bar".to_string())
        );
    }

    #[test]
    fn url_none_returns_none() {
        let base = base_url("https://s3.example.com");
        let result = rewrite_s3_url(None, Some(&base));
        assert_eq!(result, None);
    }

    #[test]
    fn external_base_none_returns_original_url_unchanged() {
        let original = Some("http://10.0.0.5:9000/receipts/stark/receipt/abc.bincode".to_string());
        let result = rewrite_s3_url(original.clone(), None);
        assert_eq!(result, original);
    }

    #[test]
    fn malformed_input_url_returns_original_unchanged() {
        let malformed = Some("not a url at all :::".to_string());
        let base = base_url("https://s3.example.com");
        let result = rewrite_s3_url(malformed.clone(), Some(&base));
        assert_eq!(result, malformed);
    }

    #[test]
    fn fragment_is_preserved() {
        let internal = Some("http://10.0.0.5:9000/path/to/file#section1".to_string());
        let base = base_url("https://s3.example.com");
        let result = rewrite_s3_url(internal, Some(&base));
        assert_eq!(
            result,
            Some("https://s3.example.com/path/to/file#section1".to_string())
        );
    }

    #[test]
    fn povw_metadata_json_populates_ids() {
        let meta = r#"{"povw_log_id":"log1","povw_job_number":"42"}"#;
        let key = format!("{WORK_RECEIPTS_BUCKET_DIR}/rid.bincode");
        let info = parse_work_receipt_list_entry(
            &key,
            WORK_RECEIPTS_BUCKET_DIR,
            Some(meta.as_bytes()),
            false,
        )
        .expect("entry");
        assert_eq!(info.key, "rid");
        assert_eq!(info.povw_log_id.as_deref(), Some("log1"));
        assert_eq!(info.povw_job_number.as_deref(), Some("42"));
    }

    #[test]
    fn povw_no_metadata_but_povw_receipt_falls_back_to_receipt_id() {
        let key = format!("{WORK_RECEIPTS_BUCKET_DIR}/rid.bincode");
        let info = parse_work_receipt_list_entry(&key, WORK_RECEIPTS_BUCKET_DIR, None, true)
            .expect("entry");
        assert_eq!(info.key, "rid");
        assert_eq!(info.povw_log_id.as_deref(), Some("rid"));
        assert_eq!(info.povw_job_number.as_deref(), Some("rid"));
    }

    #[test]
    fn povw_no_metadata_no_povw_empty_optional_fields() {
        let key = format!("{WORK_RECEIPTS_BUCKET_DIR}/rid.bincode");
        let info = parse_work_receipt_list_entry(&key, WORK_RECEIPTS_BUCKET_DIR, None, false)
            .expect("entry");
        assert_eq!(info.key, "rid");
        assert!(info.povw_log_id.is_none());
        assert!(info.povw_job_number.is_none());
    }

    #[test]
    fn povw_povw_sidecar_key_excluded() {
        let key = format!("{WORK_RECEIPTS_BUCKET_DIR}/abc_povw.bincode");
        assert!(work_receipt_base_id_from_key(&key, WORK_RECEIPTS_BUCKET_DIR).is_none());
        assert!(
            parse_work_receipt_list_entry(&key, WORK_RECEIPTS_BUCKET_DIR, None, false).is_none()
        );
    }

    #[test]
    fn povw_wrong_prefix_skipped() {
        assert!(
            work_receipt_base_id_from_key("other_bucket/x.bincode", WORK_RECEIPTS_BUCKET_DIR)
                .is_none()
        );
        assert!(
            parse_work_receipt_list_entry(
                "other_bucket/x.bincode",
                WORK_RECEIPTS_BUCKET_DIR,
                None,
                false
            )
            .is_none()
        );
    }

    #[test]
    fn povw_wrong_suffix_not_bincode_skipped() {
        let key = format!("{WORK_RECEIPTS_BUCKET_DIR}/not-a-receipt");
        assert!(work_receipt_base_id_from_key(&key, WORK_RECEIPTS_BUCKET_DIR).is_none());
        assert!(
            parse_work_receipt_list_entry(&key, WORK_RECEIPTS_BUCKET_DIR, None, false).is_none()
        );
    }
}
