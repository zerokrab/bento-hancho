use std::sync::Arc;
use anyhow::Result;
use axum::extract::State;
use axum::{Json, Router};
use axum::routing::{get, post, put};
use bonsai_sdk::responses::{CreateSessRes, SnarkReq};
use serde::{Deserialize, Serialize};
use url::Url;
use crate::api::rest_api::{AppError, AppState, ExtractApiKey};
use crate::worker_manager::WorkerState;

#[derive(Debug, Deserialize)]
struct WorkerInfo {
    id: String,
    rest_api: Url,
    taskdb: Url
}

#[derive(Debug, Serialize)]
struct RegisterResponse {
    slot_id: i32
}

const WORKER_REGISTER_PATH: &str = "/workers/register";

async fn register_worker(
    State(state): State<Arc<AppState>>,
    Json(worker_info): Json<WorkerInfo>,
) -> Result<Json<RegisterResponse>, AppError> {
    let slot_id = state.worker_manager.register_worker(worker_info.id, worker_info.rest_api, worker_info.taskdb).await?;

    Ok(Json(RegisterResponse { slot_id }))
}

const WORKER_STATUS_PATH: &str = "/workers/status";

async fn get_worker_status(State(state): State<Arc<AppState>>) -> Result<Json<Vec<WorkerState>>, AppError>{
    let status = state.worker_manager.get_workers_status().await?;

    Ok(Json(status))
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route(WORKER_REGISTER_PATH, put(register_worker))
        .route(WORKER_STATUS_PATH, get(get_worker_status))
        .with_state(state)
}