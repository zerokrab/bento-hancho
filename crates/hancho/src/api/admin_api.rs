use crate::api::capture_http_request_metrics;
use crate::api::rest_api::{AppError, AppState};
use crate::worker_manager::Worker;
use anyhow::{Context, Result};
use axum::extract::State;
use axum::routing::{get, put};
use axum::{Json, Router, middleware};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Debug, Deserialize)]
struct WorkerInfo {
    id: String,
    rest_api_url: String,
    taskdb_url: String,
}

pub const WORKER_REGISTER_PATH: &str = "/workers/register";

async fn register_worker(
    State(state): State<Arc<AppState>>,
    Json(worker_info): Json<WorkerInfo>,
) -> Result<(), AppError> {
    state
        .worker_manager
        .register_worker(
            &worker_info.id,
            &worker_info.rest_api_url,
            &worker_info.taskdb_url,
        )
        .await
        .context("Failed to register worker")?;

    Ok(())
}

pub const WORKER_STATUS_PATH: &str = "/workers/status";

async fn get_worker_statuses(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Worker>>, AppError> {
    let statuses = state.worker_manager.get_workers_job_statuses().await?;

    Ok(Json(statuses))
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route(WORKER_REGISTER_PATH, put(register_worker))
        .route(WORKER_STATUS_PATH, get(get_worker_statuses))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            capture_http_request_metrics,
        ))
        .with_state(state)
}
