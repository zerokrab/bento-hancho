use crate::api::rest_api::{AppError, AppState};
use crate::worker_manager::Worker;
use anyhow::{Context, Result};
use axum::extract::State;
use axum::routing::{get, put};
use axum::{Json, Router};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Debug, Deserialize)]
struct WorkerInfo {
    id: String,
    rest_api: String,
    taskdb: String,
}

const WORKER_REGISTER_PATH: &str = "/workers/register";

async fn register_worker(
    State(state): State<Arc<AppState>>,
    Json(worker_info): Json<WorkerInfo>,
) -> Result<(), AppError> {
    let _ = state
        .worker_manager
        .register_worker(&worker_info.id, &worker_info.rest_api, &worker_info.taskdb)
        .await
        .context("Failed to register worker")?;

    Ok(())
}

const WORKER_STATUS_PATH: &str = "/workers/status";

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
        .with_state(state)
}
