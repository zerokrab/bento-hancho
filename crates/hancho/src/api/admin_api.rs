use crate::api::rest_api::{AppError, AppState};
use crate::db::HanchoSQLiteDB;
use crate::worker_registry::worker::{Worker, WorkerConfig};
use anyhow::{Context, Result};
use axum::extract::State;
use axum::routing::{get, put};
use axum::{Json, Router};
use std::sync::Arc;

pub const WORKER_REGISTER_PATH: &str = "/workers/register";

async fn register_worker(
    State(state): State<Arc<AppState>>,
    Json(worker_config): Json<WorkerConfig>,
) -> Result<(), AppError> {
    state
        .worker_registry
        .register_worker(&worker_config)
        .await
        .context("Failed to register worker")?;

    Ok(())
}

pub const WORKER_STATUS_PATH: &str = "/workers/status";
async fn get_worker_statuses(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Worker<HanchoSQLiteDB>>>, AppError> {
    let workers = state.worker_registry.get_all_workers().await;

    Ok(Json(workers))
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route(WORKER_REGISTER_PATH, put(register_worker))
        .route(WORKER_STATUS_PATH, get(get_worker_statuses))
        .with_state(state)
}
