use crate::api::errors::AppError;
use crate::api::rest_api::AppState;
use crate::db::types::WorkerId;
use crate::worker_registry::WorkerStats;
use crate::worker_registry::worker::WorkerConfig;
use anyhow::{Result, anyhow};
use axum::extract::{Path, State};
use axum::routing::{get, put};
use axum::{Json, Router};
use std::sync::Arc;

pub const WORKER_REGISTER_PATH: &str = "/workers/register/:worker_id";

async fn register_worker(
    State(state): State<Arc<AppState>>,
    Path(worker_id): Path<WorkerId>,
    Json(worker_config): Json<WorkerConfig>,
) -> Result<(), AppError> {
    let res = state
        .worker_registry
        .register_worker(&worker_id, &worker_config)
        .await;

    match res {
        Ok(()) => Ok(()),
        Err(e) => Err(AppError::RegistrationErr(e)),
    }
}

pub const WORKER_DEREGISTER_PATH: &str = "/workers/deregister/:worker_id";
async fn deregister_worker(
    State(state): State<Arc<AppState>>,
    Path(worker_id): Path<String>,
) -> Result<(), AppError> {
    let res = state.worker_registry.deregister_worker(&worker_id).await;

    match res {
        Ok(()) => Ok(()),
        Err(e) => Err(AppError::RegistrationErr(e)),
    }
}

pub const WORKER_STATS_PATH: &str = "/workers/stats";
async fn get_worker_statuses(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<WorkerStats>>, AppError> {
    match state.worker_registry.get_workers_stats().await {
        Ok(stats) => Ok(Json(stats)),
        Err(e) => Err(AppError::InternalErr(anyhow!(e.to_string()))),
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route(WORKER_REGISTER_PATH, put(register_worker))
        .route(WORKER_DEREGISTER_PATH, get(deregister_worker))
        .route(WORKER_STATS_PATH, get(get_worker_statuses))
        .with_state(state)
}
