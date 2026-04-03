use crate::api::errors::AppError;
use crate::api::rest_api::AppState;
use crate::db::types::WorkerId;
use crate::worker::WorkerConfig;
use crate::worker::api::BentoAPI;
use crate::worker_registry::{WorkerInfo, WorkerRegistryErr};
use anyhow::{Result, anyhow};
use axum::extract::{Path, State};
use axum::routing::{get, put};
use axum::{Json, Router};
use std::sync::Arc;

async fn register_worker<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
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

async fn deregister_worker<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(worker_id): Path<WorkerId>,
) -> Result<(), AppError> {
    let res = state.worker_registry.deregister_worker(&worker_id).await;

    match res {
        Ok(()) => Ok(()),
        Err(e) => Err(AppError::RegistrationErr(e)),
    }
}

async fn list_workers<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
) -> Result<Json<Vec<WorkerInfo>>, AppError> {
    match state.worker_registry.get_workers_info().await {
        Ok(infos) => Ok(Json(infos)),
        Err(e) => Err(AppError::InternalErr(anyhow!(e.to_string()))),
    }
}

async fn get_worker<B: BentoAPI>(
    State(state): State<Arc<AppState<B>>>,
    Path(worker_id): Path<WorkerId>,
) -> Result<Json<WorkerInfo>, AppError> {
    match state.worker_registry.get_worker_info(&worker_id).await {
        Ok(Some(r)) => Ok(Json(r)),
        Ok(None) => Err(AppError::RegistrationErr(
            WorkerRegistryErr::WorkerDoesNotExist(worker_id),
        )),
        Err(e) => Err(AppError::RegistrationErr(e)),
    }
}

pub fn router<B: BentoAPI>(state: Arc<AppState<B>>) -> Router {
    Router::new()
        .route("/workers", get(list_workers))
        .route(
            "/workers/:id",
            put(register_worker)
                .get(get_worker)
                .delete(deregister_worker),
        )
        .with_state(state)
}
