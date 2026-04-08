use crate::api::errors::AppError;
use crate::api::rest_api::AppState;
use crate::db::types::WorkerId;
use crate::worker::WorkerConfig;
use crate::worker_registry::{WorkerInfo, WorkerRegistryErr};
use anyhow::{Result, anyhow};
use axum::extract::{Path, State};
use axum::routing::{get, put};
use axum::{Json, Router};
use std::sync::Arc;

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

async fn deregister_worker(
    State(state): State<Arc<AppState>>,
    Path(worker_id): Path<WorkerId>,
) -> Result<(), AppError> {
    let res = state.worker_registry.deregister_worker(&worker_id).await;

    match res {
        Ok(()) => Ok(()),
        Err(e) => Err(AppError::RegistrationErr(e)),
    }
}

async fn list_workers(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<WorkerInfo>>, AppError> {
    match state.worker_registry.get_workers_info().await {
        Ok(infos) => Ok(Json(infos)),
        Err(e) => Err(AppError::InternalErr(anyhow!(e.to_string()))),
    }
}

async fn get_worker(
    State(state): State<Arc<AppState>>,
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

pub fn router(state: Arc<AppState>) -> Router {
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

#[cfg(test)]
mod tests {
    use crate::api::rest_api::HEALTH_PATH;
    use crate::api::{AppState, capture_http_request_metrics, rest_api, worker_api};
    use crate::db::HanchoSQLiteDB;
    use crate::db::types::WorkerId;
    use crate::metrics::Metrics;
    use crate::metrics::api::RequestLabels;
    use crate::request_queue::RequestQueue;
    use crate::test_helpers::bento_api_mock::MockBentoApiFactory;
    use crate::test_helpers::init_logger;
    use crate::worker::WorkerConfig;
    use crate::worker_registry::WorkerRegistry;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use sqlx::SqlitePool;
    use std::sync::Arc;
    use tower::util::ServiceExt;

    async fn setup_stack(
        pool: SqlitePool,
    ) -> anyhow::Result<(Arc<HanchoSQLiteDB>, Arc<WorkerRegistry>, Arc<RequestQueue>)> {
        let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

        let (queue_tx, queue_rx) = tokio::sync::mpsc::channel(100);
        let (registry_tx, registry_rx) = tokio::sync::mpsc::channel(100);

        let worker_registry: Arc<WorkerRegistry> = Arc::new(
            WorkerRegistry::new(
                db.clone(),
                1,
                2.0,
                queue_tx,
                None,
                Arc::new(MockBentoApiFactory),
            )
            .await?,
        );
        let job_queue = Arc::new(RequestQueue::new(db.clone(), registry_tx, 3));

        job_queue.clone().start_monitor(queue_rx);
        worker_registry.clone().start_monitor(registry_rx);

        Ok((db, worker_registry, job_queue))
    }

    async fn test_app(
        job_queue: Arc<RequestQueue>,
        worker_registry: Arc<WorkerRegistry>,
    ) -> axum::Router {
        let metrics = Arc::new(Metrics::new());
        let state = AppState::new_for_test(job_queue, worker_registry, metrics).await;
        rest_api::router(state.clone()).merge(worker_api::router(state))
    }

    async fn test_app_with_metrics_middleware(
        job_queue: Arc<RequestQueue>,
        worker_registry: Arc<WorkerRegistry>,
        metrics: Arc<Metrics>,
    ) -> axum::Router {
        let state = AppState::new_for_test(job_queue, worker_registry, metrics).await;
        rest_api::router(state.clone())
            .merge(worker_api::router(state.clone()))
            .layer(axum::middleware::from_fn_with_state(
                state,
                capture_http_request_metrics,
            ))
    }

    #[sqlx::test]
    async fn worker_crud_flow(pool: SqlitePool) -> anyhow::Result<()> {
        init_logger();
        let (_db, registry, queue) = setup_stack(pool).await?;
        let router = test_app(queue, registry).await;

        let wid: WorkerId = "handler-test-worker".into();
        let cfg = WorkerConfig {
            api_url: "http://bento".into(),
            taskdb_url: "postgresql://x".into(),
            max_cycles: 1000,
        };

        let res = router
            .clone()
            .into_service()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/workers/{wid}"))
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&cfg)?))?,
            )
            .await?;
        assert_eq!(res.status(), StatusCode::OK);

        let res = router
            .clone()
            .into_service()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/workers")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = res.into_body().collect().await?.to_bytes();
        let list: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert!(list.is_array());

        let res = router
            .clone()
            .into_service()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/workers/{wid}"))
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(res.status(), StatusCode::OK);

        let res = router
            .clone()
            .into_service()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/workers/{wid}"))
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(res.status(), StatusCode::OK);

        let res = router
            .clone()
            .into_service()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/workers/missing-worker-id")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        let res = router
            .into_service()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/workers/missing-worker-id")
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        Ok(())
    }

    #[sqlx::test]
    async fn capture_http_request_metrics_increments_counter(
        pool: SqlitePool,
    ) -> anyhow::Result<()> {
        init_logger();
        let (_db, registry, queue) = setup_stack(pool).await?;
        let metrics = Arc::new(Metrics::new());
        let app = test_app_with_metrics_middleware(queue, registry, metrics.clone())
            .await
            .into_service();

        let labels = RequestLabels {
            method: "GET".into(),
            path: HEALTH_PATH.to_string(),
            status: 200,
        };
        assert_eq!(
            metrics.api.http_request_totals.get_or_create(&labels).get(),
            0
        );

        let res = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(HEALTH_PATH)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(res.status(), StatusCode::OK);

        assert_eq!(
            metrics.api.http_request_totals.get_or_create(&labels).get(),
            1
        );
        Ok(())
    }
}
