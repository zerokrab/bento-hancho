//! Axum handler tests (no live S3 — uses [`crate::api::AppState::new_for_test`]).
use crate::api::AppState;
use crate::api::capture_http_request_metrics;
use crate::api::errors::AppError;
use crate::api::rest_api::{
    self, BLAKE3_GROTH16_START_PATH, HEALTH_PATH, SNARK_START_PATH, STARK_PROVING_START_PATH,
};
use crate::api::worker_api;
use crate::db::HanchoSQLiteDB;
use crate::db::types::WorkerId;
use crate::job_queue::JobQueue;
use crate::metrics::Metrics;
use crate::metrics::api::RequestLabels;
use crate::test_helpers::bento_api_mock::MockBentoClient;
use crate::test_helpers::init_logger;
use crate::worker::WorkerConfig;
use crate::worker_registry::WorkerRegistry;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use bonsai_sdk::responses::{ProofReq, SnarkReq};
use http_body_util::BodyExt;
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

async fn setup_stack(
    pool: SqlitePool,
) -> anyhow::Result<(
    Arc<HanchoSQLiteDB>,
    Arc<WorkerRegistry<MockBentoClient>>,
    Arc<JobQueue>,
)> {
    let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

    let (queue_tx, queue_rx) = tokio::sync::mpsc::channel(100);
    let (registry_tx, registry_rx) = tokio::sync::mpsc::channel(100);

    let worker_registry = Arc::new(WorkerRegistry::new(db.clone(), 1, 2.0, queue_tx, None).await?);
    let job_queue = Arc::new(JobQueue::new(db.clone(), registry_tx, 3));

    job_queue.clone().start_monitor(queue_rx);
    worker_registry.clone().start_monitor(registry_rx);

    Ok((db, worker_registry, job_queue))
}

fn test_app(
    job_queue: Arc<JobQueue>,
    worker_registry: Arc<WorkerRegistry<MockBentoClient>>,
) -> axum::Router {
    let metrics = Arc::new(Metrics::new());
    let state = AppState::new_for_test(job_queue, worker_registry, metrics);
    rest_api::router(state.clone()).merge(worker_api::router(state))
}

fn test_app_with_metrics_middleware(
    job_queue: Arc<JobQueue>,
    worker_registry: Arc<WorkerRegistry<MockBentoClient>>,
    metrics: Arc<Metrics>,
) -> axum::Router {
    let state = AppState::new_for_test(job_queue, worker_registry, metrics);
    rest_api::router(state.clone())
        .merge(worker_api::router(state.clone()))
        .layer(axum::middleware::from_fn_with_state(
            state,
            capture_http_request_metrics,
        ))
}

#[sqlx::test]
async fn prove_stark_no_workers_returns_503(pool: SqlitePool) -> anyhow::Result<()> {
    init_logger();
    let (_db, registry, queue) = setup_stack(pool).await?;
    let app = test_app(queue, registry).into_service();

    let body = serde_json::to_vec(&ProofReq {
        img: "".into(),
        input: "".into(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    })?;

    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(STARK_PROVING_START_PATH)
                .header("content-type", "application/json")
                .body(Body::from(body))?,
        )
        .await?;

    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

#[sqlx::test]
async fn prove_groth16_no_workers_returns_503(pool: SqlitePool) -> anyhow::Result<()> {
    init_logger();
    let (_db, registry, queue) = setup_stack(pool).await?;
    let app = test_app(queue, registry).into_service();

    let body = serde_json::to_vec(&SnarkReq {
        session_id: "".into(),
    })?;

    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(SNARK_START_PATH)
                .header("content-type", "application/json")
                .body(Body::from(body))?,
        )
        .await?;

    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

#[sqlx::test]
async fn prove_blake3_groth16_no_workers_returns_503(pool: SqlitePool) -> anyhow::Result<()> {
    init_logger();
    let (_db, registry, queue) = setup_stack(pool).await?;
    let app = test_app(queue, registry).into_service();

    let body = serde_json::to_vec(&SnarkReq {
        session_id: "".into(),
    })?;

    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(BLAKE3_GROTH16_START_PATH)
                .header("content-type", "application/json")
                .body(Body::from(body))?,
        )
        .await?;

    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    Ok(())
}

#[sqlx::test]
async fn health_check_ok(pool: SqlitePool) -> anyhow::Result<()> {
    init_logger();
    let (_db, registry, queue) = setup_stack(pool).await?;
    let app = test_app(queue, registry).into_service();

    let res = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(HEALTH_PATH)
                .body(Body::empty())?,
        )
        .await?;

    assert_eq!(res.status(), StatusCode::OK);
    Ok(())
}

#[sqlx::test]
async fn worker_crud_flow(pool: SqlitePool) -> anyhow::Result<()> {
    init_logger();
    let (_db, registry, queue) = setup_stack(pool).await?;
    let router = test_app(queue, registry);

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
async fn require_s3_returns_internal_when_not_configured(pool: SqlitePool) -> anyhow::Result<()> {
    init_logger();
    let (_db, registry, queue) = setup_stack(pool).await?;
    let metrics = Arc::new(Metrics::new());
    let state = AppState::new_for_test(queue, registry, metrics);
    let err = match state.require_s3() {
        Ok(_) => panic!("expected require_s3 to fail without S3"),
        Err(e) => e,
    };
    assert!(matches!(err, AppError::InternalErr(_)));
    Ok(())
}

#[sqlx::test]
async fn capture_http_request_metrics_increments_counter(pool: SqlitePool) -> anyhow::Result<()> {
    init_logger();
    let (_db, registry, queue) = setup_stack(pool).await?;
    let metrics = Arc::new(Metrics::new());
    let app = test_app_with_metrics_middleware(queue, registry, metrics.clone()).into_service();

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
