use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use bonsai_sdk::responses::ProofReq;
use hancho::api::AppState;
use hancho::api::rest_api;
use hancho::api::worker_api;
use hancho::db::HanchoSQLiteDB;
use hancho::job_queue::JobQueue;
use hancho::metrics::Metrics;
use hancho::test_helpers::bento_api_mock::MockBentoApiFactory;
use hancho::test_helpers::init_worker_registry;
use hancho::worker_registry::WorkerRegistry;
use http_body_util::BodyExt;
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

async fn setup_app_state() -> anyhow::Result<Arc<AppState>> {
    let pool = SqlitePool::connect("sqlite::memory:").await?;
    sqlx::migrate!("./migrations").run(&pool).await?;

    let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

    let (queue_tx, queue_rx) = tokio::sync::mpsc::channel(100);
    let (registry_tx, registry_rx) = tokio::sync::mpsc::channel(100);

    let worker_registry = Arc::new(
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

    let job_queue = Arc::new(JobQueue::new(db.clone(), registry_tx, 3));

    job_queue.clone().start_monitor(queue_rx);
    worker_registry.clone().start_monitor(registry_rx);

    let metrics = Arc::new(Metrics::new());

    let state = AppState::new_for_test_async(job_queue, worker_registry, metrics).await;
    Ok(state)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_http_prove_stark_no_workers_returns_503() -> anyhow::Result<()> {
    let state = setup_app_state().await?;

    let router = rest_api::router(state.clone()).merge(worker_api::router(state));

    let req_body = serde_json::to_vec(&ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    })?;

    let request = Request::builder()
        .method(Method::POST)
        .uri("/sessions/create")
        .header("content-type", "application/json")
        .body(Body::from(req_body))?;

    let response = router.oneshot(request).await?;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

    let body_bytes = response.into_body().collect().await?.to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert_eq!(body["type"], "NoWorkersOnline");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_http_register_worker_and_deregister_returns_404() -> anyhow::Result<()> {
    use hancho::worker::WorkerConfig;

    let state = setup_app_state().await?;
    let router = rest_api::router(state.clone()).merge(worker_api::router(state));

    let worker_config = WorkerConfig {
        api_url: "http://worker1".to_string(),
        taskdb_url: "postgresql://worker1".to_string(),
        max_cycles: 1000,
    };

    let put_body = serde_json::to_vec(&worker_config)?;
    let register_req = Request::builder()
        .method(Method::PUT)
        .uri("/workers/worker1")
        .header("content-type", "application/json")
        .body(Body::from(put_body))?;

    let put_response = router.clone().oneshot(register_req).await?;
    assert_eq!(put_response.status(), StatusCode::OK);

    let deregister_req = Request::builder()
        .method(Method::DELETE)
        .uri("/workers/worker1")
        .body(Body::empty())?;

    let delete_response = router.clone().oneshot(deregister_req).await?;
    assert_eq!(delete_response.status(), StatusCode::OK);

    let get_req = Request::builder()
        .method(Method::GET)
        .uri("/workers/worker1")
        .body(Body::empty())?;

    let get_response = router.oneshot(get_req).await?;
    assert_eq!(get_response.status(), StatusCode::NOT_FOUND);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_http_register_worker_and_create_job_returns_job_id() -> anyhow::Result<()> {
    let state = setup_app_state().await?;

    init_worker_registry(1, state.worker_registry().as_ref()).await?;

    let router = rest_api::router(state.clone()).merge(worker_api::router(state));

    let req_body = serde_json::to_vec(&ProofReq {
        img: "".to_string(),
        input: "".to_string(),
        assumptions: vec![],
        execute_only: false,
        exec_cycle_limit: None,
    })?;

    let request = Request::builder()
        .method(Method::POST)
        .uri("/sessions/create")
        .header("content-type", "application/json")
        .body(Body::from(req_body))?;

    let response = router.oneshot(request).await?;

    assert_eq!(response.status(), StatusCode::OK);

    let body_bytes = response.into_body().collect().await?.to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&body_bytes)?;
    assert!(
        body["uuid"].as_str().is_some(),
        "Expected a uuid in response"
    );

    Ok(())
}
