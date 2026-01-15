use crate::db::HanchoSQLiteDB;
use crate::job_queue::JobQueue;
use crate::metrics::Metrics;
use crate::metrics::api::RequestLabels;
use crate::worker_registry::WorkerRegistry;
use crate::worker_registry::worker::Worker;
use anyhow::Context;
use axum::{
    extract::{MatchedPath, Request, State},
    middleware,
    middleware::Next,
    response::Response,
};
use clap::Args;
use std::sync::Arc;
use tower_http::trace::TraceLayer;
use workflow_common::SNARK_RETRIES_DEFAULT;
use workflow_common::SNARK_TIMEOUT_DEFAULT;
use workflow_common::s3::S3Client;

pub mod admin_api;
pub mod client;
mod rest_api;

#[derive(Args, Debug)]
pub struct ApiArgs {
    /// Bind address for REST api
    #[clap(long, default_value = "0.0.0.0:8081")]
    bind_addr: String,

    /// S3 / Minio bucket
    #[clap(env)]
    s3_bucket: String,

    /// S3 / Minio access key
    #[clap(env)]
    s3_access_key: String,

    /// S3 / Minio secret key
    #[clap(env)]
    s3_secret_key: String,

    /// S3 / Minio url
    #[clap(env)]
    s3_url: String,

    /// S3 region, can be anything if using minio
    #[clap(env, default_value = "us-west-2")]
    s3_region: String,

    /// Executor timeout in seconds
    #[clap(long, default_value_t = 4 * 60 * 60)]
    exec_timeout: i32,

    /// Executor retries
    #[clap(long, default_value_t = 0)]
    exec_retries: i32,

    /// Snark timeout in seconds
    #[clap(long, default_value_t = SNARK_TIMEOUT_DEFAULT)]
    snark_timeout: i32,

    /// Snark retries
    #[clap(long, default_value_t = SNARK_RETRIES_DEFAULT)]
    snark_retries: i32,
}

pub struct AppState {
    s3_client: S3Client,
    job_queue: Arc<JobQueue<HanchoSQLiteDB, Worker<HanchoSQLiteDB>>>,
    worker_registry: Arc<WorkerRegistry<Worker<HanchoSQLiteDB>, HanchoSQLiteDB>>,
    metrics: Arc<Metrics>,
    exec_timeout: i32,
    exec_retries: i32,
    snark_timeout: i32,
    snark_retries: i32,
}

impl AppState {
    pub async fn new(
        args: &ApiArgs,
        job_queue: Arc<JobQueue<HanchoSQLiteDB, Worker<HanchoSQLiteDB>>>,
        worker_registry: Arc<WorkerRegistry<Worker<HanchoSQLiteDB>, HanchoSQLiteDB>>,
        metrics: Arc<Metrics>,
    ) -> anyhow::Result<Arc<Self>> {
        let s3_client = S3Client::from_minio(
            &args.s3_url,
            &args.s3_bucket,
            &args.s3_access_key,
            &args.s3_secret_key,
            &args.s3_region,
        )
        .await
        .context("Failed to initialize s3 client / bucket")?;

        Ok(Arc::new(Self {
            s3_client,
            job_queue,
            worker_registry,
            metrics,
            exec_timeout: args.exec_timeout,
            exec_retries: args.exec_retries,
            snark_timeout: args.snark_timeout,
            snark_retries: args.snark_retries,
        }))
    }
}

pub async fn run(
    args: &ApiArgs,
    job_queue: Arc<JobQueue<HanchoSQLiteDB, Worker<HanchoSQLiteDB>>>,
    worker_registry: Arc<WorkerRegistry<Worker<HanchoSQLiteDB>, HanchoSQLiteDB>>,
    metrics: Arc<Metrics>,
) -> anyhow::Result<()> {
    let app_state = AppState::new(args, job_queue, worker_registry, metrics)
        .await
        .context("Failed to initialize AppState")?;
    let listener = tokio::net::TcpListener::bind(&args.bind_addr)
        .await
        .context("Failed to bind a TCP listener")?;

    let rest_api_router = rest_api::router(app_state.clone());
    let admin_router = admin_api::router(app_state.clone());

    let router = rest_api_router
        .merge(admin_router)
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn_with_state(
            app_state.clone(),
            capture_http_request_metrics,
        ));

    tracing::info!("API listening on: {}", args.bind_addr);
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("REST API service failed")?;

    Ok(())
}

pub async fn capture_http_request_metrics(
    matched_path: Option<MatchedPath>,
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let path = matched_path
        .map(|p| p.as_str().to_owned())
        .unwrap_or_else(|| "unknown".to_owned());

    let method = req.method().to_string();

    let start = std::time::Instant::now();

    let response = next.run(req).await;

    let duration = start.elapsed().as_secs_f64();

    let status = response.status().as_u16();

    state
        .metrics
        .api
        .http_request_totals
        .get_or_create(&RequestLabels {
            method,
            path,
            status,
        })
        .inc();

    state.metrics.api.http_request_duration.observe(duration);

    response
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
