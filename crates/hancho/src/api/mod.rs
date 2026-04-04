use crate::job_queue::JobQueue;
use crate::metrics::Metrics;
use crate::metrics::api::RequestLabels;
use crate::worker::api::{BentoAPI, BentoClient};
use crate::worker_registry::WorkerRegistry;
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
use workflow_common::s3::S3Client;

mod errors;
mod rest_api;
pub mod worker_api;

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

    /// Rewrite S3 URLs in responses to use this base URL.
    /// Useful when the internal S3 address is not reachable by external clients.
    #[clap(long, env = "S3_EXTERNAL_URL")]
    s3_external_url: Option<String>,
}

pub struct AppState<B: BentoAPI = BentoClient> {
    s3_client: S3Client,
    job_queue: Arc<JobQueue>,
    worker_registry: Arc<WorkerRegistry<B>>,
    metrics: Arc<Metrics>,
    s3_external_url: Option<url::Url>,
}

impl AppState<BentoClient> {
    pub async fn new(
        args: &ApiArgs,
        job_queue: Arc<JobQueue>,
        worker_registry: Arc<WorkerRegistry<BentoClient>>,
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

        // Check if connectable
        s3_client
            .list_objects(None)
            .await
            .context("S3 connection failed")?;

        let s3_external_url = args
            .s3_external_url
            .as_deref()
            .map(|s| url::Url::parse(s).context("Invalid --s3-external-url value"))
            .transpose()?;

        Ok(Arc::new(Self {
            s3_client,
            job_queue,
            worker_registry,
            metrics,
            s3_external_url,
        }))
    }
}

#[cfg(test)]
impl<B: BentoAPI> AppState<B> {
    pub(crate) async fn new_for_test(
        job_queue: Arc<JobQueue>,
        worker_registry: Arc<WorkerRegistry<B>>,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        // S3 client is not connected in test mode; S3 handler paths are covered by integration tests.
        let s3_client = S3Client::from_minio(
            "http://127.0.0.1:9",
            "hancho-test-bucket",
            "test-access-key",
            "test-secret-key",
            "us-west-2",
        )
        .await
        .expect("failed to construct dummy S3 client for unit tests");

        Arc::new(Self {
            s3_client,
            job_queue,
            worker_registry,
            metrics,
            s3_external_url: None,
        })
    }
}

#[cfg(test)]
mod handler_tests;

pub async fn run(
    args: &ApiArgs,
    job_queue: Arc<JobQueue>,
    worker_registry: Arc<WorkerRegistry<BentoClient>>,
    metrics: Arc<Metrics>,
) -> anyhow::Result<()> {
    let app_state = AppState::<BentoClient>::new(args, job_queue, worker_registry, metrics)
        .await
        .context("Failed to initialize AppState")?;
    let listener = tokio::net::TcpListener::bind(&args.bind_addr)
        .await
        .context("Failed to bind a TCP listener")?;

    let rest_api_router = rest_api::router(app_state.clone());
    let worker_router = worker_api::router(app_state.clone());

    let router = rest_api_router
        .merge(worker_router)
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

pub async fn capture_http_request_metrics<B: BentoAPI>(
    matched_path: Option<MatchedPath>,
    State(state): State<Arc<AppState<B>>>,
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
