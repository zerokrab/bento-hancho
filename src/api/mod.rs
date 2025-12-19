use crate::db::HanchoDB;
use crate::worker_manager::WorkerManager;
use anyhow::Context;
use clap::Parser;
use std::sync::Arc;
use workflow_common::SNARK_RETRIES_DEFAULT;
use workflow_common::SNARK_TIMEOUT_DEFAULT;
use workflow_common::s3::S3Client;

mod admin_api;
mod rest_api;

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
pub struct Args {
    /// Bind address for REST api
    #[clap(long, default_value = "0.0.0.0:8081")]
    bind_addr: String,

    /// SQL DB Connection pool connections
    #[clap(long, default_value_t = 10)]
    db_max_connections: u32,

    /// taskdb postgres DATABASE_URL
    #[clap(env)]
    database_url: String,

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
    worker_manager: Arc<WorkerManager>,
    db: Arc<HanchoDB>,
    exec_timeout: i32,
    exec_retries: i32,
    snark_timeout: i32,
    snark_retries: i32,
}

impl AppState {
    pub async fn new(
        args: &Args,
        worker_manager: Arc<WorkerManager>,
        db: Arc<HanchoDB>,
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
            worker_manager,
            db,
            exec_timeout: args.exec_timeout,
            exec_retries: args.exec_retries,
            snark_timeout: args.snark_timeout,
            snark_retries: args.snark_retries,
        }))
    }
}

pub async fn run(
    args: &Args,
    worker_manager: Arc<WorkerManager>,
    db: Arc<HanchoDB>,
) -> anyhow::Result<()> {
    let app_state = AppState::new(args, worker_manager, db)
        .await
        .context("Failed to initialize AppState")?;
    let listener = tokio::net::TcpListener::bind(&args.bind_addr)
        .await
        .context("Failed to bind a TCP listener")?;

    let rest_api_router = rest_api::router(app_state.clone());
    let admin_router = admin_api::router(app_state);

    let router = rest_api_router.nest("/admin", admin_router);

    tracing::info!("API listening on: {}", args.bind_addr);
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("REST API service failed")?;

    Ok(())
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
