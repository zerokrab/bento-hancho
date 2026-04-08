use anyhow::{Context, Result};
use clap::Parser;
use hancho::api;
use hancho::db::HanchoSQLiteDB;
use hancho::metrics::Metrics;
use hancho::request_queue::RequestQueue;
use hancho::worker::api::ProductionBentoApiFactory;
use hancho::worker_registry::WorkerRegistry;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
struct Args {
    /// SQLite db path
    #[clap(long = "db", default_value = "hancho.db")]
    db_path: String,

    /// Interval (secs) for polling workers for job status
    #[clap(long = "poll-interval", default_value_t = 10)]
    bento_poll_interval: u64,

    /// Output logs in json format
    #[clap(long = "json", default_value = "false")]
    json_logs: bool,

    /// Multiplier applied to estimated job duration to set the timeout threshold
    #[clap(long = "timeout-multiplier", default_value_t = 2.0)]
    timeout_multiplier: f64,

    /// Maximum number of attempts per request (including the first run)
    #[clap(long = "max-retries", default_value_t = 3)]
    max_retries: usize,

    #[clap(flatten)]
    api_args: api::ApiArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    if args.json_logs {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
            )
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
            )
            .init();
    }

    let metrics = Arc::new(Metrics::new());

    let db = Arc::new(
        HanchoSQLiteDB::new(&args.db_path)
            .await
            .context("Failed to initialize database")?,
    );

    let (queue_tx, queue_rx) = tokio::sync::mpsc::channel(100);
    let (registry_tx, registry_rx) = tokio::sync::mpsc::channel(100);

    let worker_registry = Arc::new(
        WorkerRegistry::new(
            db.clone(),
            args.bento_poll_interval,
            args.timeout_multiplier,
            queue_tx,
            Some(metrics.worker.clone()),
            Arc::new(ProductionBentoApiFactory),
        )
        .await?,
    );

    let job_queue = Arc::new(RequestQueue::new(db.clone(), registry_tx, args.max_retries));

    job_queue.clone().start_monitor(queue_rx);
    worker_registry.clone().start_monitor(registry_rx);

    api::run(
        &args.api_args,
        job_queue.clone(),
        worker_registry.clone(),
        metrics.clone(),
    )
    .await?;

    tracing::info!("Hancho is shutting down....");

    Ok(())
}
