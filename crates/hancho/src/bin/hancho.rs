use anyhow::{Context, Result};
use clap::Parser;
use hancho::api;
use hancho::db::HanchoSQLiteDB;
use hancho::job_queue::JobQueue;
use hancho::metrics::Metrics;
use hancho::worker_registry::WorkerRegistry;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
struct Args {
    /// SQLite db path
    #[clap(long)]
    db_path: String,

    #[clap(flatten)]
    api_args: api::ApiArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    let metrics = Arc::new(Metrics::new());

    let db = Arc::new(
        HanchoSQLiteDB::new(&args.db_path)
            .await
            .context("Failed to initialize database")?,
    );

    let (updates_tx, updates_rx) = tokio::sync::mpsc::channel(100);

    let worker_registry =
        Arc::new(WorkerRegistry::new(db.clone(), updates_tx, Some(metrics.worker.clone())).await?);

    let mut job_queue = JobQueue::new(
        db.clone(),
        worker_registry.clone(),
        updates_rx,
    );

    job_queue.start_monitor().await?;

    api::run(
        &args.api_args,
        Arc::new(job_queue),
        worker_registry.clone(),
        metrics.clone(),
    )
    .await?;

    tracing::info!("Hancho is shutting down....");

    Ok(())
}
