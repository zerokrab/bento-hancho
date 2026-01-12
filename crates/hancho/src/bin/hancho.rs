use anyhow::{Context, Result};
use clap::Parser;
use hancho::api;
use hancho::db::HanchoSQLiteDB;
use hancho::metrics::Metrics;
use hancho::worker_manager::WorkerManager;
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

    let worker_manager =
        Arc::new(WorkerManager::new(db.clone(), Some(metrics.worker.clone())).await?);

    api::run(
        &args.api_args,
        worker_manager.clone(),
        db.clone(),
        metrics.clone(),
    )
    .await?;

    tracing::info!("Hancho is shutting down....");

    Ok(())
}
