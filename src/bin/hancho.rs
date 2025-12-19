use anyhow::{Context, Result};
use bento_hancho::api;
use bento_hancho::db::HanchoDB;
use bento_hancho::job_monitor::JobMonitor;
use bento_hancho::worker_manager::WorkerManager;
use clap::Parser;
use std::sync::Arc;

#[derive(Parser, Debug)]
#[clap(author, version, about, long_about = None)]
struct Args {
    #[clap(long, default_value = "sqlite::memory:")]
    db_path: String,

    #[clap(flatten)]
    api_args: api::Args,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let args = Args::parse();

    let db = Arc::new(
        HanchoDB::new(&args.db_path)
            .await
            .context("Failed to initialize database")?,
    );

    let job_monitor = Arc::new(JobMonitor::new(db.clone())?);

    let worker_manager = Arc::new(WorkerManager::new(db.clone(), job_monitor.clone()).await?);

    api::run(&args.api_args, worker_manager, db).await?;

    tracing::info!("Hancho is shutting down....");

    Ok(())
}
