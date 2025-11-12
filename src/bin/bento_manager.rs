use anyhow::{anyhow, Context, Result};
use bento_manager::db::SQLiteDB;
use bento_manager::{api, cluster_manager};
use clap::Parser;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let args = api::Args::parse();

    let db = SQLiteDB::new(args.db_path.clone()).await?;

    let clusters = cluster_manager::load_configs(args.cluster_cfg.clone()).await?;

    let cluster_manager = cluster_manager::ClusterManager::new(clusters, db).await?;

    match cluster_manager.refresh_all().await {
        Ok(_) => {}
        Err(e) => { return Err(anyhow!("Failed to refresh clusters: {}", e)) }
    }

    api::run(&args, cluster_manager)
        .await
        .context("Starting bento-manager failed")?;
    tracing::info!("Shutting down bento-manager...");

    Ok(())
}
