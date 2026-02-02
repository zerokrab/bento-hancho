use hancho::db::HanchoSQLiteDB;
use hancho::job_queue::JobQueue;
use hancho::test_helpers::bento_api_mock::MockBentoClient;
use hancho::worker_registry::WorkerRegistry;
use sqlx::SqlitePool;
use std::sync::{Arc, Once};
use std::time::Duration;
use tracing_subscriber::EnvFilter;

pub mod docker;
pub mod jobs;
pub mod workers;

pub const HANCHO_URL: &str = "http://localhost:8000";

static INIT: Once = Once::new();

pub fn init_logger(filter: &str) {
    INIT.call_once(|| {
        tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(filter)),
            )
            .init();
    });
}

pub struct TestContext {
    pub worker_registry: Arc<WorkerRegistry<MockBentoClient>>,
    pub job_queue: Arc<JobQueue>,
    pub db: Arc<HanchoSQLiteDB>,
}

pub async fn setup_test() -> anyhow::Result<TestContext> {
    init_logger("sqlx=info,debug");

    let pool = SqlitePool::connect("sqlite::memory:").await?;
    sqlx::migrate!("./migrations").run(&pool).await?;

    let db = Arc::new(HanchoSQLiteDB::from(&pool)?);

    let (queue_tx, queue_rx) = tokio::sync::mpsc::channel(100);
    let (registry_tx, registry_rx) = tokio::sync::mpsc::channel(100);

    let worker_registry = Arc::new(
        WorkerRegistry::new(db.clone(), Duration::from_millis(100), queue_tx, None).await?,
    );

    let job_queue = Arc::new(JobQueue::new(db.clone(), registry_tx));

    job_queue.clone().start_monitor(queue_rx).await;
    worker_registry.clone().start_monitor(registry_rx).await;

    Ok(TestContext {
        worker_registry,
        job_queue,
        db,
    })
}
