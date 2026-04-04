use hancho::db::HanchoSQLiteDB;
use hancho::db::types::{BentoJobState, JobRequestId};
use hancho::job_queue::JobQueue;
use hancho::test_helpers::bento_api_mock::MockBentoApiFactory;
use hancho::worker_registry::WorkerRegistry;
use sqlx::SqlitePool;
use std::sync::{Arc, Once};
use std::time::Duration;
use tokio::time::error::Elapsed;
use tracing_subscriber::EnvFilter;

const JOB_WAIT_TIMEOUT_SECS: u64 = 30;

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
    pub worker_registry: Arc<WorkerRegistry>,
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

    Ok(TestContext {
        worker_registry,
        job_queue,
        db,
    })
}

pub async fn wait_for_request_status_change(
    request_id: &JobRequestId,
    job_queue: Arc<JobQueue>,
) -> std::result::Result<BentoJobState, Elapsed> {
    let res = tokio::time::timeout(Duration::from_secs(JOB_WAIT_TIMEOUT_SECS), async {
        let mut interval = tokio::time::interval(Duration::from_secs(1));

        loop {
            let status = job_queue.get_request_status(request_id).await.unwrap();

            match status.status() {
                BentoJobState::Failed => return Ok(BentoJobState::Failed),
                BentoJobState::Succeeded => return Ok(BentoJobState::Succeeded),
                BentoJobState::Running => {
                    tracing::info!("Request {request_id} still running")
                }
            }

            interval.tick().await;
        }
    })
    .await?;

    res
}
