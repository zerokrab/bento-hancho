use anyhow::Context;
use hancho::db::HanchoSQLiteDB;
use hancho::db::types::{BentoJobState, ProofRequestId};
use hancho::request_queue::RequestQueue;
use hancho::test_helpers::bento_api_mock::MockBentoApiFactory;
use hancho::worker_registry::WorkerRegistry;
use sqlx::SqlitePool;
use std::sync::{Arc, Once};
use std::time::Duration;
use tracing_subscriber::EnvFilter;

const TEST_TIMEOUT_SECS: u64 = 10;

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
    pub job_queue: Arc<RequestQueue>,
    pub db: Arc<HanchoSQLiteDB>,
    pub completion: Arc<tokio::sync::Notify>,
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

    let job_queue = Arc::new(RequestQueue::new(db.clone(), registry_tx, 3));

    let completion = Arc::new(tokio::sync::Notify::new());

    // Use the test-only monitor variant: processes each message and writes the DB
    // update before waking any waiters, so wait_for_terminal_state always sees
    // the committed state.
    job_queue
        .clone()
        .start_monitor_with_notify(queue_rx, completion.clone());
    worker_registry.clone().start_monitor(registry_rx);

    Ok(TestContext {
        worker_registry,
        job_queue,
        db,
        completion,
    })
}

pub async fn wait_for_terminal_state(
    request_id: &ProofRequestId,
    job_queue: Arc<RequestQueue>,
    completion: Arc<tokio::sync::Notify>,
) -> anyhow::Result<BentoJobState> {
    tokio::time::timeout(Duration::from_secs(TEST_TIMEOUT_SECS), async {
        loop {
            // Register the notified() future BEFORE querying the DB so we cannot
            // miss a wakeup that fires between the status check and the await.
            let notified = completion.notified();
            let status = job_queue.get_request_status(request_id).await?;
            match status.status() {
                BentoJobState::Succeeded | BentoJobState::Failed => {
                    return Ok(status.status());
                }
                BentoJobState::Running => {}
            }
            notified.await;
        }
    })
    .await
    .with_context(|| format!("job did not reach terminal state within {TEST_TIMEOUT_SECS}s"))?
}
