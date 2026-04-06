use anyhow::Context;
use hancho::db::HanchoSQLiteDB;
use hancho::db::types::{BentoJobState, JobRequestId};
use hancho::job_queue::JobQueue;
use hancho::test_helpers::bento_api_mock::MockBentoApiFactory;
use hancho::worker_registry::WorkerRegistry;
use sqlx::SqlitePool;
use std::sync::{Arc, Once};
use std::time::Duration;
use tracing_subscriber::EnvFilter;

const TEST_TIMEOUT_SECS: u64 = 5;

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

    let job_queue = Arc::new(JobQueue::new(db.clone(), registry_tx, 3));

    let completion = Arc::new(tokio::sync::Notify::new());
    let notify = completion.clone();

    // Proxy: prod monitor consumes from proxy_rx; we forward queue_rx and wake waiters.
    // `JobQueueMsg` is crate-private to hancho, so we cannot name it or match variants here;
    // notifying after each forwarded message matches the intended behavior for tests.
    let (proxy_tx, proxy_rx) = tokio::sync::mpsc::channel(100);
    job_queue.clone().start_monitor(proxy_rx);
    tokio::spawn(async move {
        let mut queue_rx = queue_rx;
        while let Some(msg) = queue_rx.recv().await {
            let _ = proxy_tx.send(msg).await;
            notify.notify_waiters();
        }
    });

    worker_registry.clone().start_monitor(registry_rx);

    Ok(TestContext {
        worker_registry,
        job_queue,
        db,
        completion,
    })
}

pub async fn wait_for_terminal_state(
    request_id: &JobRequestId,
    job_queue: Arc<JobQueue>,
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
