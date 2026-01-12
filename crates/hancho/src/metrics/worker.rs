use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;
use std::sync::Arc;
use tokio::time::Instant;

#[derive(Clone, Eq, Hash, PartialEq, Debug, EncodeLabelSet)]
pub struct WorkerLabels {
    pub worker_id: String,
}

#[derive(Clone, Eq, Hash, PartialEq, Debug, EncodeLabelSet)]
pub struct TaskdbRequestLabels {
    pub worker_id: String,
    pub status: String,
}

pub struct WorkerMetrics {
    worker_count: Gauge,

    running_jobs_count: Family<WorkerLabels, Gauge>,
    completed_jobs_count: Family<WorkerLabels, Gauge>,
    failed_jobs_count: Family<WorkerLabels, Gauge>,

    actual_cycles_per_second: Family<WorkerLabels, Gauge>,
    expected_cycles_per_second: Family<WorkerLabels, Gauge>,

    taskdb_request_duration: Family<WorkerLabels, Histogram>,
    taskdb_request_count: Family<TaskdbRequestLabels, Counter>,
}

impl WorkerMetrics {
    pub fn new(registry: &mut Registry) -> Self {
        let worker_count = Gauge::default();

        let running_jobs_count = Family::<WorkerLabels, Gauge>::default();
        let completed_jobs_count = Family::<WorkerLabels, Gauge>::default();
        let failed_jobs_count = Family::<WorkerLabels, Gauge>::default();

        let actual_cycles_per_second = Family::<WorkerLabels, Gauge>::default();
        let expected_cycles_per_second = Family::<WorkerLabels, Gauge>::default();

        // Start at 5ms, 10 buckets total
        // 5ms, 10ms, 20ms, 40ms, 80ms, 160ms, 320ms, 640ms, 1.28s, 2.56s
        let taskdb_request_duration =
            Family::<WorkerLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(exponential_buckets(0.005, 2.0, 10))
            });
        let taskdb_request_count = Family::<TaskdbRequestLabels, Counter>::default();

        registry.register(
            "worker_running_jobs_count",
            "Number of jobs in 'running' state in workers taskdb",
            running_jobs_count.clone(),
        );
        registry.register(
            "worker_completed_jobs_count",
            "Number of jobs in 'completed' state in workers taskdb",
            completed_jobs_count.clone(),
        );
        registry.register(
            "worker_failed_jobs_count",
            "Number of jobs in 'failed' state in workers taskdb",
            failed_jobs_count.clone(),
        );
        registry.register(
            "worker_actual_cycles_per_second",
            "Actual number of cycles per second for a worker",
            actual_cycles_per_second.clone(),
        );
        registry.register(
            "worker_expected_cycles_per_second",
            "Expected number of cycles per second for a worker",
            expected_cycles_per_second.clone(),
        );

        registry.register(
            "worker_taskdb_request_duration",
            "Taskdb request latency.",
            taskdb_request_duration.clone(),
        );
        registry.register(
            "worker_taskdb_request_total",
            "Total number of taskdb requests.",
            taskdb_request_count.clone(),
        );

        Self {
            worker_count,
            running_jobs_count,
            completed_jobs_count,
            failed_jobs_count,
            actual_cycles_per_second,
            expected_cycles_per_second,
            taskdb_request_duration,
            taskdb_request_count,
        }
    }

    pub fn inc_worker_count(&self) {
        self.worker_count.inc();
    }

    pub fn dec_worker_count(&self) {
        self.worker_count.dec();
    }

    pub fn set_jobs_counts(&self, worker_id: String, running: u32, completed: u32, failed: u32) {
        let running_guage = self.running_jobs_count.get_or_create(&WorkerLabels {
            worker_id: worker_id.clone(),
        });
        running_guage.set(running as i64);

        let completed_guage = self.completed_jobs_count.get_or_create(&WorkerLabels {
            worker_id: worker_id.clone(),
        });
        completed_guage.set(completed as i64);

        let failed_guage = self.failed_jobs_count.get_or_create(&WorkerLabels {
            worker_id: worker_id.clone(),
        });
        failed_guage.set(failed as i64);
    }

    pub fn set_expected_cycles(&self, worker_id: &str, expected_cycles: u32) {
        let gauge = self
            .expected_cycles_per_second
            .get_or_create(&WorkerLabels {
                worker_id: worker_id.to_string(),
            });
        gauge.set(expected_cycles as i64);
    }

    pub fn set_actual_cycles(&self, worker_id: &str, actual_cycles: u32) {
        let gauge = self.actual_cycles_per_second.get_or_create(&WorkerLabels {
            worker_id: worker_id.to_string(),
        });
        gauge.set(actual_cycles as i64);
    }

    pub fn observe_taskdb_request_duration(&self, worker_id: &str, duration: f64) {
        let m = self.taskdb_request_duration.get_or_create(&WorkerLabels {
            worker_id: String::from(worker_id),
        });
        m.observe(duration);
    }

    pub fn inc_taskdb_request_count(&self, worker_id: &str, status: &str) {
        let m = self
            .taskdb_request_count
            .get_or_create(&TaskdbRequestLabels {
                worker_id: String::from(worker_id),
                status: status.to_string(),
            });
        m.inc();
    }
}

pub async fn sqlx_execute_with_metrics<F, T>(
    f: F,
    metrics: Option<Arc<WorkerMetrics>>,
    worker_id: &str,
) -> anyhow::Result<T, sqlx::Error>
where
    F: Future<Output = anyhow::Result<T, sqlx::Error>>,
{
    match metrics {
        Some(metrics) => {
            let start = Instant::now();
            let result = f.await;
            let duration = start.elapsed();

            metrics.observe_taskdb_request_duration(worker_id, duration.as_secs_f64());

            let status = if result.is_ok() { "success" } else { "failure" };

            metrics.inc_taskdb_request_count(worker_id, status);

            result
        }
        None => f.await,
    }
}
