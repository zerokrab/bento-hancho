use crate::db::types::{BentoJobState, WorkerId};
use chrono::{DateTime, Utc};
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
pub struct ExternalRequestLabels {
    pub worker_id: String,
    pub api_type: String,
    pub request_type: String,
    pub status: String,
}

#[derive(Clone, Eq, Hash, PartialEq, Debug, EncodeLabelSet)]
pub struct ExternalRequestDurationLabels {
    pub worker_id: String,
    pub api_type: String,
    pub request_type: String,
}

pub struct WorkerMetrics {
    worker_online_count: Gauge,
    worker_offline_count: Gauge,

    running_jobs_count: Family<WorkerLabels, Gauge>,
    completed_jobs_count: Family<WorkerLabels, Gauge>,
    failed_jobs_count: Family<WorkerLabels, Gauge>,

    actual_cycles_per_second: Family<WorkerLabels, Gauge>,
    expected_cycles_per_second: Family<WorkerLabels, Gauge>,

    external_request_duration: Family<ExternalRequestDurationLabels, Histogram>,
    external_request_count: Family<ExternalRequestLabels, Counter>,
}

impl WorkerMetrics {
    pub fn new(registry: &mut Registry) -> Self {
        let worker_online_count = Gauge::default();
        let worker_offline_count = Gauge::default();

        let running_jobs_count = Family::<WorkerLabels, Gauge>::default();
        let completed_jobs_count = Family::<WorkerLabels, Gauge>::default();
        let failed_jobs_count = Family::<WorkerLabels, Gauge>::default();

        let actual_cycles_per_second = Family::<WorkerLabels, Gauge>::default();
        let expected_cycles_per_second = Family::<WorkerLabels, Gauge>::default();

        // Start at 5ms, 10 buckets total
        // 5ms, 10ms, 20ms, 40ms, 80ms, 160ms, 320ms, 640ms, 1.28s, 2.56s
        let external_request_duration =
            Family::<ExternalRequestDurationLabels, Histogram>::new_with_constructor(|| {
                Histogram::new(exponential_buckets(0.005, 2.0, 10))
            });
        let external_request_count = Family::<ExternalRequestLabels, Counter>::default();

        registry.register(
            "worker_online_count",
            "Number of workers currently marked Online in the database",
            worker_online_count.clone(),
        );
        registry.register(
            "worker_offline_count",
            "Number of workers currently marked Offline in the database",
            worker_offline_count.clone(),
        );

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
            "worker_external_request_duration_seconds",
            "External request latency in seconds (taskdb + bento_api) by worker, API, and request type.",
            external_request_duration.clone(),
        );
        registry.register(
            "worker_external_request_total",
            "Total number of external requests from workers (taskdb + bento_api) by type and status.",
            external_request_count.clone(),
        );

        Self {
            worker_online_count,
            worker_offline_count,
            running_jobs_count,
            completed_jobs_count,
            failed_jobs_count,
            actual_cycles_per_second,
            expected_cycles_per_second,
            external_request_duration,
            external_request_count,
        }
    }

    pub fn set_worker_state_counts(&self, online: i64, offline: i64) {
        self.worker_online_count.set(online);
        self.worker_offline_count.set(offline);
    }

    pub fn set_worker_job_state_count(&self, worker_id: &str, state: &BentoJobState, count: i64) {
        let labels = WorkerLabels {
            worker_id: worker_id.to_string(),
        };

        match state {
            BentoJobState::Running => {
                let gauge = self.running_jobs_count.get_or_create(&labels);
                gauge.set(count);
            }
            BentoJobState::Succeeded => {
                let gauge = self.completed_jobs_count.get_or_create(&labels);
                gauge.set(count);
            }
            BentoJobState::Failed => {
                let gauge = self.failed_jobs_count.get_or_create(&labels);
                gauge.set(count);
            }
        }
    }

    pub fn inc_running_jobs(&self, worker_id: WorkerId) {
        self.running_jobs_count
            .get_or_create(&WorkerLabels { worker_id })
            .inc();
    }
    pub fn dec_running_jobs(&self, worker_id: WorkerId) {
        self.running_jobs_count
            .get_or_create(&WorkerLabels { worker_id })
            .dec();
    }

    pub fn inc_completed_jobs(&self, worker_id: WorkerId) {
        self.completed_jobs_count
            .get_or_create(&WorkerLabels { worker_id })
            .inc();
    }
    pub fn inc_failed_jobs(&self, worker_id: WorkerId) {
        self.failed_jobs_count
            .get_or_create(&WorkerLabels { worker_id })
            .inc();
    }

    pub fn set_expected_cycles(&self, worker_id: &str, expected_cycles: u32) {
        let gauge = self
            .expected_cycles_per_second
            .get_or_create(&WorkerLabels {
                worker_id: worker_id.to_string(),
            });
        gauge.set(i64::from(expected_cycles));
    }

    pub fn set_actual_cycles(&self, worker_id: &str, created_at: DateTime<Utc>, total_cycles: u64) {
        let duration = Utc::now() - created_at;

        let actual_cycles = if duration.num_seconds() <= 0 {
            0
        } else {
            total_cycles / duration.num_seconds() as u64
        };

        let gauge = self.actual_cycles_per_second.get_or_create(&WorkerLabels {
            worker_id: worker_id.to_string(),
        });
        gauge.set(actual_cycles as i64);
    }

    pub fn observe_external_request_duration(
        &self,
        worker_id: &str,
        api_type: &str,
        request_type: &str,
        duration_seconds: f64,
    ) {
        let m = self
            .external_request_duration
            .get_or_create(&ExternalRequestDurationLabels {
                worker_id: worker_id.to_string(),
                api_type: api_type.to_string(),
                request_type: request_type.to_string(),
            });
        m.observe(duration_seconds);
    }

    pub fn inc_external_request_count(
        &self,
        worker_id: &str,
        api_type: &str,
        request_type: &str,
        status: &str,
    ) {
        let m = self
            .external_request_count
            .get_or_create(&ExternalRequestLabels {
                worker_id: String::from(worker_id),
                api_type: api_type.to_string(),
                request_type: request_type.to_string(),
                status: status.to_string(),
            });
        m.inc();
    }
}

pub async fn sqlx_execute_with_metrics<F, T>(
    f: F,
    metrics: Option<Arc<WorkerMetrics>>,
    worker_id: &str,
    request_type: &str,
) -> anyhow::Result<T, sqlx::Error>
where
    F: Future<Output = anyhow::Result<T, sqlx::Error>>,
{
    match metrics {
        Some(metrics) => {
            let start = Instant::now();
            let result = f.await;
            let duration = start.elapsed();

            metrics.observe_external_request_duration(
                worker_id,
                "taskdb",
                request_type,
                duration.as_secs_f64(),
            );

            let status = if result.is_ok() { "success" } else { "failure" };

            metrics.inc_external_request_count(worker_id, "taskdb", request_type, status);

            result
        }
        None => f.await,
    }
}
