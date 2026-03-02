pub mod api;
pub mod job_queue;
pub mod worker;

use crate::metrics::api::ApiMetrics;
use crate::metrics::job_queue::JobQueueMetrics;
use crate::metrics::worker::WorkerMetrics;
use prometheus_client::registry::Registry;
use std::sync::Arc;

pub struct Metrics {
    pub registry: Arc<Registry>,
    pub api: ApiMetrics,
    pub job_queue: JobQueueMetrics,
    pub worker: Arc<WorkerMetrics>,
}

impl Metrics {
    #[must_use]
    pub fn new() -> Self {
        let mut registry = <Registry>::default();

        let api_metrics = ApiMetrics::new(&mut registry);
        let job_queue_metrics = JobQueueMetrics::new(&mut registry);
        let worker_metrics = Arc::new(WorkerMetrics::new(&mut registry));

        Self {
            registry: Arc::new(registry),
            api: api_metrics,
            job_queue: job_queue_metrics,
            worker: worker_metrics,
        }
    }
}
