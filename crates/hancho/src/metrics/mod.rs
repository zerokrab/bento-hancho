pub mod api;
pub mod request_queue;
pub mod worker;

use crate::metrics::api::ApiMetrics;
use crate::metrics::request_queue::RequestQueueMetrics;
use crate::metrics::worker::WorkerMetrics;
use prometheus_client::registry::Registry;
use std::sync::Arc;

pub struct Metrics {
    pub registry: Arc<Registry>,
    pub api: ApiMetrics,
    pub request_queue: RequestQueueMetrics,
    pub worker: Arc<WorkerMetrics>,
}

impl Metrics {
    #[must_use]
    pub fn new() -> Self {
        let mut registry = <Registry>::default();

        let api_metrics = ApiMetrics::new(&mut registry);
        let request_queue_metrics = RequestQueueMetrics::new(&mut registry);
        let worker_metrics = Arc::new(WorkerMetrics::new(&mut registry));

        Self {
            registry: Arc::new(registry),
            api: api_metrics,
            request_queue: request_queue_metrics,
            worker: worker_metrics,
        }
    }
}
