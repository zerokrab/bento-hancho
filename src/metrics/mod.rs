pub(crate) mod api;

use crate::metrics::api::ApiMetrics;
use prometheus_client::registry::Registry;
use std::sync::Arc;

pub struct Metrics {
    pub registry: Arc<Registry>,
    pub api_metrics: ApiMetrics,
}

impl Metrics {
    pub fn new() -> Self {
        let mut registry = <Registry>::default();

        let api_metrics = ApiMetrics::new(&mut registry);

        Self {
            registry: Arc::new(registry),
            api_metrics,
        }
    }
}
