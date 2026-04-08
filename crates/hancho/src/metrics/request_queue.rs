use crate::db::types::BentoJobState;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

#[derive(Clone, Eq, Hash, PartialEq, Debug, EncodeLabelSet)]
pub struct RequestStateLabels {
    pub state: String,
}

pub struct RequestQueueMetrics {
    pub request_state_counts: Family<RequestStateLabels, Gauge>,
}

impl RequestQueueMetrics {
    pub fn new(registry: &mut Registry) -> Self {
        let request_state_counts = Family::<RequestStateLabels, Gauge>::default();
        registry.register(
            "request_state_count",
            "Number of proof requests by job state.",
            request_state_counts.clone(),
        );

        Self {
            request_state_counts,
        }
    }

    pub fn set_request_state_count(&self, state: &BentoJobState, count: i64) {
        let labels = RequestStateLabels {
            state: state.to_string(),
        };
        let gauge = self.request_state_counts.get_or_create(&labels);
        gauge.set(count);
    }
}
