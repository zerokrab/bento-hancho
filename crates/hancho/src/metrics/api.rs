use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::registry::Registry;

#[derive(Clone, Eq, Hash, PartialEq, Debug, EncodeLabelSet)]
pub struct RequestLabels {
    pub method: String,
    pub path: String,
    pub status: u16,
}

pub struct ApiMetrics {
    pub http_request_totals: Family<RequestLabels, Counter>,
    pub http_request_duration: Histogram,
}

impl ApiMetrics {
    pub fn new(registry: &mut Registry) -> Self {
        let http_request_totals = Family::<RequestLabels, Counter>::default();
        registry.register(
            "http_requests_total",
            "Number of HTTP requests by method and path.",
            http_request_totals.clone(),
        );

        // Start at 5ms, 10 buckets total
        // 5ms, 10ms, 20ms, 40ms, 80ms, 160ms, 320ms, 640ms, 1.28s, 2.56s
        let http_request_duration = Histogram::new(exponential_buckets(0.005, 2.0, 10));
        registry.register(
            "http_request_duration",
            "HTTP request latency.",
            http_request_duration.clone(),
        );

        Self {
            http_request_totals,
            http_request_duration,
        }
    }
}
