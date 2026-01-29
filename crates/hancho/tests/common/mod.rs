use std::sync::Once;
use tracing_subscriber::EnvFilter;

pub mod docker;
pub mod jobs;
pub mod workers;

pub const HANCHO_URL: &str = "http://localhost:8000";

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
