use std::sync::Once;

pub mod docker;
pub mod jobs;
pub mod workers;

pub const HANCHO_URL: &str = "http://localhost:8000";

static INIT: Once = Once::new();

pub fn init_logger() {
    INIT.call_once(|| {
        tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::DEBUG)
            .try_init()
            .ok();
    });
}
