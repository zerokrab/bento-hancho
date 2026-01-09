use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

#[derive(Clone, Eq, Hash, PartialEq, Debug, EncodeLabelSet)]
pub struct JobLabels {
    pub worker_id: String,
}

pub struct WorkerMetrics {
    pub running_jobs_count: Family<JobLabels, Gauge>,
    pub completed_jobs_count: Family<JobLabels, Gauge>,
    pub failed_jobs_count: Family<JobLabels, Gauge>,
}

impl WorkerMetrics {
    pub fn new(registry: &mut Registry) -> Self {
        let running_jobs_count = Family::<JobLabels, Gauge>::default();
        let completed_jobs_count = Family::<JobLabels, Gauge>::default();
        let failed_jobs_count = Family::<JobLabels, Gauge>::default();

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

        Self {
            running_jobs_count,
            completed_jobs_count,
            failed_jobs_count,
        }
    }

    pub fn set_jobs_counts(&self, worker_id: String, running: u32, completed: u32, failed: u32) {
        let running_guage = self.running_jobs_count.get_or_create(&JobLabels {
            worker_id: worker_id.clone(),
        });
        running_guage.set(running as i64);

        let completed_guage = self.completed_jobs_count.get_or_create(&JobLabels {
            worker_id: worker_id.clone(),
        });
        completed_guage.set(completed as i64);

        let failed_guage = self.failed_jobs_count.get_or_create(&JobLabels {
            worker_id: worker_id.clone(),
        });
        failed_guage.set(failed as i64);
    }
}
