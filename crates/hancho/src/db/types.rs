use chrono::{DateTime, Utc};
use taskdb::JobState;

#[derive(sqlx::Type, PartialEq, Debug)]
pub enum JobType {
    Stark,
    Groth16,
    Groth16Blake3,
}

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct JobEntry {
    pub id: String,
    pub job_type: JobType,
    pub worker_id: String,
    pub user_id: String,
    pub state: JobState,
    pub last_update: Option<DateTime<Utc>>,
    pub retries: u32,

    // Stark-only Fields
    pub image_id: Option<String>,
    pub input_id: Option<String>,
    pub exec_only: Option<bool>,

    // Snark-only Fields
    pub session_id: Option<String>,
}

#[derive(sqlx::FromRow, Debug)]
pub struct ExecStats {
    pub image_id: String,
    pub input_id: String,
    pub cycle_count: i32,
    pub segments: i32,
    pub total_cycles: i32,
}

#[derive(sqlx::FromRow, Debug)]
pub struct RetryJobEntry {
    pub id: String,
    pub parent_job: String,
    pub state: JobState,
    pub last_update: Option<String>,
}
