use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use sqlx::types::Json;
use taskdb::JobState;
use workflow_common::CompressType;

pub type JobRequestId = String;
pub type BentoUuid = String;
pub type WorkerId = String;

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct JobRequest {
    pub id: JobRequestId,
    pub user_id: String,
    pub state: JobState,
    pub created_at: DateTime<Utc>,
    pub last_updated: Option<DateTime<Utc>>,
    pub retries: u32,
    pub params: JobParams,
    pub status: JobStatus,
}

impl JobRequest {
    pub fn from_row(row: &SqliteRow) -> Self {
        let job_type: String = row.get("job_type");
        let raw_job_params: String = row.get("params");
        let raw_job_status: String = row.get("status");

        let (job_params, job_status) = match job_type.as_str() {
            "Stark" => (
                JobParams::Stark(serde_json::from_str(&raw_job_params).unwrap()),
                JobStatus::Stark(serde_json::from_str(&raw_job_status).unwrap()),
            ),
            "Snark" => (
                JobParams::Snark(serde_json::from_str(&raw_job_params).unwrap()),
                JobStatus::Snark(serde_json::from_str(&raw_job_status).unwrap()),
            ),
            _ => panic!("Unknown job type: {}", job_type),
        };

        JobRequest {
            id: row.get("id"),
            user_id: row.get("user_id"),
            state: row.get("state"),
            created_at: row.get("created_at"),
            last_updated: row.get("last_updated"),
            retries: row.get("retries"),
            params: job_params,
            status: job_status,
        }
    }
}

#[derive(PartialEq, Debug)]
pub enum JobParams {
    Stark(StarkParams),
    Snark(SnarkParams),
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
pub struct StarkParams {
    pub image_id: String,
    pub input_id: String,
    pub assumptions: Json<Vec<String>>,
    pub exec_only: bool,
    pub exec_cycle_limit: Option<u64>,
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
pub struct SnarkParams {
    pub session_id: String,
    pub compression: CompressType,
}

#[derive(sqlx::FromRow, Debug, PartialEq)]
pub struct ExecStats {
    pub image_id: String,
    pub input_id: String,
    pub cycle_count: i32,
    pub segments: i32,
    pub total_cycles: i32,
}

#[derive(sqlx::FromRow, Debug)]
pub struct WorkerJobEntry {
    pub id: BentoUuid,
    pub worker_id: WorkerId,
    pub request_id: JobRequestId,
    pub state: JobState,
    pub created_at: DateTime<Utc>,
    pub expected_by: Option<DateTime<Utc>>,
    pub last_updated: Option<String>,
}

#[derive(Deserialize, Serialize, Debug, PartialEq)]
pub enum JobStatus {
    Stark(StarkStatus),
    Snark(SnarkStatus),
}

#[derive(Deserialize, Serialize, Debug, PartialEq, Default)]
pub struct StarkStatus {
    pub status: String,
    pub receipt_url: Option<String>,
    pub error_msg: Option<String>,
    pub state: Option<String>,
    pub elapsed_time: Option<f64>,
    pub stats: Option<SessionStats>,
}

#[derive(Deserialize, Serialize, Debug, PartialEq, Default)]
pub struct SnarkStatus {
    pub status: String,
    pub output: Option<String>,
    pub error_msg: Option<String>,
}

#[derive(Deserialize, Serialize, Debug, PartialEq)]
pub struct SessionStats {
    pub segments: usize,
    pub total_cycles: u64,
    pub cycles: u64,
}
