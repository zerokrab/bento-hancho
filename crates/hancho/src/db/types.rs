use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use sqlx::types::Json;
use taskdb::JobState;
use workflow_common::CompressType;

#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct JobEntry {
    pub id: String,
    pub worker_id: String,
    pub user_id: String,
    pub state: JobState,
    pub created_at: DateTime<Utc>,
    pub last_update: Option<DateTime<Utc>>,
    pub retries: u32,
    pub params: JobParams,
}

impl JobEntry {
    pub fn from_row(row: &SqliteRow) -> Self {
        let job_type: String = row.get("job_type");
        let raw_job_params: String = row.get("params");

        let job_params = match job_type.as_str() {
            "Stark" => JobParams::Stark(serde_json::from_str(&raw_job_params).unwrap()),
            "Snark" => JobParams::Snark(serde_json::from_str(&raw_job_params).unwrap()),
            _ => panic!("Unknown job type: {}", job_type),
        };

        JobEntry {
            id: row.get("id"),
            worker_id: row.get("worker_id"),
            user_id: row.get("user_id"),
            state: row.get("state"),
            created_at: row.get("created_at"),
            last_update: row.get("last_update"),
            retries: row.get("retries"),
            params: job_params,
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
pub struct RetryJobEntry {
    pub id: String,
    pub parent_job: String,
    pub state: JobState,
    pub last_update: Option<String>,
}
