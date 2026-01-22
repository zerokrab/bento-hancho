use bonsai_sdk::responses::{SessionStatusRes, SnarkStatusRes};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Column, Row};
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
        let raw_job_params: String = row.get("params");
        let raw_job_status: String = row.get("status");
        
        let job_params: JobParams = serde_json::from_str(&raw_job_params).unwrap();
        let job_status: JobStatus = serde_json::from_str(&raw_job_status).unwrap();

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

#[derive(PartialEq, Debug, Serialize, Deserialize)]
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

impl From<SessionStatusRes> for StarkStatus {
    fn from(value: SessionStatusRes) -> Self {
        StarkStatus {
            status: value.status,
            receipt_url: value.receipt_url,
            error_msg: value.error_msg,
            state: value.state,
            elapsed_time: value.elapsed_time,
            stats: value.stats.map(|s| SessionStats::from(s)),
        }
    }
}

#[derive(Deserialize, Serialize, Debug, PartialEq, Default)]
pub struct SnarkStatus {
    pub status: String,
    pub output: Option<String>,
    pub error_msg: Option<String>,
}

impl From<SnarkStatusRes> for SnarkStatus {
    fn from(value: SnarkStatusRes) -> Self {
        Self {
            status: value.status,
            output: value.output,
            error_msg: value.error_msg,
        }
    }
}

#[derive(Deserialize, Serialize, Debug, PartialEq)]
pub struct SessionStats {
    pub segments: usize,
    pub total_cycles: u64,
    pub cycles: u64,
}

impl From<bonsai_sdk::responses::SessionStats> for SessionStats {
    fn from(v: bonsai_sdk::responses::SessionStats) -> Self {
        Self {
            segments: v.segments,
            total_cycles: v.total_cycles,
            cycles: v.cycles,
        }
    }
}
