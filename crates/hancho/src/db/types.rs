use bonsai_sdk::responses::{SessionStatusRes, SnarkStatusRes};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::sqlite::{SqliteArgumentValue, SqliteRow, SqliteTypeInfo, SqliteValueRef};
use sqlx::types::Json;
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use workflow_common::CompressType;

pub type JobRequestId = String;
pub type BentoUuid = String;
pub type WorkerId = String;

#[derive(PartialEq, Debug)]
pub enum ProofType {
    Stark,
    Snark,
}

impl std::fmt::Display for ProofType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stark => write!(f, "Stark"),
            Self::Snark => write!(f, "Snark"),
        }
    }
}

/// Inbound request for a proof.
#[derive(sqlx::FromRow, PartialEq, Debug)]
pub struct JobRequest {
    pub id: JobRequestId,
    pub user_id: String,
    pub state: BentoJobState,
    pub created_at: DateTime<Utc>,
    pub last_updated: Option<DateTime<Utc>>,
    pub retries: u32,
    pub proof_type: ProofType,
    pub params: JobParams,
    pub status: JobStatus,
}

impl JobRequest {
    pub fn from_row(row: &SqliteRow) -> Self {
        let raw_job_params: String = row.get("params");
        let raw_job_status: String = row.get("status");

        let job_params: JobParams = serde_json::from_str(&raw_job_params).unwrap();
        let job_status: JobStatus = serde_json::from_str(&raw_job_status).unwrap();

        let proof_type = match row.get("proof_type") {
            "Stark" => ProofType::Stark,
            "Snark" => ProofType::Snark,
            _ => unreachable!(),
        };

        Self {
            id: row.get("id"),
            user_id: row.get("user_id"),
            state: row.get("state"),
            created_at: row.get("created_at"),
            last_updated: row.get("last_updated"),
            retries: row.get("retries"),
            proof_type,
            params: job_params,
            status: job_status,
        }
    }
}

#[derive(PartialEq, Debug, Serialize, Deserialize)]
pub enum JobParams {
    Stark {
        image_id: String,
        input_id: String,
        assumptions: Json<Vec<String>>,
        exec_only: bool,
        exec_cycle_limit: Option<u64>,
    },
    Snark {
        session_id: String,
        compression: CompressType,
    },
}

impl Display for JobParams {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stark {
                image_id,
                input_id,
                assumptions,
                exec_only,
                exec_cycle_limit,
            } => write!(
                f,
                "image: {image_id}, input: {input_id}, assumptions: {assumptions:?}, exec_only: {exec_only}, exec_cycle_limit: {exec_cycle_limit:?}",
            ),
            Self::Snark {
                session_id,
                compression,
            } => write!(f, "session_id: {session_id}, compression: {compression:?}",),
        }
    }
}

#[derive(sqlx::FromRow, Debug, PartialEq)]
pub struct ExecStats {
    pub image_id: String,
    pub input_id: String,
    pub cycle_count: i32,
    pub segments: i32,
    pub total_cycles: i32,
}

#[derive(sqlx::FromRow, Debug, Clone)]
pub struct WorkerJobEntry {
    pub id: BentoUuid,
    pub worker_id: WorkerId,
    pub request_id: JobRequestId,
    pub state: BentoJobState,
    pub created_at: DateTime<Utc>,
    pub expected_by: Option<DateTime<Utc>>,
    pub last_updated: Option<String>,
}

impl WorkerJobEntry {
    pub fn is_overdue(&self, timeout_multiplier: f64, now: DateTime<Utc>) -> bool {
        match self.expected_by {
            None => false,
            Some(expected_by) => {
                let estimated = expected_by - self.created_at;
                let estimated_ms = estimated.num_milliseconds();
                let scaled_ms = (estimated_ms as f64 * timeout_multiplier) as i64;
                let scaled = chrono::Duration::milliseconds(scaled_ms);
                let deadline = self.created_at + scaled;
                now >= deadline
            }
        }
    }
}

#[derive(Deserialize, Serialize, Debug, PartialEq, Clone)]
pub enum BentoJobState {
    Running,
    Succeeded,
    Failed,
}

impl From<String> for BentoJobState {
    fn from(value: String) -> Self {
        match value.as_str() {
            "RUNNING" => Self::Running,
            "SUCCEEDED" => Self::Succeeded,
            "FAILED" => Self::Failed,
            _ => unreachable!(),
        }
    }
}

impl From<taskdb::JobState> for BentoJobState {
    fn from(value: taskdb::JobState) -> Self {
        match value {
            taskdb::JobState::Running => Self::Running,
            taskdb::JobState::Failed => Self::Failed,
            taskdb::JobState::Done => Self::Succeeded,
        }
    }
}

impl FromStr for BentoJobState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "RUNNING" => Ok(Self::Running),
            "SUCCEEDED" => Ok(Self::Succeeded),
            "FAILED" => Ok(Self::Failed),
            _ => unreachable!(),
        }
    }
}

impl std::fmt::Display for BentoJobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Running => write!(f, "RUNNING"),
            Self::Succeeded => write!(f, "SUCCEEDED"),
            Self::Failed => write!(f, "FAILED"),
        }
    }
}

impl sqlx::Type<sqlx::Sqlite> for BentoJobState {
    fn type_info() -> SqliteTypeInfo {
        <String as sqlx::Type<sqlx::Sqlite>>::type_info()
    }
}

impl<'q> sqlx::Encode<'q, sqlx::Sqlite> for BentoJobState {
    fn encode_by_ref(
        &self,
        args: &mut Vec<SqliteArgumentValue<'q>>,
    ) -> Result<IsNull, BoxDynError> {
        args.push(SqliteArgumentValue::Text(std::borrow::Cow::Owned(
            self.to_string(),
        )));
        Ok(IsNull::No)
    }
}

impl<'r> sqlx::Decode<'r, sqlx::Sqlite> for BentoJobState {
    fn decode(value: SqliteValueRef<'r>) -> Result<Self, BoxDynError> {
        let s = <String as sqlx::Decode<sqlx::Sqlite>>::decode(value)?;
        s.parse().map_err(Into::into)
    }
}

#[derive(Deserialize, Serialize, Debug, PartialEq)]
pub enum JobStatus {
    Stark {
        status: BentoJobState,
        receipt_url: Option<String>,
        error_msg: Option<String>,
        state: Option<String>,
        elapsed_time: Option<f64>,
        stats: Option<SessionStats>,
    },
    Snark {
        status: BentoJobState,
        output: Option<String>,
        error_msg: Option<String>,
    },
}

impl JobStatus {
    // Returns the contained BentoJobState.
    // Yes, status == state, blame bento.
    pub fn status(&self) -> BentoJobState {
        match self {
            Self::Stark { status, .. } | Self::Snark { status, .. } => status.clone(),
        }
    }
}

impl From<SessionStatusRes> for JobStatus {
    fn from(value: SessionStatusRes) -> Self {
        Self::Stark {
            status: BentoJobState::from(value.status),
            receipt_url: value.receipt_url,
            error_msg: value.error_msg,
            state: value.state,
            elapsed_time: value.elapsed_time,
            stats: value.stats.map(SessionStats::from),
        }
    }
}

impl From<SnarkStatusRes> for JobStatus {
    fn from(value: SnarkStatusRes) -> Self {
        Self::Snark {
            status: BentoJobState::from(value.status),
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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, TimeZone};

    #[test]
    fn worker_job_not_overdue_before_scaled_deadline() {
        let created_at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let estimated = Duration::seconds(10);
        let expected_by = created_at + estimated;

        let job = WorkerJobEntry {
            id: "job".to_string(),
            worker_id: "worker".to_string(),
            request_id: "req".to_string(),
            state: BentoJobState::Running,
            created_at,
            expected_by: Some(expected_by),
            last_updated: None,
        };

        // With multiplier 2.0, deadline is created_at + 20s.
        let now = created_at + Duration::seconds(15);
        assert!(!job.is_overdue(2.0, now));
    }

    #[test]
    fn worker_job_overdue_after_scaled_deadline() {
        let created_at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let estimated = Duration::seconds(10);
        let expected_by = created_at + estimated;

        let job = WorkerJobEntry {
            id: "job".to_string(),
            worker_id: "worker".to_string(),
            request_id: "req".to_string(),
            state: BentoJobState::Running,
            created_at,
            expected_by: Some(expected_by),
            last_updated: None,
        };

        // With multiplier 2.0, deadline is created_at + 20s.
        let now = created_at + Duration::seconds(25);
        assert!(job.is_overdue(2.0, now));
    }

    #[test]
    fn worker_job_without_expected_by_is_never_overdue() {
        let created_at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();

        let job = WorkerJobEntry {
            id: "job".to_string(),
            worker_id: "worker".to_string(),
            request_id: "req".to_string(),
            state: BentoJobState::Running,
            created_at,
            expected_by: None,
            last_updated: None,
        };

        let now = created_at + Duration::seconds(1000);
        assert!(!job.is_overdue(2.0, now));
    }
}

#[cfg(test)]
mod string_repr_tests {
    use super::*;

    #[test]
    fn proof_type_display_strings() {
        assert_eq!(ProofType::Stark.to_string(), "Stark");
        assert_eq!(ProofType::Snark.to_string(), "Snark");
    }

    #[test]
    fn bento_job_state_display_and_parse() {
        assert_eq!(BentoJobState::Running.to_string(), "RUNNING");
        assert_eq!(BentoJobState::Succeeded.to_string(), "SUCCEEDED");
        assert_eq!(BentoJobState::Failed.to_string(), "FAILED");

        assert_eq!(
            "RUNNING".parse::<BentoJobState>(),
            Ok(BentoJobState::Running)
        );
        assert_eq!(
            "SUCCEEDED".parse::<BentoJobState>(),
            Ok(BentoJobState::Succeeded)
        );
        assert_eq!("FAILED".parse::<BentoJobState>(), Ok(BentoJobState::Failed));

        assert_eq!(
            BentoJobState::from("RUNNING".to_string()),
            BentoJobState::Running
        );
        assert_eq!(
            BentoJobState::from("SUCCEEDED".to_string()),
            BentoJobState::Succeeded
        );
        assert_eq!(
            BentoJobState::from("FAILED".to_string()),
            BentoJobState::Failed
        );
    }
}
