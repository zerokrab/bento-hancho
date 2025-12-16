use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkStatusRes};
use uuid::Uuid;
use bonsai_sdk::responses::SnarkReq;

pub struct JobManager {}

impl JobManager {

    pub async fn new() -> Result<Self, anyhow::Error> {
        Ok(Self {})
    }
    pub async fn create_stark_job(&self, reqs: ProofReq, api_key: String) -> Result<Uuid, anyhow::Error> {
        todo!()
    }

    pub async fn create_groth16_job(&self, reqs: SnarkReq, api_key: String) -> Result<Uuid, anyhow::Error> {
        todo!()
    }

    pub async fn create_blake3_groth16_job(&self, reqs: SnarkReq, api_key: String) -> Result<Uuid, anyhow::Error> {
        todo!()
    }

    pub async fn get_stark_job_status(&self, job_id: Uuid) -> Result<SessionStatusRes, anyhow::Error> {
        todo!()
    }

    pub async fn get_groth16_job_status(&self, job_id: Uuid) -> Result<SnarkStatusRes, anyhow::Error> {
        todo!()
    }

    pub async fn get_blake3_groth16_job_status(&self, job_id: Uuid) -> Result<SnarkStatusRes, anyhow::Error> {
        todo!()
    }
}