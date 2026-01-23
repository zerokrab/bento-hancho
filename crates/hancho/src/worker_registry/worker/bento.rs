use crate::db::JobStatus;
use crate::db::types::{BentoUuid, ProofType};
use crate::worker_registry::worker::errors::WorkerErr;
use anyhow::{Context, Result};
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use workflow_common::CompressType;

const MAX_BENTO_API_RETRIES: usize = 5;

pub trait BentoAPI {
    async fn create_stark_job(
        &self,
        user_id: &str,
        reqs: &ProofReq,
    ) -> Result<BentoUuid, WorkerErr>;

    async fn create_snark_job(
        &self,
        user_id: &str,
        compression: CompressType,
        reqs: &SnarkReq,
    ) -> Result<BentoUuid, WorkerErr>;

    async fn get_job_status(&self, job_id: &BentoUuid, proof_type: ProofType) -> Result<JobStatus>;

    async fn get_stark_job_status(&self, job_id: &str) -> Result<SessionStatusRes>;

    async fn get_snark_job_status(&self, job_id: &str) -> Result<SnarkStatusRes>;
}

async fn with_retry<F, Fut, T>(mut op: F) -> Result<T, WorkerErr>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, WorkerErr>>,
{
    let mut attempts = 0;

    loop {
        attempts += 1;
        match op().await {
            Ok(res) => return Ok(res),
            Err(e) => {
                tracing::warn!("bento API request failed, retrying");
                if attempts >= MAX_BENTO_API_RETRIES {
                    return Err(WorkerErr::BentoApiConnectionFailed);
                } else {
                    tracing::warn!("Failed to connect to worker rest api, retrying (err={})", e);
                }
            }
        }
    }
}

pub struct BentoClient {
    api_url: String,
}

impl BentoClient {
    pub(crate) fn new(api_url: &str) -> Self {
        Self {
            api_url: String::from(api_url),
        }
    }
}

impl BentoAPI for BentoClient {
    async fn create_stark_job(
        &self,
        user_id: &str,
        reqs: &ProofReq,
    ) -> Result<BentoUuid, WorkerErr> {
        with_retry(|| async move {
            let client = Client::from_parts(
                self.api_url.clone(),
                user_id.to_string(),
                risc0_zkvm::VERSION,
            )?;

            let res = client
                .create_session(
                    reqs.img.clone(),
                    reqs.input.clone(),
                    reqs.assumptions.clone(),
                    reqs.execute_only,
                )
                .await;

            match res {
                Ok(session) => Ok(BentoUuid::from(session.uuid)),
                Err(e) => Err(WorkerErr::BentoApiError(e)),
            }
        })
        .await
    }

    async fn create_snark_job(
        &self,
        user_id: &str,
        compression: CompressType,
        reqs: &SnarkReq,
    ) -> Result<BentoUuid, WorkerErr> {
        with_retry(|| async move {
            let client = Client::from_parts(
                self.api_url.clone(),
                user_id.to_string(),
                risc0_zkvm::VERSION,
            )?;

            match compression {
                CompressType::Groth16 => {
                    let session = client
                        .create_snark(reqs.session_id.clone())
                        .await
                        .context("Failed to submit job to worker")?;

                    Ok(session.uuid)
                }
                CompressType::Blake3Groth16 => {
                    let id = client
                        .shrink_bitvm2(reqs.session_id.clone())
                        .await
                        .context("Failed to submit blake3groth16 job to worker")?;
                    Ok(id.uuid)
                }
                _ => panic!("Unsupported compression type"),
            }
        })
        .await
    }

    async fn get_job_status(&self, job_id: &BentoUuid, proof_type: ProofType) -> Result<JobStatus> {
        match proof_type {
            ProofType::Stark => {
                let status = self.get_stark_job_status(job_id).await?;
                Ok(status.into())
            }
            ProofType::Snark => {
                let status = self.get_snark_job_status(job_id).await?;
                Ok(status.into())
            }
        }
    }

    async fn get_stark_job_status(&self, job_id: &str) -> Result<SessionStatusRes> {
        let client = Client::from_parts(self.api_url.clone(), "".to_string(), risc0_zkvm::VERSION)?;

        let session = SessionId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status from worker")?;

        Ok(status)
    }

    async fn get_snark_job_status(&self, job_id: &str) -> Result<SnarkStatusRes> {
        let client = Client::from_parts(self.api_url.clone(), "".to_string(), risc0_zkvm::VERSION)?;

        let session = SnarkId::new(job_id.to_string());

        let status = session
            .status(&client)
            .await
            .context("Failed to get session status")?;

        Ok(status)
    }
}

#[cfg(test)]
pub mod mock {
    use super::*;
    use anyhow::anyhow;
    use std::cell::RefCell;
    use uuid::Uuid;
    pub struct MockBentoApi {
        next_stark_status: RefCell<Option<SessionStatusRes>>,
        next_snark_status: RefCell<Option<SnarkStatusRes>>,
    }

    impl MockBentoApi {
        pub fn new() -> Self {
            Self {
                next_stark_status: RefCell::new(None),
                next_snark_status: RefCell::new(None),
            }
        }
        pub fn set_next_stark_job_status(&mut self, status: SessionStatusRes) {
            *self.next_stark_status.borrow_mut() = Some(status)
        }

        pub fn set_next_snark_job_status(&mut self, status: SnarkStatusRes) {
            *self.next_snark_status.borrow_mut() = Some(status)
        }
    }

    impl BentoAPI for MockBentoApi {
        async fn create_stark_job(
            &self,
            _user_id: &str,
            _reqs: &ProofReq,
        ) -> Result<BentoUuid, WorkerErr> {
            Ok(Uuid::new_v4().to_string())
        }

        async fn create_snark_job(
            &self,
            _user_id: &str,
            _compression: CompressType,
            _reqs: &SnarkReq,
        ) -> Result<BentoUuid, WorkerErr> {
            Ok(Uuid::new_v4().to_string())
        }

        async fn get_job_status(
            &self,
            job_id: &BentoUuid,
            proof_type: ProofType,
        ) -> Result<JobStatus> {
            match proof_type {
                ProofType::Stark => {
                    let status = self.get_stark_job_status(job_id).await?;
                    Ok(status.into())
                }
                ProofType::Snark => {
                    let status = self.get_snark_job_status(job_id).await?;
                    Ok(status.into())
                }
            }
        }

        async fn get_stark_job_status(&self, _job_id: &str) -> Result<SessionStatusRes> {
            self.next_stark_status
                .borrow_mut()
                .take()
                .ok_or(anyhow!("Mock stark job status not set"))
        }

        async fn get_snark_job_status(&self, _job_id: &str) -> Result<SnarkStatusRes> {
            self.next_snark_status
                .borrow_mut()
                .take()
                .ok_or(anyhow!("Mock snark job status not set"))
        }
    }
}
