use crate::db::types::BentoUuid;
use crate::worker_registry::worker::errors::WorkerErr;
use anyhow::Context;
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use workflow_common::CompressType;

const MAX_BENTO_API_RETRIES: usize = 5;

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
                if attempts >= MAX_BENTO_API_RETRIES {
                    return Err(WorkerErr::BentoApiConnectionFailed);
                } else {
                    tracing::warn!("Failed to connect to worker rest api, retrying (err={})", e);
                }
            }
        }
    }
}

pub async fn create_stark_job(
    api_url: &str,
    user_id: &str,
    reqs: &ProofReq,
) -> Result<BentoUuid, WorkerErr> {
    with_retry(|| async move {
        let client = Client::from_parts(
            api_url.to_string(),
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

pub async fn create_snark_job(
    api_url: &str,
    user_id: &str,
    compression: CompressType,
    reqs: &SnarkReq,
) -> Result<BentoUuid, WorkerErr> {
    with_retry(|| async move {
        let client = Client::from_parts(
            api_url.to_string(),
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
