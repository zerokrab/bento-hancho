use crate::db::types::BentoUuid;
use anyhow::Context;
use bonsai_sdk::non_blocking::{Client, SessionId, SnarkId};
use bonsai_sdk::responses::{ProofReq, SessionStatusRes, SnarkReq, SnarkStatusRes};
use workflow_common::CompressType;

pub async fn create_stark_job(
    api_url: &str,
    user_id: &str,
    reqs: &ProofReq,
) -> anyhow::Result<BentoUuid> {
    let client = Client::from_parts(
        api_url.to_string(),
        user_id.to_string(),
        risc0_zkvm::VERSION,
    )?;

    let session = client
        .create_session(
            reqs.img.clone(),
            reqs.input.clone(),
            reqs.assumptions.clone(),
            reqs.execute_only,
        )
        .await
        .context("Failed to submit job to worker")?;

    Ok(session.uuid)
}

pub async fn create_snark_job(
    api_url: &str,
    user_id: &str,
    compression: CompressType,
    reqs: &SnarkReq,
) -> anyhow::Result<BentoUuid> {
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
}

pub(crate) async fn get_stark_job_status(
    api_url: &str,
    job_id: &str,
) -> anyhow::Result<SessionStatusRes> {
    let client = Client::from_parts(api_url.to_string(), "".to_string(), risc0_zkvm::VERSION)?;

    let session = SessionId::new(job_id.to_string());

    let status = session
        .status(&client)
        .await
        .context("Failed to get session status from worker")?;

    Ok(status)
}

pub(crate) async fn get_snark_job_status(
    api_url: &str,
    job_id: &str,
) -> anyhow::Result<SnarkStatusRes> {
    let client = Client::from_parts(api_url.to_string(), "".to_string(), risc0_zkvm::VERSION)?;

    let session = SnarkId::new(job_id.to_string());

    let status = session
        .status(&client)
        .await
        .context("Failed to get session status")?;

    Ok(status)
}
