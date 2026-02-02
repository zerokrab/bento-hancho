// mod common;
//
// use crate::common::docker::{setup_docker_manager, setup_docker_worker};
// use crate::common::jobs::{
//     create_snark_job, create_stark_job, wait_for_snark_job_completion,
//     wait_for_stark_job_completion,
// };
// use crate::common::workers::setup_workers;
// use crate::common::{HANCHO_URL, init_logger};
// use bonsai_sdk::non_blocking::Client;
// use hancho::api::client::HanchoClient;
// use tokio::try_join;

// #[tokio::test]
// async fn test_create_stark_job() -> anyhow::Result<()> {
//     init_logger("debug");
//
//     let (_worker1, _worker2) =
//         try_join!(setup_docker_worker(1, true), setup_docker_worker(2, true),)?;
//
//     let _manager = setup_docker_manager(true).await?; // Started last => dropped last
//
//     let hancho_client = HanchoClient::new(HANCHO_URL.to_string());
//
//     setup_workers(&hancho_client, 2).await?;
//     tracing::info!("Worker configuration complete");
//
//     // Call hancho /sessions/create with job info
//     let bonsai_client =
//         Client::from_parts(HANCHO_URL.to_string(), "".to_string(), risc0_zkvm::VERSION)?;
//
//     let session = create_stark_job(&bonsai_client).await?;
//
//     let status = wait_for_stark_job_completion(&bonsai_client, &session.uuid.to_string()).await?;
//
//     assert_eq!(status.status, "SUCCEEDED");
//     // Per docs: If the status is RUNNING, this is a indication of where in the proving pipeline the session currently is, otherwise it is None.
//     // Reality: rest_api returns Some("") instead of None...
//     assert_eq!(status.state, Some(String::from("")));
//
//     let snark_id = create_snark_job(&bonsai_client, &session.uuid).await?;
//
//     let status = wait_for_snark_job_completion(&bonsai_client, &snark_id.uuid.to_string()).await?;
//
//     assert_eq!(status.status, "SUCCEEDED");
//
//     Ok(())
// }
