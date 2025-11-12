use axum::async_trait;
use bonsai_sdk::SdkErr;
use bonsai_sdk::blocking::{Client, SessionId, SnarkId};
use sqlx::{Executor, PgPool};

#[async_trait]
pub trait BonsaiClient: Send + Sync {
    fn create_session(
        &self,
        img_id: String,
        input_id: String,
        assumptions: Vec<String>,
        execute_only: bool,
    ) -> Result<SessionId, SdkErr>;

    fn create_snark(&self, session_id: String) -> Result<SnarkId, SdkErr>;
}
#[async_trait]
impl BonsaiClient for Client {
    fn create_session(
        &self,
        img_id: String,
        input_id: String,
        assumptions: Vec<String>,
        execute_only: bool,
    ) -> Result<SessionId, SdkErr> {
        self.create_session(img_id, input_id, assumptions, execute_only)
    }

    fn create_snark(&self, session_id: String) -> Result<SnarkId, SdkErr> {
        self.create_snark(session_id)
    }
}

