//! Transport tests inject an edition policy without making Core depend on Hosted.

use std::{future::Future, pin::Pin};

use athena_core_control::ScopeAction;
use athena_core_control_service::store::{authorization::TeamAccessPolicy, StoreError};
use sqlx::PgConnection;
use uuid::Uuid;

#[derive(Debug)]
pub(crate) struct SuspendedTeam(pub Uuid);

impl TeamAccessPolicy for SuspendedTeam {
    fn check<'a>(
        &'a self,
        _connection: &'a mut PgConnection,
        team_id: Uuid,
        action: ScopeAction,
    ) -> Pin<Box<dyn Future<Output = Result<(), StoreError>> + Send + 'a>> {
        Box::pin(async move {
            let read_or_recovery = match action {
                ScopeAction::Team(action) => action.is_read_only(),
                ScopeAction::Lab(action) => action.is_read_only(),
            };
            if team_id == self.0 && !read_or_recovery {
                return Err(StoreError::Forbidden(
                    "Team is suspended and read-only".into(),
                ));
            }
            Ok(())
        })
    }
}
