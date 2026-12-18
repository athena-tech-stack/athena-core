//! Compact navigation over the same authenticated resource reads as the UI.

use super::ToolApplication;
use crate::ApplicationError;
use serde_json::{json, Value};
use uuid::Uuid;

impl ToolApplication {
    pub(super) async fn context(
        &self,
        user_id: Uuid,
        input: &Value,
    ) -> Result<Value, ApplicationError> {
        match input["action"].as_str() {
            Some("identity") => {
                let user = crate::auth_routes::current_user_for_id(&self.store, user_id).await?;
                Ok(json!({"user": {
                    "id": user.id, "email": user.email, "display_name": user.display_name,
                    "selected_team_id": user.selected_team_id,
                }}))
            }
            Some("teams") => {
                let teams =
                    crate::teams::list_teams_for_user(&self.store, &self.edition, user_id).await?;
                Ok(json!({"teams": teams.into_iter().map(|team| json!({
                    "id": team.id, "name": team.name, "slug": team.slug, "role": team.role,
                    "role_name": team.role_name, "is_selected": team.is_selected,
                    "max_seats": team.max_seats, "occupied_seats": team.occupied_seats,
                })).collect::<Vec<_>>()}))
            }
            Some("labs") => {
                let team_id = input
                    .get("team_id")
                    .map(super::decode::<Uuid>)
                    .transpose()?;
                let labs = crate::labs_read::list_labs_for_user(
                    &self.store,
                    &self.runtime,
                    user_id,
                    team_id,
                )
                .await?;
                Ok(json!({"labs": labs.into_iter().map(|lab| json!({
                    "id": lab.id, "team_id": lab.team_id, "name": lab.name, "slug": lab.slug,
                    "daemon_status": lab.daemon_status,
                })).collect::<Vec<_>>()}))
            }
            Some("workspaces") => {
                let workspaces = crate::workspaces_read::list_workspaces_for_user(
                    &self.store,
                    &self.runtime,
                    super::decode(&input["lab_id"])?,
                    user_id,
                )
                .await?;
                Ok(
                    json!({"workspaces": workspaces.into_iter().map(|workspace| json!({
                    "id": workspace.id, "name": workspace.name, "repo_id": workspace.repo_id,
                    "repo_url": workspace.repo_url, "status": workspace.status,
                    "connected_daemon_count": workspace.connected_daemon_count,
                })).collect::<Vec<_>>()}),
                )
            }
            Some("limits") => {
                let team_id = super::decode(&input["team_id"])?;
                self.store
                    .authorize_team_action(team_id, user_id, athena_core_control::TeamAction::View)
                    .await
                    .map_err(crate::session_api::lifecycle_store_error)?;
                let limits = self
                    .edition
                    .limits
                    .team_limits(self.store.pool(), team_id)
                    .await
                    .map_err(ApplicationError::known_from_store_error)?;
                Ok(json!({"team_id": team_id, "limits": {
                    "max_seats": limits.max_seats, "max_concurrent_runs": limits.max_concurrent_runs,
                    "max_active_agent_transcripts": limits.max_active_agent_transcripts,
                    "max_labs_per_team": limits.max_labs_per_team,
                    "workspace_limit_per_team": limits.workspace_limit_per_team,
                    "live_daemon_endpoint_limit_per_team": limits.live_daemon_endpoint_limit_per_team,
                    "live_runner_endpoint_limit_per_team": limits.live_runner_endpoint_limit_per_team,
                }}))
            }
            _ => Err(ApplicationError::known_invalid(
                "invalid_context_action",
                "action",
                "Unknown context action",
            )),
        }
    }
}
