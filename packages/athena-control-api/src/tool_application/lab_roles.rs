//! Custom Lab Role MCP tool backed by the canonical RBAC store and audit log.

use athena_core_control_service::store::rbac::LabRoleCaller;
use serde_json::{json, Value};
use uuid::Uuid;

use super::{ToolApplication, ToolPrincipal};
use crate::{
    rbac_routes::{project_custom_lab_role, project_lab_roles_list},
    ApplicationError,
};

fn role_caller(principal: &ToolPrincipal) -> Result<LabRoleCaller, ApplicationError> {
    match principal {
        ToolPrincipal::Human { user_id, .. } => Ok(LabRoleCaller::Human { user_id: *user_id }),
        ToolPrincipal::LabCredential(credential) => Ok(LabRoleCaller::LabCredential {
            credential_id: credential.id,
        }),
        ToolPrincipal::Agent { .. } => Err(ApplicationError::known_forbidden(
            "In-session Agents cannot manage Lab Roles",
        )),
    }
}

pub(super) async fn execute(
    app: &ToolApplication,
    principal: &ToolPrincipal,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let caller = role_caller(principal)?;
    let lab_id: Uuid = super::decode(&input["lab_id"])?;
    match input["action"].as_str() {
        Some("list") => {
            let custom_roles = app
                .store
                .list_lab_roles_for_caller(lab_id, &caller)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            Ok(project_lab_roles_list(custom_roles))
        }
        Some("get") => {
            let role_id: Uuid = super::decode(&input["role_id"])?;
            let role = app
                .store
                .get_lab_role_for_caller(lab_id, role_id, &caller)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            Ok(json!({ "role": project_custom_lab_role(role) }))
        }
        Some("create") => {
            let name: String = super::decode(&input["name"])?;
            let description: Option<String> = input
                .get("description")
                .map(super::decode)
                .transpose()?
                .flatten();
            let actions: Vec<String> = super::decode(&input["actions"])?;
            let role = app
                .store
                .create_lab_role_for_caller(
                    lab_id,
                    &caller,
                    &name,
                    description.as_deref(),
                    &actions,
                )
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            Ok(json!({ "role": project_custom_lab_role(role) }))
        }
        Some("update") => {
            let role_id: Uuid = super::decode(&input["role_id"])?;
            let name: Option<String> = input.get("name").map(super::decode).transpose()?;
            let description: Option<Option<String>> =
                input.get("description").map(super::decode).transpose()?;
            let actions: Option<Vec<String>> =
                input.get("actions").map(super::decode).transpose()?;
            let description_ref = description.as_ref().map(|inner| inner.as_deref());
            let role = app
                .store
                .update_lab_role_for_caller(
                    lab_id,
                    role_id,
                    &caller,
                    name.as_deref(),
                    description_ref,
                    actions.as_deref(),
                )
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            Ok(json!({ "role": project_custom_lab_role(role) }))
        }
        Some("delete") => {
            let role_id: Uuid = super::decode(&input["role_id"])?;
            app.store
                .delete_lab_role_for_caller(lab_id, role_id, &caller)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            Ok(json!({ "role_id": role_id, "deleted": true }))
        }
        _ => Err(ApplicationError::known_invalid(
            "invalid_lab_role_action",
            "action",
            "Unknown lab role action",
        )),
    }
}

/// Strictly read-only assignable-role discovery for both in-session Agents and MCP clients.
///
/// Computes assignability against the caller's exact effective role ceiling (for an
/// in-session Agent, the intersection of the owning user's live Lab Role and the Agent's
/// pinned `AgentAuthority`). Never exposes any mutation path.
pub(super) async fn execute_assignable(
    app: &ToolApplication,
    lab_id: Uuid,
    principal: &ToolPrincipal,
) -> Result<Value, ApplicationError> {
    let (caller_role_name, caller_role_ref, roles) = match principal {
        ToolPrincipal::Human { user_id, .. } => {
            let (caller_role, roles) = app
                .store
                .list_assignable_lab_roles(lab_id, *user_id)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            (
                caller_role.name().to_owned(),
                Some(caller_role.role_ref()),
                roles,
            )
        }
        ToolPrincipal::Agent { agent_id, .. } => {
            let grant = app
                .store
                .resolve_agent_grant(lab_id, *agent_id)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            let roles = app
                .store
                .list_lab_roles_for_ceiling(lab_id, grant.roles())
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            let role = grant.named_role();
            (
                role.map_or("Restricted", |r| r.name()).to_owned(),
                role.map(|r| r.role_ref()),
                roles,
            )
        }
        ToolPrincipal::LabCredential(credential) => {
            let effective_role = credential
                .effective_lab_role
                .as_ref()
                .ok_or_else(|| ApplicationError::known_forbidden("Missing Lab credential role"))?;
            let roles = app
                .store
                .list_assignable_lab_roles_for_effective_role(lab_id, effective_role)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            (
                effective_role.name().to_owned(),
                Some(effective_role.role_ref()),
                roles,
            )
        }
    };

    Ok(project_assignable_roles(
        caller_role_name,
        caller_role_ref,
        roles,
    ))
}

fn project_assignable_roles(
    caller_role_name: String,
    caller_role_ref: Option<athena_core_control::LabRoleRef>,
    roles: Vec<(athena_core_control::LabRoleRef, String, Vec<String>, bool)>,
) -> Value {
    let role_items: Vec<Value> = roles
        .into_iter()
        .map(|(role_ref, name, actions, assignable)| {
            json!({
                "role": role_ref,
                "name": name,
                "actions": actions,
                "action_count": actions.len(),
                "assignable": assignable,
            })
        })
        .collect();

    json!({
        "caller_role_name": caller_role_name,
        "caller_role": caller_role_ref,
        "roles": role_items,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::{LabRole, LabRoleRef};

    #[test]
    fn assignable_roles_include_action_ids_independent_of_assignability() {
        let viewer = LabRoleRef::built_in(LabRole::Viewer);
        let actions: Vec<_> = LabRole::Viewer
            .actions()
            .iter()
            .map(|a| a.id().to_owned())
            .collect();
        let custom = LabRoleRef::custom(Uuid::nil());
        let result = project_assignable_roles(
            "viewer".into(),
            Some(viewer),
            vec![
                (viewer, "viewer".into(), actions.clone(), true),
                (custom, "custom".into(), vec!["extra".into()], false),
            ],
        );
        let roles = &result["roles"];
        assert_eq!(roles[0]["actions"], json!(actions));
        assert_eq!(roles[0]["action_count"], actions.len());
        assert_eq!(roles[0]["assignable"], true);
        assert_eq!(roles[1]["actions"], json!(["extra"]));
        assert_eq!(roles[1]["action_count"], 1);
        assert_eq!(roles[1]["assignable"], false);
    }
}
