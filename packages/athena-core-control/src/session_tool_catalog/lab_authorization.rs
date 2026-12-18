//! Canonical Lab-RBAC authorization policy for session and MCP tools.
//!
//! This module is the single owner mapping catalog tools (and their concrete
//! action inputs) to `LabAction` requirements and declaring which tools are
//! admissible for non-human `LabCredential` principals (Option A: strictly
//! lab-scoped resources; no human-private sessions, attachments, or Agents).

use std::collections::BTreeSet;

use serde_json::Value;

use crate::authorization::LabAction;

use super::{catalog, ExternalToolScope, ToolSurface};

/// Whether a tool may be exposed and invoked by a non-human `LabCredential`
/// principal (e.g., `/mcp/labs/{lab_id}`).
///
/// Non-human Lab credentials are authorized purely by their bound lab and
/// `EffectiveLabRole`. They cannot access team-level human tools, account
/// navigation, caller-private session attachments, or owner-private Agents.
pub fn tool_supports_lab_credential(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "athena_skill"
            | "athena_people"
            | "athena_link"
            | "athena_get_discovery"
            | "athena_list_image_specs"
            | "athena_image_build"
            | "athena_run_plan"
            | "athena_run_get"
            | "athena_run_control"
            | "athena_node_control"
            | "athena_run_profile"
            | "athena_gate_get"
            | "athena_create_gate"
            | "athena_gate_control"
            | "athena_artifact"
            | "athena_observe"
            | "athena_note"
            | "athena_compute"
            | "athena_compute_pool"
            | "athena_compute_identity"
            | "athena_credential"
            | "athena_list_model_routes"
            | "athena_publish_commit"
            | "athena_code_bundle"
            | "athena_repo"
            | "athena_lab_role"
            | "athena_assignable_roles"
    )
}

/// Minimum `LabAction` required to advertise a tool in lab-role tool listings.
///
/// Team-only, account-only, and agent-local tools return `None`.
pub fn tool_discovery_lab_action(tool_name: &str) -> Option<LabAction> {
    match tool_name {
        // Team-level, account-level, and agent-local tools have no lab action.
        "athena_lab"
        | "athena_model"
        | "athena_model_connection"
        | "athena_context"
        | "tool_search"
        | "request_user_input"
        | "current_time"
        | "sleep" => None,
        // Universal lab helpers:
        "athena_skill" | "athena_people" | "athena_link" | "athena_assignable_roles" => {
            Some(LabAction::View)
        }
        // Discovery, planning, and image inspection:
        "athena_get_discovery" | "athena_run_plan" | "athena_list_image_specs" => {
            Some(LabAction::ViewWorkspaces)
        }
        // Runs & observability:
        "athena_run_get" | "athena_observe" => Some(LabAction::ViewRuns),
        "athena_run_control" | "athena_node_control" => Some(LabAction::ManageRuns),
        // Gates & run profiles:
        "athena_gate_get" => Some(LabAction::ViewGates),
        "athena_create_gate" | "athena_gate_control" => Some(LabAction::ManageGates),
        "athena_run_profile" => Some(LabAction::ViewRunProfiles),
        // Artifacts, memory, inspectors:
        "athena_artifact" => Some(LabAction::ViewArtifacts),
        "athena_note" => Some(LabAction::ViewNotes),
        "athena_inspector" => Some(LabAction::ViewOverlayInspectors),
        // Compute, credentials, inference:
        "athena_compute" | "athena_compute_pool" | "athena_compute_identity" => {
            Some(LabAction::ViewCompute)
        }
        "athena_credential" => Some(LabAction::ViewCredentials),
        "athena_list_model_routes" => Some(LabAction::UseInferenceConnections),
        // Code publication, bundles, images, shell, and workspace editing:
        "athena_publish_commit" | "athena_code_bundle" => Some(LabAction::PublishCode),
        "athena_image_build" => Some(LabAction::ViewWorkspaces),
        "apply_patch" => Some(LabAction::EditCode),
        "exec_command" | "write_stdin" | "athena_python" => Some(LabAction::ExecShell),
        "athena_attachment_git" | "athena_place_session_attachment" => {
            Some(LabAction::ManageWorkspaces)
        }
        // Sessions, attachments, agents, repos:
        "athena_web" | "athena_agent_control" => Some(LabAction::UseSessions),
        "athena_session" | "athena_agent_get" => Some(LabAction::ViewSessions),
        "athena_session_repo" => Some(LabAction::ViewAttachments),
        "athena_repo" => Some(LabAction::ViewWorkspaces),
        "athena_lab_role" => Some(LabAction::ViewRoles),
        _ => None,
    }
}

/// Exact `LabAction` required to invoke `tool_name` with `input`.
///
/// Multi-action tools refine their discovery action according to `input["action"]`
/// so mutating and destructive calls never fall through to read-only `View*`
/// permissions.
pub fn tool_call_required_lab_action(tool_name: &str, input: &Value) -> Option<LabAction> {
    let sub_action = input.get("action").and_then(Value::as_str);
    match (tool_name, sub_action) {
        ("athena_attachment_git", Some("publish")) => Some(LabAction::PublishCode),
        ("athena_run_plan", Some("preview")) => Some(LabAction::ViewWorkspaces),
        ("athena_run_plan", Some("create" | "prepare_and_start")) => Some(LabAction::CreateRuns),
        ("athena_run_control", Some("start")) => Some(LabAction::CreateRuns),
        ("athena_run_control", Some("pause" | "resume" | "kill")) => Some(LabAction::ManageRuns),
        ("athena_run_control", Some("delete")) => Some(LabAction::DeleteRuns),
        ("athena_note", Some("list" | "get" | "history" | "namespaces")) => {
            Some(LabAction::ViewNotes)
        }
        ("athena_note", Some("save" | "delete")) => Some(LabAction::ManageNotes),
        ("athena_artifact", Some("search" | "get" | "lineage")) => Some(LabAction::ViewArtifacts),
        ("athena_artifact", Some("delete")) => Some(LabAction::ManageArtifacts),
        ("athena_credential", Some("list" | "get")) => Some(LabAction::ViewCredentials),
        ("athena_credential", Some("create" | "update" | "delete")) => {
            Some(LabAction::ManageCredentials)
        }
        ("athena_compute_pool", Some("list" | "get")) => Some(LabAction::ViewCompute),
        ("athena_compute_pool", Some("create" | "update" | "delete")) => {
            Some(LabAction::ManageCompute)
        }
        ("athena_compute_identity", Some("list")) => Some(LabAction::ViewCompute),
        ("athena_compute_identity", Some("create" | "rotate_token" | "revoke")) => {
            Some(LabAction::ManageCompute)
        }
        ("athena_run_profile", Some("list" | "get")) => Some(LabAction::ViewRunProfiles),
        ("athena_run_profile", Some("create" | "delete")) => Some(LabAction::ManageRunProfiles),
        ("athena_image_build", Some("get")) => Some(LabAction::ViewWorkspaces),
        ("athena_image_build", Some("start" | "cancel")) => Some(LabAction::ManageSessionImages),
        ("athena_repo", Some("get" | "branches" | "attachments")) => {
            Some(LabAction::ViewWorkspaces)
        }
        ("athena_repo", Some("create_branch" | "retire_branch")) => {
            Some(LabAction::ManageWorkspaces)
        }
        ("athena_session", Some("list" | "get" | "processes")) => Some(LabAction::ViewSessions),
        (
            "athena_session",
            Some("create" | "rename" | "archive" | "set_authoring_pool" | "prepare"),
        ) => Some(LabAction::ManageSessions),
        ("athena_session_repo", Some("list")) => Some(LabAction::ViewAttachments),
        ("athena_session_repo", Some("add" | "remove" | "select_branch")) => {
            Some(LabAction::ManageAttachments)
        }
        ("athena_lab_role", Some("list" | "get")) => Some(LabAction::ViewRoles),
        ("athena_lab_role", Some("create" | "update" | "delete")) => Some(LabAction::ManageRoles),
        _ => tool_discovery_lab_action(tool_name),
    }
}

/// Return the sorted list of Lab-scoped MCP tool names exposed when a role
/// grants `actions`.
pub fn lab_mcp_tools_for_actions(actions: &BTreeSet<LabAction>) -> Vec<String> {
    let mut tools: Vec<String> = catalog()
        .tools
        .iter()
        .filter(|descriptor| {
            descriptor.surfaces.contains(&ToolSurface::Mcp)
                && tool_supports_lab_credential(&descriptor.name)
                && tool_discovery_lab_action(&descriptor.name)
                    .is_some_and(|required| required.is_granted_by(actions))
        })
        .map(|descriptor| descriptor.name.clone())
        .collect();
    tools.sort();
    tools
}

/// Returns whether `tool_name` uses a lab-scoped `ExternalToolScope`
/// (`LabOrSession`) or accepts an explicit `lab_id` parameter under `None`.
pub fn tool_accepts_explicit_lab_id(tool_name: &str) -> bool {
    catalog().tools.iter().any(|descriptor| {
        if descriptor.name != tool_name {
            return false;
        }
        match &descriptor.external_scope {
            ExternalToolScope::LabOrSession { .. } => true,
            ExternalToolScope::Session {} => false,
            ExternalToolScope::None {} => descriptor
                .input_schema
                .get("properties")
                .and_then(Value::as_object)
                .is_some_and(|props| props.contains_key("lab_id")),
        }
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::session_tool_catalog::{InputProjection, ToolMutationTier};

    const NON_LAB_TOOLS: &[&str] = &[
        "athena_lab",
        "athena_model",
        "athena_model_connection",
        "athena_context",
        "tool_search",
        "request_user_input",
        "current_time",
        "sleep",
    ];

    #[test]
    fn every_catalog_tool_and_action_has_explicit_lab_authorization() {
        for descriptor in &catalog().tools {
            let name = descriptor.name.as_str();
            let discovery = tool_discovery_lab_action(name);
            if NON_LAB_TOOLS.contains(&name) {
                assert!(
                    discovery.is_none(),
                    "non-lab tool {name} must not map to a LabAction"
                );
                assert!(
                    !tool_supports_lab_credential(name),
                    "non-lab tool {name} must not be exposed to LabCredential"
                );
                continue;
            }
            assert!(
                discovery.is_some(),
                "catalog tool {name} is missing from tool_discovery_lab_action"
            );

            if tool_supports_lab_credential(name) {
                assert!(
                    descriptor.surfaces.contains(&ToolSurface::Mcp),
                    "LabCredential tool {name} must belong to ToolSurface::Mcp"
                );
                assert!(
                    !matches!(descriptor.external_scope, ExternalToolScope::Session {}),
                    "LabCredential tool {name} must not require a human Session scope"
                );
            }

            if let Some(InputProjection::Action { input_field, cases }) =
                &descriptor.input_projection
            {
                for (action_name, projection) in cases {
                    let input = json!({ input_field: action_name });
                    let required = tool_call_required_lab_action(name, &input)
                        .unwrap_or_else(|| panic!("{name}({action_name}) missing LabAction"));
                    if matches!(
                        projection.mutation_tier,
                        ToolMutationTier::Mutating | ToolMutationTier::Destructive
                    ) {
                        assert!(
                            !required.is_read_only(),
                            "mutating/destructive action {name}({action_name}) mapped to read-only {required:?}"
                        );
                    }
                }
            } else if matches!(
                descriptor.invocation.mutation_tier,
                ToolMutationTier::Mutating | ToolMutationTier::Destructive
            ) {
                let required = discovery.unwrap();
                assert!(
                    !required.is_read_only(),
                    "mutating/destructive tool {name} mapped to read-only {required:?}"
                );
            }
        }
    }

    #[test]
    fn mutating_sub_actions_require_write_lab_actions() {
        assert_eq!(
            tool_call_required_lab_action("athena_note", &json!({"action": "save"})),
            Some(LabAction::ManageNotes)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_run_plan", &json!({"action": "create"})),
            Some(LabAction::CreateRuns)
        );
        assert_eq!(
            tool_call_required_lab_action(
                "athena_run_plan",
                &json!({"action": "prepare_and_start"})
            ),
            Some(LabAction::CreateRuns)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_repo", &json!({"action": "create_branch"})),
            Some(LabAction::ManageWorkspaces)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_repo", &json!({"action": "retire_branch"})),
            Some(LabAction::ManageWorkspaces)
        );
        assert_eq!(
            tool_call_required_lab_action(
                "athena_compute_identity",
                &json!({"action": "rotate_token"})
            ),
            Some(LabAction::ManageCompute)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_session", &json!({"action": "archive"})),
            Some(LabAction::ManageSessions)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_session_repo", &json!({"action": "add"})),
            Some(LabAction::ManageAttachments)
        );
        assert_eq!(
            tool_call_required_lab_action("apply_patch", &json!({})),
            Some(LabAction::EditCode)
        );
        assert_eq!(
            tool_call_required_lab_action("exec_command", &json!({})),
            Some(LabAction::ExecShell)
        );
        assert_eq!(
            tool_call_required_lab_action("write_stdin", &json!({})),
            Some(LabAction::ExecShell)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_python", &json!({})),
            Some(LabAction::ExecShell)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_publish_commit", &json!({})),
            Some(LabAction::PublishCode)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_lab_role", &json!({"action": "list"})),
            Some(LabAction::ViewRoles)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_lab_role", &json!({"action": "create"})),
            Some(LabAction::ManageRoles)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_lab_role", &json!({"action": "update"})),
            Some(LabAction::ManageRoles)
        );
        assert_eq!(
            tool_call_required_lab_action("athena_lab_role", &json!({"action": "delete"})),
            Some(LabAction::ManageRoles)
        );
        // Discovery must use the same implied read grants as invocation.
        assert!(
            lab_mcp_tools_for_actions(&BTreeSet::from([LabAction::ManageRoles]))
                .contains(&"athena_lab_role".to_string())
        );
        assert!(lab_mcp_tools_for_actions(&crate::LabRole::Admin.actions())
            .contains(&"athena_lab_role".to_string()));
        assert!(
            !lab_mcp_tools_for_actions(&crate::LabRole::Editor.actions())
                .contains(&"athena_lab_role".to_string())
        );
        assert!(
            !lab_mcp_tools_for_actions(&crate::LabRole::Viewer.actions())
                .contains(&"athena_lab_role".to_string())
        );
        // Strictly read-only assignable-role discovery is safe on session_agent; role CRUD is MCP-only.
        let assignable = catalog()
            .tools
            .iter()
            .find(|tool| tool.name == "athena_assignable_roles")
            .expect("athena_assignable_roles in catalog");
        assert!(assignable.surfaces.contains(&ToolSurface::SessionAgent));
        assert_eq!(
            assignable.invocation.mutation_tier,
            ToolMutationTier::ReadOnly
        );
        let role_crud = catalog()
            .tools
            .iter()
            .find(|tool| tool.name == "athena_lab_role")
            .expect("athena_lab_role in catalog");
        assert!(!role_crud.surfaces.contains(&ToolSurface::SessionAgent));
    }

    #[test]
    fn human_private_tools_are_excluded_from_lab_credentials() {
        for tool in [
            "athena_context",
            "athena_session",
            "athena_session_repo",
            "athena_agent_get",
            "athena_agent_control",
            "athena_inspector",
            "exec_command",
            "write_stdin",
            "athena_python",
            "apply_patch",
            "athena_attachment_git",
            "athena_place_session_attachment",
            "athena_lab",
            "athena_model",
            "athena_model_connection",
        ] {
            assert!(
                !tool_supports_lab_credential(tool),
                "{tool} must not be available to non-human LabCredential"
            );
        }
    }
}
