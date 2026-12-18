//! Plan a durable turn call from a model-emitted tool use. Produces the owned
//! routing, invocation, and permission fields the driver
//! writes via `session_turns::create_turn_with_calls` (NewTurnCall) and that the
//! frontier later reads (state/invocation_meta/routing_facts/permission_decision).
//!
//! Daemon routing (which host compute endpoint serves a daemon-dispatched tool)
//! is resolved by the driver and passed in as `compute_endpoint_id`; this stays
//! pure.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::session_tool_catalog::{SessionToolInputError, ToolInvocationMeta};
use crate::tool_permission::{authorize_tool_call, PermissionDecision, ToolPermissionInputs};

/// The owned, planned call — the driver borrows these into a NewTurnCall.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedCall {
    pub tool_index: i32,
    pub tool_use_id: Option<String>,
    pub tool_name: String,
    pub tool_input: Value,
    pub routing_facts: Value,
    pub invocation_meta: Value,
    pub permission_decision: PermissionDecision,
}

/// The trusted actor that compiled one provider turn. Provider output never
/// supplies these values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ToolActorRoute {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub user_id: Uuid,
}

/// One attachment surface selected in the same durable snapshot as the model
/// context. Optional physical fields represent a valid hostless selection.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionAttachmentRoute {
    pub attachment_id: Uuid,
    pub workspace_id: Uuid,
    pub selection_version: i32,
    pub authoring_context_id: Uuid,
    pub repo_id: String,
    pub branch_name: String,
    pub published_head_sha: Option<String>,
    pub materialization_binding_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub connection_generation: Option<i64>,
    pub target_kind: Option<String>,
    pub worktree_path: Option<String>,
}

impl SessionAttachmentRoute {
    fn validate_geometry(&self) -> Result<(), String> {
        let physical_fields = [
            self.materialization_binding_id.is_some(),
            self.compute_endpoint_id.is_some(),
            self.connection_generation.is_some(),
            self.target_kind.is_some(),
            self.worktree_path.is_some(),
        ];
        if physical_fields.iter().all(|present| !present) {
            return Ok(());
        }
        if !physical_fields.iter().all(|present| *present) {
            return Err(format!(
                "attachment {} has incomplete durable materialization geometry",
                self.attachment_id
            ));
        }
        if !self
            .connection_generation
            .is_some_and(|generation| generation > 0)
        {
            return Err(format!(
                "attachment {} has an invalid durable connection generation",
                self.attachment_id
            ));
        }
        if !self
            .target_kind
            .as_deref()
            .is_some_and(|kind| !kind.trim().is_empty())
            || !self
                .worktree_path
                .as_deref()
                .is_some_and(|path| !path.trim().is_empty())
        {
            return Err(format!(
                "attachment {} has empty durable materialization geometry",
                self.attachment_id
            ));
        }
        Ok(())
    }
}

/// Resolve an operation against an already admitted ordered attachment
/// snapshot. Managed calls supply their model-step snapshot; direct calls
/// supply a fresh authenticated snapshot. Neither path guesses a branch.
pub fn resolve_tool_attachment_route(
    meta: &ToolInvocationMeta,
    input: &Value,
    attachments: &[SessionAttachmentRoute],
) -> Result<Option<SessionAttachmentRoute>, String> {
    use crate::{ToolDispatchTarget, ToolExecutorSurface};
    if meta.dispatch_target == ToolDispatchTarget::None {
        return if meta.executor_surface == ToolExecutorSurface::Daemon {
            Err("Daemon tool has an unsupported or incomplete dispatch target.".to_owned())
        } else {
            Ok(None)
        };
    }
    let source_id = input
        .pointer(
            if meta.dispatch_target == ToolDispatchTarget::WorkflowSource {
                "/workflow/source_id"
            } else {
                "/source_id"
            },
        )
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if matches!(
        meta.dispatch_target,
        ToolDispatchTarget::DiscoverySource | ToolDispatchTarget::WorkflowSource
    ) && source_id.is_none()
    {
        return Ok(None);
    }
    let attachment_id = if let Some(source_id) = source_id {
        source_id
            .strip_prefix("attachment:")
            .and_then(|id| Uuid::parse_str(id).ok())
            .ok_or_else(|| "source_id must be attachment:<attachment_id>.".to_owned())?
    } else if let Some(explicit) = input
        .get("attachment_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
    {
        Uuid::parse_str(explicit)
            .map_err(|_| "attachment_id must be a valid session attachment id.".to_owned())?
    } else {
        match attachments {
            [] => return Err("This session has no attachments.".to_owned()),
            [attachment] => attachment.attachment_id,
            _ => {
                return Err(
                    "attachment_id is required because this session has multiple attachments."
                        .to_owned(),
                )
            }
        }
    };
    attachments
        .iter()
        .find(|route| route.attachment_id == attachment_id)
        .cloned()
        .map(Some)
        .ok_or_else(|| format!("Session attachment not found for attachment_id '{attachment_id}'."))
}

/// Durable, Rust-authored routing facts for a model-emitted call.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ToolRoutingFacts {
    pub actor: ToolActorRoute,
    pub target_attachment_id: Option<Uuid>,
    pub attachment_snapshot: Vec<SessionAttachmentRoute>,
    pub routing_error: Option<String>,
    pub input_error: Option<String>,
    pub model_tool_format: String,
}

impl ToolRoutingFacts {
    pub fn into_value(self) -> Value {
        serde_json::to_value(self).expect("typed tool routing facts must serialize")
    }

    pub fn from_value(value: &Value) -> Result<Self, String> {
        let facts: Self = serde_json::from_value(value.clone())
            .map_err(|error| format!("invalid durable tool routing facts: {error}"))?;
        let mut attachment_ids = std::collections::BTreeSet::new();
        for route in &facts.attachment_snapshot {
            route.validate_geometry()?;
            if !attachment_ids.insert(route.attachment_id) {
                return Err(format!(
                    "durable attachment routing facts contain duplicate attachment {}",
                    route.attachment_id
                ));
            }
        }
        facts.attachment_route()?;
        Ok(facts)
    }

    pub fn attachment_route(&self) -> Result<Option<SessionAttachmentRoute>, String> {
        let Some(attachment_id) = self.target_attachment_id else {
            return Ok(None);
        };
        let matches = self
            .attachment_snapshot
            .iter()
            .filter(|route| route.attachment_id == attachment_id)
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [route] => Ok(Some((*route).clone())),
            [] => Err(
                "durable attachment routing facts omitted the target attachment snapshot"
                    .to_string(),
            ),
            _ => Err(
                "durable attachment routing facts contain an ambiguous target attachment"
                    .to_string(),
            ),
        }
    }

    pub fn compute_endpoint_id(&self) -> Result<Option<Uuid>, String> {
        Ok(self
            .attachment_route()?
            .and_then(|route| route.compute_endpoint_id))
    }
}

/// Inputs extracted from a model tool-use block plus the session/routing context.
pub struct CallPlanInputs<'a> {
    pub tool_index: i32,
    pub tool_use_id: Option<&'a str>,
    pub tool_name: &'a str,
    pub tool_input: Value,
    /// The trusted Rust classification for this concrete invocation.
    pub invocation_meta: Result<ToolInvocationMeta, SessionToolInputError>,
    pub model_tool_format: &'a str,
    /// Present when the provider emitted a malformed tool call (deny + error).
    pub input_error: Option<String>,
    /// Present when attachment/host resolution failed after valid model input.
    pub routing_error: Option<String>,
    pub approval_mode: &'a str,
    pub actor: ToolActorRoute,
    /// Concrete attachment snapshot selected for this call, if any.
    pub attachment: Option<SessionAttachmentRoute>,
    /// Complete ordered attachment snapshot compiled with the provider turn.
    pub attachment_snapshot: &'a [SessionAttachmentRoute],
}

pub fn plan_turn_call(inputs: CallPlanInputs) -> PlannedCall {
    let provider_input_error = inputs.input_error.clone();
    let (meta, classification_error) =
        match (provider_input_error.is_some(), inputs.invocation_meta) {
            (true, _) => (None, None),
            (false, Ok(meta)) => (Some(meta), None),
            (false, Err(error)) => (None, Some(error.input_error_message())),
        };
    let requires_daemon = meta
        .as_ref()
        .is_some_and(ToolInvocationMeta::requires_daemon);
    let input_error = provider_input_error.or(classification_error);
    let routing_error = input_error.clone().or(inputs.routing_error).or_else(|| {
        if !requires_daemon {
            return None;
        }
        match &inputs.attachment {
            Some(route) => route.validate_geometry().err(),
            None => Some("This tool requires a selected session attachment.".to_owned()),
        }
    });
    let routing_facts = ToolRoutingFacts {
        actor: inputs.actor,
        target_attachment_id: inputs
            .attachment
            .as_ref()
            .map(|attachment| attachment.attachment_id),
        attachment_snapshot: inputs.attachment_snapshot.to_vec(),
        routing_error: routing_error.clone(),
        input_error: input_error.clone(),
        model_tool_format: inputs.model_tool_format.to_string(),
    }
    .into_value();

    let permission_decision = authorize_tool_call(&ToolPermissionInputs {
        tool_name: inputs.tool_name,
        approval_mode: inputs.approval_mode,
        routing_error: routing_error.as_deref(),
        daemon_target: match (&inputs.attachment, requires_daemon) {
            (None, true) => crate::tool_permission::DaemonToolTarget::Missing,
            (Some(route), true) if route.materialization_binding_id.is_none() => {
                crate::tool_permission::DaemonToolTarget::RequiresPreparation
            }
            _ => crate::tool_permission::DaemonToolTarget::Ready,
        },
        invocation_meta: meta.as_ref(),
    });
    let invocation_meta = meta
        .map(ToolInvocationMeta::into_value)
        .unwrap_or_else(|| json!({}));

    PlannedCall {
        tool_index: inputs.tool_index,
        tool_use_id: inputs.tool_use_id.map(str::to_string),
        tool_name: inputs.tool_name.to_string(),
        tool_input: inputs.tool_input,
        routing_facts,
        invocation_meta,
        permission_decision,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_permission::PermissionAction;
    use crate::turn_frontier::{build_next_frontier, Frontier, FrontierCall};
    use crate::validate_and_classify_session_tool;
    use serde_json::json;

    fn actor() -> ToolActorRoute {
        ToolActorRoute {
            session_id: Uuid::new_v4(),
            transcript_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
        }
    }

    fn attachment(compute_endpoint_id: Option<Uuid>) -> SessionAttachmentRoute {
        SessionAttachmentRoute {
            attachment_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            selection_version: 3,
            authoring_context_id: Uuid::new_v4(),
            repo_id: "github.com/athena/repo".to_string(),
            branch_name: "main".to_string(),
            published_head_sha: Some("a".repeat(40)),
            materialization_binding_id: compute_endpoint_id.map(|_| Uuid::new_v4()),
            compute_endpoint_id,
            connection_generation: compute_endpoint_id.map(|_| 7),
            target_kind: compute_endpoint_id.map(|_| "managed_worktree".to_string()),
            worktree_path: compute_endpoint_id.map(|_| "/tmp/worktree".to_string()),
        }
    }

    #[test]
    fn session_read_tool_is_allowed_and_routed_to_session() {
        let tool_input = json!({"action": "list"});
        let planned = plan_turn_call(CallPlanInputs {
            tool_index: 0,
            tool_use_id: Some("tu_1"),
            tool_name: "athena_skill",
            invocation_meta: validate_and_classify_session_tool("athena_skill", &tool_input),
            tool_input,
            model_tool_format: "function",
            input_error: None,
            routing_error: None,
            approval_mode: "skip",
            actor: actor(),
            attachment: None,
            attachment_snapshot: &[],
        });
        assert!(planned.routing_facts["target_attachment_id"].is_null());
        assert_eq!(
            planned.invocation_meta["executor_surface"],
            "session_server"
        );
        assert_eq!(planned.permission_decision.action, PermissionAction::Allow);
        assert_eq!(planned.tool_use_id.as_deref(), Some("tu_1"));
    }

    #[test]
    fn hostless_daemon_tool_asks_before_preparing_the_sampled_selection() {
        let attachment = attachment(None);
        let tool_input = json!({"attachment_id": attachment.attachment_id, "cmd": "ls"});
        let planned = plan_turn_call(CallPlanInputs {
            tool_index: 1,
            tool_use_id: Some("tu_2"),
            tool_name: "exec_command",
            invocation_meta: validate_and_classify_session_tool("exec_command", &tool_input),
            tool_input,
            model_tool_format: "function",
            input_error: None,
            routing_error: None,
            approval_mode: "ask",
            actor: actor(),
            attachment: Some(attachment.clone()),
            attachment_snapshot: std::slice::from_ref(&attachment),
        });
        assert!(planned.routing_facts["routing_error"].is_null());
        assert_eq!(
            planned.permission_decision.action,
            PermissionAction::NeedsConfirmation
        );
    }

    #[test]
    fn daemon_tool_with_a_resolved_compute_endpoint_is_allowed() {
        let compute_endpoint_id = Uuid::new_v4();
        let attachment = attachment(Some(compute_endpoint_id));
        let tool_input =
            json!({"attachment_id": attachment.attachment_id.to_string(), "cmd": "ls"});
        let planned = plan_turn_call(CallPlanInputs {
            tool_index: 0,
            tool_use_id: Some("tu_3"),
            tool_name: "exec_command",
            invocation_meta: validate_and_classify_session_tool("exec_command", &tool_input),
            tool_input,
            model_tool_format: "function",
            input_error: None,
            routing_error: None,
            approval_mode: "skip",
            actor: actor(),
            attachment: Some(attachment.clone()),
            attachment_snapshot: std::slice::from_ref(&attachment),
        });
        let facts =
            ToolRoutingFacts::from_value(&planned.routing_facts).expect("typed routing facts");
        assert_eq!(
            facts.compute_endpoint_id().expect("matching target"),
            Some(compute_endpoint_id)
        );
        assert!(planned.routing_facts["routing_error"].is_null());
        assert_eq!(planned.permission_decision.action, PermissionAction::Allow);
    }

    #[test]
    fn target_route_is_verified_against_the_complete_ordered_snapshot() {
        let first = attachment(Some(Uuid::new_v4()));
        let second = attachment(Some(Uuid::new_v4()));
        let tool_input = json!({
            "attachment_id": second.attachment_id.to_string(),
            "cmd": "sed -n '1,20p' src/lib.rs",
        });
        let planned = plan_turn_call(CallPlanInputs {
            tool_index: 0,
            tool_use_id: Some("tu_snapshot"),
            tool_name: "exec_command",
            invocation_meta: validate_and_classify_session_tool("exec_command", &tool_input),
            tool_input,
            model_tool_format: "function",
            input_error: None,
            routing_error: None,
            approval_mode: "skip",
            actor: actor(),
            attachment: Some(second.clone()),
            attachment_snapshot: &[first.clone(), second.clone()],
        });
        let mut facts =
            ToolRoutingFacts::from_value(&planned.routing_facts).expect("typed routing facts");
        assert_eq!(facts.attachment_snapshot, vec![first, second.clone()]);
        assert_eq!(
            facts.attachment_route().expect("matching target"),
            Some(second)
        );

        facts.target_attachment_id = Some(Uuid::new_v4());
        assert!(facts.attachment_route().is_err());
    }

    #[test]
    fn durable_routes_reject_partial_physical_geometry() {
        let mut route = attachment(Some(Uuid::new_v4()));
        route.connection_generation = None;
        let facts = ToolRoutingFacts {
            actor: actor(),
            target_attachment_id: Some(route.attachment_id),
            attachment_snapshot: vec![route],
            routing_error: None,
            input_error: None,
            model_tool_format: "function".to_string(),
        };
        assert!(ToolRoutingFacts::from_value(&facts.into_value()).is_err());
    }

    #[test]
    fn malformed_input_is_a_routing_error_and_denied() {
        let tool_input = json!({});
        let planned = plan_turn_call(CallPlanInputs {
            tool_index: 0,
            tool_use_id: Some("tu_4"),
            tool_name: "apply_patch",
            invocation_meta: validate_and_classify_session_tool("apply_patch", &tool_input),
            tool_input,
            model_tool_format: "function",
            input_error: Some("path is required".to_string()),
            routing_error: None,
            approval_mode: "skip",
            actor: actor(),
            attachment: None,
            attachment_snapshot: &[],
        });
        assert_eq!(planned.permission_decision.action, PermissionAction::Deny);
        assert_eq!(planned.routing_facts["routing_error"], "path is required");
        assert_eq!(planned.invocation_meta, json!({}));
    }

    #[test]
    fn attachment_git_ownership_is_denied_before_any_permission_mode_can_dispatch() {
        let attachment = attachment(Some(Uuid::new_v4()));
        for approval_mode in ["ask", "edits", "skip"] {
            let tool_input = json!({
                "attachment_id": attachment.attachment_id.to_string(),
                "cmd": "git -C . commit -m checkpoint",
            });
            let planned = plan_turn_call(CallPlanInputs {
                tool_index: 0,
                tool_use_id: Some("tu_owned_git"),
                tool_name: "exec_command",
                invocation_meta: validate_and_classify_session_tool("exec_command", &tool_input),
                tool_input,
                model_tool_format: "function",
                input_error: None,
                routing_error: None,
                approval_mode,
                actor: actor(),
                attachment: Some(attachment.clone()),
                attachment_snapshot: std::slice::from_ref(&attachment),
            });

            let expected = "`git commit` is owned by `athena_attachment_git`; use `athena_attachment_git(action=\"commit\")`.";
            assert_eq!(planned.routing_facts["input_error"], expected);
            assert_eq!(planned.permission_decision.action, PermissionAction::Deny);
            assert_eq!(planned.invocation_meta, json!({}));
            assert_eq!(
                build_next_frontier(&[FrontierCall {
                    state: "planned".to_string(),
                    permission_decision: planned.permission_decision.clone(),
                    invocation_meta: planned.invocation_meta,
                    routing_facts: planned.routing_facts,
                }]),
                Frontier::Done
            );
        }
    }

    #[test]
    fn provider_parse_errors_do_not_persist_a_classification_of_sanitized_input() {
        let tool_input = json!({});
        let planned = plan_turn_call(CallPlanInputs {
            tool_index: 0,
            tool_use_id: Some("tu_parse_error"),
            tool_name: "athena_skill",
            invocation_meta: validate_and_classify_session_tool("athena_skill", &tool_input),
            tool_input,
            model_tool_format: "function",
            input_error: Some("tool input must be an object".to_string()),
            routing_error: None,
            approval_mode: "skip",
            actor: actor(),
            attachment: None,
            attachment_snapshot: &[],
        });

        assert_eq!(planned.invocation_meta, json!({}));
        assert!(planned.routing_facts.get("dispatch_kind").is_none());
        assert_eq!(planned.permission_decision.action, PermissionAction::Deny);
    }

    #[test]
    fn unknown_tool_is_persisted_as_an_unclassified_denied_call() {
        let tool_input = json!({});
        let planned = plan_turn_call(CallPlanInputs {
            tool_index: 0,
            tool_use_id: Some("tu_unknown"),
            tool_name: "unknown",
            invocation_meta: validate_and_classify_session_tool("unknown", &tool_input),
            tool_input,
            model_tool_format: "function",
            input_error: None,
            routing_error: None,
            approval_mode: "skip",
            actor: actor(),
            attachment: None,
            attachment_snapshot: &[],
        });

        assert_eq!(planned.invocation_meta, json!({}));
        assert!(planned.routing_facts.get("dispatch_kind").is_none());
        assert_eq!(
            planned.routing_facts["input_error"],
            "Unknown session tool: unknown"
        );
        assert_eq!(planned.permission_decision.action, PermissionAction::Deny);
        assert_eq!(planned.permission_decision.chain[1], "deny:routing_error");
    }
}
