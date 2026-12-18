//! Canonical session-tool permission policy. Rust owns the decision and the typed
//! invocation classification; routing supplies the remaining inputs. The result is
//! the `permission_decision` stored on a `session_turn_call` and read by the
//! turn frontier.
//!
//! Decision order (highest precedence first):
//!   routing_error        -> deny
//!   daemon tool without a selected attachment -> deny
//!   internal tool_search/athena_skill/request_user_input/current_time/sleep -> allow
//!   ask   -> allow reads with a ready target; confirm preparation, mutations, and destructive calls
//!   edits -> allow reads and mutations; confirm destructive calls
//!   skip  -> allow every trusted call, including destructive calls

use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::session_tool_catalog::{ToolInvocationMeta, ToolMutationTier};

/// Approval policy used by ordinary Agent creation and lazy gate wakes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentApprovalMode {
    Ask,
    #[default]
    Edits,
    Skip,
}

impl AgentApprovalMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::Edits => "edits",
            Self::Skip => "skip",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid agent approval mode")]
pub struct InvalidAgentApprovalMode;

impl FromStr for AgentApprovalMode {
    type Err = InvalidAgentApprovalMode;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "ask" => Ok(Self::Ask),
            "edits" => Ok(Self::Edits),
            "skip" => Ok(Self::Skip),
            _ => Err(InvalidAgentApprovalMode),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionAction {
    Allow,
    Deny,
    NeedsConfirmation,
}

impl PermissionAction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::NeedsConfirmation => "needs_confirmation",
        }
    }
}

/// The one stored permission decision. Missing or unknown actions cannot decode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionDecision {
    pub action: PermissionAction,
    pub mode: String,
    pub reason: Option<String>,
    pub chain: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DaemonToolTarget {
    Missing,
    RequiresPreparation,
    Ready,
}

/// Inputs to the permission decision. `invocation_meta` is the trusted Rust
/// classification for the concrete tool name and input.
pub struct ToolPermissionInputs<'a> {
    /// Exact provider-visible tool name from the trusted catalog.
    pub tool_name: &'a str,
    /// Agent approval mode. Unknown values fail closed.
    pub approval_mode: &'a str,
    /// A routing error captured while resolving the tool call, if any.
    pub routing_error: Option<&'a str>,
    pub daemon_target: DaemonToolTarget,
    pub invocation_meta: Option<&'a ToolInvocationMeta>,
}

/// Compute the `permission_decision` value stored on a turn call.
/// `{action, mode, reason, chain}` with
/// `action ∈ {"allow","deny","needs_confirmation"}`.
pub fn authorize_tool_call(inputs: &ToolPermissionInputs) -> PermissionDecision {
    let mode = inputs.approval_mode.trim();
    let parsed_mode = mode.parse::<AgentApprovalMode>().ok();
    let meta = inputs.invocation_meta;
    let requires_daemon = meta.is_some_and(ToolInvocationMeta::requires_daemon);
    let mutation_tier = meta.map(|meta| meta.mutation_tier);
    let routing_error = inputs
        .routing_error
        .map(str::trim)
        .filter(|error| !error.is_empty());

    let mut chain = vec![format!("mode:{mode}")];
    let action;
    let mut reason: Option<String> = None;
    if parsed_mode.is_none() {
        action = PermissionAction::Deny;
        reason = Some("Unknown session approval mode.".to_string());
        chain.push("deny:invalid_mode".to_string());
    } else if let Some(error) = routing_error {
        action = PermissionAction::Deny;
        reason = Some(error.to_string());
        chain.push("deny:routing_error".to_string());
    } else if meta.is_none() {
        action = PermissionAction::Deny;
        reason = Some(
            "This tool invocation is not part of the trusted session-tool catalog.".to_string(),
        );
        chain.push("deny:invalid_tool_classification".to_string());
    } else if requires_daemon && inputs.daemon_target == DaemonToolTarget::Missing {
        action = PermissionAction::Deny;
        reason = Some("This tool requires an admitted session attachment.".to_string());
        chain.push("deny:missing_daemon".to_string());
    } else if matches!(
        inputs.tool_name,
        "tool_search" | "athena_skill" | "request_user_input" | "current_time" | "sleep"
    ) {
        action = PermissionAction::Allow;
        chain.push("allow:internal".to_string());
    } else {
        action = match parsed_mode.expect("invalid modes were denied above") {
            AgentApprovalMode::Skip => PermissionAction::Allow,
            AgentApprovalMode::Ask
                if mutation_tier == Some(ToolMutationTier::ReadOnly)
                    && inputs.daemon_target != DaemonToolTarget::RequiresPreparation =>
            {
                PermissionAction::Allow
            }
            AgentApprovalMode::Edits if mutation_tier != Some(ToolMutationTier::Destructive) => {
                PermissionAction::Allow
            }
            AgentApprovalMode::Ask | AgentApprovalMode::Edits => {
                PermissionAction::NeedsConfirmation
            }
        };
        if action == PermissionAction::NeedsConfirmation {
            reason = Some(
                if inputs.daemon_target == DaemonToolTarget::RequiresPreparation {
                    "Approval will prepare this checkout for a new model step.".to_string()
                } else {
                    "This tool is waiting for approval before it can run.".to_string()
                },
            );
        }
        chain.push(format!("baseline:{}", action.as_str()));
    }

    PermissionDecision {
        action,
        mode: mode.to_owned(),
        reason,
        chain,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::validate_and_classify_session_tool;
    use serde_json::json;

    #[test]
    fn stored_decisions_require_a_closed_action_and_typed_fields() {
        for invalid in [
            json!({}),
            json!({"mode": "skip", "reason": null, "chain": []}),
            json!({"action": null, "mode": "skip", "chain": []}),
            json!({"action": "unknown", "mode": "skip", "chain": []}),
            json!({"action": "allow", "mode": "skip", "chain": "invalid"}),
            json!({"action": "allow", "mode": "skip", "chain": [], "reason": 1}),
        ] {
            assert!(
                serde_json::from_value::<PermissionDecision>(invalid.clone()).is_err(),
                "{invalid}"
            );
        }
        for action in [
            PermissionAction::Allow,
            PermissionAction::Deny,
            PermissionAction::NeedsConfirmation,
        ] {
            let decision = PermissionDecision {
                action,
                mode: "ask".into(),
                reason: None,
                chain: vec!["policy".into()],
            };
            let encoded = serde_json::to_value(&decision).unwrap();
            assert_eq!(encoded["action"], action.as_str());
            assert_eq!(
                serde_json::from_value::<PermissionDecision>(encoded).unwrap(),
                decision
            );
        }
    }

    fn decide(
        tool_name: &str,
        approval_mode: &str,
        routing_error: Option<&str>,
        daemon_target_available: bool,
        meta: ToolInvocationMeta,
    ) -> PermissionDecision {
        authorize_tool_call(&ToolPermissionInputs {
            tool_name,
            approval_mode,
            routing_error,
            daemon_target: if daemon_target_available {
                DaemonToolTarget::Ready
            } else {
                DaemonToolTarget::Missing
            },
            invocation_meta: Some(&meta),
        })
    }

    #[test]
    fn skip_mode_allows_a_destructive_tool() {
        let meta =
            validate_and_classify_session_tool("exec_command", &json!({"cmd": "rm -rf build"}))
                .expect("catalog tool");
        let decision = decide("exec_command", "skip", None, true, meta);
        assert_eq!(decision.action, PermissionAction::Allow);
        assert_eq!(decision.mode, "skip");
        assert_eq!(decision.chain[1], "baseline:allow");
    }

    #[test]
    fn ask_mode_allows_read_only_calls() {
        for (tool_name, input) in [
            (
                "athena_run_get",
                json!({"action": "list", "scope": "session"}),
            ),
            ("athena_note", json!({"action": "list"})),
            (
                "write_stdin",
                json!({
                    "process_session_id": "11111111-2222-3333-4444-555555555555",
                    "action": "poll",
                }),
            ),
            ("exec_command", json!({"cmd": "git status --short"})),
            ("exec_command", json!({"cmd": "cat README.md"})),
            ("exec_command", json!({"cmd": "rg --files"})),
            ("exec_command", json!({"cmd": "ls | head"})),
            ("exec_command", json!({"cmd": "pwd && ls -la"})),
        ] {
            let meta = validate_and_classify_session_tool(tool_name, &input).expect("catalog tool");
            let decision = decide(tool_name, "ask", None, true, meta);
            assert_eq!(
                decision.action,
                PermissionAction::Allow,
                "{tool_name}: {input}"
            );
            assert_eq!(decision.chain[1], "baseline:allow", "{tool_name}: {input}");
            assert_eq!(decision.reason, None, "{tool_name}: {input}");
        }
    }

    #[test]
    fn ask_mode_confirms_mutating_destructive_and_unclassified_commands() {
        for (tool_name, input) in [
            (
                "athena_run_control",
                json!({"action": "pause", "run_number": 1}),
            ),
            (
                "athena_run_control",
                json!({"action": "kill", "run_number": 1}),
            ),
            (
                "apply_patch",
                json!({"patch": "*** Begin Patch\n*** Add File: new.txt\n+hello\n*** End Patch"}),
            ),
            (
                "write_stdin",
                json!({
                    "process_session_id": "11111111-2222-3333-4444-555555555555",
                    "action": "write",
                    "chars": "y\n",
                }),
            ),
            (
                "write_stdin",
                json!({
                    "process_session_id": "11111111-2222-3333-4444-555555555555",
                    "action": "terminate",
                }),
            ),
            ("exec_command", json!({"cmd": "touch new.txt"})),
            ("exec_command", json!({"cmd": "./custom-command"})),
            ("exec_command", json!({"cmd": "cat README.md > copy.md"})),
            (
                "exec_command",
                json!({"cmd": "git diff --output=changes.patch"}),
            ),
            ("exec_command", json!({"cmd": "ls && rm -rf build"})),
            ("exec_command", json!({"cmd": "find . -delete"})),
        ] {
            let meta = validate_and_classify_session_tool(tool_name, &input).expect("catalog tool");
            let decision = decide(tool_name, "ask", None, true, meta);
            assert_eq!(
                decision.action,
                PermissionAction::NeedsConfirmation,
                "{tool_name}: {input}"
            );
            assert_eq!(
                decision.chain[1], "baseline:needs_confirmation",
                "{tool_name}: {input}"
            );
        }
    }

    #[test]
    fn routing_error_denies_with_highest_precedence() {
        // Even in skip mode, a routing error denies.
        let meta =
            validate_and_classify_session_tool("exec_command", &json!({"cmd": "git status"}))
                .expect("catalog tool");
        let decision = decide("exec_command", "skip", Some("no route"), true, meta);
        assert_eq!(decision.action, PermissionAction::Deny);
        assert_eq!(decision.reason.as_deref(), Some("no route"));
        assert_eq!(decision.chain[1], "deny:routing_error");
    }

    #[test]
    fn absent_trusted_classification_fails_closed() {
        let decision = authorize_tool_call(&ToolPermissionInputs {
            tool_name: "unknown",
            approval_mode: "skip",
            routing_error: None,
            daemon_target: DaemonToolTarget::Ready,
            invocation_meta: None,
        });
        assert_eq!(decision.action, PermissionAction::Deny);
        assert_eq!(decision.chain[1], "deny:invalid_tool_classification");
    }

    #[test]
    fn missing_daemon_denies_a_daemon_tool() {
        let meta =
            validate_and_classify_session_tool("exec_command", &json!({"cmd": "git status"}))
                .expect("catalog tool");
        let decision = decide("exec_command", "skip", None, false, meta.clone());
        assert_eq!(decision.action, PermissionAction::Deny);
        assert_eq!(decision.chain[1], "deny:missing_daemon");
        // With the daemon present it is allowed again.
        let allowed = decide("exec_command", "skip", None, true, meta);
        assert_eq!(allowed.action, PermissionAction::Allow);
    }

    #[test]
    fn edits_mode_confirms_destructive_calls() {
        let meta =
            validate_and_classify_session_tool("exec_command", &json!({"cmd": "rm -rf build"}))
                .expect("catalog tool");
        let decision = decide("exec_command", "edits", None, true, meta);
        assert_eq!(decision.action, PermissionAction::NeedsConfirmation);
        assert_eq!(decision.chain[1], "baseline:needs_confirmation");
    }

    #[test]
    fn edits_mode_allows_simple_repo_reads_and_redirects() {
        for command in ["ls -la", "ls | head", "pwd && ls", "ls 2>/dev/null"] {
            let meta = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
                .expect("catalog tool");
            let decision = decide("exec_command", "edits", None, true, meta);
            assert_eq!(decision.action, PermissionAction::Allow, "{command}");
            assert_eq!(decision.chain[1], "baseline:allow", "{command}");
        }
    }

    #[test]
    fn edits_mode_allows_process_session_cleanup() {
        let meta = validate_and_classify_session_tool(
            "write_stdin",
            &json!({
                "process_session_id": "11111111-2222-3333-4444-555555555555",
                "action": "terminate",
                "reason": "cleanup",
            }),
        )
        .expect("catalog tool");
        let decision = decide("write_stdin", "edits", None, true, meta);
        assert_eq!(decision.action, PermissionAction::Allow);
        assert_eq!(decision.chain[1], "baseline:allow");
    }

    #[test]
    fn internal_tools_never_prompt() {
        for (tool_name, input) in [
            ("tool_search", json!({"query": "inspect a run"})),
            ("athena_skill", json!({"action": "list"})),
            (
                "request_user_input",
                json!({"questions": [{
                    "question": "Continue?",
                    "multi_select": false,
                    "allow_other": false,
                    "secret": false,
                }]}),
            ),
            ("current_time", json!({})),
            ("sleep", json!({"duration_ms": 1})),
        ] {
            let meta = validate_and_classify_session_tool(tool_name, &input).expect("catalog tool");
            let decision = decide(tool_name, "ask", None, true, meta);
            assert_eq!(decision.action, PermissionAction::Allow, "{tool_name}");
            assert_eq!(decision.chain[1], "allow:internal", "{tool_name}");
        }
    }

    #[test]
    fn invalid_modes_fail_closed() {
        let meta =
            validate_and_classify_session_tool("exec_command", &json!({"cmd": "git status"}))
                .expect("catalog tool");
        let decision = decide("exec_command", "default", None, true, meta);
        assert_eq!(decision.action, PermissionAction::Deny);
        assert_eq!(decision.chain[1], "deny:invalid_mode");
    }
}
