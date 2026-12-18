use super::*;
use crate::tool_permission::{authorize_tool_call, PermissionAction, ToolPermissionInputs};
use serde_json::json;

const ID: &str = "11111111-2222-3333-4444-555555555555";
const TOOL: &str = "athena_image_build";

fn start() -> Value {
    json!({
        "action": "start",
        "source_id": format!("attachment:{ID}"),
        "scanner": "python",
        "image_uri": "registry.test/team/image:latest",
    })
}

#[test]
fn image_build_actions_preserve_routing_permissions_and_concurrency() {
    for (input, tier, concurrency, dispatch) in [
        (
            start(),
            ToolMutationTier::Mutating,
            ToolConcurrency::Serial,
            ToolDispatchTarget::DiscoverySource,
        ),
        (
            json!({"action": "get", "image_build_id": ID}),
            ToolMutationTier::ReadOnly,
            ToolConcurrency::ParallelSafe,
            ToolDispatchTarget::None,
        ),
        (
            json!({"action": "cancel", "image_build_id": ID}),
            ToolMutationTier::Mutating,
            ToolConcurrency::Serial,
            ToolDispatchTarget::None,
        ),
    ] {
        for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
            let mut input = input.clone();
            if surface == ToolSurface::Mcp {
                input["session_id"] = json!(ID);
            }
            let meta = validate_and_classify_tool(surface, TOOL, &input).unwrap();
            assert_eq!(meta.mutation_tier, tier);
            assert_eq!(meta.concurrency, concurrency);
            assert_eq!(meta.dispatch_target, dispatch);
            assert_eq!(meta.executor_surface, ToolExecutorSurface::SessionServer);
            for approval_mode in ["ask", "edits", "skip"] {
                let decision = authorize_tool_call(&ToolPermissionInputs {
                    tool_name: TOOL,
                    approval_mode,
                    routing_error: None,
                    daemon_target: crate::tool_permission::DaemonToolTarget::Missing,
                    invocation_meta: Some(&meta),
                });
                assert_eq!(
                    decision.action,
                    if approval_mode == "ask" && tier == ToolMutationTier::Mutating {
                        PermissionAction::NeedsConfirmation
                    } else {
                        PermissionAction::Allow
                    },
                    "{approval_mode}: {input}",
                );
            }
        }
    }
    for action in ["get", "cancel"] {
        let meta = validate_and_classify_tool(
            ToolSurface::Mcp,
            TOOL,
            &json!({"action": action, "image_build_id": ID, "lab_id": ID}),
        )
        .unwrap();
        assert_eq!(meta.dispatch_target, ToolDispatchTarget::None);
    }
}

#[test]
fn image_build_actions_reject_missing_mixed_and_unknown_arguments() {
    let mut missing_action = start();
    missing_action.as_object_mut().unwrap().remove("action");
    let mut mixed_start = start();
    mixed_start["image_build_id"] = json!(ID);
    let mut invalid = vec![
        missing_action,
        mixed_start,
        json!({"action": "start", "image_build_id": ID}),
        json!({"action": "get"}),
        json!({"action": "cancel"}),
        json!({"action": "delete", "image_build_id": ID}),
        json!({"action": "cancel", "image_build_id": "invalid"}),
    ];
    for action in ["get", "cancel"] {
        for (field, value) in [
            ("source_id", json!(format!("attachment:{ID}"))),
            ("scanner", json!("python")),
            ("repo_url", json!("github.com/example/repo")),
            ("branch_name", json!("main")),
            ("commit_sha", json!("a".repeat(40))),
            ("block_key", json!("blocks.py:train")),
            ("image_uri", json!("registry.test/team/image:latest")),
            ("timeout_seconds", json!(900)),
            ("unexpected", json!(true)),
        ] {
            let mut input = json!({"action": action, "image_build_id": ID});
            input[field] = value;
            invalid.push(input);
        }
    }
    for input in invalid {
        for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
            let mut input = input.clone();
            if surface == ToolSurface::Mcp {
                input["session_id"] = json!(ID);
            }
            assert!(
                validate_and_classify_tool(surface, TOOL, &input).is_err(),
                "{input}"
            );
        }
    }
}

#[test]
fn retired_image_tools_and_private_operations_are_not_public_capabilities() {
    for name in [
        "athena_build_image",
        "athena_get_image_build",
        "athena_cancel_image_build",
        "image_build.start",
        "image_build.get",
        "image_build.cancel",
    ] {
        for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
            assert!(matches!(
                validate_and_classify_tool(surface, name, &json!({})),
                Err(SessionToolInputError::UnknownTool(_)),
            ));
        }
    }
}
