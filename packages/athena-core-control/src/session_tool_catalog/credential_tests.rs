use super::*;
use crate::tool_permission::{authorize_tool_call, PermissionAction, ToolPermissionInputs};

#[test]
fn credential_crud_has_one_contract_on_both_surfaces_and_uses_normal_approvals() {
    for (input, tier) in [
        (json!({"action":"list"}), ToolMutationTier::ReadOnly),
        (
            json!({"action":"get", "credential_id":RUN_ID}),
            ToolMutationTier::ReadOnly,
        ),
        (
            json!({"action":"create", "credential_type":"secret", "name":"API_KEY", "value":"supplied-value"}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"create", "credential_type":"provider", "name":"storage", "provider_type":"gcs", "value":"supplied-value"}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"create", "credential_type":"provider", "name":"storage", "provider_type":"s3", "value":"supplied-value", "config":{"region":"us-east-1"}}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"create", "credential_type":"provider", "name":"storage", "provider_type":"shared_fs", "config":{"allowed_prefixes":["/data"]}}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"update", "credential_id":RUN_ID, "description":null}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"update", "credential_id":RUN_ID, "name":"renamed", "value":"replacement", "is_active":false, "config":{}}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"delete", "credential_id":RUN_ID}),
            ToolMutationTier::Destructive,
        ),
    ] {
        let meta = validate_and_classify_session_tool("athena_credential", &input).unwrap();
        assert_eq!(meta.mutation_tier, tier);
        assert_eq!(
            meta.concurrency,
            if tier == ToolMutationTier::ReadOnly {
                ToolConcurrency::ParallelSafe
            } else {
                ToolConcurrency::Serial
            }
        );
        for scope in ["lab_id", "session_id"] {
            let mut external = input.clone();
            external[scope] = json!(RUN_ID);
            assert_eq!(
                validate_and_classify_tool(ToolSurface::Mcp, "athena_credential", &external)
                    .unwrap(),
                meta
            );
        }
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_credential", &input).is_err());
        for mode in ["ask", "edits", "skip"] {
            let decision = authorize_tool_call(&ToolPermissionInputs {
                tool_name: "athena_credential",
                approval_mode: mode,
                routing_error: None,
                daemon_target: crate::tool_permission::DaemonToolTarget::Missing,
                invocation_meta: Some(&meta),
            });
            let expected = if (mode == "ask" && tier != ToolMutationTier::ReadOnly)
                || (mode == "edits" && tier == ToolMutationTier::Destructive)
            {
                PermissionAction::NeedsConfirmation
            } else {
                PermissionAction::Allow
            };
            assert_eq!(decision.action, expected);
        }
    }
}

#[test]
fn credential_shapes_reject_mixed_kinds_and_invalid_patches_without_echoing_values() {
    for input in [
        json!({"action":"create_secret", "name":"key", "value":"sensitive-sentinel"}),
        json!({"action":"create", "name":"key", "value":"sensitive-sentinel"}),
        json!({"action":"create", "credential_type":"secret", "name":"key"}),
        json!({"action":"create", "credential_type":"secret", "name":"key", "value":null}),
        json!({"action":"create", "credential_type":"secret", "name":"key", "value":""}),
        json!({"action":"create", "credential_type":"secret", "name":"", "value":"sensitive-sentinel"}),
        json!({"action":"create", "credential_type":"secret", "name":"key", "value":"sensitive-sentinel", "config":{}}),
        json!({"action":"create", "credential_type":"secret", "name":"key", "value":"sensitive-sentinel", "provider_type":"s3"}),
        json!({"action":"create", "credential_type":"provider", "name":"storage", "provider_type":"s3"}),
        json!({"action":"create", "credential_type":"provider", "name":"storage", "provider_type":"gcs", "value":null}),
        json!({"action":"create", "credential_type":"provider", "name":"storage", "provider_type":"gcs", "value":" \n "}),
        json!({"action":"create", "credential_type":"provider", "name":"storage", "provider_type":"unknown", "value":"sensitive-sentinel"}),
        json!({"action":"update", "credential_id":RUN_ID}),
        json!({"action":"update", "credential_id":RUN_ID, "credential_type":"provider"}),
        json!({"action":"update", "credential_id":RUN_ID, "provider_type":"s3"}),
        json!({"action":"update", "credential_id":RUN_ID, "value":null}),
        json!({"action":"update", "credential_id":RUN_ID, "name":null}),
        json!({"action":"update", "credential_id":RUN_ID, "is_active":null}),
        json!({"action":"update", "credential_id":RUN_ID, "config":null}),
        json!({"action":"update", "credential_id":"bad-id", "value":"sensitive-sentinel"}),
        json!({"action":"delete", "credential_id":RUN_ID, "value":"sensitive-sentinel"}),
        json!({"action":"get", "credential_id":RUN_ID, "name":"unexpected"}),
        json!({"action":"list", "value":"sensitive-sentinel"}),
    ] {
        for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
            let mut input = input.clone();
            if surface == ToolSurface::Mcp {
                input["lab_id"] = json!(RUN_ID);
            }
            let error =
                validate_and_classify_tool(surface, "athena_credential", &input).unwrap_err();
            assert!(!error.to_string().contains("sensitive-sentinel"));
        }
    }
}

#[test]
fn credential_outputs_accept_metadata_and_deletion_receipts_only() {
    let metadata = json!({
        "id":RUN_ID, "lab_id":RUN_ID, "name":"key", "credential_type":"secret",
        "provider_type":null, "is_active":true, "description":null, "config":null,
        "last_accessed_at":null, "created_by":RUN_ID, "created_at":null, "updated_at":null,
    });
    validate_session_tool_output("athena_credential", &metadata).unwrap();
    validate_session_tool_output(
        "athena_credential",
        &json!({"credential_id":RUN_ID,"deleted":true}),
    )
    .unwrap();
    for key in ["value", "encrypted_value"] {
        let mut output = metadata.clone();
        output[key] = json!("sensitive-sentinel");
        assert!(validate_session_tool_output("athena_credential", &output).is_err());
    }
    assert!(validate_session_tool_output(
        "athena_credential",
        &json!({"credential_id":RUN_ID,"deleted":false})
    )
    .is_err());
}
