use super::*;
use crate::tool_permission::{authorize_tool_call, PermissionAction, ToolPermissionInputs};
use serde_json::json;

const ID: &str = "11111111-2222-3333-4444-555555555555";
const TOOL: &str = "athena_note";

#[test]
fn note_actions_preserve_permissions_pagination_and_surface_scope() {
    for (input, tier) in [
        (
            json!({"action":"list", "query":"attention", "targets":[{"type":"run","id":ID}], "principal_user_id":ID, "sort_by":"updated", "order":"asc", "cursor":"page", "limit":10}),
            ToolMutationTier::ReadOnly,
        ),
        (
            json!({"action":"get", "note_id":ID, "revision":2}),
            ToolMutationTier::ReadOnly,
        ),
        (
            json!({"action":"history", "note_id":ID, "limit":10, "cursor":"page"}),
            ToolMutationTier::ReadOnly,
        ),
        (
            json!({"action":"save", "title":"Finding", "body":"Qualified result"}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"save", "note_id":ID, "title":"Finding", "body":"Revised"}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"delete", "note_id":ID}),
            ToolMutationTier::Destructive,
        ),
    ] {
        let meta = validate_and_classify_session_tool(TOOL, &input).unwrap();
        assert_eq!(meta.mutation_tier, tier);
        assert_eq!(meta.dispatch_target, ToolDispatchTarget::None);
        assert_eq!(
            meta.concurrency,
            if tier == ToolMutationTier::ReadOnly {
                ToolConcurrency::ParallelSafe
            } else {
                ToolConcurrency::Serial
            }
        );
        // Only external callers choose a scope; managed calls inherit their Session.
        assert!(validate_and_classify_tool(ToolSurface::Mcp, TOOL, &input).is_err());
        for scope in ["lab_id", "session_id"] {
            let mut scoped = input.clone();
            scoped[scope] = json!(ID);
            assert!(validate_and_classify_session_tool(TOOL, &scoped).is_err());
            assert_eq!(
                validate_and_classify_tool(ToolSurface::Mcp, TOOL, &scoped).unwrap(),
                meta
            );
        }
        let mut ambiguous = input.clone();
        ambiguous["lab_id"] = json!(ID);
        ambiguous["session_id"] = json!(ID);
        assert!(validate_and_classify_tool(ToolSurface::Mcp, TOOL, &ambiguous).is_err());
        for approval_mode in ["ask", "edits", "skip"] {
            let decision = authorize_tool_call(&ToolPermissionInputs {
                tool_name: TOOL,
                approval_mode,
                routing_error: None,
                daemon_target: crate::tool_permission::DaemonToolTarget::Missing,
                invocation_meta: Some(&meta),
            });
            let confirms = (approval_mode == "ask" && tier != ToolMutationTier::ReadOnly)
                || (approval_mode == "edits" && tier == ToolMutationTier::Destructive);
            assert_eq!(
                decision.action,
                if confirms {
                    PermissionAction::NeedsConfirmation
                } else {
                    PermissionAction::Allow
                }
            );
        }
    }
}

#[test]
fn note_actions_reject_mixed_shapes_and_implicit_history() {
    for input in [
        json!({}),
        json!({"action":"graph"}),
        json!({"action":"list", "revision":2}),
        json!({"action":"list", "limit":101}),
        json!({"action":"list", "sort_by":"relevance"}),
        json!({"action":"list", "order":"ascending"}),
        json!({"action":"list", "targets":[{"type":"related","id":ID}]}),
        json!({"action":"get", "note_id":ID, "revision":0}),
        json!({"action":"get", "note_id":ID, "query":"attention"}),
        json!({"action":"save", "title":"Missing body"}),
        json!({"action":"save", "title":"Title", "body":"Body", "targets":[]}),
        json!({"action":"save", "title":"Title", "body":"Body", "revision":2}),
        json!({"action":"delete", "note_id":ID, "targets":[]}),
        json!({"action":"delete"}),
        json!({"action":"history", "note_id":ID, "revision":2}),
        json!({"action":"history", "note_id":"invalid"}),
    ] {
        assert!(
            validate_and_classify_session_tool(TOOL, &input).is_err(),
            "{input}"
        );
        let mut external = input;
        external["lab_id"] = json!(ID);
        assert!(
            validate_and_classify_tool(ToolSurface::Mcp, TOOL, &external).is_err(),
            "{external}"
        );
    }
}

#[test]
fn note_output_preserves_each_closed_response_shape() {
    let note = json!({"id":ID, "lab_id":ID, "namespace":"default", "title":"Finding", "body":"Qualified result", "targets":[], "revision":1, "created_by_user_id":ID, "edited_by_user_id":ID, "created_at":"2026-10-17T00:00:00Z", "updated_at":"2026-10-17T00:00:00Z"});
    for output in [
        json!({"notes":[],"next_cursor":null}),
        json!({"note":note}),
        json!({"note_id":ID,"deleted":true}),
        json!({"revisions":[],"next_cursor":"next"}),
    ] {
        validate_session_tool_output(TOOL, &output).unwrap();
        let mut extra = output;
        extra["unknown"] = json!(true);
        assert!(validate_session_tool_output(TOOL, &extra).is_err());
    }
    for invalid in [
        json!({"notes":[]}),
        json!({"notes":[],"revisions":[],"next_cursor":null}),
        json!({"note_id":ID,"deleted":false}),
    ] {
        assert!(validate_session_tool_output(TOOL, &invalid).is_err());
    }
}

#[test]
fn retired_note_names_and_private_operations_are_not_public_tools() {
    for name in [
        "athena_notes_list",
        "athena_notes_get",
        "athena_notes_save",
        "athena_notes_delete",
        "athena_notes_history",
        "note.list",
        "note.get",
        "note.save",
        "note.delete",
        "note.history",
    ] {
        for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
            assert!(matches!(
                validate_and_classify_tool(surface, name, &json!({})),
                Err(SessionToolInputError::UnknownTool(_))
            ));
        }
    }
}

#[test]
fn resource_links_have_one_read_only_scope_contract_and_typed_views() {
    for kind in [
        "note",
        "session",
        "agent",
        "run",
        "artifact",
        "gate",
        "inspector",
    ] {
        let mut input = json!({"target":{"type":kind,"id":ID}});
        if kind == "inspector" {
            assert!(validate_and_classify_session_tool("athena_link", &input).is_err());
            input["view"] = json!({"run_ids":[ID]});
        }
        let meta = validate_and_classify_session_tool("athena_link", &input).unwrap();
        assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
        assert_eq!(meta.concurrency, ToolConcurrency::ParallelSafe);
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_link", &input).is_err());
        let mut scoped = input.clone();
        scoped["lab_id"] = json!(ID);
        assert_eq!(
            validate_and_classify_tool(ToolSurface::Mcp, "athena_link", &scoped).unwrap(),
            meta
        );
        let mut selected = input;
        selected["view"] = json!({"run_ids":[ID]});
        assert_eq!(
            validate_and_classify_session_tool("athena_link", &selected).is_ok(),
            kind == "inspector"
        );
    }
    for view in [
        json!({"run_ids":[]}),
        json!({"run_ids":[ID],"session_id":ID}),
        json!({"tab":"runs"}),
    ] {
        assert!(validate_and_classify_session_tool(
            "athena_link",
            &json!({"target":{"type":"inspector","id":ID},"view":view})
        )
        .is_err());
    }
}
