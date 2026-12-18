use super::*;
use serde_json::json;

const ID: &str = "11111111-2222-3333-4444-555555555555";

fn check_scopes(name: &str, operation: Value, lab_allowed: bool) {
    let internal = validate_and_classify_session_tool(name, &operation).unwrap();
    let advertised = tool_catalog_records(ToolSurface::Mcp)
        .into_iter()
        .find(|record| record.name == name)
        .unwrap()
        .input_schema;
    for (context, accepted) in [
        (json!({}), false),
        (json!({"session_id": ID}), true),
        (json!({"lab_id": ID}), lab_allowed),
        (json!({"lab_id": ID, "session_id": ID}), false),
        (json!({"lab_id": "invalid"}), false),
        (json!({"session_id": "invalid"}), false),
    ] {
        let mut input = operation.clone();
        input
            .as_object_mut()
            .unwrap()
            .extend(context.as_object().unwrap().clone());
        assert_eq!(
            crate::validate_json_schema(&input, &advertised).is_ok(),
            accepted,
            "advertised {name}: {input}",
        );
        let admission = validate_and_classify_tool(ToolSurface::Mcp, name, &input);
        assert_eq!(admission.is_ok(), accepted, "admitted {name}: {input}");
        if let Ok(meta) = admission {
            assert_eq!(meta, internal, "context must not change operation policy");
        }
        if context != json!({}) {
            assert!(
                validate_and_classify_session_tool(name, &input).is_err(),
                "managed calls cannot override inherited context: {name}: {input}",
            );
        }
    }
}

#[test]
fn attachment_sources_require_session_context_at_admission() {
    let attachment = json!({"source_id": format!("attachment:{ID}")});
    let published = json!({"repo_url": "github.com/example/repo", "commit_sha": "a".repeat(40)});
    let branch = json!({"repo_url": "github.com/example/repo", "branch_name": "main"});
    for (source, lab_allowed) in [(attachment, false), (published, true), (branch, true)] {
        check_scopes("athena_get_discovery", source.clone(), lab_allowed);
        let mut workflow = source.clone();
        workflow["workflow_key"] = json!("pipelines/train.py:train");
        for action in ["preview", "create", "prepare_and_start"] {
            check_scopes(
                "athena_run_plan",
                json!({"action": action, "workflow": workflow}),
                lab_allowed,
            );
        }
        let mut target = source;
        if lab_allowed {
            target["block_key"] = json!("blocks.py:train");
        } else {
            target["scanner"] = json!("python");
        }
        check_scopes("athena_list_image_specs", target.clone(), lab_allowed);
        target["action"] = json!("start");
        target["image_uri"] = json!("registry.test/team/image:latest");
        check_scopes("athena_image_build", target, lab_allowed);
    }
}

#[test]
fn action_and_unconditional_scope_policies_preserve_surface_authority() {
    check_scopes("athena_compute", json!({"action": "summary"}), true);
    check_scopes("athena_compute", json!({"action": "daemons"}), false);
    for action in ["get", "cancel"] {
        check_scopes(
            "athena_image_build",
            json!({"action": action, "image_build_id": ID}),
            true,
        );
    }
    check_scopes("athena_note", json!({"action": "list"}), true);
    check_scopes("exec_command", json!({"cmd": "pwd"}), false);
}

#[test]
fn external_scope_is_owned_by_the_descriptor_and_part_of_its_revision() {
    let mut descriptor = catalog()
        .tools
        .iter()
        .find(|tool| tool.name == "athena_compute")
        .unwrap()
        .clone();
    descriptor.name = "arbitrary_tool_name".into();
    let input = json!({"action": "daemons", "lab_id": ID});
    let constrained = input_schema_for_surface(&descriptor, ToolSurface::Mcp);
    assert!(crate::validate_json_schema(&input, &constrained).is_err());
    let previous_revision = computed_tool_revision(&descriptor, &catalog().command_policy);
    descriptor.external_scope = ExternalToolScope::LabOrSession {
        lab_input_schema: json!({}),
    };
    let unrestricted = input_schema_for_surface(&descriptor, ToolSurface::Mcp);
    crate::validate_json_schema(&input, &unrestricted).unwrap();
    assert_ne!(
        previous_revision,
        computed_tool_revision(&descriptor, &catalog().command_policy)
    );
}

#[test]
fn context_projection_preserves_closed_scope_constraints_and_negated_operation_shapes() {
    let mut descriptor = catalog()
        .tools
        .iter()
        .find(|tool| tool.name == "athena_compute")
        .unwrap()
        .clone();
    let summary_shape = json!({
        "properties": {"action": {"const": "summary"}},
        "required": ["action"], "additionalProperties": false,
    });
    descriptor.external_scope = ExternalToolScope::LabOrSession {
        lab_input_schema: summary_shape.clone(),
    };
    let schema = input_schema_for_surface(&descriptor, ToolSurface::Mcp);
    crate::validate_json_schema(&json!({"action": "summary", "lab_id": ID}), &schema).unwrap();
    crate::validate_json_schema(&json!({"action": "daemons", "session_id": ID}), &schema).unwrap();
    assert!(
        crate::validate_json_schema(&json!({"action": "daemons", "lab_id": ID}), &schema).is_err()
    );

    // Adding context must not make a forbidden closed operation stop matching.
    descriptor.input_schema["not"] = summary_shape;
    descriptor.external_scope = ExternalToolScope::LabOrSession {
        lab_input_schema: json!({}),
    };
    let schema = input_schema_for_surface(&descriptor, ToolSurface::Mcp);
    for selector in ["lab_id", "session_id"] {
        let mut input = json!({"action": "summary"});
        input[selector] = json!(ID);
        assert!(crate::validate_json_schema(&input, &schema).is_err());
        input["action"] = json!("daemons");
        crate::validate_json_schema(&input, &schema).unwrap();
    }
}

#[test]
fn native_selectors_and_nested_operation_fields_are_not_injected_context() {
    let resource = catalog()
        .tools
        .iter()
        .find(|tool| tool.name == "athena_session")
        .unwrap();
    assert_eq!(
        input_schema_for_surface(resource, ToolSurface::Mcp),
        resource.input_schema
    );
    assert!(validate_and_classify_tool(
        ToolSurface::Mcp,
        "athena_run_plan",
        &json!({
            "action": "preview", "session_id": ID,
            "workflow": {
                "source_id": format!("attachment:{ID}"),
                "workflow_key": "pipelines/train.py:train", "lab_id": ID,
            },
        })
    )
    .is_err());
}

#[test]
fn scope_policy_rejects_retired_scalar_and_malformed_descriptors() {
    for policy in [
        json!("none"),
        json!("session"),
        json!("lab_or_session"),
        json!({"kind": "unknown"}),
        json!({"kind": "lab_or_session"}),
        json!({"kind": "session", "lab_input_schema": {}}),
        json!({"kind": "none", "legacy": true}),
        json!({"kind": "lab_or_session", "lab_input_schema": {}, "legacy": true}),
    ] {
        assert!(
            serde_json::from_value::<ExternalToolScope>(policy.clone()).is_err(),
            "{policy}"
        );
    }
}
