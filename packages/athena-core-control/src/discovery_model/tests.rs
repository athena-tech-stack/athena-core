use super::*;
use crate::cross_repo::ExplicitCodeSelector;
use crate::logical_value::{EncodedValueBody, LogicalValue};
use crate::workflow_model::{
    CallNode, NamedValueExpression, ValueExpression, WorkflowInput, WorkflowInterface, WorkflowIr,
    WorkflowNode, WorkflowNodeKind, WorkflowValidationMode, WorkflowValueType,
};

#[test]
fn live_inspector_catalog_requires_a_canonical_state_and_success_revision() {
    let mut catalog = InspectorCatalog {
        sequence: 1,
        error: None,
        inspectors: vec![InspectorDescriptor {
            name: "chart".into(),
            display_name: None,
            description: None,
            path: None,
            entry: Some("dist/index.html".into()),
            multi_run: None,
            build_status: Some(InspectorBuildStatus::Succeeded),
            build_error: None,
            build_log: None,
            bundle_revision: None,
        }],
    };
    assert!(catalog
        .validate()
        .unwrap_err()
        .contains("exact bundle revision"));
    catalog.inspectors[0].bundle_revision = Some("a".repeat(64));
    catalog.validate().unwrap();
    for status in [None, Some(InspectorBuildStatus::Skipped)] {
        catalog.inspectors[0].build_status = status;
        assert!(catalog.validate().is_err());
    }
    catalog.inspectors[0].build_status = Some(InspectorBuildStatus::Failed);
    catalog.inspectors[0].build_error = Some("invalid source".into());
    catalog.validate().unwrap(); // A failed rebuild may retain the last success.
    catalog.inspectors[0].bundle_revision = None;
    catalog.validate().unwrap(); // A first failure has no successful bundle.
}

#[test]
fn execution_backend_has_one_canonical_string_contract() {
    for (wire, backend) in [
        ("process", ExecutionBackend::Process),
        ("docker", ExecutionBackend::Docker),
        ("kubernetes", ExecutionBackend::Kubernetes),
    ] {
        assert_eq!(ExecutionBackend::parse(wire), Some(backend));
        assert_eq!(backend.as_str(), wire);
        assert_eq!(serde_json::to_value(backend).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<ExecutionBackend>(serde_json::json!(wire)).unwrap(),
            backend
        );
    }
    assert_eq!(ExecutionBackend::parse("Docker"), None);
    assert!(serde_json::from_value::<ExecutionBackend>(serde_json::json!("unknown")).is_err());
}

fn workflow(key: &str) -> DiscoveredWorkflow {
    DiscoveredWorkflow {
        workflow_key: key.into(),
        name: "Workflow".into(),
        spec: WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: vec![],
                outputs: vec!["result".into()],
            },
            WorkflowIr {
                nodes: vec![],
                outputs: vec![NamedValueExpression {
                    name: "result".into(),
                    value: crate::workflow_model::ValueExpression::Literal(LogicalValue::Integer(
                        "1234567890123456789012345678901234567890".into(),
                    )),
                }],
            },
            WorkflowValidationMode::Complete,
        )
        .unwrap(),
        description: None,
        language: "python".into(),
    }
}

fn workflow_with_ir(
    key: &str,
    inputs: Vec<WorkflowInput>,
    outputs: Vec<&str>,
    nodes: Vec<WorkflowNode>,
    ir_outputs: Vec<NamedValueExpression>,
) -> DiscoveredWorkflow {
    DiscoveredWorkflow {
        workflow_key: key.into(),
        name: "Workflow".into(),
        spec: WorkflowSpec::try_new(
            WorkflowInterface {
                inputs,
                outputs: outputs.into_iter().map(str::to_string).collect(),
            },
            WorkflowIr {
                nodes,
                outputs: ir_outputs,
            },
            WorkflowValidationMode::Complete,
        )
        .unwrap(),
        description: None,
        language: "python".into(),
    }
}

fn call_node(id: &str, source: CallSource, inputs: Vec<NamedValueExpression>) -> WorkflowNode {
    WorkflowNode {
        id: id.into(),
        label: id.into(),
        kind: WorkflowNodeKind::Call(CallNode {
            source,
            code_selector: None,
            allow_failure: false,
        }),
        inputs,
    }
}

fn literal(name: &str) -> NamedValueExpression {
    NamedValueExpression {
        name: name.into(),
        value: ValueExpression::Literal(LogicalValue::Integer("1".into())),
    }
}

fn output(name: &str, node_id: &str, output_name: &str) -> NamedValueExpression {
    NamedValueExpression {
        name: name.into(),
        value: ValueExpression::OutputReference {
            node_id: node_id.into(),
            output_name: output_name.into(),
        },
    }
}

fn block(key: &str) -> DiscoveredBlock {
    DiscoveredBlock {
        block_key: key.into(),
        name: "Block".into(),
        inputs: vec![],
        outputs: vec!["result".into()],
        config_ref: None,
        secrets: vec![],
        environment: BlockEnvironment {
            image: None,
            image_spec: None,
            executable: vec!["python".into()],
            resources: AuthoredResourceSpec::default(),
            backends: vec![ExecutionBackend::Process],
            environment_variables: vec![],
        },
        description: None,
        language: "python".into(),
    }
}

#[test]
fn registry_is_sorted_and_rejects_cross_family_collisions() {
    let registry = BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![block("z.py:z"), block("a.py:a")],
        vec![workflow("m.py:m")],
    )
    .expect("registry");
    assert_eq!(registry.blocks[0].block_key, "a.py:a");

    let error = BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![block("same.py:item")],
        vec![workflow("same.py:item")],
    )
    .expect_err("collision");
    assert!(error.contains("duplicate discovery key"));
}

#[test]
fn local_block_inputs_use_the_admitted_required_flag() {
    let mut callee = block("blocks.py:callee");
    callee.inputs.push(BlockInput {
        name: "value".into(),
        source_type: "str".into(),
        value_type: WorkflowValueType::ControlValue,
        required: false,
    });
    let caller = workflow_with_ir(
        "workflow.py:caller",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Block(callee.block_key.clone()),
            vec![],
        )],
        vec![output("result", "call", "result")],
    );
    BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![callee.clone()],
        vec![caller.clone()],
    )
    .expect("an explicitly optional block input may be omitted");
    callee.inputs[0].required = true;
    let error =
        BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![callee], vec![caller]).unwrap_err();
    assert!(error.contains("missing required input"), "{error}");
}

#[test]
fn storage_projection_round_trip_revalidates_native_semantics() {
    let registry = BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![block("block.py:work")],
        vec![workflow("workflow.py:flow")],
    )
    .unwrap();
    let snapshot = NativeDiscoverySnapshot::try_new(
        registry,
        vec![BlockConfigEntry {
            block_key: "block.py:work".into(),
            config: EncodedValue {
                codec: "athena.discovery.block-config.v1+json".into(),
                body: EncodedValueBody::InlineBytes(br#"{"z":1,"a":2}"#.to_vec()),
                media_type: Some("application/json".into()),
                schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.into()),
            },
            is_composed: false,
        }],
        vec![],
        vec![],
        BTreeMap::from([("python".into(), "1.2.3".into())]),
    )
    .unwrap();
    let stored = snapshot.to_storage_json().expect("storage projection");
    assert!(stored
        .pointer("/snapshot/block_configs/0/config/body/value")
        .is_some_and(Value::is_string));
    let restored = NativeDiscoverySnapshot::from_storage_json(&stored).expect("restore");
    assert_eq!(restored, snapshot);
    assert_eq!(
        restored.workflow("workflow.py:flow").unwrap().name,
        "Workflow"
    );
}

#[test]
fn failed_scanner_language_diagnostic_does_not_require_a_reported_sdk_version() {
    let snapshot = NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![], vec![]).unwrap(),
        vec![],
        vec![],
        vec![DiscoveryIssue {
            stage: DiscoveryIssueStage::Scanner,
            severity: DiscoveryIssueSeverity::Error,
            message: "Python scanner exited before its result".into(),
            error_code: Some("scanner_failed".into()),
            hint: None,
            recoverable: true,
            language: Some("python".into()),
            interpreter: None,
            file: None,
            function: None,
            functions: vec![],
            traceback: None,
            block_key: None,
        }],
        BTreeMap::new(),
    )
    .expect("diagnostics may name an attempted scanner that produced no SDK version");
    assert_eq!(snapshot.issues[0].language.as_deref(), Some("python"));

    let error = NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![block("block.py:work")], vec![]).unwrap(),
        vec![],
        vec![],
        vec![],
        BTreeMap::new(),
    )
    .expect_err("discovered resources still require their producing SDK version");
    assert!(error.contains("without an SDK version"), "{error}");
}

#[test]
fn unresolved_config_ref_coverage_checks_exact_block_keys_not_counts() {
    let err = validate_unresolved_config_ref_coverage(
        ["blocks/a.py:a", "blocks/b.py:b"],
        [Some("blocks/a.py:a"), Some("blocks/a.py:a")],
    )
    .expect_err("two issues on A must not cover missing config on B");
    assert!(err.contains("blocks/b.py:b"), "{err}");

    let err_missing_key =
        validate_unresolved_config_ref_coverage(["blocks/a.py:a"], [None]).unwrap_err();
    assert!(
        err_missing_key.contains("blocks/a.py:a"),
        "{err_missing_key}"
    );

    validate_unresolved_config_ref_coverage(
        ["blocks/a.py:a", "blocks/b.py:b"],
        [Some("blocks/b.py:b"), Some("blocks/a.py:a")],
    )
    .unwrap();
}

#[test]
fn absolute_paths_never_admit() {
    let mut invalid = block("block.py:work");
    invalid.config_ref = Some(ConfigRef {
        search_path: "/private/project/config".into(),
        config_name: "main".into(),
        overrides: vec![],
    });
    assert!(BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![invalid], vec![]).is_err());
}

#[test]
fn registry_rejects_unknown_local_targets_and_invalid_call_interfaces() {
    let unknown_target = workflow_with_ir(
        "workflow.py:unknown_target",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Block("missing.py:block".into()),
            vec![],
        )],
        vec![output("result", "call", "result")],
    );
    let error = BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![], vec![unknown_target])
        .expect_err("unknown local target");
    assert!(
        error.contains("unknown local block 'missing.py:block'"),
        "{error}"
    );

    let mut target = block("block.py:target");
    target.inputs = vec![BlockInput {
        name: "required".into(),
        source_type: "int".into(),
        value_type: WorkflowValueType::ControlValue,
        required: true,
    }];
    let missing_input = workflow_with_ir(
        "workflow.py:missing_input",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Block("block.py:target".into()),
            vec![],
        )],
        vec![output("result", "call", "result")],
    );
    let error = BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![target.clone()],
        vec![missing_input],
    )
    .expect_err("missing input");
    assert!(error.contains("missing required input"), "{error}");

    target.inputs[0].required = false;
    let omitted_optional = workflow_with_ir(
        "workflow.py:omitted_optional",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Block("block.py:target".into()),
            vec![],
        )],
        vec![output("result", "call", "result")],
    );
    BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![target.clone()],
        vec![omitted_optional],
    )
    .expect("optional block input may be omitted");

    let unknown_input = workflow_with_ir(
        "workflow.py:unknown_input",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Block("block.py:target".into()),
            vec![literal("typo")],
        )],
        vec![output("result", "call", "result")],
    );
    let error = BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![target], vec![unknown_input])
        .expect_err("unknown input");
    assert!(error.contains("passes unknown input"), "{error}");
}

#[test]
fn registry_validates_output_contracts_but_defers_selected_targets() {
    let invalid_output = workflow_with_ir(
        "workflow.py:invalid_output",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Block("block.py:target".into()),
            vec![],
        )],
        vec![output("result", "call", "typo")],
    );
    let error = BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![block("block.py:target")],
        vec![invalid_output],
    )
    .expect_err("unknown output");
    assert!(error.contains("unknown output 'typo'"), "{error}");

    let mut selected = call_node(
        "call",
        CallSource::Block("external.py:block".into()),
        vec![literal("remote_contract_owned")],
    );
    let WorkflowNodeKind::Call(call) = &mut selected.kind else {
        unreachable!()
    };
    call.code_selector = Some(ExplicitCodeSelector::Commit {
        repo_url: "https://example.test/repo.git".into(),
        commit_sha: "0123456789abcdef".into(),
    });
    let selected_workflow = workflow_with_ir(
        "workflow.py:selected",
        vec![],
        vec!["result"],
        vec![selected],
        vec![output("result", "call", "remote_output")],
    );
    BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![], vec![selected_workflow])
        .expect("selected target is validated after immutable source resolution");
}

#[test]
fn optional_workflow_inputs_may_be_omitted_and_local_recursion_is_rejected() {
    let optional_input = WorkflowInput {
        name: "optional".into(),
        value_type: WorkflowValueType::Any,
        required: false,
        default_value: None,
        description: None,
        validation_schema: None,
    };
    let callee = workflow_with_ir(
        "workflow.py:callee",
        vec![optional_input],
        vec!["result"],
        vec![],
        vec![literal("result")],
    );
    let caller = workflow_with_ir(
        "workflow.py:caller",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Workflow("workflow.py:callee".into()),
            vec![],
        )],
        vec![output("result", "call", "result")],
    );
    BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![], vec![callee.clone(), caller])
        .expect("normalized optional input may be omitted");

    let recursive = workflow_with_ir(
        "workflow.py:recursive",
        vec![],
        vec!["result"],
        vec![call_node(
            "call",
            CallSource::Workflow("workflow.py:recursive".into()),
            vec![],
        )],
        vec![output("result", "call", "result")],
    );
    let error = BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![], vec![recursive])
        .expect_err("recursive local call");
    assert!(
        error.contains("recursive local workflow call cycle"),
        "{error}"
    );
}
