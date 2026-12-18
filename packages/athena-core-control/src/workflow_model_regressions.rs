use super::*;

fn literal(value: LogicalValue) -> ValueExpression {
    ValueExpression::Literal(value)
}

fn empty_interface(outputs: &[&str]) -> WorkflowInterface {
    WorkflowInterface {
        inputs: vec![],
        outputs: outputs.iter().map(|value| (*value).to_string()).collect(),
    }
}

fn call_node(id: &str) -> WorkflowNode {
    WorkflowNode {
        id: id.into(),
        label: id.into(),
        inputs: vec![],
        kind: WorkflowNodeKind::Call(CallNode {
            source: CallSource::Block("blocks/example.py:run".into()),
            code_selector: None,
            allow_failure: false,
        }),
    }
}

fn output_ref(node_id: &str) -> ValueExpression {
    ValueExpression::OutputReference {
        node_id: node_id.into(),
        output_name: "result".into(),
    }
}

#[test]
fn loop_post_body_expressions_can_reference_body_node_outputs() {
    let loop_node = WorkflowNode {
        id: "repeat".into(),
        label: "Repeat".into(),
        inputs: vec![],
        kind: WorkflowNodeKind::Loop(LoopNode {
            initial_state: vec![NamedValueExpression {
                name: "count".into(),
                value: literal(LogicalValue::Integer("0".into())),
            }],
            body_ir: WorkflowIr {
                nodes: vec![call_node("step")],
                outputs: vec![],
            },
            next_state: vec![NamedValueExpression {
                name: "count".into(),
                value: output_ref("step"),
            }],
            continue_condition: output_ref("step"),
            max_iterations: Some(3),
        }),
    };
    WorkflowSpec::try_new(
        empty_interface(&[]),
        WorkflowIr {
            nodes: vec![loop_node],
            outputs: vec![],
        },
        WorkflowValidationMode::Complete,
    )
    .expect("loop post-body scope includes body-local nodes");
}

#[test]
fn optional_reference_inputs_normalize_absence_to_null() {
    for value_type in [WorkflowValueType::ArtifactRef, WorkflowValueType::BlobRef] {
        let spec = WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: vec![WorkflowInput {
                    name: "optional".into(),
                    value_type,
                    required: false,
                    default_value: None,
                    description: None,
                    validation_schema: None,
                }],
                outputs: vec![],
            },
            WorkflowIr {
                nodes: vec![],
                outputs: vec![],
            },
            WorkflowValidationMode::Complete,
        )
        .expect("optional reference input");
        assert_eq!(
            spec.validate_root_inputs(&[]).unwrap(),
            vec![ObjectField {
                name: "optional".into(),
                value: LogicalValue::Null,
            }]
        );
    }
}

#[test]
fn adaptive_artifact_literals_reject_unowned_attached_content() {
    let artifact = LogicalValue::ArtifactRef(crate::logical_value::ArtifactRef {
        artifact_id: Uuid::new_v4().to_string(),
        name: None,
        external_uri: None,
        content: Some(crate::logical_value::BlobRef {
            blob_id: Uuid::new_v4().to_string(),
            content_digest: "a".repeat(64),
            size_bytes: 1,
            media_type: None,
            codec: None,
        }),
    });
    let error = WorkflowSpec::try_new(
        empty_interface(&["result"]),
        WorkflowIr {
            nodes: vec![],
            outputs: vec![NamedValueExpression {
                name: "result".into(),
                value: literal(artifact),
            }],
        },
        WorkflowValidationMode::AdaptiveComplete,
    )
    .expect_err("attached adaptive artifact content has no canonical authority");
    assert!(
        error.contains("reference the canonical ExecutionOutput"),
        "{error}"
    );
}
