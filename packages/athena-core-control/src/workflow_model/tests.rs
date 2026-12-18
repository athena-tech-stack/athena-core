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

#[test]
fn operation_arity_and_static_execution_outputs_are_strict() {
    let invalid_op = WorkflowSpec::try_new(
        empty_interface(&["result"]),
        WorkflowIr {
            nodes: vec![],
            outputs: vec![NamedValueExpression {
                name: "result".into(),
                value: ValueExpression::Operation {
                    operator: ExpressionOperator::Equal,
                    arguments: vec![literal(LogicalValue::Null)],
                },
            }],
        },
        WorkflowValidationMode::Complete,
    )
    .expect_err("arity");
    assert!(invalid_op.contains("exactly 2 arguments"));

    let occurrence = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let interface = empty_interface(&["result"]);
    let ir = WorkflowIr {
        nodes: vec![],
        outputs: vec![NamedValueExpression {
            name: "result".into(),
            value: ValueExpression::ExecutionOutputReference(occurrence),
        }],
    };
    assert!(WorkflowSpec::try_new(
        interface.clone(),
        ir.clone(),
        WorkflowValidationMode::Complete
    )
    .is_err());
    WorkflowSpec::try_new(interface, ir, WorkflowValidationMode::AdaptiveComplete)
        .expect("authorized adaptive occurrence");
}

#[test]
fn object_order_is_preserved_but_names_define_equality_constraints() {
    let expression = ValueExpression::Object(vec![
        NamedValueExpression {
            name: "z".into(),
            value: literal(LogicalValue::Null),
        },
        NamedValueExpression {
            name: "a".into(),
            value: literal(LogicalValue::Bool(true)),
        },
    ]);
    let mut visited = Vec::new();
    expression.visit(&mut |value| {
        if let ValueExpression::Literal(value) = value {
            visited.push(value.clone());
        }
    });
    assert_eq!(visited, [LogicalValue::Null, LogicalValue::Bool(true)]);
}

#[test]
fn workflow_traversal_and_transform_cover_recursive_positions_in_order() {
    let text = |value: &str| literal(LogicalValue::String(value.to_string()));
    let ir = WorkflowIr {
        nodes: vec![WorkflowNode {
            id: "choice".into(),
            label: "Choice".into(),
            inputs: vec![NamedValueExpression {
                name: "arg".into(),
                value: text("input"),
            }],
            kind: WorkflowNodeKind::Branch(BranchNode {
                condition: text("condition"),
                then_ir: WorkflowIr {
                    nodes: vec![],
                    outputs: vec![NamedValueExpression {
                        name: "value".into(),
                        value: text("then"),
                    }],
                },
                else_ir: Some(WorkflowIr {
                    nodes: vec![],
                    outputs: vec![NamedValueExpression {
                        name: "value".into(),
                        value: text("else"),
                    }],
                }),
            }),
        }],
        outputs: vec![NamedValueExpression {
            name: "result".into(),
            value: text("root"),
        }],
    };

    let mut visited = Vec::new();
    ir.try_visit_expressions(&mut |expression| {
        if let ValueExpression::Literal(LogicalValue::String(value)) = expression {
            visited.push(value.clone());
        }
        Ok::<_, ()>(())
    })
    .unwrap();
    assert_eq!(visited, ["input", "condition", "then", "else", "root"]);

    let transformed = ir.transform_expressions(&mut |expression| match expression {
        ValueExpression::Literal(LogicalValue::String(value)) if value == "then" => {
            Some(text("rewritten"))
        }
        _ => None,
    });
    let mut rewritten = Vec::new();
    transformed
        .try_visit_expressions(&mut |expression| {
            if let ValueExpression::Literal(LogicalValue::String(value)) = expression {
                rewritten.push(value.clone());
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(
        rewritten,
        ["input", "condition", "rewritten", "else", "root"]
    );
}

#[test]
fn map_and_loop_bindings_have_exact_scopes() {
    let map = WorkflowNode {
        id: "mapped".into(),
        label: "Mapped".into(),
        inputs: vec![],
        kind: WorkflowNodeKind::Map(MapNode {
            item_argument: "item".into(),
            collection: ValueExpression::InputReference("rows".into()),
            body_ir: WorkflowIr {
                nodes: vec![],
                outputs: vec![NamedValueExpression {
                    name: "value".into(),
                    value: ValueExpression::InputReference("item".into()),
                }],
            },
            max_items: Some(10),
            min_success_ratio: None,
        }),
    };
    let interface = WorkflowInterface {
        inputs: vec![WorkflowInput {
            name: "rows".into(),
            value_type: WorkflowValueType::Any,
            required: true,
            default_value: None,
            description: None,
            validation_schema: None,
        }],
        outputs: vec![],
    };
    WorkflowSpec::try_new(
        interface,
        WorkflowIr {
            nodes: vec![map],
            outputs: vec![],
        },
        WorkflowValidationMode::Complete,
    )
    .expect("map item scope");
}

fn call_node(id: &str, inputs: Vec<NamedValueExpression>) -> WorkflowNode {
    WorkflowNode {
        id: id.into(),
        label: id.into(),
        inputs,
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
fn forward_dependencies_are_valid_but_cycles_reject() {
    let forward = WorkflowIr {
        nodes: vec![
            call_node(
                "first",
                vec![NamedValueExpression {
                    name: "value".into(),
                    value: output_ref("second"),
                }],
            ),
            call_node("second", vec![]),
        ],
        outputs: vec![],
    };
    forward
        .validate(WorkflowValidationMode::Complete, Vec::<String>::new())
        .expect("acyclic forward dependency");

    let cycle = WorkflowIr {
        nodes: vec![
            call_node(
                "first",
                vec![NamedValueExpression {
                    name: "value".into(),
                    value: output_ref("second"),
                }],
            ),
            call_node(
                "second",
                vec![NamedValueExpression {
                    name: "value".into(),
                    value: output_ref("first"),
                }],
            ),
        ],
        outputs: vec![],
    };
    let error = cycle
        .validate(WorkflowValidationMode::Complete, Vec::<String>::new())
        .expect_err("cyclic dependency");
    assert!(error.contains("cyclic output dependency"), "{error}");
}

#[test]
fn nested_node_ids_lexically_shadow_outer_ids_for_cycles() {
    let body = WorkflowIr {
        nodes: vec![
            call_node("mapped-node", vec![]),
            call_node(
                "consumer",
                vec![NamedValueExpression {
                    name: "value".into(),
                    value: output_ref("mapped-node"),
                }],
            ),
        ],
        outputs: vec![],
    };
    let ir = WorkflowIr {
        nodes: vec![WorkflowNode {
            id: "mapped-node".into(),
            label: "Mapped".into(),
            inputs: vec![],
            kind: WorkflowNodeKind::Map(MapNode {
                item_argument: "item".into(),
                collection: ValueExpression::List(vec![]),
                body_ir: body,
                max_items: Some(1),
                min_success_ratio: None,
            }),
        }],
        outputs: vec![],
    };
    ir.validate(WorkflowValidationMode::Complete, Vec::<String>::new())
        .expect("nested local ID shadows the outer structural node");
}

#[test]
fn discovery_keys_are_normalized_posix_paths_with_ascii_entrypoints() {
    validate_discovery_key("workflows/nested/example.py:run_1", "key").expect("normalized key");

    for invalid in [
        "/absolute/example.py:run",
        "../escape.py:run",
        "workflows/./example.py:run",
        "workflows//example.py:run",
        "workflows/example.py/:run",
        " workflows/example.py:run",
        "workflows/example.py :run",
        "workflows\\example.py:run",
        "workflows/example.py:\u{00e9}",
        "workflows/example.py:run\0",
    ] {
        assert!(
            validate_discovery_key(invalid, "key").is_err(),
            "accepted malformed discovery key {invalid:?}"
        );
    }
}

#[test]
fn workflow_storage_projection_is_versioned_exact_and_order_preserving() {
    let spec = WorkflowSpec::try_new(
        empty_interface(&["result"]),
        WorkflowIr {
            nodes: vec![],
            outputs: vec![NamedValueExpression {
                name: "result".into(),
                value: ValueExpression::Object(vec![
                    NamedValueExpression {
                        name: "z".into(),
                        value: literal(LogicalValue::Integer(
                            "1234567890123456789012345678901234567890".into(),
                        )),
                    },
                    NamedValueExpression {
                        name: "a".into(),
                        value: literal(LogicalValue::Integer("1".into())),
                    },
                ]),
            }],
        },
        WorkflowValidationMode::Complete,
    )
    .unwrap();
    let stored = spec
        .to_storage_json(WorkflowValidationMode::Complete)
        .unwrap();
    assert_eq!(
        stored.pointer("/storage_projection_revision"),
        Some(&Value::from(1))
    );
    assert_eq!(
        stored.pointer("/spec/ir/outputs/0/value/value/0/name"),
        Some(&Value::String("z".into()))
    );
    let restored =
        WorkflowSpec::from_storage_json(&stored, WorkflowValidationMode::Complete).unwrap();
    assert_eq!(restored, spec);

    assert!(WorkflowSpec::from_storage_json(
        &serde_json::json!({"interface": {}, "ir": {}}),
        WorkflowValidationMode::Complete,
    )
    .is_err());
}

#[test]
fn workflow_validation_schema_has_one_bounded_inline_json_encoding() {
    fn spec_with_schema(schema: EncodedValue) -> Result<WorkflowSpec, String> {
        WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: vec![WorkflowInput {
                    name: "candidate".into(),
                    value_type: WorkflowValueType::Any,
                    required: true,
                    default_value: None,
                    description: None,
                    validation_schema: Some(schema),
                }],
                outputs: vec![],
            },
            WorkflowIr {
                nodes: vec![],
                outputs: vec![],
            },
            WorkflowValidationMode::Complete,
        )
    }

    let canonical = |body| EncodedValue {
        codec: WORKFLOW_VALIDATION_SCHEMA_CODEC.into(),
        body,
        media_type: Some(WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE.into()),
        schema_uri: Some(WORKFLOW_VALIDATION_SCHEMA_DIALECT.into()),
    };
    spec_with_schema(canonical(EncodedValueBody::InlineBytes(
        br#"{"type":"object","properties":{"score":{"type":"integer"}}}"#.to_vec(),
    )))
    .expect("canonical inline JSON Schema");

    let mut wrong_codec = canonical(EncodedValueBody::InlineBytes(b"{}".to_vec()));
    wrong_codec.codec = "json".into();
    assert!(spec_with_schema(wrong_codec).is_err());
    assert!(spec_with_schema(canonical(EncodedValueBody::InlineBytes(
        b"not-json".to_vec()
    )))
    .is_err());
    assert!(spec_with_schema(canonical(EncodedValueBody::InlineBytes(b"[]".to_vec()))).is_err());
    assert!(spec_with_schema(canonical(EncodedValueBody::Blob(
        crate::logical_value::BlobRef {
            blob_id: "blob-1".into(),
            content_digest: "a".repeat(64),
            size_bytes: 2,
            media_type: Some(WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE.into()),
            codec: Some(WORKFLOW_VALIDATION_SCHEMA_CODEC.into()),
        }
    )))
    .is_err());
}

#[test]
fn complete_discovery_rejects_values_requiring_private_executor_state() {
    let blob_ref = crate::logical_value::BlobRef {
        blob_id: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        content_digest: "a".repeat(64),
        size_bytes: 1,
        media_type: None,
        codec: None,
    };
    let blob = LogicalValue::BlobRef(blob_ref.clone());
    for (label, value) in [
        ("BlobRef", blob.clone()),
        (
            "nested InlineBytes",
            LogicalValue::List(vec![LogicalValue::InlineBytes(
                crate::logical_value::InlineBytes {
                    data: vec![1, 2, 3],
                    media_type: Some("application/octet-stream".into()),
                },
            )]),
        ),
        (
            "EncodedValue",
            LogicalValue::Encoded(EncodedValue {
                codec: "example+json".into(),
                body: crate::logical_value::EncodedValueBody::InlineBytes(b"{}".to_vec()),
                media_type: Some("application/json".into()),
                schema_uri: None,
            }),
        ),
        (
            "ArtifactRef content",
            LogicalValue::ArtifactRef(crate::logical_value::ArtifactRef {
                artifact_id: "artifact-1".into(),
                name: None,
                external_uri: None,
                content: Some(blob_ref),
            }),
        ),
    ] {
        let error = WorkflowSpec::try_new(
            empty_interface(&["result"]),
            WorkflowIr {
                nodes: vec![],
                outputs: vec![NamedValueExpression {
                    name: "result".into(),
                    value: ValueExpression::Literal(value),
                }],
            },
            WorkflowValidationMode::Complete,
        )
        .expect_err(label);
        assert!(error.contains("private byte/storage state"), "{error}");
    }

    let ir = WorkflowIr {
        nodes: vec![],
        outputs: vec![NamedValueExpression {
            name: "result".into(),
            value: ValueExpression::Literal(blob.clone()),
        }],
    };
    WorkflowSpec::try_new(
        empty_interface(&["result"]),
        ir,
        WorkflowValidationMode::AdaptiveComplete,
    )
    .expect("adaptive admission may retain an already-authorized BlobRef");

    let default_error = WorkflowSpec::try_new(
        WorkflowInterface {
            inputs: vec![WorkflowInput {
                name: "payload".into(),
                value_type: WorkflowValueType::BlobRef,
                required: false,
                default_value: Some(blob),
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
    .expect_err("scanner-owned BlobRef default");
    assert!(
        default_error.contains("private byte/storage state"),
        "{default_error}"
    );
}

#[test]
fn loop_state_is_nonempty_and_next_names_match() {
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
                nodes: vec![],
                outputs: vec![],
            },
            next_state: vec![NamedValueExpression {
                name: "other".into(),
                value: literal(LogicalValue::Integer("1".into())),
            }],
            continue_condition: literal(LogicalValue::Bool(false)),
            max_iterations: Some(1),
        }),
    };
    let error = WorkflowSpec::try_new(
        empty_interface(&[]),
        WorkflowIr {
            nodes: vec![loop_node],
            outputs: vec![],
        },
        WorkflowValidationMode::Complete,
    )
    .expect_err("state names");
    assert!(error.contains("identical names"));
}
