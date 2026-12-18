use super::*;

use athena_core_control::{
    logical_value::{ArtifactRef, BlobRef, InlineBytes, LogicalValue, ObjectField},
    workflow_model::{
        BranchNode, CallNode, CallSource, NamedValueExpression, ValueExpression, WorkflowIr,
        WorkflowNode, WorkflowNodeKind,
    },
};

fn named(name: &str, value: ValueExpression) -> NamedValueExpression {
    NamedValueExpression {
        name: name.to_string(),
        value,
    }
}

fn literal(value: LogicalValue) -> ValueExpression {
    ValueExpression::Literal(value)
}

fn expansion(nodes: Vec<WorkflowNode>, outputs: Vec<NamedValueExpression>) -> BlockCompletion {
    BlockCompletion::Expansion {
        ir: WorkflowIr { nodes, outputs },
    }
}

#[test]
fn adaptive_expansion_collects_typed_durable_refs_from_every_recursive_position() {
    let upload_id = Uuid::new_v4();
    let condition_artifact = Uuid::new_v4();
    let nested_artifact = Uuid::new_v4();
    let blob = LogicalValue::BlobRef(BlobRef {
        blob_id: upload_id.to_string(),
        content_digest: "a".repeat(64),
        size_bytes: 4,
        media_type: Some("application/json".to_string()),
        codec: Some("json".to_string()),
    });
    let artifact = |id: Uuid| {
        LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: id.to_string(),
            name: None,
            external_uri: None,
            content: None,
        })
    };
    let completion = expansion(
        vec![WorkflowNode {
            id: "branch".to_string(),
            label: "Branch".to_string(),
            inputs: vec![named("source", literal(blob.clone()))],
            kind: WorkflowNodeKind::Branch(BranchNode {
                condition: literal(artifact(condition_artifact)),
                then_ir: WorkflowIr {
                    nodes: Vec::new(),
                    outputs: vec![named("nested", literal(artifact(nested_artifact)))],
                },
                else_ir: None,
            }),
        }],
        vec![named("result", literal(blob))],
    );

    let references = expansion_references(&completion).unwrap();
    assert_eq!(
        references
            .preparations
            .keys()
            .copied()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([upload_id])
    );
    assert_eq!(
        references.artifacts,
        BTreeSet::from([condition_artifact, nested_artifact])
    );
}

#[test]
fn adaptive_expansion_rejects_a_malformed_typed_artifact_identity() {
    let completion = expansion(
        Vec::new(),
        vec![named(
            "result",
            literal(LogicalValue::ArtifactRef(ArtifactRef {
                artifact_id: "not-a-uuid".to_string(),
                name: None,
                external_uri: None,
                content: None,
            })),
        )],
    );

    assert!(expansion_references(&completion)
        .unwrap_err()
        .contains("artifact identity must be a UUID"));
}

#[test]
fn adaptive_expansion_rejects_artifact_refs_with_attached_content() {
    let completion = expansion(
        Vec::new(),
        vec![named(
            "result",
            literal(LogicalValue::ArtifactRef(ArtifactRef {
                artifact_id: Uuid::new_v4().to_string(),
                name: None,
                external_uri: None,
                content: Some(BlobRef {
                    blob_id: Uuid::new_v4().to_string(),
                    content_digest: "a".repeat(64),
                    size_bytes: 1,
                    media_type: None,
                    codec: None,
                }),
            })),
        )],
    );

    let error = expansion_references(&completion)
        .expect_err("attached content has no canonical adaptive authority");
    assert!(error.contains("must not attach content"), "{error}");
}

#[test]
fn adaptive_expansion_ignores_execution_output_fields_in_ordinary_values() {
    let ordinary_uuid = Uuid::new_v4();
    let completion = expansion(
        Vec::new(),
        vec![named(
            "result",
            literal(
                LogicalValue::object(vec![ObjectField {
                    name: "execution_output_id".to_string(),
                    value: LogicalValue::String(ordinary_uuid.to_string()),
                }])
                .unwrap(),
            ),
        )],
    );

    let references = expansion_references(&completion).unwrap();
    assert!(references.artifacts.is_empty());
    assert!(references.preparations.is_empty());
    assert!(references.outputs.is_empty());
}

#[test]
fn adaptive_expansion_collects_only_explicit_execution_output_expressions() {
    let direct = Uuid::new_v4();
    let nested = Uuid::new_v4();
    let ordinary = Uuid::new_v4();
    let completion = expansion(
        vec![WorkflowNode {
            id: "call".to_string(),
            label: "Call".to_string(),
            inputs: vec![
                named("direct", ValueExpression::ExecutionOutputReference(direct)),
                named(
                    "ordinary",
                    literal(
                        LogicalValue::object(vec![ObjectField {
                            name: "execution_output_id".to_string(),
                            value: LogicalValue::String(ordinary.to_string()),
                        }])
                        .unwrap(),
                    ),
                ),
            ],
            kind: WorkflowNodeKind::Call(CallNode {
                source: CallSource::Block("blocks.py:call".to_string()),
                code_selector: None,
                allow_failure: false,
            }),
        }],
        vec![named(
            "result",
            ValueExpression::List(vec![ValueExpression::ExecutionOutputReference(nested)]),
        )],
    );

    assert_eq!(
        expansion_references(&completion).unwrap().outputs,
        BTreeSet::from([direct, nested])
    );
}

#[test]
fn malformed_execution_output_identity_cannot_enter_native_completion() {
    let malformed = serde_json::json!({
        "kind": "expansion",
        "ir": {
            "nodes": [],
            "outputs": [{
                "name": "result",
                "value": {"kind": "execution_output_reference", "value": "not-a-uuid"}
            }]
        }
    });
    assert!(BlockCompletion::from_value(&malformed).is_err());
}

#[test]
fn expansion_rejects_conflicting_preparation_metadata() {
    let id = Uuid::new_v4();
    let blob = |size| {
        LogicalValue::BlobRef(BlobRef {
            blob_id: id.to_string(),
            content_digest: "a".repeat(64),
            size_bytes: size,
            media_type: None,
            codec: Some("bytes".into()),
        })
    };
    let completion = expansion(
        Vec::new(),
        vec![named(
            "result",
            literal(LogicalValue::List(vec![blob(2), blob(3)])),
        )],
    );
    assert!(expansion_references(&completion)
        .unwrap_err()
        .contains("conflicting metadata"));
}

#[test]
fn expansion_rejects_unowned_blob_identifiers() {
    let completion = expansion(
        Vec::new(),
        vec![named(
            "result",
            literal(LogicalValue::BlobRef(BlobRef {
                blob_id: format!("sha256:{}", "a".repeat(64)),
                content_digest: "a".repeat(64),
                size_bytes: 2,
                media_type: None,
                codec: Some("bytes".into()),
            })),
        )],
    );
    assert!(expansion_references(&completion)
        .unwrap_err()
        .contains("exact output preparation"));
}

#[test]
fn callback_identity_separates_compute_endpoint_sessions_from_stable_action_capabilities() {
    let attempt_id = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let compute_endpoint_backend_id = Uuid::new_v4();
    let identity = AttemptCallbackIdentity {
        dispatch_id: "dispatch-a".to_string(),
        capability: ActionAttemptCapability::new("token-a").expect("capability"),
        owner: AttemptCallbackOwner::ComputeEndpoint {
            execution_attempt_id: attempt_id,
            run_id,
            node_id: "train".to_string(),
            compute_endpoint_id,
            compute_endpoint_backend_id,
            connection_generation: 1,
        },
    };

    assert!(callback_identity_matches(
        &identity,
        run_id,
        "train",
        Some("dispatch-a"),
        Some("token-a"),
        Some(compute_endpoint_id),
        Some(compute_endpoint_backend_id),
        Some(1),
    ));
    assert!(!callback_identity_matches(
        &identity,
        run_id,
        "train",
        Some("dispatch-a"),
        Some("token-a"),
        Some(compute_endpoint_id),
        Some(Uuid::new_v4()),
        Some(1),
    ));

    let action_identity = AttemptCallbackIdentity {
        dispatch_id: "dispatch-b".to_string(),
        capability: ActionAttemptCapability::new("token-b").expect("capability"),
        owner: AttemptCallbackOwner::Action {
            execution_attempt_id: attempt_id,
            compute_endpoint_id,
            compute_endpoint_backend_id,
        },
    };
    assert!(callback_identity_matches(
        &action_identity,
        run_id,
        "train",
        Some("dispatch-b"),
        Some("token-b"),
        Some(compute_endpoint_id),
        Some(compute_endpoint_backend_id),
        Some(1),
    ));
    assert!(!callback_identity_matches(
        &identity,
        run_id,
        "train",
        Some("dispatch-a"),
        Some("token-a"),
        Some(compute_endpoint_id),
        Some(compute_endpoint_backend_id),
        Some(2),
    ));
    assert!(callback_identity_matches(
        &action_identity,
        run_id,
        "train",
        Some("dispatch-b"),
        Some("token-b"),
        Some(compute_endpoint_id),
        Some(compute_endpoint_backend_id),
        Some(2),
    ));
    assert!(!callback_identity_matches(
        &action_identity,
        run_id,
        "train",
        Some("dispatch-replacement"),
        Some("token-replacement"),
        Some(compute_endpoint_id),
        Some(compute_endpoint_backend_id),
        Some(2),
    ));
}

#[test]
fn callback_shape_revalidates_adaptive_literal_materialization() {
    let attempt_id = Uuid::new_v4();
    let request = AttemptCallbackCommit {
        identity: AttemptCallbackIdentity {
            dispatch_id: "dispatch-a".to_string(),
            capability: ActionAttemptCapability::new("token-a").expect("capability"),
            owner: AttemptCallbackOwner::Action {
                execution_attempt_id: attempt_id,
                compute_endpoint_id: Uuid::new_v4(),
                compute_endpoint_backend_id: Uuid::new_v4(),
            },
        },
        kind: RuntimeCallbackKind::BlockComplete,
        completion: Some(expansion(
            Vec::new(),
            vec![named(
                "result",
                literal(LogicalValue::InlineBytes(InlineBytes {
                    data: vec![1, 2, 3],
                    media_type: None,
                })),
            )],
        )),
        failure: None,
    };

    assert!(matches!(
        validate_callback_shape(&request),
        Err(StoreError::Validation(message))
            if message.contains("must reference a durable output")
    ));
}

#[test]
fn reference_denials_are_validation_failures_but_database_errors_remain_store_errors() {
    assert!(matches!(
        reference_validation_error(StoreError::Forbidden("revoked".into())),
        OutputPreparationError::Validation(message) if message.contains("revoked")
    ));
    assert!(matches!(
        reference_validation_error(StoreError::Database(sqlx::Error::PoolTimedOut)),
        OutputPreparationError::Store(StoreError::Database(sqlx::Error::PoolTimedOut))
    ));
}
