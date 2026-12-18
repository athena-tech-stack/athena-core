use super::*;
use athena_core_control::logical_value::{
    ArtifactRef, BlobRef, EncodedValue, EncodedValueBody, InlineBytes,
};
use athena_core_control_service::store::StoreConflictKind;
use athena_proto::{execution::v1 as execution_pb, value::v1 as value_pb};

fn logical_object(fields: &[(&str, LogicalValue)]) -> LogicalValue {
    LogicalValue::object(
        fields
            .iter()
            .map(
                |(name, value)| athena_core_control::logical_value::ObjectField {
                    name: (*name).to_string(),
                    value: value.clone(),
                },
            )
            .collect(),
    )
    .expect("logical object")
}

fn browser_launch_identity(body: &Value) -> Result<PreparedRunLaunchCommand, ApplicationError> {
    let request = crate::runs_browser::create::request::decode_launch_request(
        body,
        crate::runs_browser::create::runtime_inputs::decode_run_inputs(body)?,
        None,
        crate::runs_browser::create::request::browser_provenance(body)?,
        None,
    )?;
    Ok(PreparedRunLaunchCommand {
        idempotency_key: request.idempotency_key.clone(),
        request_digest: launch_request_digest(&request, false)?,
        action_match: None,
        mcp_repl: None,
        input_lineage: vec![],
    })
}

#[test]
fn run_input_digest_tracks_bytes_and_codec_not_upload_reservation() {
    let mut blob = BlobRef {
        blob_id: Uuid::new_v4().to_string(),
        content_digest: "a".repeat(64),
        size_bytes: 12,
        codec: Some("pickle".into()),
        media_type: None,
    };
    let digest =
        run_input_digest(&RuntimeInput::NewValue(LogicalValue::BlobRef(blob.clone()))).unwrap();
    blob.blob_id = Uuid::new_v4().to_string();
    assert_eq!(
        digest,
        run_input_digest(&RuntimeInput::NewValue(LogicalValue::BlobRef(blob.clone()))).unwrap()
    );
    blob.codec = Some("bytes".into());
    assert_ne!(
        digest,
        run_input_digest(&RuntimeInput::NewValue(LogicalValue::BlobRef(blob))).unwrap()
    );
}

#[test]
fn run_input_digest_tracks_inline_payload_and_encoding() {
    let bytes = |data: Vec<u8>| {
        RuntimeInput::NewValue(LogicalValue::InlineBytes(InlineBytes {
            data,
            media_type: Some("application/octet-stream".into()),
        }))
    };
    assert_ne!(
        run_input_digest(&bytes(vec![1, 2])).unwrap(),
        run_input_digest(&bytes(vec![1, 3])).unwrap()
    );

    let encoded = |codec: &str| {
        RuntimeInput::NewValue(LogicalValue::Encoded(EncodedValue {
            codec: codec.into(),
            body: EncodedValueBody::InlineBytes(b"42".to_vec()),
            media_type: None,
            schema_uri: None,
        }))
    };
    assert_ne!(
        run_input_digest(&encoded("json")).unwrap(),
        run_input_digest(&encoded("bytes")).unwrap()
    );
}

#[test]
fn run_id_and_control_validation_is_bounded() {
    let run_id = Uuid::new_v4();
    assert!(validate_run_ids(&[run_id]).is_ok());
    assert!(validate_run_ids(&[run_id, run_id]).is_err());
    assert!(validate_idempotency_key("sample:1").is_ok());
    assert!(validate_idempotency_key(" ").is_err());
    assert!(validate_node_ids(&["node".to_string()]).is_ok());
    assert!(validate_node_ids(&[]).is_err());
}

#[test]
fn event_watch_scope_is_limited_to_ten_runs() {
    let query = |count| EventWatchQuery {
        run_ids: (0..count).map(|_| Uuid::new_v4()).collect(),
        event_types: Vec::new(),
        event_name: None,
        node_id: None,
        start: EventWatchStart::Latest,
    };
    assert!(validate_event_watch_query(&query(10)).is_ok());
    let error = validate_event_watch_query(&query(11)).expect_err("eleven runs");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::ResourceExhausted
    );
    assert_eq!(error.failure.code, "watch_run_id_limit_exceeded");
    assert!(!error.failure.retryable);
}

#[test]
fn launch_digest_preserves_ordered_values_and_profile_intent() {
    let source = RequestedRunSource::PublishedCommit {
        repo_url: "https://example.com/repo.git".to_string(),
        commit_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
    };
    let first = LaunchRunRequest {
        requested_lab_id: Some(Uuid::new_v4()),
        workflow_key: "workflow:score".to_string(),
        source: source.clone(),
        inputs: BTreeMap::from([(
            "candidate".to_string(),
            RuntimeInput::NewValue(logical_object(&[
                ("b", LogicalValue::Integer("2".to_string())),
                ("a", LogicalValue::Integer("1".to_string())),
            ])),
        )]),
        profile: RunProfileSelection::Default,
        idempotency_key: "eval:1".to_string(),
        name: None,
        provenance: Default::default(),
    };
    let reordered = LaunchRunRequest {
        requested_lab_id: Some(Uuid::new_v4()),
        workflow_key: first.workflow_key.clone(),
        source,
        inputs: BTreeMap::from([(
            "candidate".to_string(),
            RuntimeInput::NewValue(logical_object(&[
                ("a", LogicalValue::Integer("1".to_string())),
                ("b", LogicalValue::Integer("2".to_string())),
            ])),
        )]),
        profile: RunProfileSelection::Default,
        idempotency_key: "different-key".to_string(),
        name: None,
        provenance: Default::default(),
    };
    assert_ne!(
        launch_request_digest(&first, false).expect("digest"),
        launch_request_digest(&reordered, false).expect("digest")
    );

    let no_profile = LaunchRunRequest {
        profile: RunProfileSelection::None,
        ..reordered
    };
    assert_ne!(
        launch_request_digest(&first, false).expect("digest"),
        launch_request_digest(&no_profile, false).expect("digest")
    );
}

#[test]
fn launch_digest_preserves_arbitrary_size_integer_identity() {
    let request = |integer: &str| LaunchRunRequest {
        requested_lab_id: Some(Uuid::new_v4()),
        workflow_key: "workflow:score".to_string(),
        source: RequestedRunSource::PublishedCommit {
            repo_url: "https://example.com/repo.git".to_string(),
            commit_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
        },
        inputs: BTreeMap::from([(
            "candidate".to_string(),
            RuntimeInput::NewValue(logical_object(&[(
                "integer",
                LogicalValue::Integer(integer.to_string()),
            )])),
        )]),
        profile: RunProfileSelection::Default,
        idempotency_key: "eval:large-integer".to_string(),
        name: None,
        provenance: Default::default(),
    };
    let first = "100000000000000000000000000000000000000000000000000000000000000000123";
    let second = "100000000000000000000000000000000000000000000000000000000000000000124";
    assert_ne!(
        launch_request_digest(&request(first), false).expect("first digest"),
        launch_request_digest(&request(second), false).expect("second digest"),
    );
}

#[test]
fn launch_digest_distinguishes_artifact_refs_from_marker_shaped_objects() {
    let artifact_id = Uuid::new_v4().to_string();
    let request = |value| LaunchRunRequest {
        requested_lab_id: Some(Uuid::new_v4()),
        workflow_key: "workflow:score".to_string(),
        source: RequestedRunSource::PublishedCommit {
            repo_url: "https://example.com/repo.git".to_string(),
            commit_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
        },
        inputs: BTreeMap::from([("candidate".to_string(), RuntimeInput::NewValue(value))]),
        profile: RunProfileSelection::Default,
        idempotency_key: "eval:artifact-identity".to_string(),
        name: None,
        provenance: Default::default(),
    };
    let artifact = request(LogicalValue::ArtifactRef(ArtifactRef {
        artifact_id: artifact_id.clone(),
        name: None,
        external_uri: None,
        content: None,
    }));
    let marker_shaped_object = request(logical_object(&[
        ("__artifact_ref__", LogicalValue::Bool(true)),
        ("artifact_id", LogicalValue::String(artifact_id)),
    ]));

    assert_ne!(
        launch_request_digest(&artifact, false).expect("artifact digest"),
        launch_request_digest(&marker_shaped_object, false).expect("object digest"),
    );
}

#[test]
fn new_run_values_normalize_artifact_identity_once_in_the_native_owner() {
    let artifact_id = Uuid::new_v4();
    let input = crate::run_api::application::new_run_input_value(
        LogicalValue::List(vec![LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: artifact_id.to_string().to_uppercase(),
            name: Some("model".to_string()),
            external_uri: None,
            content: None,
        })]),
        "inputs.candidate",
    )
    .expect("valid nested artifact reference");

    let RuntimeInput::NewValue(LogicalValue::List(values)) = input else {
        panic!("expected one new list value")
    };
    let LogicalValue::ArtifactRef(reference) = &values[0] else {
        panic!("expected nested artifact reference")
    };
    assert_eq!(reference.artifact_id, artifact_id.to_string());
}

#[test]
fn grpc_and_browser_proto_json_inputs_converge_on_one_ordered_native_value() {
    let output_id = Uuid::new_v4();
    let integer = "100000000000000000000000000000000000000000000000000000000000000000123";
    let proto_value = value_pb::Value {
        kind: Some(value_pb::value::Kind::ObjectValue(value_pb::ObjectValue {
            fields: vec![
                value_pb::ObjectField {
                    name: "z".to_string(),
                    value: Some(value_pb::Value {
                        kind: Some(value_pb::value::Kind::IntegerDecimal(integer.to_string())),
                    }),
                },
                value_pb::ObjectField {
                    name: "a".to_string(),
                    value: Some(value_pb::Value {
                        kind: Some(value_pb::value::Kind::StringValue("tail".to_string())),
                    }),
                },
            ],
        })),
    };
    let grpc = crate::run_api::wire::decode_named_runtime_inputs(vec![
        execution_pb::NamedRuntimeInput {
            name: "candidate".to_string(),
            value: Some(execution_pb::RuntimeInput {
                source: Some(execution_pb::runtime_input::Source::Object(
                    execution_pb::RuntimeInputObject {
                        fields: vec![
                            execution_pb::NamedRuntimeInput {
                                name: "literal".to_string(),
                                value: Some(execution_pb::RuntimeInput {
                                    source: Some(
                                        execution_pb::runtime_input::Source::NewValue(proto_value),
                                    ),
                                }),
                            },
                            execution_pb::NamedRuntimeInput {
                                name: "nested".to_string(),
                                value: Some(execution_pb::RuntimeInput {
                                    source: Some(execution_pb::runtime_input::Source::List(
                                        execution_pb::RuntimeInputList {
                                            items: vec![execution_pb::RuntimeInput {
                                                source: Some(
                                                    execution_pb::runtime_input::Source::ExecutionOutputId(
                                                        output_id.to_string(),
                                                    ),
                                                ),
                                            }],
                                        },
                                    )),
                                }),
                            },
                        ],
                    },
                )),
            }),
        },
    ])
    .expect("gRPC RuntimeInput");
    let browser =
        crate::runs_browser::create::runtime_inputs::decode_run_inputs(&serde_json::json!({
            "inputs": {
                "candidate": {"object": {"fields": [
                    {"name": "literal", "value": {"newValue": {"objectValue": {"fields": [
                        {"name": "z", "value": {"integerDecimal": integer}},
                        {"name": "a", "value": {"stringValue": "tail"}}
                    ]}}}},
                    {"name": "nested", "value": {"list": {"items": [
                        {"executionOutputId": output_id}
                    ]}}}
                ]}}
            }
        }))
        .expect("browser RuntimeInput ProtoJSON");

    assert_eq!(browser, grpc);
    let RuntimeInput::Object(fields) = &browser["candidate"] else {
        panic!("candidate must be an ordered RuntimeInput object")
    };
    assert_eq!(fields[0].0, "literal");
    let RuntimeInput::NewValue(LogicalValue::Object(logical_fields)) = &fields[0].1 else {
        panic!("literal must be an ordered logical object")
    };
    assert_eq!(logical_fields[0].name, "z");
    assert_eq!(logical_fields[1].name, "a");
}

#[test]
fn browser_and_grpc_launches_share_profile_identity_for_all_four_states() {
    let profile_id = Uuid::new_v4();
    let inline = serde_json::json!({
        "config": {"overrides": []},
        "execution": {"defaults": {}, "overrides": []},
        "gate_policy": {"gates": []},
    });
    let cases = [
        (None, RunProfileSelection::Default),
        (Some(Value::Null), RunProfileSelection::None),
        (
            Some(serde_json::json!({
                "source": "saved",
                "profile_id": profile_id,
            })),
            RunProfileSelection::Saved {
                profile_id,
                overrides: None,
            },
        ),
        (
            Some(serde_json::json!({
                "source": "inline",
                "document": {},
            })),
            RunProfileSelection::Inline {
                spec: serde_json::from_value(inline).expect("inline document"),
            },
        ),
    ];

    for (browser_profile, grpc_profile) in cases {
        let mut browser_body = serde_json::json!({
            "idempotency_key": "browser-key",
            "workflow": {
                "workflow_key": "workflow:score",
                "repo_url": "git@github.com:Athena-Labs/example.git",
                "branch_name": "main",
            },
            "inputs": {"candidate": {"newValue": {"objectValue": {"fields": [{
                "name": "value",
                "value": {"integerDecimal": "7"}
            }]}}}},
        });
        if let Some(profile) = browser_profile {
            browser_body["run_profile"] = profile;
        }
        let browser = browser_launch_identity(&browser_body).expect("browser identity");
        let grpc = LaunchRunRequest {
            requested_lab_id: Some(Uuid::new_v4()),
            workflow_key: "workflow:score".to_string(),
            source: RequestedRunSource::PublishedBranch {
                repo_url: "https://github.com/Athena-Labs/example.git".to_string(),
                branch_name: "main".to_string(),
            },
            inputs: BTreeMap::from([(
                "candidate".to_string(),
                RuntimeInput::NewValue(logical_object(&[(
                    "value",
                    LogicalValue::Integer("7".to_string()),
                )])),
            )]),
            profile: grpc_profile,
            idempotency_key: "grpc-key".to_string(),
            name: None,
            provenance: Default::default(),
        };
        assert_eq!(
            browser.request_digest,
            launch_request_digest(&grpc, false).expect("gRPC identity")
        );
    }
}

#[test]
fn browser_and_grpc_launches_share_direct_and_output_reference_identity() {
    let artifact_id = Uuid::new_v4();
    let artifact_output_id = Uuid::new_v4();
    let data_output_id = Uuid::new_v4();
    let browser_body = serde_json::json!({
        "idempotency_key": "browser-key",
        "workflow": {
            "workflow_key": "workflow:score",
            "repo_url": "https://github.com/Athena-Labs/example.git",
            "branch_name": "main",
        },
        "inputs": {
            "direct": {"newValue": {"artifactRef": {
                "artifactId": artifact_id,
                "name": "report",
                "externalUri": "s3://results/report"
            }}},
            "artifact_output": {"executionOutputId": artifact_output_id},
            "data_output": {"executionOutputId": data_output_id},
        },
    });
    let browser = browser_launch_identity(&browser_body).expect("browser identity");
    let grpc = LaunchRunRequest {
        requested_lab_id: Some(Uuid::new_v4()),
        workflow_key: "workflow:score".to_string(),
        source: RequestedRunSource::PublishedBranch {
            repo_url: "https://github.com/Athena-Labs/example.git".to_string(),
            branch_name: "main".to_string(),
        },
        inputs: BTreeMap::from([
            (
                "direct".to_string(),
                RuntimeInput::NewValue(LogicalValue::ArtifactRef(ArtifactRef {
                    artifact_id: artifact_id.to_string(),
                    name: Some("report".to_string()),
                    external_uri: Some("s3://results/report".to_string()),
                    content: None,
                })),
            ),
            (
                "artifact_output".to_string(),
                RuntimeInput::ExistingExecutionOutput(artifact_output_id),
            ),
            (
                "data_output".to_string(),
                RuntimeInput::ExistingExecutionOutput(data_output_id),
            ),
        ]),
        profile: RunProfileSelection::Default,
        idempotency_key: "grpc-key".to_string(),
        name: None,
        provenance: Default::default(),
    };
    assert_eq!(
        browser.request_digest,
        launch_request_digest(&grpc, false).expect("gRPC identity")
    );
}

#[test]
fn new_run_values_accept_upload_ids_and_reject_attached_artifact_content() {
    let blob = BlobRef {
        blob_id: Uuid::new_v4().to_string(),
        content_digest: "a".repeat(64),
        size_bytes: 7,
        media_type: None,
        codec: Some("pickle".into()),
    };
    assert!(crate::run_api::application::new_run_input_value(
        LogicalValue::BlobRef(blob.clone()),
        "inputs.value"
    )
    .is_ok());
    let inline = LogicalValue::InlineBytes(InlineBytes {
        data: vec![0, 1, 2],
        media_type: None,
    });
    assert_eq!(
        new_run_input_value(inline.clone(), "inputs.value").unwrap(),
        RuntimeInput::NewValue(inline)
    );
    for codec in ["bytes", "json", "pickle"] {
        let encoded = LogicalValue::Encoded(EncodedValue {
            codec: codec.into(),
            body: EncodedValueBody::InlineBytes(vec![1, 2]),
            media_type: None,
            schema_uri: None,
        });
        assert_eq!(
            new_run_input_value(encoded.clone(), "inputs.value").unwrap(),
            RuntimeInput::NewValue(encoded)
        );
    }
    assert!(new_run_input_value(
        LogicalValue::Encoded(EncodedValue {
            codec: "unknown".into(),
            body: EncodedValueBody::InlineBytes(vec![1]),
            media_type: None,
            schema_uri: None,
        }),
        "inputs.value"
    )
    .is_err());
    assert!(new_run_input_value(
        LogicalValue::Encoded(EncodedValue {
            codec: "pickle".into(),
            body: EncodedValueBody::Blob(blob.clone()),
            media_type: None,
            schema_uri: None,
        }),
        "inputs.value"
    )
    .is_err());
    let mut unstaged = blob.clone();
    unstaged.blob_id = format!("sha256:{}", unstaged.content_digest);
    assert!(new_run_input_value(LogicalValue::BlobRef(unstaged), "inputs.value").is_err());
    assert!(crate::run_api::application::new_run_input_value(
        LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: Uuid::new_v4().to_string(),
            name: None,
            external_uri: None,
            content: Some(blob),
        }),
        "inputs.value",
    )
    .is_err());
}

#[test]
fn deleted_launch_replay_maps_to_typed_not_found() {
    let error = ApplicationError::known_from_store_error(StoreError::coded_conflict(
        StoreConflictKind::RunLaunchDeleted,
    ));
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
    assert_eq!(error.failure.code, "run_launch_deleted");
}

#[test]
fn managed_agent_launch_populates_session_and_transcript_provenance() {
    let lab_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let caller = RunCaller::ManagedAgent(Box::new(crate::auth::ManagedAgentCaller {
        agent_id,
        session_id,
        lab_id,
        owner_user_id: Uuid::new_v4(),
    }));
    let mut provenance = LaunchProvenance::default();
    apply_caller_launch_provenance(&caller, &mut provenance).unwrap();
    assert_eq!(provenance.session_id, Some(session_id));
    assert_eq!(provenance.transcript_id, Some(agent_id));

    let mut wrong_session = LaunchProvenance {
        session_id: Some(Uuid::new_v4()),
        ..Default::default()
    };
    assert!(apply_caller_launch_provenance(&caller, &mut wrong_session).is_err());

    let mut wrong_transcript = LaunchProvenance {
        transcript_id: Some(Uuid::new_v4()),
        ..Default::default()
    };
    assert!(apply_caller_launch_provenance(&caller, &mut wrong_transcript).is_err());
}
