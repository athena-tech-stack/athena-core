use super::*;
use crate::discovery::AttachmentDiscoveryReadPolicy;
use crate::run_api::launch::profiles::RunProfileWakeTarget;
use crate::run_api::LaunchProvenance;
use crate::run_api::RuntimeInput;
use crate::runs_browser::create::{
    preview::{preview_effective_cache_key, preview_nodes},
    request::decode_launch_request,
    runtime_inputs::decode_run_inputs,
};
use athena_core_control::logical_value::{
    BlobRef, EncodedValue, EncodedValueBody, InlineBytes, LogicalValue,
};
use athena_core_control::workflow_model::{
    executable::ExecutableNodeKind, executable_test_support as xt,
};
use athena_core_control::workflow_model::{
    CallNode, CallSource, WorkflowInterface, WorkflowIr, WorkflowNode, WorkflowNodeKind,
    WorkflowSpec, WorkflowValidationMode,
};
use athena_core_control_service::store::session_attachments::surface_availability::{
    PreviewAvailability, RunAvailability, RunPinningReason, SurfaceAvailabilityDecision,
    SurfaceBlockReason, SurfaceFacts, SurfaceLifecycle,
};
use athena_core_control_service::store::PreparedRunLaunchCommand;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

fn decision(lifecycle: SurfaceLifecycle) -> SurfaceAvailabilityDecision {
    let head_sha = if lifecycle == SurfaceLifecycle::Unpublished {
        "unpublished-a"
    } else {
        "published-a"
    };
    SurfaceAvailabilityDecision::derive(SurfaceFacts {
        lifecycle,
        preparation_failed: false,
        worktree_path: Some("/tmp/worktree".to_string()),
        branch_name: Some("session/branch".to_string()),
        attachment_seed_branch_name: Some("seed/branch".to_string()),
        initial_seed_commit_sha: None,
        default_branch_name: "main".to_string(),
        head_sha: Some(head_sha.to_string()),
        published_head_sha: Some("published-a".to_string()),
        is_dirty: lifecycle == SurfaceLifecycle::Dirty,
    })
}

#[test]
fn launch_inputs_compile_native_logical_values() {
    let hydrated = HashMap::new();
    assert!(launch_inputs_with_outputs(&BTreeMap::new(), &hydrated)
        .unwrap()
        .is_empty());
    let admitted = BTreeMap::from([(
        "epochs".to_string(),
        RuntimeInput::NewValue(LogicalValue::Integer("3".to_string())),
    )]);
    let inputs = launch_inputs_with_outputs(&admitted, &hydrated).unwrap();
    assert_eq!(inputs.values[0].name, "epochs");
    assert_eq!(
        inputs.values[0].value,
        athena_core_control::logical_value::LogicalValue::Integer("3".to_string())
    );
}

#[test]
fn launch_inputs_preserve_inline_bytes_without_upload_lineage() {
    let value = LogicalValue::List(vec![
        LogicalValue::InlineBytes(InlineBytes {
            data: vec![0, 1, 2],
            media_type: None,
        }),
        LogicalValue::Encoded(EncodedValue {
            codec: "bytes".into(),
            body: EncodedValueBody::InlineBytes(vec![3, 4]),
            media_type: None,
            schema_uri: None,
        }),
    ]);
    let inputs = launch_inputs_with_outputs(
        &BTreeMap::from([("payload".into(), RuntimeInput::NewValue(value.clone()))]),
        &HashMap::new(),
    )
    .unwrap();
    assert_eq!(inputs.values[0].value, value);
    assert!(inputs.input_lineage.is_empty());
}

#[test]
fn launch_output_references_preserve_nested_values_and_pin_the_owner_once() {
    let output_id = Uuid::new_v4();
    let value = LogicalValue::List(vec![
        LogicalValue::BlobRef(BlobRef {
            blob_id: format!("sha256:{}", "ab".repeat(32)),
            content_digest: "ab".repeat(32),
            size_bytes: 7,
            media_type: None,
            codec: Some("pickle".into()),
        }),
        LogicalValue::Object(vec![ObjectField {
            name: "__data_ref__".into(),
            value: LogicalValue::Bool(true),
        }]),
    ]);
    let outputs = HashMap::from([(output_id, value.clone())]);
    let inputs = launch_inputs_with_outputs(
        &BTreeMap::from([(
            "payload".into(),
            RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(output_id)]),
        )]),
        &outputs,
    )
    .unwrap();
    assert_eq!(inputs.values[0].value, LogicalValue::List(vec![value]));
    assert_eq!(inputs.input_lineage.len(), 1);
    assert_eq!(inputs.input_lineage[0].input_path, "/payload/0");
    assert_eq!(
        inputs.input_lineage[0].source_execution_output_id,
        Some(output_id)
    );
}

#[test]
fn launch_profile_selection_preserves_default_none_and_explicit() {
    assert_eq!(
        launch_profile_selection(&json!({})).unwrap(),
        RunProfileSelection::Default
    );
    assert_eq!(
        launch_profile_selection(&json!({"run_profile": null})).unwrap(),
        RunProfileSelection::None
    );
    let profile = json!({"run_profile": {"source": "inline", "document": {}}});
    assert_eq!(
        launch_profile_selection(&profile).unwrap(),
        RunProfileSelection::Inline { spec: json!({"config":{"overrides":[]},"execution":{"defaults":{},"overrides":[]},"gate_policy":{"gates":[]}}).as_object().unwrap().clone() }
    );
    assert!(launch_profile_selection(&json!({"run_profile": []})).is_err());
    assert!(launch_profile_selection(&json!({"gates": []})).is_err());
}

fn browser_launch_body(idempotency_key: &str) -> Value {
    json!({
        "idempotency_key": idempotency_key,
        "workflow": {
            "repo_url": "https://example.com/acme/project.git",
            "branch_name": "main",
            "workflow_key": "workflows/train.py:run",
        },
        "name": " training run ",
        "launch_transcript_id": "11111111-2222-3333-4444-555555555555",
        "inputs": {
            "nested": {"object": {"fields": [
                {"name": "z", "value": {"newValue": {"integerDecimal": "2"}}},
                {"name": "a", "value": {"newValue": {"integerDecimal": "1"}}}
            ]}},
            "epochs": {"newValue": {"integerDecimal": "3"}},
        },
    })
}

fn decoded_browser_launch_command(
    body: &Value,
    operation: BrowserRunLaunchOperation,
) -> Result<PreparedRunLaunchCommand, ApplicationError> {
    let inputs = decode_run_inputs(body)?;
    browser_launch_command(body, operation, &inputs, None)
}

#[test]
fn browser_launch_identity_preserves_ordered_object_fields() {
    let first = decoded_browser_launch_command(
        &browser_launch_body("launch-one"),
        BrowserRunLaunchOperation::Create,
    )
    .expect("first launch command");
    let reordered = json!({
        "inputs": {
            "epochs": {"newValue": {"integerDecimal": "3"}},
            "nested": {"object": {"fields": [
                {"name": "a", "value": {"newValue": {"integerDecimal": "1"}}},
                {"name": "z", "value": {"newValue": {"integerDecimal": "2"}}}
            ]}},
        },
        "launch_transcript_id": "11111111-2222-3333-4444-555555555555",
        "name": "training run",
        "workflow": {
            "workflow_key": "workflows/train.py:run",
            "branch_name": "main",
            "repo_url": "https://example.com/acme/project.git",
        },
        "idempotency_key": "launch-two",
    });
    let second = decoded_browser_launch_command(&reordered, BrowserRunLaunchOperation::Create)
        .expect("reordered launch command");

    assert_ne!(first.request_digest, second.request_digest);
    assert_eq!(first.idempotency_key, "launch-one");
    assert_eq!(second.idempotency_key, "launch-two");
}

#[test]
fn browser_launch_identity_distinguishes_every_semantic_launch_choice() {
    let base = browser_launch_body("same-key");
    let create = decoded_browser_launch_command(&base, BrowserRunLaunchOperation::Create)
        .expect("create launch command");
    let prepare = decoded_browser_launch_command(&base, BrowserRunLaunchOperation::PrepareAndStart)
        .expect("prepare launch command");
    assert_eq!(create.request_digest, prepare.request_digest);

    let mut upload = base.clone();
    upload["upload_code_bundle"] = json!(false);
    let prepare_digest = |body: &Value| {
        decoded_browser_launch_command(body, BrowserRunLaunchOperation::PrepareAndStart)
            .unwrap()
            .request_digest
    };
    assert_eq!(prepare.request_digest, prepare_digest(&upload));
    upload["upload_code_bundle"] = json!(true);
    assert_ne!(prepare.request_digest, prepare_digest(&upload));

    let omitted_profile = create.request_digest;
    let mut no_profile = base.clone();
    no_profile["run_profile"] = Value::Null;
    let no_profile = decoded_browser_launch_command(&no_profile, BrowserRunLaunchOperation::Create)
        .expect("explicit no-profile launch command");
    assert_ne!(omitted_profile, no_profile.request_digest);

    let mut explicit_profile = base.clone();
    explicit_profile["run_profile"] = json!({
        "source": "inline",
        "document": {"gatePolicy": {"gates": []}},
    });
    let explicit_profile =
        decoded_browser_launch_command(&explicit_profile, BrowserRunLaunchOperation::Create)
            .expect("explicit profile launch command");
    assert_ne!(omitted_profile, explicit_profile.request_digest);
    assert_ne!(no_profile.request_digest, explicit_profile.request_digest);

    let mut changed_inputs = base;
    changed_inputs["inputs"]["epochs"]["newValue"]["integerDecimal"] = json!("4");
    let changed_inputs =
        decoded_browser_launch_command(&changed_inputs, BrowserRunLaunchOperation::Create)
            .expect("changed-input launch command");
    assert_ne!(omitted_profile, changed_inputs.request_digest);
}

#[test]
fn browser_launch_identity_binds_the_authorized_session_without_a_transcript() {
    let mut body = browser_launch_body("same-key");
    body.as_object_mut().unwrap().remove("launch_transcript_id");
    let inputs = decode_run_inputs(&body).expect("decode launch inputs");
    let session_a = Uuid::new_v4();
    let session_b = Uuid::new_v4();

    for profile in [None, Some(Value::Null)] {
        let mut body = body.clone();
        if let Some(profile) = profile {
            body["run_profile"] = profile;
        }
        for operation in [
            BrowserRunLaunchOperation::Create,
            BrowserRunLaunchOperation::PrepareAndStart,
        ] {
            let command = |session_id| {
                browser_launch_command(&body, operation, &inputs, session_id)
                    .expect("published launch without a transcript")
            };
            let first = command(Some(session_a));
            let retry = command(Some(session_a));
            let different_session = command(Some(session_b));
            let sessionless = command(None);

            assert_eq!(first.request_digest, retry.request_digest);
            assert_eq!(first.idempotency_key, different_session.idempotency_key);
            assert_ne!(first.request_digest, different_session.request_digest);
            assert_ne!(first.request_digest, sessionless.request_digest);
        }
    }
}

#[test]
fn browser_launch_identity_requires_a_valid_client_intent_key() {
    for invalid in [None, Some(""), Some(" surrounded "), Some("contains\0nul")] {
        let mut body = browser_launch_body("valid");
        match invalid {
            Some(value) => body["idempotency_key"] = json!(value),
            None => {
                body.as_object_mut()
                    .expect("launch object")
                    .remove("idempotency_key");
            }
        }
        assert!(decoded_browser_launch_command(&body, BrowserRunLaunchOperation::Create).is_err());
    }
    let mut too_long = browser_launch_body("valid");
    too_long["idempotency_key"] = json!("x".repeat(256));
    assert!(decoded_browser_launch_command(&too_long, BrowserRunLaunchOperation::Create).is_err());
}

#[test]
fn browser_launch_identity_uses_the_exact_decoded_inputs() {
    let mut omitted = browser_launch_body("omitted-inputs");
    omitted
        .as_object_mut()
        .expect("launch body")
        .remove("inputs");
    decoded_browser_launch_command(&omitted, BrowserRunLaunchOperation::Create)
        .expect("omitted inputs are an empty semantic input object");

    for malformed in [Value::Null, json!([]), json!(1)] {
        let mut body = browser_launch_body("malformed-inputs");
        body["inputs"] = malformed;
        assert!(decoded_browser_launch_command(&body, BrowserRunLaunchOperation::Create).is_err());
    }
}

#[test]
fn session_launch_tools_share_exact_current_transcript_and_profile_selection() {
    let transcript_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let command_id = Uuid::new_v4();
    let mut body = browser_launch_body("session-call");
    body.as_object_mut().unwrap().remove("launch_transcript_id");
    body.as_object_mut().unwrap().remove("inputs");
    body.as_object_mut().unwrap().remove("idempotency_key");
    for selection in [
        None,
        Some(Value::Null),
        Some(json!({"source":"inline","document":{}})),
    ] {
        let mut body = body.clone();
        if let Some(selection) = selection.clone() {
            body["run_profile"] = selection;
        }
        let request = decode_launch_request(
            &body,
            decode_run_inputs(&body).unwrap(),
            None,
            LaunchProvenance {
                session_id: Some(session_id),
                transcript_id: Some(transcript_id),
                ..Default::default()
            },
            Some(format!("session-tool:{command_id}")),
        )
        .unwrap();
        assert_eq!(request.provenance.session_id, Some(session_id));
        assert_eq!(request.provenance.transcript_id, Some(transcript_id));
        assert_eq!(
            request.idempotency_key,
            format!("session-tool:{command_id}")
        );
        assert_eq!(
            request.profile,
            profiles::request_selection(selection.as_ref()).unwrap()
        );
    }
}

#[test]
fn prepared_gates_preserve_composed_actions_budget_and_private_targets() {
    let transcript_id = uuid::Uuid::new_v4();
    let payload = {
        let mut plan = xt::workflow(std::collections::BTreeMap::new());
        plan.launch_snapshot = serde_json::json!({
            "run_profile": {
                "gate_policy": {
                    "gates": [{
                        "name": "review_failure",
                        "description": "Pause and inspect.",
                        "predicate": {"type": "run_status", "status": "failed"},
                        "budget": null,
                        "actions": [
                            {"action": "pause", "action_params": {}},
                            {
                                "action": "wake",
                                "action_params": {"context": "Inspect the failure."}
                            }
                        ]
                    }]
                }
            }
        })
        .as_object()
        .unwrap()
        .clone();
        plan
    };

    let gates = compiled_launch_gates(
        &payload,
        &[RunProfileWakeTarget {
            gate_index: 0,
            action_index: 1,
            mode: crate::run_api::launch::profiles::RunProfileWakeTargetMode::Exact,
            transcript_id: Some(transcript_id),
            model_selector: None,
            authority: None,
            model_route_id: None,
        }],
    )
    .unwrap();

    assert_eq!(gates.len(), 1);
    assert_eq!(gates[0].actions.len(), 2);
    assert_eq!(gates[0].budget, None);
    assert_eq!(gates[0].wake_targets[0].action_index, 1);
    assert_eq!(
        gates[0].wake_targets[0].mode,
        athena_core_control_service::store::GateWakeTargetMode::Exact
    );
    assert_eq!(gates[0].wake_targets[0].transcript_id, Some(transcript_id));
}

#[test]
fn preview_cache_identity_matches_the_runtime_materialized_identity() {
    let node = {
        let mut node = xt::leaf("target");
        node.code_ref = serde_json::from_value(serde_json::json!({
            "repo_url": "https://github.com/athena/example.git",
            "commit_sha": "abc123"
        }))
        .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.config = serde_json::json!({"batch_size": 8})
                .as_object()
                .unwrap()
                .clone();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node
    };
    let worker_inputs = json!({
        "threshold": RuntimeInput::NewValue(LogicalValue::integer("7").unwrap()),
        "artifact": RuntimeInput::NewValue(LogicalValue::ArtifactRef(athena_core_control::logical_value::ArtifactRef {
            artifact_id: Uuid::new_v4().to_string(), name: None, external_uri: None, content: None,
        }))
    });
    let worker_inputs = worker_inputs.as_object().expect("worker inputs");
    let dependency_node_ids = vec!["upstream".to_string()];
    let cache_keys = BTreeMap::from([("upstream".to_string(), Some("upstream-key".to_string()))]);

    let preview = preview_effective_cache_key(
        &node,
        Some(worker_inputs),
        &dependency_node_ids,
        &cache_keys,
    )
    .expect("valid preview cache identity")
    .expect("known preview cache identity");
    let runtime = athena_core_control::materialized_effective_cache_key(
        &node,
        Some(&Value::Object(worker_inputs.clone())),
        &dependency_node_ids,
        &[athena_core_control::EffectiveCacheDependencyAttemptState {
            node_id: "upstream".to_string(),
            effective_cache_key: Some("upstream-key".to_string()),
        }],
        &[],
    )
    .unwrap();

    assert_eq!(preview, runtime);
}

#[test]
fn preview_cache_identity_matches_runtime_for_a_known_keyless_dependency() {
    let node = {
        let mut node = xt::leaf("target");
        node.code_ref =
            serde_json::from_value(serde_json::json!({"repo_url": "repo", "commit_sha": "sha"}))
                .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.config = serde_json::json!({}).as_object().unwrap().clone();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node
    };
    let worker_inputs = json!({}).as_object().cloned().expect("worker inputs");
    let dependency_node_ids = vec!["skipped".to_string()];
    let cache_keys = BTreeMap::from([("skipped".to_string(), None)]);

    let preview = preview_effective_cache_key(
        &node,
        Some(&worker_inputs),
        &dependency_node_ids,
        &cache_keys,
    )
    .expect("valid keyless dependency")
    .expect("known keyless dependency");
    let runtime = athena_core_control::materialized_effective_cache_key(
        &node,
        Some(&Value::Object(worker_inputs)),
        &dependency_node_ids,
        &[athena_core_control::EffectiveCacheDependencyAttemptState {
            node_id: "skipped".to_string(),
            effective_cache_key: None,
        }],
        &[],
    )
    .unwrap();

    assert_eq!(preview, runtime);
}

#[test]
fn preview_cache_identity_is_indeterminate_until_all_inputs_are_known() {
    let node = {
        let mut node = xt::leaf("target");
        node.code_ref =
            serde_json::from_value(serde_json::json!({"repo_url": "repo", "commit_sha": "sha"}))
                .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.config = serde_json::json!({}).as_object().unwrap().clone();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node
    };
    let worker_inputs = json!({}).as_object().cloned().expect("worker inputs");
    let dependency_node_ids = vec!["upstream".to_string()];

    assert!(
        preview_effective_cache_key(&node, None, &dependency_node_ids, &BTreeMap::new(),)
            .unwrap()
            .is_none()
    );
    assert!(preview_effective_cache_key(
        &node,
        Some(&worker_inputs),
        &dependency_node_ids,
        &BTreeMap::new(),
    )
    .unwrap()
    .is_none());
}

#[tokio::test]
async fn output_dependent_preview_preserves_policy_and_defers_cache_choice() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://unused:unused@127.0.0.1/unused")
        .expect("lazy pool");
    let store = athena_core_control_service::store::PgCoreControlStore::new(pool);
    let workflow_spec = WorkflowSpec {
        interface: WorkflowInterface {
            inputs: Vec::new(),
            outputs: Vec::new(),
        },
        ir: WorkflowIr {
            nodes: vec![WorkflowNode {
                id: "target".to_string(),
                label: "Target".to_string(),
                kind: WorkflowNodeKind::Call(CallNode {
                    source: CallSource::Block("blocks/target.py:target".to_string()),
                    code_selector: None,
                    allow_failure: false,
                }),
                inputs: Vec::new(),
            }],
            outputs: Vec::new(),
        },
    }
    .to_storage_json(WorkflowValidationMode::Complete)
    .expect("canonical WorkflowSpec storage projection");
    for (mode, resolution, reason) in [
        (
            "cache",
            "indeterminate",
            "cache identity depends on runtime values",
        ),
        ("execute", "executed", "forced execute"),
    ] {
        let payload = {
            let mut plan = xt::workflow(std::collections::BTreeMap::from([("target".into(), {
                let mut node = {
                    let mut node = xt::leaf("target");
                    node.input_exprs = std::collections::BTreeMap::from([(
                        "input".into(),
                        athena_core_control::workflow_model::ValueExpression::OutputReference {
                            node_id: "runtime-upstream".into(),
                            output_name: "result".into(),
                        },
                    )]);
                    node.policy =
                        xt::policy(serde_json::json!({"resolution_policy": {"mode": mode}}));
                    node.code_ref = serde_json::from_value(
                        serde_json::json!({"repo_url": "repo", "commit_sha": "sha"}),
                    )
                    .unwrap();
                    if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                        leaf.config = serde_json::json!({}).as_object().unwrap().clone();
                    }
                    for ancestor in &mut node.expansion_ancestry {
                        ancestor.repo_url = node.code_ref.repo_url.clone();
                        ancestor.commit_sha = node.code_ref.commit_sha.clone();
                    }
                    node.expansion_ancestry.last_mut().unwrap().resource_key =
                        node.leaf().unwrap().block_key.clone();
                    node
                };
                node.plan_node_id = "target".into();
                node
            })]));
            plan.input_values = serde_json::json!({}).as_object().unwrap().clone();
            plan.workflow_spec =
                athena_core_control::workflow_model::WorkflowSpec::from_storage_json(
                    &serde_json::json!(workflow_spec),
                    athena_core_control::workflow_model::WorkflowValidationMode::Complete,
                )
                .unwrap();
            plan
        };

        let nodes = preview_nodes(&store, uuid::Uuid::new_v4(), &payload)
            .await
            .expect("output-dependent preview");
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0]["resolution"], resolution, "mode {mode}");
        assert_eq!(nodes[0]["reason"], reason, "mode {mode}");
        assert!(nodes[0].get("source").is_none(), "mode {mode}");
    }
}

#[test]
fn preparation_plan_separates_published_sources_from_exact_mutations() {
    assert_eq!(
        source_preparation_plan(&SourcePinning::Pinned, "published_ref", false).unwrap(),
        SourcePreparationPlan::AlreadyPublished
    );
    let dirty = SourcePinning::Blocked {
        reason: RunPinningReason::DirtyLiveSource,
        message: "commit and publish".to_string(),
    };
    assert_eq!(
        source_preparation_plan(&dirty, "attachment", true).unwrap(),
        SourcePreparationPlan::Attachment { commit_first: true }
    );
    let unpublished = SourcePinning::Blocked {
        reason: RunPinningReason::UnpublishedLiveSource,
        message: "publish".to_string(),
    };
    assert_eq!(
        source_preparation_plan(&unpublished, "attachment", false).unwrap(),
        SourcePreparationPlan::Attachment {
            commit_first: false
        }
    );
    let missing_snapshot = SourcePinning::Blocked {
        reason: RunPinningReason::MissingPublishedSnapshot,
        message: "publish".to_string(),
    };
    assert_eq!(
        source_preparation_plan(&missing_snapshot, "attachment", false).unwrap(),
        SourcePreparationPlan::Attachment {
            commit_first: false
        }
    );
    let unavailable = SourcePinning::Blocked {
        reason: RunPinningReason::PreviewSourceUnavailable,
        message: "reconnect first".to_string(),
    };
    assert_eq!(
        source_preparation_plan(&unavailable, "attachment", false),
        Err("reconnect first".to_string())
    );
}

#[test]
fn run_source_pinning_projects_the_canonical_surface_decision() {
    let ready = decision(SurfaceLifecycle::Ready);
    assert_eq!(
        source_pinning("attachment:a", &ready),
        SourcePinning::Pinned
    );
    assert_eq!(decision_compile_sha(&ready), Some("published-a"));

    for (lifecycle, reason_code) in [
        (SurfaceLifecycle::Dirty, "dirty_live_source"),
        (SurfaceLifecycle::Diverged, "preview_source_unavailable"),
        (SurfaceLifecycle::Error, "preview_source_unavailable"),
    ] {
        let blocked = decision(lifecycle);
        let SourcePinning::Blocked { reason, .. } = source_pinning("attachment:a", &blocked) else {
            panic!("{lifecycle:?} must be blocked");
        };
        assert_eq!(reason.as_str(), reason_code);
        assert!(matches!(blocked.run, RunAvailability::Blocked { .. }));
    }

    let mut missing_published = decision(SurfaceLifecycle::Ready);
    missing_published.run = RunAvailability::Blocked {
        reason: SurfaceBlockReason::MissingPublishedSnapshot,
        message: "missing".to_string(),
    };
    missing_published.preview = PreviewAvailability::Live {
        head_sha: "live-only".to_string(),
        is_dirty: false,
    };
    let SourcePinning::Blocked { reason, .. } = source_pinning("attachment:a", &missing_published)
    else {
        panic!("missing published snapshot must be blocked");
    };
    assert_eq!(reason.as_str(), "missing_published_snapshot");
    assert_eq!(decision_compile_sha(&missing_published), Some("live-only"));
    missing_published.preview = PreviewAvailability::Blocked {
        reason: SurfaceBlockReason::MissingPublishedSnapshot,
    };
    assert_eq!(decision_compile_sha(&missing_published), None);
}

#[test]
fn run_source_create_admission_is_one_shared_conflict_boundary() {
    require_source_create_allowed(
        &SourcePinning::Pinned,
        "Run creation is not allowed for this source",
    )
    .expect("pinned source");

    let blocked = SourcePinning::Blocked {
        reason: RunPinningReason::MissingPublishedSnapshot,
        message: "Publish this source before creating a run.".to_string(),
    };
    let error =
        require_source_create_allowed(&blocked, "Run creation is not allowed for this source")
            .expect_err("unpublished source must be rejected");
    assert_eq!(
        error.application.failure.kind,
        athena_core_control::FailureKind::Conflict,
    );
}

#[test]
fn preview_always_reads_a_projected_source_without_refreshing() {
    for lifecycle in [
        SurfaceLifecycle::Ready,
        SurfaceLifecycle::Dirty,
        SurfaceLifecycle::Unpublished,
        SurfaceLifecycle::Diverged,
        SurfaceLifecycle::PendingInitialization,
        SurfaceLifecycle::HostUnavailable,
        SurfaceLifecycle::Error,
    ] {
        let decision = decision(lifecycle);
        assert_eq!(
            attachment_discovery_read_policy(SourceResolutionIntent::Preview, &decision, true),
            Some(AttachmentDiscoveryReadPolicy::Projected),
        );
        assert_eq!(
            attachment_discovery_read_policy(SourceResolutionIntent::Final, &decision, true),
            None,
        );
        assert_eq!(
            attachment_discovery_read_policy(SourceResolutionIntent::Preview, &decision, false),
            Some(AttachmentDiscoveryReadPolicy::Projected),
        );
    }
}

#[test]
fn preview_compiles_the_live_projection_even_when_the_source_is_already_pinnable() {
    assert!(retain_live_discovery_for_compile(
        SourceResolutionIntent::Preview,
        &SourcePinning::Pinned,
    ));
    assert!(!retain_live_discovery_for_compile(
        SourceResolutionIntent::Prepare,
        &SourcePinning::Pinned,
    ));
}

#[test]
fn preview_keeps_the_discovered_publication_independent_of_the_current_head() {
    for lifecycle in [
        SurfaceLifecycle::Ready,
        SurfaceLifecycle::Dirty,
        SurfaceLifecycle::Unpublished,
        SurfaceLifecycle::HostUnavailable,
    ] {
        let availability = decision(lifecycle);
        let pinning = source_pinning("attachment:a", &availability);
        let revision = published_attachment_revision(
            SourceResolutionIntent::Preview,
            "attachment:a",
            &availability,
            &pinning,
            Some("newer-live-head"),
            "older-discovered-publication",
        )
        .expect("a preview may use an earlier immutable publication");

        // The preview plan must identify the bytes it actually compiled, even
        // when launch readiness independently requires publishing live edits.
        assert_eq!(
            revision,
            AttachmentSourceRevision::Published {
                commit_sha: "older-discovered-publication".to_string(),
            },
        );
        assert_eq!(
            pinning.requires_publish(),
            matches!(
                lifecycle,
                SurfaceLifecycle::Dirty | SurfaceLifecycle::Unpublished
            ),
        );
    }
}

#[test]
fn launch_still_rejects_a_publication_that_does_not_match_its_resolved_source() {
    let availability = decision(SurfaceLifecycle::Ready);
    for intent in [
        SourceResolutionIntent::Prepare,
        SourceResolutionIntent::Final,
    ] {
        let error = published_attachment_revision(
            intent,
            "attachment:a",
            &availability,
            &SourcePinning::Pinned,
            Some("published-a"),
            "older-discovered-publication",
        )
        .expect_err("launch must not admit an earlier preview publication");
        assert_eq!(
            error.application.failure.kind,
            athena_core_control::FailureKind::Conflict,
        );

        assert_eq!(
            published_attachment_revision(
                intent,
                "attachment:a",
                &availability,
                &SourcePinning::Pinned,
                Some("published-a"),
                "published-a",
            )
            .expect("the current immutable source remains runnable"),
            AttachmentSourceRevision::Published {
                commit_sha: "published-a".to_string(),
            },
        );
    }
}

#[test]
fn preparation_keeps_the_observed_head_when_publication_is_required() {
    let availability = decision(SurfaceLifecycle::Dirty);
    let pinning = source_pinning("attachment:a", &availability);
    assert_eq!(
        published_attachment_revision(
            SourceResolutionIntent::Prepare,
            "attachment:a",
            &availability,
            &pinning,
            Some("published-a"),
            "published-a",
        )
        .expect("preparation retains the checkout to publish"),
        AttachmentSourceRevision::Preparing {
            observed_head_sha: "published-a".to_string(),
            is_dirty: true,
        },
    );
}

#[test]
fn prepare_refreshes_only_live_sources_that_require_publication() {
    for lifecycle in [SurfaceLifecycle::Dirty, SurfaceLifecycle::Unpublished] {
        let decision = decision(lifecycle);
        assert_eq!(
            attachment_discovery_read_policy(SourceResolutionIntent::Prepare, &decision, true),
            Some(AttachmentDiscoveryReadPolicy::Fresh),
        );
        assert_eq!(
            attachment_discovery_read_policy(SourceResolutionIntent::Prepare, &decision, false),
            None,
        );
    }
    for lifecycle in [
        SurfaceLifecycle::Ready,
        SurfaceLifecycle::PendingInitialization,
        SurfaceLifecycle::HostUnavailable,
        SurfaceLifecycle::Diverged,
        SurfaceLifecycle::Error,
    ] {
        let decision = decision(lifecycle);
        assert_eq!(
            attachment_discovery_read_policy(SourceResolutionIntent::Prepare, &decision, true),
            None,
        );
        assert_eq!(
            attachment_discovery_read_policy(SourceResolutionIntent::Final, &decision, true),
            None,
        );
    }
}

#[test]
fn direct_launch_reuses_explicit_intent_without_agent_provenance() {
    let mut input = browser_launch_body("external-launch-1");
    input
        .as_object_mut()
        .unwrap()
        .remove("launch_transcript_id");
    input.as_object_mut().unwrap().remove("inputs");
    let request = |command_id| {
        decode_launch_request(
            &input,
            decode_run_inputs(&json!({})).unwrap(),
            None,
            Default::default(),
            Some(format!("session-tool:{command_id}")),
        )
        .unwrap()
    };
    let first = request(Uuid::new_v4());
    let retry = request(Uuid::new_v4());
    assert_eq!(first, retry);
    assert_eq!(first.idempotency_key, "external-launch-1");
    assert!(first.provenance.transcript_id.is_none());
}

#[derive(Clone, Copy)]
enum BrowserRunLaunchOperation {
    Create,
    PrepareAndStart,
}
fn browser_launch_command(
    body: &Value,
    operation: BrowserRunLaunchOperation,
    inputs: &BTreeMap<String, RuntimeInput>,
    session_id: Option<Uuid>,
) -> Result<PreparedRunLaunchCommand, ApplicationError> {
    let request = decode_launch_request(
        body,
        inputs.clone(),
        None,
        LaunchProvenance {
            session_id,
            ..crate::runs_browser::create::request::browser_provenance(body)?
        },
        None,
    )?;
    Ok(super::identity::prepared_launch_command(
        &request,
        &LaunchAuthority {
            lab_id: Uuid::nil(),
            principal_user_id: Uuid::nil(),
            principal_credential_id: None,
            authority: athena_core_control::AgentAuthority::Owner,
            action_match: None,
            mcp_repl: None,
            managed_agent_id: None,
        },
        match operation {
            BrowserRunLaunchOperation::Create => false,
            BrowserRunLaunchOperation::PrepareAndStart => {
                crate::code_publication::PublicationOptions::from_input(body)?.upload_code_bundle
            }
        },
    )?)
}
fn launch_profile_selection(body: &Value) -> Result<RunProfileSelection, ApplicationError> {
    let mut request = browser_launch_body("test");
    for (key, value) in body.as_object().unwrap() {
        request[key] = value.clone();
    }
    crate::runs_browser::create::request::BrowserLaunchRequestBody::from_json_value(&request)?;
    decode_launch_request(&request, BTreeMap::new(), None, Default::default(), None)
        .map(|request| request.profile)
}

#[test]
fn input_lineage_uses_native_references_and_json_pointers() {
    use athena_core_control::logical_value::{ArtifactRef, ObjectField};
    let artifact_id = Uuid::new_v4();
    let value = LogicalValue::Object(vec![
        ObjectField {
            name: "a/b~c".to_string(),
            value: LogicalValue::List(vec![LogicalValue::ArtifactRef(ArtifactRef {
                artifact_id: artifact_id.to_string(),
                name: None,
                external_uri: None,
                content: None,
            })]),
        },
        ObjectField {
            name: "fake".to_string(),
            value: LogicalValue::from_exact_json(
                &json!({"__artifact_ref__":true,"artifact_id":artifact_id}),
            )
            .unwrap(),
        },
    ]);
    let resolved = launch_inputs_with_outputs(
        &BTreeMap::from([("root".to_string(), RuntimeInput::NewValue(value))]),
        &HashMap::new(),
    )
    .unwrap();
    assert_eq!(resolved.input_lineage.len(), 1);
    assert_eq!(resolved.input_lineage[0].input_path, "/root/a~1b~0c/0");
    assert_eq!(resolved.input_lineage[0].artifact_id, Some(artifact_id));
}

#[test]
fn browser_and_session_tool_adapters_admit_the_same_launch_facts() {
    let output_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let transcript_id = Uuid::new_v4();
    let mut browser = browser_launch_body("same-intent");
    browser["inputs"] = json!({
        "items": {"list": {"items": [
            {"newValue": {"integerDecimal": "42"}},
            {"executionOutputId": output_id}
        ]}}
    });
    browser["launch_transcript_id"] = json!(transcript_id);
    let mut tool = browser.clone();
    // Tools receive private Agent provenance from their authorized scope. A
    // body field cannot replace it, including for a transcriptless MCP call.
    tool["launch_transcript_id"] = json!(Uuid::new_v4());
    let provenance = LaunchProvenance {
        session_id: Some(session_id),
        transcript_id: Some(transcript_id),
        ..Default::default()
    };
    for selection in [
        None,
        Some(Value::Null),
        Some(json!({"source":"saved", "profile_id":Uuid::new_v4()})),
        Some(json!({"source":"inline", "document":{}})),
    ] {
        let mut browser = browser.clone();
        let mut tool = tool.clone();
        if let Some(selection) = selection {
            browser["run_profile"] = selection.clone();
            tool["run_profile"] = selection;
        }
        let browser = decode_launch_request(
            &browser,
            decode_run_inputs(&browser).unwrap(),
            None,
            provenance.clone(),
            None,
        )
        .unwrap();
        let tool = decode_launch_request(
            &tool,
            decode_run_inputs(&tool).unwrap(),
            None,
            provenance.clone(),
            None,
        )
        .unwrap();
        assert_eq!(browser, tool);
        assert_eq!(
            launch_request_digest(&browser, false).unwrap(),
            launch_request_digest(&tool, false).unwrap()
        );
    }
    let transcriptless = decode_launch_request(
        &tool,
        decode_run_inputs(&tool).unwrap(),
        None,
        LaunchProvenance {
            session_id: Some(session_id),
            ..Default::default()
        },
        None,
    )
    .unwrap();
    assert_eq!(transcriptless.provenance.transcript_id, None);
}
