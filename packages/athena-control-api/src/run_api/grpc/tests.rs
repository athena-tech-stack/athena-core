use super::*;
use crate::run_api::{grpc_support::action_caller, EventWatchStart};
use athena_core_control::{PublishedRefSelector, RunLaunchSource, RunStatus};
use athena_core_control_service::store::{StoreConflictKind, StoreError};
use athena_proto::{common::v1 as common_pb, execution::v1 as execution_pb, google::rpc as rpc_pb};
use prost::Message;
use tonic::{metadata::MetadataMap, Code};

#[test]
fn run_profile_projects_the_canonical_authoring_document_for_display() {
    let profile = projection::run_profile(
        athena_core_control_service::store::run_profiles::RunProfileRow {
            id: Uuid::new_v4(),
            lab_id: Uuid::new_v4(),
            name: "lab-default-profile".to_string(),
            document: serde_json::json!({
                "execution": {
                    "defaults": {
                        "pool_ref": { "scope": "lab", "name": "default" }
                    }
                },
                "gate_policy": {}
            }),
            created_at: chrono::Utc::now(),
        },
    )
    .expect("profile projection");

    assert!(profile.read_only_yaml.contains("pool_ref:"));
    assert!(profile.read_only_yaml.contains("scope: lab"));
    assert!(!profile.read_only_yaml.contains("COMPUTE_POOL_SCOPE_LAB"));
}

#[test]
fn launch_decoder_preserves_the_four_profile_states_and_exact_inputs() {
    let base = |selection| pb::LaunchRunRequest {
        lab_id: Some(Uuid::new_v4().to_string()),
        workflow_key: "workflows/train.py:train".to_string(),
        source: Some(pb::RequestedRunSource {
            source: Some(pb::requested_run_source::Source::PublishedCommit(
                pb::PublishedCommitSelector {
                    repo_url: "https://example.test/repo.git".to_string(),
                    commit_sha: "abc123".to_string(),
                },
            )),
        }),
        inputs: vec![execution_pb::NamedRuntimeInput {
            name: "candidate".to_string(),
            value: Some(execution_pb::RuntimeInput {
                source: Some(execution_pb::runtime_input::Source::NewValue(
                    value_pb::Value {
                        kind: Some(value_pb::value::Kind::IntegerDecimal("7".to_string())),
                    },
                )),
            }),
        }],
        profile: Some(pb::RunProfileSelection {
            selection: Some(selection),
        }),
        idempotency_key: "evaluation:7".to_string(),
    };

    let default = decode_launch_request(base(
        pb::run_profile_selection::Selection::DefaultProfile(pb::DefaultRunProfile {}),
    ))
    .expect("default");
    assert_eq!(
        default.inputs["candidate"],
        super::super::RuntimeInput::NewValue(
            athena_core_control::logical_value::LogicalValue::Integer("7".to_string())
        )
    );
    assert_eq!(default.profile, RunProfileSelection::Default);

    let none = decode_launch_request(base(pb::run_profile_selection::Selection::NoProfile(
        pb::NoRunProfile {},
    )))
    .expect("none");
    assert_eq!(none.profile, RunProfileSelection::None);

    let profile_id = Uuid::new_v4();
    let saved = decode_launch_request(base(pb::run_profile_selection::Selection::SavedProfile(
        pb::SavedRunProfile {
            profile_id: profile_id.to_string(),
            overrides: None,
        },
    )))
    .expect("saved");
    assert_eq!(
        saved.profile,
        RunProfileSelection::Saved {
            profile_id,
            overrides: None,
        }
    );

    let inline = decode_launch_request(base(pb::run_profile_selection::Selection::InlineProfile(
        pb::InlineRunProfile {
            spec: Some(pb::RunProfileSpec {
                config_overrides: vec![pb::ConfigOverride {
                    target: Some(pb::config_override::Target::Node("score".to_string())),
                    values: Some(value_pb::Value {
                        kind: Some(value_pb::value::Kind::ObjectValue(value_pb::ObjectValue {
                            fields: vec![value_pb::ObjectField {
                                name: "retries".to_string(),
                                value: Some(value_pb::Value {
                                    kind: Some(value_pb::value::Kind::IntegerDecimal(
                                        "2".to_string(),
                                    )),
                                }),
                            }],
                        })),
                    }),
                }],
                execution: None,
                gate_policy: Some(pb::GatePolicy { gates: Vec::new() }),
            }),
        },
    )))
    .expect("inline");
    assert!(matches!(
        inline.profile,
        RunProfileSelection::Inline { ref spec }
            if spec["config"]["overrides"][0]["values"]["retries"] == 2
    ));

    let RunProfileSelection::Inline { spec } = &inline.profile else {
        unreachable!()
    };
    let inline_document = athena_proto::json::to_value(
        &crate::run_api::encode_profile_spec(&serde_json::Value::Object(spec.clone())).unwrap(),
    )
    .unwrap();
    for (native, selection) in [
        (default, None),
        (none, Some(serde_json::Value::Null)),
        (
            saved,
            Some(serde_json::json!({"source":"saved", "profile_id":profile_id})),
        ),
        (
            inline,
            Some(serde_json::json!({"source":"inline", "document":inline_document})),
        ),
    ] {
        use crate::runs_browser::create::{request, runtime_inputs};
        let mut body = serde_json::json!({
            "workflow": {"workflow_key":"workflows/train.py:train", "repo_url":"https://example.test/repo.git", "commit_sha":"abc123"},
            "idempotency_key":"evaluation:7",
            "inputs":{"candidate":{"newValue":{"integerDecimal":"7"}}}
        });
        if let Some(selection) = selection {
            body["run_profile"] = selection;
        }
        let browser = request::decode_launch_request(
            &body,
            runtime_inputs::decode_run_inputs(&body).unwrap(),
            native.requested_lab_id,
            Default::default(),
            None,
        )
        .unwrap();
        let tool = request::decode_launch_request(
            &body,
            runtime_inputs::decode_run_inputs(&body).unwrap(),
            native.requested_lab_id,
            Default::default(),
            None,
        )
        .unwrap();
        assert_eq!(native, browser);
        assert_eq!(native, tool);
        assert_eq!(
            crate::run_api::launch::launch_request_digest(&native, false).unwrap(),
            crate::run_api::launch::launch_request_digest(&tool, false).unwrap(),
        );
    }
}

#[test]
fn launch_decoder_rejects_missing_oneofs_and_duplicate_input_names() {
    let error = decode_launch_request(pb::LaunchRunRequest {
        lab_id: None,
        workflow_key: "workflow:train".to_string(),
        source: None,
        inputs: Vec::new(),
        profile: None,
        idempotency_key: "key".to_string(),
    })
    .expect_err("missing source");
    assert_eq!(error.failure.code, "required");

    let input = execution_pb::NamedRuntimeInput {
        name: "candidate".to_string(),
        value: Some(execution_pb::RuntimeInput {
            source: Some(execution_pb::runtime_input::Source::NewValue(
                value_pb::Value {
                    kind: Some(value_pb::value::Kind::StringValue(
                        "candidate-a".to_string(),
                    )),
                },
            )),
        }),
    };
    let error =
        decode_named_runtime_inputs(vec![input.clone(), input]).expect_err("duplicate input");
    assert_eq!(error.failure.code, "duplicate_name");
}

#[test]
fn action_metadata_is_all_or_nothing_and_builds_the_canonical_fence() {
    let mut partial = MetadataMap::new();
    partial.insert(
        "x-athena-dispatch-id",
        "dispatch-1".parse().expect("metadata"),
    );
    let error = action_caller(&partial, 60).expect_err("partial tuple");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::Unauthenticated
    );

    let attempt_id = Uuid::new_v4();
    let endpoint_id = Uuid::new_v4();
    let backend_id = Uuid::new_v4();
    let mut complete = MetadataMap::new();
    complete.insert("authorization", "Bearer secret".parse().expect("metadata"));
    complete.insert(
        "x-athena-dispatch-id",
        "dispatch-1".parse().expect("metadata"),
    );
    complete.insert(
        "x-athena-execution-attempt-id",
        attempt_id.to_string().parse().expect("metadata"),
    );
    complete.insert(
        "x-athena-compute-endpoint-id",
        endpoint_id.to_string().parse().expect("metadata"),
    );
    complete.insert(
        "x-athena-compute-endpoint-backend-id",
        backend_id.to_string().parse().expect("metadata"),
    );

    let mut wrong_scheme = complete.clone();
    wrong_scheme.insert("authorization", "Basic secret".parse().expect("metadata"));
    let error = action_caller(&wrong_scheme, 60).expect_err("Bearer capability is required");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::Unauthenticated
    );
    assert_eq!(
        error.failure.message,
        "Compute attempt action token required"
    );

    let mut empty_bearer = complete.clone();
    empty_bearer.insert("authorization", "Bearer   ".parse().expect("metadata"));
    let error = action_caller(&empty_bearer, 60).expect_err("nonempty capability is required");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::Unauthenticated
    );
    assert_eq!(
        error.failure.message,
        "Compute attempt action token required"
    );

    let RunCaller::Action { action_match } = action_caller(&complete, 60).expect("complete tuple")
    else {
        panic!("expected action caller");
    };
    assert_eq!(action_match.identity.execution_attempt_id, attempt_id);
    assert_eq!(action_match.identity.compute_endpoint_id, endpoint_id);
    assert_eq!(
        action_match.identity.compute_endpoint_backend_id,
        backend_id
    );
    assert_eq!(action_match.identity.dispatch_id, "dispatch-1");
    assert_eq!(action_match.identity.capability.expose(), "secret");
}

#[test]
fn structured_status_preserves_code_and_field_violations() {
    let status = application_status(ApplicationError::known_invalid(
        "invalid_uuid",
        "run_id",
        "run_id must be a UUID",
    ));
    assert_eq!(status.code(), Code::InvalidArgument);
    let detail = rpc_pb::Status::decode(status.details()).expect("google rpc status");
    assert_eq!(detail.code, Code::InvalidArgument as i32);
    let failure = detail
        .details
        .iter()
        .find(|detail| detail.type_url.ends_with("athena.common.v1.Failure"))
        .map(|detail| common_pb::Failure::decode(detail.value.as_slice()))
        .transpose()
        .expect("decode failure")
        .expect("failure");
    assert_eq!(failure.code, "invalid_uuid");
    assert_eq!(failure.message, "run_id must be a UUID");
    assert!(!failure.retryable);
    assert_eq!(failure.kind, common_pb::FailureKind::InvalidArgument as i32);
    assert_eq!(failure.certainty, common_pb::FailureCertainty::Known as i32);
    let bad_request = detail
        .details
        .iter()
        .find(|detail| detail.type_url.ends_with("google.rpc.BadRequest"))
        .map(|detail| rpc_pb::BadRequest::decode(detail.value.as_slice()))
        .transpose()
        .expect("decode bad request")
        .expect("bad request");
    assert_eq!(bad_request.field_violations.len(), 1);
    assert_eq!(bad_request.field_violations[0].field, "run_id");
}

#[test]
fn authentication_failures_preserve_the_public_grpc_contract() {
    let message = "Authentication diagnostic\nwith detail";
    for (error, code, kind, reason) in [
        (
            crate::auth::AuthError::unauthorized(message),
            Code::Unauthenticated,
            common_pb::FailureKind::Unauthenticated,
            "unauthenticated",
        ),
        (
            crate::auth::AuthError::forbidden(message),
            Code::PermissionDenied,
            common_pb::FailureKind::PermissionDenied,
            "permission_denied",
        ),
    ] {
        let status = application_status(error.into());
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), message);
        let details = rpc_pb::Status::decode(status.details()).expect("google rpc status");
        assert_eq!(details.code, code as i32);
        assert_eq!(details.message, message);
        assert_eq!(details.details.len(), 1);
        assert_eq!(
            details.details[0].type_url,
            "type.googleapis.com/athena.common.v1.Failure"
        );
        let failure = common_pb::Failure::decode(details.details[0].value.as_slice())
            .expect("authentication failure");
        assert_eq!(failure.code, reason);
        assert_eq!(failure.message, message);
        assert_eq!(failure.kind, kind as i32);
        assert_eq!(failure.certainty, common_pb::FailureCertainty::Known as i32);
        assert!(!failure.retryable);
    }
}

#[test]
fn closed_agent_projects_one_stable_failed_precondition_reason() {
    let error = ApplicationError::known_from_store_error(StoreError::coded_conflict(
        StoreConflictKind::AgentClosed,
    ));
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::FailedPrecondition
    );
    assert_eq!(error.failure.code, "AGENT_CLOSED");
    assert_eq!(error.failure.message, "Agent is closed");

    let status = application_status(error);
    assert_eq!(status.code(), Code::FailedPrecondition);
    let detail = rpc_pb::Status::decode(status.details()).expect("google rpc status");
    assert_eq!(detail.code, Code::FailedPrecondition as i32);
    assert_eq!(detail.message, "Agent is closed");
    let failure = detail
        .details
        .iter()
        .find(|detail| detail.type_url.ends_with("athena.common.v1.Failure"))
        .map(|detail| common_pb::Failure::decode(detail.value.as_slice()))
        .transpose()
        .expect("decode failure")
        .expect("failure");
    assert_eq!(failure.code, "AGENT_CLOSED");
    assert_eq!(failure.message, "Agent is closed");
    assert!(!failure.retryable);
    assert_eq!(
        failure.kind,
        common_pb::FailureKind::FailedPrecondition as i32
    );
    assert_eq!(failure.certainty, common_pb::FailureCertainty::Known as i32);
}

#[test]
fn run_event_projection_preserves_the_exact_execution_attempt_id() {
    let run_id = Uuid::new_v4();
    let execution_attempt_id = Uuid::new_v4();
    let event = run_event(athena_core_control_service::store::EventProjectionRow {
        id: 41,
        run_id,
        run_sequence: 7,
        execution_attempt_id: Some(execution_attempt_id),
        event_type: "attempt_status".to_string(),
        event_name: Some("node/train".to_string()),
        node_id: Some("train".to_string()),
        payload: serde_json::json!({"status": "failed", "message": "retry A failed"}),
        created_at: Utc::now(),
    })
    .expect("project attempt-scoped event");

    assert_eq!(event.run_id, run_id.to_string());
    assert_eq!(
        event.execution_attempt_id,
        Some(execution_attempt_id.to_string())
    );
    assert!(matches!(
        event.payload,
        Some(pb::run_event::Payload::AttemptStatus(_))
    ));
}

#[test]
fn paused_snapshot_projects_the_active_input_schema() {
    let mut row = test_snapshot(Uuid::new_v4(), 1);
    row.status = RunStatus::Paused;
    row.capabilities.can_pause = false;
    row.capabilities.can_resume = true;
    row.pause_input_schema = Some(serde_json::json!({"type":"object"}));
    assert_eq!(
        run_snapshot(row).pause_input_schema_json.as_deref(),
        Some(r#"{"type":"object"}"#)
    );
}

#[test]
fn snapshot_projection_preserves_exact_source_lifecycle_and_capabilities() {
    let run_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let created_at = Utc::now();
    let snapshot = run_snapshot(RunApiSnapshotRow {
        run_id,
        lab_id,
        workflow_key: "workflow:train".to_string(),
        launch_source: RunLaunchSource::PublishedRef {
            repo_id: "example/repo".to_string(),
            repo_url: "https://example.test/repo.git".to_string(),
            requested_ref: PublishedRefSelector::Branch {
                branch_name: "main".to_string(),
            },
            commit_sha: "abc123".to_string(),
        },
        resource_version: 42,
        status: RunStatus::Running,
        is_terminal: false,
        failure: None,
        held_node_ids: vec!["evaluate".to_string()],
        held_review_ids: Default::default(),
        held_input_schemas_json: Default::default(),
        pause_review_id: None,
        pause_input_schema: None,
        created_at,
        started_at: Some(created_at),
        completed_at: None,
        capabilities: athena_core_control::RunCapabilities {
            can_start: false,
            can_pause: true,
            can_resume: false,
            can_kill: true,
        },
    });
    assert!(snapshot.pause_input_schema_json.is_none());
    assert_eq!(snapshot.run_id, run_id.to_string());
    assert_eq!(snapshot.resource_version, 42);
    assert_eq!(snapshot.status, pb::RunStatus::Running as i32);
    assert_eq!(
        snapshot.capabilities.expect("capabilities"),
        pb::RunCapabilities {
            can_start: false,
            can_pause: true,
            can_resume: false,
            can_kill: true,
        }
    );
    let pb::run_launch_source::Source::Published(source) = snapshot
        .launch_source
        .expect("source")
        .source
        .expect("variant")
    else {
        panic!("expected published source");
    };
    assert_eq!(source.resolved_commit_sha, "abc123");
}

#[test]
fn watch_barrier_is_ordered_and_live_updates_are_version_coalesced() {
    let first = Uuid::new_v4();
    let deleted = Uuid::new_v4();
    let snapshot = test_snapshot(first, 3);
    let (responses, emitted) =
        initial_watch_responses(&[first, deleted], vec![snapshot]).expect("initial");
    assert!(matches!(
        responses[0].update,
        Some(pb::watch_runs_response::Update::Snapshot(_))
    ));
    assert!(matches!(
        responses[1].update,
        Some(pb::watch_runs_response::Update::RunDeleted(_))
    ));
    assert!(matches!(
        responses[2].update,
        Some(pb::watch_runs_response::Update::SnapshotComplete(_))
    ));

    let mut pending = BTreeMap::new();
    merge_watch_refresh(
        &[first, deleted],
        vec![test_snapshot(first, 5)],
        &emitted,
        &mut pending,
    )
    .expect("refresh");
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending.get(&first).map(|update| update.state),
        Some(EmittedState::Snapshot(5))
    );
}

#[test]
fn watch_runs_stream_capacity_is_bounded_and_released() {
    let permits = Arc::new(Semaphore::new(1));
    let permit = acquire_watch_runs_permit(&permits).expect("first stream");
    let error = acquire_watch_runs_permit(&permits).expect_err("second stream is bounded");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::ResourceExhausted
    );
    assert_eq!(error.failure.code, "watch_runs_capacity_exceeded");
    assert!(error.failure.retryable);
    let status = application_status(error);
    let details = rpc_pb::Status::decode(status.details()).unwrap();
    let failure =
        athena_proto::common::v1::Failure::decode(details.details[0].value.as_slice()).unwrap();
    assert!(failure.retryable);
    drop(permit);
    let _permit = acquire_watch_runs_permit(&permits).expect("capacity returns when stream closes");
}

#[tokio::test]
async fn snapshot_watch_flushes_a_slow_reader_without_another_hint() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    let other = fixture.sibling().await;
    let runtime = RuntimePlaneState::default();
    let caller = RunCaller::Human {
        user_id: fixture.user_id,
    };
    let application = RunApplication::new(
        crate::run_api::RunLaunchServices {
            store: fixture.store.clone(),
            runtime: runtime.clone(),
            edition: crate::edition::core_edition(),
            credential_cipher: None,
            inference: Arc::default(),
            response_waiters: crate::endpoint_transport::new_response_waiters(),
            expansion_safety: crate::config::ExpansionSafetyLimits::default(),
            attachment_claim_lease_ttl_seconds: 60,
        },
        crate::data_plane::DataPlaneState::default(),
        athena_core_control::references::ReferenceUrls::new("https://frontend.example").unwrap(),
        "watch-test".into(),
    );
    let run_ids = vec![fixture.run_id, other.run_id];
    let (initial, emitted) = initial_watch_responses(
        &run_ids,
        application.get_snapshots(&caller, &run_ids).await.unwrap(),
    )
    .unwrap();
    let subscription = runtime.control_wakeups.run_snapshots.subscribe(&run_ids);
    let adapter = RunGrpcAdapter {
        profile_application: RunProfileApplication::new(fixture.store.clone()),
        application,
        auth: crate::auth::AuthConfig::default(),
        execution_claim_lease_ttl_seconds: 60,
        watch_runs_permits: Arc::new(Semaphore::new(1)),
        watch_run_events_permits: Arc::new(Semaphore::new(1)),
    };
    for run_id in &run_ids {
        let outcome = fixture
            .store
            .transition_run_status(
                &Uuid::new_v4().to_string(),
                *run_id,
                RunStatus::Running,
                RunStatus::Paused,
                None,
            )
            .await
            .unwrap();
        crate::run_notifications::publish_run_notification(&runtime, outcome.notification.as_ref());
    }
    let (sender, mut receiver) = mpsc::channel(1);
    sender
        .send(Ok(initial.last().unwrap().clone()))
        .await
        .unwrap();
    let watch =
        tokio::spawn(adapter.run_watch(caller, run_ids.clone(), subscription, sender, emitted));
    let barrier = receiver.recv().await.unwrap().unwrap();
    assert!(matches!(
        barrier.update,
        Some(pb::watch_runs_response::Update::SnapshotComplete(_))
    ));
    let mut delivered = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let update = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("pending snapshots flush before the recovery timer")
            .unwrap()
            .unwrap();
        let Some(pb::watch_runs_response::Update::Snapshot(snapshot)) = update.update else {
            panic!("expected a refreshed snapshot");
        };
        assert_eq!(snapshot.status, pb::RunStatus::Paused as i32);
        delivered.insert(snapshot.run_id);
    }
    assert_eq!(delivered, run_ids.iter().map(ToString::to_string).collect());
    drop(receiver);
    tokio::time::timeout(Duration::from_secs(2), watch)
        .await
        .unwrap()
        .unwrap();
    fixture.settle_policy().await;
    other.settle_policy().await;
}

#[test]
fn event_watch_start_is_explicit_and_resume_is_mutually_exclusive() {
    assert!(matches!(
        event_watch_start(pb::RunEventWatchStart::Latest as i32, None).expect("latest"),
        EventWatchStart::Latest
    ));
    assert!(matches!(
        event_watch_start(pb::RunEventWatchStart::Beginning as i32, None).expect("beginning"),
        EventWatchStart::Beginning
    ));
    assert!(matches!(
        event_watch_start(
            pb::RunEventWatchStart::Unspecified as i32,
            Some("re1.cursor.signature".to_string()),
        )
        .expect("resume"),
        EventWatchStart::Resume(token) if token == "re1.cursor.signature"
    ));

    let missing =
        event_watch_start(pb::RunEventWatchStart::Unspecified as i32, None).expect_err("start");
    assert_eq!(missing.failure.code, "required");
    let ambiguous = event_watch_start(
        pb::RunEventWatchStart::Beginning as i32,
        Some("re1.cursor.signature".to_string()),
    )
    .expect_err("start plus token");
    assert_eq!(ambiguous.failure.code, "mutually_exclusive");
}

#[test]
fn watch_run_events_stream_capacity_is_bounded_and_released() {
    let permits = Arc::new(Semaphore::new(1));
    let permit = acquire_watch_run_events_permit(&permits).expect("first stream");
    let error =
        acquire_watch_run_events_permit(&permits).expect_err("second event stream is bounded");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::ResourceExhausted
    );
    assert_eq!(error.failure.code, "watch_run_events_capacity_exceeded");
    assert!(error.failure.retryable);
    let status = application_status(error);
    assert_eq!(status.code(), Code::ResourceExhausted);
    let details = rpc_pb::Status::decode(status.details()).expect("canonical status");
    let failure = common_pb::Failure::decode(details.details[0].value.as_slice())
        .expect("canonical capacity failure");
    assert!(failure.retryable);
    assert_eq!(failure.certainty, common_pb::FailureCertainty::Known as i32);
    drop(permit);
    let _permit =
        acquire_watch_run_events_permit(&permits).expect("capacity returns when stream closes");
}

#[tokio::test(start_paused = true)]
async fn watch_run_events_lifetime_expiry_emits_a_canonical_retryable_failure() {
    let (sender, mut receiver) = mpsc::channel(1);
    let watch = tokio::spawn(async move {
        run_event_watch_with_lifetime(std::future::pending(), &sender).await;
    });
    tokio::task::yield_now().await;
    tokio::time::advance(EVENT_WATCH_MAX_DURATION - Duration::from_secs(1)).await;
    assert!(receiver.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(1)).await;

    let status = receiver
        .recv()
        .await
        .expect("watch expiry response")
        .expect_err("watch must expire");
    watch.await.expect("watch task completes");
    assert_eq!(status.code(), Code::Unavailable);
    let details = rpc_pb::Status::decode(status.details()).expect("canonical status");
    assert_eq!(details.code, Code::Unavailable as i32);
    assert_eq!(
        details.details[0].type_url,
        "type.googleapis.com/athena.common.v1.Failure"
    );
    let failure = common_pb::Failure::decode(details.details[0].value.as_slice())
        .expect("canonical expiry failure");
    assert_eq!(failure.code, "watch_run_events_lifetime_exceeded");
    assert_eq!(failure.kind, common_pb::FailureKind::Unavailable as i32);
    assert_eq!(failure.certainty, common_pb::FailureCertainty::Known as i32);
    assert!(failure.retryable);
    crate::application_error::decode_protocol_failure(failure).expect("valid canonical failure");
    assert!(receiver.recv().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn completed_event_watch_does_not_emit_an_expiry_failure() {
    let (sender, mut receiver) = mpsc::channel(1);
    run_event_watch_with_lifetime(async {}, &sender).await;
    drop(sender);
    assert!(receiver.recv().await.is_none());
}

fn test_snapshot(run_id: Uuid, resource_version: u64) -> RunApiSnapshotRow {
    RunApiSnapshotRow {
        run_id,
        lab_id: Uuid::new_v4(),
        workflow_key: "workflow:test".to_string(),
        launch_source: RunLaunchSource::PublishedRef {
            repo_id: "example/repo".to_string(),
            repo_url: "https://example.test/repo.git".to_string(),
            requested_ref: PublishedRefSelector::Commit {
                commit_sha: "abc123".to_string(),
            },
            commit_sha: "abc123".to_string(),
        },
        resource_version,
        status: RunStatus::Running,
        is_terminal: false,
        failure: None,
        held_node_ids: Vec::new(),
        held_review_ids: Default::default(),
        held_input_schemas_json: Default::default(),
        pause_review_id: None,
        pause_input_schema: None,
        created_at: Utc::now(),
        started_at: None,
        completed_at: None,
        capabilities: athena_core_control::RunCapabilities {
            can_start: false,
            can_pause: true,
            can_resume: false,
            can_kill: true,
        },
    }
}

#[tokio::test]
async fn binary_profile_admission_rejects_unknown_fields_before_authentication() {
    use axum::{body::Body, http};
    use tower::ServiceExt;

    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://localhost/athena")
        .unwrap();
    let router = run_api_services_from_parts(
        athena_core_control::references::ReferenceUrls::new("https://test.example").unwrap(),
        athena_core_control_service::store::PgCoreControlStore::new(pool),
        RuntimePlaneState::default(),
        crate::edition::core_edition(),
        None,
        Arc::default(),
        crate::endpoint_transport::new_response_waiters(),
        Default::default(),
        60,
        Default::default(),
        Default::default(),
        60,
    )
    .into_axum_router();

    // Use raw fields so constructing a typed request cannot discard the unknown tags.
    fn nested(tags: &[u32], payload: &[u8]) -> Vec<u8> {
        tags.iter().rev().fold(payload.to_vec(), |value, &tag| {
            let mut encoded = Vec::new();
            prost::encoding::bytes::encode(tag, &value, &mut encoded);
            encoded
        })
    }

    // A valid profile reaches the handler, which requires caller credentials.
    let canonical = crate::run_api::encode_profile_spec(&serde_json::json!({
        "execution": {"defaults": {"placement": {"priority": 3}}}
    }))
    .unwrap()
    .encode_to_vec();
    for (spec, expected) in [
        (vec![], Code::Unauthenticated),
        (canonical.clone(), Code::Unauthenticated),
        (
            [canonical, nested(&[1, 1], b"train")].concat(),
            Code::InvalidArgument,
        ),
        (vec![40, 2], Code::InvalidArgument), // profile revision
        (nested(&[2], &[40, 3]), Code::InvalidArgument), // execution revision
        (nested(&[2, 2], &[]), Code::InvalidArgument), // node_overrides
        (nested(&[2, 3], &[]), Code::InvalidArgument), // block_overrides
        (nested(&[2, 4], &[]), Code::InvalidArgument), // blocks
        (nested(&[2, 6, 5], &[]), Code::InvalidArgument), // overrides[].worker_reuse
        (nested(&[99], &[]), Code::InvalidArgument),
    ] {
        let imports = [nested(&[2, 2], &[]), nested(&[2, 2], &spec)].concat();
        let inline = nested(&[4, 1], &spec);
        let no_profile = nested(&[2], &[]);
        for (method, payload) in [
            ("RunService/LaunchRun", nested(&[5, 4, 1], &spec)),
            ("RunService/LaunchRun", nested(&[5, 3, 2], &spec)),
            // Inspect every occurrence, even when a later oneof arm replaces it.
            (
                "RunService/LaunchRun",
                nested(&[5], &[inline.clone(), no_profile.clone()].concat()),
            ),
            (
                "RunService/LaunchRun",
                nested(&[5], &[no_profile.clone(), inline.clone()].concat()),
            ),
            (
                "RunService/LaunchRun",
                [nested(&[5], &inline), nested(&[5], &no_profile)].concat(),
            ),
            ("RunProfileService/CreateRunProfile", nested(&[3], &spec)),
            ("RunProfileService/ImportRunProfiles", imports),
        ] {
            let mut frame = vec![0];
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend(payload);
            let request = http::Request::post(format!("/athena.run.v1.{method}"))
                .version(http::Version::HTTP_2)
                .header("content-type", "application/grpc")
                .body(Body::from(frame))
                .unwrap();
            let response = router.clone().oneshot(request).await.unwrap();
            let status = Status::from_header_map(response.headers()).unwrap();
            assert_eq!(status.code(), expected, "{method} spec={spec:?}: {status}");
            if expected == Code::InvalidArgument {
                assert!(status.message().contains("unknown field"), "{status}");
            }
        }
    }
}
