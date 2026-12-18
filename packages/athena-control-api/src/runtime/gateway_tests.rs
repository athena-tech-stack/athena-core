use super::*;
use athena_proto::common::v1::{Failure, FailureCertainty, FailureKind};
use athena_proto::runtime::worker::v1::{
    model_content_block, runtime_worker_gateway_service_client::RuntimeWorkerGatewayServiceClient,
    Heartbeat, Hello, JsonObject, ModelContentBlock, ModelTextBlock, RuntimeWorkerProtocolRevision,
    TaskCompleted, TaskEvent, TaskFailed, TextDelta,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::StreamExt;

fn provider_failure(message: impl Into<String>, retryable: bool) -> Failure {
    Failure {
        kind: FailureKind::Unavailable as i32,
        code: "provider_error".to_owned(),
        message: message.into(),
        retryable,
        certainty: FailureCertainty::Known as i32,
    }
}

fn model_turn_spec() -> ModelTurnSpec {
    ModelTurnSpec {
        inference_target: Some(InferenceTarget {
            thinking: None,
            route_id: "route-1".to_string(),
            adapter: InferenceAdapter::AnthropicMessages as i32,
            endpoint_url: "https://api.anthropic.com/v1/messages".to_string(),
            model_key: "__echo__".to_string(),
            auth_scheme: InferenceAuthScheme::Header as i32,
            ephemeral_credential: "test-secret".to_string(),
            auth_header_name: "x-api-key".to_string(),
        }),
        ..ModelTurnSpec::default()
    }
}

fn text_block(text: &str) -> ModelContentBlock {
    ModelContentBlock {
        kind: Some(
            athena_proto::runtime::worker::v1::model_content_block::Kind::Text(ModelTextBlock {
                text: text.to_string(),
                ..Default::default()
            }),
        ),
    }
}

#[test]
fn boundary_ownership_is_documented() {
    assert_eq!(
        RUNTIME_WORKER_GRPC_SERVICE,
        "athena.runtime.worker.v1.RuntimeWorkerGatewayService"
    );
    assert!(PYTHON_WORKER_OWNS.contains(&"LLM provider SDK calls"));
    assert!(PYTHON_WORKER_MUST_NOT_OWN.contains(&"session lifecycle truth"));
    assert!(PYTHON_WORKER_MUST_NOT_OWN.contains(&"permission state"));
}

// Register a worker by hand (no live stream) so registry behavior can be
// unit-tested deterministically.
async fn register_test_worker(
    gateway: &RuntimeWorkerGateway,
    worker_id: &str,
) -> (
    String,
    mpsc::Receiver<Result<WorkerSessionResponse, Status>>,
    Arc<WorkerHandle>,
) {
    let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_BUFFER);
    let (fence_tx, _fence_rx) = oneshot::channel();
    let session_id = Uuid::new_v4().to_string();
    let handle = Arc::new(WorkerHandle::new(
        worker_id.to_string(),
        session_id.clone(),
        control_tx,
        vec![InferenceAdapter::AnthropicMessages],
        fence_tx,
    ));
    gateway
        .inner
        .register_worker(handle.clone())
        .await
        .expect("test worker catalog matches the release");
    (session_id, control_rx, handle)
}

fn saturate_test_worker_control_channel(handle: &WorkerHandle) {
    for index in 0..CONTROL_CHANNEL_BUFFER {
        handle
            .control_tx
            .try_send(Ok(WorkerSessionResponse {
                body: Some(worker_session_response::Body::HelloAck(HelloAck {
                    worker_session_id: format!("prefill-{index}"),
                    ..Default::default()
                })),
            }))
            .expect("all 64 control slots prefilled");
    }
    assert_eq!(handle.control_tx.capacity(), 0);
}

#[test]
fn accepts_only_the_release_owned_tool_catalog() {
    validate_worker_tool_catalog_hash(athena_core_control::session_tool_catalog_hash())
        .expect("matching release catalog");
    let error = validate_worker_tool_catalog_hash("uniformly-wrong-catalog")
        .expect_err("the first and every later wrong worker must be fenced");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        validate_worker_tool_catalog_hash("")
            .expect_err("missing catalog identity must be fenced")
            .code(),
        tonic::Code::FailedPrecondition
    );
}

#[test]
fn accepts_only_the_exact_runtime_worker_protocol_revision() {
    validate_worker_protocol_revision(RuntimeWorkerProtocolRevision::OrderedContext as i32)
        .expect("matching revision is accepted");
    for revision in 0..RuntimeWorkerProtocolRevision::OrderedContext as i32 {
        let error = validate_worker_protocol_revision(revision)
            .expect_err("an old worker must fail before registration");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}

#[test]
fn worker_failure_diagnostics_are_redacted_and_bounded() {
    let sanitized = sanitize_worker_error_info(ErrorInfo {
        failure: Some(provider_failure(
            format!(
            "Authorization: Bearer message-secret api_key=message-key ephemeral_credential=route-secret {}",
            "m".repeat(3_000)
        ),
            true,
        )),
        provider_status: 429,
        provider: format!("provider token=provider-secret {}", "p".repeat(400)),
        provider_request_id: format!("request secret=request-secret {}", "r".repeat(400)),
        provider_error_type: format!("type password=type-secret {}", "t".repeat(400)),
        provider_error_code: format!("code api-key=code-secret {}", "c".repeat(400)),
    });

    let failure = sanitized.failure.as_ref().expect("typed failure");
    assert!(failure.message.contains("[REDACTED]"));
    assert!(!failure.message.contains("message-secret"));
    assert!(!failure.message.contains("message-key"));
    assert!(!failure.message.contains("route-secret"));
    assert!(failure.message.chars().count() <= 2_048);
    for field in [
        &sanitized.provider,
        &sanitized.provider_request_id,
        &sanitized.provider_error_type,
        &sanitized.provider_error_code,
    ] {
        assert!(field.contains("[REDACTED]"));
        assert!(!field.contains("-secret"));
        assert!(field.chars().count() <= 256);
    }
    assert_eq!(failure.code, "provider_error");
    assert_eq!(sanitized.provider_status, 429);
    assert!(failure.retryable);
}

#[test]
fn worker_failure_truncation_preserves_classification() {
    // Redaction expands this bounded message so the gateway cap lands on a space.
    let original = provider_failure(format!("password=x xx {}word", "word ".repeat(406)), true);
    assert_eq!(
        original.message.chars().count(),
        WORKER_FAILURE_MESSAGE_MAX_CHARS
    );
    crate::application_error::decode_protocol_failure(original.clone())
        .expect("the incoming failure is canonical");

    let sanitized = sanitize_worker_error_info(ErrorInfo {
        failure: Some(original.clone()),
        ..Default::default()
    });

    let failure = sanitized.failure.expect("typed failure");
    assert_eq!(failure.kind, original.kind);
    assert_eq!(failure.code, original.code);
    assert_eq!(failure.retryable, original.retryable);
    assert_eq!(failure.certainty, original.certainty);
    assert!(failure.message.starts_with("password=[REDACTED]"));
    assert!(!failure.message.contains("password=x"));
    assert!(failure.message.chars().count() <= WORKER_FAILURE_MESSAGE_MAX_CHARS);
    crate::application_error::decode_protocol_failure(failure)
        .expect("the sanitized failure is canonical");
}

#[test]
fn malformed_worker_failures_become_one_canonical_internal_failure() {
    for failure in [
        Failure {
            kind: FailureKind::Unspecified as i32,
            code: String::new(),
            message: String::new(),
            retryable: true,
            certainty: FailureCertainty::Unspecified as i32,
        },
        Failure {
            code: " provider_error".to_owned(),
            ..provider_failure("provider failed", true)
        },
        provider_failure("provider failed ", true),
        provider_failure("\0", true),
    ] {
        let sanitized = sanitize_worker_error_info(ErrorInfo {
            failure: Some(failure),
            provider_status: 503,
            ..Default::default()
        });

        assert_eq!(
            sanitized.failure,
            Some(crate::application_error::encode_protocol_failure(
                athena_core_control::Failure::known(
                    athena_core_control::FailureKind::Internal,
                    "worker_internal",
                    "TaskFailed carried an invalid Failure",
                ),
            ))
        );
        assert_eq!(sanitized.provider_status, 0);
    }
}

#[tokio::test]
async fn assign_then_complete_resolves_outcome_and_deltas() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, mut control_rx, _handle) = register_test_worker(&gateway, "worker-a").await;

    let mut assigned = gateway
        .assign_model_turn(&session_id, "task-1", model_turn_spec())
        .await
        .expect("assignment accepted");

    // The worker sees the AssignTask on its control stream.
    let control = control_rx.recv().await.expect("control frame").unwrap();
    assert!(matches!(
        control.body,
        Some(worker_session_response::Body::AssignTask(_))
    ));

    // Simulate the worker streaming a delta then completing.
    gateway
        .inner
        .handle_worker_message(
            &session_id,
            WorkerSessionRequest {
                body: Some(worker_session_request::Body::TaskEvent(TaskEvent {
                    task_id: "task-1".to_string(),
                    seq: 1,
                    event: Some(task_event::Event::TextDelta(TextDelta {
                        stream_key: "assistant".to_string(),
                        delta: "echo".to_string(),
                    })),
                })),
            },
        )
        .await;
    gateway
        .inner
        .handle_worker_message(
            &session_id,
            WorkerSessionRequest {
                body: Some(worker_session_request::Body::TaskCompleted(TaskCompleted {
                    task_id: "task-1".to_string(),
                    result: Some(task_completed::Result::ModelTurn(ModelTurnResult {
                        content_blocks: vec![text_block("echo")],
                        ..ModelTurnResult::default()
                    })),
                })),
            },
        )
        .await;

    let mut deltas = Vec::new();
    while let Some(event) = assigned.events.recv().await {
        deltas.push(event.delta);
    }
    assert_eq!(deltas, vec!["echo".to_string()]);

    match assigned.outcome().await {
        TaskOutcome::ModelTurn(result) => assert_eq!(result.content_blocks.len(), 1),
        other => panic!("expected model turn, got {other:?}"),
    }
}

#[tokio::test]
async fn provider_error_metadata_survives_the_worker_gateway() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, mut control_rx, _handle) =
        register_test_worker(&gateway, "worker-provider-error").await;
    let assigned = gateway
        .assign_model_turn(&session_id, "task-provider-error", model_turn_spec())
        .await
        .expect("assignment accepted");
    let _ = control_rx.recv().await.expect("assignment frame");

    gateway
        .inner
        .handle_worker_message(
            &session_id,
            WorkerSessionRequest {
                body: Some(worker_session_request::Body::TaskFailed(TaskFailed {
                    task_id: "task-provider-error".to_string(),
                    error: Some(ErrorInfo {
                        failure: Some(provider_failure(
                            "anthropic provider HTTP 429 failed: rate limited",
                            true,
                        )),
                        provider_status: 429,
                        provider: "anthropic".to_string(),
                        provider_request_id: "request-429".to_string(),
                        provider_error_type: "rate_limit_error".to_string(),
                        provider_error_code: "rate_limit_exceeded".to_string(),
                    }),
                })),
            },
        )
        .await;

    match assigned.outcome().await {
        TaskOutcome::Failed(error) => {
            assert_eq!(error.provider_status, 429);
            assert!(error.failure.as_ref().expect("typed failure").retryable);
            assert_eq!(error.provider, "anthropic");
            assert_eq!(error.provider_request_id, "request-429");
            assert_eq!(error.provider_error_type, "rate_limit_error");
            assert_eq!(error.provider_error_code, "rate_limit_exceeded");
        }
        other => panic!("expected provider failure, got {other:?}"),
    }
}

#[tokio::test]
async fn disconnect_resolves_inflight_tasks_lost() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, _control_rx, _handle) = register_test_worker(&gateway, "worker-b").await;
    let assigned = gateway
        .assign_model_turn(&session_id, "task-1", model_turn_spec())
        .await
        .expect("assignment accepted");

    assert!(gateway.inner.remove_worker(&session_id).await);
    assert!(matches!(assigned.outcome().await, TaskOutcome::Lost));
}

#[tokio::test]
async fn rehello_mints_new_session_and_fences_prior_tasks() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_one, _control_rx_one, _handle_one) =
        register_test_worker(&gateway, "worker-c").await;
    let assigned = gateway
        .assign_model_turn(&session_one, "task-1", model_turn_spec())
        .await
        .expect("assignment accepted");

    // A reconnect for the same worker_id mints a distinct session and fences
    // the first one's tasks.
    let (session_two, _control_rx_two, _handle_two) =
        register_test_worker(&gateway, "worker-c").await;
    assert_ne!(session_one, session_two);
    assert_eq!(gateway.connected_worker_count().await, 1);
    assert!(matches!(assigned.outcome().await, TaskOutcome::Lost));
}

#[tokio::test]
async fn stale_worker_is_expired_and_tasks_resolve_lost() {
    let gateway = RuntimeWorkerGateway::new(None, Duration::from_millis(10));
    let (session_id, _control_rx, handle) = register_test_worker(&gateway, "worker-d").await;
    let assigned = gateway
        .assign_model_turn(&session_id, "task-1", model_turn_spec())
        .await
        .expect("assignment accepted");

    // Backdate the heartbeat well past the timeout.
    *handle.last_heartbeat.lock().await = Instant::now() - Duration::from_secs(60);
    let expired = gateway.expire_stale_workers().await;
    assert_eq!(expired, vec![session_id]);
    assert_eq!(gateway.connected_worker_count().await, 0);
    assert!(matches!(assigned.outcome().await, TaskOutcome::Lost));
}

#[tokio::test]
async fn draining_worker_rejects_new_tasks() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, _control_rx, handle) = register_test_worker(&gateway, "worker-e").await;
    handle.close_admission().await;
    let err = gateway
        .assign_model_turn(&session_id, "task-1", model_turn_spec())
        .await
        .expect_err("draining worker must reject");
    assert_eq!(err, AssignmentError::Draining(session_id));
}

#[tokio::test]
async fn adapter_health_projection_tracks_connection_and_drain_only() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (_session_id, _control_rx, handle) = register_test_worker(&gateway, "worker-health").await;

    assert_eq!(
        gateway.connected_worker_adapters().await,
        vec![InferenceAdapter::AnthropicMessages]
    );
    assert!(
        gateway
            .has_connected_worker_for_adapter(InferenceAdapter::AnthropicMessages)
            .await
    );

    handle.close_admission().await;
    assert!(
        !gateway
            .has_connected_worker_for_adapter(InferenceAdapter::AnthropicMessages)
            .await
    );
}

#[tokio::test]
async fn worker_channel_backpressure_waits_before_assigning_provider_work() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (control_tx, mut control_rx) = mpsc::channel(1);
    control_tx
        .send(Ok(WorkerSessionResponse {
            body: Some(worker_session_response::Body::HelloAck(HelloAck {
                worker_session_id: "prefill".to_string(),
                ..Default::default()
            })),
        }))
        .await
        .expect("prefill bounded channel");
    let (fence_tx, _fence_rx) = oneshot::channel();
    let session_id = Uuid::new_v4().to_string();
    let handle = Arc::new(WorkerHandle::new(
        "worker-backpressure".to_string(),
        session_id.clone(),
        control_tx,
        vec![InferenceAdapter::AnthropicMessages],
        fence_tx,
    ));
    gateway
        .inner
        .register_worker(handle)
        .await
        .expect("register worker");

    let gateway_for_assignment = gateway.clone();
    let session_for_assignment = session_id.clone();
    let assignment = tokio::spawn(async move {
        gateway_for_assignment
            .assign_model_turn(
                &session_for_assignment,
                "queued-provider-task",
                model_turn_spec(),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(!assignment.is_finished());
    let _prefill = control_rx.recv().await.expect("prefill frame");
    let assigned = assignment
        .await
        .expect("assignment task joins")
        .expect("assignment admitted after channel frees");
    let frame = control_rx
        .recv()
        .await
        .expect("assignment frame")
        .expect("valid control frame");
    let task = match frame.body {
        Some(worker_session_response::Body::AssignTask(task)) => task,
        other => panic!("expected assignment, got {other:?}"),
    };
    assert_eq!(task.task_id, "queued-provider-task");
    assert!(matches!(task.spec, Some(assign_task::Spec::ModelTurn(_))));
    drop(assigned);
}

#[tokio::test]
async fn saturated_control_channel_cancels_waiters_and_keeps_drain_bounded() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, _control_rx, handle) =
        register_test_worker(&gateway, "worker-saturated-drain").await;
    saturate_test_worker_control_channel(&handle);

    let assigning_gateway = gateway.clone();
    let assigning_session = session_id.clone();
    let assignment = tokio::spawn(async move {
        assigning_gateway
            .assign_model_turn(
                &assigning_session,
                "waiting-on-saturated-channel",
                model_turn_spec(),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(!assignment.is_finished());

    let started = Instant::now();
    let report = tokio::time::timeout(
        Duration::from_millis(250),
        gateway.drain_all_workers(Duration::from_millis(30)),
    )
    .await
    .expect("saturated worker drain must respect its shared deadline");
    assert!(started.elapsed() < Duration::from_millis(250));
    assert_eq!(
        report,
        WorkerDrainReport {
            requested: 1,
            graceful: 0,
            forced: 1,
        }
    );
    let error = assignment
        .await
        .expect("assignment task joins")
        .expect_err("closing admission cancels a queued assignment");
    assert_eq!(error, AssignmentError::Draining(session_id));
    assert!(handle.tasks().pending.is_empty());
}

#[tokio::test]
async fn worker_going_away_is_a_monotonic_admission_fence() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, _control_rx, handle) =
        register_test_worker(&gateway, "worker-going-away").await;
    saturate_test_worker_control_channel(&handle);
    let assigning_gateway = gateway.clone();
    let assigning_session = session_id.clone();
    let assignment = tokio::spawn(async move {
        assigning_gateway
            .assign_model_turn(
                &assigning_session,
                "waiting-before-going-away",
                model_turn_spec(),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(!assignment.is_finished());
    gateway
        .inner
        .handle_worker_message(
            &session_id,
            WorkerSessionRequest {
                body: Some(worker_session_request::Body::GoingAway(
                    athena_proto::runtime::worker::v1::GoingAway { grace_seconds: 1 },
                )),
            },
        )
        .await;
    assert_eq!(
        assignment
            .await
            .expect("assignment task joins")
            .expect_err("GoingAway must cancel channel-capacity waiters"),
        AssignmentError::Draining(session_id.clone())
    );
    gateway
        .inner
        .handle_worker_message(
            &session_id,
            WorkerSessionRequest {
                body: Some(worker_session_request::Body::Heartbeat(Heartbeat {
                    drain_state: DrainState::Active as i32,
                })),
            },
        )
        .await;

    assert!(handle.admission_closed.is_cancelled());
    let error = gateway
        .assign_model_turn(&session_id, "after-going-away", model_turn_spec())
        .await
        .expect_err("going-away worker must leave assignment selection");
    assert_eq!(error, AssignmentError::Draining(session_id));
}

#[tokio::test]
async fn draining_heartbeat_cancels_channel_capacity_waiters_monotonically() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, _control_rx, handle) =
        register_test_worker(&gateway, "worker-heartbeat-draining").await;
    saturate_test_worker_control_channel(&handle);
    let assigning_gateway = gateway.clone();
    let assigning_session = session_id.clone();
    let assignment = tokio::spawn(async move {
        assigning_gateway
            .assign_model_turn(
                &assigning_session,
                "waiting-before-draining-heartbeat",
                model_turn_spec(),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(!assignment.is_finished());

    gateway
        .inner
        .handle_worker_message(
            &session_id,
            WorkerSessionRequest {
                body: Some(worker_session_request::Body::Heartbeat(Heartbeat {
                    drain_state: DrainState::Draining as i32,
                })),
            },
        )
        .await;
    assert_eq!(
        assignment
            .await
            .expect("assignment task joins")
            .expect_err("draining heartbeat must cancel channel-capacity waiters"),
        AssignmentError::Draining(session_id.clone())
    );

    gateway
        .inner
        .handle_worker_message(
            &session_id,
            WorkerSessionRequest {
                body: Some(worker_session_request::Body::Heartbeat(Heartbeat {
                    drain_state: DrainState::Active as i32,
                })),
            },
        )
        .await;
    assert!(handle.admission_closed.is_cancelled());
}

#[tokio::test]
async fn forced_drain_finishes_while_an_admitted_handoff_waits_for_its_receipt() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (id, mut frames, _handle) = register_test_worker(&gateway, "handoff").await;
    let active = gateway
        .assign_model_turn(&id, "active", model_turn_spec())
        .await
        .unwrap();
    frames.recv().await.unwrap().unwrap();
    let spec = model_turn_spec();
    let handoff = gateway
        .reserve_model_turn(&spec)
        .await
        .unwrap()
        .ready("handoff".into())
        .await
        .unwrap();

    let report = tokio::time::timeout(
        Duration::from_secs(1),
        gateway.drain_all_workers(Duration::from_millis(20)),
    )
    .await
    .unwrap();
    assert_eq!(report.forced, 1);
    assert!(matches!(active.outcome().await, TaskOutcome::Lost));
    assert!(matches!(
        handoff
            .send(assign_task::Spec::ModelTurn(spec), None)
            .outcome()
            .await,
        TaskOutcome::Lost
    ));
    assert!(frames.try_recv().is_err());
}

#[tokio::test]
async fn gateway_drain_all_fences_every_worker_at_one_bounded_deadline() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_a, mut control_a, _handle_a) =
        register_test_worker(&gateway, "worker-drain-a").await;
    let (session_b, mut control_b, _handle_b) =
        register_test_worker(&gateway, "worker-drain-b").await;
    let assigned_a = gateway
        .assign_model_turn(&session_a, "task-a", model_turn_spec())
        .await
        .expect("first assignment");
    let assigned_b = gateway
        .assign_model_turn(&session_b, "task-b", model_turn_spec())
        .await
        .expect("second assignment");
    let _ = control_a.recv().await.expect("assignment a");
    let _ = control_b.recv().await.expect("assignment b");

    let draining_gateway = gateway.clone();
    let started = Instant::now();
    let draining = tokio::spawn(async move {
        draining_gateway
            .drain_all_workers(Duration::from_millis(30))
            .await
    });
    for control in [&mut control_a, &mut control_b] {
        let frame = control.recv().await.expect("drain frame").unwrap();
        assert!(matches!(
            frame.body,
            Some(worker_session_response::Body::Drain(_))
        ));
    }
    assert!(matches!(
        gateway
            .assign_model_turn(&session_a, "after-drain", model_turn_spec())
            .await,
        Err(AssignmentError::Draining(_))
    ));

    let report = tokio::time::timeout(Duration::from_millis(250), draining)
        .await
        .expect("gateway drain is bounded")
        .expect("drain task joins");
    assert_eq!(
        report,
        WorkerDrainReport {
            requested: 2,
            graceful: 0,
            forced: 2,
        }
    );
    assert!(started.elapsed() < Duration::from_millis(250));
    assert_eq!(gateway.connected_worker_count().await, 0);
    assert!(matches!(assigned_a.outcome().await, TaskOutcome::Lost));
    assert!(matches!(assigned_b.outcome().await, TaskOutcome::Lost));
}

#[tokio::test]
async fn select_worker_prefers_least_loaded_and_honors_adapter() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (busy, _rx_busy, busy_handle) = register_test_worker(&gateway, "worker-busy").await;
    let (idle, _rx_idle, _idle_handle) = register_test_worker(&gateway, "worker-idle").await;

    // Give the "busy" worker an in-flight task so it is more loaded.
    gateway
        .assign_model_turn(&busy, "task-busy", model_turn_spec())
        .await
        .expect("assign to busy");
    assert_eq!(busy_handle.tasks().pending.len(), 1);

    assert_eq!(
        gateway
            .inner
            .select_worker(Some(InferenceAdapter::AnthropicMessages))
            .await
            .as_deref(),
        Some(idle.as_str())
    );
    // No worker advertises an adapter they never announced.
    assert!(gateway
        .inner
        .select_worker(Some(InferenceAdapter::OpenaiResponses))
        .await
        .is_none());
}

#[tokio::test]
async fn dispatch_without_eligible_worker_errors() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let target = SessionDeltaTarget {
        transcript_id: Uuid::new_v4(),
        directive_id: Uuid::new_v4(),
        stream_occurrence_id: Uuid::new_v4(),
    };
    let err = gateway
        .dispatch_model_turn("task-1", model_turn_spec(), target)
        .await
        .expect_err("no worker should fail closed");
    assert_eq!(
        err,
        AssignmentError::NoCompatibleWorkerConnected(
            InferenceAdapter::AnthropicMessages
                .as_str_name()
                .to_string()
        )
    );
}

#[tokio::test]
async fn dispatch_derives_capability_from_the_immutable_target() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (_anthropic_session, mut anthropic_rx) = gateway
        .test_connect_worker_for_adapters(
            "worker-anthropic",
            &[InferenceAdapter::AnthropicMessages],
        )
        .await;
    let (_openai_session, mut openai_rx) = gateway
        .test_connect_worker_for_adapters("worker-openai", &[InferenceAdapter::OpenaiResponses])
        .await;
    let mut spec = model_turn_spec();
    let inference_target = spec.inference_target.as_mut().unwrap();
    inference_target.adapter = InferenceAdapter::OpenaiResponses as i32;
    inference_target.endpoint_url = "https://api.openai.com/v1/responses".to_string();
    inference_target.auth_scheme = InferenceAuthScheme::Bearer as i32;
    inference_target.auth_header_name.clear();
    let target = SessionDeltaTarget {
        transcript_id: Uuid::new_v4(),
        directive_id: Uuid::new_v4(),
        stream_occurrence_id: Uuid::new_v4(),
    };

    let _assigned = gateway
        .dispatch_model_turn("task-openai", spec, target)
        .await
        .expect("typed target selects a compatible worker");

    assert!(anthropic_rx.try_recv().is_err());
    assert!(matches!(
        openai_rx
            .recv()
            .await
            .expect("OpenAI worker assignment")
            .unwrap()
            .body,
        Some(worker_session_response::Body::AssignTask(_))
    ));
}

#[tokio::test]
async fn dispatch_rejects_an_incomplete_target_before_placement() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let target = SessionDeltaTarget {
        transcript_id: Uuid::new_v4(),
        directive_id: Uuid::new_v4(),
        stream_occurrence_id: Uuid::new_v4(),
    };

    let error = gateway
        .dispatch_model_turn("task-invalid", ModelTurnSpec::default(), target)
        .await
        .expect_err("missing target must fail at the typed boundary");
    assert_eq!(
        error,
        AssignmentError::InvalidInferenceTarget("inference_target is required".to_string())
    );
}

async fn spawn_gateway(gateway: RuntimeWorkerGateway) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    tokio::spawn(async move {
        Server::builder()
            .add_service(worker_gateway_service(gateway))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    addr
}

#[tokio::test]
async fn first_worker_with_a_non_release_catalog_is_rejected() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let addr = spawn_gateway(gateway.clone()).await;
    let mut client = RuntimeWorkerGatewayServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("client connects");
    let (worker_tx, worker_rx) = mpsc::channel::<WorkerSessionRequest>(1);
    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::Hello(Hello {
                worker_id: "wrong-catalog-worker".to_string(),
                version: "test".to_string(),
                adapters: vec![InferenceAdapter::AnthropicMessages as i32],
                tool_catalog_hash: "uniformly-wrong-catalog".to_string(),
                protocol_revision: RuntimeWorkerProtocolRevision::OrderedContext as i32,
            })),
        })
        .await
        .unwrap();

    let mut control = client
        .worker_session(ReceiverStream::new(worker_rx))
        .await
        .expect("stream opens")
        .into_inner();
    let error = control
        .next()
        .await
        .expect("catalog rejection is returned")
        .expect_err("wrong catalog must not receive HelloAck");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(gateway.connected_worker_count().await, 0);
}

// Full tonic round trip: a real client connects, says Hello, is assigned an
// echo task, and the fake worker streams a delta + completes.
#[tokio::test]
async fn end_to_end_echo_round_trip_over_grpc() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let addr = spawn_gateway(gateway.clone()).await;

    let mut client = RuntimeWorkerGatewayServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("client connects");

    let (worker_tx, worker_rx) = mpsc::channel::<WorkerSessionRequest>(16);
    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::Hello(Hello {
                worker_id: "worker-e2e".to_string(),
                version: "test".to_string(),
                adapters: vec![InferenceAdapter::AnthropicMessages as i32],
                tool_catalog_hash: athena_core_control::session_tool_catalog_hash().to_string(),
                protocol_revision: RuntimeWorkerProtocolRevision::OrderedContext as i32,
            })),
        })
        .await
        .unwrap();

    let mut control = client
        .worker_session(ReceiverStream::new(worker_rx))
        .await
        .expect("stream opens")
        .into_inner();

    // The fake worker responds to control frames.
    let worker_tx_for_task = worker_tx.clone();
    let (session_tx, session_rx) = oneshot::channel::<String>();
    tokio::spawn(async move {
        let mut session_tx = Some(session_tx);
        while let Some(Ok(frame)) = control.next().await {
            match frame.body {
                Some(worker_session_response::Body::HelloAck(ack)) => {
                    if let Some(tx) = session_tx.take() {
                        let _ = tx.send(ack.worker_session_id);
                    }
                }
                Some(worker_session_response::Body::AssignTask(assign)) => {
                    let task_id = assign.task_id.clone();
                    worker_tx_for_task
                        .send(WorkerSessionRequest {
                            body: Some(worker_session_request::Body::TaskEvent(TaskEvent {
                                task_id: task_id.clone(),
                                seq: 1,
                                event: Some(task_event::Event::TextDelta(TextDelta {
                                    stream_key: "assistant".to_string(),
                                    delta: "echo".to_string(),
                                })),
                            })),
                        })
                        .await
                        .unwrap();
                    worker_tx_for_task
                        .send(WorkerSessionRequest {
                            body: Some(worker_session_request::Body::TaskCompleted(
                                TaskCompleted {
                                    task_id,
                                    result: Some(task_completed::Result::ModelTurn(
                                        ModelTurnResult {
                                            content_blocks: vec![text_block("echo")],
                                            ..ModelTurnResult::default()
                                        },
                                    )),
                                },
                            )),
                        })
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    });

    let session_id = session_rx.await.expect("hello ack");
    // Capabilities advertised at Hello are captured against the session.
    assert_eq!(
        gateway.worker_adapters(&session_id).await,
        Some(vec![InferenceAdapter::AnthropicMessages])
    );
    let mut assigned = gateway
        .assign_model_turn(&session_id, "task-e2e", model_turn_spec())
        .await
        .expect("assignment accepted");

    let mut deltas = Vec::new();
    while let Some(event) = assigned.events.recv().await {
        deltas.push(event.delta);
    }
    assert_eq!(deltas, vec!["echo".to_string()]);
    match assigned.outcome().await {
        TaskOutcome::ModelTurn(result) => assert_eq!(result.content_blocks.len(), 1),
        other => panic!("expected model turn, got {other:?}"),
    }
}

#[tokio::test]
async fn end_to_end_messages_larger_than_grpc_default_cross_the_boundary() {
    const LARGE_PAYLOAD_BYTES: usize = 5 * 1024 * 1024;

    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let addr = spawn_gateway(gateway.clone()).await;
    let mut client = RuntimeWorkerGatewayServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("client connects")
        .max_decoding_message_size(RUNTIME_WORKER_MAX_MESSAGE_BYTES)
        .max_encoding_message_size(RUNTIME_WORKER_MAX_MESSAGE_BYTES);

    let (worker_tx, worker_rx) = mpsc::channel::<WorkerSessionRequest>(4);
    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::Hello(Hello {
                worker_id: "worker-large-message".to_string(),
                version: "test".to_string(),
                adapters: vec![InferenceAdapter::AnthropicMessages as i32],
                tool_catalog_hash: athena_core_control::session_tool_catalog_hash().to_string(),
                protocol_revision: RuntimeWorkerProtocolRevision::OrderedContext as i32,
            })),
        })
        .await
        .unwrap();

    let mut control = client
        .worker_session(ReceiverStream::new(worker_rx))
        .await
        .expect("stream opens")
        .into_inner();
    let ack = control.next().await.unwrap().unwrap();
    let Some(worker_session_response::Body::HelloAck(ack)) = ack.body else {
        panic!("worker must receive HelloAck first");
    };

    let large_result = "r".repeat(LARGE_PAYLOAD_BYTES);
    let worker_tx_for_task = worker_tx.clone();
    tokio::spawn(async move {
        let frame = control.next().await.unwrap().unwrap();
        let Some(worker_session_response::Body::AssignTask(assign)) = frame.body else {
            panic!("worker must receive an assignment");
        };
        let Some(assign_task::Spec::ModelTurn(spec)) = assign.spec else {
            panic!("worker must receive a model-turn assignment");
        };
        assert!(
            spec.context_inputs
                .unwrap()
                .latest_summary
                .expect("assignment carries the large payload")
                .utf8_json
                .len()
                > 4 * 1024 * 1024
        );
        worker_tx_for_task
            .send(WorkerSessionRequest {
                body: Some(worker_session_request::Body::TaskCompleted(TaskCompleted {
                    task_id: assign.task_id,
                    result: Some(task_completed::Result::ModelTurn(ModelTurnResult {
                        content_blocks: vec![text_block(&large_result)],
                        ..ModelTurnResult::default()
                    })),
                })),
            })
            .await
            .unwrap();
    });

    let mut spec = model_turn_spec();
    spec.context_inputs
        .get_or_insert_with(Default::default)
        .latest_summary = Some(JsonObject {
        utf8_json: format!(r#"{{"text":"{}"}}"#, "a".repeat(LARGE_PAYLOAD_BYTES)).into_bytes(),
    });
    let assigned = gateway
        .assign_model_turn(&ack.worker_session_id, "task-large-message", spec)
        .await
        .expect("large assignment accepted");

    match assigned.outcome().await {
        TaskOutcome::ModelTurn(result) => {
            let Some(model_content_block::Kind::Text(text)) = result
                .content_blocks
                .into_iter()
                .next()
                .and_then(|block| block.kind)
            else {
                panic!("large completion must contain text");
            };
            assert_eq!(text.text.len(), LARGE_PAYLOAD_BYTES);
        }
        other => panic!("expected model turn, got {other:?}"),
    }
}

// A heartbeat keeps a live gRPC worker from being expired.
#[tokio::test]
async fn end_to_end_heartbeat_keeps_worker_alive() {
    let gateway = RuntimeWorkerGateway::new(None, Duration::from_millis(200));
    let addr = spawn_gateway(gateway.clone()).await;
    let mut client = RuntimeWorkerGatewayServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("client connects");

    let (worker_tx, worker_rx) = mpsc::channel::<WorkerSessionRequest>(16);
    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::Hello(Hello {
                worker_id: "worker-hb".to_string(),
                version: "test".to_string(),
                adapters: vec![InferenceAdapter::AnthropicMessages as i32],
                tool_catalog_hash: athena_core_control::session_tool_catalog_hash().to_string(),
                protocol_revision: RuntimeWorkerProtocolRevision::OrderedContext as i32,
            })),
        })
        .await
        .unwrap();

    let mut control = client
        .worker_session(ReceiverStream::new(worker_rx))
        .await
        .expect("stream opens")
        .into_inner();
    // Drain the HelloAck.
    let ack = control.next().await.unwrap().unwrap();
    assert!(matches!(
        ack.body,
        Some(worker_session_response::Body::HelloAck(_))
    ));

    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::Heartbeat(Heartbeat {
                drain_state: DrainState::Active as i32,
            })),
        })
        .await
        .unwrap();

    // Give the heartbeat time to land, then confirm the worker is present.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(gateway.connected_worker_count().await, 1);
    assert!(gateway.expire_stale_workers().await.is_empty());
}

#[tokio::test]
async fn listener_shutdown_drains_worker_before_tonic_stops() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let gateway = RuntimeWorkerGateway::with_options(GatewayOptions {
        worker_token: None,
        heartbeat_timeout: DEFAULT_HEARTBEAT_TIMEOUT,
        shutdown_grace: Duration::from_millis(200),
        echo_selftest: false,
        session_fanout: None,
    });
    let shutdown = tokio_util::sync::CancellationToken::new();
    let serving_gateway = gateway.clone();
    let serving_shutdown = shutdown.clone();
    let serving =
        tokio::spawn(
            async move { serve_worker_gateway(serving_gateway, addr, serving_shutdown).await },
        );

    let mut connected = None;
    for _ in 0..50 {
        match RuntimeWorkerGatewayServiceClient::connect(format!("http://{addr}")).await {
            Ok(client) => {
                connected = Some(client);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    let mut client = connected.expect("gateway listener starts");
    let (worker_tx, worker_rx) = mpsc::channel::<WorkerSessionRequest>(8);
    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::Hello(Hello {
                worker_id: "worker-shutdown".to_string(),
                version: "test".to_string(),
                adapters: vec![InferenceAdapter::AnthropicMessages as i32],
                tool_catalog_hash: athena_core_control::session_tool_catalog_hash().to_string(),
                protocol_revision: RuntimeWorkerProtocolRevision::OrderedContext as i32,
            })),
        })
        .await
        .unwrap();
    let mut control = client
        .worker_session(ReceiverStream::new(worker_rx))
        .await
        .expect("stream opens")
        .into_inner();
    let ack = control.next().await.unwrap().unwrap();
    let session_id = match ack.body {
        Some(worker_session_response::Body::HelloAck(ack)) => ack.worker_session_id,
        other => panic!("expected HelloAck, got {other:?}"),
    };
    let assigned = gateway
        .assign_model_turn(&session_id, "shutdown-task", model_turn_spec())
        .await
        .expect("active task is delivered before shutdown");
    let assignment = control.next().await.unwrap().unwrap();
    assert!(matches!(
        assignment.body,
        Some(worker_session_response::Body::AssignTask(_))
    ));

    shutdown.cancel();
    let drain = tokio::time::timeout(Duration::from_millis(150), control.next())
        .await
        .expect("Drain arrives while listener remains live")
        .expect("control frame")
        .expect("valid control frame");
    assert!(matches!(
        drain.body,
        Some(worker_session_response::Body::Drain(_))
    ));
    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::GoingAway(
                athena_proto::runtime::worker::v1::GoingAway { grace_seconds: 1 },
            )),
        })
        .await
        .unwrap();
    worker_tx
        .send(WorkerSessionRequest {
            body: Some(worker_session_request::Body::TaskCancelled(
                athena_proto::runtime::worker::v1::TaskCancelled {
                    task_id: "shutdown-task".to_string(),
                },
            )),
        })
        .await
        .unwrap();
    drop(worker_tx);

    tokio::time::timeout(Duration::from_secs(1), serving)
        .await
        .expect("gateway shutdown is bounded")
        .expect("gateway task joins")
        .expect("gateway serves cleanly");
    assert!(matches!(assigned.outcome().await, TaskOutcome::Cancelled));
    assert_eq!(gateway.connected_worker_count().await, 0);
}

#[tokio::test]
async fn fencing_worker_without_terminal_frame_marks_assignment_lost() {
    let gateway = RuntimeWorkerGateway::new(None, DEFAULT_HEARTBEAT_TIMEOUT);
    let (session_id, mut control, _handle) =
        register_test_worker(&gateway, "worker-lost-stream").await;
    let assigned = gateway
        .assign_model_turn(&session_id, "lost-stream-task", model_turn_spec())
        .await
        .expect("assignment accepted");
    let assignment = control
        .recv()
        .await
        .expect("assignment frame")
        .expect("valid frame");
    assert!(matches!(
        assignment.body,
        Some(worker_session_response::Body::AssignTask(_))
    ));

    assert!(gateway.inner.remove_worker(&session_id).await);

    let outcome = tokio::time::timeout(Duration::from_secs(1), assigned.outcome())
        .await
        .expect("fence resolves task");
    assert!(matches!(outcome, TaskOutcome::Lost));
    assert_eq!(gateway.connected_worker_count().await, 0);
}
