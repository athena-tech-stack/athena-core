use super::*;
use athena_core_control::workflow_model::executable_test_support as xt;
use athena_proto::runtime::endpoint::v1::{
    attempt_event, attempt_resource_created, AttemptFailed, AttemptKilled, AttemptResourceCreated,
    ProcessResourceIdentity,
};
use sqlx::postgres::PgPoolOptions;

#[path = "team_access_tests.rs"]
mod team_access_tests;

fn process_resource_report() -> AttemptResourceCreated {
    AttemptResourceCreated {
        resource: Some(attempt_resource_created::Resource::Process(
            ProcessResourceIdentity {
                pid: 123,
                process_start_id: "test-process-start".into(),
                process_group_id: 123,
            },
        )),
    }
}

struct LogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

#[tokio::test]
async fn restarted_endpoint_settles_journaled_worker_loss_through_retry_capacity_and_gates() {
    use athena_core_control::{GateActionDefinition, GatePredicate, RunStatus};
    use athena_core_control_service::store::compute_endpoints::{
        connect_compute_endpoint, ComputeEndpointBackendRegistration, ConnectComputeEndpoint,
    };
    use athena_core_control_service::store::{
        AttemptDispatchClaim, GateCreate, TerminalPayloadScan,
    };
    use athena_proto::runtime::endpoint::v1::ActiveAttempt;

    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    for retry_limit in [0, 1] {
        let (sink, mut identity, attempt_id, mut dispatch_id, _, run_id, backend_id, pool_id) =
            failure_fixture(&url).await;
        sqlx::query!(
            "UPDATE compute_endpoints SET kind = 'daemon', worker_limit = 1 WHERE id = $1",
            identity.compute_endpoint_id
        )
        .execute(sink.store.pool())
        .await
        .unwrap();
        identity.role = athena_proto::runtime::endpoint::v1::EndpointRole::Sync;
        sqlx::query!(
            "UPDATE execution_attempts SET system_retry_limit = $2 WHERE id = $1",
            attempt_id,
            retry_limit,
        )
        .execute(sink.store.pool())
        .await
        .unwrap();
        let gate = sink
            .store
            .create_gate(
                &format!("recovery-gate-{run_id}"),
                GateCreate {
                    run_id,
                    created_by: None,
                    name: "Report terminal worker loss".into(),
                    description: None,
                    predicate: GatePredicate::from_value(
                        json!({"type": "run_status", "status": "failed"}),
                    )
                    .unwrap(),
                    actions: vec![GateActionDefinition::Pause {
                        action_params: Default::default(),
                    }],
                    budget: Some(1),
                    input_schema: None,
                    lazy_wake_model_route_id: None,
                    wake_transcript_seed: None,
                },
            )
            .await
            .unwrap()
            .gate;
        settle_recovery_policy(&sink.store, run_id).await;

        for retry_count in 0..=retry_limit {
            let before_reconnect = sink.store.get_attempt(attempt_id).await.unwrap();
            // A real connection adoption advances the endpoint generation. The
            // old worker has died, but its terminal journal entry still exists.
            let connected = connect_compute_endpoint(
                sink.store.pool(),
                ConnectComputeEndpoint {
                    compute_endpoint_id: identity.compute_endpoint_id,
                    connection_owner_id: sink.runtime.process_id,
                    connection_lease_expires_at: Utc::now() + chrono::Duration::minutes(5),
                    telemetry: json!({}),
                    worker_limit: Some(1),
                    backends: vec![ComputeEndpointBackendRegistration {
                        backend: athena_core_control::discovery_model::ExecutionBackend::Process,
                        lane_limit: Some(1),
                    }],
                    live_endpoint_limit_per_team: None,
                },
            )
            .await
            .unwrap();
            identity.connection_generation =
                connected.endpoint.connection_generation.unwrap() as u64;
            let plan = sink
                .reconcile(
                    &identity,
                    ReconcileSnapshot {
                        snapshot_id: Uuid::new_v4().to_string(),
                        active_attempts: vec![ActiveAttempt {
                            execution_attempt_id: attempt_id.to_string(),
                            dispatch_id: dispatch_id.clone(),
                            compute_endpoint_backend_id: backend_id.to_string(),
                        }],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                plan.attempts[0].disposition,
                AttemptReconcileDisposition::Continue as i32
            );
            let fence = plan.attempts[0].attempt_fence.clone().unwrap();
            let resource = AttemptEvent {
                event_id: Uuid::new_v4().to_string(),
                attempt: Some(fence.clone()),
                event: Some(attempt_event::Event::ResourceCreated(
                    process_resource_report(),
                )),
                ..Default::default()
            };
            assert!(matches!(
                sink.persist_attempt_event(&identity, resource.clone())
                    .await
                    .unwrap(),
                DurableAckDisposition::Applied | DurableAckDisposition::AlreadyApplied
            ));
            let reported = sink.store.get_attempt(attempt_id).await.unwrap();
            assert_eq!(reported.status, before_reconnect.status);
            assert_eq!(reported.started_at, before_reconnect.started_at);
            if before_reconnect.status == AttemptStatus::Running {
                assert_eq!(reported.lease_expires_at, before_reconnect.lease_expires_at);
                assert_eq!(reported.last_observed_at, before_reconnect.last_observed_at);
            }
            assert!(reported.backend_handle.is_some());
            let terminal = AttemptEvent {
                event_id: Uuid::new_v4().to_string(),
                attempt: Some(fence.clone()),
                // Historical drain records must settle without a reason-string
                // compatibility branch or a second recovery policy.
                event: Some(attempt_event::Event::Killed(AttemptKilled {
                    reason: "endpoint_draining".into(),
                    ..Default::default()
                })),
                ..Default::default()
            };
            assert_eq!(
                sink.persist_attempt_event(&identity, terminal.clone())
                    .await
                    .unwrap(),
                DurableAckDisposition::Applied
            );
            let settled = sink.store.get_attempt(attempt_id).await.unwrap();
            assert!(
                settled.dispatch_id.is_none(),
                "terminal evidence must release the worker claim"
            );
            assert_eq!(
                settled.system_retry_count,
                Some((retry_count + 1).min(retry_limit))
            );
            assert_eq!(
                sink.persist_attempt_event(&identity, terminal.clone())
                    .await
                    .unwrap(),
                DurableAckDisposition::StaleRejected
            );
            settle_recovery_policy(&sink.store, run_id).await;

            if retry_count < retry_limit {
                assert_eq!(settled.status, AttemptStatus::PendingPlacement);
                assert!(settled.backend_handle.is_none());
                assert!(settled.compute_endpoint_id.is_none());
                assert!(sink
                    .store
                    .list_gate_firings(gate.gate_id, None, 10)
                    .await
                    .unwrap()
                    .firings
                    .is_empty());
                dispatch_id = Uuid::new_v4().to_string();
                let capability =
                    ActionAttemptCapability::new(format!("recovered-{dispatch_id}")).unwrap();
                sink.store
                    .claim_attempt_dispatch(
                        &format!("recovery-claim-{dispatch_id}"),
                        attempt_id,
                        AttemptDispatchClaim {
                            max_concurrent_attempts_per_run: 1,
                            dispatch_id: dispatch_id.clone(),
                            dispatch_token: capability.expose().into(),
                            claimed_connection_generation: identity.connection_generation as i64,
                            connection_owner_id: Some(sink.runtime.process_id),
                            workspace_id: None,
                            compute_pool_id: pool_id,
                            effective_cache_key: Some("cache-node-a".into()),
                            execution_backend:
                                athena_core_control::discovery_model::ExecutionBackend::Process,
                            compute_endpoint_id: Some(identity.compute_endpoint_id),
                            compute_endpoint_backend_id: backend_id,
                            node_config: Some(json!({})),
                            node_inputs: Some(json!({})),
                            node_environment: Some(json!({})),
                            code_bundle_ref: None,
                            lease_expires_at: Some(Utc::now() + chrono::Duration::minutes(5)),
                            dispatch_message: None,
                            runner_capabilities: athena_core_control::RunnerCapabilities::Process,
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    sink.store.get_attempt(attempt_id).await.unwrap().status,
                    AttemptStatus::Dispatched,
                    "the released endpoint and run slot must admit a new dispatch at capacity one"
                );
                assert_eq!(
                    sink.persist_attempt_event(&identity, terminal)
                        .await
                        .unwrap(),
                    DurableAckDisposition::StaleRejected
                );
                assert_eq!(
                    sink.persist_attempt_event(&identity, resource)
                        .await
                        .unwrap(),
                    DurableAckDisposition::StaleRejected
                );
                assert!(sink
                    .store
                    .get_attempt(attempt_id)
                    .await
                    .unwrap()
                    .backend_handle
                    .is_none());
                let resource_created = AttemptEvent {
                    event_id: Uuid::new_v4().to_string(),
                    attempt: Some(AttemptFence {
                        dispatch_id: dispatch_id.clone(),
                        dispatch_token: capability.expose().into(),
                        ..fence
                    }),
                    event: Some(attempt_event::Event::ResourceCreated(
                        process_resource_report(),
                    )),
                    ..Default::default()
                };
                assert_eq!(
                    sink.persist_attempt_event(&identity, resource_created.clone())
                        .await
                        .unwrap(),
                    DurableAckDisposition::Applied
                );
                assert_eq!(
                    sink.persist_attempt_event(&identity, resource_created)
                        .await
                        .unwrap(),
                    DurableAckDisposition::AlreadyApplied
                );
            } else {
                assert_eq!(settled.status, AttemptStatus::Failed);
            }
        }
        let outcome = sink
            .store
            .finalize_terminal_payload_run(
                &format!("finalize-recovery-{run_id}"),
                run_id,
                false,
                &TerminalPayloadScan::default(),
            )
            .await
            .unwrap();
        assert!(outcome.completed);
        assert_eq!(
            sink.store.get_run_status(run_id).await.unwrap(),
            RunStatus::Failed
        );
        settle_recovery_policy(&sink.store, run_id).await;
        let firings = sink
            .store
            .list_gate_firings(gate.gate_id, None, 10)
            .await
            .unwrap();
        assert_eq!(
            firings.firings.len(),
            1,
            "the ordinary run failure must trigger its gate exactly once"
        );
        settle_recovery_policy(&sink.store, run_id).await;
        assert_eq!(
            sink.store
                .list_gate_firings(gate.gate_id, None, 10)
                .await
                .unwrap(),
            firings
        );
    }
}

async fn settle_recovery_policy(store: &PgCoreControlStore, run_id: Uuid) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let caught_up = sqlx::query_scalar!(
                "SELECT policy.applied_sequence = head.available_sequence AS \"caught_up!\" \
                 FROM run_policy_state policy JOIN run_event_heads head ON head.run_id = policy.run_id \
                 WHERE policy.run_id = $1", run_id,
            ).fetch_one(store.pool()).await.unwrap();
            if caught_up { break; }
            store.evaluate_next_policy_batch(512).await.unwrap();
        }
    }).await.expect("recovery events must pass through the ordinary policy evaluator");
}

#[tokio::test]
async fn reconciliation_preserves_current_dispatch_and_retires_prior_dispatch() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let (sink, identity, attempt_id, dispatch_id, capability, _, backend_id, _) =
        failure_fixture(&url).await;
    let current = athena_proto::runtime::endpoint::v1::ActiveAttempt {
        execution_attempt_id: attempt_id.to_string(),
        dispatch_id: dispatch_id.clone(),
        compute_endpoint_backend_id: backend_id.to_string(),
    };
    let prior = athena_proto::runtime::endpoint::v1::ActiveAttempt {
        dispatch_id: Uuid::new_v4().to_string(),
        ..current.clone()
    };
    // Arrival order must not let old journal state fence the current dispatch.
    for active_attempts in [
        vec![prior.clone(), current.clone()],
        vec![current.clone(), prior.clone()],
    ] {
        let snapshot_id = Uuid::new_v4().to_string();
        let plan = sink
            .reconcile(
                &identity,
                ReconcileSnapshot {
                    snapshot_id: snapshot_id.clone(),
                    active_attempts,
                    ..Default::default()
                },
            )
            .await
            .expect("reconcile both dispatches");
        assert_eq!(plan.snapshot_id, snapshot_id);
        assert_eq!(plan.attempts.len(), 2);
        for action in &plan.attempts {
            assert_eq!(action.execution_attempt_id, attempt_id.to_string());
            if action.dispatch_id == prior.dispatch_id {
                assert_eq!(
                    action.disposition,
                    AttemptReconcileDisposition::Stale as i32
                );
                assert!(action.attempt_fence.is_none());
            } else {
                assert_eq!(action.dispatch_id, dispatch_id);
                assert_eq!(
                    action.disposition,
                    AttemptReconcileDisposition::Continue as i32
                );
                let fence = action.attempt_fence.as_ref().expect("current capability");
                assert_eq!(fence.execution_attempt_id, current.execution_attempt_id);
                assert_eq!(fence.dispatch_id, dispatch_id);
                assert_eq!(
                    fence.compute_endpoint_backend_id,
                    current.compute_endpoint_backend_id
                );
                assert!(verify_recovery_capability(
                    &fence.dispatch_token,
                    &capability,
                    RecoveryCapabilityClaims {
                        execution_attempt_id: attempt_id,
                        dispatch_id: &dispatch_id,
                        compute_endpoint_id: identity.compute_endpoint_id,
                        compute_endpoint_backend_id: backend_id,
                        connection_generation: identity.connection_generation as i64,
                    },
                ));
            }
        }
        let stored = sink
            .store
            .get_attempt(attempt_id)
            .await
            .expect("current attempt");
        assert_eq!(stored.status, AttemptStatus::Running);
        assert_eq!(stored.dispatch_id.as_deref(), Some(dispatch_id.as_str()));
    }
}

impl std::io::Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn endpoint_failure_retry_and_killed_reason_are_canonical() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || LogWriter(logs.clone())
        })
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let diagnostic = athena_proto::runtime::block::v1::EventDeliveryDiagnostic {
        unconfirmed_count: 2,
        first_event_id: "missing-first".into(),
        last_event_id: "missing-last".into(),
        last_error: "UNAVAILABLE: telemetry test".into(),
    };
    let (
        sink,
        identity,
        attempt_id,
        dispatch_id,
        dispatch_capability,
        run_id,
        backend_id,
        compute_pool_id,
    ) = failure_fixture(&url).await;
    let pool = sink.store.pool().clone();
    let endpoint_id = identity.compute_endpoint_id;
    let recovery_capability = mint_recovery_capability(
        &dispatch_capability,
        RecoveryCapabilityClaims {
            execution_attempt_id: attempt_id,
            dispatch_id: &dispatch_id,
            compute_endpoint_id: endpoint_id,
            compute_endpoint_backend_id: backend_id,
            connection_generation: 1,
        },
    );
    let event_id = Uuid::new_v4();
    let event = AttemptEvent {
        event_id: event_id.to_string(),
        attempt: Some(AttemptFence {
            execution_attempt_id: attempt_id.to_string(),
            dispatch_id: dispatch_id.clone(),
            dispatch_token: recovery_capability,
            compute_endpoint_backend_id: backend_id.to_string(),
        }),
        event: Some(attempt_event::Event::Failed(AttemptFailed {
            failure: Some(athena_proto::common::v1::Failure {
                code: "endpoint_restarted".to_owned(),
                message: "endpoint process restarted".to_owned(),
                retryable: true,
                kind: athena_proto::common::v1::FailureKind::Unavailable as i32,
                certainty: athena_proto::common::v1::FailureCertainty::Known as i32,
            }),
            traceback: String::new(),
            event_delivery_diagnostic: Some(diagnostic.clone()),
        })),
        ..AttemptEvent::default()
    };

    assert_eq!(
        sink.persist_attempt_event(&identity, event.clone())
            .await
            .expect("retryable endpoint failure"),
        DurableAckDisposition::Applied,
    );
    let row = sqlx::query!(
        "SELECT status, system_retry_count, dispatch_id, compute_endpoint_id \
         FROM execution_attempts WHERE id = $1",
        attempt_id,
    )
    .fetch_one(&pool)
    .await
    .expect("requeued attempt");
    assert_eq!(
        String::from_utf8(logs.lock().unwrap().clone())
            .unwrap()
            .matches("block worker finished with unconfirmed telemetry delivery")
            .count(),
        1
    );
    assert_eq!(row.status, "pending_placement");
    assert_eq!(row.system_retry_count, 1);
    assert!(row.dispatch_id.is_none());
    assert!(row.compute_endpoint_id.is_none());

    assert_eq!(
        sink.persist_attempt_event(&identity, event)
            .await
            .expect("committed event replay is safely retired"),
        DurableAckDisposition::StaleRejected,
    );
    let unchanged = sqlx::query!(
        "SELECT status, system_retry_count FROM execution_attempts WHERE id = $1",
        attempt_id,
    )
    .fetch_one(&pool)
    .await
    .expect("unchanged replay");
    assert_eq!(unchanged.status, "pending_placement");
    assert_eq!(unchanged.system_retry_count, 1);
    let available_sequence = sqlx::query_scalar!(
        "SELECT available_sequence FROM run_event_heads WHERE run_id = $1",
        run_id,
    )
    .fetch_one(&pool)
    .await
    .expect("available policy sequence");
    sqlx::query!(
        "UPDATE run_policy_state \
         SET applied_sequence = $2, retry_count = 0, retry_after = NULL, \
             last_error = NULL, last_error_at = NULL \
         WHERE run_id = $1",
        run_id,
        available_sequence,
    )
    .execute(&pool)
    .await
    .expect("advance policy cursor for reclaim");

    let killed_dispatch_id = Uuid::new_v4().to_string();
    let killed_capability = ActionAttemptCapability::new(format!("killed-endpoint-{attempt_id}"))
        .expect("killed dispatch capability");
    sink.store
        .claim_attempt_dispatch(
            &format!("killed-endpoint-claim-{attempt_id}"),
            attempt_id,
            athena_core_control_service::store::AttemptDispatchClaim {
                max_concurrent_attempts_per_run: 10_000,
                dispatch_id: killed_dispatch_id.clone(),
                dispatch_token: killed_capability.expose().to_owned(),
                claimed_connection_generation: 1,
                connection_owner_id: Some(sink.runtime.process_id),
                workspace_id: None,
                compute_pool_id,
                effective_cache_key: Some("cache-node-a-killed".to_owned()),
                execution_backend: athena_core_control::discovery_model::ExecutionBackend::Process,
                compute_endpoint_id: Some(endpoint_id),
                compute_endpoint_backend_id: backend_id,
                node_config: Some(json!({})),
                node_inputs: Some(json!({})),
                node_environment: Some(json!({})),
                code_bundle_ref: None,
                lease_expires_at: Some(Utc::now() + chrono::Duration::minutes(5)),
                dispatch_message: None,
                runner_capabilities: athena_core_control::RunnerCapabilities::Process,
            },
        )
        .await
        .expect("reclaim retryable attempt");
    let killed_fence = AttemptFence {
        execution_attempt_id: attempt_id.to_string(),
        dispatch_id: killed_dispatch_id,
        dispatch_token: killed_capability.expose().to_owned(),
        compute_endpoint_backend_id: backend_id.to_string(),
    };
    assert_eq!(
        sink.persist_attempt_event(
            &identity,
            AttemptEvent {
                event_id: Uuid::new_v4().to_string(),
                attempt: Some(killed_fence.clone()),
                event: Some(attempt_event::Event::ResourceCreated(
                    process_resource_report()
                )),
                ..AttemptEvent::default()
            },
        )
        .await
        .expect("report endpoint resource"),
        DurableAckDisposition::Applied,
    );
    sink.store
        .request_run_kill(&format!("killed-endpoint-run-{run_id}"), run_id)
        .await
        .expect("request Run kill");
    let killed_event = AttemptEvent {
        event_id: Uuid::new_v4().to_string(),
        attempt: Some(killed_fence),
        event: Some(attempt_event::Event::Killed(AttemptKilled {
            reason: "server_cancelled".to_owned(),
            event_delivery_diagnostic: Some(diagnostic.clone()),
        })),
        ..AttemptEvent::default()
    };
    assert_eq!(
        sink.persist_attempt_event(&identity, killed_event.clone())
            .await
            .expect("nonempty killed reason is diagnostic"),
        DurableAckDisposition::Applied,
    );
    let killed = sqlx::query!(
        "SELECT status, system_retry_count, dispatch_id, compute_endpoint_id \
         FROM execution_attempts WHERE id = $1",
        attempt_id,
    )
    .fetch_one(&pool)
    .await
    .expect("killed endpoint attempt");
    assert_eq!(killed.status, "killed");
    assert!(killed.dispatch_id.is_none());
    assert_eq!(killed.compute_endpoint_id, Some(endpoint_id));
    assert_eq!(
        sink.persist_attempt_event(&identity, killed_event)
            .await
            .expect("killed event replay is safely retired"),
        DurableAckDisposition::StaleRejected,
    );
    let output = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    assert_eq!(
        output
            .matches("block worker finished with unconfirmed telemetry delivery")
            .count(),
        2
    );
    assert!(output.contains("unconfirmed_count=2"));
    assert!(output.contains("missing-first"));
    assert!(output.contains("missing-last"));
    assert!(output.contains("UNAVAILABLE: telemetry test"));
}

async fn failure_fixture(
    url: &str,
) -> (
    PgEndpointDurableSink,
    EndpointSessionIdentity,
    Uuid,
    String,
    ActionAttemptCapability,
    Uuid,
    Uuid,
    Uuid,
) {
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(url)
        .await
        .expect("test database");
    let runtime = RuntimePlaneState::default();
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let endpoint_id = Uuid::new_v4();
    let backend_id = Uuid::new_v4();
    let experiment_id = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    let execution_plan_id = Uuid::new_v4();
    let attempt_id = Uuid::new_v4();
    let dispatch_id = Uuid::new_v4().to_string();
    let dispatch_capability =
        ActionAttemptCapability::new(format!("retryable-endpoint-{attempt_id}"))
            .expect("dispatch capability");
    let unique = Uuid::new_v4().simple().to_string();

    crate::test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("endpoint-retry-{unique}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'endpoint retry', $2)",
        team_id,
        format!("endpoint-retry-{unique}"),
    )
    .execute(&pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id
    )
    .execute(&pool)
    .await
    .expect("team storage usage");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'endpoint retry', $4, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("endpoint-retry-{unique}"),
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("endpoint owner lab membership");
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, name, metadata) \
         VALUES ($1, $2, 'lab', 'endpoint retry', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
    )
    .execute(&pool)
    .await
    .expect("compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, \
              launch_id, name, status, telemetry_json, connection_owner_id, \
              connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, 'endpoint retry', 'connected', \
                 '{}'::jsonb, $6, 1, now() + interval '5 minutes')",
        endpoint_id,
        compute_pool_id,
        user_id,
        format!("machine-{unique}"),
        Uuid::new_v4(),
        runtime.process_id,
    )
    .execute(&pool)
    .await
    .expect("endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        backend_id,
        endpoint_id,
    )
    .execute(&pool)
    .await
    .expect("endpoint backend");
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by) \
         VALUES ($1, $2, 'endpoint retry', 'running', '{}'::jsonb, $3)",
        experiment_id,
        lab_id,
        user_id,
    )
    .execute(&pool)
    .await
    .expect("experiment");
    sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, name, run_number, \
              workflow_key, status) \
         VALUES ($1, $2, $3, $4, '{\"kind\":\"published_ref\"}'::jsonb, \
                 'endpoint retry', 1, $5, 'running')",
        run_id,
        lab_id,
        experiment_id,
        user_id,
        format!("endpoint-retry-{unique}"),
    )
    .execute(&pool)
    .await
    .expect("run");
    sqlx::query!("INSERT INTO run_event_heads (run_id) VALUES ($1)", run_id,)
        .execute(&pool)
        .await
        .expect("run event head");
    sqlx::query!("INSERT INTO run_policy_state (run_id) VALUES ($1)", run_id)
        .execute(&pool)
        .await
        .expect("run policy state");
    let plan = xt::workflow(std::collections::BTreeMap::from([(
        "node-a".into(),
        xt::leaf("node-a"),
    )]));
    sqlx::query!(
        "INSERT INTO compiled_execution_plans (id, run_id, workflow_key, payload) \
         VALUES ($1, $2, $3, $4)",
        execution_plan_id,
        run_id,
        format!("endpoint-retry-{unique}"),
        plan.to_storage_json(),
    )
    .execute(&pool)
    .await
    .expect("execution plan");
    sqlx::query!(
        "INSERT INTO execution_attempts \
             (id, execution_plan_id, run_id, node_id, attempt_number, status, resolution, \
              dispatch_id, dispatch_token, claimed_connection_generation, execution_backend, \
              compute_endpoint_id, compute_pool_id, compute_endpoint_backend_id, \
              effective_cache_key, input_artifact_ids, node_config, node_inputs, \
              node_environment, placement_backends, enqueued_at, queue_expires_at, \
              queue_timeout_s, priority, claimed_at, lease_expires_at, system_retry_count, \
              system_retry_limit, runner_reconnect_grace_s, placement_failures, materialized_node) \
         VALUES ($1, $2, $3, 'node-a', 1, 'running', 'executed', $4, $5, 1, 'process', \
                 $6, $7, $8, 'cache-node-a', '[]'::jsonb, '{}'::jsonb, '{}'::jsonb, \
                 '{}'::jsonb, '[\"process\"]'::jsonb, now(), now() + interval '5 minutes', \
                 300, 0, now(), now() + interval '5 minutes', 0, 3, 30, '[]'::jsonb, $9)",
        attempt_id,
        execution_plan_id,
        run_id,
        dispatch_id,
        dispatch_capability.expose(),
        endpoint_id,
        compute_pool_id,
        backend_id,
        serde_json::to_value(&plan.execution["node-a"]).unwrap(),
    )
    .execute(&pool)
    .await
    .expect("running attempt");

    let sink = PgEndpointDurableSink::new(
        PgCoreControlStore::new(pool.clone()),
        runtime,
        crate::data_plane::DataPlaneState::default(),
        crate::config::PlatformExecutionImages::default(),
        60,
        crate::edition::core_edition().limits,
    );
    let identity = EndpointSessionIdentity {
        compute_endpoint_id: endpoint_id,
        compute_pool_id,
        connection_generation: 1,
        transport_session_id: Uuid::new_v4(),
        role: athena_proto::runtime::endpoint::v1::EndpointRole::Runner,
        cancellation: tokio_util::sync::CancellationToken::new(),
        credential_expires_unix_ms: u64::MAX,
        capabilities: Vec::new(),
        worker_limit: Some(1),
        backends: Vec::new(),
        telemetry: json!({}),
    };
    (
        sink,
        identity,
        attempt_id,
        dispatch_id,
        dispatch_capability,
        run_id,
        backend_id,
        compute_pool_id,
    )
}

#[tokio::test]
async fn both_completion_paths_settle_classified_failures_once() {
    use crate::compute_actions::BlockWorkerGrpcAdapter;
    use athena_proto::common::v1::{Failure, FailureCertainty, FailureKind};
    use athena_proto::runtime::block::v1 as block;
    use block::block_worker_service_server::BlockWorkerService;

    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    for direct in [false, true] {
        for case in [
            "success",
            "input",
            "output",
            "permanent",
            "user",
            "cancelled",
            "unsolicited_cancelled",
            "killing",
            "exhausted",
            "stale",
        ] {
            if !direct && case == "success" {
                continue;
            }
            let (sink, identity, attempt_id, dispatch_id, capability, run_id, backend_id, _) =
                failure_fixture(&url).await;
            let pool = sink.store.pool();
            if case == "success" {
                let mut node =
                    athena_core_control::workflow_model::executable_test_support::leaf("node-a");
                if let athena_core_control::workflow_model::executable::ExecutableNodeKind::Leaf(
                    leaf,
                ) = &mut node.kind
                {
                    leaf.output_names.clear();
                }
                sqlx::query!(
                    "UPDATE execution_attempts SET materialized_node = $2 WHERE id = $1",
                    attempt_id,
                    serde_json::to_value(node).unwrap()
                )
                .execute(pool)
                .await
                .unwrap();
            }
            let failure = Failure {
                kind: if case == "permanent" {
                    FailureKind::PermissionDenied
                } else if case == "user" {
                    FailureKind::Internal
                } else {
                    FailureKind::Unavailable
                } as i32,
                code: format!("{case}_failure"),
                message: format!("{case} operation failed"),
                retryable: !matches!(case, "permanent" | "user"),
                certainty: FailureCertainty::Unknown as i32,
            };
            let traceback = "worker trace".to_owned();
            let adapter = BlockWorkerGrpcAdapter::new(
                sink.store.clone(),
                sink.runtime.clone(),
                crate::edition::core_edition(),
                crate::data_plane::DataPlaneState::default(),
                60,
            );
            let metadata = [
                ("x-athena-worker-admission", capability.expose().to_owned()),
                ("x-athena-dispatch-id", dispatch_id.clone()),
                ("x-athena-execution-attempt-id", attempt_id.to_string()),
                (
                    "x-athena-compute-endpoint-id",
                    identity.compute_endpoint_id.to_string(),
                ),
                (
                    "x-athena-compute-endpoint-backend-id",
                    backend_id.to_string(),
                ),
            ];
            let with_metadata = |body| {
                let mut request = tonic::Request::new(body);
                for (key, value) in &metadata {
                    request.metadata_mut().insert(*key, value.parse().unwrap());
                }
                request
            };
            // Obtain the same stateless worker fence used by a real direct worker.
            let mut open = tonic::Request::new(block::OpenWorkerRequest {
                worker_id: "failure-worker".into(),
                worker_version: "test".into(),
                protocol_revision: block::BlockWorkerProtocolRevision::ExactV18.into(),
                process_id: 1,
            });
            for (key, value) in &metadata {
                open.metadata_mut().insert(*key, value.parse().unwrap());
            }
            let worker_session_id = adapter
                .open_worker(open)
                .await
                .expect("open direct worker")
                .into_inner()
                .worker_session_id;
            if case == "exhausted" {
                sqlx::query!("UPDATE execution_attempts SET system_retry_count = system_retry_limit WHERE id = $1", attempt_id).execute(pool).await.unwrap();
            }
            if matches!(case, "killing" | "cancelled") {
                sink.store
                    .request_run_kill(&format!("kill-{attempt_id}"), run_id)
                    .await
                    .unwrap();
            }
            if case == "stale" {
                sqlx::query!("UPDATE execution_attempts SET dispatch_id = 'replacement-dispatch' WHERE id = $1", attempt_id).execute(pool).await.unwrap();
            }
            let event = AttemptEvent {
                event_id: Uuid::new_v4().to_string(),
                attempt: Some(AttemptFence {
                    execution_attempt_id: attempt_id.to_string(),
                    dispatch_id: dispatch_id.clone(),
                    dispatch_token: mint_recovery_capability(
                        &capability,
                        RecoveryCapabilityClaims {
                            execution_attempt_id: attempt_id,
                            dispatch_id: &dispatch_id,
                            compute_endpoint_id: identity.compute_endpoint_id,
                            compute_endpoint_backend_id: backend_id,
                            connection_generation: 1,
                        },
                    ),
                    compute_endpoint_backend_id: backend_id.to_string(),
                }),
                event: Some(if matches!(case, "cancelled" | "unsolicited_cancelled") {
                    attempt_event::Event::Killed(AttemptKilled {
                        reason: "server_cancelled".into(),
                        event_delivery_diagnostic: None,
                    })
                } else {
                    attempt_event::Event::Failed(AttemptFailed {
                        failure: Some(failure.clone()),
                        traceback: traceback.clone(),
                        event_delivery_diagnostic: None,
                    })
                }),
                ..Default::default()
            };
            let request = block::FinishAttemptRequest {
                fence: Some(block::WorkerFence {
                    worker_id: "failure-worker".into(),
                    worker_session_id,
                }),
                task_id: attempt_id.to_string(),
                outcome: Some(if case == "success" {
                    block::finish_attempt_request::Outcome::Completed(block::BlockCompletion {
                        kind: Some(block::block_completion::Kind::Outputs(
                            block::BlockOutputs { outputs: vec![] },
                        )),
                    })
                } else if matches!(case, "cancelled" | "unsolicited_cancelled") {
                    block::finish_attempt_request::Outcome::Cancelled(block::BlockCancelled {
                        reason: "server_cancelled".into(),
                    })
                } else {
                    block::finish_attempt_request::Outcome::Failed(block::BlockFailure {
                        failure: Some(failure.clone()),
                        traceback: traceback.clone(),
                    })
                }),
                event_delivery_diagnostic: None,
            };
            for delivery in 0..2 {
                if direct && case == "input" && delivery == 0 {
                    let (first, second) = tokio::join!(
                        adapter.finish_attempt(with_metadata(request.clone())),
                        adapter.finish_attempt(with_metadata(request.clone())),
                    );
                    let mut dispositions = [
                        first.unwrap().into_inner().disposition,
                        second.unwrap().into_inner().disposition,
                    ];
                    dispositions.sort();
                    let mut expected = [
                        block::FinishDisposition::Applied as i32,
                        block::FinishDisposition::AlreadyApplied as i32,
                    ];
                    expected.sort();
                    assert_eq!(
                        dispositions, expected,
                        "concurrent deliveries settle exactly once"
                    );
                } else if direct {
                    let actual = adapter
                        .finish_attempt(with_metadata(request.clone()))
                        .await
                        .unwrap()
                        .into_inner()
                        .disposition;
                    let expected = if case == "stale" {
                        block::FinishDisposition::StaleRejected
                    } else if delivery == 1 {
                        block::FinishDisposition::AlreadyApplied
                    } else {
                        block::FinishDisposition::Applied
                    };
                    assert_eq!(actual, expected as i32, "direct {case} delivery {delivery}");
                } else {
                    let actual = sink
                        .persist_attempt_event(&identity, event.clone())
                        .await
                        .unwrap();
                    let expected = if delivery == 1 || case == "stale" {
                        DurableAckDisposition::StaleRejected
                    } else {
                        DurableAckDisposition::Applied
                    };
                    assert_eq!(actual, expected, "endpoint {case} delivery {delivery}");
                }
            }
            if direct && matches!(case, "input" | "output") {
                let mut changed = request.clone();
                if let Some(block::finish_attempt_request::Outcome::Failed(ref mut failed)) =
                    changed.outcome
                {
                    failed.failure.as_mut().unwrap().retryable = false;
                }
                let rejected = adapter
                    .finish_attempt(with_metadata(changed))
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(
                    rejected.disposition,
                    block::FinishDisposition::StaleRejected as i32,
                    "a replay cannot change failure classification"
                );
            }
            if direct && case != "stale" {
                // The worker has received Hosted's terminal acknowledgement.
                // A later resource-exit observation must not replace that outcome
                // or spend another retry, even if the daemon replays it.
                for _ in 0..2 {
                    assert_eq!(
                        sink.persist_attempt_event(&identity, event.clone())
                            .await
                            .unwrap(),
                        DurableAckDisposition::StaleRejected,
                        "late supervisor report after worker {case}",
                    );
                }
            }
            let actual = sink.store.get_attempt(attempt_id).await.unwrap();
            let (status, count) = match case {
                "success" => (athena_core_control::AttemptStatus::Succeeded, 0),
                "input" | "output" | "unsolicited_cancelled" if !direct => {
                    (athena_core_control::AttemptStatus::PendingPlacement, 1)
                }
                "cancelled" | "killing" => (athena_core_control::AttemptStatus::Killed, 0),
                "exhausted" => (athena_core_control::AttemptStatus::Failed, 3),
                "stale" => (athena_core_control::AttemptStatus::Running, 0),
                _ => (athena_core_control::AttemptStatus::Failed, 0),
            };
            assert_eq!(actual.status, status, "direct={direct} {case}");
            assert_eq!(
                actual.system_retry_count,
                Some(count),
                "direct={direct} {case}"
            );
            if !direct && matches!(case, "input" | "output" | "exhausted") {
                let history = actual.placement_failures.unwrap();
                let last = history.as_array().unwrap().last().unwrap();
                assert_eq!(last["details"]["failure"]["code"], failure.code);
                assert_eq!(last["details"]["failure"]["retryable"], true);
                assert_eq!(last["details"]["traceback"], traceback);
            }
            if case == "exhausted" {
                assert!(actual
                    .error_message
                    .unwrap()
                    .contains("exhausted operation failed"));
            }
        }
    }
}

#[path = "output_retry_tests.rs"]
mod output_retry_tests;

#[path = "kubernetes_tests.rs"]
mod kubernetes_tests;
