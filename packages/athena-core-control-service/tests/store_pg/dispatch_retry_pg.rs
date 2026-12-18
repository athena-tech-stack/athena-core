use super::*;
use athena_core_control_service::store::AttemptCallbackFailure;

fn call_request(seed: &Seed, parent: Uuid, tag: &str, key: &str) -> RuntimeCallCreate {
    let request = serde_json::json!({
        "source": {"kind": "block", "block_key": "blocks/source.py:source"},
        "inputs": {},
    });
    RuntimeCallCreate {
        action_match: ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: parent,
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

                dispatch_id: format!("dispatch-{tag}"),
                capability: ActionAttemptCapability::new(format!("token-{tag}")).unwrap(),
            },
            accepted_statuses: vec![AttemptStatus::Running],
        },
        call_key: key.into(),
        request_hash: athena_core_control::canonical_runtime_call_request_hash(&request),
        source: request["source"].clone(),
        exact_code_ref: serde_json::json!({
            "repo_url": "example.test/store-fixture", "commit_sha": TEST_COMMIT_SHA,
        }),
        expected_output_names: vec!["value".into()],
        inputs: vec![],
    }
}

async fn retry_parent(
    store: &PgCoreControlStore,
    seed: &Seed,
    parent: Uuid,
    owner: Option<Uuid>,
    deadline: bool,
    request_id: &str,
    callback: AttemptCallbackCommit,
) -> (AttemptProjectionRow, bool) {
    if deadline {
        let observed_at = chrono::Utc::now();
        if store.get_attempt(parent).await.unwrap().status == AttemptStatus::Running {
            expire_attempt_ownership(store.pool(), parent, observed_at).await;
        }
        let outcome = store
            .sweep_attempt_deadlines(request_id, seed.lab_id, observed_at, 30)
            .await
            .unwrap();
        (
            store.get_attempt(parent).await.unwrap(),
            outcome.progress_count == 0,
        )
    } else if let Some(owner) = owner {
        let outcome = store
            .release_endpoint_attempt_claim(
                request_id,
                athena_core_control_service::store::SupervisorFence {
                    compute_endpoint_id: seed.compute_endpoint_id,
                    connection_generation: seed.connection_generation,
                    connection_owner_id: owner,
                },
                parent,
                AttemptClaimRelease {
                    identity: call_request(seed, parent, "first", "unused")
                        .action_match
                        .identity,
                    retryable: true,
                    reason: "endpoint reset".into(),
                    details: None,
                    observed_at: chrono::Utc::now(),
                },
            )
            .await
            .unwrap();
        (outcome.attempt, outcome.idempotent_replay)
    } else {
        let outcome = store
            .commit_attempt_callback(|out| out.value.validate("output"), request_id, callback)
            .await
            .unwrap();
        (outcome.attempt.unwrap(), outcome.idempotent_replay)
    }
}

#[tokio::test]
async fn dispatch_retry_preserves_calls_and_terminal_settlement_cancels_them() {
    let Some(store) = connect_store().await else {
        return;
    };
    for (trigger, terminal) in ["callback", "release", "deadline"]
        .into_iter()
        .flat_map(|trigger| ["exhausted", "user", "cancelled"].map(|terminal| (trigger, terminal)))
    {
        let endpoint_release = trigger == "release";
        let deadline = trigger == "deadline";
        let seed = seed(store.pool()).await;
        let owner = endpoint_release.then(Uuid::new_v4);
        if let Some(owner) = owner {
            sqlx::query!("UPDATE compute_endpoints SET connection_owner_id = $2, connection_lease_expires_at = now() + interval '5 minutes' WHERE id = $1",
                seed.compute_endpoint_id, owner).execute(store.pool()).await.unwrap();
        }
        let (run_id, parent) =
            running_claimed_attempt_with_output_names(&store, &seed, "first", vec![]).await;
        let completed = consumed_runtime_data_output(
            &store,
            &seed,
            parent,
            "first",
            "complete:0",
            &"a".repeat(64),
        )
        .await;
        let complete_call = store
            .create_runtime_call(call_request(&seed, parent, "first", "complete:0"))
            .await
            .unwrap()
            .call;
        let pending = store
            .create_runtime_call(call_request(&seed, parent, "first", "pending:0"))
            .await
            .unwrap()
            .call;
        let running = store
            .create_runtime_call(call_request(&seed, parent, "first", "running:0"))
            .await
            .unwrap()
            .call;
        let child_node_id = format!("runtime/{}/root", running.runtime_call_id);
        let mut child =
            initial_attempt_spec_with_output_names(&child_node_id, vec!["value".into()]);
        child.parent_node_id = Some("node-a".into());
        child.parent_attempt_id = Some(parent);
        let materialized = store
            .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
                runtime_call_id: running.runtime_call_id,
                expected_version: running.version,
                child_root_node_id: child_node_id,
                child_attempts: vec![child],
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            })
            .await
            .unwrap();
        let mut callback = AttemptCallbackCommit {
            identity: action_callback_identity(
                "first",
                parent,
                seed.compute_endpoint_id,
                seed.compute_endpoint_backend_id,
                seed.connection_generation,
            ),
            kind: RuntimeCallbackKind::BlockFailed,
            completion: None,
            failure: Some(AttemptCallbackFailure {
                failure: Failure::known(
                    FailureKind::Unavailable,
                    "rpc_unavailable",
                    "connection reset",
                )
                .retryable(true),
                traceback: String::new(),
            }),
        };
        // The supervisor owns resource-loss replay. Worker operation failures
        // are terminal and cannot request this transition.
        if !endpoint_release {
            callback.identity.owner = AttemptCallbackOwner::ComputeEndpoint {
                execution_attempt_id: parent,
                run_id,
                node_id: "node-a".into(),
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,
                connection_generation: seed.connection_generation,
            };
        }
        let retry_request_id = request_id("parent-retry");
        let (attempt, replayed) = retry_parent(
            &store,
            &seed,
            parent,
            owner,
            deadline,
            &retry_request_id,
            callback.clone(),
        )
        .await;
        assert!(!replayed);
        assert_eq!(attempt.status, AttemptStatus::PendingPlacement);
        assert_eq!(attempt.system_retry_count, Some(1));
        assert!(attempt.dispatch_id.is_none());
        assert!(attempt.claimed_connection_generation.is_none());
        assert!(attempt.compute_endpoint_id.is_none());
        assert!(attempt.compute_endpoint_backend_id.is_none());
        assert!(attempt.backend_handle.is_none());
        assert!(attempt.resource_allocation.is_none());
        let history = attempt
            .placement_failures
            .as_ref()
            .unwrap()
            .as_array()
            .unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0]["backend"], "process", "{trigger}");
        let (replayed_attempt, replayed) = retry_parent(
            &store,
            &seed,
            parent,
            owner,
            deadline,
            &retry_request_id,
            callback.clone(),
        )
        .await;
        assert!(replayed);
        assert_eq!(replayed_attempt.system_retry_count, Some(1));

        drain_run_policy(&store, run_id).await;
        store
            .claim_attempt_dispatch(
                &request_id("parent-reclaim"),
                parent,
                dispatch_claim("second", &seed),
            )
            .await
            .unwrap();
        store
            .transition_attempt_status(
                &request_id("parent-restart"),
                run_id,
                "node-a",
                1,
                AttemptStatus::Dispatched,
                AttemptStatus::Running,
                empty_status_update(),
            )
            .await
            .unwrap();
        let stale = store
            .commit_attempt_callback(
                |out| out.value.validate("output"),
                &request_id("late-old-failure"),
                callback.clone(),
            )
            .await
            .unwrap();
        assert!(!stale.changed);
        for original in [&pending, &materialized.call, &complete_call] {
            let replay = store
                .create_runtime_call(call_request(&seed, parent, "second", &original.call_key))
                .await
                .unwrap();
            assert!(replay.idempotent_replay);
            assert_eq!(replay.call.runtime_call_id, original.runtime_call_id);
            assert_eq!(replay.call.state, original.state);
            assert_eq!(replay.call.version, original.version);
            assert!(replay.call.cancel_requested_at.is_none());
        }
        let resumed = store
            .create_runtime_call(call_request(&seed, parent, "second", "complete:0"))
            .await
            .unwrap()
            .call;
        assert_eq!(
            resumed.outputs[0].execution_output_id,
            completed.execution_output_id
        );
        assert_eq!(resumed.result_consumed_at, complete_call.result_consumed_at);

        let mut terminal_callback = callback;
        terminal_callback.identity = action_callback_identity(
            "second",
            parent,
            seed.compute_endpoint_id,
            seed.compute_endpoint_backend_id,
            seed.connection_generation,
        );
        match terminal {
            "exhausted" => {
                sqlx::query!("UPDATE execution_attempts SET system_retry_count = system_retry_limit WHERE id = $1", parent)
                    .execute(store.pool()).await.unwrap();
            }
            "user" => {
                terminal_callback.failure.as_mut().unwrap().failure =
                    Failure::known(FailureKind::Internal, "user_error", "bad user code")
            }
            "cancelled" => {
                store
                    .request_run_kill(&request_id("cancel-parent"), run_id)
                    .await
                    .unwrap();
                terminal_callback.kind = RuntimeCallbackKind::BlockKilled;
                terminal_callback.failure = None;
            }
            _ => unreachable!(),
        }
        let status = if deadline && terminal == "exhausted" {
            let observed_at = chrono::Utc::now();
            expire_attempt_ownership(store.pool(), parent, observed_at).await;
            let outcome = store
                .sweep_attempt_deadlines(
                    &request_id("deadline-exhausted"),
                    seed.lab_id,
                    observed_at,
                    30,
                )
                .await
                .unwrap();
            assert_eq!(outcome.failed_count, 1);
            store.get_attempt(parent).await.unwrap().status
        } else if endpoint_release && terminal == "exhausted" {
            store
                .release_endpoint_attempt_claim(
                    &request_id("endpoint-exhausted"),
                    athena_core_control_service::store::SupervisorFence {
                        compute_endpoint_id: seed.compute_endpoint_id,
                        connection_generation: seed.connection_generation,
                        connection_owner_id: owner.unwrap(),
                    },
                    parent,
                    AttemptClaimRelease {
                        identity: call_request(&seed, parent, "second", "unused")
                            .action_match
                            .identity,
                        retryable: true,
                        reason: "endpoint reset".into(),
                        details: None,
                        observed_at: chrono::Utc::now(),
                    },
                )
                .await
                .unwrap()
                .attempt
                .status
        } else {
            store
                .commit_attempt_callback(
                    |out| out.value.validate("output"),
                    &request_id("parent-terminal"),
                    terminal_callback,
                )
                .await
                .unwrap()
                .attempt
                .unwrap()
                .status
        };
        assert!(matches!(
            status,
            AttemptStatus::Failed | AttemptStatus::Killed
        ));
        let calls = sqlx::query!(
            "SELECT call_key, state, cancel_requested_at FROM runtime_calls WHERE parent_execution_attempt_id = $1 ORDER BY call_key", parent
        ).fetch_all(store.pool()).await.unwrap();
        assert_eq!(calls.len(), 3, "retry must not create duplicate children");
        assert_eq!(calls[0].state, "succeeded");
        assert_eq!(calls[1].state, "killed");
        assert!(
            calls[2].cancel_requested_at.is_some(),
            "running child cancelled on {terminal}"
        );
    }
}

#[tokio::test]
async fn dispatch_retry_completion_cannot_adopt_an_older_dispatch_preparation() {
    use athena_core_control_service::store::execution_output_preparations::{
        ExecutionOutputPreparationCreate, ExecutionOutputPreparationKind,
    };
    let Some(store) = connect_store().await else {
        return;
    };
    for expansion in [false, true] {
        let seed = seed(store.pool()).await;
        let (run_id, attempt_id) = running_claimed_attempt_with_output_names(
            &store,
            &seed,
            "current-publication",
            vec!["result"],
        )
        .await;
        let old = reserve_output_preparation(
            store.pool(),
            &ExecutionOutputPreparationCreate {
                id: Uuid::new_v4(),
                execution_attempt_id: attempt_id,
                dispatch_id: "previous-publication".into(),
                lab_id: seed.lab_id,
                output_name: "result".into(),
                kind: ExecutionOutputPreparationKind::Value,
                content_hash: "a".repeat(64),
                size_bytes: 128,
                mime_type: Some("application/json".into()),
                codec: Some("json".into()),
                source_artifact_id: None,
            },
        )
        .await
        .unwrap();
        let value = LogicalValue::BlobRef(BlobRef {
            blob_id: old.preparation.id.to_string(),
            content_digest: "a".repeat(64),
            size_bytes: 128,
            media_type: Some("application/json".into()),
            codec: Some("json".into()),
        });
        let completion = if expansion {
            BlockCompletion::Expansion {
                ir: adaptive_ir(
                    vec![],
                    vec![adaptive_named("result", adaptive_literal(value))],
                ),
            }
        } else {
            BlockCompletion::Outputs {
                outputs: BTreeMap::from([("result".into(), value)]),
            }
        };
        let outcome = store
            .commit_attempt_callback(
                |out| out.value.validate("output"),
                &request_id("old-dispatch-output"),
                AttemptCallbackCommit {
                    identity: compute_endpoint_callback_identity(
                        "current-publication",
                        attempt_id,
                        run_id,
                        seed.compute_endpoint_id,
                        seed.compute_endpoint_backend_id,
                        seed.connection_generation,
                    ),
                    kind: RuntimeCallbackKind::BlockComplete,
                    completion: Some(completion),
                    failure: None,
                },
            )
            .await
            .unwrap();
        let attempt = outcome.attempt.unwrap();
        assert_eq!(attempt.status, AttemptStatus::Failed);
        assert!(attempt
            .error_message
            .unwrap()
            .contains("preparation is not owned by this dispatch"));
        assert!(outcome.outputs.is_empty());
    }
}

#[tokio::test]
async fn runtime_materialization_replay_ignores_descendants_and_retry_history() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (_, parent) =
        running_claimed_attempt_with_output_names(&store, &seed, "replay", vec![]).await;
    let call = store
        .create_runtime_call(call_request(&seed, parent, "replay", "child:0"))
        .await
        .unwrap()
        .call;
    let root = format!("runtime/{}/root", call.runtime_call_id);
    let mut children = Vec::new();
    for node in [
        root.clone(),
        format!("runtime/{}/side", call.runtime_call_id),
    ] {
        let mut child = initial_attempt_spec(&node);
        child.parent_node_id = Some("node-a".into());
        child.parent_attempt_id = Some(parent);
        children.push(child);
    }
    let materialize = RuntimeCallChildrenMaterialize {
        runtime_call_id: call.runtime_call_id,
        expected_version: call.version,
        child_root_node_id: root.clone(),
        child_attempts: children,
        admission: athena_core_control_service::store::ExpansionAdmission {
            max_state_bytes: 1_000_000,
        },
    };
    let original = store
        .materialize_runtime_call_children(materialize.clone())
        .await
        .unwrap();
    let root_id = original
        .child_attempts
        .iter()
        .find(|attempt| attempt.node_id == root)
        .unwrap()
        .execution_attempt_id;
    sqlx::query!(
        r#"
        INSERT INTO execution_attempts (
            id, execution_plan_id, run_id, node_id, parent_node_id, parent_attempt_id,
            runtime_call_id, attempt_number, status, resolution, materialized_node,
            execution_backend, queue_timeout_s, priority, system_retry_count,
            system_retry_limit, runner_reconnect_grace_s, placement_failures, completed_at)
        SELECT gen_random_uuid(), a.execution_plan_id, a.run_id,
               CASE WHEN kind = 'descendant' THEN a.node_id || '/history/' || n ELSE a.node_id END,
               CASE WHEN kind = 'descendant' THEN a.node_id ELSE a.parent_node_id END,
               CASE WHEN kind = 'descendant' THEN a.id ELSE a.parent_attempt_id END,
               a.runtime_call_id, CASE WHEN kind = 'retry' THEN n + 1 ELSE 1 END,
               'succeeded', 'executed', a.materialized_node, a.execution_backend,
               a.queue_timeout_s, a.priority, 0, a.system_retry_limit,
               a.runner_reconnect_grace_s, '[]'::jsonb, now()
        FROM execution_attempts a CROSS JOIN generate_series(1, 10000) AS history(n)
             CROSS JOIN (VALUES ('descendant'), ('retry')) AS fixture(kind)
        WHERE a.id = $1
        "#,
        root_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    let (wire, reader) = WireCounter::connect().await;
    let replay = reader
        .materialize_runtime_call_children(materialize.clone())
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(
        replay
            .child_attempts
            .iter()
            .map(|a| a.execution_attempt_id)
            .collect::<Vec<_>>(),
        original
            .child_attempts
            .iter()
            .map(|a| a.execution_attempt_id)
            .collect::<Vec<_>>()
    );
    assert!(
        wire.take().0 < 32_768,
        "replay must read only the initial children"
    );
    let mut subset = materialize;
    subset.child_attempts.pop();
    assert!(matches!(
        reader.materialize_runtime_call_children(subset).await,
        Err(StoreError::Conflict(message)) if message.contains("different materialized child set")
    ));
    reader.pool().close().await;
}

#[tokio::test]
async fn block_and_system_retries_have_independent_durable_allowances() {
    use athena_core_control_service::store::RunAttemptSummaryFilter;
    use athena_json_contracts::run_recovery::ExecutionRetryCategory;

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) =
        running_claimed_attempt_with_output_names(&store, &seed, "retry-0", vec![]).await;
    assert_eq!(
        store
            .get_attempt(attempt_id)
            .await
            .unwrap()
            .block_retry_limit,
        Some(0)
    );
    sqlx::query!(
        "UPDATE execution_attempts SET system_retry_limit = 1, block_retry_limit = 1 WHERE id = $1",
        attempt_id
    )
    .execute(store.pool())
    .await
    .unwrap();

    for (index, system) in [false, true, false].into_iter().enumerate() {
        let tag = format!("retry-{index}");
        let mut callback = AttemptCallbackCommit {
            identity: action_callback_identity(
                &tag,
                attempt_id,
                seed.compute_endpoint_id,
                seed.compute_endpoint_backend_id,
                seed.connection_generation,
            ),
            kind: RuntimeCallbackKind::BlockFailed,
            completion: None,
            failure: Some(AttemptCallbackFailure {
                failure: Failure::known(FailureKind::Unavailable, "interrupted", "lost response")
                    .retryable(true),
                traceback: "original block traceback".into(),
            }),
        };
        if system {
            callback.identity.owner = AttemptCallbackOwner::ComputeEndpoint {
                execution_attempt_id: attempt_id,
                run_id,
                node_id: "node-a".into(),
                compute_endpoint_id: seed.compute_endpoint_id,
                compute_endpoint_backend_id: seed.compute_endpoint_backend_id,
                connection_generation: seed.connection_generation,
            };
        }
        let key = request_id("mixed-retry");
        let outcome = store
            .commit_attempt_callback(|out| out.value.validate("output"), &key, callback.clone())
            .await
            .unwrap();
        let attempt = outcome.attempt.unwrap();
        assert_eq!(attempt.execution_attempt_id, attempt_id);
        assert_eq!(attempt.attempt_number, 1);
        assert_eq!(attempt.system_retry_count, Some(i32::from(index > 0)));
        assert_eq!(attempt.block_retry_count, Some(1));
        let replay = store
            .commit_attempt_callback(|out| out.value.validate("output"), &key, callback.clone())
            .await
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.attempt.unwrap().block_retry_count, Some(1));
        if index == 2 {
            assert_eq!(attempt.status, AttemptStatus::Failed);
            assert!(attempt.completed_at.is_some());
            assert!(attempt
                .error_message
                .as_deref()
                .unwrap()
                .contains("block retry limit exhausted"));
            break;
        }
        assert_eq!(attempt.status, AttemptStatus::PendingPlacement);
        assert!(attempt.dispatch_id.is_none());
        drain_run_policy(&store, run_id).await;
        store
            .claim_attempt_dispatch(
                &request_id("mixed-reclaim"),
                attempt_id,
                dispatch_claim(&format!("retry-{}", index + 1), &seed),
            )
            .await
            .unwrap();
        store
            .transition_attempt_status(
                &request_id("mixed-restart"),
                run_id,
                "node-a",
                1,
                AttemptStatus::Dispatched,
                AttemptStatus::Running,
                empty_status_update(),
            )
            .await
            .unwrap();
        let stale = store
            .commit_attempt_callback(
                |out| out.value.validate("output"),
                &request_id("mixed-stale"),
                callback,
            )
            .await
            .unwrap();
        assert!(!stale.changed);
    }
    let summaries = store
        .list_run_attempt_summaries(RunAttemptSummaryFilter {
            run_id,
            latest_per_node: false,
            node_id: Some("node-a".into()),
            parent_attempt_id: None,
            status: None,
            offset: 0,
            limit: 20,
        })
        .await
        .unwrap();
    assert_eq!(summaries.rows.len(), 1);
    let recovery = &summaries.rows[0].recovery;
    assert_eq!(recovery.retry_count, 2);
    assert!(recovery.history_complete);
    assert_eq!(recovery.retries[0].category, ExecutionRetryCategory::Block);
    assert_eq!(recovery.retries[1].category, ExecutionRetryCategory::System);
    assert_eq!(recovery.retries[1].number, 2);
    assert!(recovery.retries[0]
        .details
        .to_string()
        .contains("original block traceback"));
    let detail = store
        .get_run_attempt_inspection(run_id, attempt_id)
        .await
        .unwrap();
    let projected = athena_core_control_service::store::attempt_recovery::project_attempt_recovery(
        detail.attempt.system_retry_count,
        detail.attempt.block_retry_count,
        detail.attempt.placement_failures.as_ref(),
    )
    .unwrap();
    assert_eq!(&projected, recovery);
}

#[tokio::test]
async fn permanent_assignment_failure_releases_authority_without_spending_retries() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (_, attempt_id) =
        running_claimed_attempt_with_output_names(&store, &seed, "invalid-assignment", vec![])
            .await;
    let release = AttemptClaimRelease {
        identity: call_request(&seed, attempt_id, "invalid-assignment", "unused")
            .action_match
            .identity,
        retryable: false,
        reason: "assignment_projection_failed".into(),
        details: Some(serde_json::json!({"message":"invalid immutable assignment"})),
        observed_at: chrono::Utc::now(),
    };
    let key = request_id("invalid-assignment");
    let outcome = store
        .release_attempt_claim(&key, attempt_id, release.clone())
        .await
        .unwrap();
    assert_eq!(outcome.attempt.status, AttemptStatus::Failed);
    assert_eq!(outcome.attempt.system_retry_count, Some(0));
    assert_eq!(outcome.attempt.block_retry_count, Some(0));
    assert!(outcome.attempt.dispatch_id.is_none());
    assert!(outcome.attempt.lease_expires_at.is_none());
    assert!(outcome.attempt.completed_at.is_some());
    assert!(
        store
            .release_attempt_claim(&key, attempt_id, release)
            .await
            .unwrap()
            .idempotent_replay
    );
    store
        .sweep_attempt_deadlines(
            &request_id("invalid-assignment-expiry"),
            seed.lab_id,
            chrono::Utc::now() + chrono::Duration::hours(2),
            30,
        )
        .await
        .unwrap();
    let retained = store.get_attempt(attempt_id).await.unwrap();
    assert_eq!(retained.status, AttemptStatus::Failed);
    assert_eq!(retained.system_retry_count, Some(0));
}
