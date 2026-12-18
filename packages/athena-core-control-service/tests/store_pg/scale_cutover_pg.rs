use super::*;
use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::{AttemptMapExpansionItem, ExpansionIdentity};
use athena_core_control_service::store::{ExpansionAdmission, MapExpansionBatch};
use serde_json::{json, Value};

#[tokio::test]
async fn queue_dimensions_preserve_existing_telemetry_semantics() {
    let Some(store) = connect_store().await else {
        return;
    };
    let environments = [
        None,
        Some(Value::Null),
        Some(json!([])),
        Some(json!({"backends":["\tDocker\n", "process", "docker", "kubernetes"]})),
        Some(json!({"backends":["process"],"resources":{"gpu":1}})),
        Some(json!({"backends":["process"],"resources":{"gpu":1.0}})),
        Some(json!({"backends":["process"],"resources":{"gpu":"1"}})),
        Some(json!({"backends":["process"],"resources":{"gpu":-1}})),
        Some(json!({"backends":["process"],"resources":{"gpu":i64::MAX}})),
        Some(json!({"backends":["process"],"resources":{"gpu":u64::MAX}})),
    ];
    for environment in environments {
        for explicit in [
            vec![],
            vec![
                ExecutionBackend::Docker,
                ExecutionBackend::Docker,
                ExecutionBackend::Process,
            ],
        ] {
            let expected_backends = if !explicit.is_empty() {
                explicit.clone()
            } else if let Some(object) = environment.as_ref().and_then(Value::as_object) {
                athena_core_control::launch_policy::effective_backend_preferences(
                    "test",
                    object.get("backends"),
                    None,
                )
                .unwrap()
            } else {
                vec![]
            };
            let expected_class = if environment
                .as_ref()
                .and_then(|env| env.get("resources"))
                .and_then(|r| r.get("gpu"))
                .and_then(Value::as_i64)
                .unwrap_or(0)
                > 0
            {
                "gpu"
            } else {
                "cpu"
            };
            let projection = sqlx::query!(
                "SELECT resource_class AS \"resource_class!\", backends AS \"backends!\" FROM placement_queue_dimensions($1::jsonb, $2::jsonb)",
                environment.as_ref(), serde_json::to_value(&explicit).unwrap(),
            ).fetch_one(store.pool()).await.unwrap();
            assert_eq!(projection.resource_class, expected_class);
            assert_eq!(
                projection.backends,
                expected_backends
                    .iter()
                    .map(|backend| backend.as_str().to_owned())
                    .collect::<Vec<_>>()
            );
        }
    }
    for (environment, placement) in [
        (json!({}), json!([])),
        (json!({"backends":[]}), json!([])),
        (json!({"backends":[7]}), json!([])),
        (json!({"backends":["unknown"]}), json!([])),
        (json!({"backends":["Kubernetes"]}), json!([])),
        (Value::Null, Value::Null),
        (Value::Null, json!(["Docker"])),
    ] {
        assert!(sqlx::query!(
            "SELECT resource_class FROM placement_queue_dimensions($1::jsonb, $2::jsonb)",
            environment,
            placement
        )
        .fetch_one(store.pool())
        .await
        .is_err());
    }
}

#[tokio::test]
async fn bulk_expansion_rolls_back_later_batches_and_preserves_map_ledger() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let plan = xt::workflow(BTreeMap::from([
        ("caller".into(), xt::leaf("caller")),
        ("map".into(), xt::leaf("map")),
    ]));
    let run = create_run(&store, &seed, plan).await.run_id;
    let caller = create_attempt(&store, run, "caller").await;
    let parent = create_attempt(&store, run, "map").await;
    let runtime_call_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO runtime_calls (id, parent_execution_attempt_id, run_id, call_key, request_hash, state, source, exact_code_ref, expected_output_names) \
         VALUES ($1, $2, $3, 'bulk-map', $4, 'running', '{}', '{}', '[]')",
        runtime_call_id, caller.execution_attempt_id, run, "a".repeat(64),
    ).execute(store.pool()).await.unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET runtime_call_id = $2, parent_attempt_id = $3, parent_node_id = 'caller' WHERE id = $1",
        parent.execution_attempt_id, runtime_call_id, caller.execution_attempt_id,
    ).execute(store.pool()).await.unwrap();
    store
        .mark_attempt_context_pending(
            &request_id("bulk-ready"),
            parent.execution_attempt_id,
            "Ready".into(),
        )
        .await
        .unwrap();
    let mut children = (0..257)
        .map(|i| {
            let mut child = initial_attempt_spec(&format!("map[{i}]/body"));
            child.parent_node_id = Some("map".into());
            child.parent_attempt_id = Some(parent.execution_attempt_id);
            if i % 2 == 0 {
                child.placement_backends.clear();
                child.materialized_node.policy.placement.queue_timeout_s = 86400;
            } else {
                child.materialized_node.policy.placement.priority = 3;
                child.materialized_node.policy.placement.block_retry_limit = 4;
            }
            child
        })
        .collect::<Vec<_>>();
    let batch = MapExpansionBatch {
        expected_next_index: 0,
        expected_source_byte_offset: 0,
        collection_input: RuntimeInput::NewValue(LogicalValue::List(
            (0..257)
                .map(|i| LogicalValue::Integer(i.to_string()))
                .collect(),
        )),
        items: children
            .iter()
            .enumerate()
            .map(|(i, child)| AttemptMapExpansionItem {
                index: i as u64,
                child_node_ids: vec![child.node_id.clone()],
                outputs: std::collections::BTreeMap::from([(
                    "result".into(),
                    ValueExpression::OutputReference {
                        node_id: child.node_id.clone(),
                        output_name: "result".into(),
                    },
                )]),
            })
            .collect(),
    };
    let valid_last = children[256].materialized_node.clone();
    children[256].materialized_node.expansion_ancestry = Vec::<ExpansionIdentity>::new();
    let mut command = AttemptExpansionApply {
        run_id: run,
        execution_attempt_id: parent.execution_attempt_id,
        child_attempts: children,
        expansion_state: AttemptExpansionState::Map {
            next_index: 257,
            source_byte_offset: 0,
            generation_complete: true,
        },
        effective_cache_key: None,
        running_message: "Waiting for Map children".into(),
        admission: ExpansionAdmission {
            max_state_bytes: 10 * 1024 * 1024,
        },
    };
    let key = request_id("bulk-map");
    assert!(store
        .apply_map_expansion_batch(&key, command.clone(), batch.clone())
        .await
        .is_err());
    let count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM execution_attempts WHERE parent_attempt_id = $1",
        parent.execution_attempt_id
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(count, 0, "earlier insert batches must roll back");
    assert_eq!(
        db_attempt_status(store.pool(), parent.execution_attempt_id).await,
        "context_pending"
    );
    command.child_attempts[256].materialized_node = valid_last;
    let applied = store
        .apply_map_expansion_batch(&key, command.clone(), batch.clone())
        .await
        .unwrap();
    assert_eq!(applied.child_attempts.len(), 257);
    for child in &applied.child_attempts {
        let i = child
            .node_id
            .strip_prefix("map[")
            .unwrap()
            .split(']')
            .next()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        assert_eq!(child.parent_attempt_id, Some(parent.execution_attempt_id));
        assert_eq!(child.runtime_call_id, Some(runtime_call_id));
        assert_eq!(child.priority, Some(if i % 2 == 0 { 5 } else { 3 }));
        assert_eq!(
            child.queue_timeout_seconds,
            Some(if i % 2 == 0 { 86400 } else { 30 })
        );
        assert_eq!(
            child.block_retry_limit,
            Some(if i % 2 == 0 { 0 } else { 4 })
        );
        assert_eq!(
            child.placement_backends,
            if i % 2 == 0 {
                vec![]
            } else {
                vec![ExecutionBackend::Process]
            }
        );
    }
    let ledger = sqlx::query!("SELECT item_index, child_node_ids, outputs FROM execution_map_items WHERE parent_attempt_id = $1 ORDER BY item_index", parent.execution_attempt_id)
        .fetch_all(store.pool()).await.unwrap();
    assert_eq!(ledger.len(), batch.items.len());
    for (row, expected) in ledger.iter().zip(&batch.items) {
        assert_eq!(row.item_index as u64, expected.index);
        assert_eq!(row.child_node_ids, expected.child_node_ids);
        assert_eq!(
            row.outputs,
            athena_core_control::workflow_model::executable::stored_expressions::to_value(
                &expected.outputs
            )
        );
    }
    let replay = store
        .apply_map_expansion_batch(&key, command, batch)
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.child_attempts.len(), 257);
}

async fn assert_queue_counts(pool: &PgPool, pool_id: Uuid) -> i64 {
    let attempts = sqlx::query!("SELECT node_environment, placement_backends FROM execution_attempts WHERE compute_pool_id = $1 AND status = 'pending_placement'", pool_id)
        .fetch_all(pool).await.unwrap();
    let mut expected = BTreeMap::<(String, i32), i64>::new();
    for attempt in &attempts {
        let environment = attempt.node_environment.as_ref();
        let class = if environment
            .and_then(|env| env.get("resources"))
            .and_then(|r| r.get("gpu"))
            .and_then(Value::as_i64)
            .unwrap_or(0)
            > 0
        {
            "gpu"
        } else {
            "cpu"
        };
        let mut backends: Vec<ExecutionBackend> = attempt
            .placement_backends
            .as_ref()
            .map(|value| serde_json::from_value(value.clone()).unwrap())
            .unwrap_or_default();
        if backends.is_empty() {
            if let Some(environment) = environment.and_then(Value::as_object) {
                backends = athena_core_control::launch_policy::effective_backend_preferences(
                    "queue oracle",
                    environment.get("backends"),
                    None,
                )
                .unwrap();
            }
        }
        let mask = backends.iter().fold(0, |mask, backend| {
            mask | match backend {
                ExecutionBackend::Process => 1,
                ExecutionBackend::Docker => 2,
                ExecutionBackend::Kubernetes => 4,
            }
        });
        *expected.entry((class.into(), mask)).or_default() += 1;
    }
    let actual = sqlx::query!("SELECT resource_class, backend_mask, depth FROM placement_queue_counts WHERE compute_pool_id = $1 AND depth > 0", pool_id)
        .fetch_all(pool).await.unwrap().into_iter().map(|row| ((row.resource_class, row.backend_mask), row.depth)).collect::<BTreeMap<_, _>>();
    assert_eq!(actual, expected);
    attempts.len() as i64
}

#[tokio::test]
async fn queue_event_counts_only_matching_class_and_backend_membership() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let plan = xt::workflow(
        (0..5)
            .map(|i| {
                let id = format!("node-{i}");
                (id.clone(), xt::leaf(&id))
            })
            .collect(),
    );
    let run_id = create_run(&store, &seed, plan).await.run_id;
    for (i, (gpu, backends)) in [
        (0, vec![ExecutionBackend::Process]),
        (0, vec![ExecutionBackend::Docker]),
        (1, vec![ExecutionBackend::Docker]),
        (1, vec![ExecutionBackend::Kubernetes]),
        (
            1,
            vec![ExecutionBackend::Docker, ExecutionBackend::Kubernetes],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let attempt = create_attempt(&store, run_id, &format!("node-{i}")).await;
        let mut update = placement_update();
        update.node_environment = Some(json!({"resources":{"gpu":gpu}, "backends":backends}));
        update.placement_backends = backends;
        store
            .mark_attempt_pending_placement(
                &request_id("queue-dimensions"),
                attempt.execution_attempt_id,
                seed.compute_pool_id,
                update,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        5
    );
    let event = sqlx::query_scalar!("SELECT payload FROM events WHERE run_id = $1 AND event_type = 'placement_queue_depth' ORDER BY run_sequence DESC LIMIT 1", run_id)
        .fetch_one(store.pool()).await.unwrap();
    assert_eq!(event["pool_depth"], 5);
    assert_eq!(event["queue_depth"], 3);
    assert_eq!(event["resource_class"], "gpu");
    assert_eq!(event["backends"], json!(["docker", "kubernetes"]));
    assert_eq!(
        event["depth_by_backend"],
        json!({"docker":2, "kubernetes":2})
    );
}

#[tokio::test]
async fn queue_counters_follow_claim_retry_kill_and_rollback() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        1
    );
    let key = request_id("queue-replay");
    store
        .mark_attempt_pending_placement(&key, attempt_id, seed.compute_pool_id, placement_update())
        .await
        .unwrap();
    let replay = store
        .mark_attempt_pending_placement(&key, attempt_id, seed.compute_pool_id, placement_update())
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        1
    );
    drain_run_policy(&store, run_id).await;
    store
        .claim_attempt_dispatch(
            &request_id("queue-claim"),
            attempt_id,
            dispatch_claim("queue", &seed),
        )
        .await
        .unwrap();
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        0
    );
    let owner = sqlx::query_scalar!(
        "SELECT connection_owner_id FROM compute_endpoints WHERE id = $1",
        seed.compute_endpoint_id
    )
    .fetch_one(store.pool())
    .await
    .unwrap()
    .unwrap();
    store
        .release_endpoint_attempt_claim(
            &request_id("queue-retry"),
            athena_core_control_service::store::SupervisorFence {
                compute_endpoint_id: seed.compute_endpoint_id,
                connection_generation: seed.connection_generation,
                connection_owner_id: owner,
            },
            attempt_id,
            AttemptClaimRelease {
                identity: ActionAttemptIdentity {
                    execution_attempt_id: attempt_id,
                    compute_endpoint_id: seed.compute_endpoint_id,
                    compute_endpoint_backend_id: seed.compute_endpoint_backend_id,
                    dispatch_id: "dispatch-queue".into(),
                    capability: ActionAttemptCapability::new("token-queue").unwrap(),
                },
                retryable: true,
                reason: "test retry".into(),
                details: None,
                observed_at: chrono::Utc::now(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        1
    );
    let event = sqlx::query_scalar!("SELECT payload FROM events WHERE run_id = $1 AND event_type = 'placement_queue_depth' ORDER BY run_sequence DESC LIMIT 1", run_id)
        .fetch_one(store.pool()).await.unwrap();
    assert_eq!(event["pool_depth"], 1);
    assert_eq!(event["queue_depth"], 1);
    assert_eq!(event["depth_by_backend"]["process"], 1);
    let mut tx = store.pool().begin().await.unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'failed' WHERE id = $1",
        attempt_id
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        1
    );
    store
        .request_run_kill(&request_id("queue-kill"), run_id)
        .await
        .unwrap();
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        0
    );
}

#[tokio::test]
async fn queue_counters_aggregate_concurrent_writers_and_cascades() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut attempts = Vec::new();
    for _ in 0..8 {
        let run = create_run(&store, &seed, default_plan()).await;
        attempts.push(
            create_attempt(&store, run.run_id, "node-a")
                .await
                .execution_attempt_id,
        );
    }
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(attempts.len()));
    let mut writers = tokio::task::JoinSet::new();
    for id in &attempts {
        let pool = store.pool().clone();
        let barrier = barrier.clone();
        let pool_id = seed.compute_pool_id;
        let id = *id;
        writers.spawn(async move {
            barrier.wait().await;
            for _ in 0..10 {
                sqlx::query!("UPDATE execution_attempts SET status = 'pending_placement', compute_pool_id = $2 WHERE id = $1", id, pool_id).execute(&pool).await.unwrap();
                sqlx::query!("UPDATE execution_attempts SET status = 'pending' WHERE id = $1", id).execute(&pool).await.unwrap();
            }
            sqlx::query!("UPDATE execution_attempts SET status = 'pending_placement' WHERE id = $1", id).execute(&pool).await.unwrap();
        });
    }
    timeout(Duration::from_secs(30), async {
        while let Some(result) = writers.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        8
    );
    let other_pool = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools(id, lab_id, scope, name, metadata) VALUES ($1, $2, 'lab', 'queue move', '{}')",
        other_pool, seed.lab_id,
    ).execute(store.pool()).await.unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET compute_pool_id = $2 WHERE id = ANY($1)",
        &attempts,
        other_pool
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert_eq!(
        assert_queue_counts(store.pool(), seed.compute_pool_id).await,
        0
    );
    assert_eq!(assert_queue_counts(store.pool(), other_pool).await, 8);
    sqlx::query!("UPDATE execution_attempts SET node_environment = $2, placement_backends = NULL WHERE id = ANY($1)", &attempts, json!({"resources":{"gpu":2},"backends":[" Docker ","kubernetes","docker"]})).execute(store.pool()).await.unwrap();
    assert_eq!(assert_queue_counts(store.pool(), other_pool).await, 8);
    sqlx::query!("DELETE FROM compiled_execution_plans WHERE run_id = (SELECT run_id FROM execution_attempts WHERE id = $1)", attempts[0]).execute(store.pool()).await.unwrap();
    assert_eq!(assert_queue_counts(store.pool(), other_pool).await, 7);
    sqlx::query!("DELETE FROM compute_pools WHERE id = $1", other_pool)
        .execute(store.pool())
        .await
        .unwrap();
    let remaining = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM placement_queue_counts WHERE compute_pool_id = $1",
        other_pool
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(remaining, 0);
}
