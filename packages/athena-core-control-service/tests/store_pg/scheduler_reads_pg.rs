use super::*;
use athena_core_control::{ExpanderChildCloseoutAction, LeafDependencyCloseoutAction};
use athena_core_control_service::store::{ExpansionAdmission, TerminalPayloadCompletionDecision};
use serde_json::json;

async fn append_settled_history(store: &PgCoreControlStore, child: Uuid, count: i32) {
    // Bulk-load a realistic settled ledger without timing thousands of unrelated
    // fixture commands. The live generation still uses the ordinary expansion API.
    // Commit bounded batches so row-triggered wakeups do not build millions of
    // versions of the same schedule row inside a single transaction.
    for start in (1..=count).step_by(5_000) {
        let end = (start + 4_999).min(count);
        let inserted = sqlx::query!(
            r#"
        INSERT INTO execution_attempts (
            id, execution_plan_id, run_id, node_id, parent_node_id, parent_attempt_id,
            attempt_number, status, resolution, materialized_node, execution_backend,
            queue_timeout_s, priority, system_retry_count, system_retry_limit,
            runner_reconnect_grace_s, placement_failures, completed_at)
        SELECT gen_random_uuid(), a.execution_plan_id, a.run_id,
               'history/' || history.n, a.parent_node_id, a.parent_attempt_id,
               1, 'succeeded', 'executed', a.materialized_node, a.execution_backend,
               a.queue_timeout_s, a.priority, 0, a.system_retry_limit,
               a.runner_reconnect_grace_s, '[]'::jsonb, now()
        FROM execution_attempts a CROSS JOIN generate_series($2::int, $3::int) AS history(n)
        WHERE a.id = $1
        "#,
            child,
            start,
            end,
        )
        .execute(store.pool())
        .await
        .unwrap();
        assert_eq!(inserted.rows_affected(), (end - start + 1) as u64);
    }
}

#[tokio::test]
async fn scheduler_decision_reads_do_not_transfer_completed_history() {
    verify_history_reads(10_000).await;
}

#[tokio::test]
#[ignore = "large isolated database stress; run explicitly on disposable resources"]
async fn million_attempt_history_stress() {
    let count = std::env::var("ATHENA_VOLUME_HISTORY_COUNT")
        .map(|value| value.parse().unwrap())
        .unwrap_or(2_000_000);
    verify_history_reads(count).await;
}

async fn verify_history_reads(history_count: i32) {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let seed = seed(seed_store.pool()).await;
    let parent_node = xt::expander(
        "parent",
        ExecutableExpander::Loop {
            state: Default::default(),
            continue_condition: athena_core_control::workflow_model::ValueExpression::Literal(
                LogicalValue::Bool(true),
            ),
            body_ir: xt::empty_ir(),
            next_state: vec![],
            max_iterations: None,
        },
    );
    let mut consumer = xt::leaf("consumer");
    consumer.input_exprs.insert(
        "result".into(),
        athena_core_control::workflow_model::ValueExpression::OutputReference {
            node_id: "parent".into(),
            output_name: "result".into(),
        },
    );
    let run = create_run(
        &seed_store,
        &seed,
        xt::workflow(BTreeMap::from([
            ("parent".into(), parent_node),
            ("consumer".into(), consumer),
        ])),
    )
    .await
    .run_id;
    let parent = create_attempt(&seed_store, run, "parent").await;
    let consumer = create_attempt(&seed_store, run, "consumer").await;
    seed_store
        .transition_run_status(
            &request_id("bounded-start"),
            run,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();
    seed_store
        .mark_attempt_context_pending(
            &request_id("bounded-context"),
            parent.execution_attempt_id,
            "Ready".into(),
        )
        .await
        .unwrap();
    let mut child = initial_attempt_spec("parent/iter_0/body");
    child.parent_attempt_id = Some(parent.execution_attempt_id);
    child.parent_node_id = Some(parent.node_id.clone());
    let expanded = seed_store
        .apply_attempt_expansion(
            &request_id("bounded-expand"),
            AttemptExpansionApply {
                run_id: run,
                execution_attempt_id: parent.execution_attempt_id,
                child_attempts: vec![child],
                expansion_state: AttemptExpansionState::Loop {
                    iteration: 0,
                    child_node_ids: vec!["parent/iter_0/body".into()],
                    output_exprs: Default::default(),
                    next_state: Default::default(),
                },
                effective_cache_key: None,
                running_message: "Expanded".into(),
                admission: ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .unwrap();
    let child = expanded.child_attempts[0].execution_attempt_id;
    let (wire, store) = WireCounter::connect().await;
    for _ in 0..2 {
        read_decisions(
            &store,
            run,
            parent.execution_attempt_id,
            consumer.execution_attempt_id,
        )
        .await;
    }
    wire.take();
    read_decisions(
        &store,
        run,
        parent.execution_attempt_id,
        consumer.execution_attempt_id,
    )
    .await;
    let before = wire.take();
    let seeded = std::time::Instant::now();
    append_settled_history(&seed_store, child, history_count).await;
    println!(
        "VOLUME_HISTORY_SEED count={history_count} seconds={:.3}",
        seeded.elapsed().as_secs_f64()
    );
    let reading = std::time::Instant::now();
    let timings = read_decisions(
        &store,
        run,
        parent.execution_attempt_id,
        consumer.execution_attempt_id,
    )
    .await;
    let after = wire.take();
    println!(
        "VOLUME_HISTORY_READ elapsed_ms={:.3}",
        reading.elapsed().as_secs_f64() * 1000.0
    );
    println!("VOLUME_HISTORY_PHASES page_dependency_children_completion_ms={timings:?}");
    println!("SCHEDULER_HISTORY_READ run={run} history={history_count} before_bytes={} after_bytes={} before_rounds={} after_rounds={}", before.0, after.0, before.1, after.1);
    assert!(
        after.0 <= before.0 + 512,
        "completed history increased response bytes: {before:?} -> {after:?}"
    );
    assert_eq!(after.1, before.1);

    sqlx::query!(
        "UPDATE execution_attempts SET status = 'succeeded', completed_at = now() WHERE id = $1",
        child
    )
    .execute(seed_store.pool())
    .await
    .unwrap();
    assert_eq!(
        store
            .expander_child_closeout_for_attempt(
                &request_id("bounded-settled"),
                parent.execution_attempt_id
            )
            .await
            .unwrap()
            .action,
        ExpanderChildCloseoutAction::Succeed
    );
    sqlx::query!("UPDATE execution_attempts SET status = 'succeeded', completed_at = now() WHERE run_id = $1 AND status <> 'succeeded'", run)
        .execute(seed_store.pool()).await.unwrap();
    assert_eq!(
        store
            .leaf_dependency_closeout_for_attempt(
                &request_id("bounded-dep-ready"),
                consumer.execution_attempt_id
            )
            .await
            .unwrap()
            .action,
        LeafDependencyCloseoutAction::Continue
    );
    assert_eq!(
        store
            .finalize_terminal_payload_run(
                &request_id("bounded-ready"),
                run,
                false,
                &Default::default()
            )
            .await
            .unwrap()
            .decision,
        TerminalPayloadCompletionDecision::SucceededReady
    );

    // A direct failure wins over an earlier dependency skip, including after
    // a previous successful-readiness classification used a different phase.
    sqlx::query!("UPDATE execution_attempts SET status = 'skipped', resolution = 'dep_failed', error_message = 'upstream failed' WHERE run_id = $1 AND node_id = 'history/1'", run)
        .execute(seed_store.pool()).await.unwrap();
    sqlx::query!("UPDATE execution_attempts SET status = 'failed', error_message = 'original failure' WHERE id = $1", consumer.execution_attempt_id)
        .execute(seed_store.pool()).await.unwrap();
    let phase = request_id("bounded-failed");
    let failed = store
        .finalize_terminal_payload_run(&phase, run, false, &Default::default())
        .await
        .unwrap();
    assert_eq!(failed.decision, TerminalPayloadCompletionDecision::Failed);
    assert_eq!(failed.error_message.as_deref(), Some("original failure"));
    assert!(
        store
            .finalize_terminal_payload_run(&phase, run, false, &Default::default())
            .await
            .unwrap()
            .idempotent_replay
    );
    store.pool().close().await;
}

async fn read_decisions(
    store: &PgCoreControlStore,
    run: Uuid,
    parent: Uuid,
    consumer: Uuid,
) -> [f64; 4] {
    let mut clock = std::time::Instant::now();
    let page = store.list_run_tick_attempts(run, None, 64).await.unwrap();
    assert_eq!(page.attempts.len(), 3);
    assert!(page.next_cursor.is_none());
    let page_ms = clock.elapsed().as_secs_f64() * 1000.0;
    clock = std::time::Instant::now();
    assert_eq!(
        store
            .leaf_dependency_closeout_for_attempt(&request_id("bounded-dependency"), consumer)
            .await
            .unwrap()
            .action,
        LeafDependencyCloseoutAction::Wait
    );
    let dependency_ms = clock.elapsed().as_secs_f64() * 1000.0;
    clock = std::time::Instant::now();
    assert_eq!(
        store
            .expander_child_closeout_for_attempt(&request_id("bounded-children"), parent)
            .await
            .unwrap()
            .action,
        ExpanderChildCloseoutAction::Wait
    );
    let children_ms = clock.elapsed().as_secs_f64() * 1000.0;
    clock = std::time::Instant::now();
    assert_eq!(
        store
            .finalize_terminal_payload_run(
                &request_id("bounded-completion"),
                run,
                false,
                &Default::default()
            )
            .await
            .unwrap()
            .decision,
        TerminalPayloadCompletionDecision::PendingAttempts
    );
    [
        page_ms,
        dependency_ms,
        children_ms,
        clock.elapsed().as_secs_f64() * 1000.0,
    ]
}

#[tokio::test]
async fn runtime_parent_completion_reads_only_unfinished_or_unconsumed_calls() {
    verify_runtime_call_history(10_000).await;
}

#[tokio::test]
#[ignore = "large isolated database stress; run explicitly on disposable resources"]
async fn million_runtime_calls_stress() {
    let count = std::env::var("ATHENA_VOLUME_HISTORY_COUNT")
        .map(|value| value.parse().unwrap())
        .unwrap_or(1_000_000);
    verify_runtime_call_history(count).await;
}

async fn verify_runtime_call_history(history_count: i32) {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let seed = seed(seed_store.pool()).await;
    let run = create_run(&seed_store, &seed, default_plan()).await.run_id;
    let parent = create_attempt(&seed_store, run, "node-a")
        .await
        .execution_attempt_id;
    let (wire, store) = WireCounter::connect().await;
    for _ in 0..2 {
        assert_eq!(
            store
                .runtime_call_parent_completion_for_attempt(parent)
                .await
                .unwrap()
                .decision,
            RuntimeCallParentCompletionDecision::Complete
        );
    }
    wire.take();
    store
        .runtime_call_parent_completion_for_attempt(parent)
        .await
        .unwrap();
    let before = wire.take();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (id, parent_execution_attempt_id, run_id, call_key, request_hash,
            state, source, exact_code_ref, expected_output_names, result_consumed_at)
        SELECT gen_random_uuid(), $1, (SELECT run_id FROM execution_attempts WHERE id = $1), 'completed/' || n, repeat('a', 64), 'succeeded',
            '{"kind":"block","block_key":"blocks/store_fixture.py:store_fixture"}'::jsonb,
            '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
            '[]'::jsonb, now()
        FROM generate_series(1, $2::int) AS calls(n)
        "#,
        parent,
        history_count,
    )
    .execute(seed_store.pool())
    .await
    .unwrap();
    assert_eq!(
        store
            .runtime_call_parent_completion_for_attempt(parent)
            .await
            .unwrap()
            .decision,
        RuntimeCallParentCompletionDecision::Complete
    );
    let after = wire.take();
    println!("RUNTIME_HISTORY_READ calls={history_count} before_bytes={} after_bytes={} before_rounds={} after_rounds={}", before.0, after.0, before.1, after.1);
    assert!(after.0 <= before.0 + 256);
    assert_eq!(after.1, before.1);
    sqlx::query!("UPDATE runtime_calls SET state = 'failed', result_consumed_at = NULL WHERE parent_execution_attempt_id = $1 AND call_key = 'completed/1'", parent)
        .execute(seed_store.pool()).await.unwrap();
    assert_eq!(
        store
            .runtime_call_parent_completion_for_attempt(parent)
            .await
            .unwrap()
            .decision,
        RuntimeCallParentCompletionDecision::RejectUnconsumed
    );
    sqlx::query!("UPDATE runtime_calls SET state = 'pending', result_consumed_at = NULL WHERE parent_execution_attempt_id = $1 AND call_key = 'completed/2'", parent)
        .execute(seed_store.pool()).await.unwrap();
    assert_eq!(
        store
            .runtime_call_parent_completion_for_attempt(parent)
            .await
            .unwrap()
            .decision,
        RuntimeCallParentCompletionDecision::RejectUnfinished
    );
    let canceled = store
        .request_runtime_call_cancellation_for_parent_attempt(parent)
        .await
        .unwrap();
    assert_eq!(canceled.changed_count, 1);
    assert_eq!(
        store
            .runtime_call_parent_completion_for_attempt(parent)
            .await
            .unwrap()
            .decision,
        RuntimeCallParentCompletionDecision::RejectUnconsumed
    );
    sqlx::query!("UPDATE runtime_calls SET result_consumed_at = now() WHERE parent_execution_attempt_id = $1 AND result_consumed_at IS NULL", parent)
        .execute(seed_store.pool()).await.unwrap();
    assert_eq!(
        store
            .runtime_call_parent_completion_for_attempt(parent)
            .await
            .unwrap()
            .decision,
        RuntimeCallParentCompletionDecision::Complete
    );
    store.pool().close().await;
}

#[tokio::test]
async fn actionable_attempt_pages_advance_past_waiting_work_and_omit_history() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let nodes = (0..201)
        .map(|index| {
            let id = format!("node-{index:03}");
            (id.clone(), xt::leaf(&id))
        })
        .collect();
    let run = create_run(&store, &seed, xt::workflow(nodes)).await.run_id;
    let before = store.list_run_attempts(run).await.unwrap();
    let expected = before
        .iter()
        .map(|a| a.execution_attempt_id)
        .collect::<BTreeSet<_>>();
    append_settled_history(&store, before[0].execution_attempt_id, 10_000).await;
    let mut cursor = None;
    let mut found = BTreeSet::new();
    let mut pages = 0;
    loop {
        let page = store.list_run_tick_attempts(run, cursor, 31).await.unwrap();
        assert!(page.attempts.len() <= 31);
        assert!(page
            .attempts
            .iter()
            .all(|a| a.status == AttemptStatus::Pending));
        for attempt in &page.attempts {
            assert!(cursor.is_none_or(|after| attempt.execution_attempt_id > after));
            assert!(
                found.insert(attempt.execution_attempt_id),
                "cursor repeated an attempt"
            );
        }
        pages += 1;
        if page.next_cursor.is_none() {
            break;
        }
        assert_ne!(page.next_cursor, cursor);
        cursor = page.next_cursor;
        assert!(pages < 10, "waiting work prevented the scan from advancing");
    }
    assert_eq!(pages, 7);
    assert_eq!(found, expected);
    // A fresh coordinator can repeat the scan without a durable scheduling cursor.
    assert_eq!(
        store
            .list_run_tick_attempts(run, None, 31)
            .await
            .unwrap()
            .attempts[0]
            .execution_attempt_id,
        *expected.first().unwrap()
    );
}

#[tokio::test]
async fn run_cancellation_drains_durable_batches_after_restart_and_competing_passes() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    for fail_run in [false, true] {
        let run = create_run(
            &store,
            &seed,
            xt::workflow(BTreeMap::from([("root".to_string(), xt::leaf("root"))])),
        )
        .await
        .run_id;
        let root = store.list_run_attempts(run).await.unwrap().remove(0);
        append_settled_history(&store, root.execution_attempt_id, 10_000).await;
        sqlx::query!(r#"
            INSERT INTO execution_attempts (
                id, execution_plan_id, run_id, node_id, attempt_number, status, resolution,
                materialized_node, execution_backend, queue_timeout_s, priority,
                system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures)
            SELECT gen_random_uuid(), a.execution_plan_id, a.run_id, 'queued/' || item.n,
                   1, 'pending', a.resolution, a.materialized_node, a.execution_backend, a.queue_timeout_s,
                   a.priority, 0, a.system_retry_limit, a.runner_reconnect_grace_s, '[]'::jsonb
            FROM execution_attempts a CROSS JOIN generate_series(1, 512) item(n)
            WHERE a.id = $1
        "#, root.execution_attempt_id).execute(store.pool()).await.unwrap();
        store
            .transition_run_status(
                &request_id("cancel-start"),
                run,
                RunStatus::Created,
                RunStatus::Running,
                None,
            )
            .await
            .unwrap();
        if fail_run {
            store
                .fail_active_run(
                    &request_id("cancel-failure"),
                    run,
                    athena_core_control::Failure::known(
                        athena_core_control::FailureKind::Internal,
                        "run_failed",
                        "Fail before draining the queue",
                    ),
                )
                .await
                .unwrap();
        } else {
            let request = request_id("cancel-batch");
            let first = store.request_run_kill(&request, run).await.unwrap();
            assert_eq!(first.status, RunStatus::Killing);
            assert_eq!(first.local_attempt_count, 128);
            let replay = store.request_run_kill(&request, run).await.unwrap();
            assert!(replay.idempotent_replay);
            assert_eq!(replay.local_attempt_count, 128);
        }
        assert_eq!(
            sqlx::query_scalar!(
                r#"SELECT COUNT(*) AS "count!" FROM execution_attempts
            WHERE run_id = $1 AND status = 'pending'"#,
                run
            )
            .fetch_one(store.pool())
            .await
            .unwrap(),
            385
        );
        assert!(sqlx::query_scalar!(
            "SELECT next_tick_at IS NOT NULL AS \"due!\" FROM run_schedules WHERE run_id = $1",
            run,
        )
        .fetch_one(store.pool())
        .await
        .unwrap());
        // No cursor or coordinator-local state is needed after a restart.
        let (first, second) = tokio::join!(
            store.advance_run_cancellation(run),
            store.advance_run_cancellation(run)
        );
        assert!(first.unwrap().0);
        assert!(second.unwrap().0);
        assert_eq!(
            sqlx::query_scalar!(
                r#"SELECT COUNT(*) AS "count!" FROM execution_attempts
            WHERE run_id = $1 AND status = 'pending'"#,
                run
            )
            .fetch_one(store.pool())
            .await
            .unwrap(),
            129
        );
        let mut passes = 0;
        while store.advance_run_cancellation(run).await.unwrap().0 {
            passes += 1;
            assert!(
                passes <= 3,
                "settled rows must leave the cancellation work set"
            );
        }
        assert_eq!(passes, 2);
        assert_eq!(
            store
                .find_run_execution_state(run)
                .await
                .unwrap()
                .unwrap()
                .status,
            if fail_run {
                RunStatus::Failed
            } else {
                RunStatus::Killed
            }
        );
        // The terminal tick acknowledges the durable cancellation wake; no
        // startup full-population scan is involved in recovery.
        assert_eq!(
            sqlx::query_scalar!(
                r#"SELECT COUNT(*) AS "count!" FROM execution_attempts
            WHERE run_id = $1 AND status = 'succeeded'"#,
                run
            )
            .fetch_one(store.pool())
            .await
            .unwrap(),
            10_000
        );
        assert!(!sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM execution_attempts
            WHERE run_id = $1 AND status NOT IN ('succeeded', 'failed', 'killed', 'skipped')) AS "exists!""#, run)
            .fetch_one(store.pool()).await.unwrap());
    }
}

#[tokio::test]
async fn map_generation_commits_items_children_and_cursor_as_one_fenced_batch() {
    use athena_core_control::AttemptMapExpansionItem;
    use athena_core_control_service::store::MapExpansionBatch;
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let node = xt::expander(
        "map",
        ExecutableExpander::Map {
            collection: athena_core_control::workflow_model::ValueExpression::Literal(
                LogicalValue::List(vec![]),
            ),
            item_arg: "item".into(),
            body_ir: xt::empty_ir(),
            max_items: None,
            min_success_ratio: None,
        },
    );
    let run = create_run(
        &store,
        &seed,
        xt::workflow(BTreeMap::from([("map".into(), node)])),
    )
    .await
    .run_id;
    let parent = store.list_run_attempts(run).await.unwrap().remove(0);
    store
        .transition_run_status(
            &request_id("map-start"),
            run,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();
    store
        .mark_attempt_context_pending(
            &request_id("map-ready"),
            parent.execution_attempt_id,
            "Ready".into(),
        )
        .await
        .unwrap();
    let source_run = create_run(&store, &seed, xt::workflow(BTreeMap::new()))
        .await
        .run_id;
    sqlx::query!(
        "UPDATE runs SET status = 'succeeded', completed_at = now() WHERE id = $1",
        source_run
    )
    .execute(store.pool())
    .await
    .unwrap();
    let source_output = Uuid::new_v4();
    let source_value = serde_json::to_value(LogicalValue::List(
        (0..68)
            .map(|i| LogicalValue::Integer(i.to_string()))
            .collect(),
    ))
    .unwrap();
    sqlx::query!(
        "INSERT INTO execution_outputs (id, owner_kind, lab_id, run_id, node_id, output_name, \
         resolution_origin, output_generation_id, value, tags, output_metadata) \
         VALUES ($1, 'run', $2, $3, '__workflow__', 'items', 'executed', $1, $4, '[]', '{}')",
        source_output,
        seed.lab_id,
        source_run,
        source_value,
    )
    .execute(store.pool())
    .await
    .unwrap();
    let batch = |start: u64, count: u64, complete: bool| {
        let mut children = Vec::new();
        let mut items = Vec::new();
        for index in start..start + count {
            let node_id = format!("map[{index}]/body");
            let mut child = initial_attempt_spec(&node_id);
            child.parent_attempt_id = Some(parent.execution_attempt_id);
            child.parent_node_id = Some(parent.node_id.clone());
            children.push(child);
            items.push(AttemptMapExpansionItem {
                index,
                child_node_ids: vec![node_id.clone()],
                outputs: std::collections::BTreeMap::from([(
                    "result".into(),
                    ValueExpression::OutputReference {
                        node_id: node_id.clone(),
                        output_name: "result".into(),
                    },
                )]),
            });
        }
        (
            AttemptExpansionApply {
                run_id: run,
                execution_attempt_id: parent.execution_attempt_id,
                child_attempts: children,
                expansion_state: AttemptExpansionState::Map {
                    next_index: start + count,
                    source_byte_offset: 0,
                    generation_complete: complete,
                },
                effective_cache_key: None,
                running_message: "Expanded map batch".into(),
                admission: ExpansionAdmission {
                    max_state_bytes: 10 * 1024 * 1024,
                },
            },
            MapExpansionBatch {
                expected_next_index: start,
                expected_source_byte_offset: 0,
                collection_input:
                    athena_core_control::runtime_input::RuntimeInput::ExistingExecutionOutput(
                        source_output,
                    ),
                items,
            },
        )
    };
    let (command, items) = batch(0, 64, false);
    let first_key = request_id("map-first");
    let other_key = request_id("map-racer");
    let (first, second) = tokio::join!(
        store.apply_map_expansion_batch(&first_key, command.clone(), items.clone()),
        store.apply_map_expansion_batch(&other_key, command.clone(), items.clone()),
    );
    assert_ne!(first.is_ok(), second.is_ok());
    let winner_key = if first.is_ok() {
        &first_key
    } else {
        &other_key
    };
    assert!(
        store
            .apply_map_expansion_batch(winner_key, command, items)
            .await
            .unwrap()
            .idempotent_replay
    );
    assert!(matches!(
        store
            .tombstone_execution_outputs(
                &request_id("map-active-source"),
                vec![source_output],
                "delete input".into(),
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(sqlx::query_scalar!(
        "SELECT count(*) FROM execution_input_lineage WHERE execution_attempt_id = $1 AND source_execution_output_id = $2",
        parent.execution_attempt_id, source_output,
    ).fetch_one(store.pool()).await.unwrap(), Some(1));
    let (drift, mut drift_batch) = batch(64, 2, false);
    drift_batch.collection_input =
        athena_core_control::runtime_input::RuntimeInput::NewValue(LogicalValue::List(vec![]));
    assert!(
        matches!(store.apply_map_expansion_batch(&request_id("map-input-drift"), drift, drift_batch).await,
        Err(StoreError::Conflict(message)) if message.contains("collection identity changed"))
    );
    let first_page = store
        .list_map_expansion_items(parent.execution_attempt_id, None, 31)
        .await
        .unwrap();
    let next_page = store
        .list_map_expansion_items(parent.execution_attempt_id, Some(30), 31)
        .await
        .unwrap();
    assert_eq!(first_page.len(), 31);
    assert_eq!(next_page[0].index, 31);
    let item = store
        .map_expansion_item_for_child(parent.execution_attempt_id, "map[47]/body")
        .await
        .unwrap();
    assert_eq!(item.index, 47);
    let selected = store
        .get_run_attempts_by_node_ids(run, &["map[47]/body".into()])
        .await
        .unwrap()
        .remove(0);
    let (wire, reader) = WireCounter::connect().await;
    // Both scheduler dispatch and the attempt drawer use the same lexical
    // contract. Other map items and completed iterations never cross the wire.
    reader
        .get_run_attempt_io(run, selected.execution_attempt_id)
        .await
        .unwrap();
    wire.take();
    let before = reader
        .get_run_attempt_io(run, selected.execution_attempt_id)
        .await
        .unwrap();
    let before_wire = wire.take();
    append_settled_history(&store, selected.execution_attempt_id, 10_000).await;
    let after = reader
        .get_run_attempt_io(run, selected.execution_attempt_id)
        .await
        .unwrap();
    let after_wire = wire.take();
    assert_eq!(before, after);
    assert_eq!(after.required_output_names, vec!["result"]);
    assert_eq!(
        reader
            .attempt_required_output_names(&selected)
            .await
            .unwrap(),
        vec!["result"]
    );
    assert_eq!(before_wire, after_wire);
    // An error after the first child insert must roll back children, metadata,
    // the cursor, and the receipt together. The exact request can then retry.
    let (mut bad, items) = batch(64, 2, false);
    bad.child_attempts[1].status = AttemptStatus::Running;
    let crash_key = request_id("map-crash");
    assert!(store
        .apply_map_expansion_batch(&crash_key, bad, items)
        .await
        .is_err());
    assert!(store
        .list_map_expansion_items(parent.execution_attempt_id, Some(63), 31)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(store.list_run_attempts(run).await.unwrap().len(), 10_065);
    let (good, items) = batch(64, 2, false);
    store
        .apply_map_expansion_batch(&crash_key, good, items)
        .await
        .unwrap();
    let (last, items) = batch(66, 2, true);
    store
        .apply_map_expansion_batch(&request_id("map-last"), last, items)
        .await
        .unwrap();
    let final_state = store
        .get_attempt(parent.execution_attempt_id)
        .await
        .unwrap()
        .expansion_state
        .unwrap();
    assert_eq!(
        final_state,
        AttemptExpansionState::Map {
            next_index: 68,
            source_byte_offset: 0,
            generation_complete: true
        }
    );
    assert!(
        serde_json::to_vec(&final_state).unwrap().len() < 128,
        "parent state must not include item metadata"
    );
    let (late, items) = batch(68, 1, true);
    assert!(store
        .apply_map_expansion_batch(&request_id("map-after-complete"), late, items)
        .await
        .is_err());
    store
        .request_run_kill(&request_id("map-kill"), run)
        .await
        .unwrap();
    let (late, items) = batch(68, 1, true);
    assert!(store
        .apply_map_expansion_batch(&request_id("map-after-kill"), late, items)
        .await
        .is_err());
    assert_eq!(store.list_run_attempts(run).await.unwrap().len(), 10_069);
    store
        .tombstone_execution_outputs(
            &request_id("map-settled-source"),
            vec![source_output],
            "settled input".into(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn completion_pages_handled_failures_and_restarts_after_a_new_event() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(
        &store,
        &seed,
        xt::workflow(BTreeMap::from([("parent".into(), xt::leaf("parent"))])),
    )
    .await
    .run_id;
    let parent = store
        .list_run_attempts(run)
        .await
        .unwrap()
        .remove(0)
        .execution_attempt_id;
    store
        .transition_run_status(
            &request_id("scan-start"),
            run,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (id, parent_execution_attempt_id, run_id, call_key, request_hash,
            state, source, exact_code_ref, expected_output_names, result_consumed_at)
        SELECT gen_random_uuid(), $1, (SELECT run_id FROM execution_attempts WHERE id = $1), 'handled/' || n, repeat('a', 64), 'failed',
            '{"kind":"block","block_key":"blocks/store_fixture.py:store_fixture"}'::jsonb,
            '{"repo_url":"example.test/store-fixture","commit_sha":"abc123"}'::jsonb,
            '[]'::jsonb, now() FROM generate_series(1, 10000) AS calls(n)
    "#,
        parent
    )
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query!(r#"
        INSERT INTO execution_attempts (
            id, execution_plan_id, run_id, node_id, parent_node_id, parent_attempt_id,
            runtime_call_id, attempt_number, status, resolution, materialized_node, execution_backend,
            queue_timeout_s, priority, system_retry_count, system_retry_limit,
            runner_reconnect_grace_s, placement_failures, completed_at)
        SELECT gen_random_uuid(), p.execution_plan_id, p.run_id, call.call_key, p.node_id, p.id,
               call.id, 1, 'failed', 'executed', p.materialized_node, p.execution_backend,
               p.queue_timeout_s, p.priority, 0, p.system_retry_limit, p.runner_reconnect_grace_s, '[]'::jsonb, now()
        FROM execution_attempts p JOIN runtime_calls call ON call.parent_execution_attempt_id=p.id
        WHERE p.id=$1
    "#, parent).execute(store.pool()).await.unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET status='succeeded', completed_at=now() WHERE id=$1",
        parent
    )
    .execute(store.pool())
    .await
    .unwrap();
    let first = store
        .finalize_terminal_payload_run(&request_id("scan-first"), run, false, &Default::default())
        .await
        .unwrap();
    assert_eq!(
        first.decision,
        TerminalPayloadCompletionDecision::ScanningHistory
    );
    assert!(first.scan.has_more());
    store
        .append_event(
            &request_id("scan-event"),
            EventAppend {
                run_id: run,
                execution_attempt_id: None,
                node_id: None,
                event_type: "log".into(),
                event_name: Some("scan-restart".into()),
                payload: json!({"level":"info","message":"new event"}),
            },
        )
        .await
        .unwrap();
    let mut scan = first.scan;
    let mut passes = 0;
    loop {
        let outcome = store
            .finalize_terminal_payload_run(&request_id("scan-page"), run, false, &scan)
            .await
            .unwrap();
        scan = outcome.scan;
        passes += 1;
        if outcome.decision == TerminalPayloadCompletionDecision::SucceededReady {
            break;
        }
        assert_eq!(
            outcome.decision,
            TerminalPayloadCompletionDecision::ScanningHistory
        );
        assert!(scan.has_more());
        assert!(passes < 80);
    }
    assert_eq!(
        passes, 79,
        "a changed event sequence restarts the disposable scan"
    );
    assert!(!scan.has_more());
    assert_eq!(
        store
            .find_run_execution_state(run)
            .await
            .unwrap()
            .unwrap()
            .status,
        RunStatus::Running
    );
    // An event after readiness also invalidates the completed proof. Changing
    // an earlier candidate models the race a stale cursor must never hide.
    sqlx::query!(
        "UPDATE execution_attempts SET status='failed' WHERE id=$1",
        parent
    )
    .execute(store.pool())
    .await
    .unwrap();
    store
        .append_event(
            &request_id("scan-invalidate"),
            EventAppend {
                run_id: run,
                execution_attempt_id: None,
                node_id: None,
                event_type: "log".into(),
                event_name: Some("scan-invalidated".into()),
                payload: json!({"level":"info","message":"new terminal fact"}),
            },
        )
        .await
        .unwrap();
    let failed = store
        .finalize_terminal_payload_run(&request_id("scan-failure"), run, false, &scan)
        .await
        .unwrap();
    assert_eq!(failed.decision, TerminalPayloadCompletionDecision::Failed);
    assert_eq!(
        failed.error_message.as_deref(),
        Some("Node 'parent' did not succeed")
    );
}

#[tokio::test]
async fn allow_failure_call_node_continues_downstream_and_allows_run_success() {
    use athena_core_control::workflow_model::ValueExpression;
    use athena_core_control::LeafDependencyCloseoutAction;
    use athena_core_control_service::store::TerminalPayloadScan;

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut optional = xt::leaf("optional");
    optional.allow_failure = true;
    let mut downstream = xt::leaf("downstream");
    downstream.input_exprs.insert(
        "upstream".into(),
        ValueExpression::OutputReference {
            node_id: "optional".into(),
            output_name: "result".into(),
        },
    );
    let run = create_run(
        &store,
        &seed,
        xt::workflow(BTreeMap::from([
            ("optional".into(), optional),
            ("downstream".into(), downstream),
        ])),
    )
    .await
    .run_id;
    store
        .transition_run_status(
            &request_id("start"),
            run,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();
    let attempts = store.list_run_attempts(run).await.unwrap();
    let optional_attempt = attempts
        .iter()
        .find(|a| a.node_id == "optional")
        .unwrap()
        .clone();
    let downstream_attempt = attempts
        .iter()
        .find(|a| a.node_id == "downstream")
        .unwrap()
        .clone();

    // Fail the optional leaf node after execution.
    store
        .transition_attempt_status(
            &request_id("opt-fail"),
            run,
            "optional",
            optional_attempt.attempt_number,
            AttemptStatus::Pending,
            AttemptStatus::Failed,
            AttemptStatusUpdate {
                error_message: Some("OOM killed".into()),
                resolution: Some("executed".into()),
                effective_cache_key: None,
                outputs: Vec::new(),
                workspace_id: None,
                compute_endpoint_id: None,
                compute_pool_id: None,
                clear_dispatch_claim: false,
            },
        )
        .await
        .unwrap();

    assert!(store
        .is_allowed_failure_terminal_attempt(run, "optional")
        .await
        .unwrap());
    let dep = store
        .leaf_dependency_closeout_for_attempt(
            &request_id("dep-closeout"),
            downstream_attempt.execution_attempt_id,
        )
        .await
        .unwrap();
    assert_eq!(dep.action, LeafDependencyCloseoutAction::Continue);

    // Downstream succeeds; the Run should complete as Succeeded while optional stays Failed.
    store
        .transition_attempt_status(
            &request_id("down-ok"),
            run,
            "downstream",
            downstream_attempt.attempt_number,
            AttemptStatus::Pending,
            AttemptStatus::Succeeded,
            AttemptStatusUpdate {
                error_message: None,
                resolution: Some("executed".into()),
                effective_cache_key: None,
                outputs: Vec::new(),
                workspace_id: None,
                compute_endpoint_id: None,
                compute_pool_id: None,
                clear_dispatch_claim: false,
            },
        )
        .await
        .unwrap();

    let scan = TerminalPayloadScan::default();
    let ready = store
        .finalize_terminal_payload_run(&request_id("fin-1"), run, false, &scan)
        .await
        .unwrap();
    assert_eq!(
        ready.decision,
        TerminalPayloadCompletionDecision::SucceededReady
    );
    let optional_after = store
        .get_attempt(optional_attempt.execution_attempt_id)
        .await
        .unwrap();
    assert_eq!(optional_after.status, AttemptStatus::Failed);
    assert_eq!(optional_after.error_message.as_deref(), Some("OOM killed"));
}

#[tokio::test]
async fn partial_success_map_closeout_enforces_ratio_and_allows_run_success() {
    use athena_core_control::discovery_model::ExecutionBackend;
    use athena_core_control::logical_value::LogicalValue;
    use athena_core_control::workflow_model::executable::ExecutableExpander;
    use athena_core_control::workflow_model::ValueExpression;
    use athena_core_control::{
        AttemptExpansionState, AttemptMapExpansionItem, ExpanderChildCloseoutAction,
    };
    use athena_core_control_service::store::{MapExpansionBatch, TerminalPayloadScan};

    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    for (ratio, expect_succeed) in [(0.5_f64, true), (0.95_f64, false)] {
        let map_node = xt::expander(
            "sweep",
            ExecutableExpander::Map {
                collection: ValueExpression::Literal(LogicalValue::List(vec![])),
                item_arg: "item".into(),
                body_ir: xt::empty_ir(),
                max_items: None,
                min_success_ratio: Some(ratio),
            },
        );
        let run = create_run(
            &store,
            &seed,
            xt::workflow(BTreeMap::from([("sweep".into(), map_node)])),
        )
        .await
        .run_id;
        store
            .transition_run_status(
                &request_id("start"),
                run,
                RunStatus::Created,
                RunStatus::Running,
                None,
            )
            .await
            .unwrap();
        let parent = store.list_run_attempts(run).await.unwrap().remove(0);

        let child_specs: Vec<InitialAttemptSpec> = (0..3)
            .map(|i| InitialAttemptSpec {
                node_id: format!("sweep[{i}]/sim"),
                parent_node_id: Some("sweep".into()),
                parent_attempt_id: Some(parent.execution_attempt_id),
                status: AttemptStatus::Pending,
                resolution: "executed".into(),
                materialized_node: xt::leaf(&format!("sweep[{i}]/sim")),
                placement_backends: vec![ExecutionBackend::Process],
            })
            .collect();
        let items: Vec<AttemptMapExpansionItem> = (0..3)
            .map(|i| AttemptMapExpansionItem {
                index: i,
                child_node_ids: vec![format!("sweep[{i}]/sim")],
                outputs: BTreeMap::new(),
            })
            .collect();
        store
            .apply_map_expansion_batch(
                &request_id("expand"),
                AttemptExpansionApply {
                    run_id: run,
                    execution_attempt_id: parent.execution_attempt_id,
                    child_attempts: child_specs,
                    expansion_state: AttemptExpansionState::Map {
                        next_index: 3,
                        source_byte_offset: 0,
                        generation_complete: true,
                    },
                    effective_cache_key: None,
                    running_message: "Expanded".into(),
                    admission: ExpansionAdmission {
                        max_state_bytes: 1_000_000,
                    },
                },
                MapExpansionBatch {
                    expected_next_index: 0,
                    expected_source_byte_offset: 0,
                    collection_input: athena_core_control::runtime_input::RuntimeInput::NewValue(
                        LogicalValue::List(vec![]),
                    ),
                    items,
                },
            )
            .await
            .unwrap();

        // Item 0 succeeds, item 1 fails, item 2 is still pending -> must WAIT (not fail-fast!).
        store
            .transition_attempt_status(
                &request_id("c0-ok"),
                run,
                "sweep[0]/sim",
                1,
                AttemptStatus::Pending,
                AttemptStatus::Succeeded,
                AttemptStatusUpdate {
                    error_message: None,
                    resolution: Some("executed".into()),
                    effective_cache_key: None,
                    outputs: Vec::new(),
                    workspace_id: None,
                    compute_endpoint_id: None,
                    compute_pool_id: None,
                    clear_dispatch_claim: false,
                },
            )
            .await
            .unwrap();
        store
            .transition_attempt_status(
                &request_id("c1-fail"),
                run,
                "sweep[1]/sim",
                1,
                AttemptStatus::Pending,
                AttemptStatus::Failed,
                AttemptStatusUpdate {
                    error_message: Some("worker evicted".into()),
                    resolution: Some("executed".into()),
                    effective_cache_key: None,
                    outputs: Vec::new(),
                    workspace_id: None,
                    compute_endpoint_id: None,
                    compute_pool_id: None,
                    clear_dispatch_claim: false,
                },
            )
            .await
            .unwrap();

        let waiting = store
            .expander_child_closeout_for_attempt(
                &request_id("close-wait"),
                parent.execution_attempt_id,
            )
            .await
            .unwrap();
        assert_eq!(waiting.action, ExpanderChildCloseoutAction::Wait);

        // Now item 2 succeeds -> 2/3 succeeded.
        store
            .transition_attempt_status(
                &request_id("c2-ok"),
                run,
                "sweep[2]/sim",
                1,
                AttemptStatus::Pending,
                AttemptStatus::Succeeded,
                AttemptStatusUpdate {
                    error_message: None,
                    resolution: Some("executed".into()),
                    effective_cache_key: None,
                    outputs: Vec::new(),
                    workspace_id: None,
                    compute_endpoint_id: None,
                    compute_pool_id: None,
                    clear_dispatch_claim: false,
                },
            )
            .await
            .unwrap();

        assert!(!store
            .map_item_has_unhandled_failure(run, &["sweep[0]/sim".into()])
            .await
            .unwrap());
        assert!(store
            .map_item_has_unhandled_failure(run, &["sweep[1]/sim".into()])
            .await
            .unwrap());
        assert!(!store
            .map_item_has_unhandled_failure(run, &["sweep[2]/sim".into()])
            .await
            .unwrap());

        let closeout = store
            .expander_child_closeout_for_attempt(
                &request_id("close-final"),
                parent.execution_attempt_id,
            )
            .await
            .unwrap();
        if expect_succeed {
            assert_eq!(closeout.action, ExpanderChildCloseoutAction::Succeed);
            store
                .transition_attempt_status(
                    &request_id("map-ok"),
                    run,
                    "sweep",
                    1,
                    AttemptStatus::Running,
                    AttemptStatus::Succeeded,
                    AttemptStatusUpdate {
                        error_message: None,
                        resolution: Some("executed".into()),
                        effective_cache_key: None,
                        outputs: Vec::new(),
                        workspace_id: None,
                        compute_endpoint_id: None,
                        compute_pool_id: None,
                        clear_dispatch_claim: false,
                    },
                )
                .await
                .unwrap();
            let scan = TerminalPayloadScan::default();
            let ready = store
                .finalize_terminal_payload_run(&request_id("fin-1"), run, false, &scan)
                .await
                .unwrap();
            assert_eq!(
                ready.decision,
                TerminalPayloadCompletionDecision::SucceededReady
            );
        } else {
            assert_eq!(closeout.action, ExpanderChildCloseoutAction::Fail);
            assert!(closeout
                .error_message
                .as_deref()
                .unwrap_or_default()
                .contains("2/3"));
            let scan = TerminalPayloadScan::default();
            let failed = store
                .finalize_terminal_payload_run(&request_id("fin-fail"), run, false, &scan)
                .await
                .unwrap();
            assert_eq!(failed.decision, TerminalPayloadCompletionDecision::Failed);
            assert_eq!(failed.status, RunStatus::Failed);
        }
    }
}

#[tokio::test]
async fn finalize_pending_attempts_is_not_cached_as_idempotency_receipt() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(
        &store,
        &seed,
        xt::workflow(BTreeMap::from([("train".into(), xt::leaf("train"))])),
    )
    .await
    .run_id;
    store
        .transition_run_status(
            &request_id("start"),
            run,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();

    let phase = request_id("finalize-same-phase");
    let pending = store
        .finalize_terminal_payload_run(&phase, run, false, &Default::default())
        .await
        .unwrap();
    assert_eq!(
        pending.decision,
        TerminalPayloadCompletionDecision::PendingAttempts
    );
    assert!(!pending.completed);
    assert!(!pending.idempotent_replay);

    store
        .transition_attempt_status(
            &request_id("train-fail"),
            run,
            "train",
            1,
            AttemptStatus::Pending,
            AttemptStatus::Failed,
            AttemptStatusUpdate {
                error_message: Some("worker failed".into()),
                resolution: Some("executed".into()),
                effective_cache_key: None,
                outputs: Vec::new(),
                workspace_id: None,
                compute_endpoint_id: None,
                compute_pool_id: None,
                clear_dispatch_claim: false,
            },
        )
        .await
        .unwrap();

    // Reusing the same phase request_id must re-evaluate and finalize the run
    // rather than replaying a stale PendingAttempts receipt forever.
    let failed = store
        .finalize_terminal_payload_run(&phase, run, false, &Default::default())
        .await
        .unwrap();
    assert_eq!(failed.decision, TerminalPayloadCompletionDecision::Failed);
    assert_eq!(failed.status, RunStatus::Failed);
    assert!(failed.completed);
    assert!(!failed.idempotent_replay);

    let replay = store
        .finalize_terminal_payload_run(&phase, run, false, &Default::default())
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.decision, TerminalPayloadCompletionDecision::Failed);
    assert_eq!(replay.status, RunStatus::Failed);
}
