use super::*;
use athena_core_control_service::store::{
    ActiveAttemptCountFilter, ComputeSummaryAttemptRow, GateCreate,
};
use serde_json::json;

#[tokio::test]
async fn exact_output_reads_preserve_latest_live_identity_and_bound_transfer() {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let seed = seed(seed_store.pool()).await;
    let created = create_run(&seed_store, &seed, default_plan()).await;
    let run = created.run_id;
    let first = seed_store.list_run_attempts(run).await.unwrap()[0].execution_attempt_id;
    sqlx::query!(
        r#"
        INSERT INTO execution_attempts (
            id, execution_plan_id, run_id, node_id, attempt_number, status, resolution,
            execution_backend, queue_timeout_s, priority, system_retry_count, system_retry_limit,
            runner_reconnect_grace_s, placement_failures
        )
        SELECT md5(a.id::text || g)::uuid, a.execution_plan_id, a.run_id, a.node_id, g,
            'succeeded', a.resolution, a.execution_backend, a.queue_timeout_s, a.priority,
            0, a.system_retry_limit, a.runner_reconnect_grace_s, '{}'
        FROM execution_attempts a CROSS JOIN generate_series(2, 3) g WHERE a.id = $1
        "#,
        first,
    )
    .execute(seed_store.pool())
    .await
    .unwrap();
    let value = serde_json::to_value(LogicalValue::BlobRef(BlobRef {
        blob_id: "output-read-fixture".into(),
        content_digest: format!("sha256:{}", "a".repeat(64)),
        size_bytes: 42,
        media_type: Some("application/json".into()),
        codec: None,
    }))
    .unwrap();
    sqlx::query!(
        r#"
        INSERT INTO execution_outputs (
            id, owner_kind, execution_attempt_id, lab_id, run_id, node_id, output_name,
            resolution_origin, output_generation_id, value, tags, output_metadata,
            created_at, deleted_at, is_list_page
        )
        SELECT md5(a.id::text || '/' || n)::uuid, 'attempt', a.id, $2, a.run_id, a.node_id,
            CASE WHEN n = 100 THEN '   ' ELSE 'out_' || n END,
            'executed', a.id, $3, '[]', jsonb_build_object('detail', repeat('x', 4096)),
            '2026-01-01'::timestamptz + LEAST(a.attempt_number, 2) * interval '1 second',
            CASE WHEN n = 8 OR (n = 7 AND a.attempt_number = 3) THEN now() END,
            n = 9 AND a.attempt_number = 3
        FROM execution_attempts a CROSS JOIN generate_series(1, 100) n WHERE a.run_id = $1
        "#,
        run,
        seed.lab_id,
        value,
    )
    .execute(seed_store.pool())
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO execution_output_references (execution_output_id, path, content_hash) \
         SELECT id, '', repeat('a', 64) FROM execution_outputs WHERE run_id = $1",
        run,
    )
    .execute(seed_store.pool())
    .await
    .unwrap();

    let (wire, store) = WireCounter::connect().await;
    for _ in 0..2 {
        store
            .list_latest_execution_outputs_by_output_name(run, "node-a", false)
            .await
            .unwrap();
        store
            .get_latest_execution_output(run, "node-a", "out_1")
            .await
            .unwrap();
        store
            .get_latest_execution_output_id(run, "node-a", "out_1")
            .await
            .unwrap();
    }
    wire.take();
    let latest = store
        .list_latest_execution_outputs_by_output_name(run, "node-a", false)
        .await
        .unwrap();
    let before = wire.take();
    let output = store
        .get_latest_execution_output(run, "node-a", "out_1")
        .await
        .unwrap()
        .unwrap();
    let after = wire.take();
    let id = store
        .get_latest_execution_output_id(run, "node-a", "out_1")
        .await
        .unwrap();
    let id_wire = wire.take();
    assert_eq!(id, Some(output.execution_output_id));
    assert!(
        before.0 > after.0 * 20,
        "full exact lookup: {before:?} -> {after:?}"
    );
    assert!(
        after.0 > id_wire.0 * 10,
        "ID-only lookup: {after:?} -> {id_wire:?}"
    );
    println!(
        "OUTPUT_READ_BYTES all={} exact={} id_only={}",
        before.0, after.0, id_wire.0
    );
    for name in ["out_1", "out_7", "out_8", "out_9", "   ", "", "missing"] {
        let expected = latest.iter().find(|row| row.output_name == name).cloned();
        assert_eq!(
            store
                .get_latest_execution_output(run, "node-a", name)
                .await
                .unwrap(),
            expected
        );
        assert_eq!(
            store
                .get_latest_execution_output_id(run, "node-a", name)
                .await
                .unwrap(),
            expected.map(|row| row.execution_output_id)
        );
    }
    let history = store
        .list_execution_outputs(run, Some("node-a"), true)
        .await
        .unwrap();
    let tied = history
        .iter()
        .filter(|row| row.output_name == "out_1")
        .max_by_key(|row| (row.created_at, row.execution_output_id))
        .unwrap();
    assert_eq!(output.execution_output_id, tied.execution_output_id);
    assert_eq!(output.references.len(), 1);
    for (other_run, node) in [(Uuid::new_v4(), "node-a"), (run, "other-node")] {
        assert!(store
            .get_latest_execution_output(other_run, node, "out_1")
            .await
            .unwrap()
            .is_none());
        assert!(store
            .get_latest_execution_output_id(other_run, node, "out_1")
            .await
            .unwrap()
            .is_none());
    }
    store.pool().close().await;
}

fn summary_row(row: AttemptProjectionRow, pending: bool) -> ComputeSummaryAttemptRow {
    ComputeSummaryAttemptRow {
        execution_attempt_id: row.execution_attempt_id,
        run_id: row.run_id,
        node_id: row.node_id,
        compute_pool_id: row.compute_pool_id,
        compute_endpoint_id: row.compute_endpoint_id,
        compute_endpoint_backend_id: row.compute_endpoint_backend_id,
        started_at: row.started_at,
        enqueued_at: row.enqueued_at,
        created_at: row.created_at,
        priority: row.priority.unwrap(),
        node_environment: row.node_environment,
        placement_backends: row.placement_backends,
        pending,
    }
}

async fn full_summary_rows(
    store: &PgCoreControlStore,
    pools: &[Uuid],
) -> (Vec<ComputeSummaryAttemptRow>, Vec<ComputeSummaryAttemptRow>) {
    let (mut active, mut pending) = (Vec::new(), Vec::new());
    for pool in pools {
        active.extend(
            store
                .list_active_attempts(
                    ActiveAttemptCountFilter {
                        compute_pool_id: Some(*pool),
                        compute_endpoint_id: None,
                        connection_generation: None,
                        compute_endpoint_backend_id: None,
                    },
                    &[],
                )
                .await
                .unwrap()
                .into_iter()
                .map(|row| summary_row(row, false)),
        );
        pending.extend(
            store
                .list_pending_placement_attempts(*pool, None, &[], None, &[])
                .await
                .unwrap()
                .into_iter()
                .map(|row| summary_row(row, true)),
        );
    }
    (active, pending)
}

#[tokio::test]
async fn compute_summary_reads_preserve_scope_eligibility_order_and_one_query() {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let mut pools = Vec::new();
    let mut runs = Vec::new();
    for _ in 0..3 {
        let seed = seed(seed_store.pool()).await;
        pools.push(seed.compute_pool_id);
        let plan = xt::workflow(
            (1..=60)
                .map(|n| {
                    let name = format!("node-{n}");
                    (name.clone(), xt::leaf(&name))
                })
                .collect(),
        );
        let run = create_run(&seed_store, &seed, plan).await.run_id;
        start_run(&seed_store, run, "summary-fixture").await;
        runs.push(run);
        let parent = seed_store.list_run_attempts(run).await.unwrap()[0].execution_attempt_id;
        sqlx::query!(
            r#"
            INSERT INTO runtime_calls (id, parent_execution_attempt_id, run_id, call_key,
                request_hash, state, source, exact_code_ref, expected_output_names, cancel_requested_at)
            SELECT md5($1::uuid::text || n)::uuid, $2, $1, 'summary-' || n, repeat('a', 64),
                (ARRAY['pending', 'running', 'succeeded', 'running'])[n], '{}', '{}', '[]',
                CASE WHEN n = 4 THEN now() END FROM generate_series(1, 4) n
            "#,
            run, parent,
        ).execute(seed_store.pool()).await.unwrap();
        sqlx::query!(
            r#"
            UPDATE execution_attempts a SET
                compute_pool_id = $2, compute_endpoint_id = CASE WHEN x.n <= 18 THEN $3::uuid END,
                compute_endpoint_backend_id = CASE WHEN x.n <= 18 THEN $4::uuid END,
                status = CASE WHEN x.n <= 18 THEN (ARRAY['dispatched','running','killing'])[(x.n-1)%3+1]
                    WHEN x.n <= 48 THEN 'pending_placement' ELSE 'succeeded' END,
                runtime_call_id = CASE WHEN x.n BETWEEN 19 AND 48 AND x.n%6 BETWEEN 1 AND 4
                    THEN md5($1::uuid::text || (x.n%6))::uuid END,
                dispatch_id = CASE WHEN x.n <= 18 AND x.n <> 17 THEN 'summary-' || x.n END,
                node_inputs = jsonb_build_object('large', repeat('x', 8192)),
                node_environment = CASE WHEN x.n%5 <> 0 THEN '{"backends":["process","docker"]}'::jsonb END,
                placement_backends = CASE WHEN x.n%7 = 0 THEN NULL WHEN x.n%5 = 0 THEN '[]'::jsonb
                    ELSE '["process","docker"]'::jsonb END,
                priority = x.n%3,
                created_at = '2026-01-01'::timestamptz + (x.n/3)*interval '1 second',
                enqueued_at = CASE WHEN x.n%7 <> 0 THEN '2026-01-01'::timestamptz + (x.n/2)*interval '1 second' END,
                last_observed_at = CASE WHEN x.n%2 = 0 THEN '2026-01-02'::timestamptz END,
                started_at = CASE WHEN x.n <= 18 THEN '2026-01-02'::timestamptz END
            FROM (SELECT id, substring(node_id FROM 6)::int AS n FROM execution_attempts WHERE run_id = $1) x
            WHERE a.id = x.id
            "#,
            run, seed.compute_pool_id, seed.compute_endpoint_id, seed.compute_endpoint_backend_id,
        ).execute(seed_store.pool()).await.unwrap();
    }
    let (wire, store) = WireCounter::connect().await;
    let selected = [pools[1], pools[0]];
    for _ in 0..2 {
        full_summary_rows(&store, &selected).await;
        store
            .list_compute_summary_attempts(&selected)
            .await
            .unwrap();
    }
    wire.take();
    wire.take_selects();
    let expected = full_summary_rows(&store, &selected).await;
    let before = wire.take();
    let before_selects = wire.take_selects();
    let rows = store
        .list_compute_summary_attempts(&selected)
        .await
        .unwrap();
    let after = wire.take();
    let after_selects = wire.take_selects();
    assert_eq!(after_selects, 1);
    assert_eq!(before_selects, 4);
    assert!(after.1 < before.1);
    assert!(
        before.0 > after.0 * 10,
        "narrow summary: {before:?} -> {after:?}"
    );
    println!("COMPUTE_READ_WIRE before={before:?} after={after:?}");
    let actual: (Vec<_>, Vec<_>) = rows.into_iter().partition(|row| !row.pending);
    assert_eq!(actual, expected);
    assert_eq!(actual.0.len(), 34);
    assert_eq!(actual.1.len(), 40);
    assert!(actual
        .0
        .iter()
        .chain(&actual.1)
        .all(|row| row.compute_pool_id != Some(pools[2])));
    wire.take();
    assert!(store
        .list_compute_summary_attempts(&[])
        .await
        .unwrap()
        .is_empty());
    assert_eq!(wire.take_selects(), 0);
    sqlx::query!(
        "UPDATE runs SET status = 'succeeded' WHERE id = $1",
        runs[0]
    )
    .execute(store.pool())
    .await
    .unwrap();
    let rows = store
        .list_compute_summary_attempts(&selected)
        .await
        .unwrap();
    assert_eq!(rows.iter().filter(|row| row.pending).count(), 20);
    assert_eq!(rows.iter().filter(|row| !row.pending).count(), 34);
    assert_eq!(
        rows.into_iter().partition::<Vec<_>, _>(|row| !row.pending),
        full_summary_rows(&store, &selected).await
    );
    sqlx::query!("UPDATE execution_attempts SET placement_backends = '[\"invalid-backend\"]' WHERE run_id = $1 AND node_id = 'node-1'", runs[1])
        .execute(store.pool()).await.unwrap();
    assert!(matches!(
        store.list_compute_summary_attempts(&selected).await,
        Err(StoreError::Conflict(_))
    ));
    store.pool().close().await;
}

#[tokio::test]
async fn gate_history_pages_preserve_actions_deliveries_and_cursors() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, default_plan()).await.run_id;
    let other_run = create_run(&store, &seed, default_plan()).await.run_id;
    let gate = store
        .create_gate(
            &request_id("read-history"),
            GateCreate {
                run_id: run,
                created_by: Some(seed.user_id),
                name: "history fixture".into(),
                description: None,
                predicate: GatePredicate::from_value(
                    json!({"type":"run_status","status":"failed"}),
                )
                .unwrap(),
                actions: vec![GateActionDefinition::Pause {
                    action_params: Default::default(),
                }],
                budget: None,
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .unwrap()
        .gate;
    sqlx::query!(
        r#"
        WITH history AS (
            INSERT INTO events (run_id, run_sequence, event_type, event_name, payload)
            SELECT $1, 10000+n, 'log', 'read-history', jsonb_build_object('message', 'event ' || n)
            FROM generate_series(1, 105) n RETURNING id, run_sequence
        )
        INSERT INTO gate_firings (id, gate_id, trigger_event_id, trigger_run_sequence, budget_before, budget_after)
        SELECT md5($2::uuid::text || run_sequence)::uuid, $2, id, run_sequence, 10106-run_sequence, 10105-run_sequence FROM history
        "#,
        run, gate.gate_id,
    ).execute(store.pool()).await.unwrap();
    sqlx::query!(
        r#"
        INSERT INTO gate_firing_actions (gate_firing_id, action_index, action, status, result)
        SELECT f.id, n, CASE WHEN n=0 THEN 'pause' ELSE 'resume' END, 'succeeded',
            jsonb_build_object('index', n)
        FROM gate_firings f CROSS JOIN generate_series(0, 1) n
        WHERE f.gate_id=$1 AND (f.trigger_run_sequence-10000)%7<>0
        "#,
        gate.gate_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query!(
        r#"
        INSERT INTO gate_run_action_deliveries (gate_firing_id, action_index, run_id, status, result)
        SELECT a.gate_firing_id, a.action_index, target.run_id, 'succeeded', '{"delivered":true}'
        FROM gate_firing_actions a JOIN gate_firings f ON f.id=a.gate_firing_id
        CROSS JOIN unnest($2::uuid[]) AS target(run_id) WHERE f.gate_id=$1
        "#,
        gate.gate_id, &[run, other_run],
    ).execute(store.pool()).await.unwrap();
    let mut cursor = None;
    let mut all = Vec::new();
    loop {
        let page = store
            .list_gate_firings(gate.gate_id, cursor, 17)
            .await
            .unwrap();
        assert!(page.firings.len() <= 17);
        if page.has_more {
            assert_eq!(
                page.next_before_sequence,
                page.firings.last().map(|f| f.trigger_event.run_sequence)
            );
        } else {
            assert_eq!(page.next_before_sequence, None);
        }
        cursor = page.next_before_sequence;
        all.extend(page.firings);
        if !page.has_more {
            break;
        }
    }
    assert_eq!(all.len(), 105);
    let mut targets = vec![run, other_run];
    targets.sort();
    for (index, firing) in all.iter().enumerate() {
        let sequence = 10105 - index as i64;
        assert_eq!(firing.trigger_event.run_sequence, sequence);
        assert_eq!(firing.budget_before, Some(10106 - sequence));
        assert_eq!(firing.budget_after, Some(10105 - sequence));
        assert_eq!(
            firing.actions.len(),
            if (sequence - 10000) % 7 == 0 { 0 } else { 2 }
        );
        for (n, action) in firing.actions.iter().enumerate() {
            assert_eq!(action.action_index, n);
            assert_eq!(action.result, json!({"index":n}));
            assert_eq!(
                action
                    .run_results
                    .iter()
                    .map(|r| r.run_id)
                    .collect::<Vec<_>>(),
                targets
            );
            assert!(action
                .run_results
                .iter()
                .all(|r| r.status == "succeeded" && r.result == json!({"delivered":true})));
        }
    }
    assert_eq!(
        store
            .list_gate_firings(gate.gate_id, None, 0)
            .await
            .unwrap()
            .firings,
        all[..1]
    );
    assert_eq!(
        store
            .list_gate_firings(gate.gate_id, None, 1000)
            .await
            .unwrap()
            .firings,
        all[..100]
    );
    let empty = store
        .list_gate_firings(gate.gate_id, Some(10001), 17)
        .await
        .unwrap();
    assert!(empty.firings.is_empty() && !empty.has_more && empty.next_before_sequence.is_none());
    assert!(matches!(
        store.list_gate_firings(Uuid::new_v4(), None, 17).await,
        Err(StoreError::NotFound { .. })
    ));
}
