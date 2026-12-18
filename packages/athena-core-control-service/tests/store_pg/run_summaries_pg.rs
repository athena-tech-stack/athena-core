use super::*;
use athena_core_control_service::store::{RunListFilter, RunSummaryProjectionRow};
use serde_json::json;

fn filter(seed: &Seed) -> RunListFilter {
    RunListFilter {
        lab_id: seed.lab_id,
        experiment_id: None,
        launch_session_id: None,
        principal_user_id: None,
        statuses: vec![],
        limit: 30,
        offset: 0,
    }
}

async fn assert_control_state(store: &PgCoreControlStore, expected: &RunSummaryProjectionRow) {
    let control = store.get_run_control_state(expected.run_id).await.unwrap();
    assert_eq!(control.run_id, expected.run_id);
    assert_eq!(control.status, expected.status);
    assert_eq!(control.has_held_nodes, expected.has_held_nodes);
    assert_eq!(control.has_pause_gate, expected.has_pause_gate);
    assert_eq!(control.started_at, expected.started_at);
    assert_eq!(control.completed_at, expected.completed_at);
    assert_eq!(control.failure, expected.failure);
    let mut statuses = control.latest_attempt_statuses;
    statuses.sort_by_key(|s| athena_core_control::attempt_status_wire(*s));
    statuses.dedup();
    assert_eq!(statuses, expected.latest_attempt_statuses);
}

fn normalize(mut row: RunSummaryProjectionRow) -> RunSummaryProjectionRow {
    row.latest_attempt_statuses
        .sort_by_key(|s| athena_core_control::attempt_status_wire(*s));
    row.latest_attempt_statuses.dedup();
    row
}

#[tokio::test]
async fn run_summaries_match_detail_facts_across_lifecycle_states() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(
        &store,
        &seed,
        xt::workflow(BTreeMap::from([
            ("a".into(), xt::leaf("a")),
            ("b".into(), xt::leaf("b")),
        ])),
    )
    .await;
    let id = created.run_id;
    // Full detail remains the equivalence oracle; lifecycle policy stays in core.
    for (status, attempts, held) in [
        ("created", "pending", json!({})),
        ("running", "pending_placement", json!({})),
        ("running", "context_pending", json!([])),
        ("running", "running", json!({})),
        ("running", "context_pending", json!({"a": true})),
        ("paused", "pending", json!({})),
        ("killing", "pending", json!({})),
        ("succeeded", "succeeded", json!({"a": true})),
        ("failed", "pending", json!({})),
        ("killed", "pending", json!({})),
    ] {
        let failure = matches!(status, "failed" | "killed")
            .then(|| serde_json::to_value(run_failure("fixture")).unwrap());
        sqlx::query!("UPDATE runs SET status = $2, held_nodes = $3, pause_gate = '{}'::jsonb, failure = $4 WHERE id = $1", id, status, held, failure)
            .execute(store.pool()).await.unwrap();
        sqlx::query!(
            "UPDATE execution_attempts SET status = $2 WHERE run_id = $1",
            id,
            attempts
        )
        .execute(store.pool())
        .await
        .unwrap();
        let detail = store.get_run_browser_inspection(id).await.unwrap();
        let expected = normalize(detail.into());
        assert_control_state(&store, &expected).await;
        let actual = store.list_run_summaries(filter(&seed)).await.unwrap();
        let overview = store.get_run_overview(id).await.unwrap();
        assert_eq!(normalize(overview.summary), expected);
        assert_eq!(actual.total, 1);
        assert_eq!(
            normalize(actual.runs[0].clone()),
            expected,
            "{status}/{attempts}"
        );
        let lifecycle = |r: &RunSummaryProjectionRow| {
            athena_core_control::project_run_status(
                r.status,
                r.has_held_nodes,
                r.has_pause_gate,
                &r.latest_attempt_statuses,
            )
        };
        assert_eq!(lifecycle(&actual.runs[0]), lifecycle(&expected));
    }
    // Retry selection is by attempt_number, and active runtime descendants participate.
    sqlx::query!("UPDATE runs SET status = 'running', failure = NULL, held_nodes = '{}'::jsonb WHERE id = $1", id).execute(store.pool()).await.unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'context_pending' WHERE run_id = $1",
        id
    )
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'running' WHERE run_id = $1 AND node_id = 'a'",
        id
    )
    .execute(store.pool())
    .await
    .unwrap();
    for (node_id, attempt_number, status) in
        [("a", 2, "pending_placement"), ("a/child", 1, "running")]
    {
        sqlx::query!(
            "INSERT INTO execution_attempts (id, execution_plan_id, run_id, node_id, attempt_number, status, resolution, materialized_node, execution_backend, queue_timeout_s, priority, system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures) SELECT $2, execution_plan_id, run_id, $3, $4, $5, resolution, materialized_node, execution_backend, queue_timeout_s, priority, system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures FROM execution_attempts WHERE run_id = $1 AND node_id = 'a' AND attempt_number = 1",
            id, Uuid::new_v4(), node_id, attempt_number, status
        ).execute(store.pool()).await.unwrap();
        let expected = normalize(store.get_run_browser_inspection(id).await.unwrap().into());
        assert_control_state(&store, &expected).await;
        let actual = store
            .list_run_summaries(filter(&seed))
            .await
            .unwrap()
            .runs
            .remove(0);
        assert_eq!(normalize(actual.clone()), expected);
        let lifecycle = athena_core_control::project_run_status(
            actual.status,
            actual.has_held_nodes,
            actual.has_pause_gate,
            &actual.latest_attempt_statuses,
        );
        assert_eq!(
            athena_core_control::display_status_wire(lifecycle.lifecycle.display_status),
            if node_id == "a" { "waiting" } else { "running" }
        );
        assert_eq!(
            actual.node_count,
            Some(2),
            "descendants must not inflate authored node count"
        );
    }
    // Restore the terminal row for the combined-filter assertion below.
    let failure = serde_json::to_value(run_failure("fixture")).unwrap();
    sqlx::query!(
        "UPDATE runs SET status = 'killed', failure = $2 WHERE id = $1",
        id,
        failure
    )
    .execute(store.pool())
    .await
    .unwrap();
    // Failed preparation has no plan, and deleted principals are valid terminal history.
    let preparing = store
        .create_preparing_run(&request_id("summary-preparing"), preparing_run(&seed))
        .await
        .unwrap();
    let summary = store.list_run_summaries(filter(&seed)).await.unwrap();
    let preparing_row = summary
        .runs
        .iter()
        .find(|r| r.run_id == preparing.run_id)
        .unwrap();
    assert_eq!(preparing_row.node_count, None);
    assert_eq!(preparing_row.status, RunStatus::Preparing);
    let failure = serde_json::to_value(run_failure("preparation failed")).unwrap();
    sqlx::query!(
        "UPDATE runs SET status = 'failed', failure = $2, principal_user_id = NULL WHERE id = $1",
        preparing.run_id,
        failure
    )
    .execute(store.pool())
    .await
    .unwrap();
    let rows = store.list_run_summaries(filter(&seed)).await.unwrap();
    let historical = rows
        .runs
        .iter()
        .find(|r| r.run_id == preparing.run_id)
        .unwrap();
    assert_eq!(historical.principal_user_id, None);
    assert_eq!(historical.principal_display_name, None);
    assert_eq!(
        normalize(historical.clone()),
        normalize(
            store
                .get_run_browser_inspection(preparing.run_id)
                .await
                .unwrap()
                .into()
        )
    );
    // Empty pages retain the filtered total.
    let page = store
        .list_run_summaries(RunListFilter {
            offset: 100,
            ..filter(&seed)
        })
        .await
        .unwrap();
    assert!(page.runs.is_empty());
    assert_eq!(page.total, 2);
    let page = store
        .list_run_summaries(RunListFilter {
            principal_user_id: Some(seed.user_id),
            launch_session_id: Some(seed.session_id),
            statuses: vec![RunStatus::Killed],
            ..filter(&seed)
        })
        .await
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.runs[0].run_id, id);
}

// Retained only as a benchmark oracle for the removed listing algorithm.
async fn legacy_list(store: &PgCoreControlStore, lab: Uuid) -> Vec<RunSummaryProjectionRow> {
    let _ = sqlx::query_scalar!("SELECT count(*) FROM runs WHERE lab_id = $1", lab)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let ids = sqlx::query_scalar!(
        "SELECT id FROM runs WHERE lab_id = $1 ORDER BY created_at DESC, id DESC LIMIT 30",
        lab
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let mut rows = vec![];
    for id in ids {
        rows.push(store.get_run_browser_inspection(id).await.unwrap().into());
    }
    rows
}

#[tokio::test]
async fn run_summaries_reduce_wire_bytes_round_trips_and_latency() {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let seed = seed(seed_store.pool()).await;
    for _ in 0..30 {
        let mut plan = xt::workflow(BTreeMap::from([("a".into(), xt::leaf("a"))]));
        plan.launch_snapshot
            .insert("benchmark_payload".into(), json!("x".repeat(65536)));
        create_run(&seed_store, &seed, plan).await;
    }
    // Force ties to exercise the stable UUID ordering across page boundaries.
    sqlx::query!(
        "UPDATE runs SET created_at = '2026-01-01T00:00:00Z' WHERE lab_id = $1",
        seed.lab_id
    )
    .execute(seed_store.pool())
    .await
    .unwrap();
    let (wire, store) = WireCounter::connect().await;
    // Warm the prepared statements and connection identically for both paths.
    legacy_list(&store, seed.lab_id).await;
    store.list_run_summaries(filter(&seed)).await.unwrap();
    wire.take();
    let start = std::time::Instant::now();
    let old = legacy_list(&store, seed.lab_id).await;
    let old_elapsed = start.elapsed();
    let expected_ids = old.iter().map(|r| r.run_id).collect::<Vec<_>>();
    let old_wire = wire.take();
    let start = std::time::Instant::now();
    let new = store.list_run_summaries(filter(&seed)).await.unwrap();
    let new_elapsed = start.elapsed();
    let new_wire = wire.take();
    assert_eq!(new.total, 30);
    assert_eq!(
        new.runs.into_iter().map(normalize).collect::<Vec<_>>(),
        old.into_iter().map(normalize).collect::<Vec<_>>()
    );
    println!("RUN_SUMMARY_BENCHMARK old: bytes={} round_trips={} elapsed_ms={:.2}; new: bytes={} round_trips={} elapsed_ms={:.2}", old_wire.0, old_wire.1, old_elapsed.as_secs_f64()*1000., new_wire.0, new_wire.1, new_elapsed.as_secs_f64()*1000.);
    assert!(
        new_wire.0 * 10 < old_wire.0,
        "must avoid transferring full plan/attempt data"
    );
    assert!(
        new_wire.1 <= 7,
        "database round trips must be constant per page"
    );
    assert!(new_wire.1 * 10 < old_wire.1);
    wire.take();
    store
        .list_run_summaries(RunListFilter {
            limit: 1,
            ..filter(&seed)
        })
        .await
        .unwrap();
    let one_row_wire = wire.take();
    assert_eq!(
        one_row_wire.1, new_wire.1,
        "round trips must not grow with page size"
    );
    // Timing is reported, not a flaky CI assertion; exact output and wire reductions are asserted.
    let mut paged_ids = vec![];
    for offset in [0, 7, 14, 21, 28] {
        let page = store
            .list_run_summaries(RunListFilter {
                limit: 7,
                offset,
                ..filter(&seed)
            })
            .await
            .unwrap();
        assert_eq!(page.total, 30);
        paged_ids.extend(page.runs.into_iter().map(|r| r.run_id));
    }
    assert_eq!(paged_ids, expected_ids);
    let empty_lab = Uuid::new_v4();
    for _ in 0..7 {
        let empty = store
            .list_run_summaries(RunListFilter {
                lab_id: empty_lab,
                ..filter(&seed)
            })
            .await
            .unwrap();
        assert_eq!(empty.total, 0);
        assert!(empty.runs.is_empty());
        let populated = store
            .list_run_summaries(RunListFilter {
                limit: 1,
                ..filter(&seed)
            })
            .await
            .unwrap();
        assert_eq!(populated.total, 30);
        assert_eq!(populated.runs[0].run_id, expected_ids[0]);
    }
    store.pool().close().await;
}
