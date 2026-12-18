use super::*;
use athena_core_control::LabAction;
use athena_core_control_service::store::{lab_access, GateCreate, GateListFilter};
use serde_json::json;

async fn authorize(store: &PgCoreControlStore, run: Uuid, user: Uuid) -> Result<(), StoreError> {
    lab_access::require_runs_access(
        store.pool(),
        store.authorization(),
        &[run],
        user,
        LabAction::ViewGates,
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn gate_reads_preserve_identity_authority_and_reduce_database_work() {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let seed = seed(seed_store.pool()).await;
    require_explicit_lab_membership(&seed_store, &seed).await;
    let mut plan = xt::workflow(BTreeMap::from([("a".into(), xt::leaf("a"))]));
    plan.launch_snapshot
        .insert("benchmark_payload".into(), json!("x".repeat(65536)));
    let created = create_run(&seed_store, &seed, plan).await;
    let run = created.run_id;
    seed_store
        .create_gate(
            "gate-read-fixture",
            GateCreate {
                run_id: run,
                created_by: Some(seed.user_id),
                name: "Pause".into(),
                description: None,
                predicate: GatePredicate::from_value(
                    json!({"type":"run_status", "status":"failed"}),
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
        .unwrap();
    let (wire, store) = WireCounter::connect().await;
    // Both paths are warmed on the same connection before measuring wire traffic.
    for _ in 0..2 {
        store.get_run_browser_inspection(run).await.unwrap();
        lab_access::require_lab_access(
            store.pool(),
            store.authorization(),
            seed.lab_id,
            seed.user_id,
            LabAction::ViewGates,
        )
        .await
        .unwrap();
        store.list_gates(run, GateListFilter::All).await.unwrap();
        authorize(&store, run, seed.user_id).await.unwrap();
        store.get_run_gate_identity(run).await.unwrap();
    }
    wire.take();
    let start = std::time::Instant::now();
    let old = store.get_run_browser_inspection(run).await.unwrap();
    lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        old.overview.summary.lab_id,
        seed.user_id,
        LabAction::ViewGates,
    )
    .await
    .unwrap();
    let old_gates = store.list_gates(run, GateListFilter::All).await.unwrap();
    let old_elapsed = start.elapsed();
    let old_wire = wire.take();
    let start = std::time::Instant::now();
    authorize(&store, run, seed.user_id).await.unwrap();
    let new_gates = store.list_gates(run, GateListFilter::All).await.unwrap();
    let new_elapsed = start.elapsed();
    let new_wire = wire.take();
    assert_eq!(old_gates, new_gates);
    let identity = store.get_run_gate_identity(run).await.unwrap();
    assert_eq!(identity.lab_id, old.overview.summary.lab_id);
    assert_eq!(
        Some(identity.principal_user_id),
        old.overview.summary.principal_user_id
    );
    assert_eq!(
        identity.launch_session_id,
        old.overview.summary.launch_session_id
    );
    println!("GATE_READ_BENCHMARK old: bytes={} round_trips={} elapsed_ms={:.2}; new: bytes={} round_trips={} elapsed_ms={:.2}", old_wire.0, old_wire.1, old_elapsed.as_secs_f64()*1000., new_wire.0, new_wire.1, new_elapsed.as_secs_f64()*1000.);
    assert!(new_wire.0 * 10 < old_wire.0);
    assert!(new_wire.1 <= old_wire.1);
    assert!(matches!(
        authorize(&store, run, Uuid::new_v4()).await,
        Err(StoreError::Forbidden(_))
    ));
    assert!(matches!(
        authorize(&store, Uuid::new_v4(), seed.user_id).await,
        Err(StoreError::NotFound { .. })
    ));
    // A terminal run whose principal was deleted remains readable, but cannot
    // supply a live principal for a wake-capable mutation.
    sqlx::query!(
        "UPDATE runs SET status = 'succeeded', principal_user_id = NULL WHERE id = $1",
        run
    )
    .execute(store.pool())
    .await
    .unwrap();
    authorize(&store, run, seed.user_id).await.unwrap();
    assert_eq!(
        store.list_gates(run, GateListFilter::All).await.unwrap(),
        old_gates
    );
    assert!(matches!(
        store.get_run_gate_identity(run).await,
        Err(StoreError::Conflict(_))
    ));
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        authorize(&store, run, seed.user_id).await,
        Err(StoreError::Forbidden(_))
    ));
    store.pool().close().await;
}

#[tokio::test]
async fn attempt_summary_pages_reduce_database_transfer_and_keep_empty_total() {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let seed = seed(seed_store.pool()).await;
    let mut leaf = xt::leaf("a");
    if let ExecutableNodeKind::Leaf(node) = &mut leaf.kind {
        node.config.insert("large".into(), json!("x".repeat(65536)));
    }
    let created = create_run(
        &seed_store,
        &seed,
        xt::workflow(BTreeMap::from([("a".into(), leaf)])),
    )
    .await;
    let run = created.run_id;
    let filter = |offset| athena_core_control_service::store::RunAttemptSummaryFilter {
        run_id: run,
        latest_per_node: true,
        node_id: None,
        parent_attempt_id: None,
        status: None,
        offset,
        limit: 25,
    };
    let (wire, store) = WireCounter::connect().await;
    store.get_run_browser_inspection(run).await.unwrap();
    store.list_run_attempt_summaries(filter(0)).await.unwrap();
    wire.take();
    let start = std::time::Instant::now();
    let old = store.get_run_browser_inspection(run).await.unwrap();
    let old_elapsed = start.elapsed();
    let old_wire = wire.take();
    let start = std::time::Instant::now();
    let new = store.list_run_attempt_summaries(filter(0)).await.unwrap();
    let new_elapsed = start.elapsed();
    let new_wire = wire.take();
    assert_eq!(new.total, old.attempts.len());
    assert_eq!(new.rows[0].attempt_id, old.attempts[0].execution_attempt_id);
    assert_eq!(new.rows[0].status, old.attempts[0].status);
    let empty = store.list_run_attempt_summaries(filter(10)).await.unwrap();
    assert_eq!(empty.total, 1);
    assert!(empty.rows.is_empty());
    println!("ATTEMPT_SUMMARY_BENCHMARK old: bytes={} round_trips={} elapsed_ms={:.2}; new: bytes={} round_trips={} elapsed_ms={:.2}", old_wire.0, old_wire.1, old_elapsed.as_secs_f64()*1000., new_wire.0, new_wire.1, new_elapsed.as_secs_f64()*1000.);
    assert!(new_wire.0 * 10 < old_wire.0);
    assert!(new_wire.1 <= old_wire.1);
    store.pool().close().await;
}

#[tokio::test]
async fn plan_and_profile_reads_preserve_payloads_and_planless_history() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut plan = xt::workflow(BTreeMap::from([("a".into(), xt::leaf("a"))]));
    plan.launch_snapshot.insert(
        "run_profile".into(),
        json!({"defaults":{"priority":3},"metadata":{"name":"配置"}}),
    );
    let run = create_run(&store, &seed, plan).await.run_id;
    let old = store.get_run_browser_inspection(run).await.unwrap();
    let new = store.get_run_inspection_plan(run).await.unwrap();
    assert_eq!(new.execution_plan_id, old.plan.execution_plan_id);
    assert_eq!(new.compiled_plan, old.plan.compiled_plan);
    assert_eq!(
        store.get_run_inspection_profile(run).await.unwrap(),
        old.plan
            .compiled_plan
            .as_ref()
            .unwrap()
            .launch_snapshot
            .get("run_profile")
            .cloned()
    );
    // Preparation failures legitimately have no compiled plan; terminal history
    // also remains readable after its human principal has been deleted.
    let source = serde_json::to_value(old.overview.summary.launch_source).unwrap();
    let history = Uuid::new_v4();
    sqlx::query!("INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, $5, 999, 'workflow', 'preparing')", history, seed.lab_id, old.experiment_id, seed.user_id, source).execute(store.pool()).await.unwrap();
    assert!(store
        .get_run_inspection_plan(history)
        .await
        .unwrap()
        .compiled_plan
        .is_none());
    assert!(store
        .get_run_inspection_profile(history)
        .await
        .unwrap()
        .is_none());
    sqlx::query!(
        "UPDATE runs SET status = 'failed', principal_user_id = NULL, failure = $2 WHERE id = $1",
        history,
        serde_json::to_value(run_failure("fixture")).unwrap()
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(store
        .get_run_inspection_plan(history)
        .await
        .unwrap()
        .compiled_plan
        .is_none());
    assert!(store
        .get_run_inspection_profile(history)
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        store.get_run_inspection_plan(Uuid::new_v4()).await,
        Err(StoreError::NotFound { .. })
    ));
    assert!(matches!(
        store.get_run_inspection_profile(Uuid::new_v4()).await,
        Err(StoreError::NotFound { .. })
    ));
}

#[tokio::test]
async fn inspection_page_keeps_one_snapshot_across_concurrent_attempt_updates() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(
        &store,
        &seed,
        xt::workflow(BTreeMap::from([("a".into(), xt::leaf("a"))])),
    )
    .await
    .run_id;
    let filter = athena_core_control_service::store::RunAttemptSummaryFilter {
        run_id: run,
        latest_per_node: true,
        node_id: None,
        parent_attempt_id: None,
        status: None,
        offset: 0,
        limit: 25,
    };
    let before = store
        .list_run_attempt_summaries(filter.clone())
        .await
        .unwrap();
    let mut writer = store.pool().begin().await.unwrap();
    sqlx::query!("LOCK TABLE execution_attempts IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await
        .unwrap();
    let reader_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&env::var("ATHENA_TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let reader_pid = sqlx::query_scalar!("SELECT pg_backend_pid()")
        .fetch_one(&reader_pool)
        .await
        .unwrap()
        .unwrap();
    let reader_store = PgCoreControlStore::new(reader_pool.clone());
    let reader_filter = filter.clone();
    let reader = tokio::spawn(async move {
        reader_store
            .list_run_attempt_summaries(reader_filter)
            .await
            .unwrap()
    });
    // Wait for the SELECT to reach the table lock. Its preceding run identity
    // read has already established the repeatable-read snapshot.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting = sqlx::query_scalar!(r#"SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock' AND query LIKE '%WITH candidates AS (%') AS "waiting!""#, reader_pid)
                .fetch_one(store.pool()).await.unwrap();
            if waiting { break; }
            tokio::task::yield_now().await;
        }
    }).await.expect("reader reached the blocked attempt query");
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'running' WHERE run_id = $1",
        run
    )
    .execute(&mut *writer)
    .await
    .unwrap();
    writer.commit().await.unwrap();
    let during = tokio::time::timeout(Duration::from_secs(10), reader)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(during.total, before.total);
    assert_eq!(during.rows, before.rows);
    let after = store.list_run_attempt_summaries(filter).await.unwrap();
    assert_eq!(after.rows[0].status, AttemptStatus::Running);
    reader_pool.close().await;
}

#[tokio::test]
async fn single_attempt_reads_do_not_transfer_other_attempt_payloads() {
    let Some(seed_store) = connect_store().await else {
        return;
    };
    let seed = seed(seed_store.pool()).await;
    let mut nodes = BTreeMap::new();
    for i in 0..30 {
        let id = format!("node-{i:02}");
        let mut node = xt::leaf(&id);
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.config.insert("large".into(), json!("x".repeat(65536)));
        }
        nodes.insert(id, node);
    }
    let run = create_run(&seed_store, &seed, xt::workflow(nodes))
        .await
        .run_id;
    let (wire, store) = WireCounter::connect().await;
    let old = store.get_run_browser_inspection(run).await.unwrap();
    let id = old.attempts[0].execution_attempt_id;
    store.get_run_attempt_inspection(run, id).await.unwrap();
    store.get_attempt(id).await.unwrap();
    store.get_run_diagnostics(run).await.unwrap();
    wire.take();
    let start = std::time::Instant::now();
    let old = store.get_run_browser_inspection(run).await.unwrap();
    let old_elapsed = start.elapsed();
    let old_wire = wire.take();
    let start = std::time::Instant::now();
    let new = store.get_run_attempt_inspection(run, id).await.unwrap();
    let new_elapsed = start.elapsed();
    let new_wire = wire.take();
    assert_eq!(new.attempt, old.attempts[0]);
    assert_eq!(store.get_attempt(id).await.unwrap(), old.attempts[0]);
    assert_eq!(new.child_count, 0);
    assert!(matches!(
        store.get_run_attempt_inspection(Uuid::new_v4(), id).await,
        Err(StoreError::NotFound { .. })
    ));
    println!("SINGLE_ATTEMPT_BENCHMARK old: bytes={} round_trips={} elapsed_ms={:.2}; new: bytes={} round_trips={} elapsed_ms={:.2}", old_wire.0, old_wire.1, old_elapsed.as_secs_f64()*1000., new_wire.0, new_wire.1, new_elapsed.as_secs_f64()*1000.);
    assert!(new_wire.0 * 10 < old_wire.0);
    assert!(new_wire.1 <= old_wire.1);
    wire.take();
    let start = std::time::Instant::now();
    let debug = store.get_run_diagnostics(run).await.unwrap();
    let debug_elapsed = start.elapsed();
    let debug_wire = wire.take();
    assert_eq!(
        debug,
        athena_core_control_service::store::RunDiagnosticsRow::try_from(old).unwrap()
    );
    println!("RUN_DEBUG_BENCHMARK old: bytes={} round_trips={} elapsed_ms={:.2}; new: bytes={} round_trips={} elapsed_ms={:.2}", old_wire.0, old_wire.1, old_elapsed.as_secs_f64()*1000., debug_wire.0, debug_wire.1, debug_elapsed.as_secs_f64()*1000.);
    assert!(debug_wire.0 * 10 < old_wire.0);
    assert!(debug_wire.1 <= old_wire.1);
    // The complete browser document is retained only as an equivalence and
    // wire-volume baseline; each scoped read selects its own required fields.
    for view in [
        "overview",
        "attempts",
        "artifacts",
        "detail",
        "plan",
        "profile",
        "io",
    ] {
        for measured in [false, true] {
            wire.take();
            let start = std::time::Instant::now();
            match view {
                "overview" => {
                    store.get_run_overview(run).await.unwrap();
                }
                "attempts" => {
                    store.get_run_attempts(run).await.unwrap();
                }
                "artifacts" => {
                    store.get_run_node_artifacts(run, "node-00").await.unwrap();
                }
                "detail" => {
                    store.get_run_browser_detail(run).await.unwrap();
                }
                "plan" => {
                    store.get_run_inspection_plan(run).await.unwrap();
                }
                "profile" => {
                    store.get_run_inspection_profile(run).await.unwrap();
                }
                "io" => {
                    store.get_run_attempt_io(run, id).await.unwrap();
                }
                _ => unreachable!(),
            }
            let elapsed = start.elapsed();
            let measured_wire = wire.take();
            if measured {
                println!("SCOPED_READ_BENCHMARK view={view} full_bytes={} full_round_trips={} full_ms={:.2}; scoped_bytes={} scoped_round_trips={} scoped_ms={:.2}", old_wire.0, old_wire.1, old_elapsed.as_secs_f64()*1000., measured_wire.0, measured_wire.1, elapsed.as_secs_f64()*1000.);
                assert!(
                    measured_wire.0 < old_wire.0,
                    "{view} must transfer less than a full document"
                );
            }
        }
    }
    // Broad inspection baseline: full projection, plan's attempt read, then a
    // separate work-candidate read. The new prelude shares only the latter two.
    store.get_run_browser_inspection(run).await.unwrap();
    store.list_run_attempts(run).await.unwrap();
    store.get_run_execution_read(run).await.unwrap();
    store.list_run_tick_attempts(run, None, 64).await.unwrap();
    wire.take();
    let start = std::time::Instant::now();
    let full_engine = store.get_run_browser_inspection(run).await.unwrap();
    store.list_run_attempts(run).await.unwrap();
    let mut old_work_attempts = store.list_run_attempts(run).await.unwrap();
    let old_engine_elapsed = start.elapsed();
    let old_engine_wire = wire.take();
    let start = std::time::Instant::now();
    let tick_read = store.get_run_execution_read(run).await.unwrap();
    let tick_attempts = store.list_run_tick_attempts(run, None, 64).await.unwrap();
    let new_engine_elapsed = start.elapsed();
    let new_engine_wire = wire.take();
    assert_eq!(tick_read.lab_id, full_engine.overview.summary.lab_id);
    assert_eq!(
        Some(tick_read.principal_user_id),
        full_engine.overview.summary.principal_user_id
    );
    assert_eq!(tick_read.status, full_engine.overview.summary.status);
    assert_eq!(
        Some(tick_read.compiled_plan),
        full_engine.plan.compiled_plan
    );
    old_work_attempts.sort_by_key(|attempt| attempt.execution_attempt_id);
    assert_eq!(tick_attempts.attempts, old_work_attempts);
    assert!(tick_attempts.next_cursor.is_none());
    println!("ENGINE_READ_BENCHMARK old: bytes={} round_trips={} elapsed_ms={:.2}; new: bytes={} round_trips={} elapsed_ms={:.2}", old_engine_wire.0, old_engine_wire.1, old_engine_elapsed.as_secs_f64()*1000., new_engine_wire.0, new_engine_wire.1, new_engine_elapsed.as_secs_f64()*1000.);
    assert!(new_engine_wire.0 < old_engine_wire.0);
    assert!(new_engine_wire.1 < old_engine_wire.1);
    // Steady-state ticks reuse only the immutable plan; authority/state is fresh.
    store.find_run_execution_state(run).await.unwrap().unwrap();
    wire.take();
    let fresh = store.find_run_execution_state(run).await.unwrap().unwrap();
    let state_wire = wire.take();
    assert_eq!(fresh.status, tick_read.status);
    assert_eq!(fresh.principal_user_id, tick_read.principal_user_id);
    println!(
        "ENGINE_STATE_BENCHMARK bytes={} round_trips={}",
        state_wire.0, state_wire.1
    );
    assert!(state_wire.0 < new_engine_wire.0);
    store.pool().close().await;
}

#[tokio::test]
async fn scoped_browser_reads_preserve_published_and_deleted_outputs() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run, output_id) = publish_artifact_ref_output(
        &store,
        &seed,
        "artifact",
        &"cd".repeat(32),
        "read-cutover-artifact",
    )
    .await;
    for deleted in [false, true] {
        if deleted {
            store
                .tombstone_execution_outputs(
                    &request_id("read-cutover-delete"),
                    vec![output_id],
                    "test deletion".into(),
                )
                .await
                .unwrap();
        }
        let old = store.get_run_browser_inspection(run).await.unwrap();
        let outputs = store.list_execution_outputs(run, None, true).await.unwrap();
        let attempt = old.latest_attempts[0].clone();
        let attempts = store.get_run_attempts(run).await.unwrap();
        assert_eq!(
            attempts.attempts,
            old.latest_attempts
                .iter()
                .map(athena_core_control_service::store::AttemptStepRow::try_from)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        );
        assert_eq!(
            attempts.outputs,
            old.outputs
                .iter()
                .filter(|output| output.deleted_at.is_some())
                .cloned()
                .collect::<Vec<_>>()
        );
        let selected = store
            .get_run_attempt_inspection(run, attempt.execution_attempt_id)
            .await
            .unwrap();
        assert_eq!(selected.attempt, attempt);
        assert_eq!(selected.outputs, attempts.outputs);
        let artifacts = store
            .get_run_node_artifacts(run, &attempt.node_id)
            .await
            .unwrap();
        if deleted {
            assert!(artifacts.is_empty());
        } else {
            assert_eq!(artifacts.len(), 1);
            assert_eq!(artifacts[0].output_name, "artifact");
            assert_eq!(
                Some(artifacts[0].artifact_id),
                outputs[0].references[0].artifact_id
            );
        }
        assert!(store
            .get_run_node_artifacts(run, "missing-node")
            .await
            .unwrap()
            .is_empty());
        let io = store
            .get_run_attempt_io(run, attempt.execution_attempt_id)
            .await
            .unwrap();
        assert_eq!(io.attempt, attempt);
        assert_eq!(io.outputs, outputs);
        let plan = old.plan.compiled_plan.as_ref().unwrap();
        let states = plan
            .execution
            .values()
            .map(
                |node| athena_core_control::MaterializedRequiredOutputAttemptState {
                    materialized_node: Some(node.clone()),
                    expansion_state: None,
                },
            )
            .collect::<Vec<_>>();
        assert_eq!(
            io.required_output_names,
            athena_core_control::materialized_required_output_names(
                &attempt.node_id,
                &plan.workflow_spec.ir.outputs,
                &states
            )
        );
        let detail = store.get_run_browser_detail(run).await.unwrap();
        assert_eq!(detail.overview.summary, old.clone().into());
        assert_eq!(detail.overview.placement, old.overview.placement);
        assert_eq!(detail.plan.compiled_plan, old.plan.compiled_plan);
        assert_eq!(detail.attempts, attempts);
        let inspection = store.get_run_browser_inspection(run).await.unwrap();
        assert_eq!(inspection.attempts, old.attempts);
        assert_eq!(inspection.outputs, attempts.outputs);
    }
}

#[tokio::test]
async fn mutation_reads_do_not_depend_on_execution_payloads() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(&store, &seed, default_plan()).await;
    let run = created.run_id;
    let inspection = store.get_run_browser_inspection(run).await.unwrap();
    let expected_base =
        athena_core_control_service::store::RunDetailBaseRead::from(inspection.clone());
    let base = store.get_run_detail_base(run).await.unwrap();
    assert_eq!(base, expected_base);
    let control = store.get_run_control_state(run).await.unwrap();
    let receipt = store.get_run_receipt(run).await.unwrap();
    assert_eq!(receipt.run_id, run);
    assert_eq!(receipt.run_number, inspection.overview.summary.run_number);
    assert_eq!(receipt.status, inspection.overview.summary.status);
    assert_eq!(
        receipt.launch_source,
        inspection.overview.summary.launch_source
    );

    // Unrelated execution payloads must not invalidate a completed command's reply.
    sqlx::query!("UPDATE execution_attempts SET materialized_node = '\"invalid execution payload\"'::jsonb WHERE run_id = $1", run)
        .execute(store.pool()).await.unwrap();
    assert!(store.get_run_browser_inspection(run).await.is_err());
    assert_eq!(store.get_run_receipt(run).await.unwrap(), receipt);
    assert_eq!(store.get_run_control_state(run).await.unwrap(), control);
    assert_eq!(store.get_run_detail_base(run).await.unwrap(), base);
    assert_eq!(store.get_run_overview(run).await.unwrap(), base.overview);

    // Receipt identity has no dependency on the execution plan at all.
    sqlx::query!(
        "UPDATE compiled_execution_plans SET payload = 'null'::jsonb WHERE run_id = $1",
        run
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert_eq!(store.get_run_receipt(run).await.unwrap(), receipt);
    assert_eq!(store.get_run_control_state(run).await.unwrap(), control);
    // Placement decoding and name enrichment are not control-acknowledgment dependencies.
    sqlx::query!(
        "UPDATE execution_attempts SET execution_backend = 'invalid backend' WHERE run_id = $1",
        run
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(store.get_run_overview(run).await.is_err());
    assert_eq!(store.get_run_control_state(run).await.unwrap(), control);
}

#[tokio::test]
async fn diagnostic_and_step_reads_validate_required_facts_at_the_store_boundary() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(&store, &seed, default_plan()).await;
    let run = created.run_id;
    let diagnostics = store.get_run_diagnostics(run).await.unwrap();
    assert!(!diagnostics.attempts.is_empty());
    let attempt = &diagnostics.attempts[0];
    assert_eq!(attempt.system_retry_count, 0);
    assert!(attempt.placement_failures.is_empty());
    sqlx::query!(
        "UPDATE execution_attempts SET created_at = NULL WHERE id = $1",
        attempt.execution_attempt_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(
        matches!(store.get_run_diagnostics(run).await, Err(StoreError::Conflict(message)) if message.contains("created_at"))
    );
    assert!(
        matches!(store.get_run_attempts(run).await, Err(StoreError::Conflict(message)) if message.contains("created_at"))
    );
    assert!(
        matches!(store.get_run_browser_detail(run).await, Err(StoreError::Conflict(message)) if message.contains("created_at"))
    );
    let full = store.get_run_browser_inspection(run).await.unwrap();
    assert!(matches!(
        athena_core_control_service::store::RunAttemptsProjectionRow::try_from(full),
        Err(StoreError::Conflict(message)) if message.contains("created_at")
    ));
}

#[tokio::test]
async fn step_reads_project_recovery_and_reject_invalid_history() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, default_plan()).await.run_id;
    let history = json!([{"retry": 1, "category": "system", "at":"2026-10-13T16:28:00Z", "reason":"resource lost"}]);
    sqlx::query!("UPDATE execution_attempts SET system_retry_count = 1, placement_failures = $2 WHERE run_id = $1", run, history)
        .execute(store.pool()).await.unwrap();
    let attempts = store.get_run_attempts(run).await.unwrap();
    for attempt in &attempts.attempts {
        assert_eq!(attempt.recovery.system_retry_count, 1);
        assert_eq!(attempt.recovery.retry_count, 1);
        assert_eq!(attempt.recovery.block_retry_count, 0);
        assert!(attempt.recovery.history_complete);
        assert_eq!(attempt.recovery.retries[0].reason, "resource lost");
    }
    let full = store.get_run_browser_inspection(run).await.unwrap();
    let converted: athena_core_control_service::store::RunAttemptsProjectionRow =
        full.try_into().unwrap();
    assert_eq!(attempts, converted);
    sqlx::query!(
        "UPDATE execution_attempts SET placement_failures = '[true]'::jsonb WHERE run_id = $1",
        run
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store.get_run_attempts(run).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.get_run_browser_detail(run).await,
        Err(StoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn provenance_and_launch_replay_do_not_hydrate_execution_state() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let command = prepared_run(&seed, default_plan());
    let request = request_id("narrow-launch-receipt");
    let created = store
        .create_prepared_run(&request, command.clone())
        .await
        .unwrap();
    let expected = store.get_run_provenance(created.run_id).await.unwrap();
    // Historical reuse does not require the original principal or valid attempt payloads.
    sqlx::query!(
        "UPDATE runs SET status = 'succeeded', principal_user_id = NULL, completed_at = now() WHERE id = $1",
        created.run_id,
    ).execute(store.pool()).await.unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET materialized_node = '{}'::jsonb WHERE run_id = $1",
        created.run_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert_eq!(
        store.get_run_provenance(created.run_id).await.unwrap(),
        expected
    );
    assert!(store.get_run_execution_read(created.run_id).await.is_err());
    let replay = store
        .create_prepared_run(&request, command.clone())
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.run_id, created.run_id);
    assert_eq!(replay.execution_plan_id, created.execution_plan_id);
    assert_eq!(replay.run_number, created.run_number);
    assert!(replay.notification.is_none());
    // Provenance still validates its own immutable plan; receipts do not parse it.
    sqlx::query!(
        "UPDATE compiled_execution_plans SET payload = '{}'::jsonb WHERE id = $1",
        created.execution_plan_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(store.get_run_provenance(created.run_id).await.is_err());
    assert!(
        store
            .create_prepared_run(&request, command)
            .await
            .unwrap()
            .idempotent_replay
    );
}
