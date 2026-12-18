use super::*;

use athena_core_control::{
    GateActionKind, HoldGateActionParams, RunStatusPredicate, WakeAgentMode,
};
use athena_core_control_service::store::{
    GateCreate, GateListFilter, GateMutationAudit, GateProjectionRow, GateWakeTargetMode,
    PreparedRunWakeTarget, SessionControllerProvenance,
};

fn run_status_predicate(status: RunStatusPredicate) -> GatePredicate {
    GatePredicate::from_value(serde_json::json!({
        "type": "run_status",
        "status": status.as_str(),
    }))
    .expect("valid run-status predicate")
}

fn hold_action() -> GateActionDefinition {
    GateActionDefinition::Hold {
        action_params: HoldGateActionParams {
            run_ids: None,
            target: serde_json::from_value(serde_json::json!({"node": "node-a"})).unwrap(),
        },
    }
}

fn wake_action(context: &str) -> GateActionDefinition {
    GateActionDefinition::Wake {
        action_params: WakeGateActionParams {
            context: context.to_string(),
            agent_id: None,
            agent_mode: None,
            model_selector: None,
            memory_namespaces: None,
            approval_mode: None,
            authority: None,
        },
    }
}

fn exact_wake_action(context: &str, transcript_id: Uuid) -> GateActionDefinition {
    GateActionDefinition::Wake {
        action_params: WakeGateActionParams {
            context: context.to_string(),
            agent_id: Some(transcript_id),
            agent_mode: None,
            model_selector: None,
            memory_namespaces: None,
            approval_mode: None,
            authority: None,
        },
    }
}

fn lazy_wake_action(context: &str, mode: WakeAgentMode) -> GateActionDefinition {
    GateActionDefinition::Wake {
        action_params: WakeGateActionParams {
            context: context.to_string(),
            agent_id: None,
            agent_mode: Some(mode),
            model_selector: None,
            memory_namespaces: None,
            approval_mode: None,
            authority: None,
        },
    }
}

fn assert_wake_target_projection(gate: &GateProjectionRow, context: &str, agent_id: Option<Uuid>) {
    let mut expected = wake_action(context);
    if gate.wake_target_mode != Some(GateWakeTargetMode::Exact) {
        if let GateActionDefinition::Wake { action_params } = &mut expected {
            action_params.approval_mode = Some(athena_core_control::AgentApprovalMode::Edits);
        }
    }
    assert_eq!(gate.actions, vec![expected]);
    assert_eq!(gate.wake_target_agent_id, agent_id);
}

fn profile_gate(
    name: &str,
    predicate: GatePredicate,
    mut actions: Vec<GateActionDefinition>,
    budget: Option<i64>,
    wake_targets: Vec<PreparedRunWakeTarget>,
) -> PreparedRunGate {
    for target in &wake_targets {
        if target.mode != GateWakeTargetMode::Exact {
            if let Some(GateActionDefinition::Wake { action_params }) =
                actions.get_mut(target.action_index)
            {
                action_params.approval_mode.get_or_insert_default();
            }
        }
    }
    PreparedRunGate {
        name: name.to_string(),
        description: None,
        predicate,
        actions,
        budget,
        input_schema: None,
        wake_targets,
    }
}

fn runtime_pause_gate(seed: &Seed, run_id: Uuid, name: &str) -> GateCreate {
    GateCreate {
        run_id,
        created_by: Some(seed.user_id),
        name: name.to_string(),
        description: None,
        predicate: run_status_predicate(RunStatusPredicate::Failed),
        actions: vec![GateActionDefinition::Pause {
            action_params: Default::default(),
        }],
        budget: Some(1),
        input_schema: None,
        lazy_wake_model_route_id: None,
        wake_transcript_seed: None,
    }
}

#[tokio::test]
async fn block_targets_use_frozen_identity_and_metric_windows_stay_attempt_scoped() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut command = prepared_run(
        &seed,
        xt::workflow(BTreeMap::from([
            ("train".into(), xt::leaf("train")),
            ("train_2".into(), xt::leaf("train_2")),
            ("other_repo".into(), xt::leaf("other_repo")),
            (
                "sweep".into(),
                xt::expander(
                    "sweep",
                    ExecutableExpander::Call {
                        workflow_key: "workflows/fixture.py:run".into(),
                    },
                ),
            ),
        ])),
    );
    let repo = command.compiled_plan.execution["train"]
        .code_ref
        .repo_url
        .clone();
    for (id, node) in &mut command.compiled_plan.execution {
        node.label = Some("TrainVAE".into());
        if id == "train_2" {
            node.code_ref.commit_sha = "def456".into();
        }
        if id == "other_repo" {
            node.code_ref.repo_url = "example.test/other".into();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
    }
    command.initial_attempts = initial_attempts_for_test_plan(&command.compiled_plan);
    let run_id = store
        .create_prepared_run(&request_id("block-target-run"), command)
        .await
        .unwrap()
        .run_id;
    start_run(&store, run_id, "block-target-start").await;
    let block = serde_json::json!({"repo_url": repo, "block_key": "blocks/fixture.py:run"});
    let mut definition = runtime_pause_gate(&seed, run_id, "Hold repeated block calls");
    definition.predicate = GatePredicate::from_value(serde_json::json!({
        "type": "metric_window", "block": block,
        "metric": "loss", "window": 2, "reducer": "mean", "op": ">", "value": 0.0,
    }))
    .unwrap();
    definition.actions = vec![GateActionDefinition::Hold {
        action_params: HoldGateActionParams {
            run_ids: None,
            target: serde_json::from_value(serde_json::json!({"block": block})).unwrap(),
        },
    }];
    let gate = store
        .create_gate(&request_id("block-target-gate"), definition)
        .await
        .unwrap()
        .gate;
    // A shared block and label do not combine independent attempts' samples.
    for node_id in ["train", "train_2", "other_repo", "other_repo"] {
        let attempt = create_attempt(&store, run_id, node_id).await;
        store
            .append_event(
                &request_id("block-target-metric"),
                EventAppend {
                    run_id,
                    execution_attempt_id: Some(attempt.execution_attempt_id),
                    node_id: Some(node_id.into()),
                    event_type: "metric".into(),
                    event_name: Some("loss".into()),
                    payload: serde_json::json!({"value": 1.0}),
                },
            )
            .await
            .unwrap();
        drain_policy(&store, run_id).await;
        assert!(store
            .list_gate_firings(gate.gate_id, None, 10)
            .await
            .unwrap()
            .firings
            .is_empty());
    }
    let attempt = create_attempt(&store, run_id, "train").await;
    store
        .append_event(
            &request_id("block-target-second-sample"),
            EventAppend {
                run_id,
                execution_attempt_id: Some(attempt.execution_attempt_id),
                node_id: Some("train".into()),
                event_type: "metric".into(),
                event_name: Some("loss".into()),
                payload: serde_json::json!({"value": 1.0}),
            },
        )
        .await
        .unwrap();
    drain_policy(&store, run_id).await;
    let page = store
        .list_gate_firings(gate.gate_id, None, 10)
        .await
        .unwrap();
    assert_eq!(page.firings.len(), 1);
    assert_eq!(
        page.firings[0].actions[0].run_results[0].result["node_ids"],
        serde_json::json!(["train", "train_2"])
    );
    let held = store
        .get_run_control_state(run_id)
        .await
        .unwrap()
        .held_nodes
        .unwrap();
    assert!(held.get("train").is_some() && held.get("train_2").is_some());
    assert!(!held.get("other_repo").is_some() && !held.get("sweep").is_some());
}

#[tokio::test]
async fn unmatched_kill_targets_skip_without_interpreting_user_data_as_nodes() {
    use athena_core_control::KillGateActionParams;
    use athena_core_control_service::store::{EventQueryDirection, EventQueryFilter};
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut plan = default_plan();
    if let ExecutableNodeKind::Leaf(leaf) = &mut plan.execution.get_mut("node-a").unwrap().kind {
        leaf.config
            .insert("nodes".into(), serde_json::json!([{"id":"sensor-a"}]));
    }
    plan.input_values
        .insert("nodes".into(), serde_json::json!([{"id":"input-fake"}]));
    plan.launch_snapshot
        .insert("nodes".into(), serde_json::json!([{"id":"metadata-fake"}]));
    let created = create_run(&store, &seed, plan).await;
    let run_id = created.run_id;
    start_run(&store, run_id, "unknown-kill-start").await;
    let attempt = create_attempt(&store, run_id, "node-a").await;

    for fake in ["sensor-a", "input-fake", "metadata-fake"] {
        let error = store
            .request_node_kill(
                &request_id("unknown-direct-kill"),
                run_id,
                vec!["node-a".into(), fake.into()],
            )
            .await
            .expect_err("complete target set must be validated first");
        assert!(matches!(error, StoreError::Conflict(message) if message.contains(fake)));
        assert_eq!(
            db_attempt_status(store.pool(), attempt.execution_attempt_id).await,
            "pending"
        );
    }

    let mut companion = runtime_pause_gate(&seed, run_id, "Other gate");
    companion.predicate = run_status_predicate(RunStatusPredicate::Running);
    companion.actions = vec![hold_action()];
    let companion = store
        .create_gate(&request_id("unknown-kill-companion"), companion)
        .await
        .unwrap()
        .gate;
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "hold-before-kill",
    )
    .await;
    drain_policy(&store, run_id).await;

    let mut definition = runtime_pause_gate(&seed, run_id, "Stop training");
    definition.predicate = run_status_predicate(RunStatusPredicate::Running);
    definition.budget = Some(2);
    definition.actions = vec![
        GateActionDefinition::Kill {
            action_params: KillGateActionParams {
                run_ids: None,
                target: Some(
                    serde_json::from_value(serde_json::json!({"node": "sensor-a"})).unwrap(),
                ),
            },
        },
        exact_wake_action("Inspect the unmatched stop action.", seed.transcript_id),
    ];
    let gate = store
        .create_gate(&request_id("unknown-kill-gate"), definition)
        .await
        .expect("runtime admission permits targets that may materialize later")
        .gate;
    let mut following = runtime_pause_gate(&seed, run_id, "Following gate");
    following.predicate = run_status_predicate(RunStatusPredicate::Running);
    following.actions = vec![hold_action()];
    let following = store
        .create_gate(&request_id("unknown-kill-following"), following)
        .await
        .unwrap()
        .gate;

    for firing_count in 1..=2 {
        append_run_status(
            &store,
            run_id,
            RunStatusPredicate::Running,
            "unknown-kill-trigger",
        )
        .await;
        drain_policy(&store, run_id).await;
        let page = store
            .list_gate_firings(gate.gate_id, None, 10)
            .await
            .unwrap();
        assert_eq!(page.firings.len(), firing_count);
        let firing = &page.firings[0];
        assert_eq!(firing.budget_after, Some(2 - firing_count as i64));
        assert_eq!(
            firing
                .actions
                .iter()
                .map(|action| action.status.as_str())
                .collect::<Vec<_>>(),
            ["skipped", "succeeded"]
        );
        assert_eq!(
            firing.actions[0].run_results[0].result["reason"],
            "target matches no materialized nodes"
        );
        assert_eq!(
            firing.actions[0].run_results[0].result["node_ids"],
            serde_json::json!([])
        );
        assert_eq!(
            store.get_run_status(run_id).await.unwrap(),
            RunStatus::Running
        );
        assert_eq!(
            db_attempt_status(store.pool(), attempt.execution_attempt_id).await,
            "pending"
        );
        let held = store
            .get_run_control_state(run_id)
            .await
            .unwrap()
            .held_nodes;
        assert!(
            held.as_ref()
                .is_some_and(|held| held.get("node-a").is_some()),
            "the preceding hold commits and rejection does not release it"
        );
        drain_policy(&store, run_id).await;
        assert_eq!(
            store
                .list_gate_firings(gate.gate_id, None, 10)
                .await
                .unwrap(),
            page,
            "re-evaluation cannot consume the same firing twice"
        );
    }
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "unknown-kill-exhausted",
    )
    .await;
    drain_policy(&store, run_id).await;
    assert_eq!(
        store
            .list_gate_firings(gate.gate_id, None, 10)
            .await
            .unwrap()
            .firings
            .len(),
        2
    );
    assert_eq!(
        store
            .list_gate_firings(companion.gate_id, None, 10)
            .await
            .unwrap()
            .firings
            .len(),
        1
    );
    assert_eq!(
        store
            .list_gate_firings(following.gate_id, None, 10)
            .await
            .unwrap()
            .firings
            .len(),
        1
    );
    assert_eq!(
        store
            .get_gate(gate.gate_id)
            .await
            .unwrap()
            .retired_from_sequence,
        None
    );
    let events = store
        .list_events(EventQueryFilter {
            run_ids: vec![run_id],
            event_types: vec!["gate".into()],
            event_name: None,
            node_id: None,
            node_id_exact: false,
            metric_steps: Default::default(),
            direction: EventQueryDirection::Forward,
            positions: vec![athena_core_control_service::store::RunEventCursorPosition {
                run_id,
                position: 0,
                snapshot_upper: policy_sequences(store.pool(), run_id).await.1,
            }],
            limit: 100,
        })
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.payload["change"] == "fired")
            .count(),
        4
    );
    assert!(events
        .iter()
        .all(|event| event.event_type == "gate" && event.payload["change"] != "error"));
    for event in events.iter().filter(|event| {
        event.event_name.as_deref() == Some("Stop training") && event.payload["change"] == "fired"
    }) {
        athena_core_control::run_events::ValidatedRunEventPayload::parse(
            &event.event_type,
            &event.payload,
        )
        .expect("skipped outcomes use the existing typed event contract");
        let display = athena_core_control::wire_projection::event_display_projection(
            &event.event_type,
            event.event_name.as_deref(),
            &event.payload,
        );
        assert_eq!(display.summary, "Stop training");
        assert_eq!(
            event.payload["actions"][0]["result"]["target_count"],
            serde_json::json!(1)
        );
    }
}

fn human_gate_audit(seed: &Seed, action: &str) -> GateMutationAudit {
    GateMutationAudit {
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        user_id: seed.user_id,
        action: action.to_string(),
        lab_id: seed.lab_id,
        details: serde_json::json!({"source": "gate-receipt-test"}),
    }
}

#[tokio::test]
async fn gate_kill_can_target_a_child_materialized_after_registration() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, plan_for("graph")).await.run_id;
    start_run(&store, run_id, "future-kill-start").await;
    let parent = create_attempt(&store, run_id, "graph").await;
    let mut definition = runtime_pause_gate(&seed, run_id, "Stop future child");
    definition.predicate = run_status_predicate(RunStatusPredicate::Running);
    definition.budget = Some(2);
    definition.actions = vec![GateActionDefinition::Kill {
        action_params: athena_core_control::KillGateActionParams {
            run_ids: None,
            target: Some(
                serde_json::from_value(serde_json::json!({"node": r"graph\.child"})).unwrap(),
            ),
        },
    }];
    let gate = store
        .create_gate(&request_id("future-kill-register"), definition)
        .await
        .unwrap()
        .gate;
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "future-kill-first",
    )
    .await;
    drain_policy(&store, run_id).await;
    assert_eq!(
        store
            .list_gate_firings(gate.gate_id, None, 10)
            .await
            .unwrap()
            .firings[0]
            .actions[0]
            .status,
        "skipped"
    );

    store
        .mark_attempt_context_pending(
            &request_id("future-child-context"),
            parent.execution_attempt_id,
            "Materializing generated children".into(),
        )
        .await
        .unwrap();
    let mut child = initial_attempt_spec("graph.child");
    child.parent_node_id = Some("graph".into());
    child.parent_attempt_id = Some(parent.execution_attempt_id);
    let expansion = store
        .apply_attempt_expansion(
            &request_id("future-child-expansion"),
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: parent.execution_attempt_id,
                child_attempts: vec![child],
                expansion_state: AttemptExpansionState::Call {
                    child_node_ids: vec!["graph.child".into()],
                    output_exprs: Default::default(),
                },
                effective_cache_key: None,
                running_message: "Waiting for children".into(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: 1_000_000,
                },
            },
        )
        .await
        .unwrap();
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "future-kill-second",
    )
    .await;
    drain_policy(&store, run_id).await;
    let page = store
        .list_gate_firings(gate.gate_id, None, 10)
        .await
        .unwrap();
    assert_eq!(page.firings.len(), 2);
    assert_eq!(
        page.firings[0].actions[0].run_results[0].result["node_ids"],
        serde_json::json!(["graph.child"])
    );
    assert_eq!(
        page.firings[1].actions[0].run_results[0].result["node_ids"],
        serde_json::json!([])
    );
    drain_policy(&store, run_id).await;
    assert_eq!(
        store
            .list_gate_firings(gate.gate_id, None, 10)
            .await
            .unwrap(),
        page,
        "replay preserves each firing's exact selection after expansion"
    );
    assert_eq!(page.firings[0].actions[0].status, "succeeded");
    assert_eq!(page.firings[0].budget_after, Some(0));
    assert_eq!(
        store.get_run_status(run_id).await.unwrap(),
        RunStatus::Running
    );
    assert_eq!(
        db_attempt_status(
            store.pool(),
            expansion.child_attempts[0].execution_attempt_id
        )
        .await,
        "killed"
    );
}

#[tokio::test]
async fn gate_kill_invariant_failure_rolls_back_instead_of_becoming_a_failed_action() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    start_run(&store, run_id, "kill-invariant-start").await;
    let attempt = create_attempt(&store, run_id, "node-a").await;
    let mut definition = runtime_pause_gate(&seed, run_id, "Broken held-node state");
    definition.predicate = run_status_predicate(RunStatusPredicate::Running);
    definition.actions = vec![GateActionDefinition::Kill {
        action_params: athena_core_control::KillGateActionParams {
            run_ids: None,
            target: Some(serde_json::from_value(serde_json::json!({"node": "node-a"})).unwrap()),
        },
    }];
    let gate = store
        .create_gate(&request_id("kill-invariant-register"), definition)
        .await
        .unwrap()
        .gate;
    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        run_id,
        serde_json::json!([])
    )
    .execute(store.pool())
    .await
    .unwrap();
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "kill-invariant-trigger",
    )
    .await;
    drain_poisoned_policy(&store, run_id).await;
    assert_eq!(
        store.get_run_status(run_id).await.unwrap(),
        RunStatus::Failed
    );
    let attempt = store
        .get_attempt(attempt.execution_attempt_id)
        .await
        .unwrap();
    assert_eq!(
        attempt.status,
        AttemptStatus::Failed,
        "the existing policy failure owner settles active attempts after rollback"
    );
    assert!(attempt
        .error_message
        .as_deref()
        .is_some_and(|message| message.contains("invalid held_nodes")));
    assert!(store
        .list_gate_firings(gate.gate_id, None, 10)
        .await
        .unwrap()
        .firings
        .is_empty());
    assert_eq!(store.get_gate(gate.gate_id).await.unwrap().budget, Some(1));
    let errors = sqlx::query_scalar!(
        "SELECT COUNT(*) FROM events WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'error'",
        run_id,
    ).fetch_one(store.pool()).await.unwrap();
    assert_eq!(errors, Some(1));
}

async fn create_profile_gate_run(
    store: &PgCoreControlStore,
    seed: &Seed,
    tag: &str,
    gate: PreparedRunGate,
) -> (Uuid, athena_core_control_service::store::GateProjectionRow) {
    let mut command = prepared_run(seed, default_plan());
    command.gates = vec![gate];
    let created = store
        .create_prepared_run(&request_id(tag), command)
        .await
        .expect("create run with profile gate");
    let run_id = created.run_id;
    let mut gates = store
        .list_gates(run_id, GateListFilter::All)
        .await
        .expect("list profile gate");
    assert_eq!(gates.len(), 1);
    (run_id, gates.pop().expect("one profile gate"))
}

#[tokio::test]
async fn runtime_gate_exact_replay_preflights_and_changed_meaning_conflicts() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let key = request_id("runtime-gate-browser-intent");
    let digest = "a".repeat(64);
    let changed_digest = "b".repeat(64);
    let gate = runtime_pause_gate(&seed, run_id, "pause on failure");

    assert!(store
        .preflight_create_gate(&key, &digest, run_id, None)
        .await
        .expect("preflight new Gate command")
        .is_none());
    let created = store
        .create_gate_with_digest(&key, &digest, gate.clone(), None)
        .await
        .expect("create Gate command");
    assert!(!created.idempotent_replay);
    let preflight = store
        .preflight_create_gate(&key, &digest, run_id, None)
        .await
        .expect("preflight committed Gate command")
        .expect("committed Gate replay");
    assert_eq!(preflight.gate_id, created.gate.gate_id);

    assert!(matches!(
        store
            .preflight_create_gate(&key, &changed_digest, run_id, None)
            .await,
        Err(StoreError::Conflict(message))
            if message.contains("different normalized request")
    ));
    assert!(matches!(
        store
            .create_gate_with_digest(&key, &changed_digest, gate.clone(), None)
            .await,
        Err(StoreError::Conflict(message))
            if message.contains("different normalized request")
    ));

    let mutated = store
        .set_gate_budget(
            &request_id("runtime-gate-live-replay-mutation"),
            created.gate.gate_id,
            Some(0),
            None,
        )
        .await
        .expect("mutate runtime Gate after original command");
    assert_eq!(mutated.gate.budget, Some(0));
    store
        .transition_run_status(
            &request_id("terminalize-runtime-gate-run"),
            run_id,
            RunStatus::Created,
            RunStatus::Killed,
            None,
        )
        .await
        .expect("terminalize Run after Gate creation");
    let terminal_replay = store
        .create_gate_with_digest(&key, &digest, gate, None)
        .await
        .expect("exact Gate replay survives terminal Run state");
    assert!(terminal_replay.idempotent_replay);
    assert_eq!(terminal_replay.gate.gate_id, created.gate.gate_id);
    assert_eq!(
        terminal_replay.gate.budget,
        Some(0),
        "internal runtime receipts retain their live-projection replay semantics"
    );

    let gate_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM gates WHERE run_id = $1 AND source = 'runtime'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count runtime Gates");
    let audit_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'created'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count Gate-created events");
    assert_eq!(gate_count, 1);
    assert_eq!(audit_count, 1);
}

#[tokio::test]
async fn runtime_gate_mutation_rolls_back_when_required_audit_cannot_commit() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let key = request_id("runtime-gate-audit-rollback");
    let digest = "c".repeat(64);
    let gate = runtime_pause_gate(&seed, run_id, "must roll back");
    let audit = GateMutationAudit {
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        user_id: seed.user_id,
        action: "x".repeat(101),
        lab_id: seed.lab_id,
        details: serde_json::json!({"source": "test"}),
    };

    store
        .create_gate_with_digest(&key, &digest, gate, Some(audit))
        .await
        .expect_err("audit insertion failure must roll back the gate command");

    let gate_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM gates \
         WHERE run_id = $1 AND name = 'must roll back'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count rolled-back gate");
    let ledger_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'create_gate'",
        key,
    )
    .fetch_one(store.pool())
    .await
    .expect("count rolled-back gate ledger");
    let event_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events \
         WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'created' \
           AND payload ->> 'gate_name' = 'must roll back'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count rolled-back gate event");
    assert_eq!((gate_count, ledger_count, event_count), (0, 0, 0));
}

#[tokio::test]
async fn human_gate_create_receipt_replays_the_original_snapshot_for_only_its_principal() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let key = request_id("human-gate-create-receipt");
    let digest = "1".repeat(64);
    let gate = runtime_pause_gate(&seed, run_id, "human create snapshot");
    let created = store
        .create_gate_with_digest(
            &key,
            &digest,
            gate.clone(),
            Some(human_gate_audit(&seed, "gate.create")),
        )
        .await
        .expect("create human Gate command");
    assert!(!created.idempotent_replay);

    let mutated = store
        .set_gate_budget(
            &request_id("human-gate-create-later-mutation"),
            created.gate.gate_id,
            Some(0),
            Some(human_gate_audit(&seed, "gate.set_budget")),
        )
        .await
        .expect("mutate Gate after human creation");
    assert_eq!(mutated.gate.budget, Some(0));
    assert_ne!(mutated.gate, created.gate);

    let preflight = store
        .preflight_create_gate(
            &key,
            &digest,
            run_id,
            Some(&SessionApiPrincipal::Human {
                user_id: seed.user_id,
            }),
        )
        .await
        .expect("preflight human Gate replay")
        .expect("committed human Gate receipt");
    assert_eq!(preflight, created.gate);
    let replay = store
        .create_gate_with_digest(
            &key,
            &digest,
            gate.clone(),
            Some(human_gate_audit(&seed, "gate.create")),
        )
        .await
        .expect("replay human Gate creation");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.gate, created.gate);

    let foreign_user_id = Uuid::new_v4();
    let foreign_preflight = store
        .preflight_create_gate(
            &key,
            &digest,
            run_id,
            Some(&SessionApiPrincipal::Human {
                user_id: foreign_user_id,
            }),
        )
        .await
        .expect_err("foreign principal cannot preflight another user's Gate receipt");
    assert_eq!(
        foreign_preflight.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    let foreign = store
        .create_gate_with_digest(
            &key,
            &digest,
            gate,
            Some(GateMutationAudit {
                principal: SessionApiPrincipal::Human {
                    user_id: foreign_user_id,
                },
                user_id: foreign_user_id,
                action: "gate.create".to_string(),
                lab_id: seed.lab_id,
                details: serde_json::json!({"source": "foreign-principal-test"}),
            }),
        )
        .await
        .expect_err("foreign principal cannot replay another user's Gate receipt");
    assert_eq!(
        foreign.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
}

#[tokio::test]
async fn block_gate_budget_receipts_are_local_to_the_attempt() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let target = create_run(&store, &seed, default_plan()).await.run_id;
    let gate = store
        .create_gate(
            &request_id("gate-create"),
            runtime_pause_gate(&seed, target, "attempt budget"),
        )
        .await
        .unwrap()
        .gate;
    drain_policy(&store, target).await;
    let key = request_id("reset-budget");
    for tag in ["first", "second"] {
        let parent = create_run(&store, &seed, default_plan()).await.run_id;
        start_run(&store, parent, tag).await;
        let action_match =
            activate_action_attempt(&store, &seed, parent, "node-a", tag, Vec::new()).await;
        let principal = SessionApiPrincipal::Action { action_match };
        let replay =
            || store.preflight_set_gate_budget(&key, target, gate.gate_id, Some(2), &principal);
        assert!(replay().await.unwrap().is_none());
        let audit = GateMutationAudit {
            principal: principal.clone(),
            ..human_gate_audit(&seed, "gate.set_budget")
        };
        let reset = store
            .set_gate_budget(&key, gate.gate_id, Some(2), Some(audit))
            .await
            .unwrap();
        assert!(!reset.idempotent_replay);
        store
            .set_gate_budget(
                &request_id("spent"),
                gate.gate_id,
                Some(0),
                Some(human_gate_audit(&seed, "gate.set_budget")),
            )
            .await
            .unwrap();
        assert_eq!(replay().await.unwrap().unwrap(), reset.gate);
    }
}

#[tokio::test]
async fn human_gate_budget_receipt_replays_the_original_snapshot_for_only_its_principal() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let gate = store
        .create_gate(
            &request_id("human-gate-budget-create"),
            runtime_pause_gate(&seed, run_id, "human budget snapshot"),
        )
        .await
        .expect("create Gate before budget command")
        .gate;
    drain_policy(&store, run_id).await;

    let key = request_id("human-gate-budget-receipt");
    let first = store
        .set_gate_budget(
            &key,
            gate.gate_id,
            Some(2),
            Some(human_gate_audit(&seed, "gate.set_budget")),
        )
        .await
        .expect("set human Gate budget");
    assert!(!first.idempotent_replay);
    assert_eq!(first.gate.budget, Some(2));
    let mutated = store
        .set_gate_budget(
            &request_id("human-gate-budget-later-mutation"),
            gate.gate_id,
            Some(0),
            Some(human_gate_audit(&seed, "gate.set_budget")),
        )
        .await
        .expect("mutate Gate budget after receipt");
    assert_eq!(mutated.gate.budget, Some(0));
    assert_ne!(mutated.gate, first.gate);

    let preflight = store
        .preflight_set_gate_budget(
            &key,
            run_id,
            gate.gate_id,
            Some(2),
            &SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
        )
        .await
        .expect("preflight human Gate budget replay")
        .expect("committed human Gate budget receipt");
    assert_eq!(preflight, first.gate);
    let mismatched_run = store
        .preflight_set_gate_budget(
            &key,
            Uuid::new_v4(),
            gate.gate_id,
            Some(2),
            &SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
        )
        .await
        .expect_err("budget receipt is bound to its Run route");
    assert!(matches!(
        mismatched_run,
        StoreError::Conflict(message) if message.contains("receipt identity")
    ));
    let replay = store
        .set_gate_budget(
            &key,
            gate.gate_id,
            Some(2),
            Some(human_gate_audit(&seed, "gate.set_budget")),
        )
        .await
        .expect("replay human Gate budget command");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.gate, first.gate);
    assert_eq!(
        store
            .get_gate(gate.gate_id)
            .await
            .expect("read later Gate state")
            .budget,
        Some(0)
    );

    let foreign_user_id = Uuid::new_v4();
    let foreign_preflight = store
        .preflight_set_gate_budget(
            &key,
            run_id,
            gate.gate_id,
            Some(2),
            &SessionApiPrincipal::Human {
                user_id: foreign_user_id,
            },
        )
        .await
        .expect_err("foreign principal cannot preflight another user's budget receipt");
    assert_eq!(
        foreign_preflight.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    let foreign = store
        .set_gate_budget(
            &key,
            gate.gate_id,
            Some(2),
            Some(GateMutationAudit {
                principal: SessionApiPrincipal::Human {
                    user_id: foreign_user_id,
                },
                user_id: foreign_user_id,
                action: "gate.set_budget".to_string(),
                lab_id: seed.lab_id,
                details: serde_json::json!({"source": "foreign-principal-test"}),
            }),
        )
        .await
        .expect_err("foreign principal cannot replay another user's budget receipt");
    assert_eq!(
        foreign.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
}

#[tokio::test]
async fn human_gate_retire_receipt_replays_the_original_outcome_for_only_its_principal() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let gate = store
        .create_gate(
            &request_id("human-gate-retire-create"),
            runtime_pause_gate(&seed, run_id, "human retirement snapshot"),
        )
        .await
        .expect("create Gate before retirement")
        .gate;
    drain_policy(&store, run_id).await;

    let key = request_id("human-gate-retire-receipt");
    let first = store
        .retire_gate(
            &key,
            gate.gate_id,
            Some(human_gate_audit(&seed, "gate.retire")),
        )
        .await
        .expect("retire human Gate");
    assert!(!first.idempotent_replay);
    let original_boundary = first
        .retired_from_sequence
        .expect("retirement records its exact boundary");
    let later_boundary = original_boundary + 1;
    sqlx::query!(
        "UPDATE gates \
         SET retired_from_sequence = $2, updated_at = NOW() \
         WHERE id = $1",
        gate.gate_id,
        later_boundary,
    )
    .execute(store.pool())
    .await
    .expect("mutate durable retirement boundary after receipt");
    assert_eq!(
        store
            .get_gate(gate.gate_id)
            .await
            .expect("read later Gate retirement state")
            .retired_from_sequence,
        Some(later_boundary)
    );

    let preflight = store
        .preflight_retire_gate(
            &key,
            run_id,
            gate.gate_id,
            &SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
        )
        .await
        .expect("preflight human Gate retirement replay")
        .expect("committed human Gate retirement receipt");
    assert!(preflight.idempotent_replay);
    assert_eq!(preflight.retired_from_sequence, Some(original_boundary));
    let mismatched_run = store
        .preflight_retire_gate(
            &key,
            Uuid::new_v4(),
            gate.gate_id,
            &SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
        )
        .await
        .expect_err("retirement receipt is bound to its Run route");
    assert!(matches!(
        mismatched_run,
        StoreError::Conflict(message) if message.contains("receipt identity")
    ));
    let replay = store
        .retire_gate(
            &key,
            gate.gate_id,
            Some(human_gate_audit(&seed, "gate.retire")),
        )
        .await
        .expect("replay human Gate retirement");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.retired_from_sequence, Some(original_boundary));

    let foreign_user_id = Uuid::new_v4();
    let foreign_preflight = store
        .preflight_retire_gate(
            &key,
            run_id,
            gate.gate_id,
            &SessionApiPrincipal::Human {
                user_id: foreign_user_id,
            },
        )
        .await
        .expect_err("foreign principal cannot preflight another user's retirement receipt");
    assert_eq!(
        foreign_preflight.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
    let foreign = store
        .retire_gate(
            &key,
            gate.gate_id,
            Some(GateMutationAudit {
                principal: SessionApiPrincipal::Human {
                    user_id: foreign_user_id,
                },
                user_id: foreign_user_id,
                action: "gate.retire".to_string(),
                lab_id: seed.lab_id,
                details: serde_json::json!({"source": "foreign-principal-test"}),
            }),
        )
        .await
        .expect_err("foreign principal cannot replay another user's retirement receipt");
    assert_eq!(
        foreign.conflict_kind(),
        Some(StoreConflictKind::IdempotencyConflict)
    );
}

#[tokio::test]
async fn deterministic_policy_poison_fails_only_active_runs_and_settles_terminal_runs() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    for preserve_terminal in [false, true] {
        let created = create_run(&store, &seed, default_plan()).await;
        let run_id = created.run_id;
        let gate = store
            .create_gate_with_digest(
                &request_id("policy-poison-gate"),
                &"d".repeat(64),
                runtime_pause_gate(&seed, run_id, "poison fixture"),
                None,
            )
            .await
            .expect("create gate before corrupting its durable definition");
        drain_policy(&store, run_id).await;
        // This non-trigger precedes the poisoned event in the same batch.
        // Error attribution must not select the batch's first pending event.
        let earlier = store
            .append_event(
                &request_id("poison-prefix"),
                EventAppend {
                    run_id,
                    execution_attempt_id: None,
                    node_id: None,
                    event_name: None,
                    event_type: "log".into(),
                    payload: serde_json::json!({"message": "before trigger"}),
                },
            )
            .await
            .unwrap();
        if preserve_terminal {
            store
                .transition_run_status(
                    &request_id("policy-poison-terminal"),
                    run_id,
                    RunStatus::Created,
                    RunStatus::Killed,
                    None,
                )
                .await
                .expect("terminalize poison fixture");
        } else {
            append_run_status(
                &store,
                run_id,
                RunStatusPredicate::Running,
                "policy-poison-active-trigger",
            )
            .await;
        }
        let trigger_id = sqlx::query_scalar!(
            "SELECT id FROM events WHERE run_id = $1 AND event_type = 'run_status' ORDER BY run_sequence DESC LIMIT 1",
            run_id,
        ).fetch_one(store.pool()).await.unwrap();
        assert!(earlier.event.id < trigger_id);
        let mut corruption = store
            .pool()
            .begin()
            .await
            .expect("begin corruption fixture");
        sqlx::query!("SET LOCAL session_replication_role = 'replica'")
            .execute(&mut *corruption)
            .await
            .expect("disable immutable-definition trigger for corruption fixture");
        sqlx::query!(
            "UPDATE gates SET predicate = '{\"type\":\"not_a_predicate\"}'::jsonb \
             WHERE id = $1",
            gate.gate.gate_id,
        )
        .execute(&mut *corruption)
        .await
        .expect("corrupt persisted gate semantics");
        corruption
            .commit()
            .await
            .expect("commit persisted gate corruption");

        drain_poisoned_policy(&store, run_id).await;
        assert_eq!(
            store
                .get_run_status(run_id)
                .await
                .expect("read Run after policy poison"),
            if preserve_terminal {
                RunStatus::Killed
            } else {
                RunStatus::Failed
            }
        );
        let (applied, available) = policy_sequences(store.pool(), run_id).await;
        assert_eq!(applied, available);
        let failure = sqlx::query!(
            "SELECT policy.last_error, head.policy_pending, \
                    (SELECT COUNT(*) FROM events \
                     WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'error') AS \"error_count!\" \
             FROM run_policy_state policy \
             JOIN run_event_heads head ON head.run_id = policy.run_id \
             WHERE policy.run_id = $1",
            run_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read settled policy failure");
        assert!(failure
            .last_error
            .as_deref()
            .is_some_and(|message| message.contains("invalid stored predicate")));
        assert!(!failure.policy_pending);
        assert_eq!(failure.error_count, 1);
        let error_event = sqlx::query_scalar!(
            "SELECT payload FROM events WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'error'",
            run_id,
        ).fetch_one(store.pool()).await.unwrap();
        assert_eq!(
            error_event["gate_ids"],
            serde_json::json!([gate.gate.gate_id])
        );
        assert_eq!(error_event["trigger_event_id"], trigger_id.to_string());
        assert_eq!(error_event["failure"]["code"], "gate_evaluation_failed");
        assert_eq!(
            error_event["failure"]["message"],
            failure.last_error.unwrap()
        );
        if !preserve_terminal {
            let run_failure = sqlx::query_scalar!("SELECT failure FROM runs WHERE id = $1", run_id)
                .fetch_one(store.pool())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(run_failure, error_event["failure"]);
        }
    }
}

#[tokio::test]
async fn deterministic_policy_poison_settles_without_stealing_killing_terminalization() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    let dispatch_tag = "policy-poison-killing";
    store
        .claim_attempt_dispatch(
            &request_id("policy-poison-killing-claim"),
            attempt_id,
            dispatch_claim(dispatch_tag, &seed),
        )
        .await
        .expect("claim backend-owned attempt before Run cancellation");
    let gate = store
        .create_gate_with_digest(
            &request_id("policy-poison-killing-gate"),
            &"e".repeat(64),
            runtime_pause_gate(&seed, run_id, "poison while killing"),
            None,
        )
        .await
        .expect("create gate before corrupting its durable definition");
    drain_policy(&store, run_id).await;

    let mut corruption = store
        .pool()
        .begin()
        .await
        .expect("begin killing-policy corruption fixture");
    sqlx::query!("SET LOCAL session_replication_role = 'replica'")
        .execute(&mut *corruption)
        .await
        .expect("disable immutable-definition trigger for corruption fixture");
    sqlx::query!(
        "UPDATE gates SET predicate = '{\"type\":\"not_a_predicate\"}'::jsonb \
         WHERE id = $1",
        gate.gate.gate_id,
    )
    .execute(&mut *corruption)
    .await
    .expect("corrupt persisted gate semantics");
    corruption
        .commit()
        .await
        .expect("commit persisted gate corruption");

    let requested = store
        .request_run_kill(&request_id("policy-poison-killing-request"), run_id)
        .await
        .expect("request cancellation through the canonical kill owner");
    assert_eq!(requested.status, RunStatus::Killing);

    drain_poisoned_policy(&store, run_id).await;
    assert_eq!(
        store
            .get_run_status(run_id)
            .await
            .expect("read killing Run after policy settlement"),
        RunStatus::Killing
    );
    let (applied, available) = policy_sequences(store.pool(), run_id).await;
    assert_eq!(applied, available);

    let first_failure = sqlx::query!(
        "SELECT policy.last_error, head.policy_pending, \
                (SELECT COUNT(*) FROM events \
                 WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'error') AS \"error_count!\" \
         FROM run_policy_state policy \
         JOIN run_event_heads head ON head.run_id = policy.run_id \
         WHERE policy.run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read killing policy settlement");
    assert!(first_failure
        .last_error
        .as_deref()
        .is_some_and(|message| message.contains("invalid stored predicate")));
    assert!(!first_failure.policy_pending);
    assert_eq!(first_failure.error_count, 1);

    let callback = store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("policy-poison-killing-callback"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    dispatch_tag,
                    attempt_id,
                    run_id,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockKilled,
                completion: None,
                failure: None,
            },
        )
        .await
        .expect("canonical cancellation callback terminalizes the Run");
    assert!(callback.changed);
    assert_eq!(
        store
            .get_run_status(run_id)
            .await
            .expect("read canonically killed Run"),
        RunStatus::Killed
    );

    drain_poisoned_policy(&store, run_id).await;
    let (applied, available) = policy_sequences(store.pool(), run_id).await;
    assert_eq!(applied, available);
    assert_eq!(
        store
            .get_run_status(run_id)
            .await
            .expect("terminal result survives later policy settlement"),
        RunStatus::Killed
    );
}

#[tokio::test]
async fn concurrent_runtime_gate_retries_serialize_before_ledger_observation() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let key = request_id("runtime-gate-concurrent-intent");
    let digest = "c".repeat(64);
    let gate = runtime_pause_gate(&seed, run_id, "one concurrent Gate");

    // Force both requests to queue at the Run fence. A stale ledger read made
    // before this lock would let both requests conclude they are first.
    let mut blocker = store.pool().begin().await.expect("begin Run blocker");
    sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_one(&mut *blocker)
        .await
        .expect("hold Run command fence");

    let left = store.create_gate_with_digest(&key, &digest, gate.clone(), None);
    let right = store.create_gate_with_digest(&key, &digest, gate, None);
    let release = async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        blocker.commit().await.expect("release Run blocker");
    };
    let (left, right, ()) = tokio::join!(left, right, release);
    let left = left.expect("left concurrent Gate command");
    let right = right.expect("right concurrent Gate command");

    assert_eq!(left.gate.gate_id, right.gate.gate_id);
    assert_eq!(
        usize::from(left.idempotent_replay) + usize::from(right.idempotent_replay),
        1
    );
    let gate_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM gates WHERE run_id = $1 AND source = 'runtime'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count concurrent runtime Gates");
    let ledger_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'create_gate' AND command_scope = $2",
        &key,
        run_id.to_string(),
    )
    .fetch_one(store.pool())
    .await
    .expect("count concurrent Gate ledger rows");
    assert_eq!(gate_count, 1);
    assert_eq!(ledger_count, 1);
}

#[tokio::test]
async fn concurrent_internal_budget_retries_serialize_and_changed_budget_conflicts() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let gate = store
        .create_gate(
            &request_id("internal-budget-concurrency-create"),
            runtime_pause_gate(&seed, run_id, "internal budget concurrency"),
        )
        .await
        .expect("create Gate before concurrent budget command")
        .gate;
    drain_policy(&store, run_id).await;

    let key = request_id("internal-budget-concurrency");
    let command_scope = gate.gate_id.to_string();
    let lock_key = format!("internal-gate-command:set_gate_budget:{command_scope}:{key}");
    let mut blocker = store.pool().begin().await.expect("begin command blocker");
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lock_key,
    )
    .execute(&mut *blocker)
    .await
    .expect("hold internal budget identity");

    let left = store.set_gate_budget(&key, gate.gate_id, Some(0), None);
    let right = store.set_gate_budget(&key, gate.gate_id, Some(0), None);
    let release = async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        blocker.commit().await.expect("release command blocker");
    };
    let (left, right, ()) = tokio::join!(left, right, release);
    let left = left.expect("left internal budget command");
    let right = right.expect("right internal budget command");
    assert_eq!(left.gate.gate_id, right.gate.gate_id);
    assert_eq!(
        usize::from(left.idempotent_replay) + usize::from(right.idempotent_replay),
        1
    );
    assert!(matches!(
        store.set_gate_budget(&key, gate.gate_id, Some(1), None).await,
        Err(StoreError::Conflict(message))
            if message.contains("different normalized request")
    ));

    let ledger = sqlx::query!(
        "SELECT request_digest FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'set_gate_budget' AND command_scope = $2",
        &key,
        &command_scope,
    )
    .fetch_one(store.pool())
    .await
    .expect("read internal budget receipt");
    assert_eq!(ledger.request_digest.as_deref().map(str::len), Some(64));
    let event_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events \
         WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'budget_set' \
           AND payload ->> 'gate_id' = $2",
        run_id,
        &command_scope,
    )
    .fetch_one(store.pool())
    .await
    .expect("count internal budget events");
    assert_eq!(event_count, 1);
}

#[tokio::test]
async fn concurrent_internal_retire_retries_serialize_on_one_retirement() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let gate = store
        .create_gate(
            &request_id("internal-retire-concurrency-create"),
            runtime_pause_gate(&seed, run_id, "internal retire concurrency"),
        )
        .await
        .expect("create Gate before concurrent retirement")
        .gate;
    drain_policy(&store, run_id).await;

    let key = request_id("internal-retire-concurrency");
    let command_scope = gate.gate_id.to_string();
    let lock_key = format!("internal-gate-command:retire_gate:{command_scope}:{key}");
    let mut blocker = store.pool().begin().await.expect("begin command blocker");
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lock_key,
    )
    .execute(&mut *blocker)
    .await
    .expect("hold internal retirement identity");

    let left = store.retire_gate(&key, gate.gate_id, None);
    let right = store.retire_gate(&key, gate.gate_id, None);
    let release = async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        blocker.commit().await.expect("release command blocker");
    };
    let (left, right, ()) = tokio::join!(left, right, release);
    let left = left.expect("left internal retirement");
    let right = right.expect("right internal retirement");
    assert!(left.retired && right.retired);
    assert_eq!(left.retired_from_sequence, right.retired_from_sequence);
    assert_eq!(
        usize::from(left.idempotent_replay) + usize::from(right.idempotent_replay),
        1
    );

    let ledger = sqlx::query!(
        "SELECT request_digest FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'retire_gate' AND command_scope = $2",
        &key,
        &command_scope,
    )
    .fetch_one(store.pool())
    .await
    .expect("read internal retirement receipt");
    assert_eq!(ledger.request_digest.as_deref().map(str::len), Some(64));
    let event_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM events \
         WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'retired' \
           AND payload ->> 'gate_id' = $2",
        run_id,
        &command_scope,
    )
    .fetch_one(store.pool())
    .await
    .expect("count internal retirement events");
    assert_eq!(event_count, 1);
}

async fn append_run_status(
    store: &PgCoreControlStore,
    run_id: Uuid,
    status: RunStatusPredicate,
    tag: &str,
) -> EventAppendOutcome {
    store
        .append_event(
            &request_id(tag),
            EventAppend {
                run_id,
                execution_attempt_id: None,
                event_type: "run_status".to_string(),
                event_name: Some("run_status".to_string()),
                node_id: None,
                payload: serde_json::json!({
                    "status": status.as_str(),
                    "lifecycle": {
                        "display_status": status.as_str(),
                        "display_label": status.as_str(),
                        "display_tone": "neutral",
                        "capabilities": {
                            "can_start": false,
                            "can_pause": false,
                            "can_resume": false,
                            "can_kill": false
                        },
                        "blocked_reason": null
                    }
                }),
            },
        )
        .await
        .expect("append run-status policy event")
}

async fn policy_sequences(pool: &PgPool, run_id: Uuid) -> (i64, i64) {
    athena_core_control_service::query_as_checked!(
        "SELECT policy.applied_sequence, head.available_sequence \
         FROM run_policy_state policy \
         JOIN run_event_heads head ON head.run_id = policy.run_id \
         WHERE policy.run_id = $1",
        run_id,
    )
    .fetch_one(pool)
    .await
    .expect("read run policy sequences")
}

async fn drain_policy(store: &PgCoreControlStore, run_id: Uuid) {
    timeout(Duration::from_secs(10), async {
        loop {
            let (applied, available) = policy_sequences(store.pool(), run_id).await;
            if applied == available {
                break;
            }
            // Evaluation is globally claimed. A concurrent poison fixture can
            // report its own deterministic error to this caller after settling
            // durably, so only the target Run's high-water mark decides when
            // this helper is complete.
            if let Err(error) = store.evaluate_next_policy_batch(512).await {
                eprintln!("policy evaluation: {error}");
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("policy evaluator caught up to run high-water mark");
}

async fn drain_poisoned_policy(store: &PgCoreControlStore, run_id: Uuid) {
    timeout(Duration::from_secs(10), async {
        loop {
            let (applied, available) = policy_sequences(store.pool(), run_id).await;
            if applied == available {
                break;
            }
            // Deterministic poison is reported to the worker after its durable
            // settlement commits. Other tests may concurrently contribute
            // global policy work, so target progress rather than one dequeue.
            if let Err(error) = store.evaluate_next_policy_batch(512).await {
                eprintln!("policy evaluation: {error}");
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("poisoned policy evaluator settled the target Run");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_evaluator_skips_a_locked_run_and_advances_another() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let locked_run_id = create_run(&store, &seed, default_plan()).await.run_id;
    let available_run_id = create_run(&store, &seed, default_plan()).await.run_id;

    let mut locked_policy = store.pool().begin().await.expect("lock policy cursor");
    let locked_applied_before = sqlx::query_scalar!(
        "SELECT applied_sequence FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
        locked_run_id,
    )
    .fetch_one(&mut *locked_policy)
    .await
    .expect("hold one Run's policy cursor");

    append_run_status(
        &store,
        locked_run_id,
        RunStatusPredicate::Running,
        "skip-locked-blocked-run",
    )
    .await;
    append_run_status(
        &store,
        available_run_id,
        RunStatusPredicate::Running,
        "skip-locked-available-run",
    )
    .await;
    // Other tests may legitimately leave unrelated policy work pending in the
    // shared disposable database. Put this pair first in the store's canonical
    // `(retry_after, head.updated_at, run_id)` ordering so this test proves the
    // intended locked-row skip instead of consuming another test's Run.
    sqlx::query!(
        "UPDATE run_event_heads SET updated_at = '-infinity'::timestamptz \
         WHERE run_id = ANY($1)",
        &[locked_run_id, available_run_id],
    )
    .execute(store.pool())
    .await
    .expect("prioritize the isolated SKIP LOCKED fixture");

    let (locked_applied, locked_available) = policy_sequences(store.pool(), locked_run_id).await;
    let (available_applied, available_sequence) =
        policy_sequences(store.pool(), available_run_id).await;
    assert_eq!(locked_applied, locked_applied_before);
    assert!(locked_applied < locked_available);
    assert!(available_applied < available_sequence);

    let evaluated = timeout(
        Duration::from_secs(5),
        store.evaluate_next_policy_batch(512),
    )
    .await
    .expect("an unrelated locked Run must not block policy evaluation")
    .expect("evaluate available Run")
    .expect("one unlocked Run is pending");
    assert_eq!(evaluated.run_id, available_run_id);
    assert_eq!(evaluated.through_sequence, available_sequence);
    assert_eq!(
        policy_sequences(store.pool(), available_run_id).await,
        (available_sequence, available_sequence)
    );
    assert_eq!(
        policy_sequences(store.pool(), locked_run_id).await,
        (locked_applied_before, locked_available),
        "the fenced Run must remain untouched"
    );

    locked_policy
        .rollback()
        .await
        .expect("release locked policy cursor");
    let resumed = store
        .evaluate_next_policy_batch(512)
        .await
        .expect("evaluate released Run")
        .expect("released Run remains pending");
    assert_eq!(resumed.run_id, locked_run_id);
    assert_eq!(
        policy_sequences(store.pool(), locked_run_id).await,
        (locked_available, locked_available)
    );
}

async fn seed_additional_private_transcript(
    pool: &PgPool,
    seed: &Seed,
    ordinal: i32,
    starter_preview: &str,
) -> Uuid {
    let transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, starter_preview, status, \
              pending_directive_count, model_route_id) \
         VALUES ($1, $2, $3, $4, $5, 'idle', 0, $6)",
        transcript_id,
        seed.session_id,
        seed.user_id,
        ordinal,
        starter_preview,
        seed.model_route_id,
    )
    .execute(pool)
    .await
    .expect("seed additional private transcript");
    transcript_id
}

#[tokio::test]
async fn immutable_runtime_gate_budget_zero_suppresses_backlog_and_rearms_after_audit() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(&store, &seed, default_plan()).await;
    let run_id = created.run_id;
    let gate = store
        .create_gate(
            &request_id("immutable-budget-create"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "immutable budget gate".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![hold_action()],
                budget: None,
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .expect("create immutable runtime gate")
        .gate;
    let create_audit_sequence: i64 = sqlx::query_scalar!(
        "SELECT run_sequence FROM events \
         WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'created' \
         ORDER BY run_sequence DESC LIMIT 1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read gate creation audit");
    assert_eq!(gate.active_from_sequence, create_audit_sequence + 1);

    let immutable_update = sqlx::query!(
        "UPDATE gates SET name = 'mutated definition' WHERE id = $1",
        gate.gate_id,
    )
    .execute(store.pool())
    .await
    .expect_err("database must reject immutable definition changes");
    assert!(
        immutable_update
            .to_string()
            .contains("gate definitions are immutable"),
        "unexpected immutable-definition error: {immutable_update}"
    );

    drain_policy(&store, run_id).await;
    for index in 0..3 {
        append_run_status(
            &store,
            run_id,
            RunStatusPredicate::Running,
            &format!("budget-backlog-{index}"),
        )
        .await;
    }
    let (applied, available) = policy_sequences(store.pool(), run_id).await;
    assert!(applied < available, "test must create evaluator backlog");
    let disabled = store
        .set_gate_budget(&request_id("budget-disable"), gate.gate_id, Some(0), None)
        .await
        .expect("budget zero must succeed while evaluation is behind")
        .gate;
    assert_eq!(disabled.budget, Some(0));
    // Other policy tests share this disposable database and may linearize an
    // evaluator transaction before this command acquires the run policy lock.
    // Firings committed before the command are valid; no queued match may fire
    // after the zero-budget command returns.
    let firing_count_at_disable: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM gate_firings WHERE gate_id = $1",
        gate.gate_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count firings at budget disable");
    drain_policy(&store, run_id).await;
    let firing_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM gate_firings WHERE gate_id = $1",
        gate.gate_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count suppressed backlog firings");
    assert_eq!(firing_count, firing_count_at_disable);
    assert!(store
        .list_gates(run_id, GateListFilter::ActiveOnly)
        .await
        .expect("list active gates")
        .is_empty());
    assert_eq!(
        store
            .list_gates(run_id, GateListFilter::NonRetired)
            .await
            .expect("list non-retired gates")
            .len(),
        1
    );

    let rearmed = store
        .set_gate_budget(&request_id("budget-rearm"), gate.gate_id, Some(2), None)
        .await
        .expect("rearm caught-up gate")
        .gate;
    let rearm_audit_sequence: i64 = sqlx::query_scalar!(
        "SELECT run_sequence FROM events \
         WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'budget_set' \
         ORDER BY run_sequence DESC LIMIT 1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read budget audit");
    assert_eq!(rearmed.active_from_sequence, rearm_audit_sequence + 1);
    drain_policy(&store, run_id).await;
    let first = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "budget-rearmed-first",
    )
    .await;
    let second = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "budget-rearmed-second",
    )
    .await;
    drain_policy(&store, run_id).await;

    let first_page = store
        .list_gate_firings(gate.gate_id, None, 1)
        .await
        .expect("list first firing page");
    assert!(first_page.has_more);
    assert_eq!(first_page.firings.len(), 1);
    assert_eq!(
        first_page.firings[0].trigger_event.id, second.event.id,
        "history is newest first"
    );
    let second_page = store
        .list_gate_firings(gate.gate_id, first_page.next_before_sequence, 1)
        .await
        .expect("list second firing page");
    assert_eq!(second_page.has_more, firing_count_at_disable > 0);
    assert_eq!(second_page.firings.len(), 1);
    assert_eq!(second_page.firings[0].trigger_event.id, first.event.id);
    assert_eq!(
        second_page.firings[0].actions[0].action,
        GateActionKind::Hold
    );
}

#[tokio::test]
async fn runtime_lazy_gate_seeds_a_session_backed_run_only_at_gate_admission() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut command = prepared_run(&seed, default_plan());
    command.launch_transcript_id = None;
    command.gates = Vec::new();
    let created = store
        .create_prepared_run(&request_id("runtime-lazy-seed-run"), command)
        .await
        .expect("create session-backed run without an initial lazy gate");
    let run_id = created.run_id;

    let seed_count_before: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM run_wake_transcript_seeds WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count wake seeds before runtime gate admission");
    assert_eq!(seed_count_before, 0);

    let missing_seed = store
        .create_gate(
            &request_id("runtime-lazy-missing-seed"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "runtime lazy missing seed".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![lazy_wake_action(
                    "Create a private transcript.",
                    WakeAgentMode::NewOnce,
                )],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: Some(seed.model_route_id),
                wake_transcript_seed: None,
            },
        )
        .await
        .expect_err("lazy runtime gate without an existing or supplied seed must fail");
    assert!(
        matches!(missing_seed, StoreError::Validation(message) if message.contains("transcript construction context"))
    );

    let persisted_gate_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM gates WHERE run_id = $1 AND source = 'runtime'",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count runtime gates after rejected admission");
    let seed_count_after_rejection: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM run_wake_transcript_seeds WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count wake seeds after rejected admission");
    assert_eq!(persisted_gate_count, 0);
    assert_eq!(seed_count_after_rejection, 0);

    let runtime_gate_route = seed_model_route(
        store.pool(),
        seed.team_id,
        "openai_responses",
        "gpt-runtime-gate-admission",
    )
    .await;
    let admitted = store
        .create_gate(
            &request_id("runtime-lazy-with-seed"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "runtime lazy with seed".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![lazy_wake_action(
                    "Create a private transcript.",
                    WakeAgentMode::NewOnce,
                )],
                budget: Some(2),
                input_schema: None,
                lazy_wake_model_route_id: Some(runtime_gate_route.model_route_id),
                wake_transcript_seed: Some(RunWakeTranscriptSeed { controller: None }),
            },
        )
        .await
        .expect("runtime lazy gate with a constructible seed must be admitted")
        .gate;
    assert_eq!(admitted.wake_target_mode, Some(GateWakeTargetMode::NewOnce));

    let persisted_seed = sqlx::query_scalar!(
        "SELECT principal_user_id \
             FROM run_wake_transcript_seeds WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read runtime-admitted wake seed");
    assert_eq!(persisted_seed, seed.user_id);
    let persisted_route = sqlx::query_scalar!(
        "SELECT model_route_id FROM gate_wake_targets WHERE gate_id = $1",
        admitted.gate_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read runtime-admitted wake route");
    assert_eq!(persisted_route, Some(runtime_gate_route.model_route_id));

    let reused = store
        .create_gate(
            &request_id("runtime-lazy-reuse-seed"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "runtime lazy reuse seed".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![lazy_wake_action(
                    "Create another private transcript.",
                    WakeAgentMode::NewEach,
                )],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: Some(runtime_gate_route.model_route_id),
                wake_transcript_seed: None,
            },
        )
        .await
        .expect("an existing immutable run seed admits a later lazy gate")
        .gate;
    assert_eq!(reused.wake_target_mode, Some(GateWakeTargetMode::NewEach));
    let persisted_seed_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM run_wake_transcript_seeds WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count immutable wake seed after reuse");
    assert_eq!(persisted_seed_count, 1);
}

#[tokio::test]
async fn exact_runtime_wake_target_is_validated_and_publicly_inspectable() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(&store, &seed, default_plan()).await;
    let run_id = created.run_id;
    let lazy_seed_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM run_wake_transcript_seeds WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count lazy wake seeds for a run without lazy gates");
    assert_eq!(lazy_seed_count, 0);
    let missing = Uuid::new_v4();
    let error = store
        .create_gate(
            &request_id("exact-target-missing"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "missing exact target".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![exact_wake_action("Inspect this run.", missing)],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .expect_err("invalid exact target must fail admission");
    assert!(matches!(error, StoreError::Validation(_)));

    let gate = store
        .create_gate(
            &request_id("exact-target-valid"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "valid exact target".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![exact_wake_action("Inspect this run.", seed.transcript_id)],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .expect("valid exact target")
        .gate;
    assert_wake_target_projection(&gate, "Inspect this run.", Some(seed.transcript_id));
    let inspected = store
        .get_gate(gate.gate_id)
        .await
        .expect("inspect exact target");
    assert_wake_target_projection(&inspected, "Inspect this run.", Some(seed.transcript_id));
    let listed = store
        .list_gates(run_id, GateListFilter::All)
        .await
        .expect("list exact target");
    assert_wake_target_projection(&listed[0], "Inspect this run.", Some(seed.transcript_id));
    assert_eq!(gate.wake_target_mode, Some(GateWakeTargetMode::Exact));
    assert_eq!(gate.actions[0].wake_agent_mode(), None);
    let private_target: (String, Option<Uuid>) = athena_core_control_service::query_as_checked!(
        "SELECT mode, transcript_id FROM gate_wake_targets \
             WHERE gate_id = $1 AND action_index = 0",
        gate.gate_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read private exact target");
    assert_eq!(
        private_target,
        ("exact".to_string(), Some(seed.transcript_id))
    );
    let replacement =
        seed_additional_private_transcript(store.pool(), &seed, 2, "replacement").await;
    let mutation_error = sqlx::query!(
        "UPDATE gate_wake_targets SET transcript_id = $2 \
         WHERE gate_id = $1 AND action_index = 0",
        gate.gate_id,
        replacement,
    )
    .execute(store.pool())
    .await
    .expect_err("exact target identity must remain immutable");
    assert!(
        mutation_error
            .to_string()
            .contains("wake targets are immutable"),
        "unexpected immutable-target error: {mutation_error}"
    );
}

#[tokio::test]
async fn finite_budget_exhausts_while_null_budget_keeps_firing() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;

    let finite = profile_gate(
        "finite budget",
        run_status_predicate(RunStatusPredicate::Running),
        vec![hold_action()],
        Some(2),
        Vec::new(),
    );
    let (finite_run_id, finite_gate) =
        create_profile_gate_run(&store, &seed, "finite-budget-run", finite).await;
    let finite_triggers = [
        append_run_status(
            &store,
            finite_run_id,
            RunStatusPredicate::Running,
            "finite-budget-first",
        )
        .await,
        append_run_status(
            &store,
            finite_run_id,
            RunStatusPredicate::Running,
            "finite-budget-second",
        )
        .await,
        append_run_status(
            &store,
            finite_run_id,
            RunStatusPredicate::Running,
            "finite-budget-third",
        )
        .await,
    ];
    drain_policy(&store, finite_run_id).await;

    let finite_firings: Vec<(i64, Option<i64>, Option<i64>)> =
        athena_core_control_service::query_as_checked!(
            "SELECT trigger_run_sequence, budget_before, budget_after \
             FROM gate_firings \
             WHERE gate_id = $1 \
             ORDER BY trigger_run_sequence",
            finite_gate.gate_id,
        )
        .fetch_all(store.pool())
        .await
        .expect("read finite-budget firings");
    assert_eq!(
        finite_firings,
        vec![
            (finite_triggers[0].event.run_sequence, Some(2), Some(1)),
            (finite_triggers[1].event.run_sequence, Some(1), Some(0)),
        ]
    );
    assert!(
        finite_firings
            .iter()
            .all(|(sequence, _, _)| *sequence != finite_triggers[2].event.run_sequence),
        "the third matching event must not fire an exhausted gate"
    );
    assert_eq!(
        store
            .get_gate(finite_gate.gate_id)
            .await
            .expect("read exhausted gate")
            .budget,
        Some(0)
    );

    let unlimited = profile_gate(
        "unlimited budget",
        run_status_predicate(RunStatusPredicate::Running),
        vec![hold_action()],
        None,
        Vec::new(),
    );
    let (unlimited_run_id, unlimited_gate) =
        create_profile_gate_run(&store, &seed, "unlimited-budget-run", unlimited).await;
    let unlimited_triggers = [
        append_run_status(
            &store,
            unlimited_run_id,
            RunStatusPredicate::Running,
            "unlimited-budget-first",
        )
        .await,
        append_run_status(
            &store,
            unlimited_run_id,
            RunStatusPredicate::Running,
            "unlimited-budget-second",
        )
        .await,
        append_run_status(
            &store,
            unlimited_run_id,
            RunStatusPredicate::Running,
            "unlimited-budget-third",
        )
        .await,
    ];
    drain_policy(&store, unlimited_run_id).await;

    let unlimited_firings: Vec<(i64, Option<i64>, Option<i64>)> =
        athena_core_control_service::query_as_checked!(
            "SELECT trigger_run_sequence, budget_before, budget_after \
             FROM gate_firings \
             WHERE gate_id = $1 \
             ORDER BY trigger_run_sequence",
            unlimited_gate.gate_id,
        )
        .fetch_all(store.pool())
        .await
        .expect("read unlimited-budget firings");
    assert_eq!(
        unlimited_firings,
        unlimited_triggers
            .iter()
            .map(|trigger| (trigger.event.run_sequence, None, None))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        store
            .get_gate(unlimited_gate.gate_id)
            .await
            .expect("read unlimited gate")
            .budget,
        None
    );
}

#[tokio::test]
async fn gate_retirement_is_inactive_from_audit_sequence_plus_one() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let created = create_run(&store, &seed, default_plan()).await;
    let run_id = created.run_id;
    let gate = store
        .create_gate(
            &request_id("retirement-create"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "retirement boundary".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![hold_action()],
                budget: None,
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .expect("create runtime gate")
        .gate;
    drain_policy(&store, run_id).await;

    let before_retirement = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "retirement-before",
    )
    .await;
    drain_policy(&store, run_id).await;
    let (applied_before_retirement, producer_sequence) =
        policy_sequences(store.pool(), run_id).await;
    assert_eq!(applied_before_retirement, producer_sequence);

    let retired = store
        .retire_gate(&request_id("retirement-command"), gate.gate_id, None)
        .await
        .expect("retire gate");
    assert!(retired.retired);
    let audit_sequence: i64 = sqlx::query_scalar!(
        "SELECT run_sequence \
         FROM events \
         WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'retired' \
         ORDER BY run_sequence DESC \
         LIMIT 1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read retirement audit sequence");
    assert_eq!(audit_sequence, producer_sequence + 1);
    assert_eq!(retired.retired_from_sequence, Some(audit_sequence + 1));
    let stored_retirement: Option<i64> = sqlx::query_scalar!(
        "SELECT retired_from_sequence FROM gates WHERE id = $1",
        gate.gate_id
    )
    .fetch_one(store.pool())
    .await
    .expect("read retired gate");
    assert_eq!(stored_retirement, Some(audit_sequence + 1));
    assert!(
        store
            .list_gates(run_id, GateListFilter::ActiveOnly)
            .await
            .expect("list active gates after retirement")
            .is_empty(),
        "active_only excludes permanently retired gates"
    );
    assert!(
        store
            .list_gates(run_id, GateListFilter::NonRetired)
            .await
            .expect("list non-retired gates after retirement")
            .is_empty(),
        "non-retired excludes permanently retired gates"
    );

    let after_retirement = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "retirement-after",
    )
    .await;
    assert!(after_retirement.event.run_sequence >= audit_sequence + 1);
    drain_policy(&store, run_id).await;

    let firings: Vec<(i64, i64)> = athena_core_control_service::query_as_checked!(
        "SELECT trigger_event_id, trigger_run_sequence \
         FROM gate_firings \
         WHERE gate_id = $1 \
         ORDER BY trigger_run_sequence",
        gate.gate_id,
    )
    .fetch_all(store.pool())
    .await
    .expect("read retirement-boundary firings");
    assert_eq!(
        firings,
        vec![(
            before_retirement.event.id,
            before_retirement.event.run_sequence
        )]
    );
    assert_ne!(firings[0].0, after_retirement.event.id);
}

#[tokio::test]
async fn exact_launch_wake_seed_rejects_preflight_race_before_run_admission() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let preflight_seed = RunWakeTranscriptSeed { controller: None };
    let controller =
        SessionControllerProvenance::new(Uuid::new_v4(), "racing-controller").expect("controller");
    sqlx::query!(
        "UPDATE session_transcripts \
         SET approval_mode = 'ask', controller_run_id = $2, controller_node_id = $3 \
         WHERE id = $1",
        seed.transcript_id,
        controller.run_id(),
        controller.node_id(),
    )
    .execute(store.pool())
    .await
    .expect("mutate exact transcript after browser preflight");
    let gate = profile_gate(
        "racing transcript wake",
        run_status_predicate(RunStatusPredicate::Running),
        vec![wake_action("Reject stale private construction state.")],
        None,
        vec![PreparedRunWakeTarget {
            action_index: 0,
            mode: GateWakeTargetMode::NewEach,
            transcript_id: None,
            model_route_id: Some(seed.model_route_id),
        }],
    );
    let mut command = preparing_run(&seed);
    command.wake_transcript_seed = Some(preflight_seed);
    command.gates = vec![gate];
    let error = store
        .create_preparing_run(&request_id("racing-exact-transcript-seed"), command)
        .await
        .expect_err("reservation must reject stale exact-transcript preflight state");
    assert!(
        matches!(error, StoreError::Conflict(message) if message == "launch transcript construction state changed before run admission")
    );
    let run_count = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM runs WHERE lab_id = $1",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count Runs after rejected exact-transcript admission");
    assert_eq!(run_count, 0);
}

#[tokio::test]
async fn wake_approval_is_per_action_and_reusing_an_agent_preserves_its_current_policy() {
    use athena_core_control::AgentApprovalMode;
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    sqlx::query!(
        "UPDATE session_transcripts SET approval_mode = 'skip' WHERE id = $1",
        seed.transcript_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    let mut command = prepared_run(&seed, default_plan());
    command.gates = [
        (
            "ask",
            GateWakeTargetMode::NewEach,
            Some(AgentApprovalMode::Ask),
        ),
        (
            "edits",
            GateWakeTargetMode::NewEach,
            Some(AgentApprovalMode::Edits),
        ),
        (
            "skip",
            GateWakeTargetMode::NewEach,
            Some(AgentApprovalMode::Skip),
        ),
        ("once", GateWakeTargetMode::NewOnce, None),
    ]
    .into_iter()
    .map(|(name, mode, approval_mode)| {
        let mut action = wake_action("Inspect with the selected permissions.");
        if let GateActionDefinition::Wake { action_params } = &mut action {
            action_params.approval_mode = approval_mode;
        }
        profile_gate(
            name,
            run_status_predicate(RunStatusPredicate::Running),
            vec![action],
            Some(2),
            vec![PreparedRunWakeTarget {
                action_index: 0,
                mode,
                transcript_id: None,
                model_route_id: Some(seed.model_route_id),
            }],
        )
    })
    .collect();
    let run_id = store
        .create_prepared_run(&request_id("wake-policies"), command)
        .await
        .unwrap()
        .run_id;
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "wake-policies-first",
    )
    .await;
    drain_policy(&store, run_id).await;
    let once_id = sqlx::query_scalar!(
        "SELECT target.transcript_id FROM gate_wake_targets target JOIN gates gate ON gate.id = target.gate_id WHERE gate.run_id = $1 AND gate.name = 'once'",
        run_id,
    ).fetch_one(store.pool()).await.unwrap().unwrap();
    let initial = sqlx::query_scalar!(
        "SELECT approval_mode FROM session_transcripts WHERE id = $1",
        once_id
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(
        initial, "edits",
        "the default does not inherit the launching Agent's skip mode"
    );
    sqlx::query!(
        "UPDATE session_transcripts SET approval_mode = 'ask' WHERE id = $1",
        once_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "wake-policies-second",
    )
    .await;
    drain_policy(&store, run_id).await;
    let deliveries = sqlx::query!(
        "SELECT gate.name, transcript.id, transcript.approval_mode FROM gates gate JOIN gate_firings firing ON firing.gate_id = gate.id JOIN session_directives directive ON directive.source_gate_firing_id = firing.id JOIN session_transcripts transcript ON transcript.id = directive.transcript_id WHERE gate.run_id = $1 ORDER BY gate.name, firing.trigger_run_sequence",
        run_id,
    ).fetch_all(store.pool()).await.unwrap();
    assert_eq!(deliveries.len(), 8);
    for row in deliveries {
        if row.name == "once" {
            assert_eq!(row.id, once_id);
            assert_eq!(
                row.approval_mode, "ask",
                "reusing a target must not reapply creation policy"
            );
        } else {
            assert_eq!(row.approval_mode, row.name);
        }
    }
}

#[tokio::test]
async fn controller_lazy_wake_creates_one_hidden_transcript_per_distinct_firing() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let controller =
        SessionControllerProvenance::new(Uuid::new_v4(), "wake-controller").expect("controller");
    sqlx::query!(
        "UPDATE session_transcripts \
         SET approval_mode = 'ask', controller_run_id = $2, controller_node_id = $3 \
         WHERE id = $1",
        seed.transcript_id,
        controller.run_id(),
        controller.node_id(),
    )
    .execute(store.pool())
    .await
    .expect("set launch transcript approval mode");
    let gate = profile_gate(
        "fresh transcript wake",
        run_status_predicate(RunStatusPredicate::Running),
        vec![{
            let mut action = wake_action("Inspect this distinct firing.");
            if let GateActionDefinition::Wake { action_params } = &mut action {
                action_params.approval_mode = Some(athena_core_control::AgentApprovalMode::Ask);
            }
            action
        }],
        None,
        vec![PreparedRunWakeTarget {
            action_index: 0,
            mode: GateWakeTargetMode::NewEach,
            transcript_id: None,
            model_route_id: Some(seed.model_route_id),
        }],
    );
    let mut command = prepared_run(&seed, default_plan());
    command.wake_transcript_seed = Some(RunWakeTranscriptSeed {
        controller: Some(controller.clone()),
    });
    command.gates = vec![gate];
    let created = store
        .create_prepared_run(&request_id("fresh-transcript-wake-run"), command)
        .await
        .expect("admit matching full exact-transcript preflight seed");
    let run_id = created.run_id;
    let gate = store
        .list_gates(run_id, GateListFilter::All)
        .await
        .expect("list fresh transcript wake gate")
        .pop()
        .expect("fresh transcript wake gate exists");
    let captured_seed: (Option<Uuid>, Option<String>) =
        athena_core_control_service::query_as_checked!(
            "SELECT controller_run_id, controller_node_id \
         FROM run_wake_transcript_seeds WHERE run_id = $1",
            run_id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read immutable run wake transcript seed");
    assert_eq!(
        captured_seed,
        (
            Some(controller.run_id()),
            Some(controller.node_id().to_string()),
        )
    );
    let replacement_route = seed_model_route(
        store.pool(),
        seed.team_id,
        "openai_responses",
        "gpt-after-admission",
    )
    .await;
    sqlx::query!(
        "UPDATE session_transcripts \
         SET model_route_id = $2, approval_mode = 'skip', \
             controller_run_id = NULL, controller_node_id = NULL \
         WHERE id = $1",
        seed.transcript_id,
        replacement_route.model_route_id,
    )
    .execute(store.pool())
    .await
    .expect("mutate launch transcript after seed admission");
    let initial_transcript_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count initial private transcripts");

    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "fresh-transcript-first",
    )
    .await;
    append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "fresh-transcript-second",
    )
    .await;
    drain_policy(&store, run_id).await;

    let deliveries: Vec<(
        Uuid,
        Uuid,
        Uuid,
        i64,
        Uuid,
        String,
        Option<Uuid>,
        Option<String>,
        bool,
    )> = athena_core_control_service::query_as_checked!(
        "SELECT firing.id, directive.id, directive.transcript_id, \
                    firing.trigger_run_sequence, transcript.model_route_id, \
                    transcript.approval_mode, transcript.controller_run_id, \
                    transcript.controller_node_id, transcript.visible \
             FROM gate_firings firing \
             JOIN session_directives directive \
               ON directive.source_gate_firing_id = firing.id \
             JOIN session_transcripts transcript ON transcript.id = directive.transcript_id \
             WHERE firing.gate_id = $1 \
             ORDER BY firing.trigger_run_sequence",
        gate.gate_id,
    )
    .fetch_all(store.pool())
    .await
    .expect("read fresh-transcript deliveries");
    assert_eq!(deliveries.len(), 2);
    assert_ne!(deliveries[0].0, deliveries[1].0);
    assert_ne!(deliveries[0].2, deliveries[1].2);
    assert_ne!(deliveries[0].2, seed.transcript_id);
    assert_ne!(deliveries[1].2, seed.transcript_id);
    assert_eq!(
        store
            .get_gate(gate.gate_id)
            .await
            .unwrap()
            .wake_target_agent_id,
        None
    );
    let history = store
        .list_gate_firings(gate.gate_id, None, 10)
        .await
        .unwrap();
    for firing in &history.firings {
        let delivered = deliveries
            .iter()
            .find(|delivery| delivery.0 == firing.firing_id)
            .unwrap();
        assert_eq!(
            firing.actions[0].result["agent_id"],
            serde_json::json!(delivered.2)
        );
    }
    assert_eq!(deliveries[0].4, seed.model_route_id);
    assert_eq!(deliveries[1].4, seed.model_route_id);
    assert_eq!(&deliveries[0].5, "ask");
    assert_eq!(&deliveries[1].5, "ask");
    assert_eq!(deliveries[0].6, Some(controller.run_id()));
    assert_eq!(deliveries[1].6, Some(controller.run_id()));
    assert_eq!(deliveries[0].7.as_deref(), Some(controller.node_id()));
    assert_eq!(deliveries[1].7.as_deref(), Some(controller.node_id()));
    assert!(!deliveries[0].8);
    assert!(!deliveries[1].8);

    let transcript_count_after_firings: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count fresh private transcripts");
    assert_eq!(transcript_count_after_firings, initial_transcript_count + 2);

    let rewind_to = deliveries[0].3 - 1;
    sqlx::query!(
        "UPDATE run_policy_state \
         SET applied_sequence = $2, retry_count = 0, retry_after = NULL, \
             last_error = NULL, last_error_at = NULL \
         WHERE run_id = $1",
        run_id,
        rewind_to,
    )
    .execute(store.pool())
    .await
    .expect("rewind evaluator cursor for idempotency replay");
    sqlx::query!(
        "UPDATE run_event_heads \
         SET policy_pending = true \
         WHERE run_id = $1",
        run_id,
    )
    .execute(store.pool())
    .await
    .expect("mark rewound policy as pending");
    drain_policy(&store, run_id).await;

    let delivery_count_after_replay: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_directives directive \
         JOIN gate_firings firing \
           ON firing.id = directive.source_gate_firing_id \
         WHERE firing.gate_id = $1",
        gate.gate_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count deliveries after firing replay");
    let transcript_count_after_replay: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count transcripts after firing replay");
    assert_eq!(delivery_count_after_replay, 2);
    assert_eq!(
        transcript_count_after_replay,
        transcript_count_after_firings
    );
}

#[tokio::test]
async fn new_once_creates_one_visible_private_transcript_on_first_firing_and_reuses_it() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    sqlx::query!(
        "DELETE FROM session_transcript_runtime_claims WHERE transcript_id = $1",
        seed.transcript_id,
    )
    .execute(store.pool())
    .await
    .expect("delete seeded transcript claim");
    sqlx::query!(
        "DELETE FROM session_transcripts WHERE id = $1",
        seed.transcript_id,
    )
    .execute(store.pool())
    .await
    .expect("start with a zero-transcript session");

    let gate = profile_gate(
        "first transcript wake",
        run_status_predicate(RunStatusPredicate::Running),
        vec![wake_action("Create the first private agent.")],
        Some(2),
        vec![PreparedRunWakeTarget {
            action_index: 0,
            mode: GateWakeTargetMode::NewOnce,
            transcript_id: None,
            model_route_id: Some(seed.model_route_id),
        }],
    );
    let mut command = prepared_run(&seed, default_plan());
    command.launch_transcript_id = None;
    command.wake_transcript_seed = Some(RunWakeTranscriptSeed { controller: None });
    command.gates = vec![gate];
    let created = store
        .create_prepared_run(&request_id("zero-transcript-wake"), command)
        .await
        .expect("admit run without creating a transcript");
    let run_id = created.run_id;
    let gate = store
        .list_gates(run_id, GateListFilter::All)
        .await
        .expect("list zero-transcript wake gate")
        .pop()
        .expect("zero-transcript wake gate exists");
    assert_wake_target_projection(&gate, "Create the first private agent.", None);

    let transcript_count_at_admission: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count transcripts at run admission");
    assert_eq!(transcript_count_at_admission, 0);

    let first_trigger = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "zero-transcript-wake-first",
    )
    .await;
    let second_trigger = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "zero-transcript-wake-second",
    )
    .await;
    drain_policy(&store, run_id).await;

    let deliveries: Vec<(Uuid, Uuid, Uuid)> = athena_core_control_service::query_as_checked!(
        "SELECT firing.id, transcript.id, transcript.model_route_id \
             FROM session_transcripts transcript \
             JOIN session_directives directive ON directive.transcript_id = transcript.id \
             JOIN gate_firings firing ON firing.id = directive.source_gate_firing_id \
             WHERE firing.gate_id = $1 \
             ORDER BY firing.trigger_run_sequence",
        gate.gate_id,
    )
    .fetch_all(store.pool())
    .await
    .expect("read both new-once deliveries");
    assert_eq!(deliveries.len(), 2);
    assert_ne!(deliveries[0].0, deliveries[1].0);
    assert_eq!(deliveries[0].1, deliveries[1].1);
    assert_eq!(deliveries[0].2, seed.model_route_id);
    assert_eq!(deliveries[1].2, seed.model_route_id);
    let transcript_id = deliveries[0].1;
    let resolved_gate = store.get_gate(gate.gate_id).await.unwrap();
    assert_wake_target_projection(
        &resolved_gate,
        "Create the first private agent.",
        Some(transcript_id),
    );
    let history = store
        .list_gate_firings(gate.gate_id, None, 10)
        .await
        .unwrap();
    for firing in history.firings {
        assert_eq!(
            firing.actions[0].result["agent_id"],
            serde_json::json!(transcript_id)
        );
    }
    assert_ne!(transcript_id, seed.transcript_id);
    let transcript = sqlx::query!(
        "SELECT visible, controller_run_id, controller_node_id \
         FROM session_transcripts WHERE id = $1",
        transcript_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read new-once transcript visibility");
    assert!(transcript.visible);
    assert_eq!(transcript.controller_run_id, None);
    assert_eq!(transcript.controller_node_id, None);

    let trigger_event_ids: Vec<i64> = sqlx::query_scalar!(
        "SELECT trigger_event_id \
         FROM gate_firings \
         WHERE gate_id = $1 \
         ORDER BY trigger_run_sequence",
        gate.gate_id,
    )
    .fetch_all(store.pool())
    .await
    .expect("read distinct new-once triggering events");
    assert_eq!(
        trigger_event_ids,
        vec![first_trigger.event.id, second_trigger.event.id]
    );
    let resolved_target: (Option<Uuid>, bool) = athena_core_control_service::query_as_checked!(
        "SELECT transcript_id AS \"transcript_id?\", target_resolved \
             FROM gate_wake_targets \
             WHERE gate_id = $1 AND action_index = 0",
        gate.gate_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read resolved new-once target");
    assert_eq!(resolved_target, (Some(transcript_id), true));

    let transcript_count_after_firing: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count transcripts after first wake");
    let event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_events \
         WHERE transcript_id = $1 AND kind = 'run_wake'",
        transcript_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count first-transcript wake events");
    assert_eq!(transcript_count_after_firing, 1);
    assert_eq!(event_count, 2);
}

#[tokio::test]
async fn initial_lazy_wake_without_a_constructible_seed_is_rejected() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let gate = profile_gate(
        "missing model wake",
        run_status_predicate(RunStatusPredicate::Running),
        vec![wake_action("Attempt a private agent.")],
        Some(1),
        vec![PreparedRunWakeTarget {
            action_index: 0,
            mode: GateWakeTargetMode::NewOnce,
            transcript_id: None,
            model_route_id: Some(seed.model_route_id),
        }],
    );
    let mut command = prepared_run(&seed, default_plan());
    command.launch_transcript_id = None;
    command.wake_transcript_seed = None;
    command.gates = vec![gate];
    let error = store
        .create_prepared_run(&request_id("missing-wake-seed"), command)
        .await
        .expect_err("initial lazy wake without a seed must fail run admission");
    assert!(
        matches!(error, StoreError::Validation(message) if message.contains("transcript construction context"))
    );
}

#[tokio::test]
async fn exact_wake_uses_only_the_named_active_private_transcript() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let alternate_transcript_id =
        seed_additional_private_transcript(store.pool(), &seed, 2, "alternate").await;

    let gate = profile_gate(
        "exact transcript wake",
        run_status_predicate(RunStatusPredicate::Running),
        vec![wake_action("Wake only the named transcript.")],
        Some(2),
        vec![PreparedRunWakeTarget {
            action_index: 0,
            mode: GateWakeTargetMode::Exact,
            transcript_id: Some(seed.transcript_id),
            model_route_id: None,
        }],
    );
    let (run_id, gate) =
        create_profile_gate_run(&store, &seed, "exact-transcript-wake-run", gate).await;
    let transcript_count_before: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count exact-target transcripts before firing");

    let first_trigger = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "exact-transcript-first",
    )
    .await;
    drain_policy(&store, run_id).await;
    let first_delivery_transcript: Uuid = sqlx::query_scalar!(
        "SELECT directive.transcript_id \
         FROM session_directives directive \
         JOIN gate_firings firing \
           ON firing.id = directive.source_gate_firing_id \
         WHERE firing.gate_id = $1 AND firing.trigger_event_id = $2",
        gate.gate_id,
        first_trigger.event.id,
    )
    .fetch_one(store.pool())
    .await
    .expect("read exact wake delivery");
    assert_eq!(first_delivery_transcript, seed.transcript_id);
    let history = store
        .list_gate_firings(gate.gate_id, None, 10)
        .await
        .unwrap();
    assert_eq!(
        history.firings[0].actions[0].result["agent_id"],
        serde_json::json!(seed.transcript_id)
    );

    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id,
    )
    .execute(store.pool())
    .await
    .expect("end the named exact transcript");
    let second_trigger = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "exact-transcript-second",
    )
    .await;
    drain_policy(&store, run_id).await;

    let (second_firing_id, second_budget_before, second_budget_after, second_status, second_result): (
        Uuid,
        Option<i64>,
        Option<i64>,
        String,
        serde_json::Value,
    ) =
        athena_core_control_service::query_as_checked!(
            "SELECT firing.id, firing.budget_before, firing.budget_after, \
                    action.status, action.result \
             FROM gate_firing_actions action \
             JOIN gate_firings firing ON firing.id = action.gate_firing_id \
             WHERE firing.gate_id = $1 AND firing.trigger_event_id = $2",
            gate.gate_id,
            second_trigger.event.id,
        )
        .fetch_one(store.pool())
        .await
        .expect("read unavailable exact-target action");
    assert_eq!(second_budget_before, Some(1));
    assert_eq!(second_budget_after, Some(0));
    assert_eq!(second_status, "skipped");
    assert_eq!(
        second_result,
        serde_json::json!({"reason": "transcript_unavailable"})
    );
    assert_eq!(
        store
            .get_gate(gate.gate_id)
            .await
            .expect("read exhausted exact-target gate")
            .budget,
        Some(0)
    );

    let delivered_transcripts: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT directive.transcript_id \
         FROM session_directives directive \
         JOIN gate_firings firing \
           ON firing.id = directive.source_gate_firing_id \
         WHERE firing.gate_id = $1 \
         ORDER BY firing.trigger_run_sequence",
        gate.gate_id,
    )
    .fetch_all(store.pool())
    .await
    .expect("read all exact-target deliveries");
    let transcript_count_after: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count exact-target transcripts after firing");
    let skipped_run_wake_events: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_events \
         WHERE kind = 'run_wake' AND payload ->> 'gate_firing_id' = $1",
        second_firing_id.to_string(),
    )
    .fetch_one(store.pool())
    .await
    .expect("count session events for skipped exact wake");
    let skipped_directives: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_directives \
         WHERE source_gate_firing_id = $1",
        second_firing_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count directives for skipped exact wake");
    assert_eq!(delivered_transcripts, vec![seed.transcript_id]);
    assert!(!delivered_transcripts.contains(&alternate_transcript_id));
    assert_eq!(transcript_count_after, transcript_count_before);
    assert_eq!(skipped_run_wake_events, 0);
    assert_eq!(skipped_directives, 0);
}

#[tokio::test]
async fn sessionless_wake_gates_fire_as_audited_no_ops_without_private_state() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let session_count_before: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM athena_sessions WHERE lab_id = $1",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count lab sessions before sessionless admission");
    let transcript_count_before: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE session.lab_id = $1 AND transcript.user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count private transcripts before sessionless admission");
    let mut command = prepared_run(&seed, default_plan());
    command.launch_source = published_ref_launch_source();
    command.root_selection_fence = None;
    replace_prepared_test_plan(&mut command, default_plan());
    command.launch_session_id = None;
    command.launch_transcript_id = None;
    command.gates = vec![
        profile_gate(
            "sessionless exact",
            run_status_predicate(RunStatusPredicate::Running),
            vec![wake_action("Inspect this sessionless run exactly.")],
            Some(1),
            vec![PreparedRunWakeTarget {
                action_index: 0,
                mode: GateWakeTargetMode::Exact,
                transcript_id: Some(seed.transcript_id),
                model_route_id: None,
            }],
        ),
        profile_gate(
            "sessionless new once",
            run_status_predicate(RunStatusPredicate::Running),
            vec![wake_action("Inspect this sessionless run once.")],
            Some(1),
            vec![PreparedRunWakeTarget {
                action_index: 0,
                mode: GateWakeTargetMode::NewOnce,
                transcript_id: None,
                model_route_id: None,
            }],
        ),
        profile_gate(
            "sessionless new each",
            run_status_predicate(RunStatusPredicate::Running),
            vec![wake_action("Inspect each sessionless firing.")],
            Some(1),
            vec![PreparedRunWakeTarget {
                action_index: 0,
                mode: GateWakeTargetMode::NewEach,
                transcript_id: None,
                model_route_id: None,
            }],
        ),
    ];
    command.wake_transcript_seed = None;
    let created = store
        .create_prepared_run(&request_id("sessionless-new-wake-run"), command)
        .await
        .expect("sessionless wake policy must be admitted");
    let run_id = created.run_id;
    assert_eq!(
        store
            .get_run_browser_inspection(created.run_id)
            .await
            .unwrap()
            .overview
            .summary
            .launch_session_id,
        None
    );

    let runtime_new_each = store
        .create_gate(
            &request_id("sessionless-runtime-wake-gate"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "sessionless runtime new each".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![lazy_wake_action(
                    "Inspect this runtime firing.",
                    WakeAgentMode::NewEach,
                )],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .expect("runtime lazy wake gate must be admitted without a session")
        .gate;
    assert_eq!(
        runtime_new_each.wake_target_mode,
        Some(GateWakeTargetMode::NewEach)
    );
    let runtime_new_once = store
        .create_gate(
            &request_id("sessionless-runtime-new-once-gate"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "sessionless runtime new once".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![lazy_wake_action(
                    "Inspect this runtime gate once.",
                    WakeAgentMode::NewOnce,
                )],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .expect("runtime new-once gate must be admitted without a session")
        .gate;
    let runtime_exact = store
        .create_gate(
            &request_id("sessionless-runtime-exact-gate"),
            GateCreate {
                run_id,
                created_by: Some(seed.user_id),
                name: "sessionless runtime exact".to_string(),
                description: None,
                predicate: run_status_predicate(RunStatusPredicate::Running),
                actions: vec![exact_wake_action(
                    "Inspect this runtime gate exactly.",
                    seed.transcript_id,
                )],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .expect("runtime exact gate must be admitted without inferring a launch session")
        .gate;
    assert_eq!(
        runtime_new_once.wake_target_mode,
        Some(GateWakeTargetMode::NewOnce)
    );
    assert_eq!(
        runtime_exact.wake_target_mode,
        Some(GateWakeTargetMode::Exact)
    );

    let seed_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM run_wake_transcript_seeds WHERE run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count sessionless lazy construction seeds");
    assert_eq!(seed_count, 0);

    drain_policy(&store, run_id).await;
    let trigger = append_run_status(
        &store,
        run_id,
        RunStatusPredicate::Running,
        "sessionless-wake-trigger",
    )
    .await;
    drain_policy(&store, run_id).await;

    let actions: Vec<(String, String, String, serde_json::Value, Option<i64>)> =
        athena_core_control_service::query_as_checked!(
            "SELECT gate.name, target.mode, action.status, action.result, \
                    firing.budget_after \
             FROM gate_firing_actions action \
             JOIN gate_firings firing ON firing.id = action.gate_firing_id \
             JOIN gates gate ON gate.id = firing.gate_id \
             JOIN gate_wake_targets target \
               ON target.gate_id = gate.id \
              AND target.action_index = action.action_index \
             WHERE gate.run_id = $1 AND firing.trigger_event_id = $2 \
             ORDER BY gate.name",
            run_id,
            trigger.event.id,
        )
        .fetch_all(store.pool())
        .await
        .expect("read audited sessionless wake actions");
    assert_eq!(actions.len(), 6);
    assert_eq!(
        actions
            .iter()
            .map(|(_, mode, _, _, _)| mode.as_str())
            .collect::<Vec<_>>(),
        vec!["exact", "new_each", "new_once", "exact", "new_each", "new_once"]
    );
    for (_, _, status, result, budget_after) in &actions {
        assert_eq!(status, "skipped");
        assert_eq!(
            result,
            &serde_json::json!({"reason": "launch_session_unavailable"})
        );
        assert_eq!(*budget_after, Some(0));
    }
    let unresolved_new_once_targets: Vec<(Option<Uuid>, bool)> =
        athena_core_control_service::query_as_checked!(
            "SELECT target.transcript_id AS \"transcript_id?\", target.target_resolved \
             FROM gate_wake_targets target \
             JOIN gates gate ON gate.id = target.gate_id \
             WHERE gate.run_id = $1 AND target.mode = 'new_once' \
             ORDER BY gate.name",
            run_id,
        )
        .fetch_all(store.pool())
        .await
        .expect("read sessionless new-once targets after skipped firing");
    assert_eq!(
        unresolved_new_once_targets,
        vec![(None, false), (None, false)]
    );
    let gate_fired_events: Vec<serde_json::Value> = sqlx::query_scalar!(
        "SELECT payload \
         FROM events \
         WHERE run_id = $1 \
           AND event_type = 'gate' AND payload->>'change' = 'fired' \
           AND payload ->> 'trigger_event_id' = $2 \
         ORDER BY run_sequence",
        run_id,
        trigger.event.id.to_string(),
    )
    .fetch_all(store.pool())
    .await
    .expect("read public gate-firing audit events");
    assert_eq!(gate_fired_events.len(), 6);
    for payload in gate_fired_events {
        assert!(payload["gate_id"].is_string());
        assert!(payload["gate_firing_id"].is_string());
        assert_eq!(
            payload["trigger_event_id"],
            serde_json::Value::String(trigger.event.id.to_string())
        );
        assert_eq!(
            payload["trigger_run_sequence"],
            serde_json::Value::String(trigger.event.run_sequence.to_string())
        );
        assert_eq!(
            payload["actions"][0],
            serde_json::json!({
                "action": "wake",
                "status": "skipped",
                "result": {"reason": "launch_session_unavailable"},
            })
        );
    }

    let session_count_after: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM athena_sessions WHERE lab_id = $1",
        seed.lab_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count lab sessions after sessionless firing");
    let transcript_count_after: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE session.lab_id = $1 AND transcript.user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count private transcripts after sessionless firing");
    let wake_event_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_events \
         WHERE kind = 'run_wake' AND payload ->> 'run_id' = $1",
        run_id.to_string(),
    )
    .fetch_one(store.pool())
    .await
    .expect("count sessionless run-wake events");
    let directive_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" \
         FROM session_directives \
         WHERE source_run_id = $1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .expect("count sessionless wake directives");
    assert_eq!(session_count_after, session_count_before);
    assert_eq!(transcript_count_after, transcript_count_before);
    assert_eq!(wake_event_count, 0);
    assert_eq!(directive_count, 0);
}

#[tokio::test]
async fn sessionless_lazy_wake_rejects_dead_construction_state() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut command = prepared_run(&seed, default_plan());
    command.launch_source = published_ref_launch_source();
    command.root_selection_fence = None;
    replace_prepared_test_plan(&mut command, default_plan());
    command.launch_session_id = None;
    command.launch_transcript_id = None;
    command.gates = vec![profile_gate(
        "sessionless lazy wake",
        run_status_predicate(RunStatusPredicate::Running),
        vec![wake_action("Inspect this sessionless run.")],
        Some(1),
        vec![PreparedRunWakeTarget {
            action_index: 0,
            mode: GateWakeTargetMode::NewOnce,
            transcript_id: None,
            model_route_id: None,
        }],
    )];
    command.wake_transcript_seed = Some(RunWakeTranscriptSeed { controller: None });
    let error = store
        .create_prepared_run(&request_id("sessionless-wake-dead-seed"), command)
        .await
        .expect_err("sessionless run must not cache unusable transcript construction state");
    assert!(
        matches!(error, StoreError::Validation(message) if message.contains("wake_transcript_seed requires launch_session_id"))
    );
}

#[tokio::test]
async fn dispatch_waits_on_policy_before_run_and_preserves_exact_replay() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (run_id, attempt_id) = placed_attempt(&store, &seed).await;
    drain_policy(&store, run_id).await;
    let mut evaluator = store.pool().begin().await.unwrap();
    sqlx::query_scalar!(
        "SELECT applied_sequence FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
        run_id
    )
    .fetch_one(&mut *evaluator)
    .await
    .unwrap();
    let name = format!("dispatch-policy-order-{}", Uuid::new_v4());
    let options = env::var("ATHENA_TEST_DATABASE_URL")
        .unwrap()
        .parse::<PgConnectOptions>()
        .unwrap()
        .application_name(&name);
    let dispatcher = PgCoreControlStore::new(
        PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap(),
    );
    let claim = dispatch_claim("policy-lock-order", &seed);
    let replay_claim = claim.clone();
    let request = request_id("policy-lock-order");
    let replay_request = request.clone();
    let task = tokio::spawn(async move {
        dispatcher
            .claim_attempt_dispatch(&request, attempt_id, claim)
            .await
    });
    timeout(Duration::from_secs(5), async {
        loop {
            let waiting = sqlx::query_scalar!(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock' AND query LIKE '%run_policy_state%') AS \"exists!\"", name,
            ).fetch_one(store.pool()).await.unwrap();
            if waiting { break; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("dispatch must wait for policy cursor");
    sqlx::query_scalar!(
        "SELECT id FROM runs WHERE id = $1 FOR UPDATE NOWAIT",
        run_id
    )
    .fetch_one(&mut *evaluator)
    .await
    .expect("dispatch must not lock Run before policy");
    evaluator.commit().await.unwrap();
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .expect("dispatch after policy barrier");
    store
        .claim_attempt_dispatch(&replay_request, attempt_id, replay_claim)
        .await
        .expect("exact dispatch replay remains available");
}

async fn drain_gate_deliveries(
    store: &PgCoreControlStore,
    gate_id: Uuid,
) -> athena_core_control_service::store::GateFiringHistoryPage {
    timeout(Duration::from_secs(10), async {
        loop {
            let page = store.list_gate_firings(gate_id, None, 10).await.unwrap();
            if !page.firings.is_empty()
                && page
                    .firings
                    .iter()
                    .all(|f| f.actions.iter().all(|a| a.status != "pending"))
            {
                return page;
            }
            store.deliver_next_gate_run_action().await.unwrap();
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("remote gate deliveries settled")
}

async fn apply_policy_test_reuse(
    store: &PgCoreControlStore,
    source: Uuid,
    attempt: Uuid,
    request: &str,
    cached: bool,
) -> Result<athena_core_control_service::store::AttemptTransitionOutcome, StoreError> {
    if cached {
        store
            .apply_cached_output_reuse(
                |output| output.value.validate("output"),
                request,
                attempt,
                Some("cache-node-a"),
                &["result".into()],
                &serde_json::json!({}),
                None,
                None,
            )
            .await
            .map(|outcome| outcome.attempt.expect("reusable source exists"))
    } else {
        store
            .apply_seeded_output_reuse(
                |output| output.value.validate("output"),
                request,
                attempt,
                Some("seed-policy"),
                vec![
                    athena_core_control_service::store::SeededOutputReuseSource::ExecutionOutput {
                        output_name: "result".into(),
                        execution_output_id: source,
                    },
                ],
                None,
                None,
            )
            .await
            .map(|outcome| match outcome {
                athena_core_control_service::store::SeededOutputReuseApplyOutcome::Applied(attempt) => attempt,
                athena_core_control_service::store::SeededOutputReuseApplyOutcome::SourceUnavailable => panic!("test seed source exists"),
            })
    }
}

#[tokio::test]
async fn cache_and_seed_reuse_wait_for_gate_effects_and_run_controls() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (_, source) =
        publish_artifact_ref_output(&store, &seed, "result", &"a".repeat(64), "admission-source")
            .await;
    for cached in [true, false] {
        let run_id = create_run(
            &store,
            &seed,
            xt::workflow(BTreeMap::from([
                ("node-a".into(), xt::leaf("node-a")),
                ("node-b".into(), xt::leaf("node-b")),
            ])),
        )
        .await
        .run_id;
        let a = create_attempt(&store, run_id, "node-a")
            .await
            .execution_attempt_id;
        let b = create_attempt(&store, run_id, "node-b")
            .await
            .execution_attempt_id;
        let request = request_id("reuse-node-b");
        assert_eq!(
            apply_policy_test_reuse(&store, source, b, &request, cached)
                .await
                .unwrap_err()
                .conflict_kind(),
            Some(StoreConflictKind::RunNotRunning)
        );

        let mut gate = runtime_pause_gate(&seed, run_id, "Hold B after A succeeds");
        gate.predicate = GatePredicate::from_value(serde_json::json!({
            "type": "attempt_status", "node": "node-a", "status": "succeeded",
        }))
        .unwrap();
        gate.actions = vec![GateActionDefinition::Hold {
            action_params: HoldGateActionParams {
                run_ids: None,
                target: serde_json::from_value(serde_json::json!({"node": "node-b"})).unwrap(),
            },
        }];
        store
            .create_gate(&request_id("reuse-hold-gate"), gate)
            .await
            .unwrap();
        start_run(&store, run_id, "reuse-start").await;
        apply_policy_test_reuse(&store, source, a, &request_id("reuse-node-a"), cached)
            .await
            .unwrap();
        // A has succeeded, but its gate has not been evaluated. Neither reuse
        // path may cross this boundary or turn a deferral into a cache miss.
        assert_eq!(
            apply_policy_test_reuse(&store, source, b, &request, cached)
                .await
                .unwrap_err()
                .conflict_kind(),
            Some(StoreConflictKind::RunPolicyEvaluationPending)
        );
        drain_policy(&store, run_id).await;
        assert_eq!(
            apply_policy_test_reuse(&store, source, b, &request, cached)
                .await
                .unwrap_err()
                .conflict_kind(),
            Some(StoreConflictKind::NodeHeld)
        );
        assert_eq!(db_attempt_status(store.pool(), b).await, "pending");
        assert!(store
            .list_execution_outputs(run_id, Some("node-b"), false)
            .await
            .unwrap()
            .is_empty());

        store
            .release_held_nodes(
                &request_id("reuse-release"),
                run_id,
                vec!["node-b".into()],
                Some(seed.user_id),
                "ui".into(),
                None,
            )
            .await
            .unwrap();
        store
            .pause_run(&request_id("reuse-pause"), run_id)
            .await
            .unwrap();
        drain_policy(&store, run_id).await;
        assert_eq!(
            apply_policy_test_reuse(&store, source, b, &request, cached)
                .await
                .unwrap_err()
                .conflict_kind(),
            Some(StoreConflictKind::RunNotRunning)
        );
        store
            .resume_run(
                &request_id("reuse-resume"),
                run_id,
                observed_pause(&store, run_id, None).await,
            )
            .await
            .unwrap();
        drain_policy(&store, run_id).await;
        let applied = apply_policy_test_reuse(&store, source, b, &request, cached)
            .await
            .unwrap();
        assert_eq!(applied.status, AttemptStatus::Succeeded);
        assert!(!applied.idempotent_replay);
        // The exact committed receipt remains readable even when fresh work
        // would be barred by both a pause and an unevaluated event.
        store
            .pause_run(&request_id("reuse-pause-after-success"), run_id)
            .await
            .unwrap();
        assert!(
            apply_policy_test_reuse(&store, source, b, &request, cached)
                .await
                .unwrap()
                .idempotent_replay
        );
        assert_eq!(
            store
                .list_execution_outputs(run_id, Some("node-b"), false)
                .await
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn reuse_waits_on_policy_before_run_and_observes_a_concurrent_hold() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (_, source) = publish_artifact_ref_output(
        &store,
        &seed,
        "result",
        &"b".repeat(64),
        "reuse-fence-source",
    )
    .await;
    for cached in [true, false] {
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        start_run(&store, run_id, "reuse-fence-start").await;
        let attempt = create_attempt(&store, run_id, "node-a")
            .await
            .execution_attempt_id;
        let mut evaluator = store.pool().begin().await.unwrap();
        sqlx::query_scalar!(
            "SELECT applied_sequence FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
            run_id
        )
        .fetch_one(&mut *evaluator)
        .await
        .unwrap();
        let name = format!("reuse-policy-order-{}", Uuid::new_v4());
        let reuser = PgCoreControlStore::new(connect_named_pool(&name).await);
        let task = tokio::spawn(async move {
            apply_policy_test_reuse(&reuser, source, attempt, &request_id("reuse-fence"), cached)
                .await
        });
        timeout(Duration::from_secs(5), async {
            loop {
                let waiting = sqlx::query_scalar!(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock' AND query LIKE '%run_policy_state%') AS \"exists!\"", name,
                ).fetch_one(store.pool()).await.unwrap();
                if waiting { break; }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("reuse must wait for the policy cursor");
        sqlx::query_scalar!(
            "SELECT id FROM runs WHERE id = $1 FOR UPDATE NOWAIT",
            run_id
        )
        .fetch_one(&mut *evaluator)
        .await
        .expect("reuse must not take Run ahead of policy");
        sqlx::query!(
            "UPDATE runs SET held_nodes = $2 WHERE id = $1",
            run_id,
            serde_json::json!({"node-a": {}})
        )
        .execute(&mut *evaluator)
        .await
        .unwrap();
        evaluator.commit().await.unwrap();
        let error = timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.conflict_kind(), Some(StoreConflictKind::NodeHeld));
        assert_eq!(db_attempt_status(store.pool(), attempt).await, "pending");
        assert!(store
            .list_execution_outputs(run_id, Some("node-a"), false)
            .await
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn cross_run_start_delivers_after_source_terminal_with_one_budget_and_per_target_results() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let source = create_run(&store, &seed, default_plan()).await.run_id;
    let first = create_run(&store, &seed, default_plan()).await.run_id;
    let second = create_run(&store, &seed, default_plan()).await.run_id;
    let mut request = runtime_pause_gate(&seed, source, "start two after completion");
    request.predicate = run_status_predicate(RunStatusPredicate::Killed);
    request.actions = athena_core_control::normalize_gate_actions(&[serde_json::json!({
        "action": "start", "action_params": {"run_ids": [first, second, source]}
    })])
    .unwrap();
    let gate = store
        .create_gate(&request_id("cross-start"), request)
        .await
        .unwrap()
        .gate;
    store
        .transition_run_status(
            &request_id("cross-source-terminal"),
            source,
            RunStatus::Created,
            RunStatus::Killed,
            None,
        )
        .await
        .unwrap();
    drain_policy(&store, source).await;
    let pending = store
        .list_gate_firings(gate.gate_id, None, 10)
        .await
        .unwrap();
    assert_eq!(pending.firings.len(), 1);
    assert_eq!(pending.firings[0].budget_after, Some(0));
    assert_eq!(pending.firings[0].actions[0].status, "pending");
    assert_eq!(
        pending.firings[0].actions[0]
            .run_results
            .iter()
            .filter(|r| r.status == "pending")
            .count(),
        2
    );
    let deletion = store
        .delete_authorized_run(
            &request_id("pending-source-delete"),
            &SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            seed.lab_id,
            athena_core_control_service::store::RunDeletionSelector::Id(source),
        )
        .await
        .unwrap_err();
    assert!(deletion.to_string().contains("deliveries must settle"));
    let page = drain_gate_deliveries(&store, gate.gate_id).await;
    let action = &page.firings[0].actions[0];
    assert_eq!(action.status, "succeeded");
    assert_eq!(action.run_results.len(), 3);
    for target in &action.run_results {
        assert_eq!(
            target.status,
            if target.run_id == source {
                "skipped"
            } else {
                "succeeded"
            }
        );
    }
    for run in [first, second] {
        assert_eq!(
            sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", run)
                .fetch_one(store.pool())
                .await
                .unwrap(),
            "running"
        );
        let starts = sqlx::query_scalar!("SELECT count(*) AS \"count!\" FROM events WHERE run_id = $1 AND event_type = 'run_status' AND payload->>'status' = 'running'", run).fetch_one(store.pool()).await.unwrap();
        assert_eq!(starts, 1);
    }
    assert_eq!(store.get_gate(gate.gate_id).await.unwrap().budget, Some(0));
}

#[tokio::test]
async fn cross_run_delivery_rechecks_authority_and_rejects_foreign_labs() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    require_explicit_lab_membership(&store, &seed).await;
    let source = create_run(&store, &seed, default_plan()).await.run_id;
    let target = create_run(&store, &seed, default_plan()).await.run_id;
    let other = seed_other_lab_run(&store).await;
    let mut request = runtime_pause_gate(&seed, source, "authorized target");
    request.predicate = run_status_predicate(RunStatusPredicate::Running);
    request.actions = athena_core_control::normalize_gate_actions(&[
        serde_json::json!({"action":"start","action_params":{"run_ids":[other]}}),
    ])
    .unwrap();
    assert!(matches!(
        store
            .create_gate(&request_id("foreign-target"), request.clone())
            .await,
        Err(StoreError::Validation(_))
    ));
    request.actions = athena_core_control::normalize_gate_actions(&[
        serde_json::json!({"action":"start","action_params":{"run_ids":[target]}}),
    ])
    .unwrap();
    let mut unauthorized = request.clone();
    unauthorized.created_by = Some(Uuid::new_v4());
    assert!(matches!(
        store
            .create_gate(&request_id("borrow-principal"), unauthorized)
            .await,
        Err(StoreError::Forbidden(_))
    ));
    let gate = store
        .create_gate(&request_id("valid-target"), request)
        .await
        .unwrap()
        .gate;
    start_run(&store, source, "fire-remote-start").await;
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    let page = drain_gate_deliveries(&store, gate.gate_id).await;
    assert_eq!(
        page.firings[0].actions[0].run_results[0].result["reason"],
        "launch_principal_not_authorized"
    );
    assert_eq!(
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", target)
            .fetch_one(store.pool())
            .await
            .unwrap(),
        "created"
    );
}

async fn seed_other_lab_run(store: &PgCoreControlStore) -> Uuid {
    let seed = seed(store.pool()).await;
    create_run(store, &seed, default_plan()).await.run_id
}

#[tokio::test]
async fn cross_run_resume_skips_busy_target_without_blocking_other_deliveries() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let source = create_run(&store, &seed, default_plan()).await.run_id;
    let target = create_run(&store, &seed, default_plan()).await.run_id;
    start_run(&store, target, "resume-target-start").await;
    store
        .transition_run_status(
            &request_id("pause-target"),
            target,
            RunStatus::Running,
            RunStatus::Paused,
            None,
        )
        .await
        .unwrap();
    let mut request = runtime_pause_gate(&seed, source, "resume target");
    request.predicate = run_status_predicate(RunStatusPredicate::Running);
    request.actions = athena_core_control::normalize_gate_actions(&[
        serde_json::json!({"action":"resume","action_params":{"run_ids":[target]}}),
    ])
    .unwrap();
    let gate = store
        .create_gate(&request_id("remote-resume"), request)
        .await
        .unwrap()
        .gate;
    start_run(&store, source, "resume-source-start").await;
    let mut locked = store.pool().begin().await.unwrap();
    sqlx::query_scalar!(
        "SELECT run_id FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
        target
    )
    .fetch_one(&mut *locked)
    .await
    .unwrap();
    let pending = timeout(Duration::from_secs(1), store.deliver_next_gate_run_action())
        .await
        .expect("does not wait on a target policy lock")
        .unwrap();
    let _ = pending;
    locked.rollback().await.unwrap();
    let page = drain_gate_deliveries(&store, gate.gate_id).await;
    assert_eq!(
        page.firings[0].actions[0].run_results[0].result["outcome"],
        "resumed"
    );
    assert_eq!(
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", target)
            .fetch_one(store.pool())
            .await
            .unwrap(),
        "running"
    );
    let pause_gate = sqlx::query_scalar!("SELECT pause_gate FROM runs WHERE id = $1", target)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert!(
        pause_gate.is_none(),
        "canonical resume clears the pause gate"
    );
}

#[tokio::test]
async fn action_authored_gate_can_control_unrelated_runs_in_its_lab() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let parent = create_run(&store, &seed, default_plan()).await.run_id;
    let unrelated = create_run(&store, &seed, default_plan()).await.run_id;
    start_run(&store, parent, "gate-scope-parent").await;
    let action =
        activate_action_attempt(&store, &seed, parent, "node-a", "gate-scope", Vec::new()).await;
    let mut command = prepared_public_launch(
        &seed,
        &request_id("gate-scope-child"),
        &"a".repeat(64),
        Some(action),
        Vec::new(),
    );
    command.gates = vec![profile_gate(
        "control unrelated",
        run_status_predicate(RunStatusPredicate::Running),
        athena_core_control::normalize_gate_actions(&[
            serde_json::json!({"action":"start", "action_params":{"run_ids":[unrelated]}}),
        ])
        .unwrap(),
        Some(1),
        Vec::new(),
    )];
    store
        .create_prepared_run(&request_id("gate-scope-unrelated"), command.clone())
        .await
        .expect("an action-authored gate may target an unrelated Run in its lab");
}

#[tokio::test]
async fn policy_errors_attribute_cycles_and_shared_event_failures() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    for cycle in [true, false] {
        let run_id = create_run(&store, &seed, default_plan()).await.run_id;
        start_run(&store, run_id, "attributed-error-start").await;
        let first = store
            .create_gate(
                &request_id("attributed-first"),
                runtime_pause_gate(&seed, run_id, "duplicate name"),
            )
            .await
            .unwrap()
            .gate;
        let second = store
            .create_gate(
                &request_id("attributed-second"),
                runtime_pause_gate(&seed, run_id, "duplicate name"),
            )
            .await
            .unwrap()
            .gate;
        drain_policy(&store, run_id).await;
        let trigger;
        if cycle {
            let mut tx = store.pool().begin().await.unwrap();
            sqlx::query!("SET LOCAL session_replication_role = 'replica'")
                .execute(&mut *tx)
                .await
                .unwrap();
            for (gate_id, target_id) in [
                (first.gate_id, second.gate_id),
                (second.gate_id, first.gate_id),
            ] {
                sqlx::query!(
                    "UPDATE gates SET predicate = $2 WHERE id = $1",
                    gate_id,
                    serde_json::json!({"type":"gate_ref", "gate_id":target_id})
                )
                .execute(&mut *tx)
                .await
                .unwrap();
            }
            tx.commit().await.unwrap();
            trigger =
                append_run_status(&store, run_id, RunStatusPredicate::Running, "cycle-trigger")
                    .await;
        } else {
            let attempt = create_attempt(&store, run_id, "node-a").await;
            drain_policy(&store, run_id).await;
            trigger = store
                .append_event(
                    &request_id("shared-error-trigger"),
                    EventAppend {
                        run_id,
                        execution_attempt_id: Some(attempt.execution_attempt_id),
                        node_id: Some("node-a".into()),
                        event_name: Some("loss".into()),
                        event_type: "metric".into(),
                        payload: serde_json::json!({"value": 1.0}),
                    },
                )
                .await
                .unwrap();
            // Invalid shared event identity is not owned by either candidate gate.
            sqlx::query!(
                "UPDATE events SET node_id = 'different-node' WHERE id = $1",
                trigger.event.id
            )
            .execute(store.pool())
            .await
            .unwrap();
        }
        drain_poisoned_policy(&store, run_id).await;
        let payload = sqlx::query_scalar!(
            "SELECT payload FROM events WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'error'",
            run_id,
        ).fetch_one(store.pool()).await.unwrap();
        assert_eq!(payload["trigger_event_id"], trigger.event.id.to_string());
        let actual = payload["gate_ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| Uuid::parse_str(id.as_str().unwrap()).unwrap())
            .collect::<BTreeSet<_>>();
        let expected = if cycle {
            BTreeSet::from([first.gate_id, second.gate_id])
        } else {
            BTreeSet::new()
        };
        assert_eq!(actual, expected);
        assert!(payload["failure"]["message"]
            .as_str()
            .unwrap()
            .contains(if cycle {
                "invalid gate graph"
            } else {
                "does not identify its frozen attempt node"
            }));
    }
}

#[tokio::test]
async fn cross_run_pause_reviews_preserve_each_decision_and_fence_source_deletion() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let source = create_run(&store, &seed, default_plan()).await.run_id;
    let a = create_run(&store, &seed, default_plan()).await.run_id;
    let b = create_run(&store, &seed, default_plan()).await.run_id;
    for target in [a, b] {
        start_run(&store, target, "review-target-start").await;
    }
    let schema = serde_json::json!({"type":"object", "properties":{"accept":{"type":"boolean"}}, "required":["accept"]});
    let mut gate = runtime_pause_gate(&seed, source, "Review each destination");
    gate.input_schema = Some(schema.clone());
    gate.predicate = run_status_predicate(RunStatusPredicate::Killed);
    gate.actions = athena_core_control::normalize_gate_actions(&[serde_json::json!({
        "action":"pause", "action_params":{"run_ids":[a,b]}
    })])
    .unwrap();
    let gate_id = store
        .create_gate(&request_id("review-gate"), gate)
        .await
        .unwrap()
        .gate
        .gate_id;
    store
        .transition_run_status(
            &request_id("review-source-killed"),
            source,
            RunStatus::Created,
            RunStatus::Killed,
            None,
        )
        .await
        .unwrap();
    drain_policy(&store, source).await;
    drain_gate_deliveries(&store, gate_id).await;
    assert_eq!(
        store
            .get_run_control_state(a)
            .await
            .unwrap()
            .pause_input_schema,
        Some(schema)
    );
    assert!(matches!(
        store
            .delete_run(&request_id("delete-pause-source"), source)
            .await,
        Err(StoreError::Conflict(message)) if message.contains(&a.to_string()) || message.contains(&b.to_string())
    ));
    assert!(matches!(
        store
            .resume_run(
                &request_id("missing-pause-input"),
                a,
                observed_pause(&store, a, None).await
            )
            .await,
        Err(StoreError::Validation(_))
    ));
    let automatic_source = create_run(&store, &seed, default_plan()).await.run_id;
    let mut automatic = runtime_pause_gate(&seed, automatic_source, "Try automatic resume");
    automatic.predicate = run_status_predicate(RunStatusPredicate::Running);
    automatic.actions = athena_core_control::normalize_gate_actions(&[serde_json::json!({
        "action":"resume", "action_params":{"run_ids":[a]}
    })])
    .unwrap();
    let automatic = store
        .create_gate(&request_id("automatic-review-gate"), automatic)
        .await
        .unwrap()
        .gate;
    start_run(&store, automatic_source, "attempt-automatic-review").await;
    let attempts = drain_gate_deliveries(&store, automatic.gate_id).await;
    assert_eq!(
        attempts.firings[0].actions[0].run_results[0].status,
        "skipped"
    );
    assert_eq!(store.get_run_status(a).await.unwrap(), RunStatus::Paused);
    for (target, accept) in [(a, true), (b, false)] {
        store
            .resume_run(
                &request_id("review-resume"),
                target,
                observed_pause(&store, target, Some(serde_json::json!({"accept":accept}))).await,
            )
            .await
            .unwrap();
        let history = store.list_gate_firings(gate_id, None, 10).await.unwrap();
        let firing = &history.firings[0];
        assert_eq!(firing.resolved_at.is_some(), target == b);
        let decisions = &firing.decisions;
        assert_eq!(decisions[0].run_id, Some(a));
        assert_eq!(decisions[0].input.as_ref().unwrap()["accept"], true);
        if target == b {
            assert_eq!(decisions.len(), 2);
            assert_eq!(decisions[1].run_id, Some(b));
            assert_eq!(decisions[1].input.as_ref().unwrap()["accept"], false);
        }
    }
    store
        .delete_run(&request_id("delete-reviewed-source"), source)
        .await
        .unwrap();
}

#[tokio::test]
async fn hold_firing_completion_accounts_for_pending_and_concurrent_remote_reviews() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let source = create_run(&store, &seed, default_plan()).await.run_id;
    let a = create_run(&store, &seed, default_plan()).await.run_id;
    let b = create_run(&store, &seed, default_plan()).await.run_id;
    let mut gate = runtime_pause_gate(&seed, source, "Hold all destinations");
    let schema = serde_json::json!({"type":"object", "properties":{"score":{"type":"integer"}}, "required":["score"]});
    gate.input_schema = Some(schema.clone());
    gate.predicate = run_status_predicate(RunStatusPredicate::Running);
    gate.actions = athena_core_control::normalize_gate_actions(&[serde_json::json!({
        "action":"hold", "action_params":{"run_ids":[source,a,b], "node":"node-a"}
    })])
    .unwrap();
    let gate_id = store
        .create_gate(&request_id("hold-review-gate"), gate)
        .await
        .unwrap()
        .gate
        .gate_id;
    start_run(&store, source, "hold-source-start").await;
    let release_key = request_id("release-held-target");
    let release = |run_id, score| {
        let request = release_key.clone();
        let store = &store;
        async move {
            store
                .release_held_nodes(
                    &request,
                    run_id,
                    vec!["node-a".into()],
                    Some(seed.user_id),
                    "ui".into(),
                    Some(serde_json::json!({"score":score})),
                )
                .await
        }
    };
    release(source, 0).await.unwrap();
    let page = store.list_gate_firings(gate_id, None, 10).await.unwrap();
    assert!(
        page.firings[0].resolved_at.is_none(),
        "remote deliveries are still pending"
    );
    drain_gate_deliveries(&store, gate_id).await;
    assert_eq!(
        store
            .get_run_control_state(a)
            .await
            .unwrap()
            .held_nodes
            .unwrap()["node-a"]["input_schema"],
        schema
    );
    store
        .transition_run_status(
            &request_id("hold-source-terminal"),
            source,
            RunStatus::Running,
            RunStatus::Killed,
            None,
        )
        .await
        .unwrap();
    drain_policy(&store, source).await;
    assert!(
        matches!(store.delete_run(&request_id("delete-held-source"), source).await,
        Err(StoreError::Conflict(message)) if message.contains(&a.to_string()) || message.contains(&b.to_string()))
    );
    let missing = store
        .release_held_nodes(
            &request_id("release-without-input"),
            a,
            vec!["node-a".into()],
            Some(seed.user_id),
            "ui".into(),
            None,
        )
        .await;
    assert!(matches!(missing, Err(StoreError::Validation(_))));
    tokio::try_join!(release(a, 1), release(b, 2)).unwrap();
    release(a, 1).await.unwrap();
    assert!(matches!(release(a, 2).await, Err(StoreError::Conflict(_))));
    let page = store.list_gate_firings(gate_id, None, 10).await.unwrap();
    let firing = &page.firings[0];
    assert!(firing.resolved_at.is_some());
    let decisions = &firing.decisions;
    assert_eq!(decisions.len(), 3);
    for (run, score) in [(source, 0), (a, 1), (b, 2)] {
        let decision = decisions.iter().find(|d| d.run_id == Some(run)).unwrap();
        assert_eq!(decision.node_ids, ["node-a"]);
        assert_eq!(decision.input.as_ref().unwrap()["score"], score);
    }
}

#[tokio::test]
async fn terminal_run_with_pending_webhook_cannot_be_deleted() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let source = create_run(&store, &seed, default_plan()).await.run_id;
    let mut listener = sqlx::postgres::PgListener::connect_with(store.pool())
        .await
        .unwrap();
    listener
        .listen("athena_webhook_delivery_work")
        .await
        .unwrap();
    let mut gate = runtime_pause_gate(&seed, source, "Notify on termination");
    gate.predicate = run_status_predicate(RunStatusPredicate::Killed);
    gate.actions = athena_core_control::normalize_gate_actions(&[serde_json::json!({
        "action":"webhook","action_params":{"url":"https://example.org/reviews"}
    })])
    .unwrap();
    let gate_id = store
        .create_gate(&request_id("terminal-webhook-gate"), gate)
        .await
        .unwrap()
        .gate
        .gate_id;
    store
        .transition_run_status(
            &request_id("terminal-webhook-source"),
            source,
            RunStatus::Created,
            RunStatus::Killed,
            None,
        )
        .await
        .unwrap();
    drain_policy(&store, source).await;
    let page = store.list_gate_firings(gate_id, None, 10).await.unwrap();
    assert_eq!(page.firings[0].actions[0].status, "pending");
    tokio::time::timeout(std::time::Duration::from_secs(3), listener.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        store
            .delete_run(&request_id("delete-webhook-source"), source)
            .await,
        Err(StoreError::Conflict(message)) if message.contains(&format!("{}:0", page.firings[0].firing_id))
    ));
}
