use super::run_projections::run_placement_summary_from_facts;

fn run_placement_summary_from_attempts(
    attempts: &[AttemptProjectionRow],
    pools: &BTreeMap<Uuid, String>,
    endpoints: &BTreeMap<Uuid, String>,
) -> Option<RunPlacementSummaryRow> {
    let facts = attempts
        .iter()
        .map(AttemptPlacementFacts::from)
        .collect::<Vec<_>>();
    run_placement_summary_from_facts(&facts, pools, endpoints)
}
use super::*;

#[test]
fn only_aborted_postgres_transactions_are_retryable() {
    assert!(retryable_transaction_sqlstate("40001"));
    assert!(retryable_transaction_sqlstate("40P01"));
    assert!(!retryable_transaction_sqlstate("23505"));
    assert!(retryable_transaction_sqlstate("55P03"));
    assert!(retryable_transaction_sqlstate("57014"));
}

#[test]
fn coded_store_conflicts_have_stable_typed_projections() {
    for kind in [
        StoreConflictKind::EndpointSessionDisconnected,
        StoreConflictKind::EndpointSessionSuperseded,
        StoreConflictKind::IdempotencyConflict,
        StoreConflictKind::RunPolicyEvaluationPending,
        StoreConflictKind::RunNotRunning,
        StoreConflictKind::NodeHeld,
        StoreConflictKind::ChildRunAncestryInvalid,
        StoreConflictKind::AgentClosed,
    ] {
        let error = StoreError::coded_conflict(kind);
        assert_eq!(error.conflict_kind(), Some(kind));
        assert_eq!(error.to_string(), kind.code());
    }

    assert_eq!(
        StoreError::Conflict("launch idempotency ledger has no Run identity".to_string())
            .conflict_kind(),
        None,
        "storage-corruption prose must not be classified as a public idempotency conflict",
    );
}

fn test_attempt(status: AttemptStatus) -> AttemptProjectionRow {
    AttemptProjectionRow::minimal(
        Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap(),
        Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap(),
        "node-a".to_string(),
        1,
        status,
        None,
    )
}

fn dispatched_match_request() -> DispatchedAttemptMatch {
    DispatchedAttemptMatch {
        run_id: Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap(),
        node_id: "node-a".to_string(),
        dispatch_id: "dispatch-1".to_string(),
        dispatch_token: "token-1".to_string(),
        compute_endpoint_id: Some(Uuid::parse_str("33333333-2222-3333-4444-555555555555").unwrap()),
        connection_generation: 2,
        accepted_statuses: vec![AttemptStatus::Running],
    }
}

#[test]
fn dispatched_attempt_identity_allows_live_connection_generation_refresh() {
    assert!(dispatched_attempt_identity_matches(
        &dispatched_match_request(),
        AttemptStatus::Running,
        Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap(),
        "node-a",
        Some("dispatch-1"),
        Some("token-1"),
        Some(Uuid::parse_str("33333333-2222-3333-4444-555555555555").unwrap()),
        Some(1),
    ));
}

#[test]
fn dispatched_attempt_identity_rejects_terminal_connection_generation_mismatch() {
    assert!(!dispatched_attempt_identity_matches(
        &dispatched_match_request(),
        AttemptStatus::Succeeded,
        Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap(),
        "node-a",
        Some("dispatch-1"),
        Some("token-1"),
        Some(Uuid::parse_str("33333333-2222-3333-4444-555555555555").unwrap()),
        Some(1),
    ));
}

#[test]
fn active_run_quota_statuses_match_lifecycle_policy() {
    assert_eq!(
        active_run_quota_status_values(),
        vec![
            "preparing".to_string(),
            "created".to_string(),
            "running".to_string(),
            "paused".to_string(),
            "killing".to_string(),
        ]
    );
}

#[test]
fn normalizes_event_type_filters() {
    assert_eq!(
        normalized_event_type_filters(&[
            " metric ".to_string(),
            "".to_string(),
            "progress".to_string(),
            "metric".to_string(),
        ]),
        vec!["metric".to_string(), "progress".to_string()]
    );
}

#[test]
fn normalizes_optional_event_filter_strings() {
    assert_eq!(
        normalized_optional_filter_string(Some(" metric ".to_string())),
        Some("metric".to_string())
    );
    assert_eq!(
        normalized_optional_filter_string(Some(" ".to_string())),
        None
    );
    assert_eq!(normalized_optional_filter_string(None), None);
}

#[test]
fn public_gate_action_projection_preserves_exact_agent_identity() {
    let transcript_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let actions = vec![GateActionDefinition::from_value(serde_json::json!({
        "action": "wake",
        "action_params": {
            "context": "Inspect the result",
            "agent_id": transcript_id,
        },
    }))
    .unwrap()];
    let (actions, targets) = sanitize_gate_actions(actions).unwrap();

    assert_eq!(
        public_gate_actions_json(&actions, &targets).unwrap(),
        serde_json::json!([{
            "action": "wake",
            "action_params": {
                "context": "Inspect the result",
                "agent_mode": "exact",
                "agent_id": transcript_id,
            },
        }])
    );
}

#[test]
fn run_placement_summary_projects_terminal_endpoint() {
    let pool_id = Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap();
    let plane_id = Uuid::parse_str("bbbbbbbb-2222-3333-4444-555555555555").unwrap();
    let mut attempt = test_attempt(AttemptStatus::Succeeded);
    attempt.compute_pool_id = Some(pool_id);
    attempt.compute_endpoint_id = Some(plane_id);
    attempt.execution_backend = Some(ExecutionBackend::Docker);

    let summary = run_placement_summary_from_attempts(
        &[attempt],
        &BTreeMap::from([(pool_id, "default".to_string())]),
        &BTreeMap::from([(plane_id, "gpu-box-1".to_string())]),
    )
    .unwrap();

    assert_eq!(
        summary,
        RunPlacementSummaryRow {
            compute_pool_name: Some("default".to_string()),
            compute_endpoint_name: Some("gpu-box-1".to_string()),
            execution_backend: Some(ExecutionBackend::Docker),
            mixed: false,
        }
    );
}

#[test]
fn run_placement_summary_projects_single_compute_endpoint() {
    let pool_id = Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap();
    let compute_endpoint_id = Uuid::parse_str("cccccccc-2222-3333-4444-555555555555").unwrap();
    let mut attempt = test_attempt(AttemptStatus::Running);
    attempt.compute_pool_id = Some(pool_id);
    attempt.compute_endpoint_id = Some(compute_endpoint_id);
    attempt.execution_backend = Some(ExecutionBackend::Process);

    let summary = run_placement_summary_from_attempts(
        &[attempt],
        &BTreeMap::from([(pool_id, "default".to_string())]),
        &BTreeMap::from([(compute_endpoint_id, "rich-mbp".to_string())]),
    )
    .unwrap();

    assert_eq!(summary.compute_pool_name.as_deref(), Some("default"));
    assert_eq!(summary.compute_endpoint_name.as_deref(), Some("rich-mbp"));
    assert_eq!(summary.execution_backend, Some(ExecutionBackend::Process));
    assert!(!summary.mixed);
}

#[test]
fn run_placement_summary_collapses_mixed_endpoints() {
    let pool_id = Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap();
    let plane_id = Uuid::parse_str("bbbbbbbb-2222-3333-4444-555555555555").unwrap();
    let compute_endpoint_id = Uuid::parse_str("cccccccc-2222-3333-4444-555555555555").unwrap();
    let mut plane_attempt = test_attempt(AttemptStatus::Running);
    plane_attempt.node_id = "plane-node".to_string();
    plane_attempt.compute_pool_id = Some(pool_id);
    plane_attempt.compute_endpoint_id = Some(plane_id);
    let mut compute_endpoint_attempt = test_attempt(AttemptStatus::Running);
    compute_endpoint_attempt.node_id = "compute_endpoint-node".to_string();
    compute_endpoint_attempt.compute_pool_id = Some(pool_id);
    compute_endpoint_attempt.compute_endpoint_id = Some(compute_endpoint_id);

    let summary = run_placement_summary_from_attempts(
        &[plane_attempt, compute_endpoint_attempt],
        &BTreeMap::from([(pool_id, "default".to_string())]),
        &BTreeMap::from([
            (plane_id, "gpu-box-1".to_string()),
            (compute_endpoint_id, "rich-mbp".to_string()),
        ]),
    )
    .unwrap();

    assert!(summary.mixed);
    assert_eq!(summary.compute_pool_name.as_deref(), Some("default"));
    assert_eq!(summary.compute_endpoint_name, None);
    assert_eq!(summary.execution_backend, None);
}

#[test]
fn run_placement_summary_collapses_cross_pool() {
    let pool_a = Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap();
    let pool_b = Uuid::parse_str("bbbbbbbb-2222-3333-4444-555555555555").unwrap();
    let compute_endpoint_id = Uuid::parse_str("cccccccc-2222-3333-4444-555555555555").unwrap();
    let mut first = test_attempt(AttemptStatus::Running);
    first.node_id = "first".to_string();
    first.compute_pool_id = Some(pool_a);
    first.compute_endpoint_id = Some(compute_endpoint_id);
    let mut second = test_attempt(AttemptStatus::Succeeded);
    second.node_id = "second".to_string();
    second.compute_pool_id = Some(pool_b);

    let summary = run_placement_summary_from_attempts(
        &[first, second],
        &BTreeMap::from([(pool_a, "default".to_string()), (pool_b, "gpu".to_string())]),
        &BTreeMap::from([(compute_endpoint_id, "rich-mbp".to_string())]),
    )
    .unwrap();

    assert!(summary.mixed);
    assert_eq!(summary.compute_pool_name, None);
    assert_eq!(summary.compute_endpoint_name, None);
}

#[test]
fn run_placement_summary_projects_cache_only_pool() {
    let pool_id = Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap();
    let mut attempt = test_attempt(AttemptStatus::Succeeded);
    attempt.compute_pool_id = Some(pool_id);

    let summary = run_placement_summary_from_attempts(
        &[attempt],
        &BTreeMap::from([(pool_id, "default".to_string())]),
        &BTreeMap::new(),
    )
    .unwrap();

    assert_eq!(
        summary,
        RunPlacementSummaryRow {
            compute_pool_name: Some("default".to_string()),
            compute_endpoint_name: None,
            execution_backend: None,
            mixed: false,
        }
    );
}

#[test]
fn run_placement_summary_ignores_unplaced_backend_only_attempts() {
    let mut attempt = test_attempt(AttemptStatus::Pending);
    attempt.execution_backend = Some(ExecutionBackend::Process);

    assert_eq!(
        run_placement_summary_from_attempts(&[attempt], &BTreeMap::new(), &BTreeMap::new(),),
        None
    );
}

#[test]
fn preserves_empty_repeated_fields_as_absent_when_needed() {
    assert_eq!(optional_execution_backend_array_json(Vec::new()), None);
    assert_eq!(
        optional_execution_backend_array_json(vec![ExecutionBackend::Docker]),
        Some(serde_json::json!(["docker"]))
    );
    assert_eq!(
        string_array_json(vec!["artifact-1".to_string()]),
        serde_json::json!(["artifact-1"])
    );
}

#[test]
fn extracts_node_kill_targets_from_compiled_plan_in_rust_core() {
    use athena_core_control::logical_value::LogicalValue;
    use athena_core_control::workflow_model::*;
    let call = |id: &str| WorkflowNode {
        id: id.into(),
        label: id.into(),
        inputs: vec![],
        kind: WorkflowNodeKind::Call(CallNode {
            source: CallSource::Block("blocks.py:run".into()),
            code_selector: None,
            allow_failure: false,
        }),
    };
    let ir = |nodes| WorkflowIr {
        nodes,
        outputs: vec![],
    };
    let state = vec![NamedValueExpression {
        name: "state".into(),
        value: ValueExpression::Literal(LogicalValue::Null),
    }];
    let spec = WorkflowSpec::try_new(
        WorkflowInterface {
            inputs: vec![],
            outputs: vec![],
        },
        ir(vec![
            call("root"),
            WorkflowNode {
                id: "branch".into(),
                label: "Branch".into(),
                inputs: vec![],
                kind: WorkflowNodeKind::Branch(BranchNode {
                    condition: ValueExpression::Literal(LogicalValue::Bool(true)),
                    then_ir: ir(vec![WorkflowNode {
                        id: "map".into(),
                        label: "Map".into(),
                        inputs: vec![],
                        kind: WorkflowNodeKind::Map(MapNode {
                            item_argument: "item".into(),
                            max_items: Some(2),
                            min_success_ratio: None,
                            collection: ValueExpression::Literal(LogicalValue::List(vec![])),
                            body_ir: ir(vec![call("mapped")]),
                        }),
                    }]),
                    else_ir: Some(ir(vec![WorkflowNode {
                        id: "loop".into(),
                        label: "Loop".into(),
                        inputs: vec![],
                        kind: WorkflowNodeKind::Loop(LoopNode {
                            initial_state: state.clone(),
                            next_state: state,
                            continue_condition: ValueExpression::Literal(LogicalValue::Bool(false)),
                            max_iterations: Some(2),
                            body_ir: ir(vec![call("looped")]),
                        }),
                    }])),
                }),
            },
        ]),
        WorkflowValidationMode::Complete,
    )
    .expect("valid authored topology");
    use athena_core_control::workflow_model::executable_test_support as xt;
    let mut root = xt::leaf("root");
    if let athena_core_control::workflow_model::executable::ExecutableNodeKind::Leaf(leaf) =
        &mut root.kind
    {
        leaf.config
            .insert("nodes".into(), serde_json::json!([{"id":"config-fake"}]));
    }
    let mut compiled = xt::workflow(BTreeMap::from([
        ("root".into(), root),
        ("branch".into(), xt::leaf("branch")),
    ]));
    compiled.workflow_spec = spec;
    compiled
        .input_values
        .insert("nodes".into(), serde_json::json!([{"id":"input-fake"}]));
    compiled
        .launch_snapshot
        .insert("nodes".into(), serde_json::json!([{"id":"metadata-fake"}]));
    assert_eq!(
        compiled_plan_node_ids(&compiled),
        BTreeSet::from(["root", "branch", "map", "mapped", "loop", "looped"].map(str::to_string))
    );
    let mut malformed = compiled.to_storage_json();
    malformed["workflow_spec"]["spec"]["ir"]["nodes"] = serde_json::json!([{"id":"fake"}]);
    assert!(ExecutableWorkflow::from_storage_json(malformed).is_err());
}

#[test]
fn validates_canonical_run_launch_source_invariant() {
    let valid = RunLaunchSource::PublishedRef {
        repo_id: "example.com/repo".to_string(),
        repo_url: "https://example.com/repo.git".to_string(),
        requested_ref: athena_core_control::PublishedRefSelector::Commit {
            commit_sha: "abc123".to_string(),
        },
        commit_sha: "abc123".to_string(),
    };
    assert!(valid.validate().is_ok());

    let mut invalid = valid;
    let RunLaunchSource::PublishedRef { repo_id, .. } = &mut invalid else {
        unreachable!()
    };
    *repo_id = "different.example/repo".to_string();
    assert!(invalid.validate().is_err());
}

#[test]
fn projects_engine_wake_directive_summary_and_cause_event() {
    let payload = serde_json::json!({
        "events": [
            {
                "event_id": "aaaaaaaa-2222-3333-4444-555555555555",
                "kind": "run_wake",
                "payload": {
                    "context": "Inspect the failed run.",
                    "content": "Inspect the failed run.",
                    "summary": "Inspect the failed run.",
                },
            }
        ],
        "_routing": {
            "cause_event_ids": ["bbbbbbbb-2222-3333-4444-555555555555"],
        },
    });

    assert_eq!(
        engine_wake_directive_summary(&payload),
        "Inspect the failed run."
    );
    assert_eq!(
        first_cause_event_id(&payload),
        Some(Uuid::parse_str("bbbbbbbb-2222-3333-4444-555555555555").unwrap())
    );
}

#[test]
fn projects_multi_engine_wake_directive_summary() {
    let payload = serde_json::json!({
        "_routing": {
            "cause_event_ids": ["aaaaaaaa-2222-3333-4444-555555555555"]
        },
        "events": [
            {
                "event_id": "aaaaaaaa-2222-3333-4444-555555555555",
                "kind": "run_wake",
                "payload": {
                    "context": "Inspect the failed training step.",
                    "content": "Inspect the failed training step.",
                    "summary": "Inspect the failed training step.",
                },
            },
            {
                "event_id": "bbbbbbbb-2222-3333-4444-555555555555",
                "kind": "run_wake",
                "payload": {
                    "context": "Review the completed artifact.",
                    "content": "Review the completed artifact.",
                    "summary": "Review the completed artifact.",
                },
            },
        ],
    });

    assert_eq!(
        engine_wake_directive_summary(&payload),
        "Inspect the failed training step. (+1 more)"
    );
    assert_eq!(
        first_cause_event_id(&payload),
        Some(Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap())
    );
}

#[test]
fn builds_run_status_event_payload_with_projection() {
    let payload = run_status_event_payload(
        RunStatus::Running,
        "Run started",
        Some(serde_json::json!({"node-a": {"reason": "gate"}})),
        Some(serde_json::json!({"gate_id": "gate-a"})),
    );

    assert_eq!(payload["status"], "running");
    assert_eq!(payload["message"], "Run started");
    assert_eq!(payload["is_terminal"], false);
    assert_eq!(payload["held_nodes"]["node-a"]["reason"], "gate");
    assert_eq!(payload["pause_gate"]["gate_id"], "gate-a");
    assert_eq!(payload["lifecycle"]["display_status"], "held");
    assert_eq!(payload["lifecycle"]["capabilities"]["can_pause"], true);

    let terminal_payload = run_status_event_payload(
        RunStatus::Failed,
        "Run failed",
        Some(serde_json::json!({"node-a": {}})),
        Some(serde_json::json!({"gate_id": "gate-a"})),
    );
    assert!(terminal_payload["is_terminal"].as_bool().unwrap());
    assert!(terminal_payload["held_nodes"].is_null());
    assert!(terminal_payload["pause_gate"].is_null());
    assert_eq!(terminal_payload["lifecycle"]["display_tone"], "error");
}

#[test]
fn builds_attempt_status_event_payload_with_output_lineage() {
    let output_id = Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap();
    let payload = attempt_status_event_payload(
        AttemptStatus::Succeeded,
        None,
        Some("executed"),
        Some("cache-key"),
        &[athena_core_control::run_events::AttemptOutputEventPayload {
            output_name: "model".to_string(),
            execution_output_id: output_id,
            value_kind: athena_core_control::run_events::DurableOutputKind::ArtifactRef,
        }],
    );

    assert_eq!(payload["status"], "succeeded");
    assert!(payload["message"].is_null());
    assert_eq!(payload["resolution"], "executed");
    assert_eq!(payload["effective_cache_key"], "cache-key");
    assert_eq!(
        payload["outputs"][0]["execution_output_id"],
        output_id.to_string()
    );
    assert_eq!(payload["outputs"][0]["output_name"], "model");
    assert_eq!(payload["outputs"][0]["value_kind"], "artifact_ref");
}

#[test]
fn classifies_run_kill_attempts_and_replays_compact_result() {
    let run_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let compute_endpoint_id = Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap();
    let workspace_id = Uuid::parse_str("33333333-2222-3333-4444-555555555555").unwrap();
    let mut pending = AttemptProjectionRow::minimal(
        Uuid::parse_str("aaaaaaaa-2222-3333-4444-555555555555").unwrap(),
        run_id,
        "prepare".to_string(),
        1,
        AttemptStatus::Pending,
        None,
    );
    let unstarted = AttemptProjectionRow::minimal(
        Uuid::parse_str("bbbbbbbb-2222-3333-4444-555555555555").unwrap(),
        run_id,
        "dispatch".to_string(),
        1,
        AttemptStatus::Dispatched,
        None,
    );
    let mut backend = AttemptProjectionRow::minimal(
        Uuid::parse_str("cccccccc-2222-3333-4444-555555555555").unwrap(),
        run_id,
        "train".to_string(),
        1,
        AttemptStatus::Running,
        None,
    );
    backend.compute_endpoint_id = Some(compute_endpoint_id);
    backend.workspace_id = Some(workspace_id);
    pending.started_at = Some(Utc::now());

    assert!(!attempt_has_backend_owner(&pending));
    assert!(is_unstarted_dispatched_attempt(&unstarted));
    assert!(attempt_has_backend_owner(&backend));
    assert_eq!(
        unique_attempt_routes(&[backend.clone()]),
        vec![AttemptRouteRow {
            compute_endpoint_id,
            workspace_id,
        }]
    );

    let outcome = RunKillOutcome {
        status: RunStatus::Killing,
        live_routes: Vec::new(),
        local_attempt_count: 12,
        unstarted_attempt_count: 1,
        backend_attempt_count: 2,
        idempotent_replay: false,
        notification: None,
    };
    let encoded = encode_run_kill_result(&outcome).unwrap();
    assert_eq!(
        decode_kill_result(&encoded).unwrap(),
        (RunStatus::Killing, 12, 1, 2)
    );

    let node_outcome = NodeKillOutcome {
        status: RunStatus::Running,
        live_routes: Vec::new(),
        local_attempt_count: 2,
        unstarted_attempt_count: 3,
        backend_attempt_count: 4,
        idempotent_replay: false,
    };
    let encoded = encode_node_kill_result(&node_outcome).unwrap();
    assert_eq!(
        decode_kill_result(&encoded).unwrap(),
        (RunStatus::Running, 2, 3, 4)
    );
    assert_eq!(
        normalized_node_ids(vec![
            " node-b ".to_string(),
            "node-a".to_string(),
            "node-b".to_string(),
        ])
        .unwrap(),
        vec!["node-a".to_string(), "node-b".to_string()]
    );
}

#[test]
fn canonical_node_id_digest_is_bounded_for_wide_max_length_sets() {
    let node_ids = (0..1_000)
        .map(|index| {
            let prefix = format!("{index:08}");
            format!("{prefix}{}", "x".repeat(255 - prefix.len()))
        })
        .collect::<Vec<_>>();
    let canonical = canonical_normalized_node_ids(&node_ids).unwrap();
    assert!(canonical.json.len() > 512);
    assert_eq!(canonical.digest.len(), 64);
    assert!(canonical
        .digest
        .bytes()
        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
    assert_eq!(
        canonical,
        canonical_normalized_node_ids(&node_ids).unwrap(),
        "the bounded identity must be restart-stable"
    );

    let left = canonical_normalized_node_ids(&["a".to_string(), "b,c".to_string()]).unwrap();
    let right = canonical_normalized_node_ids(&["a,b".to_string(), "c".to_string()]).unwrap();
    assert_eq!("a,b,c", ["a", "b,c"].join(","));
    assert_eq!("a,b,c", ["a,b", "c"].join(","));
    assert_ne!(left.digest, right.digest);
}

#[test]
fn encodes_terminal_payload_completion_result_for_replay() {
    let outcome = TerminalPayloadCompletionOutcome {
        scan: Default::default(),
        status: RunStatus::Failed,
        decision: TerminalPayloadCompletionDecision::Failed,
        completed: true,
        error_message: Some("Node 'train' did not succeed".to_string()),
        idempotent_replay: false,
        notification: None,
    };

    let encoded = encode_terminal_payload_completion_result(&outcome).unwrap();
    let decoded = decode_terminal_payload_completion_result(&encoded).unwrap();

    assert_eq!(decoded.status, RunStatus::Failed);
    assert_eq!(decoded.decision, TerminalPayloadCompletionDecision::Failed);
    assert!(decoded.completed);
    assert_eq!(
        decoded.error_message.as_deref(),
        Some("Node 'train' did not succeed")
    );
    assert!(!decoded.idempotent_replay);
}

#[test]
fn builds_distinct_attempt_command_scopes() {
    let attempt_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();

    assert_eq!(
        attempt_id_command_scope("dispatch_claim", attempt_id),
        "attempt:dispatch_claim:11111111-2222-3333-4444-555555555555"
    );
}
