use super::*;
use crate::logical_value::LogicalValue;
use crate::workflow_model::ValueExpression;
use crate::workflow_model::{
    executable::{ExecutableExpander, ExecutableNode, ExecutableNodeKind},
    executable_test_support as xt,
};

#[test]
fn runtime_phase_uses_durable_expansion_independently_of_authored_config() {
    let expansion = AttemptExpansionState::Call {
        child_node_ids: vec![],
        output_exprs: Default::default(),
    };
    let pending = serde_json::json!({"kind": "expansion", "graph": {"nodes": []}, "outputs": {}});
    for marker in [
        serde_json::json!({}),
        serde_json::json!(7),
        serde_json::Value::Null,
        serde_json::json!(["ordinary", "config"]),
    ] {
        let leaf = {
            let mut node = xt::leaf("node");
            if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                leaf.config = serde_json::json!({"_athena_expansion": marker})
                    .as_object()
                    .unwrap()
                    .clone();
            }
            node
        };
        for status in [
            AttemptStatus::Pending,
            AttemptStatus::ContextPending,
            AttemptStatus::Running,
        ] {
            assert_eq!(
                classify_materialized_run_attempt_tick(Some(&leaf), status, None, None),
                if status == AttemptStatus::Running {
                    RunAttemptTickAction::Skip
                } else {
                    RunAttemptTickAction::TickLeaf
                }
            );
            assert_eq!(
                classify_materialized_run_attempt_tick(Some(&leaf), status, Some(&pending), None),
                RunAttemptTickAction::TickExpander
            );
            assert_eq!(
                classify_materialized_run_attempt_tick(Some(&leaf), status, None, Some(&expansion)),
                RunAttemptTickAction::TickExpander
            );
        }
        for status in [
            AttemptStatus::Succeeded,
            AttemptStatus::Failed,
            AttemptStatus::Killed,
            AttemptStatus::Skipped,
        ] {
            assert_eq!(
                classify_materialized_run_attempt_tick(Some(&leaf), status, None, Some(&expansion)),
                RunAttemptTickAction::Skip
            );
        }
    }
}

#[test]
fn round_trips_canonical_attempt_expansion_states() {
    let states = [
        AttemptExpansionState::Branch {
            child_node_ids: vec!["branch.child".to_string()],
            output_exprs: Default::default(),
        },
        AttemptExpansionState::Call {
            child_node_ids: vec!["call.child".to_string()],
            output_exprs: Default::default(),
        },
        AttemptExpansionState::Map {
            next_index: 1,
            source_byte_offset: 0,
            generation_complete: true,
        },
        AttemptExpansionState::Loop {
            iteration: 0,
            child_node_ids: vec!["loop/iter_0/child".to_string()],
            output_exprs: Default::default(),
            next_state: Default::default(),
        },
    ];

    for state in states {
        let value = state.clone().into_value();
        assert_eq!(AttemptExpansionState::from_value(&value).unwrap(), state);
    }
}

#[test]
fn exposes_canonical_status_sets() {
    assert!(AttemptStatus::Dispatched.is_live_route());
    assert!(AttemptStatus::Running.is_live_route());
    assert!(AttemptStatus::Killing.is_live_route());
    assert!(!AttemptStatus::PendingPlacement.is_live_route());

    assert!(AttemptStatus::Pending.is_cancelable());
    assert!(AttemptStatus::PendingPlacement.is_cancelable());
    assert!(AttemptStatus::Killing.is_cancelable());
    assert!(!AttemptStatus::Succeeded.is_cancelable());
}

#[test]
fn active_attempt_restore_is_status_aware() {
    use ActiveAttemptRestoreDecision::{Ignore, Restore};

    let cases = [
        (AttemptStatus::Pending, Ignore),
        (AttemptStatus::PendingPlacement, Ignore),
        (AttemptStatus::ContextPending, Ignore),
        (
            AttemptStatus::Dispatched,
            Restore {
                next_status: AttemptStatus::Dispatched,
                needs_cancellation: false,
            },
        ),
        (
            AttemptStatus::Running,
            Restore {
                next_status: AttemptStatus::Running,
                needs_cancellation: false,
            },
        ),
        (
            AttemptStatus::Killing,
            Restore {
                next_status: AttemptStatus::Killing,
                needs_cancellation: true,
            },
        ),
        (AttemptStatus::Succeeded, Ignore),
        (AttemptStatus::Failed, Ignore),
        (AttemptStatus::Skipped, Ignore),
        (AttemptStatus::Killed, Ignore),
    ];

    for (status, expected) in cases {
        assert_eq!(
            active_attempt_restore_decision(status),
            expected,
            "{status:?}"
        );
    }
}

#[test]
fn parses_attempt_status_wire_values() {
    assert_eq!(
        parse_attempt_status("context_pending"),
        Some(AttemptStatus::ContextPending)
    );
    assert_eq!(
        parse_attempt_status(" pending_placement "),
        Some(AttemptStatus::PendingPlacement)
    );
    assert_eq!(parse_attempt_status("not-a-status"), None);
}

#[test]
fn parses_attempt_control_wire_values() {
    assert_eq!(
        parse_run_attempt_tick_node_kind("expander"),
        RunAttemptTickNodeKind::Expander
    );
    assert_eq!(
        parse_run_attempt_tick_node_kind("unknown"),
        RunAttemptTickNodeKind::Other
    );
    assert_eq!(
        parse_compute_endpoint_action_attempt_match_kind("startable"),
        Some(ComputeEndpointActionAttemptMatchKind::Startable)
    );
    assert_eq!(
        parse_compute_endpoint_action_attempt_match_kind("queued"),
        None
    );
    assert_eq!(
        parse_runtime_callback_kind("block_complete"),
        Some(RuntimeCallbackKind::BlockComplete)
    );
    assert_eq!(parse_runtime_callback_kind("block_retried"), None);
    assert_eq!(
        normalize_attempt_resolution("cached"),
        Some(CACHED_RESOLUTION)
    );
    assert_eq!(normalize_attempt_resolution("unknown"), None);
}

#[test]
fn dispatch_claim_requires_pending_placement() {
    assert!(claim_attempt_dispatch_transition(AttemptStatus::PendingPlacement).is_ok());
    assert_eq!(
        claim_attempt_dispatch_transition(AttemptStatus::Dispatched),
        Err(AttemptDispatchClaimError::AlreadyDispatched)
    );
    for status in [
        AttemptStatus::Pending,
        AttemptStatus::ContextPending,
        AttemptStatus::Running,
        AttemptStatus::Killing,
        AttemptStatus::Succeeded,
        AttemptStatus::Failed,
        AttemptStatus::Skipped,
        AttemptStatus::Killed,
    ] {
        assert_eq!(
            claim_attempt_dispatch_transition(status),
            Err(AttemptDispatchClaimError::NotClaimable { from: status })
        );
    }
}

#[test]
fn dispatch_claim_is_stricter_than_generic_transition() {
    // The generic state machine keeps its same-state short-circuit for
    // repeated status reports; the claim path must not inherit it.
    assert!(
        transition_attempt_status(AttemptStatus::Dispatched, AttemptStatus::Dispatched).is_ok()
    );
    assert!(claim_attempt_dispatch_transition(AttemptStatus::Dispatched).is_err());
}

#[test]
fn allows_dispatch_and_completion_flow() {
    assert!(
        transition_attempt_status(AttemptStatus::Pending, AttemptStatus::PendingPlacement).is_ok()
    );
    assert!(
        transition_attempt_status(AttemptStatus::Running, AttemptStatus::PendingPlacement).is_ok()
    );
    assert!(
        transition_attempt_status(AttemptStatus::PendingPlacement, AttemptStatus::Dispatched)
            .is_ok()
    );
    let running =
        transition_attempt_status(AttemptStatus::Dispatched, AttemptStatus::Running).unwrap();
    assert!(running.starts_timer);

    let completed =
        transition_attempt_status(AttemptStatus::Running, AttemptStatus::Succeeded).unwrap();
    assert!(completed.completes_timer);
    assert!(completed.clears_dispatch_claim);
}

#[test]
fn failed_attempts_transition_to_failed() {
    let failed = transition_attempt_status(AttemptStatus::Running, AttemptStatus::Failed).unwrap();
    assert_eq!(failed.transition.to, AttemptStatus::Failed);
}

#[test]
fn runtime_callback_kinds_own_accepted_attempt_statuses() {
    assert_eq!(
        RuntimeCallbackKind::BlockComplete.accepted_statuses(),
        vec![
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            AttemptStatus::Killing,
        ]
    );
    assert_eq!(
        RuntimeCallbackKind::BlockFailed.accepted_statuses(),
        vec![
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            AttemptStatus::Killing,
        ]
    );
    assert_eq!(
        RuntimeCallbackKind::BlockKilled.accepted_statuses(),
        vec![
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            AttemptStatus::Killing,
        ]
    );
}

#[test]
fn kill_lifecycle_has_one_terminal_callback_path() {
    assert!(
        transition_attempt_status(AttemptStatus::Killing, AttemptStatus::PendingPlacement).is_err()
    );
    assert!(transition_attempt_status(AttemptStatus::Killing, AttemptStatus::Skipped).is_err());
    assert!(transition_attempt_status(AttemptStatus::Killing, AttemptStatus::Killed).is_err());
    assert!(transition_attempt_status(AttemptStatus::Killing, AttemptStatus::Succeeded).is_err());
    assert!(transition_attempt_status(AttemptStatus::Killing, AttemptStatus::Failed).is_err());
    let confirmed = finalize_confirmed_attempt_cancellation(AttemptStatus::Killing)
        .expect("runtime acknowledgement confirms cancellation");
    assert_eq!(confirmed.transition.to, AttemptStatus::Killed);
    assert!(confirmed.completes_timer);
    assert!(finalize_confirmed_attempt_cancellation(AttemptStatus::Running).is_err());
    let unconfirmed = finalize_unconfirmed_attempt_cancellation(AttemptStatus::Killing)
        .expect("bounded reconciliation may classify an unconfirmed cancellation");
    assert_eq!(unconfirmed.transition.to, AttemptStatus::Failed);
    assert!(unconfirmed.completes_timer);
    assert!(finalize_unconfirmed_attempt_cancellation(AttemptStatus::Running).is_err());
}

#[test]
fn decides_attempt_retries_from_the_captured_budget() {
    assert_eq!(
        attempt_retry_decision(true, 0, 2),
        AttemptRetryDecision::Retry {
            next_retry_count: 1
        }
    );
    assert_eq!(
        attempt_retry_decision(true, 1, 2),
        AttemptRetryDecision::Retry {
            next_retry_count: 2
        }
    );
    assert_eq!(
        attempt_retry_decision(true, 2, 2),
        AttemptRetryDecision::Exhausted
    );
    assert_eq!(
        attempt_retry_decision(false, 0, 2),
        AttemptRetryDecision::NoComputePool
    );
}

#[test]
fn maps_release_replay_status_to_action() {
    assert_eq!(
        attempt_claim_release_action_for_status(AttemptStatus::PendingPlacement).unwrap(),
        AttemptClaimReleaseAction::Requeued
    );
    assert_eq!(
        attempt_claim_release_action_for_status(AttemptStatus::Failed).unwrap(),
        AttemptClaimReleaseAction::Failed
    );
    assert!(attempt_claim_release_action_for_status(AttemptStatus::Running).is_err());
}

#[test]
fn terminal_attempts_do_not_reopen() {
    assert_eq!(
        transition_attempt_status(AttemptStatus::Succeeded, AttemptStatus::Running),
        Err(AttemptTransitionError::InvalidTransition {
            from: AttemptStatus::Succeeded,
            to: AttemptStatus::Running,
        })
    );
}

#[test]
fn classifies_dependency_failure_propagation() {
    assert!(attempt_dependency_failure_propagates(
        AttemptStatus::Failed,
        None
    ));
    assert!(attempt_dependency_failure_propagates(
        AttemptStatus::Killed,
        None
    ));
    assert!(attempt_dependency_failure_propagates(
        AttemptStatus::Skipped,
        Some("dep_failed")
    ));
    assert!(!attempt_dependency_failure_propagates(
        AttemptStatus::Skipped,
        Some("executed")
    ));
    assert!(!attempt_dependency_failure_propagates(
        AttemptStatus::Succeeded,
        None
    ));
}

#[test]
fn classifies_successful_terminal_attempt_results() {
    assert!(attempt_allows_successful_run_completion(
        AttemptStatus::Succeeded,
        Some("executed")
    ));
    assert!(attempt_allows_successful_run_completion(
        AttemptStatus::Skipped,
        Some("skipped")
    ));
    assert_eq!(
        [
            (AttemptStatus::Failed, None),
            (AttemptStatus::Killed, None),
            (AttemptStatus::Skipped, Some("dep_failed")),
        ]
        .map(|(status, resolution)| {
            attempt_allows_successful_run_completion(status, resolution)
        }),
        [false, false, false]
    );
}

#[test]
fn classifies_run_attempt_tick_eligibility() {
    assert_eq!(
        classify_run_attempt_tick(RunAttemptTickNodeKind::Leaf, AttemptStatus::Pending),
        RunAttemptTickAction::TickLeaf
    );
    assert_eq!(
        classify_run_attempt_tick(RunAttemptTickNodeKind::Leaf, AttemptStatus::Running),
        RunAttemptTickAction::Skip
    );
    assert_eq!(
        classify_run_attempt_tick(RunAttemptTickNodeKind::Expander, AttemptStatus::Pending),
        RunAttemptTickAction::TickExpander
    );
    assert_eq!(
        classify_run_attempt_tick(RunAttemptTickNodeKind::Expander, AttemptStatus::Running),
        RunAttemptTickAction::TickExpander
    );
    assert_eq!(
        classify_run_attempt_tick(RunAttemptTickNodeKind::Expander, AttemptStatus::Succeeded),
        RunAttemptTickAction::Skip
    );
    assert_eq!(
        classify_run_attempt_tick(RunAttemptTickNodeKind::Other, AttemptStatus::Pending),
        RunAttemptTickAction::Skip
    );
}

#[test]
fn classifies_materialized_run_attempt_tick_inputs() {
    let leaf = xt::leaf("node");
    assert_eq!(
        materialized_run_attempt_tick_inputs(Some(&leaf)),
        RunAttemptTickNodeKind::Leaf
    );
    assert_eq!(
        classify_materialized_run_attempt_tick(Some(&leaf), AttemptStatus::Pending, None, None),
        RunAttemptTickAction::TickLeaf
    );

    let static_expander = xt::expander(
        "node",
        ExecutableExpander::Call {
            workflow_key: "child".to_string(),
        },
    );
    assert_eq!(
        materialized_run_attempt_tick_inputs(Some(&static_expander)),
        RunAttemptTickNodeKind::Expander
    );
    assert_eq!(
        materialized_run_attempt_tick_inputs(None),
        RunAttemptTickNodeKind::Other
    );
}

#[test]
fn materialized_attempt_role_continues_for_expected_role() {
    let decision = materialized_attempt_role_decision(
        "leaf",
        Some(&xt::leaf("node")),
        MaterializedAttemptRole::Leaf,
    );

    assert_eq!(decision.action, MaterializedAttemptRoleAction::Continue);
    assert_eq!(decision.status, None);
}

#[test]
fn materialized_attempt_role_fails_missing_or_wrong_role() {
    let missing =
        materialized_attempt_role_decision("branch", None, MaterializedAttemptRole::Expander);
    let wrong = materialized_attempt_role_decision(
        "branch",
        Some(&xt::leaf("node")),
        MaterializedAttemptRole::Expander,
    );

    assert_eq!(missing.action, MaterializedAttemptRoleAction::Fail);
    assert_eq!(wrong.action, MaterializedAttemptRoleAction::Fail);
    assert_eq!(missing.status, Some(AttemptStatus::Failed));
    assert_eq!(
        missing.error_message.as_deref(),
        Some("Node 'branch' is missing materialized state")
    );
}

#[test]
fn extracts_materialized_leaf_dependency_node_ids() {
    let leaf = {
        let mut node = xt::leaf("node");
        node.input_exprs = std::collections::BTreeMap::from([
            (
                "dataset".into(),
                ValueExpression::Operation {
                    operator: crate::workflow_model::ExpressionOperator::Equal,
                    arguments: vec![
                        ValueExpression::OutputReference {
                            node_id: "prep".into(),
                            output_name: "dataset".into(),
                        },
                        ValueExpression::Literal(LogicalValue::String("ready".into())),
                    ],
                },
            ),
            (
                "model".into(),
                ValueExpression::OutputReference {
                    node_id: "train".into(),
                    output_name: "model".into(),
                },
            ),
        ]);
        node
    };

    assert_eq!(
        materialized_dependency_node_ids(Some(&leaf), None),
        vec!["prep".to_string(), "train".to_string()]
    );
}

#[test]
fn extracts_pre_expansion_control_dependency_node_ids() {
    let branch = {
        let mut node = xt::expander(
            "node",
            ExecutableExpander::Branch {
                condition: ValueExpression::OutputReference {
                    node_id: "gate".into(),
                    output_name: "keep".into(),
                },
                then_ir: xt::empty_ir(),
                else_ir: None,
            },
        );
        node.input_exprs = std::collections::BTreeMap::from([(
            "dataset".into(),
            ValueExpression::OutputReference {
                node_id: "prep".into(),
                output_name: "dataset".into(),
            },
        )]);
        node
    };
    assert_eq!(
        materialized_dependency_node_ids(Some(&branch), None),
        vec!["gate".to_string(), "prep".to_string()]
    );

    let loop_node = {
        let mut node = xt::expander(
            "node",
            ExecutableExpander::Loop {
                state: std::collections::BTreeMap::from([(
                    "cursor".into(),
                    ValueExpression::OutputReference {
                        node_id: "cursor_seed".into(),
                        output_name: "value".into(),
                    },
                )]),
                continue_condition: ValueExpression::OutputReference {
                    node_id: "gate".into(),
                    output_name: "keep".into(),
                },
                body_ir: xt::empty_ir(),
                next_state: vec![],
                max_iterations: Some(1),
            },
        );
        node.input_exprs = std::collections::BTreeMap::from([(
            "dataset".into(),
            ValueExpression::OutputReference {
                node_id: "prep".into(),
                output_name: "dataset".into(),
            },
        )]);
        node
    };
    assert_eq!(
        materialized_dependency_node_ids(Some(&loop_node), None),
        vec![
            "cursor_seed".to_string(),
            "gate".to_string(),
            "prep".to_string()
        ]
    );
}

#[test]
fn ignores_control_dependency_node_ids_after_expansion() {
    let map_node = {
        let mut node = xt::expander(
            "node",
            ExecutableExpander::Map {
                collection: ValueExpression::OutputReference {
                    node_id: "fan".into(),
                    output_name: "items".into(),
                },
                item_arg: "item".to_string(),
                body_ir: xt::empty_ir(),
                max_items: Some(1),
                min_success_ratio: None,
            },
        );
        node.input_exprs = std::collections::BTreeMap::from([(
            "dataset".into(),
            ValueExpression::OutputReference {
                node_id: "prep".into(),
                output_name: "dataset".into(),
            },
        )]);
        node
    };

    assert_eq!(
        materialized_dependency_node_ids(
            Some(&map_node),
            Some(&AttemptExpansionState::Map {
                next_index: 0,
                source_byte_offset: 0,
                generation_complete: true
            })
        ),
        vec!["prep".to_string()]
    );
    assert!(materialized_dependency_node_ids(None, None).is_empty());
}

#[test]
fn constructs_static_nodes_pruned_by_seed_boundaries() {
    fn node(mode: &str, dependencies: &[&str]) -> ExecutableNode {
        {
            let mut node = xt::leaf("node");
            node.input_exprs = dependencies
                .iter()
                .enumerate()
                .map(|(index, dependency)| {
                    (
                        format!("input_{index}"),
                        ValueExpression::OutputReference {
                            node_id: (*dependency).to_string(),
                            output_name: "data".into(),
                        },
                    )
                })
                .collect();
            node.policy = xt::policy(serde_json::json!({"resolution_policy": {"mode": mode}}));
            node
        }
    }

    let nodes = BTreeMap::from([
        ("seed_input".to_string(), node("cache", &[])),
        ("seeded".to_string(), node("seed", &["seed_input"])),
        ("live_input".to_string(), node("cache", &[])),
        (
            "terminal".to_string(),
            node("cache", &["seeded", "live_input"]),
        ),
    ]);

    assert_eq!(
        materialized_nodes_pruned_by_seeds(&nodes),
        BTreeSet::from(["seed_input".to_string()])
    );
}

#[test]
fn extracts_materialized_required_output_names() {
    use crate::workflow_compile_native::compile_expander;
    use crate::workflow_model::{
        LoopNode, NamedValueExpression, ValueExpression, WorkflowIr, WorkflowNodeKind,
    };

    let workflow_outputs = [NamedValueExpression {
        name: "result".into(),
        value: ValueExpression::OutputReference {
            node_id: "target".into(),
            output_name: "final".into(),
        },
    }];
    let loop_kind = compile_expander(&WorkflowNodeKind::Loop(LoopNode {
        initial_state: vec![NamedValueExpression {
            name: "cursor".to_string(),
            value: ValueExpression::OutputReference {
                node_id: "target".to_string(),
                output_name: "cursor".to_string(),
            },
        }],
        body_ir: WorkflowIr {
            nodes: Vec::new(),
            outputs: Vec::new(),
        },
        next_state: vec![NamedValueExpression {
            name: "cursor".to_string(),
            value: ValueExpression::OutputReference {
                node_id: "target".to_string(),
                output_name: "next_cursor".to_string(),
            },
        }],
        continue_condition: ValueExpression::OutputReference {
            node_id: "target".to_string(),
            output_name: "keep".to_string(),
        },
        max_iterations: Some(7),
    }))
    .expect("project native loop kind");
    let states = vec![
        MaterializedRequiredOutputAttemptState {
            materialized_node: Some({
                let mut node = xt::leaf("node");
                node.input_exprs = std::collections::BTreeMap::from([(
                    "dataset".into(),
                    ValueExpression::OutputReference {
                        node_id: "target".into(),
                        output_name: "dataset".into(),
                    },
                )]);
                node
            }),
            expansion_state: None,
        },
        MaterializedRequiredOutputAttemptState {
            materialized_node: Some({
                let mut node = xt::expander(
                    "node",
                    ExecutableExpander::Branch {
                        condition: ValueExpression::OutputReference {
                            node_id: "target".into(),
                            output_name: "flag".into(),
                        },
                        then_ir: xt::empty_ir(),
                        else_ir: None,
                    },
                );
                node.input_exprs = Default::default();
                node
            }),
            expansion_state: None,
        },
        MaterializedRequiredOutputAttemptState {
            materialized_node: Some({
                let mut node = xt::expander("node", loop_kind);
                node.input_exprs = Default::default();
                node
            }),
            expansion_state: Some(
                AttemptExpansionState::from_value(&serde_json::json!({
                    "kind": "loop",
                    "iteration": 0,
                    "child_node_ids": [],
                    "output_exprs": {
                        "loop_result": {
                            "type": "output_ref",
                            "node_id": "target",
                            "output_name": "loop_result"
                        }
                    },
                    "next_state": {
                        "cursor": {
                            "type": "output_ref",
                            "node_id": "target",
                            "output_name": "expanded_cursor"
                        }
                    }
                }))
                .unwrap(),
            ),
        },
        MaterializedRequiredOutputAttemptState {
            materialized_node: Some(xt::leaf("node")),
            expansion_state: Some(
                AttemptExpansionState::from_value(&serde_json::json!({
                    "kind": "map",
                    "next_index": 1,
                    "source_byte_offset": 0,
                    "generation_complete": true
                }))
                .unwrap(),
            ),
        },
    ];

    assert_eq!(
        materialized_required_output_names("target", &workflow_outputs, &states),
        vec![
            "cursor".to_string(),
            "dataset".to_string(),
            "expanded_cursor".to_string(),
            "final".to_string(),
            "flag".to_string(),
            "keep".to_string(),
            "loop_result".to_string(),
            "next_cursor".to_string(),
        ]
    );
    assert!(materialized_required_output_names("", &workflow_outputs, &states).is_empty());
}

#[test]
fn materialized_cache_identity_uses_typed_nested_values() {
    use crate::{
        logical_value::{ArtifactRef, LogicalValue},
        runtime_input::RuntimeInput,
    };
    let node = xt::leaf("consumer");
    let id = uuid::Uuid::new_v4();
    let reference = |name: &str| {
        RuntimeInput::NewValue(LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: id.to_string(),
            name: Some(name.into()),
            external_uri: None,
            content: None,
        }))
    };
    let key = |input: RuntimeInput| {
        materialized_effective_cache_key(
            &node,
            Some(&serde_json::json!({"batch": input})),
            &[],
            &[],
            &[],
        )
        .unwrap()
    };
    assert_eq!(
        key(RuntimeInput::List(vec![reference("before")])),
        key(RuntimeInput::List(vec![reference("after")]))
    );
    let literal = |text: &str| {
        RuntimeInput::NewValue(
            LogicalValue::from_exact_json(&serde_json::json!({
                "__artifact_ref__": true, "artifact_id": id, "name": text
            }))
            .unwrap(),
        )
    };
    assert_ne!(
        key(literal("before")),
        key(literal("after")),
        "literal dictionary fields must affect identity"
    );
    assert_ne!(key(literal("before")), key(reference("before")));
    assert!(materialized_effective_cache_key(
        &node,
        Some(&serde_json::json!({"batch": RuntimeInput::ExistingExecutionOutput(id)})),
        &[],
        &[],
        &[]
    )
    .is_err());
}

#[test]
fn materialized_cache_identity_preserves_reuse_and_invalidates_recomputation() {
    let materialized_node = {
        let mut node = xt::leaf("invert");
        node.input_exprs = std::collections::BTreeMap::from([(
            "dataset".into(),
            ValueExpression::OutputReference {
                node_id: "prepare".into(),
                output_name: "dataset".into(),
            },
        )]);
        node.code_ref =
            serde_json::from_value(serde_json::json!({"repo_url": "repo", "commit_sha": "sha"}))
                .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.config = serde_json::json!({}).as_object().unwrap().clone();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node
    };
    let upstream_attempts = [EffectiveCacheDependencyAttemptState {
        node_id: "prepare".to_string(),
        effective_cache_key: Some("prepare-cache-key".to_string()),
    }];
    let generation = uuid::Uuid::new_v4();

    let key = |execution_output_id: uuid::Uuid,
               _artifact_id: uuid::Uuid,
               output_generation_id: uuid::Uuid| {
        materialized_effective_cache_key(
            &materialized_node,
            Some(&serde_json::json!({
                "dataset": crate::runtime_input::RuntimeInput::List(vec![
                    crate::runtime_input::RuntimeInput::ExistingExecutionOutput(execution_output_id)
                ])
            })),
            &["prepare".to_string()],
            &upstream_attempts,
            &[EffectiveCacheDependencyOutputState {
                node_id: "prepare".to_string(),
                output_name: "dataset".to_string(),
                execution_output_id,
                output_generation_id,
            }],
        )
        .unwrap()
    };

    let first = key(uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), generation);
    let cached_replay = key(uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), generation);
    let recomputed = key(
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
    );

    assert_eq!(first, cached_replay);
    assert_ne!(first, recomputed);
}

#[test]
fn materialized_cache_identity_keeps_direct_artifact_identity() {
    let materialized_node = {
        let mut node = xt::leaf("invert");
        node.code_ref =
            serde_json::from_value(serde_json::json!({"repo_url": "repo", "commit_sha": "sha"}))
                .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.config = serde_json::json!({}).as_object().unwrap().clone();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node
    };
    let key = |artifact_id: uuid::Uuid| {
        materialized_effective_cache_key(
            &materialized_node,
            Some(&serde_json::json!({
                "dataset": crate::runtime_input::RuntimeInput::NewValue(LogicalValue::ArtifactRef(crate::logical_value::ArtifactRef {
                    artifact_id: artifact_id.to_string(), name: None, external_uri: None, content: None,
                }))
            })),
            &[],
            &[],
            &[],
        ).unwrap()
    };

    assert_ne!(key(uuid::Uuid::new_v4()), key(uuid::Uuid::new_v4()));
}

#[test]
fn materialized_cache_identity_tracks_control_output_generation_when_value_matches() {
    let materialized_node = {
        let mut node = xt::leaf("consume");
        node.input_exprs = std::collections::BTreeMap::from([(
            "accepted".into(),
            ValueExpression::OutputReference {
                node_id: "evaluate".into(),
                output_name: "accepted".into(),
            },
        )]);
        node.code_ref =
            serde_json::from_value(serde_json::json!({"repo_url": "repo", "commit_sha": "sha"}))
                .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.config = serde_json::json!({}).as_object().unwrap().clone();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node
    };
    let upstream_attempts = [EffectiveCacheDependencyAttemptState {
        node_id: "evaluate".to_string(),
        effective_cache_key: Some("evaluate-cache-key".to_string()),
    }];
    let key = |execution_output_id: uuid::Uuid, output_generation_id: uuid::Uuid| {
        materialized_effective_cache_key(
            &materialized_node,
            Some(&serde_json::json!({"accepted": crate::runtime_input::RuntimeInput::NewValue(LogicalValue::Bool(true))})),
            &["evaluate".to_string()],
            &upstream_attempts,
            &[EffectiveCacheDependencyOutputState {
                node_id: "evaluate".to_string(),
                output_name: "accepted".to_string(),
                execution_output_id,
                output_generation_id,
            }],
        ).unwrap()
    };
    let generation = uuid::Uuid::new_v4();

    let first = key(uuid::Uuid::new_v4(), generation);
    let cached_replay = key(uuid::Uuid::new_v4(), generation);
    let recomputed_same_value = key(uuid::Uuid::new_v4(), uuid::Uuid::new_v4());

    assert_eq!(first, cached_replay);
    assert_ne!(first, recomputed_same_value);
}

#[test]
fn extracts_materialized_dependency_output_references() {
    let exact_output_id = uuid::Uuid::new_v4();
    let node = {
        let mut node = xt::expander(
            "node",
            ExecutableExpander::Branch {
                condition: ValueExpression::OutputReference {
                    node_id: "quality".into(),
                    output_name: "accepted".into(),
                },
                then_ir: xt::empty_ir(),
                else_ir: None,
            },
        );
        node.input_exprs =
            crate::workflow_model::executable::stored_expressions::from_value(serde_json::json!({
                "items": {
                    "type": "list",
                    "items": [
                        {
                            "type": "output_ref",
                            "node_id": "prepare",
                            "output_name": "dataset"
                        },
                        {
                            "type": "execution_output_ref",
                            "execution_output_id": exact_output_id
                        }
                    ]
                }
            }))
            .unwrap();
        node
    };

    assert_eq!(
        materialized_dependency_output_references(Some(&node), None),
        vec![
            MaterializedOutputReference::NodeOutput {
                node_id: "prepare".to_string(),
                output_name: "dataset".to_string(),
            },
            MaterializedOutputReference::NodeOutput {
                node_id: "quality".to_string(),
                output_name: "accepted".to_string(),
            },
            MaterializedOutputReference::ExecutionOutput {
                execution_output_id: exact_output_id,
            },
        ]
    );
}

#[test]
fn derives_materialized_executable_specs() {
    let leaf = {
        let mut node = xt::leaf("node");
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.block_key = "blocks/train.py:train".to_string();
            leaf.language = "python".to_string();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node
    };
    assert_eq!(
        materialized_executable_spec(Some(&leaf)),
        Some(MaterializedExecutableSpec {
            kind: "sdk_block".to_string(),
            file_path: "blocks/train.py".to_string(),
            entrypoint: "train".to_string(),
            language: "python".to_string(),
        })
    );

    let static_expander = xt::expander(
        "node",
        ExecutableExpander::Call {
            workflow_key: "workflows/static.py:expand".to_string(),
        },
    );
    assert_eq!(materialized_executable_spec(Some(&static_expander)), None);
}

#[test]
fn executable_fields_remain_typed_for_worker_projection() {
    let mut node = xt::leaf("train");
    node.input_exprs.insert(
        "dataset".into(),
        ValueExpression::OutputReference {
            node_id: "prep".into(),
            output_name: "dataset".into(),
        },
    );
    if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
        leaf.config.insert("lr".into(), serde_json::json!(0.1));
    }
    assert!(
        matches!(&node.input_exprs["dataset"], ValueExpression::OutputReference{node_id, ..} if node_id == "prep")
    );
    assert_eq!(node.leaf().unwrap().config["lr"], 0.1);
    assert_eq!(node.leaf().unwrap().environment.executable, ["python"]);
}

#[test]
fn stored_static_call_requires_a_valid_workflow_key() {
    let static_expander = xt::expander(
        "node",
        ExecutableExpander::Call {
            workflow_key: "workflows/static.py:expand".to_string(),
        },
    );
    let mut malformed = static_expander.to_storage_json();
    malformed["kind"]["spec"]["workflow_key"] = serde_json::json!(" ");
    assert!(ExecutableNode::from_storage_json(malformed).is_err());
}

#[test]
fn derives_materialized_inline_expander_fragment_specs() {
    use crate::workflow_model::{
        CallNode, CallSource, NamedValueExpression, ValueExpression, WorkflowIr, WorkflowNode,
        WorkflowNodeKind,
    };
    let ir = |id: &str| WorkflowIr {
        nodes: vec![WorkflowNode {
            id: id.to_string(),
            label: id.to_string(),
            kind: WorkflowNodeKind::Call(CallNode {
                source: CallSource::Block("blocks.py:block".to_string()),
                code_selector: None,
                allow_failure: false,
            }),
            inputs: Vec::new(),
        }],
        outputs: Vec::new(),
    };
    let branch = xt::expander(
        "node",
        ExecutableExpander::Branch {
            condition: ValueExpression::Literal(LogicalValue::Bool(true)),
            then_ir: ir("then"),
            else_ir: None,
        },
    );
    let selected = materialized_branch_fragment_spec(Some(&branch), true).expect("branch fragment");
    assert_eq!(selected.workflow_spec.ir.nodes[0].id, "then");
    let empty =
        materialized_branch_fragment_spec(Some(&branch), false).expect("empty branch fragment");
    assert!(empty.workflow_spec.ir.nodes.is_empty());
    assert!(empty.workflow_spec.ir.outputs.is_empty());

    let map = xt::expander(
        "node",
        ExecutableExpander::Map {
            collection: ValueExpression::Literal(LogicalValue::List(vec![])),
            item_arg: "item".to_string(),
            body_ir: ir("body"),
            max_items: Some(1_000),
            min_success_ratio: None,
        },
    );
    let map_spec = materialized_map_fragment_spec(Some(&map)).expect("map fragment");
    assert_eq!(map_spec.item_arg, "item");
    assert_eq!(map_spec.workflow_spec.ir.nodes[0].id, "body");

    let next_state = vec![NamedValueExpression {
        name: "cursor".to_string(),
        value: ValueExpression::Literal(LogicalValue::Integer("2".to_string())),
    }];
    let loop_node = xt::expander(
        "node",
        ExecutableExpander::Loop {
            state: Default::default(),
            continue_condition: ValueExpression::Literal(LogicalValue::Bool(false)),
            body_ir: ir("loop_body"),
            next_state,
            max_iterations: Some(7),
        },
    );
    let loop_spec = materialized_loop_fragment_spec(Some(&loop_node)).expect("loop fragment");
    assert_eq!(loop_spec.workflow_spec.ir.nodes[0].id, "loop_body");
    assert_eq!(loop_spec.next_state[0].name, "cursor");
    assert_eq!(loop_spec.max_iterations, Some(7));
}

#[test]
fn rejects_invalid_materialized_inline_expander_fragment_specs_at_storage_boundary() {
    let map = xt::expander(
        "map",
        ExecutableExpander::Map {
            collection: ValueExpression::Literal(LogicalValue::List(vec![])),
            item_arg: "item".into(),
            body_ir: xt::empty_ir(),
            max_items: Some(10),
            min_success_ratio: None,
        },
    );
    for field in ["item_arg", "body_ir", "collection"] {
        let mut stored = map.to_storage_json();
        stored["kind"]["spec"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(
            ExecutableNode::from_storage_json(stored).is_err(),
            "{field}"
        );
    }
    let mut stored = map.to_storage_json();
    stored["kind"]["spec"]
        .as_object_mut()
        .unwrap()
        .remove("max_items");
    let unbounded = ExecutableNode::from_storage_json(stored.clone()).unwrap();
    assert!(materialized_map_fragment_spec(Some(&unbounded))
        .unwrap()
        .max_items
        .is_none());
    stored["kind"]["spec"]["max_items"] = serde_json::json!(0);
    assert!(ExecutableNode::from_storage_json(stored).is_err());
    let loop_node = xt::expander(
        "loop",
        ExecutableExpander::Loop {
            state: Default::default(),
            continue_condition: ValueExpression::Literal(LogicalValue::Bool(false)),
            body_ir: xt::empty_ir(),
            next_state: vec![],
            max_iterations: Some(2),
        },
    );
    let mut stored = loop_node.to_storage_json();
    stored["kind"]["spec"]["next_state"] = serde_json::json!({});
    assert!(ExecutableNode::from_storage_json(stored).is_err());
}

#[test]
fn reads_only_canonical_declared_leaf_outputs() {
    let mut node = xt::leaf("leaf");
    if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
        leaf.output_names = vec!["alpha".into(), "zeta".into()];
    }
    assert_eq!(
        materialized_leaf_declared_output_names(Some(&node), "leaf").unwrap(),
        BTreeSet::from(["alpha".into(), "zeta".into()])
    );
    for invalid in [
        serde_json::json!(["zeta", "alpha"]),
        serde_json::json!(["alpha", "alpha"]),
        serde_json::json!([" alpha"]),
        serde_json::Value::Null,
    ] {
        let mut stored = node.to_storage_json();
        stored["kind"]["spec"]["output_names"] = invalid;
        assert!(ExecutableNode::from_storage_json(stored).is_err());
    }
    let mut stored = node.to_storage_json();
    stored["kind"]["spec"]
        .as_object_mut()
        .unwrap()
        .remove("output_names");
    assert!(ExecutableNode::from_storage_json(stored).is_err());
}

#[test]
fn materialized_effective_cache_key_ignores_static_expander_config() {
    let materialized_node = {
        let mut node = xt::expander(
            "branch",
            ExecutableExpander::Branch {
                condition: ValueExpression::Literal(LogicalValue::Bool(true)),
                then_ir: xt::empty_ir(),
                else_ir: None,
            },
        );
        node.code_ref = serde_json::from_value(serde_json::json!({
            "repo_url": "repo",
            "commit_sha": "abc"
        }))
        .unwrap();
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node
    };

    assert_eq!(
        materialized_effective_cache_key(
            &materialized_node,
            Some(&serde_json::json!({})),
            &[],
            &[],
            &[],
        )
        .unwrap(),
        compute_effective_cache_key(
            "repo",
            "abc",
            "branch",
            serde_json::json!({
                "__workflow_inputs__": {},
                "__workflow_output_generations__": [],
            }),
            vec![],
        )
    );
}

#[test]
fn exposes_runtime_state_update_accepted_statuses() {
    assert_eq!(
        attempt_runtime_state_update_accepted_statuses(),
        vec![
            AttemptStatus::Pending,
            AttemptStatus::ContextPending,
            AttemptStatus::PendingPlacement,
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            AttemptStatus::Killing,
        ]
    );
}

#[test]
fn exposes_compute_endpoint_action_match_statuses() {
    assert_eq!(
        compute_endpoint_action_attempt_match_accepted_statuses(
            ComputeEndpointActionAttemptMatchKind::Live
        ),
        vec![
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            AttemptStatus::Killing,
        ]
    );
    assert_eq!(
        compute_endpoint_action_attempt_match_accepted_statuses(
            ComputeEndpointActionAttemptMatchKind::Startable
        ),
        vec![AttemptStatus::Dispatched, AttemptStatus::Running]
    );
    assert_eq!(
        attempt_lease_renewal_accepted_statuses(),
        vec![AttemptStatus::Dispatched]
    );
}

#[test]
fn classifies_attempt_dependency_decision() {
    let dependency_node_ids = vec![
        " downstream ".to_string(),
        "missing".to_string(),
        "upstream".to_string(),
        "upstream".to_string(),
    ];
    let attempts = vec![
        DependencyAttemptState {
            node_id: "upstream".to_string(),
            status: AttemptStatus::Failed,
            resolution: Some("executed".to_string()),
            allow_failure: false,
        },
        DependencyAttemptState {
            node_id: "downstream".to_string(),
            status: AttemptStatus::Succeeded,
            resolution: Some("executed".to_string()),
            allow_failure: false,
        },
    ];

    let decision = attempt_dependencies_decision(&dependency_node_ids, &attempts);

    assert_eq!(decision.failed_node_ids, vec!["upstream"]);
    assert!(!decision.all_succeeded);
    assert_eq!(
        decision.failure_message.as_deref(),
        Some("Skipped: upstream dependency failed (upstream)")
    );
}

#[test]
fn dependency_decision_requires_every_dependency_to_succeed() {
    let dependency_node_ids = vec!["a".to_string(), "b".to_string()];
    let attempts = vec![
        DependencyAttemptState {
            node_id: "a".to_string(),
            status: AttemptStatus::Succeeded,
            resolution: Some("executed".to_string()),
            allow_failure: false,
        },
        DependencyAttemptState {
            node_id: "b".to_string(),
            status: AttemptStatus::Succeeded,
            resolution: Some("executed".to_string()),
            allow_failure: false,
        },
    ];

    let decision = attempt_dependencies_decision(&dependency_node_ids, &attempts);

    assert!(decision.failed_node_ids.is_empty());
    assert!(decision.all_succeeded);
    assert_eq!(decision.failure_message, None);
}

#[test]
fn leaf_dependency_closeout_skips_failed_dependencies() {
    let dependency_decision = AttemptDependencyDecision {
        failed_node_ids: vec!["upstream".to_string()],
        all_succeeded: false,
        failure_message: Some("Skipped: upstream dependency failed (upstream)".to_string()),
    };

    let decision =
        leaf_dependency_closeout_decision(AttemptStatus::Pending, None, &dependency_decision);

    assert_eq!(decision.action, LeafDependencyCloseoutAction::Skip);
    assert_eq!(decision.status, Some(AttemptStatus::Skipped));
    assert_eq!(decision.resolution.as_deref(), Some("dep_failed"));
    assert_eq!(
        decision.error_message.as_deref(),
        Some("Skipped: upstream dependency failed (upstream)")
    );
}

#[test]
fn leaf_dependency_closeout_noops_already_skipped_dep_failed() {
    let dependency_decision = AttemptDependencyDecision {
        failed_node_ids: vec!["upstream".to_string()],
        all_succeeded: false,
        failure_message: Some("Skipped: upstream dependency failed (upstream)".to_string()),
    };

    let decision = leaf_dependency_closeout_decision(
        AttemptStatus::Skipped,
        Some("dep_failed"),
        &dependency_decision,
    );

    assert_eq!(decision.action, LeafDependencyCloseoutAction::Noop);
    assert_eq!(decision.status, None);
    assert_eq!(decision.resolution, None);
    assert_eq!(decision.error_message, None);
}

#[test]
fn leaf_dependency_closeout_waits_or_continues() {
    let waiting = AttemptDependencyDecision {
        failed_node_ids: vec![],
        all_succeeded: false,
        failure_message: None,
    };
    let ready = AttemptDependencyDecision {
        failed_node_ids: vec![],
        all_succeeded: true,
        failure_message: None,
    };

    assert_eq!(
        leaf_dependency_closeout_decision(AttemptStatus::Pending, None, &waiting).action,
        LeafDependencyCloseoutAction::Wait
    );
    assert_eq!(
        leaf_dependency_closeout_decision(AttemptStatus::Pending, None, &ready).action,
        LeafDependencyCloseoutAction::Continue
    );
}

#[test]
fn expander_dependency_closeout_skips_failed_dependencies() {
    let dependency_decision = AttemptDependencyDecision {
        failed_node_ids: vec!["upstream".to_string()],
        all_succeeded: false,
        failure_message: Some("Skipped: upstream dependency failed (upstream)".to_string()),
    };

    let decision = expander_dependency_closeout_decision(&dependency_decision);

    assert_eq!(decision.action, ExpanderDependencyCloseoutAction::Skip);
    assert_eq!(decision.status, Some(AttemptStatus::Skipped));
    assert_eq!(decision.resolution.as_deref(), Some("dep_failed"));
    assert_eq!(
        decision.error_message.as_deref(),
        Some("Skipped: upstream dependency failed (upstream)")
    );
}

#[test]
fn expander_dependency_closeout_waits_or_continues() {
    let waiting = AttemptDependencyDecision {
        failed_node_ids: vec![],
        all_succeeded: false,
        failure_message: None,
    };
    let ready = AttemptDependencyDecision {
        failed_node_ids: vec![],
        all_succeeded: true,
        failure_message: None,
    };

    assert_eq!(
        expander_dependency_closeout_decision(&waiting).action,
        ExpanderDependencyCloseoutAction::Wait
    );
    assert_eq!(
        expander_dependency_closeout_decision(&ready).action,
        ExpanderDependencyCloseoutAction::Continue
    );
}

#[test]
fn expander_child_closeout_fails_on_failed_child() {
    let decision = expander_child_closeout_decision(&[ExpanderChildAttemptState {
        node_id: "child-a".to_string(),
        status: AttemptStatus::Failed,
        resolution: Some("executed".to_string()),
        error_message: None,
    }]);

    assert_eq!(decision.action, ExpanderChildCloseoutAction::Fail);
    assert_eq!(decision.status, Some(AttemptStatus::Failed));
    assert_eq!(
        decision.error_message.as_deref(),
        Some("Child node 'child-a' failed")
    );
}

#[test]
fn expander_child_closeout_skips_on_dep_failed_child() {
    let decision = expander_child_closeout_decision(&[ExpanderChildAttemptState {
        node_id: "child-a".to_string(),
        status: AttemptStatus::Skipped,
        resolution: Some("dep_failed".to_string()),
        error_message: None,
    }]);

    assert_eq!(decision.action, ExpanderChildCloseoutAction::Skip);
    assert_eq!(decision.status, Some(AttemptStatus::Skipped));
    assert_eq!(decision.resolution.as_deref(), Some("dep_failed"));
    assert_eq!(
        decision.error_message.as_deref(),
        Some("Skipped: upstream dependency failed (child-a)")
    );
}

#[test]
fn expander_child_closeout_waits_for_pending_children() {
    let decision = expander_child_closeout_decision(&[ExpanderChildAttemptState {
        node_id: "child-a".to_string(),
        status: AttemptStatus::Running,
        resolution: Some("executed".to_string()),
        error_message: None,
    }]);

    assert_eq!(decision.action, ExpanderChildCloseoutAction::Wait);
    assert_eq!(decision.blocking_node_id.as_deref(), Some("child-a"));
}

#[test]
fn expander_child_closeout_succeeds_when_all_children_succeeded() {
    let decision = expander_child_closeout_decision(&[ExpanderChildAttemptState {
        node_id: "child-a".to_string(),
        status: AttemptStatus::Succeeded,
        resolution: Some("executed".to_string()),
        error_message: None,
    }]);

    assert_eq!(decision.action, ExpanderChildCloseoutAction::Succeed);
    assert_eq!(decision.status, Some(AttemptStatus::Succeeded));
}

#[test]
fn allow_failure_dependency_does_not_propagate_failure_and_satisfies_once_terminal() {
    let waiting = attempt_dependencies_decision(
        &["optional".to_string()],
        &[DependencyAttemptState {
            node_id: "optional".to_string(),
            status: AttemptStatus::Running,
            resolution: Some("executed".to_string()),
            allow_failure: true,
        }],
    );
    assert!(waiting.failed_node_ids.is_empty());
    assert!(!waiting.all_succeeded);

    for terminal in [AttemptStatus::Failed, AttemptStatus::Killed] {
        let ready = attempt_dependencies_decision(
            &["optional".to_string()],
            &[DependencyAttemptState {
                node_id: "optional".to_string(),
                status: terminal,
                resolution: Some("executed".to_string()),
                allow_failure: true,
            }],
        );
        assert!(ready.failed_node_ids.is_empty());
        assert!(ready.all_succeeded);
    }
}

#[test]
fn map_partial_success_closeout_enforces_min_success_ratio() {
    let empty = map_partial_success_closeout_decision("sweep", 0, 0, 0.95);
    assert_eq!(empty.action, ExpanderChildCloseoutAction::Succeed);

    let pass = map_partial_success_closeout_decision("sweep", 100, 5, 0.95);
    assert_eq!(pass.action, ExpanderChildCloseoutAction::Succeed);

    let fail = map_partial_success_closeout_decision("sweep", 100, 6, 0.95);
    assert_eq!(fail.action, ExpanderChildCloseoutAction::Fail);
    assert_eq!(fail.status, Some(AttemptStatus::Failed));
    assert!(fail
        .error_message
        .as_deref()
        .unwrap_or_default()
        .contains("94/100"));

    let collect_all = map_partial_success_closeout_decision("sweep", 100, 100, 0.0);
    assert_eq!(collect_all.action, ExpanderChildCloseoutAction::Succeed);
}
