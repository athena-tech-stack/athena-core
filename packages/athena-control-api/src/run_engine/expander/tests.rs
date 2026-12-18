use super::*;
use athena_core_control::workflow_model::{
    executable::{ExecutableExpander, ExecutableNodeKind},
    executable_test_support as xt,
};
use serde_json::json;

#[test]
fn persisted_expander_ancestry_is_required_before_unexpanded_routing() {
    for mut materialized_node in [
        {
            let mut node = xt::expander(
                "node",
                ExecutableExpander::Call {
                    workflow_key: "workflows/child.py:child".to_string(),
                },
            );
            node.code_ref = serde_json::from_value(serde_json::json!({
                "repo_url": "example.com/runtime",
                "commit_sha": "runtime-sha",
            }))
            .unwrap();
            for ancestor in &mut node.expansion_ancestry {
                ancestor.repo_url = node.code_ref.repo_url.clone();
                ancestor.commit_sha = node.code_ref.commit_sha.clone();
            }
            node
        },
        {
            let mut node = xt::expander(
                "node",
                ExecutableExpander::Loop {
                    state: Default::default(),
                    continue_condition:
                        athena_core_control::workflow_model::ValueExpression::Literal(
                            athena_core_control::logical_value::LogicalValue::Bool(false),
                        ),
                    body_ir: xt::empty_ir(),
                    next_state: vec![],
                    max_iterations: Some(1),
                },
            );
            node.code_ref = serde_json::from_value(serde_json::json!({
                "repo_url": "example.com/loop",
                "commit_sha": "loop-sha",
            }))
            .unwrap();
            for ancestor in &mut node.expansion_ancestry {
                ancestor.repo_url = node.code_ref.repo_url.clone();
                ancestor.commit_sha = node.code_ref.commit_sha.clone();
            }
            node
        },
    ] {
        materialized_node.expansion_ancestry.clear();
        let error = validate_persisted_expander_ancestry(Some(&materialized_node), "expander")
            .expect_err("durable expanders must persist their exact ancestry");
        assert!(error.contains("empty expansion_ancestry"), "{error}");
    }
}

#[test]
fn persisted_expander_ancestry_is_required_before_expanded_closeout() {
    let mut node = xt::expander(
        "branch",
        ExecutableExpander::Branch {
            condition: athena_core_control::workflow_model::ValueExpression::Literal(
                athena_core_control::logical_value::LogicalValue::Bool(true),
            ),
            then_ir: xt::empty_ir(),
            else_ir: None,
        },
    );
    node.expansion_ancestry.clear();
    let error = validate_persisted_expander_ancestry(Some(&node), "expanded branch").unwrap_err();
    assert!(error.contains("empty expansion_ancestry"));
}

#[test]
fn adaptive_leaf_completion_uses_canonical_materialized_ancestry() {
    let materialized_node = {
        let mut node = xt::leaf("node");
        node.code_ref = serde_json::from_value(serde_json::json!({
            "repo_url": "example.com/runtime",
            "commit_sha": "runtime-sha",
        }))
        .unwrap();
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.block_key = "blocks/generate.py:generate".to_string();
        }
        for ancestor in &mut node.expansion_ancestry {
            ancestor.repo_url = node.code_ref.repo_url.clone();
            ancestor.commit_sha = node.code_ref.commit_sha.clone();
        }
        node.expansion_ancestry.last_mut().unwrap().resource_key =
            node.leaf().unwrap().block_key.clone();
        node.expansion_ancestry = serde_json::from_value(serde_json::json!([
            {
                "kind": "workflow",
                "repo_url": "example.com/runtime",
                "commit_sha": "runtime-sha",
                "resource_key": "workflows/root.py:root",
            },
            {
                "kind": "block",
                "repo_url": "example.com/runtime",
                "commit_sha": "runtime-sha",
                "resource_key": "blocks/generate.py:generate",
            },
        ]))
        .unwrap();
        node
    };

    let ancestry = expansion_ancestry_for_completion(&materialized_node, "generate")
        .expect("canonical leaf ancestry");
    assert_eq!(ancestry.len(), 2);
    assert_eq!(
        ancestry.last().expect("block identity").resource_key,
        "blocks/generate.py:generate"
    );
}

#[test]
fn adopted_adaptive_output_reaches_executor_lowering_by_exact_identity() {
    let execution_output_id = Uuid::new_v4();
    let projected = expression_bindings(&[NamedValueExpression {
        name: "source".to_string(),
        value: ValueExpression::Object(vec![NamedValueExpression {
            name: "nested".to_string(),
            value: ValueExpression::List(vec![ValueExpression::ExecutionOutputReference(
                execution_output_id,
            )]),
        }]),
    }]);

    assert_eq!(
        athena_core_control::workflow_model::executable::stored_expressions::to_value(&projected)
            .pointer("/source/items/nested/items/0"),
        Some(&json!({
            "type": "execution_output_ref",
            "execution_output_id": execution_output_id,
        }))
    );
}

#[tokio::test]
async fn loop_predicate_compares_exact_state_without_hydrating_unreferenced_outputs() {
    use athena_core_control::logical_value::LogicalValue;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://unused:unused@127.0.0.1:1/unused")
        .unwrap();
    let store = PgCoreControlStore::new(pool);
    let state = BTreeMap::from([
        (
            "cursor".into(),
            RuntimeInput::NewValue(LogicalValue::integer("9007199254740993").unwrap()),
        ),
        (
            "payload".into(),
            RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(Uuid::new_v4())]),
        ),
    ]);
    let condition = ValueExpression::Operation {
        operator: athena_core_control::workflow_model::ExpressionOperator::LessThanOrEqual,
        arguments: vec![
            ValueExpression::InputReference("cursor".into()),
            ValueExpression::Literal(LogicalValue::Float(9007199254740992.0)),
        ],
    };
    let result = evaluate_loop_condition(
        &crate::data_plane::DataPlaneState::default(),
        &store,
        Uuid::new_v4(),
        &condition,
        &state,
        1024,
    )
    .await
    .unwrap();
    assert_eq!(result, json!(false));
}

#[tokio::test]
async fn map_generation_resumes_and_preserves_outputs_for_empty_item_bodies() {
    use athena_core_control::logical_value::LogicalValue;
    use athena_core_control::workflow_model::{MapNode, WorkflowIr};
    for max_items in [None, Some(64)] {
        let expected = (0..130)
            .map(|index| LogicalValue::Integer(index.to_string()))
            .collect::<Vec<_>>();
        let Some(fixture) = super::super::test_support::map_fixture(MapNode {
            collection: ValueExpression::Literal(LogicalValue::List(expected.clone())),
            item_argument: "item".into(),
            body_ir: WorkflowIr {
                nodes: vec![],
                outputs: vec![NamedValueExpression {
                    name: "result".into(),
                    value: ValueExpression::InputReference("item".into()),
                }],
            },
            max_items,
            min_success_ratio: None,
        })
        .await
        else {
            return;
        };
        let data_plane = crate::data_plane::DataPlaneState::default();
        let publication = publication::PublicationServices {
            data_plane: &data_plane,
            storage_policy:
                athena_core_control_service::store::storage_usage::StorageAdmissionPolicy::hard_cap(
                    i64::MAX,
                )
                .unwrap(),
        };
        let safety = ExpansionSafetyLimits::default();
        let parent_id = fixture.attempt("producer").await.execution_attempt_id;
        for pass in 0..7 {
            // Reconstruct the reader each pass: all generation progress comes
            // from the parent and ordered item rows, including after restart.
            let store = PgCoreControlStore::new(fixture.store.pool().clone());
            let parent = store.get_attempt(parent_id).await.unwrap();
            assert!(tick_expander_attempt(
                &publication,
                &store,
                fixture.run_id,
                fixture.lab_id,
                fixture.user_id,
                &fixture.plan,
                &parent,
                safety
            )
            .await
            .unwrap());
            let parent = store.get_attempt(parent_id).await.unwrap();
            if max_items.is_some() && pass == 1 {
                assert_eq!(parent.status, AttemptStatus::Failed);
                assert!(parent
                    .error_message
                    .as_deref()
                    .unwrap()
                    .contains("exceeding max_items"));
                assert_eq!(
                    store
                        .list_map_expansion_items(parent_id, Some(63), 64)
                        .await
                        .unwrap()
                        .len(),
                    0
                );
                break;
            }
            if pass < 3 {
                assert_eq!(parent.status, AttemptStatus::Running);
                assert_eq!(
                    parent.expansion_state,
                    Some(AttemptExpansionState::Map {
                        next_index: [64, 128, 130][pass],
                        source_byte_offset: 0,
                        generation_complete: pass == 2,
                    })
                );
            } else if pass < 6 {
                assert_eq!(parent.status, AttemptStatus::Running);
                let outputs = store
                    .list_latest_execution_outputs_by_output_name(fixture.run_id, "producer", false)
                    .await
                    .unwrap();
                assert_eq!(outputs.len(), 1);
                assert_eq!(
                    store
                        .output_list_progress(outputs[0].execution_output_id)
                        .await
                        .unwrap(),
                    [64, 128, 130][pass - 3]
                );
            } else {
                assert_eq!(parent.status, AttemptStatus::Succeeded);
                let outputs = store
                    .list_latest_execution_outputs_by_output_name(fixture.run_id, "producer", false)
                    .await
                    .unwrap();
                assert_eq!(outputs.len(), 1);
                assert!(
                    matches!(&outputs[0].value, LogicalValue::ListRef(reference) if reference.item_count == 130)
                );
                let mut actual = Vec::new();
                loop {
                    let page = values::read_map_collection_page(
                        &store,
                        &data_plane,
                        fixture.lab_id,
                        &outputs[0].value,
                        actual.len() as u64,
                        0,
                        256,
                    )
                    .await
                    .unwrap();
                    assert!(
                        page.items.len() < 64,
                        "a byte budget can split a stored page"
                    );
                    actual.extend(page.items.into_iter().map(|item| item.value));
                    if page.complete {
                        break;
                    }
                }
                assert_eq!(actual, expected);
                let expected_json = json!((0..130).collect::<Vec<_>>());
                let bytes = serde_json::to_vec(&expected_json).unwrap().len();
                let expression =
                    ValueExpression::ExecutionOutputReference(outputs[0].execution_output_id);
                assert_eq!(
                    values::evaluate_expr(
                        Some(&data_plane),
                        &store,
                        fixture.run_id,
                        &expression,
                        &Map::new(),
                        EvalMode::Control,
                        bytes
                    )
                    .await
                    .unwrap(),
                    expected_json
                );
                assert!(values::evaluate_expr(
                    Some(&data_plane),
                    &store,
                    fixture.run_id,
                    &expression,
                    &Map::new(),
                    EvalMode::Control,
                    bytes - 1
                )
                .await
                .is_err());
            }
            assert_eq!(
                store.list_run_attempts(fixture.run_id).await.unwrap().len(),
                1,
                "constant-output map items need no artificial execution attempts"
            );
            fixture.settle_policy().await;
        }
    }
}

#[tokio::test]
async fn map_output_pages_account_for_canonical_artifact_metadata() {
    use athena_core_control::logical_value::{ArtifactRef, LogicalValue};
    use athena_core_control::workflow_model::{MapNode, WorkflowIr};
    let artifact_id = Uuid::new_v4();
    let reference = LogicalValue::ArtifactRef(ArtifactRef {
        artifact_id: artifact_id.to_string(),
        name: None,
        external_uri: None,
        content: None,
    });
    let Some(fixture) = super::super::test_support::map_fixture(MapNode {
        collection: ValueExpression::Literal(LogicalValue::List(vec![LogicalValue::Null; 3])),
        item_argument: "item".into(),
        body_ir: WorkflowIr {
            nodes: vec![],
            outputs: vec![NamedValueExpression {
                name: "result".into(),
                value: ValueExpression::Literal(reference),
            }],
        },
        max_items: None,
        min_success_ratio: None,
    })
    .await
    else {
        return;
    };
    let uri = format!("https://example.test/{}", "x".repeat(1500 * 1024));
    sqlx::query!("INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, external_uri, tags, metadata) VALUES ($1, $2, $3, 'large-annotation', 'external', $4, '{}', '{}')", artifact_id, fixture.lab_id, fixture.run_id, uri)
        .execute(fixture.store.pool()).await.unwrap();
    let data_plane = crate::data_plane::DataPlaneState::default();
    let services = publication::PublicationServices {
        data_plane: &data_plane,
        storage_policy:
            athena_core_control_service::store::storage_usage::StorageAdmissionPolicy::hard_cap(
                i64::MAX,
            )
            .unwrap(),
    };
    let parent_id = fixture.attempt("producer").await.execution_attempt_id;
    for pass in 0..12 {
        let parent = fixture.store.get_attempt(parent_id).await.unwrap();
        if parent.status == AttemptStatus::Succeeded {
            break;
        }
        assert!(pass < 11, "bounded pages must eventually complete");
        assert!(tick_expander_attempt(
            &services,
            &fixture.store,
            fixture.run_id,
            fixture.lab_id,
            fixture.user_id,
            &fixture.plan,
            &parent,
            ExpansionSafetyLimits::default()
        )
        .await
        .unwrap());
        fixture.settle_policy().await;
    }
    assert_eq!(
        fixture.store.get_attempt(parent_id).await.unwrap().status,
        AttemptStatus::Succeeded
    );
    let outputs = fixture
        .store
        .list_latest_execution_outputs_by_output_name(fixture.run_id, "producer", false)
        .await
        .unwrap();
    assert_eq!(outputs.len(), 1);
    let LogicalValue::ListRef(reference) = &outputs[0].value else {
        panic!("list output");
    };
    let mut next = 0;
    let mut pages = 0;
    while let Some(page) = fixture
        .store
        .read_output_list_page(fixture.lab_id, reference, next)
        .await
        .unwrap()
    {
        assert!(page.item_count < 64);
        next += u64::from(page.item_count);
        pages += 1;
        let LogicalValue::List(items) = page.output.value else {
            panic!("typed references must remain typed");
        };
        for item in items {
            let LogicalValue::ArtifactRef(item) = item else {
                panic!("artifact");
            };
            assert_eq!(item.artifact_id, artifact_id.to_string());
            assert_eq!(item.external_uri.as_deref(), Some(uri.as_str()));
        }
    }
    assert_eq!(next, 3);
    assert_eq!(pages, 3);
}
