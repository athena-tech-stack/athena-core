//! Read retained pre-L04 plans and attempts through the current store after
//! scripts/test-migrations-isolated.sh applies the hosted forward migration.

use athena_core_control::workflow_model::executable::ExecutableExpander;
use athena_core_control_service::store::PgCoreControlStore;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires the retained executable fixtures from scripts/test-migrations-isolated.sh"]
async fn upgraded_executables_load_through_current_browser_projection() {
    let url = std::env::var("ATHENA_TEST_DATABASE_URL").expect("isolated upgrade database");
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&url)
        .await
        .unwrap();
    let store = PgCoreControlStore::new(pool);
    let run_id = Uuid::parse_str("29000000-0000-0000-0000-000000000001").unwrap();
    let projection = store
        .get_run_browser_inspection(run_id)
        .await
        .expect("retained run must load through the same store projection as the runs API");
    let plan = projection.plan.compiled_plan.unwrap();
    plan.validate().unwrap();
    let block = Some(("example.test/executable-upgrade", "blocks/fixture.py:run"));
    assert_eq!(
        plan.execution_policies.resolve("leaf", block).unwrap(),
        plan.execution["leaf"].policy,
        "migrated root overrides must retain their precedence"
    );
    for node_id in ["sweep[0]/leaf", "loop/iter_2/leaf", "runtime/future/root"] {
        let policy = plan.execution_policies.resolve(node_id, block).unwrap();
        assert_eq!(policy.placement.priority, 8);
        assert_eq!(policy.placement.queue_timeout_s, 123);
        assert_eq!(policy.pool_ref.name, "eval");
    }
    let authored = athena_core_control::launch_policy::ExecutionPolicies::compile(Some(
        &plan.launch_snapshot["run_profile"]["execution"],
    ))
    .unwrap();
    assert_eq!(
        authored
            .resolve(r"literal.+[2](x)$^?|{}\-#&~", None)
            .unwrap()
            .placement
            .priority,
        9,
        "the SQL migration must escape literals for the native regex engine"
    );
    assert_eq!(
        authored
            .resolve("literalX2x", None)
            .unwrap()
            .placement
            .priority,
        5
    );
    assert_eq!(
        authored.resolve("leaf", block).unwrap(),
        plan.execution["leaf"].policy
    );
    assert_eq!(plan.execution.len(), 7);
    assert_eq!(projection.attempts.len(), 7);
    for attempt in &projection.attempts {
        let node = attempt.materialized_node.as_ref().unwrap();
        node.validate().unwrap();
        assert_eq!(attempt.node_id, format!("expanded.0.{}", node.plan_node_id));
        assert_eq!(node, &plan.execution[&node.plan_node_id]);
        assert_eq!(
            attempt.effective_cache_key.as_deref(),
            Some("retained-cache-key")
        );
        assert_eq!(node.policy.placement.priority, 17);
        assert_eq!(node.policy.placement.queue_timeout_s, 301);
        let data = node.input_exprs["data"].clone();
        let athena_core_control::workflow_model::ValueExpression::Literal(data) = data else {
            panic!("retained input must remain a typed literal");
        };
        assert_eq!(data.to_exact_json().unwrap()["block_id"], "user-value");
    }
    let leaf = plan.execution["leaf"].leaf().unwrap();
    assert_eq!(leaf.path_and_entrypoint().1, "run");
    assert_eq!(
        leaf.config["nested"],
        json!({
            "role": "leaf", "block_id": "authored", "kind_payload": {"type": "map"}
        })
    );
    assert_eq!(leaf.environment.environment_variables[0].name, "A");
    assert_eq!(leaf.environment.environment_variables[1].value, "last");
    let image = leaf.environment.image_spec.as_ref().unwrap();
    assert_eq!(image.build_arguments[0].name, "A");
    assert_eq!(image.build_arguments[1].value, "last");
    assert!(plan.execution["plain_leaf"]
        .leaf()
        .unwrap()
        .config_ref
        .is_none());
    assert!(matches!(plan.execution["call"].expander(),
        Some(ExecutableExpander::Call { workflow_key }) if workflow_key == "workflows/fixture.py:run"));
    assert!(matches!(plan.execution["branch"].expander(),
        Some(ExecutableExpander::Branch { then_ir, else_ir: Some(_), .. }) if then_ir.nodes.len() == 1));
    assert!(matches!(plan.execution["map"].expander(),
        Some(ExecutableExpander::Map { max_items: Some(13), item_arg, .. }) if item_arg == "item"));
    assert!(matches!(
        plan.execution["loop"].expander(),
        Some(ExecutableExpander::Loop {
            max_iterations: Some(7),
            ..
        })
    ));
}
