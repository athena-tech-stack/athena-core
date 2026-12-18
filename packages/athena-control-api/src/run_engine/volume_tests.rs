//! Explicit large-data checks for disposable CPU/database resources.
use super::*;
use athena_core_control::{
    logical_value::LogicalValue,
    workflow_model::{
        executable::{ExecutableExpander, ExecutableNodeKind},
        MapNode, NamedValueExpression, ValueExpression, WorkflowIr,
    },
    AttemptExpansionState, AttemptStatus,
};
use athena_core_control_service::store::{
    storage_usage::StorageAdmissionPolicy, ExecutionOutputOwner, ExecutionOutputTarget,
};
use std::time::Instant;

#[tokio::test]
#[ignore = "large isolated database stress; run explicitly on disposable resources"]
async fn million_item_map_stress() {
    let count: i64 = std::env::var("ATHENA_TEST_VOLUME_MAP_ITEMS")
        .map(|value| value.parse().unwrap())
        .unwrap_or(1_000_000);
    assert!(count > 0);
    let Some(mut fixture) = test_support::map_fixture(MapNode {
        collection: ValueExpression::Literal(LogicalValue::List(vec![])),
        item_argument: "item".into(),
        body_ir: WorkflowIr {
            nodes: vec![],
            outputs: vec![NamedValueExpression {
                name: "result".into(),
                value: ValueExpression::InputReference("item".into()),
            }],
        },
        max_items: None,
        min_success_ratio: None,
    })
    .await
    else {
        panic!("ATHENA_TEST_DATABASE_URL is required for stress validation");
    };
    let parent = fixture.attempt("producer").await;
    let root = fixture
        .store
        .begin_output_list(
            |_| Ok(()),
            &Uuid::new_v4().to_string(),
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Run,
                lab_id: fixture.lab_id,
                run_id: fixture.run_id,
                node_id: "__workflow__".into(),
                output_name: "source".into(),
                resolution_origin: "executed".into(),
                effective_cache_key: None,
                code_sha: None,
            },
            count as u64,
        )
        .await
        .unwrap()
        .output;
    // Seed an already retained input in bounded physical pages, entirely in
    // PostgreSQL. No vector containing the entire input enters the test process.
    sqlx::query!(
        r#"WITH pages AS MATERIALIZED (
            SELECT gen_random_uuid() id, start, LEAST(64::bigint, $4 - start)::int count
            FROM generate_series(0, $4::bigint - 1, 64) item(start)
        ), outputs AS (
            INSERT INTO execution_outputs (id, owner_kind, lab_id, run_id, node_id, output_name,
                resolution_origin, output_generation_id, value, tags, output_metadata, is_list_page)
            SELECT page.id, 'run', $2, $3, '__workflow__', '@source/' || page.start,
                'executed', gen_random_uuid(), jsonb_build_object('kind', 'list', 'value',
                    (SELECT jsonb_agg(jsonb_build_object('kind', 'integer', 'value', n::text) ORDER BY n)
                     FROM generate_series(page.start, page.start + page.count - 1) item_values(n))),
                '[]', '{}', true
            FROM pages page RETURNING id
        ) INSERT INTO execution_output_list_pages (list_output_id, start_index, item_count, page_output_id)
          SELECT $1, page.start, page.count, page.id FROM pages page JOIN outputs ON outputs.id = page.id"#,
        root.execution_output_id, fixture.lab_id, fixture.run_id, count,
    ).execute(fixture.store.pool()).await.unwrap();
    // Bind the materialized test attempt to that admitted, retained collection.
    let expression = ValueExpression::ExecutionOutputReference(root.execution_output_id);
    let mut node = parent.materialized_node.unwrap();
    let ExecutableNodeKind::Expander(ExecutableExpander::Map { collection, .. }) = &mut node.kind
    else {
        panic!("map fixture");
    };
    *collection = expression;
    fixture
        .plan
        .execution
        .insert("producer".into(), node.clone());
    sqlx::query!(
        "UPDATE execution_attempts SET materialized_node = $2 WHERE id = $1",
        parent.execution_attempt_id,
        serde_json::to_value(node).unwrap()
    )
    .execute(fixture.store.pool())
    .await
    .unwrap();
    let data_plane = crate::data_plane::DataPlaneState::default();
    let publication = publication::PublicationServices {
        data_plane: &data_plane,
        storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
    };
    let started = Instant::now();
    let mut ticks = 0u64;
    let mut max_tick_ms = 0.0f64;
    loop {
        let store = PgCoreControlStore::new(fixture.store.pool().clone());
        let attempt = store
            .get_attempt(parent.execution_attempt_id)
            .await
            .unwrap();
        if attempt.status == AttemptStatus::Succeeded {
            break;
        }
        assert!(!attempt.status.is_terminal(), "{:?}", attempt.error_message);
        let tick_started = Instant::now();
        assert!(expander::tick_expander_attempt(
            &publication,
            &store,
            fixture.run_id,
            fixture.lab_id,
            fixture.user_id,
            &fixture.plan,
            &attempt,
            crate::config::ExpansionSafetyLimits::default()
        )
        .await
        .unwrap());
        max_tick_ms = max_tick_ms.max(tick_started.elapsed().as_secs_f64() * 1000.0);
        ticks += 1;
        fixture.settle_policy().await;
        if ticks % 1000 == 0 {
            let next = match attempt.expansion_state {
                Some(AttemptExpansionState::Map { next_index, .. }) => next_index,
                _ => 0,
            };
            println!("VOLUME_MAP_PROGRESS run={} items={count} ticks={ticks} generated={next} seconds={:.3} max_tick_ms={max_tick_ms:.3} rss={}", fixture.run_id, started.elapsed().as_secs_f64(), resident_memory());
        }
    }
    let elapsed = started.elapsed().as_secs_f64();
    let outputs = fixture
        .store
        .list_latest_execution_outputs_by_output_name(fixture.run_id, "producer", false)
        .await
        .unwrap();
    assert_eq!(outputs.len(), 1);
    let LogicalValue::ListRef(reference) = &outputs[0].value else {
        panic!("paged output");
    };
    assert_eq!(reference.item_count, count as u64);
    let mut next = 0u64;
    while let Some(page) = fixture
        .store
        .read_output_list_page(fixture.lab_id, reference, next)
        .await
        .unwrap()
    {
        assert_eq!(page.start_index, next);
        let LogicalValue::List(items) = page.output.value else {
            panic!("small scalar page");
        };
        assert_eq!(items.len(), page.item_count as usize);
        for value in items {
            assert_eq!(value, LogicalValue::Integer(next.to_string()));
            next += 1;
        }
    }
    assert_eq!(next, count as u64);
    println!("VOLUME_MAP_COMPLETE run={} items={count} ticks={ticks} seconds={elapsed:.3} items_per_second={:.3} max_tick_ms={max_tick_ms:.3} rss={}", fixture.run_id, count as f64 / elapsed, resident_memory());
}

fn resident_memory() -> String {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|line| line.starts_with("VmRSS:"))
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "external-process-monitor".into())
}
