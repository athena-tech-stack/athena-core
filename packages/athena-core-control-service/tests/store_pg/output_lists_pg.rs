use super::*;
use athena_core_control::logical_value::ListRef;
use athena_core_control_service::store::{
    ExecutionOutputProjectionRow, ExecutionOutputPublication,
};

fn valid(_: &ExecutionOutputProjectionRow) -> Result<(), String> {
    Ok(())
}
fn invalid(_: &ExecutionOutputProjectionRow) -> Result<(), String> {
    Err("simulated delivery rejection".into())
}

fn target(seed: &Seed, run_id: Uuid, name: &str) -> ExecutionOutputTarget {
    ExecutionOutputTarget {
        owner: ExecutionOutputOwner::Run,
        lab_id: seed.lab_id,
        run_id,
        node_id: RUN_OUTPUT_NODE_ID.into(),
        output_name: name.into(),
        resolution_origin: "executed".into(),
        effective_cache_key: None,
        code_sha: None,
    }
}

async fn page(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    start: u64,
    count: u64,
) -> ExecutionOutputPublication {
    store
        .prepare_execution_output_publication(
            &RuntimeInput::List(
                (start..start + count)
                    .map(|n| RuntimeInput::NewValue(LogicalValue::integer(n.to_string()).unwrap()))
                    .collect(),
            ),
            lab_id,
        )
        .await
        .unwrap()
}

async fn settled(store: &PgCoreControlStore, runs: &[Uuid]) {
    sqlx::query!(
        "UPDATE runs SET status = 'succeeded' WHERE id = ANY($1)",
        runs
    )
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query!(
        "WITH settled AS (UPDATE run_event_heads SET policy_pending = false WHERE run_id = ANY($1) RETURNING run_id, available_sequence) UPDATE run_policy_state policy SET applied_sequence = settled.available_sequence FROM settled WHERE policy.run_id = settled.run_id",
        runs,
    ).execute(store.pool()).await.unwrap();
}

#[tokio::test]
async fn list_pages_are_atomic_ordered_replayable_and_private() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, xt::workflow(Default::default()))
        .await
        .run_id;
    let request = request_id("list-root-race");
    let (left, right) = tokio::join!(
        store.begin_output_list(valid, &request, target(&seed, run, "result"), 130),
        store.begin_output_list(valid, &request, target(&seed, run, "result"), 130),
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_ne!(left.idempotent_replay, right.idempotent_replay);
    assert_eq!(
        left.output.execution_output_id,
        right.output.execution_output_id
    );
    let id = left.output.execution_output_id;
    let reference = ListRef {
        execution_output_id: id,
        item_count: 130,
    };
    assert_eq!(store.output_list_progress(id).await.unwrap(), 0);
    assert!(store
        .read_output_list_page(seed.lab_id, &reference, 0)
        .await
        .is_err());
    assert!(store
        .clone_execution_output(
            &request_id("incomplete-list"),
            id,
            target(&seed, run, "copy")
        )
        .await
        .is_err());
    let first = page(&store, seed.lab_id, 0, 64).await;
    assert!(store
        .append_output_list_page(valid, id, 64, 64, &first)
        .await
        .is_err());
    // A rejected delivery rolls back both the page output and the page cursor.
    assert!(store
        .append_output_list_page(invalid, id, 0, 64, &first)
        .await
        .is_err());
    assert_eq!(store.output_list_progress(id).await.unwrap(), 0);
    assert_eq!(
        sqlx::query_scalar!(
            r#"SELECT COUNT(*) AS "count!" FROM execution_outputs WHERE run_id = $1"#,
            run
        )
        .fetch_one(store.pool())
        .await
        .unwrap(),
        1
    );
    let (a, b) = tokio::join!(
        store.append_output_list_page(valid, id, 0, 64, &first),
        store.append_output_list_page(valid, id, 0, 64, &first),
    );
    assert_eq!(
        a.unwrap().output.execution_output_id,
        b.unwrap().output.execution_output_id
    );
    let first_page = store.output_list_progress(id).await.unwrap();
    assert_eq!(first_page, 64);
    // Resume using a new store instance; no process-local cursor is needed.
    let resumed = PgCoreControlStore::new(store.pool().clone());
    let second = page(&store, seed.lab_id, 64, 64).await;
    resumed
        .append_output_list_page(valid, id, first_page, 64, &second)
        .await
        .unwrap();
    resumed
        .append_output_list_page(valid, id, 128, 2, &page(&store, seed.lab_id, 128, 2).await)
        .await
        .unwrap();
    assert_eq!(resumed.output_list_progress(id).await.unwrap(), 130);
    for (item, expected_start, count) in [(0, 0, 64), (63, 0, 64), (64, 64, 64), (129, 128, 2)] {
        let read = resumed
            .read_output_list_page(seed.lab_id, &reference, item)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((read.start_index, read.item_count), (expected_start, count));
        let LogicalValue::List(values) = read.output.value else {
            panic!("inline page");
        };
        assert_eq!(values.len(), count as usize);
        assert_eq!(
            values[(item - expected_start) as usize],
            LogicalValue::integer(item.to_string()).unwrap()
        );
    }
    assert!(resumed
        .read_output_list_page(seed.lab_id, &reference, 130)
        .await
        .unwrap()
        .is_none());
    assert!(resumed
        .read_output_list_page(seed.lab_id, &reference, 131)
        .await
        .is_err());
    assert!(resumed
        .read_output_list_page(Uuid::new_v4(), &reference, 0)
        .await
        .is_err());
    let listed = resumed
        .list_execution_outputs(run, None, false)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].execution_output_id, id);
    assert_eq!(
        resumed
            .list_latest_execution_outputs_by_output_name(run, RUN_OUTPUT_NODE_ID, false)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(sqlx::query_scalar!(r#"SELECT COUNT(*) AS "count!" FROM execution_output_list_pages WHERE list_output_id = $1"#, id).fetch_one(store.pool()).await.unwrap(), 3);
    // Cancellation fences a new page, while replay of committed work still succeeds.
    let other = resumed
        .begin_output_list(
            valid,
            &request_id("canceled-list"),
            target(&seed, run, "other"),
            2,
        )
        .await
        .unwrap()
        .output
        .execution_output_id;
    let single = page(&store, seed.lab_id, 0, 1).await;
    resumed
        .append_output_list_page(valid, other, 0, 1, &single)
        .await
        .unwrap();
    sqlx::query!("UPDATE runs SET status = 'killing' WHERE id = $1", run)
        .execute(store.pool())
        .await
        .unwrap();
    assert!(resumed
        .append_output_list_page(valid, other, 1, 1, &single)
        .await
        .is_err());
    resumed
        .append_output_list_page(valid, other, 0, 1, &single)
        .await
        .unwrap();
}

#[tokio::test]
async fn nested_list_reuse_retains_pages_after_producer_deletion_then_collects_them() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(
            create_run(&store, &seed, xt::workflow(Default::default()))
                .await
                .run_id,
        );
    }
    let artifact = Uuid::new_v4();
    sqlx::query!("INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, external_uri, tags, metadata) VALUES ($1, $2, $3, 'list-item', 'external', 'https://example.test/item', '{}', '{}')", artifact, seed.lab_id, runs[0])
        .execute(store.pool()).await.unwrap();
    let root = store
        .begin_output_list(
            valid,
            &request_id("retained-list"),
            target(&seed, runs[0], "result"),
            1,
        )
        .await
        .unwrap()
        .output;
    let item = store
        .prepare_execution_output_publication(
            &RuntimeInput::List(vec![RuntimeInput::NewValue(LogicalValue::ArtifactRef(
                ArtifactRef {
                    artifact_id: artifact.to_string(),
                    name: None,
                    external_uri: None,
                    content: None,
                },
            ))]),
            seed.lab_id,
        )
        .await
        .unwrap();
    let leaf_page = store
        .append_output_list_page(valid, root.execution_output_id, 0, 1, &item)
        .await
        .unwrap();
    let nested = store
        .begin_output_list(
            valid,
            &request_id("outer-list"),
            target(&seed, runs[1], "outer"),
            1,
        )
        .await
        .unwrap()
        .output;
    let item = store
        .prepare_execution_output_publication(
            &RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(
                root.execution_output_id,
            )]),
            seed.lab_id,
        )
        .await
        .unwrap();
    store
        .append_output_list_page(valid, nested.execution_output_id, 0, 1, &item)
        .await
        .unwrap();
    let alias = store
        .clone_execution_output(
            &request_id("list-alias"),
            nested.execution_output_id,
            target(&seed, runs[2], "alias"),
        )
        .await
        .unwrap()
        .output;
    assert_eq!(alias.value, nested.value);
    settled(&store, &runs).await;
    for run in &runs[..2] {
        store
            .delete_run(&request_id("delete-list-producer"), *run)
            .await
            .unwrap();
    }
    let LogicalValue::ListRef(outer_reference) = &alias.value else {
        panic!("list");
    };
    let outer_page = store
        .read_output_list_page(seed.lab_id, outer_reference, 0)
        .await
        .unwrap()
        .unwrap();
    let outer_page_id = outer_page.output.execution_output_id;
    let LogicalValue::List(items) = outer_page.output.value else {
        panic!("page");
    };
    let LogicalValue::ListRef(reference) = &items[0] else {
        panic!("nested list");
    };
    let retained_page = store
        .read_output_list_page(seed.lab_id, reference, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained_page.output, leaf_page.output);
    let path = [
        nested.execution_output_id,
        outer_page_id,
        root.execution_output_id,
        leaf_page.output.execution_output_id,
    ];
    assert_eq!(
        store
            .resolve_output_value_path(seed.lab_id, alias.execution_output_id, &path)
            .await
            .unwrap(),
        leaf_page.output
    );
    assert!(
        store
            .resolve_output_value_path(seed.lab_id, alias.execution_output_id, &path[1..])
            .await
            .is_err(),
        "cannot skip an ownership edge"
    );
    assert!(store
        .resolve_output_value_path(seed.lab_id, alias.execution_output_id, &[Uuid::new_v4()])
        .await
        .is_err());
    assert!(store
        .tombstone_execution_outputs(
            &request_id("retained-list-delete"),
            vec![root.execution_output_id],
            "still referenced".into()
        )
        .await
        .is_err());
    let deletion = store
        .delete_run(&request_id("delete-list-consumer"), runs[2])
        .await
        .unwrap();
    assert_eq!(deletion.deleted_artifacts, 1);
    assert_eq!(
        sqlx::query_scalar!(
            r#"SELECT COUNT(*) AS "count!" FROM execution_outputs WHERE run_id = ANY($1)"#,
            &runs
        )
        .fetch_one(store.pool())
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar!(
            r#"SELECT COUNT(*) AS "count!" FROM artifacts WHERE id = $1"#,
            artifact
        )
        .fetch_one(store.pool())
        .await
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn list_tombstone_reclaims_private_pages_while_preserving_the_root_tombstone() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let run = create_run(&store, &seed, xt::workflow(Default::default()))
        .await
        .run_id;
    let root = store
        .begin_output_list(
            valid,
            &request_id("tombstone-list"),
            target(&seed, run, "result"),
            1,
        )
        .await
        .unwrap()
        .output;
    let page = store
        .append_output_list_page(
            valid,
            root.execution_output_id,
            0,
            1,
            &page(&store, seed.lab_id, 0, 1).await,
        )
        .await
        .unwrap();
    settled(&store, &[run]).await;
    store
        .tombstone_execution_outputs(
            &request_id("tombstone-root"),
            vec![root.execution_output_id],
            "removed".into(),
        )
        .await
        .unwrap();
    assert!(store
        .get_execution_output(root.execution_output_id)
        .await
        .unwrap()
        .deleted_at
        .is_some());
    assert!(store
        .get_execution_output(page.output.execution_output_id)
        .await
        .is_err());
}
