//! Structured output persistence/reuse without an object-store client or payload bytes.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control::logical_value::{ArtifactRef, BlobRef, LogicalValue, ObjectField};
use athena_core_control_service::store::{
    EventQueryDirection, EventQueryFilter, ExecutionOutputCreate, ExecutionOutputOwner,
    ExecutionOutputTarget, ManagedExecutionOutputSource, PgCoreControlStore,
    RunEventCursorPosition, RUN_OUTPUT_NODE_ID,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use std::collections::BTreeMap;
use uuid::Uuid;

#[tokio::test]
async fn nested_output_reuse_preserves_artifact_identity_and_notifies_destination() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        eprintln!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("structured-{user_id}@example.test"),
    )
    .await;
    let team_id = sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) VALUES ($1, $2, 7)",
        Uuid::new_v4(),
        team_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let lab_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Structured outputs', $4, 'main')",
        lab_id, user_id, team_id, format!("structured-{lab_id}")).execute(&pool).await.unwrap();
    let experiment_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO experiments (id, lab_id, name, status, plan) VALUES ($1, $2, 'Structured outputs', 'active', '{}'::jsonb)",
        experiment_id, lab_id).execute(&pool).await.unwrap();
    let runs = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    for (index, run_id) in runs.iter().enumerate() {
        sqlx::query!(
            "INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, $5, $6, 'workflow.py:main', 'succeeded')",
            run_id, lab_id, experiment_id, user_id,
            json!({"kind": "published_ref", "repo_url": "https://example.test/repo", "ref": {"kind": "branch", "name": "main"}}),
            i32::try_from(index + 1).unwrap(),
        ).execute(&pool).await.unwrap();
        sqlx::query!("INSERT INTO run_event_heads (run_id) VALUES ($1)", run_id)
            .execute(&pool)
            .await
            .unwrap();
    }
    let hash = "ab".repeat(32);
    sqlx::query!("INSERT INTO managed_artifact_blobs (id, lab_id, content_hash, size_bytes, ref_count) VALUES ($1, $2, $3, 7, 1)",
        Uuid::new_v4(), lab_id, &hash).execute(&pool).await.unwrap();
    let artifact_a = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, content_hash, size_bytes, tags, metadata) VALUES ($1, $2, $3, 'a', 'managed', $4, 7, '{}', '{}')",
        artifact_a, lab_id, runs[0], &hash,
    ).execute(&pool).await.unwrap();
    let artifact_b = Uuid::new_v4();
    let unreturned = Uuid::new_v4();
    for (artifact_id, name) in [(artifact_b, "b"), (unreturned, "unreturned")] {
        sqlx::query!(
            "INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, external_uri, tags, metadata) VALUES ($1, $2, $3, $4, 'external', 'https://example.test/artifact', '{}', '{}')",
            artifact_id, lab_id, runs[0], name,
        ).execute(&pool).await.unwrap();
    }
    let artifact = |id: Uuid, name: &str| {
        LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: id.to_string(),
            name: Some(name.to_owned()),
            external_uri: (name == "b").then(|| "https://example.test/artifact".into()),
            content: None,
        })
    };
    let value = LogicalValue::Object(vec![
        ObjectField {
            name: "items".into(),
            value: LogicalValue::List(vec![
                artifact(artifact_a, "a"),
                LogicalValue::List(vec![artifact(artifact_b, "b"), artifact(artifact_a, "a")]),
            ]),
        },
        ObjectField {
            name: "payload".into(),
            value: LogicalValue::BlobRef(BlobRef {
                blob_id: format!("sha256:{hash}"),
                content_digest: hash.clone(),
                size_bytes: 7,
                media_type: None,
                codec: Some("pickle".into()),
            }),
        },
        ObjectField {
            name: "literal".into(),
            value: LogicalValue::String("unchanged".into()),
        },
        ObjectField {
            name: "empty".into(),
            value: LogicalValue::Object(vec![]),
        },
    ]);
    let store = PgCoreControlStore::new(pool.clone());
    let generation = Uuid::new_v4();
    let source = store
        .create_execution_output(
            &format!("source-{lab_id}"),
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Run,
                lab_id,
                run_id: runs[0],
                node_id: RUN_OUTPUT_NODE_ID.into(),
                output_name: "result".into(),
                resolution_origin: "executed".into(),
                effective_cache_key: None,
                output_generation_id: generation,
                value: value.clone(),
                name: None,
                tags: vec![],
                metadata: json!({}),
                source_execution_output_id: None,
                code_sha: None,
                blob_sources: BTreeMap::from([(
                    "/payload".into(),
                    ManagedExecutionOutputSource::Artifact {
                        artifact_id: artifact_a,
                    },
                )]),
            },
        )
        .await
        .unwrap()
        .output;
    assert_eq!(source.value, value);
    assert_eq!(source.references.len(), 4);

    // The task handoff resolves metadata through the same typed input boundary.
    // There is no object-store service configured in this test.
    use athena_core_control::runtime_input::RuntimeInput;
    use athena_core_control_service::store::{execution_inputs, StoreError};
    let marker_literal = LogicalValue::from_exact_json(&json!({
        "__data_ref__": true, "__artifact_ref__": true,
        "artifact_id": "ordinary user data", "content_hash": "not a digest"
    }))
    .unwrap();
    let inputs: BTreeMap<String, RuntimeInput> = BTreeMap::from([(
        "batch".into(),
        RuntimeInput::Object(vec![
            (
                "results".into(),
                RuntimeInput::List(vec![
                    RuntimeInput::ExistingExecutionOutput(source.execution_output_id),
                    RuntimeInput::ExistingExecutionOutput(source.execution_output_id),
                ]),
            ),
            (
                "literal".into(),
                RuntimeInput::NewValue(marker_literal.clone()),
            ),
        ]),
    )]);
    let inputs = execution_inputs::decode_inputs(&serde_json::to_value(&inputs).unwrap()).unwrap();
    let mut tx = pool.begin().await.unwrap();
    let resolved = execution_inputs::resolve_inputs_tx(&mut tx, lab_id, &inputs)
        .await
        .unwrap();
    assert_eq!(execution_inputs::artifact_ids(&resolved), {
        let mut ids = vec![artifact_a.to_string(), artifact_b.to_string()];
        ids.sort();
        ids
    });
    let LogicalValue::Object(batch) = &resolved["batch"] else {
        panic!("batch object")
    };
    assert_eq!(batch[1].value, marker_literal);
    let LogicalValue::List(results) = &batch[0].value else {
        panic!("results list")
    };
    assert_eq!(results[0], results[1]);
    let LogicalValue::Object(fields) = &results[0] else {
        panic!("output object")
    };
    let LogicalValue::Object(original_fields) = &source.value else {
        panic!("source object")
    };
    assert_eq!(
        fields[1].value, original_fields[1].value,
        "blob payload remains a reference"
    );
    tx.commit().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(matches!(
        execution_inputs::resolve_inputs_tx(&mut tx, Uuid::new_v4(), &inputs).await,
        Err(StoreError::Forbidden(_))
    ));
    tx.rollback().await.unwrap();

    for (run_id, origin) in [(runs[1], "cached"), (runs[2], "seeded")] {
        let target = ExecutionOutputTarget {
            owner: ExecutionOutputOwner::Run,
            lab_id,
            run_id,
            node_id: RUN_OUTPUT_NODE_ID.into(),
            output_name: "result".into(),
            resolution_origin: origin.into(),
            effective_cache_key: None,
            code_sha: None,
        };
        let request_id = format!("clone-{run_id}");
        let cloned = store
            .clone_execution_output(&request_id, source.execution_output_id, target.clone())
            .await
            .unwrap()
            .output;
        assert_eq!(cloned.output_generation_id, generation);
        assert_eq!(
            cloned.source_execution_output_id,
            Some(source.execution_output_id)
        );
        let occurrences = sqlx::query!(
            "SELECT id, name FROM artifacts WHERE run_id = $1 ORDER BY name",
            run_id
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            occurrences.is_empty(),
            "reuse must not create artifact copies"
        );
        assert_eq!(cloned.value, source.value);
        assert_eq!(cloned.references, source.references);
        let replay = store
            .clone_execution_output(&request_id, source.execution_output_id, target)
            .await
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(
            replay.output.execution_output_id,
            cloned.execution_output_id
        );
        let events = store
            .list_events(EventQueryFilter {
                run_ids: vec![run_id],
                event_types: vec!["artifact_written".into()],
                event_name: None,
                node_id: None,
                node_id_exact: false,
                metric_steps: Default::default(),
                direction: EventQueryDirection::Forward,
                positions: vec![RunEventCursorPosition {
                    run_id,
                    position: 0,
                    snapshot_upper: i64::MAX,
                }],
                limit: 100,
            })
            .await
            .unwrap();
        assert_eq!(
            events.len(),
            2,
            "one notification per artifact, including after replay"
        );
        let mut notified_ids = events
            .iter()
            .map(|event| {
                assert_eq!(event.run_id, run_id);
                assert_eq!(event.node_id.as_deref(), Some(RUN_OUTPUT_NODE_ID));
                event.payload["artifact_id"].as_str().unwrap().to_owned()
            })
            .collect::<Vec<_>>();
        notified_ids.sort();
        let mut expected_ids = vec![artifact_a.to_string(), artifact_b.to_string()];
        expected_ids.sort();
        assert_eq!(notified_ids, expected_ids);
    }
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT ref_count FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2",
            lab_id,
            &hash
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        4
    );
    // Aggregate publication uses the same source ownership under one transaction.
    // In particular, as_data leaves keep their artifact identity, even through
    // repeated nested output references. No payload storage client exists here.
    let aggregate_target = ExecutionOutputTarget {
        owner: ExecutionOutputOwner::Run,
        lab_id,
        run_id: runs[0],
        node_id: RUN_OUTPUT_NODE_ID.into(),
        output_name: "aggregate".into(),
        resolution_origin: "executed".into(),
        effective_cache_key: None,
        code_sha: None,
    };
    let aggregate_request = format!("aggregate-{lab_id}");
    let publication = store
        .prepare_execution_output_publication(&inputs["batch"], lab_id)
        .await
        .unwrap();
    let aggregate = store
        .publish_execution_output(
            |output| output.value.validate("output"),
            &aggregate_request,
            &publication,
            aggregate_target.clone(),
        )
        .await
        .unwrap()
        .output;
    assert_eq!(aggregate.value, resolved["batch"]);
    for path in ["/results/0/payload", "/results/1/payload"] {
        assert_eq!(
            aggregate
                .references
                .iter()
                .find(|r| r.path == path)
                .unwrap()
                .artifact_id,
            Some(artifact_a)
        );
    }
    let replay = store
        .publish_execution_output(
            |output| output.value.validate("output"),
            &aggregate_request,
            &publication,
            aggregate_target,
        )
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(
        replay.output.execution_output_id,
        aggregate.execution_output_id
    );
    store
        .tombstone_execution_outputs(
            &format!("tombstone-aggregate-{lab_id}"),
            vec![aggregate.execution_output_id],
            "test".into(),
        )
        .await
        .unwrap();
    store
        .tombstone_execution_outputs(
            &format!("tombstone-{lab_id}"),
            vec![source.execution_output_id],
            "test".into(),
        )
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT ref_count FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2",
            lab_id,
            &hash
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        3,
        "tombstone releases the source output's blob leaf only"
    );

    let mut tx = pool.begin().await.unwrap();
    assert!(matches!(
        execution_inputs::resolve_inputs_tx(&mut tx, lab_id, &inputs).await,
        Err(StoreError::Conflict(_))
    ));
    tx.rollback().await.unwrap();

    // An external artifact can share a structured output with unrelated blob
    // leaves. Deleting that artifact tombstones the output and releases each
    // leaf; the deletion preview must count the unique freed bytes exactly once.
    let extra_hash = "cd".repeat(32);
    sqlx::query!("INSERT INTO managed_artifact_blobs (id, lab_id, content_hash, size_bytes, ref_count) VALUES ($1, $2, $3, 11, 0)",
        Uuid::new_v4(), lab_id, &extra_hash).execute(&pool).await.unwrap();
    sqlx::query!("UPDATE team_storage_usage SET managed_blob_bytes = managed_blob_bytes + 11 WHERE team_id = $1", team_id)
        .execute(&pool).await.unwrap();
    let blob = LogicalValue::BlobRef(BlobRef {
        blob_id: format!("sha256:{extra_hash}"),
        content_digest: extra_hash.clone(),
        size_bytes: 11,
        media_type: None,
        codec: Some("bytes".into()),
    });
    let deletion_target = store
        .create_execution_output(
            &format!("deletion-{lab_id}"),
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Run,
                lab_id,
                run_id: runs[0],
                node_id: RUN_OUTPUT_NODE_ID.into(),
                output_name: "deletion".into(),
                resolution_origin: "executed".into(),
                effective_cache_key: None,
                output_generation_id: Uuid::new_v4(),
                value: LogicalValue::List(vec![artifact(artifact_b, "b"), blob.clone(), blob]),
                name: None,
                tags: vec![],
                metadata: json!({}),
                source_execution_output_id: None,
                code_sha: None,
                blob_sources: BTreeMap::from([
                    (
                        "/1".into(),
                        ManagedExecutionOutputSource::ExistingManagedContent,
                    ),
                    (
                        "/2".into(),
                        ManagedExecutionOutputSource::ExistingManagedContent,
                    ),
                ]),
            },
        )
        .await
        .unwrap()
        .output;
    let plan = athena_core_control_service::store::artifacts_write::preview_artifact_delete(
        &pool, artifact_b,
    )
    .await
    .unwrap();
    assert_eq!(plan.execution_outputs_to_tombstone, 3);
    assert_eq!(plan.managed_bytes_to_delete, 11);
    assert!(plan.managed_bytes_shared, "artifact a still owns its blob");
    let deleted = athena_core_control_service::store::artifacts_write::delete_artifact(
        &pool, artifact_b, "test",
    )
    .await
    .unwrap();
    assert_eq!(
        deleted.plan.managed_bytes_to_delete,
        plan.managed_bytes_to_delete
    );
    assert!(store
        .get_execution_output(deletion_target.execution_output_id)
        .await
        .unwrap()
        .deleted_at
        .is_some());
    let blob = sqlx::query!("SELECT ref_count, gc_pending_at FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2", lab_id, &extra_hash)
        .fetch_one(&pool).await.unwrap();
    assert_eq!(blob.ref_count, 0);
    assert!(blob.gc_pending_at.is_some());
}

#[tokio::test]
async fn producer_deletion_preserves_input_and_output_artifacts_until_last_consumer() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        eprintln!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("structured-{user_id}@example.test"),
    )
    .await;
    let team_id = sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) VALUES ($1, $2, 7)",
        Uuid::new_v4(),
        team_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let lab_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Structured outputs', $4, 'main')",
        lab_id, user_id, team_id, format!("structured-{lab_id}")).execute(&pool).await.unwrap();
    let experiment_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO experiments (id, lab_id, name, status, plan) VALUES ($1, $2, 'Structured outputs', 'active', '{}'::jsonb)",
        experiment_id, lab_id).execute(&pool).await.unwrap();
    let runs = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    for (index, run_id) in runs.iter().enumerate() {
        sqlx::query!(
            "INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, $5, $6, 'workflow.py:main', 'succeeded')",
            run_id, lab_id, experiment_id, user_id,
            json!({"kind": "published_ref", "repo_url": "https://example.test/repo", "ref": {"kind": "branch", "name": "main"}}),
            i32::try_from(index + 1).unwrap(),
        ).execute(&pool).await.unwrap();
        sqlx::query!("INSERT INTO run_policy_state (run_id) VALUES ($1)", run_id)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query!("INSERT INTO run_event_heads (run_id) VALUES ($1)", run_id)
            .execute(&pool)
            .await
            .unwrap();
    }

    let hash = "cd".repeat(32);
    let artifact_id = Uuid::new_v4();
    let lab_artifact = Uuid::new_v4();
    sqlx::query!("INSERT INTO managed_artifact_blobs (id, lab_id, content_hash, size_bytes, ref_count) VALUES ($1, $2, $3, 7, 1)",
        Uuid::new_v4(), lab_id, &hash).execute(&pool).await.unwrap();
    sqlx::query!("INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, content_hash, size_bytes, tags, metadata) VALUES ($1, $2, $3, 'retained', 'managed', $4, 7, '{}', '{}')",
        artifact_id, lab_id, runs[0], &hash).execute(&pool).await.unwrap();
    sqlx::query!("INSERT INTO artifacts (id, lab_id, name, source_kind, external_uri, tags, metadata) VALUES ($1, $2, 'lab-owned', 'external', 'https://example.test/data', '{}', '{}')",
        lab_artifact, lab_id).execute(&pool).await.unwrap();
    let value = LogicalValue::ArtifactRef(ArtifactRef {
        artifact_id: artifact_id.to_string(),
        name: Some("retained".into()),
        external_uri: None,
        content: None,
    });
    let store = PgCoreControlStore::new(pool.clone());
    let mut output_ids = Vec::new();
    for run_id in &runs[..2] {
        let output = store
            .create_execution_output(
                &format!("output-{run_id}"),
                ExecutionOutputCreate {
                    owner: ExecutionOutputOwner::Run,
                    lab_id,
                    run_id: *run_id,
                    node_id: RUN_OUTPUT_NODE_ID.into(),
                    output_name: "result".into(),
                    resolution_origin: "executed".into(),
                    effective_cache_key: None,
                    output_generation_id: Uuid::new_v4(),
                    value: value.clone(),
                    name: None,
                    tags: vec![],
                    metadata: json!({}),
                    source_execution_output_id: None,
                    code_sha: None,
                    blob_sources: BTreeMap::new(),
                },
            )
            .await
            .unwrap()
            .output;
        output_ids.push(output.execution_output_id);
    }
    // Both kinds of input must survive, including a source output whose Run is gone.
    sqlx::query!("INSERT INTO run_input_lineage (run_id, input_path, artifact_id) VALUES ($1, '/direct', $2)", runs[2], artifact_id)
        .execute(&pool).await.unwrap();
    sqlx::query!("INSERT INTO run_input_lineage (run_id, input_path, source_execution_output_id) VALUES ($1, '/output', $2)", runs[2], output_ids[0])
        .execute(&pool).await.unwrap();
    sqlx::query!("UPDATE runs SET status = 'running' WHERE id = $1", runs[2])
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query!(
        "WITH settled AS (UPDATE run_event_heads SET policy_pending = false WHERE run_id = ANY($1) RETURNING run_id, available_sequence) UPDATE run_policy_state policy SET applied_sequence = settled.available_sequence FROM settled WHERE policy.run_id = settled.run_id",
        &runs,
    ).execute(&pool).await.unwrap();
    let deletion = store
        .delete_run(&format!("delete-{}", runs[0]), runs[0])
        .await
        .unwrap();
    assert_eq!(deletion.deleted_artifacts, 0);
    assert_eq!(
        sqlx::query_scalar!("SELECT run_id FROM artifacts WHERE id = $1", artifact_id)
            .fetch_one(&pool)
            .await
            .unwrap(),
        Some(runs[0])
    );
    assert!(!sqlx::query_scalar!(
        r#"SELECT EXISTS(SELECT 1 FROM runs WHERE id = $1) AS "exists!""#,
        runs[0]
    )
    .fetch_one(&pool)
    .await
    .unwrap());
    assert_eq!(
        store
            .get_execution_output(output_ids[0])
            .await
            .unwrap()
            .value,
        value
    );
    let mut tx = pool.begin().await.unwrap();
    let resolved = athena_core_control_service::store::execution_inputs::resolve_inputs_tx(
        &mut tx,
        lab_id,
        &BTreeMap::from([(
            "data".into(),
            athena_core_control::runtime_input::RuntimeInput::ExistingExecutionOutput(
                output_ids[0],
            ),
        )]),
    )
    .await
    .unwrap();
    assert_eq!(
        athena_core_control_service::store::execution_inputs::artifact_ids(&resolved),
        vec![artifact_id.to_string()]
    );
    tx.rollback().await.unwrap();
    store
        .delete_run(&format!("delete-{}", runs[1]), runs[1])
        .await
        .unwrap();
    assert!(sqlx::query_scalar!(
        r#"SELECT EXISTS(SELECT 1 FROM artifacts WHERE id = $1) AS "exists!""#,
        artifact_id
    )
    .fetch_one(&pool)
    .await
    .unwrap());
    sqlx::query!(
        "UPDATE runs SET status = 'succeeded' WHERE id = $1",
        runs[2]
    )
    .execute(&pool)
    .await
    .unwrap();
    let last = store
        .delete_run(&format!("delete-{}", runs[2]), runs[2])
        .await
        .unwrap();
    assert_eq!(last.deleted_artifacts, 1);
    assert!(!sqlx::query_scalar!(
        r#"SELECT EXISTS(SELECT 1 FROM artifacts WHERE id = $1) AS "exists!""#,
        artifact_id
    )
    .fetch_one(&pool)
    .await
    .unwrap());
    assert!(sqlx::query_scalar!(
        r#"SELECT EXISTS(SELECT 1 FROM artifacts WHERE id = $1) AS "exists!""#,
        lab_artifact
    )
    .fetch_one(&pool)
    .await
    .unwrap());
    let blob = sqlx::query!("SELECT ref_count, gc_pending_at FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2", lab_id, hash).fetch_one(&pool).await.unwrap();
    assert_eq!(blob.ref_count, 0);
    assert!(blob.gc_pending_at.is_some());
    assert!(store.get_execution_output(output_ids[0]).await.is_err());
}
