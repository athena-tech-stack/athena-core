//! Durable regressions for the TL-FWPI reliability audit.
use super::*;
use athena_core_control::logical_value::{EncodedValue, EncodedValueBody, ListRef, ObjectField};
use athena_core_control_service::store::execution_inputs::resolve_inputs_tx;

fn run_output(seed: &Seed, run_id: Uuid, name: &str) -> ExecutionOutputTarget {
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

#[tokio::test]
async fn jsonb_float_round_trips_preserve_publication_seed_and_cache_reuse() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let value = LogicalValue::Object(vec![ObjectField {
        name: "metrics".into(),
        value: LogicalValue::List(
            [1e-8, 1e20, -0.0, 1.0, 1e-300, 1.2345678901234567]
                .into_iter()
                .map(LogicalValue::Float)
                .collect(),
        ),
    }]);
    let (source_run, source_attempt) =
        running_claimed_attempt_with_output_names(&store, &seed, "float-source", vec!["result"])
            .await;
    store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("float-complete"),
            AttemptCallbackCommit {
                identity: compute_endpoint_callback_identity(
                    "float-source",
                    source_attempt,
                    source_run,
                    seed.compute_endpoint_id,
                    seed.compute_endpoint_backend_id,
                    seed.connection_generation,
                ),
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::from([("result".into(), value.clone())]),
                }),
                failure: None,
            },
        )
        .await
        .unwrap();
    let source = store
        .list_execution_outputs(source_run, Some("node-a"), false)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(source.value, value);

    let target = create_run(&store, &seed, default_plan()).await;
    let publication = store
        .prepare_execution_output_publication(
            &RuntimeInput::ExistingExecutionOutput(source.execution_output_id),
            seed.lab_id,
        )
        .await
        .unwrap();
    let forwarded = store
        .publish_execution_output(
            |output| output.value.validate("output"),
            &request_id("float-forward"),
            &publication,
            run_output(&seed, target.run_id, "result"),
        )
        .await
        .expect("ordinary forwarding compares typed values after JSONB normalization");
    assert_eq!(forwarded.output.value, value);
    assert_eq!(
        forwarded.output.source_execution_output_id,
        Some(source.execution_output_id)
    );

    for cached in [false, true] {
        let target = create_run(&store, &seed, default_plan()).await;
        start_run(&store, target.run_id, "start-reuse-target").await;
        let attempt = create_attempt(&store, target.run_id, "node-a").await;
        if cached {
            let reused = store
                .apply_cached_output_reuse(
                    |output| output.value.validate("output"),
                    &request_id("float-cache"),
                    attempt.execution_attempt_id,
                    source.effective_cache_key.as_deref(),
                    &["result".into()],
                    &serde_json::json!({}),
                    Some(TEST_COMMIT_SHA),
                    Some(seed.compute_pool_id),
                )
                .await
                .unwrap();
            assert!(reused.plan.is_reusable);
        } else {
            store.apply_seeded_output_reuse(
                |output| output.value.validate("output"), &request_id("float-seed"),
                attempt.execution_attempt_id, Some("float-seed"),
                vec![athena_core_control_service::store::SeededOutputReuseSource::ExecutionOutput {
                    output_name: "result".into(), execution_output_id: source.execution_output_id,
                }], Some(TEST_COMMIT_SHA), Some(seed.compute_pool_id),
            ).await.unwrap();
        }
        let output = store
            .list_execution_outputs(target.run_id, Some("node-a"), false)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(output.value, value);
        assert_eq!(output.output_generation_id, source.output_generation_id);
    }
}

#[tokio::test]
async fn paused_runs_supervise_admitted_attempts_and_preserve_queue_pause() {
    let Some(store) = connect_store().await else {
        return;
    };
    for case in [
        "healthy",
        "lost",
        "startup",
        "execution",
        "cancel",
        "queued",
    ] {
        let seed = seed(store.pool()).await;
        let (run_id, attempt_id) = if case == "queued" || case == "startup" {
            let placed = placed_attempt(&store, &seed).await;
            if case == "startup" {
                store
                    .claim_attempt_dispatch(
                        &request_id("paused-startup"),
                        placed.1,
                        dispatch_claim(case, &seed),
                    )
                    .await
                    .unwrap();
            }
            placed
        } else {
            running_claimed_attempt_with_output_names(&store, &seed, case, vec![]).await
        };
        if case == "cancel" {
            store
                .request_node_kill(&request_id("paused-kill"), run_id, vec!["node-a".into()])
                .await
                .unwrap();
        }
        store.pause_run(&request_id("pause"), run_id).await.unwrap();
        let now = chrono::Utc::now();
        if case == "lost" || case == "cancel" {
            expire_attempt_ownership(store.pool(), attempt_id, now).await;
        }
        if case == "execution" || case == "startup" || case == "queued" {
            sqlx::query!(
                "UPDATE execution_attempts SET started_at = $2, claimed_at = $2, queue_expires_at = $2, max_execution_s = 30, lease_expires_at = $3 WHERE id = $1",
                attempt_id, now - chrono::Duration::minutes(2), now + chrono::Duration::minutes(5),
            ).execute(store.pool()).await.unwrap();
        }
        let swept = store
            .sweep_attempt_deadlines(&request_id("paused-sweep"), seed.lab_id, now, 30)
            .await
            .unwrap();
        match case {
            "healthy" => {
                assert_eq!(swept.progress_count, 0);
                assert_eq!(db_attempt_status(store.pool(), attempt_id).await, "running");
            }
            "queued" => {
                assert_eq!(swept.progress_count, 0);
                assert_eq!(
                    db_attempt_status(store.pool(), attempt_id).await,
                    "pending_placement"
                );
            }
            "execution" => {
                assert_eq!(swept.killing_count, 1);
                assert_eq!(db_attempt_status(store.pool(), attempt_id).await, "killing");
            }
            "cancel" => {
                assert_eq!(swept.unconfirmed_cancellation_count, 1);
                assert_eq!(db_attempt_status(store.pool(), attempt_id).await, "failed");
            }
            _ => {
                assert_eq!(swept.requeued_count, 1, "{case}");
                assert_eq!(
                    db_attempt_status(store.pool(), attempt_id).await,
                    "pending_placement"
                );
            }
        }
        assert_eq!(
            store.get_run_status(run_id).await.unwrap(),
            RunStatus::Paused
        );
    }
}

#[tokio::test]
async fn inline_preparation_does_not_wait_for_storage_but_every_reference_does() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let inline = RuntimeInput::Object(vec![(
        "nested".into(),
        RuntimeInput::List(vec![
            RuntimeInput::NewValue(LogicalValue::Float(1e-8)),
            RuntimeInput::NewValue(LogicalValue::Encoded(EncodedValue {
                codec: "json".into(),
                body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
                media_type: None,
                schema_uri: None,
            })),
        ]),
    )]);
    let mut storage = store.pool().begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM team_storage_usage WHERE team_id = $1 FOR UPDATE",
        seed.team_id
    )
    .fetch_one(&mut *storage)
    .await
    .unwrap();
    for inputs in [
        BTreeMap::new(),
        BTreeMap::from([("input".into(), inline.clone())]),
    ] {
        let mut tx = store.pool().begin().await.unwrap();
        timeout(
            Duration::from_secs(2),
            resolve_inputs_tx(&mut tx, seed.lab_id, &inputs),
        )
        .await
        .expect("inline input resolution must not take a storage fence")
        .unwrap();
        tx.commit().await.unwrap();
    }
    timeout(
        Duration::from_secs(2),
        store.prepare_execution_output_publication(&inline, seed.lab_id),
    )
    .await
    .expect("inline publication planning must not take a storage fence")
    .unwrap();
    storage.rollback().await.unwrap();

    let blob = BlobRef {
        blob_id: format!("sha256:{}", "e".repeat(64)),
        content_digest: "e".repeat(64),
        size_bytes: 10,
        media_type: None,
        codec: None,
    };
    let references = [
        RuntimeInput::ExistingExecutionOutput(Uuid::new_v4()),
        RuntimeInput::NewValue(LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: Uuid::new_v4().to_string(),
            name: None,
            external_uri: None,
            content: None,
        })),
        RuntimeInput::NewValue(LogicalValue::BlobRef(blob.clone())),
        RuntimeInput::NewValue(LogicalValue::ListRef(ListRef {
            execution_output_id: Uuid::new_v4(),
            item_count: 1,
        })),
        RuntimeInput::NewValue(LogicalValue::Encoded(EncodedValue {
            codec: "json".into(),
            body: EncodedValueBody::Blob(blob),
            media_type: None,
            schema_uri: None,
        })),
    ];
    for (index, reference) in references.into_iter().enumerate() {
        for publication in [false, true] {
            let mut storage = store.pool().begin().await.unwrap();
            sqlx::query!(
                "SELECT id FROM team_storage_usage WHERE team_id = $1 FOR UPDATE",
                seed.team_id
            )
            .fetch_one(&mut *storage)
            .await
            .unwrap();
            let application = format!("prep-ref-{index}-{publication}-{}", Uuid::new_v4());
            let reader = PgCoreControlStore::new(connect_named_pool(&application).await);
            let lab_id = seed.lab_id;
            let nested = RuntimeInput::Object(vec![(
                "nested".into(),
                RuntimeInput::List(vec![reference.clone()]),
            )]);
            let resolution = tokio::spawn(async move {
                if publication {
                    return reader
                        .prepare_execution_output_publication(&nested, lab_id)
                        .await
                        .map(|_| ());
                }
                let mut tx = reader.pool().begin().await.unwrap();
                resolve_inputs_tx(&mut tx, lab_id, &BTreeMap::from([("input".into(), nested)]))
                    .await
                    .map(|_| ())
            });
            wait_for_database_lock(store.pool(), &application).await;
            storage.rollback().await.unwrap();
            assert!(
                timeout(Duration::from_secs(5), resolution)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_err(),
                "unavailable reference must be rejected after the storage fence"
            );
        }
    }
}
