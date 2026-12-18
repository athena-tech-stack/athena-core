use super::*;
use athena_core_control_service::store::{
    artifacts_write::{self, ArtifactUploadOwner},
    storage_usage::StorageAdmissionPolicy,
    ExecutionOutputCreate,
};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::IntoResponse,
};
use std::sync::{Arc, Mutex};

type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;

async fn object_store(
    State(objects): State<Objects>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    let mut objects = objects.lock().unwrap();
    match method {
        Method::PUT => {
            let bytes = if let Some(source) = headers.get("x-amz-copy-source") {
                let Some(bytes) = objects.get(source.to_str().unwrap()) else {
                    return StatusCode::NOT_FOUND.into_response();
                };
                bytes.clone()
            } else {
                body.to_vec()
            };
            objects.insert(uri.path().into(), bytes);
            StatusCode::OK.into_response()
        }
        Method::HEAD | Method::GET => match objects.get(uri.path()) {
            Some(bytes) => {
                if method == Method::GET {
                    if let Some(range) = headers.get("range") {
                        let (start, end) = range
                            .to_str()
                            .unwrap()
                            .strip_prefix("bytes=")
                            .unwrap()
                            .split_once('-')
                            .unwrap();
                        let start: usize = start.parse().unwrap();
                        let end = end.parse::<usize>().unwrap().min(bytes.len() - 1);
                        if start >= bytes.len() {
                            return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                        }
                        let mut response =
                            (StatusCode::PARTIAL_CONTENT, bytes[start..=end].to_vec())
                                .into_response();
                        response.headers_mut().insert(
                            "content-range",
                            format!("bytes {start}-{end}/{}", bytes.len())
                                .parse()
                                .unwrap(),
                        );
                        response
                            .headers_mut()
                            .insert("content-length", (end - start + 1).into());
                        return response;
                    }
                }
                let mut response = if method == Method::HEAD {
                    StatusCode::OK.into_response()
                } else {
                    bytes.clone().into_response()
                };
                response
                    .headers_mut()
                    .insert("content-length", bytes.len().into());
                response
            }
            None => StatusCode::NOT_FOUND.into_response(),
        },
        Method::DELETE => {
            objects.remove(uri.path());
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

struct Storage {
    data_plane: crate::data_plane::DataPlaneState,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Storage {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn storage() -> Storage {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let router = axum::Router::new()
        .fallback(object_store)
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(Objects::default());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let data_plane = crate::data_plane::DataPlaneState::from_pairs(
        [
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3".into()),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "test".into()),
            ("MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL", endpoint.clone()),
            ("MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL", endpoint),
            ("MANAGED_ARTIFACT_STORE_S3_FORCE_PATH_STYLE", "true".into()),
            ("MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID", "test".into()),
            ("MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY", "test".into()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect(),
    );
    Storage { data_plane, task }
}

#[tokio::test]
async fn canonical_artifact_metadata_is_bounded_before_publication_commits() {
    use athena_core_control::logical_value::ArtifactRef;

    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let storage = storage().await;
    let services = PublicationServices {
        data_plane: &storage.data_plane,
        storage_policy: StorageAdmissionPolicy::hard_cap(8 * 1024 * 1024).unwrap(),
    };
    let store = &fixture.store;
    let artifact_id = Uuid::new_v4();
    let uri = format!("https://example.test/{}", "x".repeat(1500 * 1024));
    sqlx::query!(
        "INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, external_uri, tags, metadata) VALUES ($1, $2, $3, 'large-annotation', 'external', $4, '{}', '{}')",
        artifact_id,
        fixture.lab_id,
        fixture.run_id,
        uri
    )
    .execute(store.pool())
    .await
    .unwrap();
    let reference = LogicalValue::ArtifactRef(ArtifactRef {
        artifact_id: artifact_id.to_string(),
        name: None,
        external_uri: None,
        content: None,
    });
    let input = RuntimeInput::NewValue(LogicalValue::List(vec![reference; 3]));
    // The submitted IDs fit. The authoritative annotations exceed the wire
    // limit only after the store canonicalizes the references.
    for _ in 0..2 {
        let error = publish_runtime_value(
            &services,
            store,
            ExecutionOutputOwner::Run,
            fixture.lab_id,
            fixture.run_id,
            "__workflow__",
            "oversized",
            &input,
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, PublishError::Failure { message, .. }
            if message.contains("reference metadata exceeds")));
    }
    let counts = sqlx::query!(
        r#"SELECT
            (SELECT COUNT(*) FROM execution_outputs WHERE run_id = $1 AND output_name = 'oversized') AS "outputs!",
            (SELECT COUNT(*) FROM artifacts WHERE lab_id = $2) AS "artifacts!""#,
        fixture.run_id,
        fixture.lab_id
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(counts.outputs, 0);
    assert_eq!(
        counts.artifacts, 1,
        "rejection rolls back artifact occurrences"
    );
}

#[tokio::test]
async fn aggregates_roundtrip_and_retries_own_content_once() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let storage = storage().await;
    let services = PublicationServices {
        data_plane: &storage.data_plane,
        storage_policy: StorageAdmissionPolicy::hard_cap(8 * 1024 * 1024).unwrap(),
    };
    let store = &fixture.store;
    let attempt = fixture.attempt("producer").await;
    let child = LogicalValue::String("x".repeat(800 * 1024));
    let mut items = Vec::new();
    for index in 0..6 {
        let output = store
            .create_execution_output(
                &format!("child:{}:{index}", fixture.run_id),
                ExecutionOutputCreate {
                    owner: ExecutionOutputOwner::Attempt(attempt.execution_attempt_id),
                    lab_id: fixture.lab_id,
                    run_id: fixture.run_id,
                    node_id: "producer".into(),
                    output_name: format!("part{index}"),
                    resolution_origin: "executed".into(),
                    effective_cache_key: None,
                    output_generation_id: Uuid::new_v4(),
                    value: child.clone(),
                    name: None,
                    tags: vec![],
                    metadata: serde_json::json!({}),
                    source_execution_output_id: None,
                    code_sha: None,
                    blob_sources: BTreeMap::new(),
                },
            )
            .await
            .unwrap()
            .output;
        items.push(RuntimeInput::ExistingExecutionOutput(
            output.execution_output_id,
        ));
    }
    let input = RuntimeInput::List(items);
    let publish = || {
        publish_runtime_value(
            &services,
            store,
            ExecutionOutputOwner::Run,
            fixture.lab_id,
            fixture.run_id,
            "__workflow__",
            "result",
            &input,
            None,
            None,
        )
    };
    let (output_id, _) = publish().await.unwrap();
    assert_eq!(publish().await.unwrap().0, output_id);
    let output = store.get_execution_output(output_id).await.unwrap();
    let LogicalValue::BlobRef(blob) = output.value else {
        panic!("aggregate must spill")
    };
    let decoded = crate::managed_blob_read::read_managed_json_bounded(
        &storage.data_plane,
        fixture.lab_id,
        &blob.content_digest,
        Some(blob.size_bytes),
        8 * 1024 * 1024,
    )
    .await
    .unwrap();
    assert_eq!(decoded, serde_json::json!(vec!["x".repeat(800 * 1024); 6]));
    let lab_id = fixture.lab_id;
    let hash = &blob.content_digest;
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT ref_count FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2",
            lab_id,
            hash
        )
        .fetch_one(store.pool())
        .await
        .unwrap(),
        1
    );
    store
        .tombstone_execution_outputs(
            &format!("delete:{output_id}"),
            vec![output_id],
            "test".into(),
        )
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT ref_count FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2",
            lab_id,
            hash
        )
        .fetch_one(store.pool())
        .await
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn abandoned_publication_reuses_upload_and_cleanup_releases_reservation() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let storage = storage().await;
    let services = PublicationServices {
        data_plane: &storage.data_plane,
        storage_policy: StorageAdmissionPolicy::hard_cap(2 * 1024 * 1024).unwrap(),
    };
    let mut value = LogicalValue::String("x".repeat(1024 * 1024));
    let spill = crate::execution_value_budget::InlineBudget::default()
        .plan(&mut value)
        .unwrap()
        .remove(0);
    let request = format!("interrupted:{}", fixture.run_id);
    let upload = || {
        upload::publish_json(
            &services,
            &fixture.store,
            ExecutionOutputOwner::Run,
            fixture.lab_id,
            fixture.run_id,
            &request,
            &spill,
        )
    };
    let id = upload().await.unwrap();
    assert_eq!(upload().await.unwrap(), id);
    let mut tx = fixture.store.pool().begin().await.unwrap();
    let reserved = artifacts_write::lock_upload_session_tx(
        &mut tx,
        id,
        ArtifactUploadOwner::Run(fixture.run_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reserved.status, "uploaded");
    assert!(reserved.execution_output_id.is_none());
    tx.commit().await.unwrap();
    let mut other = LogicalValue::String("y".repeat(1024 * 1024));
    let other = crate::execution_value_budget::InlineBudget::default()
        .plan(&mut other)
        .unwrap()
        .remove(0);
    let other_request = format!("second-publication:{}", fixture.run_id);
    let other_upload = || {
        upload::publish_json(
            &services,
            &fixture.store,
            ExecutionOutputOwner::Run,
            fixture.lab_id,
            fixture.run_id,
            &other_request,
            &other,
        )
    };
    assert!(
        other_upload().await.is_err(),
        "active upload reserves quota"
    );
    let cutoff = chrono::Utc::now() + chrono::Duration::seconds(1);
    let claim = artifacts_write::claim_artifact_upload_cleanup(
        fixture.store.pool(),
        id,
        cutoff,
        cutoff + chrono::Duration::minutes(1),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        claim.kind,
        artifacts_write::ArtifactUploadCleanupKind::Abandon
    );
    for key in [claim.staging_key.as_ref(), claim.final_blob_key.as_ref()]
        .into_iter()
        .flatten()
    {
        let url = crate::data_plane::presigned_role_internal_delete(
            &storage.data_plane,
            athena_data_plane::StoreRole::ManagedArtifact,
            key,
        )
        .await
        .unwrap();
        storage
            .data_plane
            .managed_http_client()
            .delete(url)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    assert!(
        artifacts_write::complete_artifact_upload_cleanup(fixture.store.pool(), &claim)
            .await
            .unwrap()
    );
    other_upload()
        .await
        .expect("cleanup releases quota for a new publication");
}

#[tokio::test]
async fn composed_worker_inputs_spill_before_dispatch_and_release_on_run_deletion() {
    use athena_core_control_service::store::AttemptPlacementUpdate;
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let storage = storage().await;
    let services = PublicationServices {
        data_plane: &storage.data_plane,
        storage_policy: StorageAdmissionPolicy::hard_cap(8 * 1024 * 1024).unwrap(),
    };
    let store = &fixture.store;
    let attempt = fixture.attempt("producer").await;
    let (source_id, _) = publish_runtime_value(
        &services,
        store,
        ExecutionOutputOwner::Run,
        fixture.lab_id,
        fixture.run_id,
        "__workflow__",
        "source",
        &RuntimeInput::NewValue(LogicalValue::String("x".repeat(800 * 1024))),
        None,
        None,
    )
    .await
    .unwrap();
    let (managed_id, _) = publish_runtime_value(
        &services,
        store,
        ExecutionOutputOwner::Run,
        fixture.lab_id,
        fixture.run_id,
        "__workflow__",
        "managed",
        &RuntimeInput::NewValue(LogicalValue::String("b".repeat(2 * 1024 * 1024))),
        None,
        None,
    )
    .await
    .unwrap();
    let managed_value = store.get_execution_output(managed_id).await.unwrap().value;
    let inputs = Map::from_iter([
        (
            "batch/~".into(),
            serde_json::to_value(RuntimeInput::Object(vec![
                (
                    "data".into(),
                    RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(source_id); 6]),
                ),
                (
                    "reference".into(),
                    RuntimeInput::ExistingExecutionOutput(managed_id),
                ),
            ]))
            .unwrap(),
        ),
        (
            "selected".into(),
            serde_json::to_value(RuntimeInput::ExistingExecutionOutput(source_id)).unwrap(),
        ),
    ]);
    let prepared = prepare_worker_inputs(&services, store, fixture.lab_id, &attempt, &inputs)
        .await
        .unwrap();
    let retried = prepare_worker_inputs(&services, store, fixture.lab_id, &attempt, &inputs)
        .await
        .unwrap();
    assert_eq!(retried, prepared);
    let PreparedWorkerInputs {
        values: planned,
        uploads,
        sources,
    } = prepared;
    assert_eq!(uploads.len(), 1);
    assert!(uploads.contains_key("/batch~1~0/data"));
    assert_eq!(planned["selected"], inputs["selected"]);
    assert_eq!(
        sources,
        BTreeMap::from([
            ("/batch~1~0/reference".into(), managed_id),
            ("/selected".into(), source_id),
        ])
    );
    let RuntimeInput::NewValue(planned_value) =
        serde_json::from_value(planned["batch/~"].clone()).unwrap()
    else {
        panic!("composed input must be planned")
    };
    let LogicalValue::Object(fields) = &planned_value else {
        panic!("preserve object shape")
    };
    let LogicalValue::BlobRef(blob) = fields[0].value.clone() else {
        panic!("JSON subtree must spill")
    };
    assert_eq!(
        fields[1].value, managed_value,
        "typed blob identity survives the spill"
    );
    let update = AttemptPlacementUpdate {
        input_uploads: uploads,
        input_sources: sources,
        effective_cache_key: None,
        node_config: Some(serde_json::json!({})),
        node_inputs: Some(Value::Object(planned)),
        node_environment: Some(
            athena_core_control::workflow_compile_native::project_environment(
                &attempt
                    .materialized_node
                    .as_ref()
                    .unwrap()
                    .leaf()
                    .unwrap()
                    .environment,
            ),
        ),
        placement_backends: vec![],
        queue_timeout_seconds: Some(300),
        priority: Some(5),
        error_message: None,
    };
    let request_id = format!("queue-inputs:{}", attempt.execution_attempt_id);
    let queue = || {
        store.mark_attempt_pending_placement(
            &request_id,
            attempt.execution_attempt_id,
            fixture.pool_id,
            update.clone(),
        )
    };
    assert!(!queue().await.unwrap().idempotent_replay);
    assert!(queue().await.unwrap().idempotent_replay);
    assert!(matches!(store.tombstone_execution_outputs(
        &format!("delete-pinned:{source_id}"), vec![source_id], "test".into(),
    ).await, Err(StoreError::Conflict(message)) if message.contains("active attempt")));
    assert!(matches!(store.tombstone_execution_outputs(
        &format!("delete-mixed-source:{managed_id}"), vec![managed_id], "test".into(),
    ).await, Err(StoreError::Conflict(message)) if message.contains("active attempt")));
    let queued = fixture.attempt("producer").await;
    let mut tx = store.pool().begin().await.unwrap();
    let delivered = athena_core_control_service::store::execution_inputs::resolve_inputs_tx(
        &mut tx,
        fixture.lab_id,
        &athena_core_control_service::store::execution_inputs::decode_inputs(
            queued.node_inputs.as_ref().unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    for (name, value) in &delivered {
        crate::execution_value_delivery::validate_input(name, value).unwrap();
    }
    assert_eq!(delivered["batch/~"], planned_value);
    let decoded = crate::managed_blob_read::read_managed_json_bounded(
        &storage.data_plane,
        fixture.lab_id,
        &blob.content_digest,
        Some(blob.size_bytes),
        8 * 1024 * 1024,
    )
    .await
    .unwrap();
    assert_eq!(decoded, serde_json::json!(vec!["x".repeat(800 * 1024); 6]));
    let lab_id = fixture.lab_id;
    let hash = &blob.content_digest;
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT ref_count FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2",
            lab_id,
            hash
        )
        .fetch_one(store.pool())
        .await
        .unwrap(),
        1
    );
    store
        .fail_active_run(
            &format!("stop-input-test:{}", fixture.run_id),
            fixture.run_id,
            athena_core_control::Failure::known(
                athena_core_control::FailureKind::Internal,
                "test_finished",
                "test finished",
            ),
        )
        .await
        .unwrap();
    fixture.settle_policy().await;
    store
        .delete_run(
            &format!("delete-input-test:{}", fixture.run_id),
            fixture.run_id,
        )
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT ref_count FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2",
            lab_id,
            hash
        )
        .fetch_one(store.pool())
        .await
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn paged_json_outputs_resume_range_reads_and_release_managed_ownership() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let storage = storage().await;
    let services = PublicationServices {
        data_plane: &storage.data_plane,
        storage_policy: StorageAdmissionPolicy::hard_cap(8 * 1024 * 1024).unwrap(),
    };
    let store = &fixture.store;
    let root = store
        .begin_output_list(
            crate::execution_value_delivery::validate_output_projection,
            &format!("list-{}", fixture.run_id),
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Run,
                lab_id: fixture.lab_id,
                run_id: fixture.run_id,
                node_id: "__workflow__".into(),
                output_name: "result".into(),
                resolution_origin: "executed".into(),
                effective_cache_key: None,
                code_sha: None,
            },
            4,
        )
        .await
        .unwrap()
        .output;
    let expected: Vec<_> = (0..4)
        .map(|index| LogicalValue::String(format!("{index}{}", "x".repeat(800 * 1024))))
        .collect();
    for start in [0, 2] {
        let items = expected[start..start + 2]
            .iter()
            .cloned()
            .map(RuntimeInput::NewValue)
            .collect::<Vec<_>>();
        publish_list_page(&services, store, &root, start as u64, items.clone())
            .await
            .unwrap();
        publish_list_page(&services, store, &root, start as u64, items)
            .await
            .unwrap();
    }
    let LogicalValue::ListRef(reference) = &root.value else {
        panic!("list root");
    };
    let page = store
        .read_output_list_page(fixture.lab_id, reference, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(page.output.value, LogicalValue::BlobRef(_)),
        "reference-free page should spill through ordinary publication"
    );
    let mut actual = Vec::new();
    let mut offset = 0;
    loop {
        let page = values::read_map_collection_page(
            store,
            &storage.data_plane,
            fixture.lab_id,
            &root.value,
            actual.len() as u64,
            offset,
            900 * 1024,
        )
        .await
        .unwrap();
        assert_eq!(page.items.len(), 1, "byte budget bounds each range read");
        offset = page.items.last().unwrap().next_offset;
        actual.extend(page.items.into_iter().map(|item| item.value));
        assert_eq!(
            offset == 0,
            actual.len() % 2 == 0,
            "byte cursor resets only at a physical page boundary"
        );
        if page.complete {
            break;
        }
    }
    assert_eq!(actual, expected);
    let expected_json = LogicalValue::List(expected).to_exact_json().unwrap();
    let bytes = serde_json::to_vec(&expected_json).unwrap().len();
    let expression = athena_core_control::workflow_model::ValueExpression::ExecutionOutputReference(
        root.execution_output_id,
    );
    assert_eq!(
        values::evaluate_expr(
            Some(&storage.data_plane),
            store,
            fixture.run_id,
            &expression,
            &Map::new(),
            values::EvalMode::Control,
            bytes
        )
        .await
        .unwrap(),
        expected_json
    );
    assert!(values::evaluate_expr(
        Some(&storage.data_plane),
        store,
        fixture.run_id,
        &expression,
        &Map::new(),
        values::EvalMode::Control,
        bytes - 1
    )
    .await
    .is_err());
    assert_eq!(sqlx::query_scalar!(r#"SELECT SUM(ref_count)::bigint AS "count!" FROM managed_artifact_blobs WHERE lab_id = $1"#, fixture.lab_id).fetch_one(store.pool()).await.unwrap(), 2);
    store
        .tombstone_execution_outputs(
            &format!("delete-list-{}", fixture.run_id),
            vec![root.execution_output_id],
            "test".into(),
        )
        .await
        .unwrap();
    assert_eq!(sqlx::query_scalar!(r#"SELECT SUM(ref_count)::bigint AS "count!" FROM managed_artifact_blobs WHERE lab_id = $1"#, fixture.lab_id).fetch_one(store.pool()).await.unwrap(), 0);
}
