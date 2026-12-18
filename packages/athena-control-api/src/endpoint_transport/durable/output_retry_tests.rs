use super::*;
use crate::compute_actions::BlockWorkerGrpcAdapter;
use athena_core_control::{BlockCompletion, RuntimeCallbackKind};
use athena_core_control_service::store::{
    AttemptCallbackCommit, AttemptCallbackIdentity, AttemptCallbackOwner,
};
use athena_proto::runtime::block::v1 as block;
use block::block_worker_service_server::BlockWorkerService;
use sha2::{Digest, Sha256};

fn authenticated<T>(body: T, metadata: &[(&'static str, String)]) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    for (key, value) in metadata {
        request.metadata_mut().insert(*key, value.parse().unwrap());
    }
    request
}

// Exercise the actual signed upload URL, byte verification, promotion, and
// dispatch-fenced commit against a small S3-compatible HTTP fixture.
#[tokio::test]
async fn failed_upload_retry_can_publish_changed_bytes_and_rejects_old_preparations() {
    use athena_core_control::workflow_model::{
        executable::ExecutableNodeKind, executable_test_support as xt,
    };
    use axum::{
        body::Bytes,
        http::{HeaderMap, Method, StatusCode, Uri},
        response::IntoResponse,
    };
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let (sink, identity, attempt_id, dispatch_id, capability, run_id, backend_id, compute_pool_id) =
        failure_fixture(&url).await;
    let pool = sink.store.pool();
    let mut node = xt::leaf("node-a");
    if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
        leaf.output_names = vec!["value".into()];
    }
    sqlx::query!(
        "UPDATE execution_attempts SET materialized_node = $2 WHERE id = $1",
        attempt_id,
        serde_json::to_value(node).unwrap()
    )
    .execute(pool)
    .await
    .unwrap();

    let objects = std::sync::Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::<
        String,
        Bytes,
    >::new()));
    let fail_put = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(
                move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
                    let objects = objects.clone();
                    let fail_put = fail_put.clone();
                    async move {
                        let mut objects = objects.lock().await;
                        if method == Method::PUT {
                            if fail_put.swap(false, std::sync::atomic::Ordering::SeqCst) {
                                return StatusCode::SERVICE_UNAVAILABLE.into_response();
                            }
                            let bytes = if let Some(source) = headers.get("x-amz-copy-source") {
                                objects.get(source.to_str().unwrap()).unwrap().clone()
                            } else {
                                body
                            };
                            objects.insert(uri.path().into(), bytes);
                            return StatusCode::OK.into_response();
                        }
                        match objects.get(uri.path()) {
                            Some(bytes) => (
                                [("content-length", bytes.len().to_string())],
                                if method == Method::HEAD {
                                    Bytes::new()
                                } else {
                                    bytes.clone()
                                },
                            )
                                .into_response(),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    }
                },
            ),
        )
        .await
        .unwrap();
    });
    let data_plane = crate::data_plane::DataPlaneState::from_pairs(
        [
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "managed"),
            ("MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL", origin.as_str()),
            (
                "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL",
                origin.as_str(),
            ),
            ("MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID", "test"),
            ("MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY", "test-secret"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect(),
    );
    let adapter = BlockWorkerGrpcAdapter::new(
        sink.store.clone(),
        sink.runtime.clone(),
        crate::edition::core_edition(),
        data_plane,
        60,
    );
    let metadata_for = |dispatch: &str, token: &str| {
        vec![
            ("x-athena-worker-admission", token.into()),
            ("x-athena-dispatch-id", dispatch.into()),
            ("x-athena-execution-attempt-id", attempt_id.to_string()),
            (
                "x-athena-compute-endpoint-id",
                identity.compute_endpoint_id.to_string(),
            ),
            (
                "x-athena-compute-endpoint-backend-id",
                backend_id.to_string(),
            ),
        ]
    };
    let mut old_preparation = None;
    let client = reqwest::Client::new();
    for round in 0..2 {
        let dispatch = if round == 0 {
            dispatch_id.clone()
        } else {
            "retry-output-dispatch".into()
        };
        let metadata = metadata_for(&dispatch, capability.expose());
        let worker_id = format!("output-worker-{round}");
        let opened = adapter
            .open_worker(authenticated(
                block::OpenWorkerRequest {
                    worker_id: worker_id.clone(),
                    worker_version: "test".into(),
                    protocol_revision: block::BlockWorkerProtocolRevision::ExactV18.into(),
                    process_id: 1,
                },
                &metadata,
            ))
            .await
            .unwrap()
            .into_inner();
        let fence = Some(block::WorkerFence {
            worker_id,
            worker_session_id: opened.worker_session_id.clone(),
        });
        let bytes = if round == 0 {
            b"first output".as_slice()
        } else {
            b"different retry output".as_slice()
        };
        let digest = Sha256::digest(bytes).to_vec();
        let prepare = block::PrepareOutputRequest {
            fence: fence.clone(),
            task_id: attempt_id.to_string(),
            output_name: "value".into(),
            kind: block::OutputKind::Value.into(),
            byte_length: bytes.len() as u64,
            sha256: digest.clone(),
            media_type: Some("application/octet-stream".into()),
            codec: Some("bytes".into()),
            source_artifact_id: None,
        };
        let prepared = adapter
            .prepare_output(authenticated(prepare.clone(), &metadata))
            .await
            .unwrap()
            .into_inner();
        let replay = adapter
            .prepare_output(authenticated(prepare, &metadata))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(prepared.output_upload_id, replay.output_upload_id);
        let Some(block::prepare_output_response::Target::Signed(target)) = prepared.target else {
            panic!("signed upload required")
        };
        let mut put = client.put(&target.url).body(bytes.to_vec());
        for header in target.headers {
            put = put.header(header.name, header.value);
        }
        let uploaded = put.send().await.unwrap();
        if round == 0 {
            assert_eq!(uploaded.status(), StatusCode::SERVICE_UNAVAILABLE);
            old_preparation = Some((
                prepared.output_upload_id.clone(),
                digest,
                bytes.len() as u64,
            ));
            // A lost execution resource, not the upload's retryable HTTP
            // status, is what authorizes whole-block redispatch.
            sink.store
                .release_endpoint_attempt_claim(
                    &format!("lost-output-worker-{attempt_id}"),
                    athena_core_control_service::store::SupervisorFence {
                        compute_endpoint_id: identity.compute_endpoint_id,
                        connection_generation: identity.connection_generation as i64,
                        connection_owner_id: sink.runtime.process_id,
                    },
                    attempt_id,
                    athena_core_control_service::store::AttemptClaimRelease {
                        identity: athena_core_control_service::store::ActionAttemptIdentity {
                            execution_attempt_id: attempt_id,
                            compute_endpoint_id: identity.compute_endpoint_id,
                            compute_endpoint_backend_id: backend_id,

                            dispatch_id: dispatch_id.clone(),
                            capability: capability.clone(),
                        },
                        reason: "execution resource lost during upload".into(),
                        retryable: true,
                        details: None,
                        observed_at: Utc::now(),
                    },
                )
                .await
                .unwrap();
            sqlx::query!("UPDATE run_policy_state SET applied_sequence = (SELECT available_sequence FROM run_event_heads WHERE run_id = $1) WHERE run_id = $1", run_id)
                .execute(pool).await.unwrap();
            sink.store
                .claim_attempt_dispatch(
                    &format!("reclaim-output-{attempt_id}"),
                    attempt_id,
                    athena_core_control_service::store::AttemptDispatchClaim {
                        max_concurrent_attempts_per_run: 10_000,
                        dispatch_id: "retry-output-dispatch".into(),
                        dispatch_token: capability.expose().into(),
                        claimed_connection_generation: 1,
                        connection_owner_id: Some(sink.runtime.process_id),
                        workspace_id: None,
                        compute_pool_id,
                        effective_cache_key: Some("cache-node-a".into()),
                        execution_backend:
                            athena_core_control::discovery_model::ExecutionBackend::Process,
                        compute_endpoint_id: Some(identity.compute_endpoint_id),
                        compute_endpoint_backend_id: backend_id,
                        node_config: Some(json!({})),
                        node_inputs: Some(json!({})),
                        node_environment: Some(json!({})),
                        code_bundle_ref: None,
                        lease_expires_at: Some(Utc::now() + chrono::Duration::minutes(5)),
                        dispatch_message: None,
                        runner_capabilities: athena_core_control::RunnerCapabilities::Process,
                    },
                )
                .await
                .unwrap();
            let late = adapter
                .commit_output(authenticated(
                    block::CommitOutputRequest {
                        fence: old_fence(&opened.worker_session_id, round),
                        task_id: attempt_id.to_string(),
                        output_upload_id: prepared.output_upload_id,
                        byte_length: bytes.len() as u64,
                        sha256: old_preparation.as_ref().unwrap().1.clone(),
                    },
                    &metadata,
                ))
                .await;
            assert!(late.is_err(), "previous worker must be fenced after retry");
        } else {
            assert!(uploaded.status().is_success());
            let (old_id, old_digest, old_size) = old_preparation.as_ref().unwrap();
            assert_ne!(&prepared.output_upload_id, old_id);
            let stale = adapter
                .commit_output(authenticated(
                    block::CommitOutputRequest {
                        fence: fence.clone(),
                        task_id: attempt_id.to_string(),
                        output_upload_id: old_id.clone(),
                        byte_length: *old_size,
                        sha256: old_digest.clone(),
                    },
                    &metadata,
                ))
                .await
                .unwrap_err();
            assert_eq!(stale.code(), tonic::Code::NotFound);
            let committed = adapter
                .commit_output(authenticated(
                    block::CommitOutputRequest {
                        fence,
                        task_id: attempt_id.to_string(),
                        output_upload_id: prepared.output_upload_id.clone(),
                        byte_length: bytes.len() as u64,
                        sha256: digest,
                    },
                    &metadata,
                ))
                .await
                .unwrap()
                .into_inner();
            assert!(matches!(
                committed.published,
                Some(block::commit_output_response::Published::Value(_))
            ));
            let outcome = sink
                .store
                .commit_attempt_callback(
                    |out| out.value.validate("output"),
                    &format!("complete-output-{attempt_id}"),
                    AttemptCallbackCommit {
                        identity: AttemptCallbackIdentity {
                            dispatch_id: dispatch,
                            capability: capability.clone(),
                            owner: AttemptCallbackOwner::Action {
                                execution_attempt_id: attempt_id,
                                compute_endpoint_id: identity.compute_endpoint_id,
                                compute_endpoint_backend_id: backend_id,
                            },
                        },
                        kind: RuntimeCallbackKind::BlockComplete,
                        completion: Some(BlockCompletion::Outputs {
                            outputs: std::collections::BTreeMap::from([(
                                "value".into(),
                                athena_core_control::logical_value::LogicalValue::BlobRef(
                                    athena_core_control::logical_value::BlobRef {
                                        blob_id: prepared.output_upload_id,
                                        content_digest: format!("{:x}", Sha256::digest(bytes)),
                                        size_bytes: bytes.len() as u64,
                                        media_type: Some("application/octet-stream".into()),
                                        codec: Some("bytes".into()),
                                    },
                                ),
                            )]),
                        }),
                        failure: None,
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                outcome.attempt.unwrap().status,
                athena_core_control::AttemptStatus::Succeeded
            );
            assert_eq!(outcome.outputs.len(), 1);
        }
    }
    let abandoned_id = Uuid::parse_str(&old_preparation.unwrap().0).unwrap();
    let abandoned = sqlx::query!(
        "SELECT status, execution_output_id FROM artifact_uploads WHERE id = $1",
        abandoned_id
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        abandoned.status, "pending",
        "unused upload remains owned by existing cleanup"
    );
    assert!(abandoned.execution_output_id.is_none());
    server.abort();
}

fn old_fence(session: &str, round: i32) -> Option<block::WorkerFence> {
    Some(block::WorkerFence {
        worker_id: format!("output-worker-{round}"),
        worker_session_id: session.into(),
    })
}
