//! Focused contract and conversion tests for the Block worker boundary.

use super::*;

fn failure(status: &Status) -> athena_core_control::Failure {
    use athena_proto::{common::v1::Failure, google::rpc};
    let envelope = rpc::Status::decode(status.details()).expect("structured gRPC status");
    assert_eq!(envelope.code, status.code() as i32);
    let detail = envelope
        .details
        .iter()
        .find(|detail| detail.type_url == "type.googleapis.com/athena.common.v1.Failure")
        .expect("canonical failure");
    crate::application_error::decode_protocol_failure(
        Failure::decode(detail.value.as_slice()).unwrap(),
    )
    .unwrap()
}

#[test]
fn transient_storage_failure_preserves_operation_certainty() {
    use athena_core_control::FailureCertainty;
    for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
        for error in [
            sqlx::Error::PoolTimedOut,
            sqlx::Error::PoolClosed,
            sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into()),
        ] {
            let status = application_status(
                crate::ApplicationError::known_from_store_error(error.into())
                    .with_certainty(certainty),
            );
            assert_eq!(status.code(), tonic::Code::Unavailable);
            let failure = failure(&status);
            assert_eq!(failure.code, "worker_storage_unavailable");
            assert!(failure.retryable);
            assert_eq!(failure.certainty, certainty);
        }
    }
    let status = dispatched_store_status(sqlx::Error::PoolTimedOut.into());
    assert!(failure(&status).retryable);
    assert_eq!(failure(&status).certainty, FailureCertainty::Unknown);
}

#[test]
fn permanent_failures_are_not_worker_recovery_requests() {
    use athena_core_control_service::store::StoreConflictKind;
    for (error, code) in [
        (
            StoreError::Validation("bad request".into()),
            tonic::Code::InvalidArgument,
        ),
        (
            StoreError::coded_conflict(StoreConflictKind::EndpointSessionSuperseded),
            tonic::Code::Aborted,
        ),
        (
            StoreError::Internal("pool timed out while waiting for an open connection".into()),
            tonic::Code::Internal,
        ),
        (
            sqlx::Error::ColumnNotFound("missing column".into()).into(),
            tonic::Code::Internal,
        ),
    ] {
        let status = known_store_status(error);
        assert_eq!(status.code(), code);
        assert!(!failure(&status).retryable);
    }
}

fn authorized_request<T>(body: T, authority: &WorkerAuthority) -> Request<T> {
    let mut request = Request::new(body);
    for (name, value) in [
        (WORKER_ADMISSION_METADATA, authority.dispatch_token.clone()),
        (DISPATCH_ID_METADATA, authority.identity.dispatch_id.clone()),
        (
            EXECUTION_ATTEMPT_ID_METADATA,
            authority.identity.execution_attempt_id.to_string(),
        ),
        (
            COMPUTE_ENDPOINT_ID_METADATA,
            authority.identity.compute_endpoint_id.to_string(),
        ),
        (
            COMPUTE_ENDPOINT_BACKEND_ID_METADATA,
            authority.identity.compute_endpoint_backend_id.to_string(),
        ),
    ] {
        request.metadata_mut().insert(name, value.parse().unwrap());
    }
    request
}

#[tokio::test]
async fn worker_reads_project_real_pool_failure_as_retryable() {
    // No database is needed: a closed pool exercises the actual RPC/store
    // path, including any intervening ApplicationError conversions.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://localhost/worker_recovery_test")
        .unwrap();
    pool.close().await;
    let adapter = BlockWorkerGrpcAdapter::new(
        PgCoreControlStore::new(pool),
        Default::default(),
        crate::edition::core_edition(),
        Default::default(),
        60,
    );
    let authority = authority();
    let fence = pb::WorkerFence {
        worker_id: "worker-a".into(),
        worker_session_id: authority.worker_session_id("worker-a"),
    };
    let poll = adapter
        .get_runtime_call(authorized_request(
            pb::GetRuntimeCallRequest {
                fence: Some(fence.clone()),
                task_id: authority.identity.execution_attempt_id.to_string(),
                call_key: "existing-child".into(),
            },
            &authority,
        ))
        .await
        .unwrap_err();
    let download = adapter
        .acquire_input_download(authorized_request(
            pb::AcquireInputDownloadRequest {
                fence: Some(fence),
                task_id: authority.identity.execution_attempt_id.to_string(),
                blob_id: format!("sha256:{}", "ab".repeat(32)),
                value_path: vec![],
            },
            &authority,
        ))
        .await
        .unwrap_err();
    for status in [poll, download] {
        assert_eq!(status.code(), tonic::Code::Unavailable);
        let failure = failure(&status);
        assert_eq!(failure.code, "worker_storage_unavailable");
        assert!(failure.retryable);
        assert_eq!(
            failure.certainty,
            athena_core_control::FailureCertainty::Known
        );
    }
}

fn authority() -> WorkerAuthority {
    WorkerAuthority {
        identity: ActionAttemptIdentity {
            execution_attempt_id: Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap(),
            compute_endpoint_id: Uuid::parse_str("22222222-2222-4222-8222-222222222222").unwrap(),
            compute_endpoint_backend_id: Uuid::parse_str("33333333-3333-4333-8333-333333333333")
                .unwrap(),

            dispatch_id: "dispatch-current".to_owned(),
            capability: ActionAttemptCapability::new("secret-dispatch-token").unwrap(),
        },
        dispatch_token: "secret-dispatch-token".to_owned(),
    }
}

#[test]
fn block_worker_admission_does_not_compare_package_versions() {
    let mut request = pb::OpenWorkerRequest {
        worker_id: "attempt-worker".to_owned(),
        worker_version: "0.1.0".to_owned(),
        protocol_revision: pb::BlockWorkerProtocolRevision::ExactV18.into(),
        process_id: 1,
    };
    service::validate_open_worker(&request).expect("older package release is admitted");

    request.worker_version = "99.0.0".to_owned();
    service::validate_open_worker(&request).expect("newer package release is admitted");

    for retired in [9, 15] {
        request.protocol_revision = retired;
        assert_eq!(
            service::validate_open_worker(&request).unwrap_err().code(),
            tonic::Code::FailedPrecondition,
            "retired worker protocol {retired} must not be admitted"
        );
    }
}

#[test]
fn deterministic_session_is_replica_independent_and_identity_bound() {
    let authority = authority();
    let first = authority.worker_session_id("attempt-worker");
    let retry = authority.worker_session_id("attempt-worker");
    assert_eq!(first, retry);
    assert_ne!(first, authority.worker_session_id("different-worker"));
    assert!(!first.contains(authority.identity.capability.expose()));
}

#[test]
fn page_token_is_scoped_to_session_and_offset() {
    let authority = authority();
    let fence = pb::WorkerFence {
        worker_id: "attempt-worker".to_owned(),
        worker_session_id: authority.worker_session_id("attempt-worker"),
    };
    let token = page_token(3, &authority, &fence);
    assert_eq!(parse_page_token(&token, &authority, &fence, 7).unwrap(), 3);
    assert!(parse_page_token(&token, &authority, &fence, 2).is_err());
}

#[test]
fn runtime_input_upload_id_preserves_codec_and_exact_owner() {
    let authority = authority();
    let upload_id = Uuid::parse_str("55555555-5555-4555-8555-555555555555").unwrap();
    let encoded = encode_runtime_input_upload_id(
        upload_id,
        "adaptive-1",
        "documents",
        Some("pickle"),
        &authority,
    )
    .unwrap();
    let decoded = decode_runtime_input_upload_id(&encoded, &authority).unwrap();
    assert_eq!(decoded.upload_id, upload_id);
    assert_eq!(decoded.call_key, "adaptive-1");
    assert_eq!(decoded.input_name, "documents");
    assert_eq!(decoded.codec.as_deref(), Some("pickle"));

    let mut other = authority;
    other.identity.execution_attempt_id = Uuid::new_v4();
    assert!(decode_runtime_input_upload_id(&encoded, &other).is_err());
}

#[test]
fn read_blob_ids_use_digests_but_new_runtime_inputs_retain_upload_owner() {
    use athena_core_control::logical_value::{BlobRef, LogicalValue};
    let mut reference = BlobRef {
        blob_id: format!("sha256:{}", "ab".repeat(32)),
        content_digest: "ab".repeat(32),
        size_bytes: 12,
        media_type: None,
        codec: Some("json".into()),
    };
    let encoded =
        crate::workflow_contract::encode_logical_value(&LogicalValue::BlobRef(reference.clone()));
    let Some(value_pb::value::Kind::BlobRef(blob)) = encoded.kind else {
        panic!("blob")
    };
    assert_eq!(blob.blob_id, reference.blob_id);
    reference.blob_id = Uuid::new_v4().to_string();
    let input = runtime_call_input_from_blob(reference.clone());
    let Some(execution_pb::runtime_input::Source::NewValue(value)) = input.source else {
        panic!("new value")
    };
    let Some(value_pb::value::Kind::BlobRef(blob)) = value.kind else {
        panic!("blob")
    };
    assert_eq!(blob.blob_id, reference.blob_id);
    assert_eq!(blob.size_bytes, 12);
    assert_eq!(blob.codec.as_deref(), Some("json"));
}

#[test]
fn managed_artifact_projection_uses_canonical_storage_capability() {
    let artifact_id = Uuid::new_v4();
    let metadata = artifact_metadata_from_json(&json!({
        "id": artifact_id,
        "name": "model",
        "content_hash": "ab".repeat(32),
        "size_bytes": 17,
        "format": "json",
        "mime_type": "application/json",
        "tags": [],
        "metadata": {},
        "source_kind": athena_data_plane::artifact_access::MANAGED_ARTIFACT_SOURCE,
        "data_access_kind": athena_data_plane::artifact_access::DATA_ACCESS_DIRECT_URL,
    }))
    .expect("managed artifact metadata");

    assert_eq!(
        metadata.byte_delivery,
        pb::ArtifactByteDelivery::Managed as i32
    );
    let content = metadata
        .artifact
        .expect("artifact reference")
        .content
        .expect("managed content");
    assert_eq!(content.size_bytes, 17);
    assert_eq!(content.content_digest, "ab".repeat(32));
}

#[test]
fn worker_metric_admission_preserves_names_and_rejects_invalid_values() {
    let metric = pb::WorkerMetricEvent {
        name: "Train/loss_value-1.0".into(),
        value: 0.5,
        step: Some(1.0),
    };
    let (_, name, payload) =
        worker_event_json(pb::publish_events_request::Event::Metric(metric.clone())).unwrap();
    assert_eq!(name.as_deref(), Some("Train/loss_value-1.0"));
    assert_eq!(payload, json!({"value": 0.5, "step": 1.0}));
    for name in [
        "",
        " ",
        "\t\n",
        "train loss",
        "train+loss",
        " loss",
        "loss ",
        "é",
        &"a".repeat(256),
    ] {
        let mut invalid = metric.clone();
        invalid.name = name.into();
        assert_eq!(
            worker_event_json(pb::publish_events_request::Event::Metric(invalid))
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut invalid = metric.clone();
        invalid.value = value;
        assert!(worker_event_json(pb::publish_events_request::Event::Metric(invalid)).is_err());
        let mut invalid = metric.clone();
        invalid.step = Some(value);
        assert!(worker_event_json(pb::publish_events_request::Event::Metric(invalid)).is_err());
    }
}

#[test]
fn worker_progress_adapts_once_to_the_durable_current_field() {
    let (event_type, event_name, payload) = worker_event_json(
        pb::publish_events_request::Event::Progress(pb::WorkerProgressEvent {
            name: "download".to_owned(),
            completed: 3,
            total: Some(8),
            message: Some("fetching".to_owned()),
        }),
    )
    .expect("valid worker progress");

    assert_eq!(event_type, "progress");
    assert_eq!(event_name.as_deref(), Some("download"));
    assert_eq!(
        payload,
        json!({
            "current": 3,
            "total": 8,
            "message": "fetching",
        })
    );
    assert!(payload.get("completed").is_none());
}

#[test]
fn worker_progress_rejects_unbounded_or_over_total_shapes() {
    for progress in [
        pb::WorkerProgressEvent {
            name: "download".to_owned(),
            completed: 3,
            total: None,
            message: None,
        },
        pb::WorkerProgressEvent {
            name: "download".to_owned(),
            completed: 9,
            total: Some(8),
            message: None,
        },
    ] {
        let error = worker_event_json(pb::publish_events_request::Event::Progress(progress))
            .expect_err("invalid bounded progress must fail before append");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}

#[test]
fn worker_log_preserves_target_as_public_source_not_event_name() {
    let (event_type, event_name, payload) =
        worker_event_json(pb::publish_events_request::Event::Log(pb::WorkerLogEvent {
            level: pb::WorkerLogLevel::Info as i32,
            message: "  ready \n".to_owned(),
            target: Some(" trainer ".to_owned()),
        }))
        .expect("valid worker log");

    assert_eq!(event_type, "log");
    assert_eq!(event_name, None);
    assert_eq!(
        payload,
        json!({
            "level": "info",
            "message": "ready",
            "source": "trainer",
        })
    );
}
