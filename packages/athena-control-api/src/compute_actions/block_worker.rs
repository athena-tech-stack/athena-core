//! Public, stateless Block worker gRPC boundary.
//!
//! Container workers connect directly to this service over TLS. Every RPC is
//! independently authenticated with the exact attempt dispatch capability and
//! endpoint/backend/generation fence. `worker_session_id` is a deterministic
//! digest of that authority, so reconnecting through another API replica does
//! not require sticky routing or process-local session state.

use std::{collections::BTreeMap, pin::Pin, time::Duration};

use athena_core_control::{
    cross_repo::ExplicitCodeSelector, workflow_model::CallSource, AttemptStatus, RuntimeCallState,
    RuntimeCallbackKind,
};
use athena_core_control_service::store::{
    action_tasks::claim_action_task, ActionAttemptCapability, ActionAttemptIdentity,
    ActionAttemptMatch, ActionTaskClaim, AttemptCallbackCommit, AttemptCallbackIdentity,
    AttemptCallbackOwner, AttemptProjectionRow, PgCoreControlStore, RuntimeCallProjectionRow,
    StoreError,
};
use athena_proto::{
    execution::v1 as execution_pb, runtime::block::v1 as pb, value::v1 as value_pb,
    workflow::v1 as workflow_pb,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::{DateTime, Utc};
use futures_util::{Stream, StreamExt};
use prost::Message;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use super::{
    action_io, actions, artifacts, claim_lease_ttl, outcome_unknown_after_dispatch,
    runtime_call_inputs, runtime_calls, ComputeActionRouteState, UploadApplication,
};

use pb::block_worker_service_server::{
    BlockWorkerService as BlockWorkerServiceRpc, BlockWorkerServiceServer,
};

const WORKER_ADMISSION_METADATA: &str = "x-athena-worker-admission";
const DISPATCH_ID_METADATA: &str = "x-athena-dispatch-id";
const EXECUTION_ATTEMPT_ID_METADATA: &str = "x-athena-execution-attempt-id";
const COMPUTE_ENDPOINT_ID_METADATA: &str = "x-athena-compute-endpoint-id";
const COMPUTE_ENDPOINT_BACKEND_ID_METADATA: &str = "x-athena-compute-endpoint-backend-id";
const MAX_INPUT_DESCRIPTORS_PER_PAGE: u32 = 128;
const MAX_EVENT_BYTES: u64 = 64 * 1024;
const MAX_RPC_MESSAGE_BYTES: usize = athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES;

type RpcStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[derive(Clone)]
pub struct BlockWorkerGrpcAdapter {
    action: ComputeActionRouteState,
    uploads: UploadApplication,
}

impl BlockWorkerGrpcAdapter {
    pub fn new(
        store: PgCoreControlStore,
        runtime: athena_runtime_plane_service::state::RuntimePlaneState,
        edition: crate::edition::EditionExtension,
        data_plane: crate::data_plane::DataPlaneState,
        execution_claim_lease_ttl_seconds: i32,
    ) -> Self {
        let action = ComputeActionRouteState {
            store,
            runtime,
            data_plane,
            execution_claim_lease_ttl_seconds,
        };
        Self {
            uploads: UploadApplication {
                inner: action.clone(),
                edition,
            },
            action,
        }
    }

    fn authenticate<T>(
        &self,
        request: &Request<T>,
        fence: Option<&pb::WorkerFence>,
    ) -> Result<WorkerAuthority, Status> {
        let metadata = request.metadata();
        let dispatch_token = required_metadata(metadata, WORKER_ADMISSION_METADATA)?;
        let dispatch_id = required_metadata(metadata, DISPATCH_ID_METADATA)?;
        let execution_attempt_id = parse_uuid(
            &required_metadata(metadata, EXECUTION_ATTEMPT_ID_METADATA)?,
            "attempt",
        )?;
        let compute_endpoint_id = parse_uuid(
            &required_metadata(metadata, COMPUTE_ENDPOINT_ID_METADATA)?,
            "endpoint",
        )?;
        let compute_endpoint_backend_id = parse_uuid(
            &required_metadata(metadata, COMPUTE_ENDPOINT_BACKEND_ID_METADATA)?,
            "endpoint backend",
        )?;
        let capability = ActionAttemptCapability::new(dispatch_token.clone())
            .map_err(|_| Status::unauthenticated("worker admission metadata is invalid"))?;
        let identity = ActionAttemptIdentity {
            execution_attempt_id,
            compute_endpoint_id,
            compute_endpoint_backend_id,

            dispatch_id,
            capability,
        };
        let authority = WorkerAuthority {
            identity,
            dispatch_token,
        };
        if let Some(fence) = fence {
            authority.validate_fence(fence)?;
        }
        Ok(authority)
    }

    async fn match_attempt(
        &self,
        authority: &WorkerAuthority,
        statuses: Vec<AttemptStatus>,
    ) -> Result<AttemptProjectionRow, Status> {
        let outcome = self
            .action
            .store
            .match_action_attempt(ActionAttemptMatch {
                identity: authority.identity.clone(),
                accepted_statuses: statuses,
            })
            .await
            .map_err(known_store_status)?;
        outcome
            .attempt
            .ok_or_else(|| Status::failed_precondition("attempt fence is no longer current"))
    }

    async fn match_live_attempt(
        &self,
        authority: &WorkerAuthority,
    ) -> Result<AttemptProjectionRow, Status> {
        self.match_attempt(
            authority,
            vec![
                AttemptStatus::Dispatched,
                AttemptStatus::Running,
                AttemptStatus::Killing,
            ],
        )
        .await
    }

    async fn match_startable_attempt(
        &self,
        authority: &WorkerAuthority,
    ) -> Result<AttemptProjectionRow, Status> {
        self.match_attempt(
            authority,
            athena_core_control::compute_endpoint_action_attempt_match_accepted_statuses(
                athena_core_control::ComputeEndpointActionAttemptMatchKind::Startable,
            ),
        )
        .await
    }
}

fn required_metadata(
    metadata: &tonic::metadata::MetadataMap,
    name: &'static str,
) -> Result<String, Status> {
    metadata
        .get(name)
        .ok_or_else(|| Status::unauthenticated(format!("{name} metadata is required")))?
        .to_str()
        .map(str::trim)
        .ok()
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| Status::unauthenticated(format!("{name} metadata is invalid")))
}

fn parse_uuid(value: &str, field: &str) -> Result<Uuid, Status> {
    let value = require_text(value, field)?;
    Uuid::parse_str(value).map_err(|_| Status::invalid_argument(format!("{field} must be a UUID")))
}

fn require_text<'a>(value: &'a str, field: &str) -> Result<&'a str, Status> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed != value {
        return Err(Status::invalid_argument(format!(
            "{field} must be non-empty canonical text"
        )));
    }
    Ok(value)
}

fn required_fence(fence: Option<&pb::WorkerFence>) -> Result<&pb::WorkerFence, Status> {
    fence.ok_or_else(|| Status::invalid_argument("worker fence is required"))
}

fn application_status(mut error: crate::ApplicationError) -> Status {
    // Classify availability here; the worker protocol owns replay safety and
    // the SDK owns its bounded recovery budget. A storage interruption does
    // not establish whether earlier effects committed, so retain certainty.
    if error.transient_storage_failure {
        error.failure.kind = athena_core_control::FailureKind::Unavailable;
        error.failure.code = "worker_storage_unavailable".to_owned();
        error.failure.message = "Worker storage is temporarily unavailable".to_owned();
        error.failure.retryable = true;
    }
    crate::run_api::grpc_support::application_status(error)
}

fn known_store_status(error: StoreError) -> Status {
    application_status(crate::ApplicationError::known_from_store_error(error))
}

fn dispatched_store_status(error: StoreError) -> Status {
    application_status(crate::ApplicationError::from_dispatched_store_mutation(
        error,
    ))
}

fn projection_error(error: Status) -> crate::ApplicationError {
    crate::ApplicationError::known_internal(error.message().to_owned())
}

fn postcommit_projection_status(error: Status) -> Status {
    application_status(
        projection_error(error).with_certainty(athena_core_control::FailureCertainty::Unknown),
    )
}

fn sha256_hex(value: &[u8]) -> Result<String, Status> {
    if value.len() != 32 {
        return Err(Status::invalid_argument(
            "sha256 must contain exactly 32 bytes",
        ));
    }
    Ok(hex::encode(value))
}

fn task_input_descriptors(
    attempt: &AttemptProjectionRow,
    inputs: BTreeMap<String, athena_core_control::logical_value::LogicalValue>,
    secrets: BTreeMap<String, String>,
    secret_environment: BTreeMap<String, String>,
    secret_files: BTreeMap<String, String>,
) -> Result<Vec<pb::TaskInputDescriptor>, Status> {
    let mut descriptors = Vec::new();
    let config = attempt
        .node_config
        .as_ref()
        .and_then(Value::as_object)
        .ok_or_else(|| Status::failed_precondition("attempt config is invalid"))?;
    for (name, value) in config {
        let value = athena_core_control::logical_value::LogicalValue::from_exact_json(value)
            .map_err(|_| Status::internal("attempt config could not be encoded"))?;
        descriptors.push(pb::TaskInputDescriptor {
            kind: pb::TaskInputKind::Config.into(),
            name: name.clone(),
            value: Some(crate::workflow_contract::encode_logical_value(&value)),
        });
    }
    for (name, value) in inputs {
        descriptors.push(pb::TaskInputDescriptor {
            kind: pb::TaskInputKind::Input.into(),
            name,
            value: Some(crate::workflow_contract::encode_logical_value(&value)),
        });
    }
    for (name, value) in secrets {
        descriptors.push(pb::TaskInputDescriptor {
            kind: pb::TaskInputKind::Secret.into(),
            name,
            value: Some(value_pb::Value {
                kind: Some(value_pb::value::Kind::StringValue(value)),
            }),
        });
    }
    for (name, variable) in secret_environment {
        descriptors.push(pb::TaskInputDescriptor {
            kind: pb::TaskInputKind::SecretEnvironment.into(),
            name,
            value: Some(value_pb::Value {
                kind: Some(value_pb::value::Kind::StringValue(variable)),
            }),
        });
    }
    for (name, path) in secret_files {
        descriptors.push(pb::TaskInputDescriptor {
            kind: pb::TaskInputKind::SecretFile.into(),
            name,
            value: Some(value_pb::Value {
                kind: Some(value_pb::value::Kind::StringValue(path)),
            }),
        });
    }
    Ok(descriptors)
}

fn page_token(offset: usize, authority: &WorkerAuthority, fence: &pb::WorkerFence) -> String {
    let offset = offset.to_string();
    let mut digest = Sha256::new();
    for value in [
        "athena-block-input-page-v1",
        &offset,
        &fence.worker_id,
        &fence.worker_session_id,
        authority.identity.capability.expose(),
    ] {
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value.as_bytes());
    }
    format!("{offset}.{}", hex::encode(digest.finalize()))
}

fn parse_page_token(
    token: &str,
    authority: &WorkerAuthority,
    fence: &pb::WorkerFence,
    descriptor_count: usize,
) -> Result<usize, Status> {
    let (offset, _) = token
        .split_once('.')
        .ok_or_else(|| Status::invalid_argument("page_token is invalid"))?;
    let parsed = offset
        .parse::<usize>()
        .map_err(|_| Status::invalid_argument("page_token is invalid"))?;
    if parsed > descriptor_count || page_token(parsed, authority, fence) != token {
        return Err(Status::invalid_argument("page_token is invalid"));
    }
    Ok(parsed)
}

fn task_descriptor(
    attempt: &AttemptProjectionRow,
    authority: &WorkerAuthority,
    run_lab_id: Uuid,
) -> Result<pb::BlockTaskDescriptor, Status> {
    if attempt.execution_attempt_id != authority.identity.execution_attempt_id {
        return Err(Status::permission_denied(
            "attempt projection does not match worker authority",
        ));
    }
    let executable =
        athena_core_control::materialized_executable_spec(attempt.materialized_node.as_ref())
            .ok_or_else(|| Status::failed_precondition("attempt has no executable Block"))?;
    let node = attempt
        .materialized_node
        .as_ref()
        .ok_or_else(|| Status::failed_precondition("attempt has no executable node"))?;
    let code_ref = workflow_pb::CodeRef {
        repo_url: node.code_ref.repo_url.clone(),
        commit_sha: node.code_ref.commit_sha.clone(),
    };
    Ok(pb::BlockTaskDescriptor {
        task_id: attempt.execution_attempt_id.to_string(),
        run_id: attempt.run_id.to_string(),
        node_id: attempt.node_id.clone(),
        file_path: executable.file_path,
        entrypoint: executable.entrypoint,
        attempt: Some(pb::AttemptBinding {
            execution_attempt_id: attempt.execution_attempt_id.to_string(),
            dispatch_id: authority.identity.dispatch_id.clone(),
            dispatch_token: authority.dispatch_token.clone(),
            compute_endpoint_id: authority.identity.compute_endpoint_id.to_string(),
            compute_endpoint_backend_id: authority.identity.compute_endpoint_backend_id.to_string(),
        }),
        code_ref: Some(code_ref),
        runner_reconnect_grace_seconds: Some(
            attempt
                .runner_reconnect_grace_seconds
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| {
                    Status::failed_precondition("attempt has no valid reconnect grace")
                })?,
        ),
        lab_id: Some(run_lab_id.to_string()),
    })
}

fn transfer_capability(
    url: String,
    headers: Vec<(String, String)>,
    expires_seconds: u64,
) -> Result<value_pb::TransferCapability, Status> {
    let expires = i64::try_from(expires_seconds)
        .map_err(|_| Status::internal("transfer expiry is invalid"))?;
    let expires_at = Utc::now()
        .checked_add_signed(chrono::Duration::seconds(expires))
        .ok_or_else(|| Status::internal("transfer expiry is invalid"))?;
    Ok(value_pb::TransferCapability {
        url,
        headers: headers
            .into_iter()
            .map(|(name, value)| value_pb::TransferHeader { name, value })
            .collect(),
        expires_at: Some(timestamp(expires_at)),
    })
}

fn timestamp(value: DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: value.timestamp(),
        nanos: i32::try_from(value.timestamp_subsec_nanos()).expect("timestamp nanos fit in i32"),
    }
}

fn required_json_text<'a>(value: &'a Value, field: &str) -> Result<&'a str, Status> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Status::internal(format!("application response omitted {field}")))
}

fn signed_upload_target(
    url: String,
    headers: Vec<(String, String)>,
    expires_at: String,
) -> Result<pb::SignedOutputTarget, Status> {
    let expires = DateTime::parse_from_rfc3339(&expires_at)
        .map_err(|_| Status::internal("upload expiry was invalid"))?
        .timestamp_millis();
    Ok(pb::SignedOutputTarget {
        url,
        headers: headers
            .into_iter()
            .map(|(name, value)| pb::OutputRequestHeader { name, value })
            .collect(),
        expires_unix_ms: u64::try_from(expires)
            .map_err(|_| Status::internal("upload expiry was invalid"))?,
    })
}

struct PreparedRuntimeInputId {
    upload_id: Uuid,
    call_key: String,
    input_name: String,
    codec: Option<String>,
}

fn encode_runtime_input_upload_id(
    upload_id: Uuid,
    call_key: &str,
    input_name: &str,
    codec: Option<&str>,
    authority: &WorkerAuthority,
) -> Result<String, Status> {
    let call_key = URL_SAFE_NO_PAD.encode(require_text(call_key, "call_key")?.as_bytes());
    let input_name = URL_SAFE_NO_PAD.encode(require_text(input_name, "input_name")?.as_bytes());
    let codec = codec
        .map(|value| require_text(value, "codec"))
        .transpose()?
        .map(|value| URL_SAFE_NO_PAD.encode(value.as_bytes()))
        .unwrap_or_default();
    let body = format!("v1.{upload_id}.{call_key}.{input_name}.{codec}");
    let signature = runtime_input_upload_signature(&body, authority);
    Ok(format!("{body}.{signature}"))
}

fn decode_runtime_input_upload_id(
    value: &str,
    authority: &WorkerAuthority,
) -> Result<PreparedRuntimeInputId, Status> {
    let (body, signature) = value
        .rsplit_once('.')
        .ok_or_else(|| Status::invalid_argument("input_upload_id is invalid"))?;
    if runtime_input_upload_signature(body, authority) != signature {
        return Err(Status::permission_denied(
            "input_upload_id is outside this attempt",
        ));
    }
    let fields = body.split('.').collect::<Vec<_>>();
    if fields.len() != 5 || fields[0] != "v1" {
        return Err(Status::invalid_argument("input_upload_id is invalid"));
    }
    let decode_text = |value: &str| {
        String::from_utf8(
            URL_SAFE_NO_PAD
                .decode(value)
                .map_err(|_| Status::invalid_argument("input_upload_id is invalid"))?,
        )
        .map_err(|_| Status::invalid_argument("input_upload_id is invalid"))
    };
    let call_key = decode_text(fields[2])?;
    let input_name = decode_text(fields[3])?;
    require_text(&call_key, "call_key")?;
    require_text(&input_name, "input_name")?;
    let codec = (!fields[4].is_empty())
        .then(|| decode_text(fields[4]))
        .transpose()?;
    if let Some(codec) = codec.as_deref() {
        require_text(codec, "codec")?;
    }
    Ok(PreparedRuntimeInputId {
        upload_id: parse_uuid(fields[1], "input_upload_id")?,
        call_key,
        input_name,
        codec,
    })
}

fn runtime_input_upload_signature(body: &str, authority: &WorkerAuthority) -> String {
    let mut digest = Sha256::new();
    for value in [
        "athena-runtime-input-upload-id-v1",
        body,
        authority.identity.capability.expose(),
        &authority.identity.execution_attempt_id.to_string(),
    ] {
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value.as_bytes());
    }
    hex::encode(digest.finalize())
}

fn artifact_registration(
    registration: pb::ArtifactRegistration,
) -> Result<artifacts::ArtifactRegistrationSpec, Status> {
    let name = require_text(&registration.name, "artifact name")?.to_owned();
    let metadata = registration
        .metadata
        .map(|value| {
            crate::run_api::decode_proto_value(value, "artifact metadata")
                .map_err(|error| Status::invalid_argument(error.failure.message))
        })
        .transpose()?
        .unwrap_or_else(|| json!({}));
    Ok(artifacts::ArtifactRegistrationSpec {
        name,
        format: registration.format,
        mime_type: registration.media_type,
        tags: registration.tags,
        metadata,
        code_sha: registration.code_sha,
    })
}

fn artifact_metadata_from_json(value: &Value) -> Result<pb::ArtifactMetadata, Status> {
    let id = required_json_text(value, "id")?;
    parse_uuid(id, "artifact id")?;
    let content_hash = value
        .get("content_hash")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let size_bytes = value
        .get("size_bytes")
        .and_then(Value::as_i64)
        .map(|value| u64::try_from(value).map_err(|_| Status::internal("artifact size is invalid")))
        .transpose()?;
    let content = match (content_hash, size_bytes) {
        (Some(content_digest), Some(size_bytes)) => Some(value_pb::BlobRef {
            blob_id: format!("sha256:{content_digest}"),
            content_digest,
            size_bytes,
            media_type: value
                .get("mime_type")
                .and_then(Value::as_str)
                .map(str::to_owned),
            codec: value
                .get("format")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }),
        _ => None,
    };
    let byte_delivery = if has_managed_artifact_bytes(value) {
        pb::ArtifactByteDelivery::Managed
    } else {
        pb::ArtifactByteDelivery::ReferenceOnly
    };
    let metadata = value.get("metadata").cloned().unwrap_or_else(|| json!({}));
    Ok(pb::ArtifactMetadata {
        artifact: Some(value_pb::ArtifactRef {
            artifact_id: id.to_owned(),
            name: value.get("name").and_then(Value::as_str).map(str::to_owned),
            external_uri: value
                .get("external_uri")
                .and_then(Value::as_str)
                .map(str::to_owned),
            content,
        }),
        format: value
            .get("format")
            .and_then(Value::as_str)
            .map(str::to_owned),
        media_type: value
            .get("mime_type")
            .and_then(Value::as_str)
            .map(str::to_owned),
        tags: value
            .get("tags")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        metadata: Some(
            crate::run_api::encode_proto_value(&metadata)
                .map_err(|_| Status::internal("artifact metadata could not be encoded"))?,
        ),
        byte_delivery: byte_delivery.into(),
    })
}

fn has_managed_artifact_bytes(artifact: &Value) -> bool {
    artifact.get("source_kind").and_then(Value::as_str)
        == Some(athena_data_plane::artifact_access::MANAGED_ARTIFACT_SOURCE)
        && artifact.get("data_access_kind").and_then(Value::as_str)
            == Some(athena_data_plane::artifact_access::DATA_ACCESS_DIRECT_URL)
}

fn validate_managed_artifact_source(
    artifact: &Value,
    expected_hash: &str,
    expected_size: i64,
    expected_media_type: Option<&str>,
) -> Result<(), Status> {
    if !has_managed_artifact_bytes(artifact) {
        return Err(Status::failed_precondition(
            "source artifact does not have managed immutable bytes",
        ));
    }
    if artifact.get("content_hash").and_then(Value::as_str) != Some(expected_hash)
        || artifact.get("size_bytes").and_then(Value::as_i64) != Some(expected_size)
    {
        return Err(Status::failed_precondition(
            "source artifact bytes do not match output preparation",
        ));
    }
    if let Some(expected_media_type) = expected_media_type {
        if artifact.get("mime_type").and_then(Value::as_str) != Some(expected_media_type) {
            return Err(Status::failed_precondition(
                "source artifact media type does not match output preparation",
            ));
        }
    }
    Ok(())
}

fn artifact_blob_ref(artifact: &Value, codec: Option<String>) -> Result<value_pb::BlobRef, Status> {
    let content_digest = required_json_text(artifact, "content_hash")?.to_owned();
    let size = artifact
        .get("size_bytes")
        .and_then(Value::as_i64)
        .and_then(|value| u64::try_from(value).ok())
        .ok_or_else(|| Status::internal("managed artifact size is invalid"))?;
    Ok(value_pb::BlobRef {
        blob_id: format!("sha256:{content_digest}"),
        content_digest,
        size_bytes: size,
        media_type: artifact
            .get("mime_type")
            .and_then(Value::as_str)
            .map(str::to_owned),
        codec: codec.or_else(|| {
            artifact
                .get("format")
                .and_then(Value::as_str)
                .map(str::to_owned)
        }),
    })
}

fn runtime_call_input_from_blob(
    blob: athena_core_control::logical_value::BlobRef,
) -> execution_pb::RuntimeInput {
    execution_pb::RuntimeInput {
        source: Some(execution_pb::runtime_input::Source::NewValue(
            crate::workflow_contract::encode_logical_value(
                &athena_core_control::logical_value::LogicalValue::BlobRef(blob),
            ),
        )),
    }
}

fn call_source_native(source: workflow_pb::CallSource) -> Result<CallSource, Status> {
    let source = crate::workflow_contract::call_source(source, "runtime_call.source")
        .map_err(Status::invalid_argument)?;
    source
        .validate("runtime_call.source")
        .map_err(Status::invalid_argument)?;
    Ok(source)
}

fn code_selector_native(
    selector: workflow_pb::CodeSelector,
) -> Result<ExplicitCodeSelector, Status> {
    crate::workflow_contract::code_selector(selector, "runtime_call.code_selector")
        .map_err(Status::invalid_argument)
}

fn runtime_call_snapshot_from_projection(
    call: RuntimeCallProjectionRow,
) -> Result<pb::RuntimeCallSnapshot, crate::ApplicationError> {
    let runtime_state = match call.state {
        RuntimeCallState::Pending => pb::RuntimeCallState::Pending,
        RuntimeCallState::Running => pb::RuntimeCallState::Running,
        RuntimeCallState::Succeeded => pb::RuntimeCallState::Succeeded,
        RuntimeCallState::Failed => pb::RuntimeCallState::Failed,
        RuntimeCallState::Killed => pb::RuntimeCallState::Killed,
    };
    let source = call_source_from_json(&call.source).map_err(projection_error)?;
    let exact_code_ref = code_ref_from_json(&call.exact_code_ref).map_err(projection_error)?;
    let error = match (call.error_kind, call.error_message) {
        (Some(code), Some(message)) => Some(pb::RuntimeCallError { code, message }),
        _ => None,
    };
    Ok(pb::RuntimeCallSnapshot {
        runtime_call_id: call.runtime_call_id.to_string(),
        call_key: call.call_key,
        state: runtime_state.into(),
        version: u64::try_from(call.version).map_err(|_| {
            crate::ApplicationError::known_internal("runtime call version is invalid")
        })?,
        source: Some(source),
        exact_code_ref: Some(exact_code_ref),
        child_root_node_id: call.child_root_node_id,
        error,
        cancel_requested_at: call.cancel_requested_at.map(timestamp),
        result_consumed_at: call.result_consumed_at.map(timestamp),
    })
}

fn call_source_from_json(value: &Value) -> Result<workflow_pb::CallSource, Status> {
    match value.get("kind").and_then(Value::as_str) {
        Some("block") => Ok(workflow_pb::CallSource {
            source: Some(workflow_pb::call_source::Source::BlockKey(
                required_json_text(value, "block_key")?.to_owned(),
            )),
        }),
        Some("graph_static") => Ok(workflow_pb::CallSource {
            source: Some(workflow_pb::call_source::Source::WorkflowKey(
                required_json_text(value, "workflow_key")?.to_owned(),
            )),
        }),
        _ => Err(Status::internal("runtime call source is invalid")),
    }
}

fn code_ref_from_json(value: &Value) -> Result<workflow_pb::CodeRef, Status> {
    Ok(workflow_pb::CodeRef {
        repo_url: required_json_text(value, "repo_url")?.to_owned(),
        commit_sha: required_json_text(value, "commit_sha")?.to_owned(),
    })
}

fn worker_event_json(
    event: pb::publish_events_request::Event,
) -> Result<(&'static str, Option<String>, Value), Status> {
    use athena_core_control::run_events::{normalize_telemetry_text, validate_metric_name};
    let text = |value: &str, field: &str| {
        normalize_telemetry_text(value, field)
            .map(str::to_owned)
            .map_err(Status::invalid_argument)
    };
    match event {
        pb::publish_events_request::Event::Log(log) => {
            let level = match pb::WorkerLogLevel::try_from(log.level) {
                Ok(pb::WorkerLogLevel::Debug) => "debug",
                Ok(pb::WorkerLogLevel::Info) => "info",
                Ok(pb::WorkerLogLevel::Warning) => "warning",
                Ok(pb::WorkerLogLevel::Error) => "error",
                _ => return Err(Status::invalid_argument("worker log level is invalid")),
            };
            let source = log
                .target
                .map(|target| text(&target, "log target"))
                .transpose()?;
            Ok((
                "log",
                None,
                json!({
                    "level": level,
                    "message": text(&log.message, "log message")?,
                    "source": source,
                }),
            ))
        }
        pb::publish_events_request::Event::Progress(progress) => {
            let total = progress.total.ok_or_else(|| {
                Status::invalid_argument("progress total is required for durable Run events")
            })?;
            if progress.completed > total {
                return Err(Status::invalid_argument(
                    "progress completed must not exceed total",
                ));
            }
            Ok((
                "progress",
                Some(require_text(&progress.name, "progress name")?.to_owned()),
                json!({
                    "current": progress.completed,
                    "total": total,
                    "message": progress.message,
                }),
            ))
        }
        pb::publish_events_request::Event::Metric(metric) => {
            if !metric.value.is_finite() {
                return Err(Status::invalid_argument("metric value must be finite"));
            }
            if metric.step.is_some_and(|step| !step.is_finite()) {
                return Err(Status::invalid_argument("metric step must be finite"));
            }
            Ok((
                "metric",
                Some(
                    validate_metric_name(&metric.name)
                        .map_err(Status::invalid_argument)?
                        .to_owned(),
                ),
                json!({
                    "value": metric.value,
                    "step": metric.step,
                }),
            ))
        }
    }
}

#[derive(Clone)]
struct WorkerAuthority {
    identity: ActionAttemptIdentity,
    dispatch_token: String,
}

impl WorkerAuthority {
    fn worker_session_id(&self, worker_id: &str) -> String {
        let mut digest = Sha256::new();
        for value in [
            "athena-public-block-worker-v1",
            &(pb::BlockWorkerProtocolRevision::ExactV18 as i32).to_string(),
            worker_id,
            &self.identity.execution_attempt_id.to_string(),
            &self.identity.dispatch_id,
            self.identity.capability.expose(),
            &self.identity.compute_endpoint_id.to_string(),
            &self.identity.compute_endpoint_backend_id.to_string(),
        ] {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        }
        hex::encode(digest.finalize())
    }

    fn validate_fence(&self, fence: &pb::WorkerFence) -> Result<(), Status> {
        require_text(&fence.worker_id, "worker_id")?;
        require_text(&fence.worker_session_id, "worker_session_id")?;
        if fence.worker_session_id != self.worker_session_id(&fence.worker_id) {
            return Err(Status::unauthenticated(
                "worker session does not match request authority",
            ));
        }
        Ok(())
    }

    fn validate_task_id(&self, task_id: &str) -> Result<(), Status> {
        let task_id = parse_uuid(task_id, "task_id")?;
        if task_id != self.identity.execution_attempt_id {
            return Err(Status::permission_denied(
                "task_id is outside the authenticated attempt",
            ));
        }
        Ok(())
    }
}

mod service;

pub fn block_worker_service(
    adapter: BlockWorkerGrpcAdapter,
) -> BlockWorkerServiceServer<BlockWorkerGrpcAdapter> {
    service::service(adapter)
}

#[cfg(test)]
mod tests;
