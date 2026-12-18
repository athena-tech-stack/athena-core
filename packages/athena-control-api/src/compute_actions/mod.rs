//! Dispatch-scoped callbacks for work claimed by compute endpoints.
//!
//! Endpoint enrollment, liveness, and work admission live under `compute`.
//! This module owns only the short-lived dispatch capability surface used by
//! admitted work to read its task, report lifecycle events, and publish
//! outputs or artifacts.

pub(crate) use athena_core_control_service::store::{
    ActionAttemptIdentity, ActionAttemptMatch, ActionEventAppend, ActionEventAppendOutcome,
    AttemptProjectionRow, PgCoreControlStore, StoreError,
};
pub(crate) use athena_runtime_plane_service::state::RuntimePlaneState;
pub(crate) use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};
pub(crate) use serde_json::{json, Value};
pub(crate) use uuid::Uuid;

use crate::ApplicationError;

pub(crate) use crate::artifacts_read::{artifact_json, ArtifactsReadState};
pub(crate) use crate::data_plane::{
    artifact_download_url_expires_seconds, presigned_managed_copy, presigned_managed_delete,
    presigned_managed_internal_get_url, ArtifactTransferAudience, DataPlaneState,
};

pub const MODULE_OWNER: &str = "dispatch-scoped compute actions and artifacts";

pub(super) type ActionApplicationResult<T> = Result<T, ApplicationError>;

pub(super) fn invalid_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(StatusCode::BAD_REQUEST, message)
}

pub(super) fn validate_content_hash(content_hash: &str) -> ActionApplicationResult<()> {
    if !athena_core_control::content_hash::is_content_hash(content_hash) {
        return Err(invalid_error(
            "content hash must be 64 lowercase hexadecimal characters".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn forbidden_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(StatusCode::FORBIDDEN, message)
}

pub(super) fn not_found_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(StatusCode::NOT_FOUND, message)
}

pub(super) fn conflict_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(StatusCode::CONFLICT, message)
}

pub(super) fn unavailable_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(StatusCode::SERVICE_UNAVAILABLE, message)
}

pub(super) fn internal_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_internal(message)
}

pub(super) fn known_store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

pub(super) fn dispatched_store_mutation_error(error: StoreError) -> ApplicationError {
    ApplicationError::from_dispatched_store_mutation(error)
}

pub(super) fn outcome_unknown_after_dispatch(error: ApplicationError) -> ApplicationError {
    error.with_certainty(athena_core_control::FailureCertainty::Unknown)
}

pub(super) fn known_dependency_error(response: Response, operation: &str) -> ApplicationError {
    ApplicationError::known_from_status(
        response.status(),
        format!("{operation} failed with status {}", response.status()),
    )
}

/// Select the signed-URL network origin from the backend that owns this
/// attempt. Process workers run on the endpoint host; Docker and Kubernetes
/// workers run in an isolated workload network.
pub(crate) fn artifact_transfer_audience(
    execution_backend: Option<athena_core_control::discovery_model::ExecutionBackend>,
) -> ActionApplicationResult<ArtifactTransferAudience> {
    match execution_backend {
        Some(athena_core_control::discovery_model::ExecutionBackend::Process) => {
            Ok(ArtifactTransferAudience::Public)
        }
        Some(
            athena_core_control::discovery_model::ExecutionBackend::Docker
            | athena_core_control::discovery_model::ExecutionBackend::Kubernetes,
        ) => Ok(ArtifactTransferAudience::Runner),
        None => Err(conflict_error(
            "Action attempt is missing its execution backend".to_string(),
        )),
    }
}

#[derive(Clone)]
pub(crate) struct ComputeActionRouteState {
    pub(crate) store: PgCoreControlStore,
    pub(crate) runtime: RuntimePlaneState,
    pub(crate) data_plane: DataPlaneState,
    pub(crate) execution_claim_lease_ttl_seconds: i32,
}

pub(crate) fn claim_lease_ttl(state: &ComputeActionRouteState) -> i32 {
    state.execution_claim_lease_ttl_seconds
}

pub(super) fn startable_action_match(identity: ActionAttemptIdentity) -> ActionAttemptMatch {
    ActionAttemptMatch {
        identity,
        accepted_statuses:
            athena_core_control::compute_endpoint_action_attempt_match_accepted_statuses(
                athena_core_control::ComputeEndpointActionAttemptMatchKind::Startable,
            ),
    }
}

pub(super) async fn matched_attempt_identity(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
) -> ActionApplicationResult<AttemptProjectionRow> {
    let outcome = state
        .store
        .match_action_attempt(startable_action_match(identity))
        .await
        .map_err(known_store_error)?;
    outcome
        .attempt
        .ok_or_else(|| not_found_error("No live attempt for this dispatch"))
}

pub(super) async fn action_run_lab_id(
    state: &ComputeActionRouteState,
    run_id: Uuid,
) -> ActionApplicationResult<Uuid> {
    sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
        .fetch_optional(state.store.pool())
        .await
        .map_err(StoreError::from)
        .map_err(known_store_error)?
        .ok_or_else(|| not_found_error("Run lab not found"))
}

mod action_io;
mod actions;
mod artifacts;
pub(crate) use artifacts::validate_staged_upload_application;
mod block_worker;
mod runtime_call_inputs;
mod runtime_calls;

pub use block_worker::{block_worker_service, BlockWorkerGrpcAdapter};

pub(crate) use action_io::{remote_head_public, remote_sha256_public};
pub(crate) use artifacts::{validate_staged_upload, UploadApplication};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artifact_transfer_audience_follows_execution_backend_network() {
        assert_eq!(
            artifact_transfer_audience(Some(
                athena_core_control::discovery_model::ExecutionBackend::Process,
            ))
            .expect("process backend"),
            ArtifactTransferAudience::Public,
        );
        assert_eq!(
            artifact_transfer_audience(Some(
                athena_core_control::discovery_model::ExecutionBackend::Docker,
            ))
            .expect("docker backend"),
            ArtifactTransferAudience::Runner,
        );
        assert_eq!(
            artifact_transfer_audience(Some(
                athena_core_control::discovery_model::ExecutionBackend::Kubernetes,
            ))
            .expect("kubernetes backend"),
            ArtifactTransferAudience::Runner,
        );
    }

    #[test]
    fn artifact_transfer_audience_rejects_missing_backend() {
        let missing = artifact_transfer_audience(None).expect_err("missing backend must fail");
        assert_eq!(
            missing.failure.kind,
            athena_core_control::FailureKind::Conflict
        );
        assert_eq!(
            missing.failure.message,
            "Action attempt is missing its execution backend"
        );
    }
}
