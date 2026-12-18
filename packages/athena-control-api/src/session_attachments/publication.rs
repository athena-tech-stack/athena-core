use crate::ApplicationError;

use super::*;

mod orchestration;

use athena_core_control_service::store::{
    session_api_authority::SessionApiPrincipal,
    session_attachment_mutations::AttachmentSelectionFence,
};
use athena_proto::{
    common::v1::Failure as CommandFailure,
    runtime::endpoint::v1::{
        command_result, endpoint_command, CommandResult, EnsureMaterializationCommand,
        GetMaterializationStatusCommand, GitPushCommand, MaterializationFence,
        MaterializationReconcileMode, ReconcileMaterializationCommand,
    },
};
use orchestration::run_claimed_publication_operation;
use tokio_util::sync::CancellationToken;

/// Public SDK reconciliation shares the publication executor after admitting
/// the exact caller and attachment selection through the Session API fence.
pub(crate) async fn reconcile_session_repo_for_principal(
    state: &AttachmentRepoApplication,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
    attachment_id: Uuid,
    expected_selection_version: i32,
    mode: &str,
    expected_remote_head_sha: Option<String>,
) -> Result<(String, Value), ApplicationError> {
    let claimed = store::claim_public_reconciliation_surface(
        state.store.pool(),
        state.store.authorization(),
        principal,
        session_id,
        attachment_id,
        expected_selection_version,
        chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
    )
    .await
    .map_err(store_error)?;
    let outcome = orchestration::execute_claimed_publication_operation(
        state,
        claimed,
        expected_remote_head_sha,
        Some(mode.to_string()),
        false,
        None,
        None,
        &CancellationToken::new(),
    )
    .await?;
    Ok((outcome.head_sha, outcome.payload))
}

/// Public SDK publication shares the publication executor after admitting
/// the exact caller and attachment selection through the Session API fence.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_session_repo_for_principal(
    state: &AttachmentRepoApplication,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
    attachment_id: Uuid,
    expected_selection_version: i32,
    expected_published_head_sha: Option<String>,
    upload_code_bundle: bool,
) -> Result<(String, Value), ApplicationError> {
    let claimed = store::claim_public_publication_surface(
        state.store.pool(),
        state.store.authorization(),
        principal,
        session_id,
        attachment_id,
        expected_selection_version,
        chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
    )
    .await
    .map_err(store_error)?;
    let outcome = orchestration::execute_claimed_publication_operation(
        state,
        claimed,
        expected_published_head_sha,
        None,
        upload_code_bundle,
        None,
        None,
        &CancellationToken::new(),
    )
    .await?;
    Ok((outcome.head_sha, outcome.payload))
}

pub(super) async fn command_target_for_user(
    pool: &sqlx::PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<
    (
        store::SessionAttachmentAccessTarget,
        store::AttachmentRuntimeSurface,
        Uuid,
    ),
    ApplicationError,
> {
    let visible = store::visible_session(pool, lab_id, session_id, user_id, false)
        .await
        .map_err(store_error)?;
    if visible.is_none() {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Session not found".to_string(),
        ));
    }
    let target = store::resolve_access_target(pool, session_id, user_id, attachment_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                "Session attachment not found".to_string(),
            )
        })?;
    let surface = store::resolve_attachment_runtime_surface(pool, attachment_id, user_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Select an available attachment placement before using this attachment."
                    .to_string(),
            )
        })?;
    let compute_endpoint_id = surface.host_compute_endpoint_id.ok_or_else(|| {
        app_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Session attachment has no host compute endpoint.".to_string(),
        )
    })?;
    Ok((target, surface, compute_endpoint_id))
}

pub(super) const ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS: i64 = 120;
const UNKNOWN_PUBLICATION_MUTATION_LEASE_SECONDS: i64 = 15;

pub(super) async fn claim_command_mutation(
    state: &CommandsState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    operation_kind: &str,
) -> Result<
    athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim,
    ApplicationError,
> {
    athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_mutation(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        session_id,
        user_id,
        attachment_id,
        operation_kind,
        chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
    )
    .await
    .map_err(store_error)
}

fn claimed_materialization_fence(
    claimed: &store::ClaimedPublicationSurface,
) -> MaterializationFence {
    MaterializationFence {
        workspace_id: claimed.workspace_id.to_string(),
        authoring_context_id: claimed.claim.authoring_context_id.to_string(),
        context_materialization_binding_id: claimed.materialization_binding_id.to_string(),
        branch_name: claimed.branch_name.clone(),
    }
}

fn publication_push_request(
    claimed: &store::ClaimedPublicationSurface,
    commit_sha: &str,
) -> endpoint_command::Payload {
    endpoint_command::Payload::GitPush(GitPushCommand {
        materialization: Some(claimed_materialization_fence(claimed)),
        remote_name: claimed.canonical_remote_name.clone(),
        branch_name: claimed.branch_name.clone(),
        commit_sha: commit_sha.to_owned(),
    })
}

fn publication_reconcile_mode(
    mode: Option<&str>,
) -> Result<MaterializationReconcileMode, ApplicationError> {
    Ok(match mode {
        Some("ff_only") => MaterializationReconcileMode::FastForwardOnly,
        Some("rebase") => MaterializationReconcileMode::Rebase,
        Some("merge") => MaterializationReconcileMode::Merge,
        _ => {
            return Err(app_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "mode must be one of: ff_only, rebase, merge".to_owned(),
            ))
        }
    })
}

fn publication_reconcile_request(
    claimed: &store::ClaimedPublicationSurface,
    expected_remote_head_sha: Option<String>,
    mode: MaterializationReconcileMode,
) -> endpoint_command::Payload {
    endpoint_command::Payload::ReconcileMaterialization(ReconcileMaterializationCommand {
        materialization: Some(claimed_materialization_fence(claimed)),
        remote_name: claimed.canonical_remote_name.clone(),
        branch_name: claimed.branch_name.clone(),
        mode: mode as i32,
        expected_remote_head_sha,
    })
}

async fn publication_endpoint_read(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    command_scope: &str,
    stable_command_scope: Option<&str>,
    request: endpoint_command::Payload,
    timeout: std::time::Duration,
) -> Result<CommandResult, ApplicationError> {
    publication_endpoint_round_trip_outcome(
        state,
        claimed,
        connection_generation,
        command_scope,
        stable_command_scope,
        request,
        timeout,
    )
    .await
    .map_err(crate::workspaces_control::endpoint_read_round_trip_failure_error)
}

async fn publication_endpoint_round_trip_outcome(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    command_scope: &str,
    stable_command_scope: Option<&str>,
    request: endpoint_command::Payload,
    timeout: std::time::Duration,
) -> Result<CommandResult, crate::endpoint_transport::EndpointCommandRoundTripFailure> {
    let command_scope = publication_command_scope(
        claimed.claim.id,
        claimed.claim.claim_token,
        command_scope,
        stable_command_scope,
    );
    let command_id =
        crate::endpoint_transport::endpoint_command_id(claimed.compute_endpoint_id, &command_scope);
    crate::workspaces_control::endpoint_round_trip_outcome_on_generation_with_id(
        &state.runtime,
        &state.waiters,
        claimed.compute_endpoint_id,
        connection_generation,
        command_id,
        request,
        timeout,
    )
    .await
}

fn publication_command_scope(
    claim_id: Uuid,
    claim_token: Uuid,
    phase: &str,
    stable_command_scope: Option<&str>,
) -> String {
    stable_command_scope.map_or_else(
        || format!("attachment-publication:{claim_id}:{claim_token}:{phase}"),
        str::to_string,
    )
}

fn require_expected_published_head(
    expected: Option<&str>,
    actual: Option<&str>,
) -> Result<(), ApplicationError> {
    if expected.is_some() && expected != actual {
        return Err(ApplicationError::known_conflict(
            "published_head_changed",
            "Athena's published branch head changed before publication",
        ));
    }
    Ok(())
}

enum ClaimedPublicationObservation {
    Present(store::ObservedMaterializationSurface),
    WorktreeMissing,
}

async fn observe_claimed_publication_surface(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    command_scope: &str,
) -> Result<ClaimedPublicationObservation, ApplicationError> {
    let expected_path = claimed
        .worktree_path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Claimed publication surface has no exact materialized path.".to_owned(),
            )
        })?;
    let result = publication_endpoint_read(
        state,
        claimed,
        connection_generation,
        command_scope,
        None,
        endpoint_command::Payload::GetMaterializationStatus(GetMaterializationStatusCommand {
            materialization: Some(claimed_materialization_fence(claimed)),
            expected_path: expected_path.to_owned(),
        }),
        std::time::Duration::from_secs(30),
    )
    .await?;
    match result.outcome {
        Some(command_result::Outcome::Materialization(materialization))
            if materialization.materialization.as_ref()
                == Some(&claimed_materialization_fence(claimed))
                && materialization.materialized_path == expected_path
                && materialization
                    .head_sha
                    .as_deref()
                    .is_some_and(crate::endpoint_transport::is_canonical_git_commit_id) =>
        {
            Ok(ClaimedPublicationObservation::Present(
                store::ObservedMaterializationSurface {
                    target_kind: claimed.target_kind.clone(),
                    authoring_context_id: Some(claimed.claim.authoring_context_id),
                    branch_name: claimed.branch_name.clone(),
                    head_sha: materialization
                        .head_sha
                        .expect("validated materialization head"),
                    is_dirty: materialization.is_dirty,
                    worktree_path: materialization.materialized_path,
                },
            ))
        }
        Some(command_result::Outcome::Failure(failure)) if failure.code == "worktree_missing" => {
            Ok(ClaimedPublicationObservation::WorktreeMissing)
        }
        Some(command_result::Outcome::Failure(failure)) => {
            let status = if crate::endpoint_transport::failure_outcome_is_unknown(&failure) {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::CONFLICT
            };
            Err(ApplicationError::from_protocol_failure(
                failure,
                athena_core_control::FailureCertainty::Known,
            )
            .with_http_status(status))
        }
        _ => Err(app_error(
            StatusCode::BAD_GATEWAY,
            "Session attachment host returned status for a different surface.".to_string(),
        )),
    }
}

pub(super) enum PublicationProbeFailure {
    ReleaseClaim(ApplicationError),
    PreserveClaim(ApplicationError),
}

impl PublicationProbeFailure {
    fn into_error(self) -> ApplicationError {
        match self {
            Self::ReleaseClaim(response) | Self::PreserveClaim(response) => response,
        }
    }

    fn should_release_claim(&self) -> bool {
        matches!(self, Self::ReleaseClaim(_))
    }
}

fn publication_mutation_dispatch_failure(
    failure: crate::endpoint_transport::EndpointCommandRoundTripFailure,
) -> PublicationProbeFailure {
    let release_claim = matches!(
        failure,
        crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(_)
    );
    let response = crate::workspaces_control::endpoint_mutation_round_trip_failure_error(failure);
    if release_claim {
        PublicationProbeFailure::ReleaseClaim(response)
    } else {
        PublicationProbeFailure::PreserveClaim(response)
    }
}

fn claimed_publication_connection_generation(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
) -> Result<athena_runtime_plane::ComputeEndpointConnectionGeneration, ApplicationError> {
    let endpoints = state.runtime.endpoints.snapshot().map_err(|_| {
        app_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "endpoint registry poisoned".to_string(),
        )
    })?;
    let snapshot = endpoints.snapshot(claimed.compute_endpoint_id);
    let eligible = snapshot.as_ref().is_some_and(|snapshot| {
        snapshot.lab_id == claimed.lab_id && snapshot.workspace_ids.contains(&claimed.workspace_id)
    });
    if !eligible {
        return Err(app_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Session attachment host connection is unavailable.".to_string(),
        ));
    }
    Ok(snapshot
        .expect("eligible claimed publication daemon snapshot exists")
        .connection_generation)
}

pub(super) fn publication_recovery_head(
    claimed: &store::ClaimedPublicationSurface,
    availability: &store::surface_availability::SurfaceAvailabilityDecision,
) -> Result<String, ApplicationError> {
    use store::surface_availability::{PublishAvailability, ReconcileAvailability};

    let head_sha = match claimed.operation {
        store::PublicationOperation::Publish => match &availability.publish {
            PublishAvailability::Ready { head_sha } => head_sha,
            PublishAvailability::Blocked { message, .. } => {
                return Err(app_error(StatusCode::CONFLICT, message.clone()));
            }
        },
        store::PublicationOperation::Reconcile => match &availability.reconcile {
            ReconcileAvailability::Ready { head_sha } => head_sha,
            ReconcileAvailability::Blocked { message, .. } => {
                return Err(app_error(StatusCode::CONFLICT, message.clone()));
            }
        },
    };
    if claimed.head_sha.as_deref() != Some(head_sha.as_str()) {
        return Err(app_error(
            StatusCode::CONFLICT,
            "Session attachment durable head changed during recovery.".to_string(),
        ));
    }
    Ok(head_sha.clone())
}

pub(super) fn claimed_recovery_ensure_request(
    claimed: &store::ClaimedPublicationSurface,
    head_sha: &str,
) -> Result<endpoint_command::Payload, ApplicationError> {
    if !crate::endpoint_transport::is_canonical_git_commit_id(head_sha) {
        return Err(app_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Recovery materialization requires an exact Git object ID.".to_owned(),
        ));
    }
    Ok(endpoint_command::Payload::EnsureMaterialization(
        EnsureMaterializationCommand {
            materialization: Some(claimed_materialization_fence(claimed)),
            commit_sha: head_sha.to_owned(),
            requested_path: claimed.worktree_path.clone(),
        },
    ))
}

pub(super) fn validate_recovery_ensure_result(
    result: CommandResult,
    claimed: &store::ClaimedPublicationSurface,
    recovery_head_sha: &str,
) -> Result<(), ApplicationError> {
    match result.outcome {
        Some(command_result::Outcome::Materialization(materialization))
            if materialization.materialization.as_ref()
                == Some(&claimed_materialization_fence(claimed))
                && materialization.head_sha.as_deref() == Some(recovery_head_sha)
                && crate::endpoint_transport::is_canonical_git_commit_id(recovery_head_sha)
                && !materialization.is_dirty
                && claimed
                    .worktree_path
                    .as_deref()
                    .is_none_or(|expected| materialization.materialized_path == expected) =>
        {
            Ok(())
        }
        Some(command_result::Outcome::Failure(failure)) => {
            let status = if crate::endpoint_transport::failure_outcome_is_unknown(&failure) {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::CONFLICT
            };
            Err(ApplicationError::from_protocol_failure(
                failure,
                athena_core_control::FailureCertainty::Unknown,
            )
            .with_http_status(status))
        }
        _ => Err(ApplicationError::outcome_unknown_from_status(
            StatusCode::BAD_GATEWAY,
            "Session attachment host returned an invalid rematerialization result.",
        )),
    }
}

pub(super) fn recovery_ensure_failure(failure: CommandFailure) -> PublicationProbeFailure {
    let outcome_unknown = crate::endpoint_transport::failure_outcome_is_unknown(&failure);
    let response = ApplicationError::from_protocol_failure(
        failure,
        athena_core_control::FailureCertainty::Unknown,
    )
    .with_http_status(if outcome_unknown {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::CONFLICT
    });
    if outcome_unknown {
        PublicationProbeFailure::PreserveClaim(response)
    } else {
        PublicationProbeFailure::ReleaseClaim(response)
    }
}

async fn observe_or_recover_claimed_publication_surface(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    cancellation: &CancellationToken,
) -> Result<store::ObservedMaterializationSurface, PublicationProbeFailure> {
    let initial_observation = tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            return Err(PublicationProbeFailure::ReleaseClaim(
                crate::tool_application::interrupted_error(),
            ));
        }
        observation = observe_claimed_publication_surface(
            state,
            claimed,
            connection_generation,
            "initial-status",
        ) => observation,
    };
    match initial_observation {
        Ok(ClaimedPublicationObservation::Present(observed)) => return Ok(observed),
        Ok(ClaimedPublicationObservation::WorktreeMissing) => {}
        Err(response) => return Err(PublicationProbeFailure::ReleaseClaim(response)),
    }

    // `materialization_ensure` may recreate a managed worktree. Repository
    // roots are external checkout state and are never reset by recovery.
    if claimed.target_kind != "managed_worktree" {
        return Err(PublicationProbeFailure::ReleaseClaim(app_error(
            StatusCode::CONFLICT,
            "Session attachment repository root is unavailable; reconnect its host before retrying."
                .to_string(),
        )));
    }

    let availability = store::claimed_availability_decision(state.store.pool(), claimed)
        .await
        .map_err(|error| PublicationProbeFailure::ReleaseClaim(store_error(error)))?;
    let recovery_head_sha = publication_recovery_head(claimed, &availability)
        .map_err(PublicationProbeFailure::ReleaseClaim)?;
    if cancellation.is_cancelled() {
        return Err(PublicationProbeFailure::ReleaseClaim(
            crate::tool_application::interrupted_error(),
        ));
    }

    // Renew before the only mutating recovery RPC. Any transport or explicit
    // timeout after this point has an unknown create outcome and therefore
    // leaves the bounded claim in place rather than dispatching a retry.
    renew_publication_claim(state, claimed)
        .await
        .map_err(PublicationProbeFailure::ReleaseClaim)?;
    let request = claimed_recovery_ensure_request(claimed, &recovery_head_sha)
        .map_err(PublicationProbeFailure::ReleaseClaim)?;
    if cancellation.is_cancelled() {
        return Err(PublicationProbeFailure::ReleaseClaim(
            crate::tool_application::interrupted_error(),
        ));
    }
    let result = publication_endpoint_round_trip_outcome(
        state,
        claimed,
        connection_generation,
        "recovery-ensure",
        None,
        request,
        std::time::Duration::from_secs(60),
    )
    .await
    .map_err(publication_mutation_dispatch_failure)?;
    if let Some(command_result::Outcome::Failure(failure)) = result.outcome.as_ref() {
        return Err(recovery_ensure_failure(failure.clone()));
    }
    validate_recovery_ensure_result(result, claimed, &recovery_head_sha)
        .map_err(PublicationProbeFailure::PreserveClaim)?;
    // The create result is not provenance. Re-probe once on the same daemon
    // generation and persist that observation through the still-active claim.
    renew_publication_claim(state, claimed)
        .await
        .map_err(|error| error.with_certainty(athena_core_control::FailureCertainty::Unknown))
        .map_err(PublicationProbeFailure::PreserveClaim)?;
    match observe_claimed_publication_surface(
        state,
        claimed,
        connection_generation,
        "recovery-status",
    )
    .await
    {
        Ok(ClaimedPublicationObservation::Present(observed)) => Ok(observed),
        Ok(ClaimedPublicationObservation::WorktreeMissing) => {
            Err(PublicationProbeFailure::ReleaseClaim(
                app_error(
                    StatusCode::CONFLICT,
                    "Session attachment worktree is still unavailable after rematerialization."
                        .to_string(),
                )
                .with_certainty(athena_core_control::FailureCertainty::Unknown),
            ))
        }
        Err(response) => Err(PublicationProbeFailure::PreserveClaim(
            response.with_certainty(athena_core_control::FailureCertainty::Unknown),
        )),
    }
}

async fn prepare_exact_publication(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    head_sha: &str,
    upload_code_bundle: bool,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    cancellation: &CancellationToken,
) -> Result<athena_core_control::discovery_model::NativeDiscoverySnapshot, ApplicationError> {
    let materialized_path = claimed.worktree_path.clone().ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Publish requires an exact materialized path.".to_string(),
        )
    })?;
    let command_scope = format!(
        "publication-discovery:{}:{}",
        claimed.claim.id, claimed.claim.claim_token
    );
    let stop = cancellation.child_token();
    let prepare = crate::discovery::prepare_exact_publication_materialization(
        &state.runtime,
        &state.waiters,
        claimed.compute_endpoint_id,
        connection_generation,
        crate::discovery::ExactDiscoveryTarget {
            materialization: claimed_materialization_fence(claimed),
            target_kind: claimed.target_kind.clone(),
            materialized_path: materialized_path.clone(),
        },
        claimed.lab_id,
        claimed.repo_id.clone(),
        head_sha.to_string(),
        upload_code_bundle,
        &command_scope,
        &stop,
    );
    tokio::pin!(prepare);
    let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(
        (ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS as u64 / 3).max(1),
    ));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let observed = loop {
        tokio::select! {
            result = &mut prepare => break result.map_err(crate::discovery::discovery_refresh_error)?,
            _ = heartbeat.tick() => {
                if let Err(error) = renew_publication_claim(state, claimed).await {
                    stop.cancel();
                    let _ = prepare.await;
                    return Err(error);
                }
            }
        }
    };

    let exact = observed.target_kind == claimed.target_kind
        && observed.authoring_context_id == claimed.claim.authoring_context_id
        && observed.branch_name == claimed.branch_name
        && observed.head_sha.as_deref() == Some(head_sha)
        && !observed.is_dirty
        && observed.worktree_path == materialized_path;
    if !exact {
        return Err(app_error(
            StatusCode::CONFLICT,
            "Publication preparation did not return the exact clean claimed revision.".to_string(),
        ));
    }
    Ok(observed.discovery)
}

async fn finalize_required_published_snapshot(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    head_sha: &str,
    discovery: &athena_core_control::discovery_model::NativeDiscoverySnapshot,
) -> Result<(), ApplicationError> {
    store::finalize_published_head_with_snapshot(state.store.pool(), claimed, head_sha, discovery)
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)
}

async fn finalize_publication_contract(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    head_sha: &str,
    staged_discovery: Option<&athena_core_control::discovery_model::NativeDiscoverySnapshot>,
    preparing: Option<PreparingPublicationRequest<'_>>,
) -> Result<Option<PendingPreparingPublication>, ApplicationError> {
    if let Some(preparing) = preparing {
        let discovery = staged_discovery.ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Publish-and-Run requires an exact immutable discovery snapshot.".to_string(),
            )
        })?;
        let canonical_discovery =
            store::canonical_published_discovery_snapshot(discovery).map_err(store_error)?;
        return Ok(Some(PendingPreparingPublication {
            run_id: preparing.claim.run_id,
            claimed: claimed.clone(),
            staged_discovery: discovery.clone(),
            canonical_discovery,
        }));
    }

    let discovery = staged_discovery.ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Publish requires an exact immutable discovery snapshot.".to_string(),
        )
    })?;
    finalize_required_published_snapshot(state, claimed, head_sha, discovery).await?;
    Ok(None)
}

async fn application_command_reply(
    state: &AttachmentRepoApplication,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Value, ApplicationError> {
    let payload = store::attachment_projection_payload(state.store.pool(), attachment_id, user_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                "Session attachment not found".to_string(),
            )
        })?;
    Ok(payload)
}

async fn publication_operation_reply(
    state: &AttachmentRepoApplication,
    attachment_id: Uuid,
    user_id: Uuid,
    claimed: &store::ClaimedPublicationSurface,
    head_sha: &str,
    operation: store::PublicationOperation,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
) -> Result<Value, ApplicationError> {
    let Some(route) = pinned_route else {
        return application_command_reply(state, attachment_id, user_id).await;
    };
    let published_head_sha = match operation {
        store::PublicationOperation::Publish => Some(head_sha.to_string()),
        store::PublicationOperation::Reconcile => claimed.published_head_sha.clone(),
    };
    let lifecycle = if published_head_sha.as_deref() == Some(head_sha) {
        "ready"
    } else {
        "unpublished"
    };
    Ok(json!({
        "attachment_id": attachment_id,
        "authoring_context_id": claimed.claim.authoring_context_id,
        "selection_version": route.selection_version,
        "repo_id": claimed.repo_id,
        "branch_name": claimed.branch_name,
        "head_sha": head_sha,
        "published_head_sha": published_head_sha,
        "is_dirty": false,
        "state": lifecycle,
        "materialization_binding_id": claimed.materialization_binding_id,
        "host_compute_endpoint_id": claimed.compute_endpoint_id,
        "connection_generation": route.connection_generation,
        "target_kind": claimed.target_kind,
        "worktree_path": claimed.worktree_path,
    }))
}

pub(super) async fn command_reply(
    state: &CommandsState,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Json<Value>, ApplicationError> {
    let payload = application_command_reply(
        &attachment_repo_application(
            state.store.clone(),
            state.runtime.clone(),
            state.waiters.clone(),
        ),
        attachment_id,
        user_id,
    )
    .await?;
    Ok(Json(payload))
}

async fn release_publication_claim(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
) {
    if let Err(error) = store::abandon_claimed_publication(state.store.pool(), claimed).await {
        tracing::warn!(
            %error,
            claim_id = %claimed.claim.id,
            attachment_id = %claimed.claim.attachment_id,
            "failed to release attachment publication claim"
        );
    }
}

async fn abandon_publication_claim(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
) {
    release_publication_claim(state, claimed).await;
    state.schedule_discovery_refresh(
        claimed.claim.authoring_context_id,
        claimed.compute_endpoint_id,
    );
}

async fn cap_unknown_publication_claim(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
) {
    if let Err(error) = athena_core_control_service::store::session_attachment_mutations::cap_attachment_mutation_claim_lease(
        state.store.pool(),
        claimed.claim,
        chrono::Duration::seconds(UNKNOWN_PUBLICATION_MUTATION_LEASE_SECONDS),
    )
    .await
    {
        tracing::warn!(
            %error,
            claim_id = %claimed.claim.id,
            attachment_id = %claimed.claim.attachment_id,
            "failed to bound unresolved attachment publication claim"
        );
    }
}

async fn finish_failed_publication_claim(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    error: ApplicationError,
) -> ApplicationError {
    match error.failure.certainty {
        athena_core_control::FailureCertainty::Known => {
            abandon_publication_claim(state, claimed).await;
        }
        athena_core_control::FailureCertainty::Unknown => {
            cap_unknown_publication_claim(state, claimed).await;
        }
    }
    error
}

async fn renew_publication_claim(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
) -> Result<(), ApplicationError> {
    athena_core_control_service::store::session_attachment_mutations::renew_attachment_mutation_claim(
        state.store.pool(),
        claimed.claim,
        chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
    )
    .await
    .map_err(store_error)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_claimed_publication_operation_for_route(
    state: &AttachmentRepoApplication,
    session_id: Uuid,
    user_id: Uuid,
    agent_id: Option<Uuid>,
    route: &athena_core_control::SessionAttachmentRoute,
    operation: store::PublicationOperation,
    expected_head_sha: Option<String>,
    mode: Option<String>,
    upload_code_bundle: bool,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    let claimed = store::claim_public_surface(
        state.store.pool(),
        state.store.authorization(),
        &SessionApiPrincipal::Human { user_id },
        session_id,
        route.attachment_id,
        AttachmentSelectionFence::Sampled { agent_id, route },
        operation,
        chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
    )
    .await
    .map_err(orchestration::publication_claim_error)?;
    Ok(orchestration::execute_claimed_publication_operation(
        state,
        claimed,
        expected_head_sha,
        mode,
        upload_code_bundle,
        None,
        Some(route),
        cancellation,
    )
    .await?
    .payload)
}

/// Publish the exact revision accepted by a durable Preparing run. Claim
/// contention waits through the existing database lease; once acquired, the
/// live surface must still be the same clean commit before any Git mutation.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_attachment_for_preparing_run(
    state: &AttachmentRepoApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    preparation_claim: athena_core_control_service::store::RunPreparationClaim,
    expected_commit_sha: &str,
    upload_code_bundle: bool,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<PreparedAttachmentPublication, ApplicationError> {
    let outcome = run_claimed_publication_operation(
        state,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        authoring_context_id,
        upload_code_bundle,
        PreparingPublicationRequest {
            claim: preparation_claim,
            expected_commit_sha,
        },
        pinned_route,
        cancellation,
    )
    .await?;
    Ok(PreparedAttachmentPublication {
        head_sha: outcome.head_sha,
        pending: outcome.pending_preparing_finalization,
    })
}

pub(crate) async fn abandon_prepared_attachment_publication(
    state: &AttachmentRepoApplication,
    publication: &PreparedAttachmentPublication,
) {
    if let Some(pending) = publication.pending.as_ref() {
        abandon_publication_claim(state, &pending.claimed).await;
    }
}

pub(crate) fn schedule_prepared_attachment_discovery(
    state: &AttachmentRepoApplication,
    publication: &PreparedAttachmentPublication,
) {
    if let Some(pending) = publication.pending.as_ref() {
        state.schedule_discovery_refresh(
            pending.claimed.claim.authoring_context_id,
            pending.claimed.compute_endpoint_id,
        );
    }
}

pub(crate) async fn finalize_prepared_attachment_run(
    state: &AttachmentRepoApplication,
    publication: &PreparedAttachmentPublication,
    request_id: &str,
    preparation_claim: athena_core_control_service::store::RunPreparationClaim,
    finalization: athena_core_control_service::store::PreparingRunFinalization,
) -> Result<athena_core_control_service::store::CreatePreparedRunOutcome, ApplicationError> {
    let run_id = preparation_claim.run_id;
    let Some(pending) = publication.pending.as_ref() else {
        return state
            .store
            .finalize_and_start_owned_preparing_run(request_id, preparation_claim, finalization)
            .await
            .map_err(store_error);
    };
    if pending.run_id != run_id {
        return Err(app_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Prepared publication belongs to a different run".to_string(),
        ));
    }
    // Renew only while the reservation is genuinely preparing. A committed
    // response-loss retry observes Running and must reach the store's
    // idempotent replay before touching the already-completed claim.
    if state
        .store
        .get_run_status(run_id)
        .await
        .map_err(store_error)?
        == athena_core_control::lifecycle::RunStatus::Preparing
    {
        renew_publication_claim(state, &pending.claimed).await?;
    }
    let outcome = store::finalize_published_head_and_start_owned_preparing_run(
        state.store.pool(),
        &pending.claimed,
        &publication.head_sha,
        &pending.staged_discovery,
        request_id,
        preparation_claim,
        finalization,
    )
    .await
    .map_err(store_error)?;
    schedule_prepared_attachment_discovery(state, publication);
    Ok(outcome)
}

struct PublicationCommandOutcome {
    payload: Value,
    head_sha: String,
    pending_preparing_finalization: Option<PendingPreparingPublication>,
}

#[derive(Debug, Clone, Copy)]
struct PreparingPublicationRequest<'a> {
    claim: athena_core_control_service::store::RunPreparationClaim,
    expected_commit_sha: &'a str,
}

#[derive(Debug, Clone)]
struct PendingPreparingPublication {
    run_id: Uuid,
    claimed: store::ClaimedPublicationSurface,
    staged_discovery: athena_core_control::discovery_model::NativeDiscoverySnapshot,
    canonical_discovery: athena_core_control::discovery_model::NativeDiscoverySnapshot,
}

#[cfg(test)]
mod command_scope_tests {
    use super::*;

    #[test]
    fn publication_expectation_fences_only_the_athena_pointer() {
        assert!(require_expected_published_head(None, None).is_ok());
        assert!(require_expected_published_head(None, Some("seed")).is_ok());
        assert!(require_expected_published_head(Some("seed"), Some("seed")).is_ok());
        for actual in [None, Some("advanced")] {
            let error = require_expected_published_head(Some("seed"), actual).unwrap_err();
            assert_eq!(error.failure.code, "published_head_changed");
            assert_eq!(
                error.failure.certainty,
                athena_core_control::FailureCertainty::Known
            );
        }
        // A present empty expectation must never become an omitted fence.
        assert!(require_expected_published_head(Some(""), Some("seed")).is_err());
        assert!(require_expected_published_head(Some(" "), None).is_err());
    }

    #[test]
    fn publish_and_run_push_scope_survives_claim_takeover() {
        let run_id = Uuid::new_v4();
        let stable = format!("publish-and-run:{run_id}:git-push");
        let first = publication_command_scope(
            Uuid::new_v4(),
            Uuid::new_v4(),
            "mutate-remote",
            Some(&stable),
        );
        let takeover = publication_command_scope(
            Uuid::new_v4(),
            Uuid::new_v4(),
            "mutate-remote",
            Some(&stable),
        );
        assert_eq!(first, takeover);

        let standalone_first =
            publication_command_scope(Uuid::new_v4(), Uuid::new_v4(), "mutate-remote", None);
        let standalone_second =
            publication_command_scope(Uuid::new_v4(), Uuid::new_v4(), "mutate-remote", None);
        assert_ne!(standalone_first, standalone_second);
    }

    #[test]
    fn mutation_dispatch_releases_only_after_proven_absence() {
        use crate::endpoint_transport::EndpointCommandRoundTripFailure;

        assert!(publication_mutation_dispatch_failure(
            EndpointCommandRoundTripFailure::NotPersisted("absent".to_owned())
        )
        .should_release_claim());
        assert!(!publication_mutation_dispatch_failure(
            EndpointCommandRoundTripFailure::Indeterminate("unknown".to_owned())
        )
        .should_release_claim());
        assert!(
            !publication_mutation_dispatch_failure(EndpointCommandRoundTripFailure::TimedOut)
                .should_release_claim()
        );
    }

    #[test]
    fn recovery_ensure_preserves_only_unknown_terminal_outcomes() {
        use athena_proto::common::v1::{FailureCertainty, FailureKind};

        for code in ["request_timeout", "git_commit_outcome_unknown"] {
            assert!(!recovery_ensure_failure(CommandFailure {
                code: code.to_owned(),
                message: "outcome unknown".to_owned(),
                retryable: true,
                kind: FailureKind::Unavailable as i32,
                certainty: FailureCertainty::Unknown as i32,
            })
            .should_release_claim());
        }
        for code in [
            "target_dirty",
            "existing_worktree_conflict",
            "head_unreachable",
        ] {
            assert!(recovery_ensure_failure(CommandFailure {
                code: code.to_owned(),
                message: "definite rejection".to_owned(),
                retryable: false,
                kind: FailureKind::FailedPrecondition as i32,
                certainty: FailureCertainty::Known as i32,
            })
            .should_release_claim());
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedAttachmentPublication {
    pub(crate) head_sha: String,
    pending: Option<PendingPreparingPublication>,
}

impl PreparedAttachmentPublication {
    pub(crate) fn canonical_discovery(
        &self,
    ) -> Option<&athena_core_control::discovery_model::NativeDiscoverySnapshot> {
        self.pending
            .as_ref()
            .map(|pending| &pending.canonical_discovery)
    }
}

async fn require_preparing_attachment_run(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    preparation: PreparingPublicationRequest<'_>,
) -> Result<(), ApplicationError> {
    let run_id = preparation.claim.run_id;
    if !state
        .store
        .renew_run_preparation(preparation.claim, super::RUN_PREPARATION_LEASE_SECONDS)
        .await
        .map_err(store_error)?
    {
        abandon_publication_claim(state, claimed).await;
        return Err(store_error(StoreError::coded_conflict(
            athena_core_control_service::store::StoreConflictKind::RunPreparationLeaseLost,
        )));
    }
    let status = match state.store.get_run_status(run_id).await {
        Ok(status) => status,
        Err(error) => {
            abandon_publication_claim(state, claimed).await;
            return Err(store_error(error));
        }
    };
    if status != athena_core_control::lifecycle::RunStatus::Preparing {
        abandon_publication_claim(state, claimed).await;
        return Err(app_error(
            StatusCode::CONFLICT,
            "Publish-and-Run preparation is no longer active.".to_string(),
        ));
    }
    Ok(())
}

async fn publication_caller(
    state: &AttachmentsState,
    headers: &HeaderMap,
    lab_id: Uuid,
    session_id: Uuid,
) -> Result<crate::run_api::RunCaller, ApplicationError> {
    let user_id = authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await?
        .user_id;
    require_attachment_mutation_role(&state.store, lab_id, user_id).await?;
    store::visible_session(state.store.pool(), lab_id, session_id, user_id, false)
        .await
        .map_err(store_error)?
        .ok_or_else(|| app_error(StatusCode::NOT_FOUND, "Session not found".into()))?;
    Ok(crate::run_api::RunCaller::Human { user_id })
}

pub(super) async fn publish_attachment(
    State(state): State<AttachmentsState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, attachment_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<PublishAttachmentBody>,
) -> Result<Json<Value>, ApplicationError> {
    let caller = publication_caller(&state, &headers, lab_id, session_id).await?;
    let (_, payload) = state
        .application
        .publish_session_repo(
            &caller,
            crate::session_api::PublishSessionRepoCommand {
                session_id,
                attachment_id,
                expected_selection_version: body.expected_selection_version,
                expected_published_head_sha: body.expected_published_head_sha,
                upload_code_bundle: body.upload_code_bundle,
            },
        )
        .await?;
    Ok(Json(payload))
}

pub(super) async fn reconcile_attachment(
    State(state): State<AttachmentsState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, attachment_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<ReconcileAttachmentBody>,
) -> Result<Json<Value>, ApplicationError> {
    let caller = publication_caller(&state, &headers, lab_id, session_id).await?;
    let (_, payload) = state
        .application
        .reconcile_session_repo(
            &caller,
            crate::session_api::ReconcileSessionRepoCommand {
                session_id,
                attachment_id,
                expected_selection_version: body.expected_selection_version,
                mode: body.mode,
                expected_remote_head_sha: body.expected_remote_head_sha,
            },
        )
        .await?;
    Ok(Json(payload))
}
