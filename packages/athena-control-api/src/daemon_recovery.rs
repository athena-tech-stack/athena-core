//! Exact recovery for durable daemon-backed session attachments.
//!
//! Explicit attachment preparation probes only the demanded active binding and
//! may recreate its managed worktree when the durable observation proves it was
//! clean at the current published head. Endpoint activation performs no
//! repository work. Recovery never chooses placement, changes attachment
//! selection, or moves a branch.

use std::time::Duration;

use athena_core_control_service::store::session_attachment_mutations::renew_attachment_mutation_claim;
use athena_core_control_service::store::session_attachments::{
    fail_attachment_preparation_claim, finalize_daemon_recovery_observation,
    finalize_daemon_recovery_repair, prepare_claimed_daemon_recovery,
    prepare_daemon_recovery_probe, resolve_daemon_recovery_candidate, ClaimedDaemonRecovery,
    DaemonRecoveryObservation, DaemonRecoveryProbe, FinalizedDaemonRecovery,
};
use athena_core_control_service::store::PgCoreControlStore;
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use athena_runtime_plane_service::state::RuntimePlaneState;
use chrono::Duration as ChronoDuration;
use uuid::Uuid;

use crate::endpoint_transport::EndpointResponseWaiters;

const RECOVERY_CLAIM_SECONDS: i64 = 120;
const RECOVERY_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

fn recovery_target(
    recovery: &DaemonRecoveryProbe,
) -> crate::materialization_io::ExactMaterializationTarget<'_> {
    crate::materialization_io::ExactMaterializationTarget {
        workspace_id: recovery.workspace_id,
        repo_surface_kind: &recovery.target_kind,
        authoring_context_id: recovery.authoring_context_id,
        materialization_binding_id: recovery.materialization_binding_id,
        branch_name: &recovery.branch_name,
        expected_worktree_path: Some(&recovery.expected_materialized_path),
    }
}

fn recovery_observation(
    recovery: &DaemonRecoveryProbe,
    observation: crate::materialization_io::ExactMaterializationObservation,
) -> DaemonRecoveryObservation {
    DaemonRecoveryObservation {
        branch_name: recovery.branch_name.clone(),
        head_sha: observation.head_sha,
        is_dirty: observation.is_dirty,
        worktree_path: observation.worktree_path,
    }
}

fn recovery_generation(
    recovery: &DaemonRecoveryProbe,
) -> Result<ComputeEndpointConnectionGeneration, String> {
    let generation = u64::try_from(recovery.target_connection_generation)
        .map_err(|_| "daemon recovery generation is invalid".to_owned())?;
    ComputeEndpointConnectionGeneration::new(generation).map_err(str::to_owned)
}

async fn round_trip(
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    recovery: &DaemonRecoveryProbe,
    operation_id: Uuid,
    phase: &str,
    payload: athena_proto::runtime::endpoint::v1::endpoint_command::Payload,
) -> Result<
    athena_proto::runtime::endpoint::v1::CommandResult,
    crate::endpoint_transport::EndpointCommandRoundTripFailure,
> {
    let command_id = crate::endpoint_transport::endpoint_command_id(
        recovery.target_compute_endpoint_id,
        &format!("daemon-recovery:{operation_id}:{phase}"),
    );
    crate::workspaces_control::endpoint_round_trip_outcome_on_generation_with_id(
        runtime,
        waiters,
        recovery.target_compute_endpoint_id,
        recovery_generation(recovery).map_err(|message| {
            crate::endpoint_transport::EndpointCommandRoundTripFailure::Indeterminate(message)
        })?,
        command_id,
        payload,
        RECOVERY_REQUEST_TIMEOUT,
    )
    .await
}

async fn finish_unavailable(store: &PgCoreControlStore, recovery: &ClaimedDaemonRecovery) {
    let failure = crate::ApplicationError::known_conflict(
        "attachment_materialization_unavailable",
        "Session attachment repository materialization is unavailable",
    )
    .failure;
    if let Err(error) =
        fail_attachment_preparation_claim(store.pool(), recovery.claim, &failure).await
    {
        tracing::debug!(%error, attachment_id = %recovery.claim.attachment_id,
            "daemon recovery could not settle its failed preparation");
    }
}

enum RecoveryProbe {
    Present(DaemonRecoveryObservation),
    WorktreeMissing,
    Unavailable,
}

async fn observe_recovery_target(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    recovery: &DaemonRecoveryProbe,
    operation_id: Uuid,
) -> RecoveryProbe {
    let target = recovery_target(recovery);
    let fence = match crate::materialization_io::exact_materialization_fence(
        store.pool(),
        recovery.target_compute_endpoint_id,
        target,
    )
    .await
    {
        Ok(fence) => fence,
        Err(error) => {
            tracing::debug!(
                %error,
                attachment_id = %recovery.attachment_id,
                "daemon recovery status fence is no longer exact"
            );
            return RecoveryProbe::Unavailable;
        }
    };
    let payload = match crate::materialization_io::typed_status_request(
        fence,
        &recovery.expected_materialized_path,
    ) {
        Ok(payload) => payload,
        Err(_) => return RecoveryProbe::Unavailable,
    };
    let response =
        match round_trip(runtime, waiters, recovery, operation_id, "status", payload).await {
            Ok(response) => response,
            Err(error) => {
                tracing::debug!(
                    %error,
                    attachment_id = %recovery.attachment_id,
                    "daemon recovery status request failed"
                );
                return RecoveryProbe::Unavailable;
            }
        };
    match crate::materialization_io::validate_typed_status_response(response, target) {
        Ok(observation) => RecoveryProbe::Present(recovery_observation(recovery, observation)),
        Err(crate::materialization_io::ExactMaterializationValidationError::WorktreeMissing {
            ..
        }) => RecoveryProbe::WorktreeMissing,
        Err(_) => RecoveryProbe::Unavailable,
    }
}

enum RecoveryRepair {
    Repaired(DaemonRecoveryObservation),
    DefiniteFailure,
    Indeterminate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DaemonRecoveryOutcome {
    /// No exact recovery surface was available; ordinary placement may resolve
    /// the current selection instead.
    NotApplicable,
    /// The exact existing materialization was observed or repaired.
    Prepared,
    /// The exact surface was probed but could not be used safely. Do not fall
    /// through to a second, claim-backed status probe.
    Unavailable,
}

async fn repair_missing_recovery_target(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    recovery: &ClaimedDaemonRecovery,
) -> RecoveryRepair {
    let Some(head_sha) = recovery.repair_head_sha().map(str::to_owned) else {
        return RecoveryRepair::DefiniteFailure;
    };
    let target = recovery_target(&recovery.probe);
    let Ok(fence) = crate::materialization_io::exact_materialization_fence(
        store.pool(),
        recovery.probe.target_compute_endpoint_id,
        target,
    )
    .await
    else {
        return RecoveryRepair::DefiniteFailure;
    };
    let Ok(payload) = crate::materialization_io::typed_ensure_request(fence, &head_sha) else {
        return RecoveryRepair::DefiniteFailure;
    };
    let response = match round_trip(
        runtime,
        waiters,
        &recovery.probe,
        recovery.claim.id,
        "ensure",
        payload,
    )
    .await
    {
        Ok(response) => response,
        Err(crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(_)) => {
            return RecoveryRepair::DefiniteFailure
        }
        Err(
            crate::endpoint_transport::EndpointCommandRoundTripFailure::Indeterminate(_)
            | crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut,
        ) => return RecoveryRepair::Indeterminate,
    };
    match crate::materialization_io::validate_typed_ensure_response(response, target, &head_sha) {
        Ok(observation) => {
            RecoveryRepair::Repaired(recovery_observation(&recovery.probe, observation))
        }
        Err(error) if error.is_indeterminate() => RecoveryRepair::Indeterminate,
        Err(_) => RecoveryRepair::DefiniteFailure,
    }
}

async fn publish_recovery(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    recovery: &DaemonRecoveryProbe,
    finalized: FinalizedDaemonRecovery,
) {
    for recipient in finalized.session_recipients {
        crate::session_notifications::publish_user_session_collection_invalidated(
            runtime,
            recipient.user_id,
            recovery.lab_id,
            recipient.session_id,
        );
    }
    crate::workspace_notifications::publish_workspace_status_updates(
        store,
        runtime,
        recovery.lab_id,
        &[recovery.workspace_id],
    )
    .await;
    crate::discovery::schedule_discovery_refresh(
        crate::discovery::DiscoveryRefreshState {
            store: store.clone(),
            runtime: runtime.clone(),
            waiters: waiters.clone(),
        },
        recovery.authoring_context_id,
        recovery.target_compute_endpoint_id,
    );
}

/// Re-probe one selected attachment at the explicit preparation boundary.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn recover_session_attachment_materialization(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
    principal: &athena_core_control_service::store::session_api_authority::SessionApiPrincipal,
    selection_fence: athena_core_control_service::store::session_attachment_mutations::AttachmentSelectionFence<'_>,
) -> Result<DaemonRecoveryOutcome, crate::ApplicationError> {
    let candidate = resolve_daemon_recovery_candidate(
        store.pool(),
        lab_id,
        session_id,
        user_id,
        attachment_id,
        target_compute_endpoint_id,
    )
    .await
    .map_err(crate::ApplicationError::known_from_store_error)?;
    let Some(candidate) = candidate else {
        return Ok(DaemonRecoveryOutcome::NotApplicable);
    };
    if candidate.selection_version != selection_fence.version() {
        return Err(crate::ApplicationError::known_conflict(
            athena_core_control_service::store::StoreConflictKind::AttachmentSelectionChanged
                .code(),
            "Attachment selection changed before preparation",
        ));
    }
    let probe = prepare_daemon_recovery_probe(
        store.pool(),
        &candidate,
        target_compute_endpoint_id,
        target_connection_generation,
    )
    .await
    .map_err(crate::ApplicationError::known_from_store_error)?;
    Ok(
        match observe_recovery_target(store, runtime, waiters, &probe, Uuid::new_v4()).await {
            RecoveryProbe::Present(observation) => {
                match finalize_daemon_recovery_observation(store.pool(), &probe, observation).await
                {
                    Ok(finalized) => {
                        publish_recovery(store, runtime, waiters, &probe, finalized).await;
                        DaemonRecoveryOutcome::Prepared
                    }
                    Err(error) => {
                        tracing::debug!(
                            %error,
                            %attachment_id,
                            "attachment materialization observation lost its exact fence"
                        );
                        DaemonRecoveryOutcome::Unavailable
                    }
                }
            }
            RecoveryProbe::WorktreeMissing => {
                if probe.repair_head_sha().is_none() {
                    return Ok(DaemonRecoveryOutcome::Unavailable);
                }
                let claim = athena_core_control_service::store::session_attachment_mutations::claim_public_attachment_selection_mutation(
                store.pool(), store.authorization(), principal, session_id, attachment_id,
                selection_fence, "daemon_materialization_recovery",
                ChronoDuration::seconds(RECOVERY_CLAIM_SECONDS),
            ).await.map_err(crate::ApplicationError::known_from_store_error)?;
                let recovery = match prepare_claimed_daemon_recovery(
                    store.pool(),
                    &candidate,
                    claim,
                    target_compute_endpoint_id,
                    target_connection_generation,
                )
                .await
                {
                    Ok(recovery) => recovery,
                    Err(error) => {
                        let error = crate::ApplicationError::known_from_store_error(error);
                        fail_attachment_preparation_claim(store.pool(), claim, &error.failure)
                            .await
                            .map_err(crate::ApplicationError::known_from_store_error)?;
                        return Err(error);
                    }
                };
                if renew_attachment_mutation_claim(
                    store.pool(),
                    recovery.claim,
                    ChronoDuration::seconds(RECOVERY_CLAIM_SECONDS),
                )
                .await
                .is_err()
                {
                    finish_unavailable(store, &recovery).await;
                    return Ok(DaemonRecoveryOutcome::Unavailable);
                }
                let observation = match repair_missing_recovery_target(
                    store, runtime, waiters, &recovery,
                )
                .await
                {
                    RecoveryRepair::Repaired(observation) => observation,
                    RecoveryRepair::DefiniteFailure => {
                        finish_unavailable(store, &recovery).await;
                        return Ok(DaemonRecoveryOutcome::Unavailable);
                    }
                    RecoveryRepair::Indeterminate => {
                        // The ensure may already be durable or executing. Keep the
                        // exact claim active for bounded recovery.
                        return Ok(DaemonRecoveryOutcome::Unavailable);
                    }
                };
                match finalize_daemon_recovery_repair(store.pool(), &recovery, observation).await {
                    Ok(finalized) => {
                        publish_recovery(store, runtime, waiters, &recovery.probe, finalized).await;
                        DaemonRecoveryOutcome::Prepared
                    }
                    Err(error) => {
                        tracing::debug!(
                            %error,
                            %attachment_id,
                            "attachment materialization repair lost its exact fence"
                        );
                        finish_unavailable(store, &recovery).await;
                        DaemonRecoveryOutcome::Unavailable
                    }
                }
            }
            RecoveryProbe::Unavailable => DaemonRecoveryOutcome::Unavailable,
        },
    )
}
