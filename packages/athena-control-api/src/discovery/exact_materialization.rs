//! Generation-fenced discovery and publication scans with source-owned budgets.
use super::{snapshot_codec::typed_discovery_snapshot, DiscoveryRefreshFailure};
use crate::ApplicationError;
use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, DiscoverWorkspaceCommand, GetMaterializationStatusCommand,
    InspectDiscoveryCommand, MaterializationFence, MaterializationResult,
    PrepareExactPublicationCommand,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExactMaterializationObservation {
    head_sha: Option<String>,
    is_dirty: bool,
    materialized_path: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ExactDiscoveryTarget {
    pub(crate) materialization: MaterializationFence,
    pub(crate) target_kind: String,
    pub(crate) materialized_path: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ExactDiscoveryObservation {
    pub(crate) target_kind: String,
    pub(crate) authoring_context_id: Uuid,
    pub(crate) branch_name: String,
    pub(crate) head_sha: Option<String>,
    pub(crate) is_dirty: bool,
    pub(crate) worktree_path: String,
    pub(crate) discovery: NativeDiscoverySnapshot,
}

pub(super) fn command_failure(
    failure: athena_proto::common::v1::Failure,
) -> DiscoveryRefreshFailure {
    DiscoveryRefreshFailure {
        failure: ApplicationError::from_protocol_failure(
            failure,
            athena_core_control::FailureCertainty::Known,
        )
        .failure,
    }
}

fn exact_status_observation(
    result: athena_proto::runtime::endpoint::v1::CommandResult,
    target: &ExactDiscoveryTarget,
) -> Result<ExactMaterializationObservation, DiscoveryRefreshFailure> {
    let materialization = match result.outcome {
        Some(command_result::Outcome::Materialization(materialization)) => materialization,
        Some(command_result::Outcome::Failure(failure)) => return Err(command_failure(failure)),
        _ => {
            return Err(DiscoveryRefreshFailure::invalid_response(
                "attachment host returned the wrong materialization-status result",
            ))
        }
    };
    let MaterializationResult {
        materialization,
        materialized_path,
        head_sha,
        is_dirty,
    } = materialization;
    if materialization.as_ref() != Some(&target.materialization)
        || materialized_path != target.materialized_path
        || head_sha.as_deref().is_some_and(|head_sha| {
            !crate::endpoint_transport::is_canonical_git_commit_id(head_sha)
        })
    {
        return Err(DiscoveryRefreshFailure::invalid_response(
            "attachment host returned status for a different materialization",
        ));
    }
    Ok(ExactMaterializationObservation {
        head_sha,
        is_dirty,
        materialized_path,
    })
}

fn exact_discovery_snapshot(
    result: athena_proto::runtime::endpoint::v1::CommandResult,
    target: &ExactDiscoveryTarget,
) -> Result<NativeDiscoverySnapshot, DiscoveryRefreshFailure> {
    let discovery = match result.outcome {
        Some(command_result::Outcome::Discovery(discovery)) => discovery,
        Some(command_result::Outcome::Failure(failure)) => return Err(command_failure(failure)),
        _ => {
            return Err(DiscoveryRefreshFailure::invalid_response(
                "attachment host returned the wrong discovery result",
            ))
        }
    };
    if discovery.materialization.as_ref() != Some(&target.materialization) {
        return Err(DiscoveryRefreshFailure::invalid_response(
            "attachment host returned discovery for a different materialization",
        ));
    }
    typed_discovery_snapshot(discovery.snapshot)
}

async fn exact_endpoint_round_trip(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    command_scope: &str,
    command_suffix: &str,
    payload: endpoint_command::Payload,
    timeout: std::time::Duration,
    cancellation: &CancellationToken,
    mutating: bool,
) -> Result<athena_proto::runtime::endpoint::v1::CommandResult, DiscoveryRefreshFailure> {
    if cancellation.is_cancelled() {
        return Err(interrupted_discovery_refresh());
    }
    let command_id = crate::endpoint_transport::endpoint_command_id(
        compute_endpoint_id,
        &format!("{command_scope}:{command_suffix}"),
    );
    let timeout = crate::workspaces_control::endpoint_round_trip_timeout(timeout);
    let command = crate::endpoint_transport::build_endpoint_command(
        command_id,
        connection_generation,
        timeout,
        payload,
    );
    crate::endpoint_transport::endpoint_command_round_trip(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        command,
        timeout,
        Some(cancellation),
    )
    .await
    .map_err(|failure| DiscoveryRefreshFailure {
        failure: if mutating {
            crate::workspaces_control::endpoint_mutation_round_trip_failure_error(failure).failure
        } else {
            crate::workspaces_control::endpoint_read_round_trip_failure_error(failure).failure
        },
    })
}

enum ExactMaterializationScan {
    Discover,
    PreparePublication {
        lab_id: Uuid,
        repo_url: String,
        commit_sha: String,
        upload_code_bundle: bool,
    },
}

fn interrupted_discovery_refresh() -> DiscoveryRefreshFailure {
    DiscoveryRefreshFailure {
        failure: crate::tool_application::interrupted_error().failure,
    }
}

/// Scan one exact generation-fenced materialization and accept the snapshot
/// only when status before and after the scan is byte-for-byte stable.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn discover_exact_materialization(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    target: ExactDiscoveryTarget,
    command_scope: &str,
    cancellation: &CancellationToken,
) -> Result<ExactDiscoveryObservation, DiscoveryRefreshFailure> {
    exact_materialization_scan(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        target,
        command_scope,
        cancellation,
        ExactMaterializationScan::Discover,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare_exact_publication_materialization(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    target: ExactDiscoveryTarget,
    lab_id: Uuid,
    repo_url: String,
    commit_sha: String,
    upload_code_bundle: bool,
    command_scope: &str,
    cancellation: &CancellationToken,
) -> Result<ExactDiscoveryObservation, DiscoveryRefreshFailure> {
    if cancellation.is_cancelled() {
        return Err(interrupted_discovery_refresh());
    }
    exact_materialization_scan(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        target,
        command_scope,
        cancellation,
        ExactMaterializationScan::PreparePublication {
            lab_id,
            repo_url,
            commit_sha,
            upload_code_bundle,
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn exact_materialization_scan(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    target: ExactDiscoveryTarget,
    command_scope: &str,
    cancellation: &CancellationToken,
    scan: ExactMaterializationScan,
) -> Result<ExactDiscoveryObservation, DiscoveryRefreshFailure> {
    let status_timeout = std::time::Duration::from_secs(30);
    let before = exact_endpoint_round_trip(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        command_scope,
        "status-before",
        endpoint_command::Payload::GetMaterializationStatus(GetMaterializationStatusCommand {
            materialization: Some(target.materialization.clone()),
            expected_path: target.materialized_path.clone(),
        }),
        status_timeout,
        cancellation,
        false,
    )
    .await
    .and_then(|result| exact_status_observation(result, &target))?;

    let commit_sha = match &scan {
        ExactMaterializationScan::Discover => None,
        ExactMaterializationScan::PreparePublication { commit_sha, .. } => Some(commit_sha.clone()),
    };
    let inspection = exact_endpoint_round_trip(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        command_scope,
        "inspect-discovery",
        endpoint_command::Payload::InspectDiscovery(InspectDiscoveryCommand {
            materialization: Some(target.materialization.clone()),
            commit_sha: commit_sha.clone(),
        }),
        std::time::Duration::from_secs(120),
        cancellation,
        false,
    )
    .await?;
    let discovery_timeout = match inspection.outcome {
        Some(command_result::Outcome::DiscoveryInspection(inspection))
            if inspection.materialization.as_ref() == Some(&target.materialization)
                && inspection.commit_sha == commit_sha
                && inspection.timeout_seconds > 0 => {
            let timeout = std::time::Duration::from_secs(inspection.timeout_seconds);
            tokio::time::Instant::now().checked_add(timeout).ok_or_else(|| {
                DiscoveryRefreshFailure::invalid_response("discovery execution budget is not representable")
            })?;
            timeout
        }
        Some(command_result::Outcome::Failure(failure)) => return Err(command_failure(failure)),
        _ => return Err(DiscoveryRefreshFailure::invalid_response(
            "attachment host returned discovery configuration for a different source or an invalid budget",
        )),
    };

    let discovery_result = match scan {
        ExactMaterializationScan::Discover => {
            exact_endpoint_round_trip(
                runtime,
                waiters,
                compute_endpoint_id,
                connection_generation,
                command_scope,
                "discover",
                endpoint_command::Payload::DiscoverWorkspace(DiscoverWorkspaceCommand {
                    materialization: Some(target.materialization.clone()),
                    scan_paths: Vec::new(),
                }),
                discovery_timeout,
                cancellation,
                false,
            )
            .await?
        }
        ExactMaterializationScan::PreparePublication {
            lab_id,
            repo_url,
            commit_sha,
            upload_code_bundle,
        } => {
            if cancellation.is_cancelled() {
                return Err(interrupted_discovery_refresh());
            }
            exact_endpoint_round_trip(
                runtime,
                waiters,
                compute_endpoint_id,
                connection_generation,
                command_scope,
                "prepare-publication",
                endpoint_command::Payload::PrepareExactPublication(
                    PrepareExactPublicationCommand {
                        materialization: Some(target.materialization.clone()),
                        lab_id: lab_id.to_string(),
                        repo_url,
                        commit_sha,
                        upload_code_bundle,
                        workspace_id: None,
                    },
                ),
                discovery_timeout,
                cancellation,
                true,
            )
            .await?
        }
    };

    let after = exact_endpoint_round_trip(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        command_scope,
        "status-after",
        endpoint_command::Payload::GetMaterializationStatus(GetMaterializationStatusCommand {
            materialization: Some(target.materialization.clone()),
            expected_path: target.materialized_path.clone(),
        }),
        status_timeout,
        cancellation,
        false,
    )
    .await
    .and_then(|result| exact_status_observation(result, &target))?;

    if before != after {
        return Err(DiscoveryRefreshFailure::materialization_changed());
    }
    let discovery = exact_discovery_snapshot(discovery_result, &target)?;
    let authoring_context_id = Uuid::parse_str(&target.materialization.authoring_context_id)
        .map_err(|_| {
            DiscoveryRefreshFailure::invalid_response(
                "attachment discovery target has an invalid authoring-context fence",
            )
        })?;
    Ok(ExactDiscoveryObservation {
        target_kind: target.target_kind,
        authoring_context_id,
        branch_name: target.materialization.branch_name,
        head_sha: after.head_sha,
        is_dirty: after.is_dirty,
        worktree_path: after.materialized_path,
        discovery,
    })
}
