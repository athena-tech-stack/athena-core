//! Native workspace write routes: update, delete, and daemon git operations.
//! Reads, branch round-trips, and authenticated
//! workspace sync are owned by adjacent Rust route modules.

use crate::ApplicationError;

use athena_core_control_service::store::repo_surfaces::{
    list_workspace_repo_topology, WorkspaceRepoTopology,
};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::patch,
    Json, Router,
};
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};

pub const MODULE_OWNER: &str = "workspace control-plane routes";

// A caller's timeout covers work after the endpoint receives a command. Keep
// a separate bounded allowance for delivery and admission under endpoint load.
const ENDPOINT_COMMAND_DELIVERY_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) fn endpoint_round_trip_timeout(
    operation_timeout: std::time::Duration,
) -> std::time::Duration {
    operation_timeout.saturating_add(ENDPOINT_COMMAND_DELIVERY_GRACE)
}

#[derive(Clone)]
struct WorkspacesState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig, runtime: RuntimePlaneState) -> Router {
    let state = WorkspacesState {
        store,
        auth,
        runtime,
    };
    Router::new()
        .route(
            "/api/workspaces/:workspace_id",
            patch(update_workspace).delete(delete_workspace),
        )
        .with_state(state)
}

fn app_error(status: StatusCode, detail: String) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

fn dispatched_store_error(error: StoreError) -> ApplicationError {
    ApplicationError::from_dispatched_store_mutation(error)
}

async fn authenticate(
    state: &WorkspacesState,
    headers: &HeaderMap,
) -> Result<Uuid, ApplicationError> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(ApplicationError::from)
}

/// Workspace row + viewer access check; returns (lab_id, name, repo_url,
/// created_at).
fn connected_generations(
    state: &WorkspacesState,
    workspace_ids: &[Uuid],
) -> HashMap<(Uuid, Uuid), i64> {
    let mut connected = HashMap::new();
    let endpoints = state
        .runtime
        .endpoints
        .snapshot()
        .expect("endpoint registry lock");
    for workspace_id in workspace_ids {
        for compute_endpoint_id in
            endpoints.connected_compute_endpoints_for_workspace(*workspace_id)
        {
            let generation = endpoints
                .connection_generation(compute_endpoint_id)
                .expect("connected endpoint has a connection generation");
            let generation = i64::try_from(generation.get())
                .expect("registered connection generation was validated as i64");
            connected.insert((*workspace_id, compute_endpoint_id), generation);
        }
    }
    connected
}

async fn topology_for(
    state: &WorkspacesState,
    lab_id: Uuid,
    workspace_id: Uuid,
    user_id: Uuid,
) -> Result<WorkspaceRepoTopology, ApplicationError> {
    let connected = connected_generations(state, &[workspace_id]);
    let topologies = list_workspace_repo_topology(state.store.pool(), lab_id, user_id, &connected)
        .await
        .map_err(store_error)?;
    topologies
        .into_iter()
        .find(|topology| topology.workspace_id == workspace_id)
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                format!("Workspace {workspace_id} not found"),
            )
        })
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateWorkspaceRequest {
    #[serde(default)]
    name: Option<String>,
}

async fn update_workspace(
    State(state): State<WorkspacesState>,
    headers: HeaderMap,
    crate::ApiPath(workspace_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<UpdateWorkspaceRequest>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = authenticate(&state, &headers).await?;
    let updated_name = body
        .name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let lab_id = sqlx::query_scalar!(
        "SELECT lab_id FROM workspaces WHERE id = $1 FOR UPDATE",
        workspace_id,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .ok_or_else(|| {
        app_error(
            StatusCode::NOT_FOUND,
            format!("Workspace {workspace_id} not found"),
        )
    })?;
    athena_core_control_service::store::authorization::authorize_lab_action_after_resource_lock_tx(
        &mut *transaction,
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageWorkspaces,
    )
    .await
    .map_err(store_error)?;
    if let Some(name) = updated_name {
        sqlx::query!(
            "UPDATE workspaces SET name = $2 WHERE id = $1",
            workspace_id,
            name
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| dispatched_store_error(StoreError::from(error)))?;
    }
    transaction
        .commit()
        .await
        .map_err(|error| dispatched_store_error(StoreError::from(error)))?;
    let topology = topology_for(&state, lab_id, workspace_id, user_id)
        .await
        .map_err(|error| {
            if updated_name.is_some() {
                error.with_certainty(athena_core_control::FailureCertainty::Unknown)
            } else {
                error
            }
        })?;
    Ok(Json(crate::workspaces_read::workspace_payload(&topology)))
}

async fn delete_workspace(
    State(state): State<WorkspacesState>,
    headers: HeaderMap,
    crate::ApiPath(workspace_id): crate::ApiPath<Uuid>,
) -> Result<Response, ApplicationError> {
    let user_id = authenticate(&state, &headers).await?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let lab_id = sqlx::query_scalar!(
        "SELECT lab_id FROM workspaces WHERE id = $1 FOR UPDATE",
        workspace_id,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .ok_or_else(|| {
        app_error(
            StatusCode::NOT_FOUND,
            format!("Workspace {workspace_id} not found"),
        )
    })?;
    athena_core_control_service::store::authorization::authorize_lab_action_after_resource_lock_tx(
        &mut *transaction,
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::Delete,
    )
    .await
    .map_err(store_error)?;
    sqlx::query!("DELETE FROM workspaces WHERE id = $1", workspace_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| dispatched_store_error(StoreError::from(error)))?;
    transaction
        .commit()
        .await
        .map_err(|error| dispatched_store_error(StoreError::from(error)))?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

pub(crate) async fn endpoint_read_round_trip_on_generation(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    command_id: Uuid,
    payload: athena_proto::runtime::endpoint::v1::endpoint_command::Payload,
    timeout: std::time::Duration,
) -> Result<athena_proto::runtime::endpoint::v1::CommandResult, ApplicationError> {
    endpoint_round_trip_outcome_on_generation_with_id(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        command_id,
        payload,
        timeout,
    )
    .await
    .map_err(endpoint_read_round_trip_failure_error)
}

pub(crate) async fn endpoint_round_trip_outcome_on_generation_with_id(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    command_id: Uuid,
    payload: athena_proto::runtime::endpoint::v1::endpoint_command::Payload,
    timeout: std::time::Duration,
) -> Result<
    athena_proto::runtime::endpoint::v1::CommandResult,
    crate::endpoint_transport::EndpointCommandRoundTripFailure,
> {
    let round_trip_timeout = endpoint_round_trip_timeout(timeout);
    let command = crate::endpoint_transport::build_endpoint_command(
        command_id,
        connection_generation,
        round_trip_timeout,
        payload,
    );
    crate::endpoint_transport::endpoint_command_round_trip(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        command,
        round_trip_timeout,
        Some(&runtime.shutdown),
    )
    .await
}

pub(crate) fn endpoint_mutation_round_trip_failure_error(
    failure: crate::endpoint_transport::EndpointCommandRoundTripFailure,
) -> ApplicationError {
    let status = if matches!(
        failure,
        crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut
    ) {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    endpoint_round_trip_failure_application_error(failure).with_http_status(status)
}

pub(crate) fn endpoint_read_round_trip_failure_error(
    failure: crate::endpoint_transport::EndpointCommandRoundTripFailure,
) -> ApplicationError {
    endpoint_mutation_round_trip_failure_error(failure)
        .with_certainty(athena_core_control::FailureCertainty::Known)
}

pub(crate) async fn origin_repo_branches(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    endpoint_id: Uuid,
    workspace_id: Uuid,
) -> Result<Vec<(String, String)>, ApplicationError> {
    let result = endpoint_read_round_trip(
        runtime,
        waiters,
        endpoint_id,
        athena_proto::runtime::endpoint::v1::endpoint_command::Payload::ListRemoteBranches(
            athena_proto::runtime::endpoint::v1::ListRemoteBranchesCommand {
                workspace_id: workspace_id.to_string(),
                remote_name: "origin".to_owned(),
            },
        ),
        std::time::Duration::from_secs(10),
    )
    .await?;
    Ok(remote_branches_result(result)?
        .branches
        .into_iter()
        .map(|branch| (branch.branch_name, branch.head_sha))
        .collect())
}

pub(crate) async fn published_repo_branches(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    repo_id: Option<&str>,
) -> Result<Vec<(String, String)>, ApplicationError> {
    let branches = sqlx::query!(
        "SELECT head.branch_name, head.commit_sha FROM published_branch_heads head \
         JOIN published_snapshots snapshot \
           ON snapshot.lab_id = head.lab_id AND snapshot.repo_id = head.repo_id \
          AND snapshot.commit_sha = head.commit_sha \
         WHERE head.lab_id = $1 AND head.repo_id = $2 ORDER BY head.branch_name",
        lab_id,
        repo_id,
    )
    .fetch_all(store.pool())
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?;
    Ok(branches
        .into_iter()
        .map(|branch| (branch.branch_name, branch.commit_sha))
        .collect::<Vec<_>>())
}

pub(crate) async fn endpoint_read_round_trip(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    payload: athena_proto::runtime::endpoint::v1::endpoint_command::Payload,
    timeout: std::time::Duration,
) -> Result<athena_proto::runtime::endpoint::v1::CommandResult, ApplicationError> {
    let connection_generation =
        crate::endpoint_transport::current_connection_generation(runtime, compute_endpoint_id)
            .map_err(|_| {
                app_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Endpoint connection is unavailable".to_owned(),
                )
            })?;
    endpoint_read_round_trip_on_generation(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        Uuid::new_v4(),
        payload,
        timeout,
    )
    .await
}

fn remote_branches_result(
    result: athena_proto::runtime::endpoint::v1::CommandResult,
) -> Result<athena_proto::runtime::endpoint::v1::RemoteBranchesResult, ApplicationError> {
    use athena_proto::runtime::endpoint::v1::command_result::Outcome;

    match result.outcome {
        Some(Outcome::RemoteBranches(branches))
            if branches.branches.iter().all(|branch| {
                crate::endpoint_transport::is_canonical_git_commit_id(&branch.head_sha)
            }) =>
        {
            Ok(branches)
        }
        Some(Outcome::RemoteBranches(_)) => Err(app_error(
            StatusCode::BAD_GATEWAY,
            "Endpoint returned a remote branch with an invalid Git object ID".to_owned(),
        )),
        Some(Outcome::Failure(failure)) => Err(ApplicationError::from_protocol_failure(
            failure,
            athena_core_control::FailureCertainty::Known,
        )
        .with_http_status(StatusCode::SERVICE_UNAVAILABLE)),
        _ => Err(app_error(
            StatusCode::BAD_GATEWAY,
            "Endpoint returned the wrong result for a branch listing".to_owned(),
        )),
    }
}

pub(crate) async fn connected_repository_endpoint_for_user_application(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    workspace_id: Uuid,
    user_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    let visible_endpoints: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT endpoint.id \
         FROM compute_endpoint_repository_mounts mount \
         JOIN compute_endpoints endpoint ON endpoint.id = mount.compute_endpoint_id \
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id \
         WHERE mount.workspace_id = $1 AND pool.lab_id = $2 \
           AND endpoint.kind = 'daemon' AND endpoint.revoked_at IS NULL \
           AND (pool.scope = 'lab' OR \
                (pool.scope = 'personal' AND pool.owner_user_id = $3)) \
         ORDER BY CASE WHEN pool.scope = 'personal' THEN 0 ELSE 1 END, endpoint.id",
        workspace_id,
        lab_id,
        user_id
    )
    .fetch_all(store.pool())
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?;
    let connected = runtime
        .endpoints
        .snapshot()
        .map_err(|_| ApplicationError::known_internal("endpoint registry poisoned"))?
        .connected_compute_endpoints_for_workspace(workspace_id);
    visible_endpoints
        .into_iter()
        .find(|endpoint_id| connected.contains(endpoint_id))
        .ok_or_else(|| {
            ApplicationError::known_conflict(
                "no_visible_daemon",
                "No visible daemon is connected to this repository",
            )
        })
}

fn endpoint_round_trip_failure_application_error(
    failure: crate::endpoint_transport::EndpointCommandRoundTripFailure,
) -> ApplicationError {
    use athena_core_control::FailureCertainty::{Known, Unknown};
    let (message, certainty) = match failure {
        crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(_) => {
            ("Failed to persist endpoint command", Known)
        }
        crate::endpoint_transport::EndpointCommandRoundTripFailure::Indeterminate(_) => {
            ("Endpoint command outcome is indeterminate", Unknown)
        }
        crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut => {
            ("Timeout waiting for endpoint response", Unknown)
        }
    };
    ApplicationError::known_unavailable("daemon_unavailable", message).with_certainty(certainty)
}

pub(crate) async fn resolve_origin_branch_head_on_generation(
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    workspace_id: Uuid,
    compute_endpoint_id: Uuid,
    connection_generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
    branch_name: &str,
) -> Result<String, ApplicationError> {
    let response = endpoint_read_round_trip_on_generation(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        Uuid::new_v4(),
        athena_proto::runtime::endpoint::v1::endpoint_command::Payload::ListRemoteBranches(
            athena_proto::runtime::endpoint::v1::ListRemoteBranchesCommand {
                workspace_id: workspace_id.to_string(),
                remote_name: "origin".to_owned(),
            },
        ),
        std::time::Duration::from_secs(10),
    )
    .await?;
    remote_branches_result(response)?
        .branches
        .into_iter()
        .find(|branch| branch.branch_name == branch_name)
        .map(|branch| branch.head_sha)
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                format!("Branch '{branch_name}' was not found on origin"),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_round_trip_allows_for_delivery_before_remote_work() {
        assert_eq!(
            endpoint_round_trip_timeout(std::time::Duration::from_secs(10)),
            std::time::Duration::from_secs(40)
        );
    }
}
