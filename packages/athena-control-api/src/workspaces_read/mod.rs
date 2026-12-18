//! Workspace read family: list, get, and status over synced repository
//! topology, with daemon liveness projected from the in-process registry.

use crate::live_fanout::LiveNotification;
use athena_core_control::workspace_status_label;
use athena_core_control_service::store::{
    repo_surfaces::{list_workspace_repo_topology, WorkspaceRepoTopology},
    PgCoreControlStore,
};
use athena_proto::notification::v1 as notification_pb;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json, Router,
};
use schemars::JsonSchema;
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

use crate::auth::{authenticate_api_caller, authorize_api_lab_action, AuthConfig};
use crate::ApplicationError;

pub const MODULE_OWNER: &str = "workspace reads over repository topology";

#[derive(Clone)]
struct WorkspacesReadState {
    store: PgCoreControlStore,
    runtime_state: RuntimePlaneState,
    auth: AuthConfig,
}

pub fn public_api_routes(
    store: PgCoreControlStore,
    runtime_state: RuntimePlaneState,
    auth: AuthConfig,
) -> aide::axum::ApiRouter {
    let state = WorkspacesReadState {
        store,
        runtime_state,
        auth,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/workspaces",
            aide::axum::routing::get_with(list_workspaces, |op| {
                op.id("list_workspaces")
                    .tag("Workspaces")
                    .summary("List workspaces in a lab")
                    .description("List synced repository workspaces and connected endpoint status for a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/workspaces/:workspace_id",
            aide::axum::routing::get_with(get_workspace, |op| {
                op.id("get_workspace")
                    .tag("Workspaces")
                    .summary("Get a workspace by ID")
                    .description("Retrieve metadata and connected daemon status for one workspace.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/workspaces/:workspace_id/status",
            aide::axum::routing::get_with(get_workspace_status, |op| {
                op.id("get_workspace_status")
                    .tag("Workspaces")
                    .summary("Get live workspace status")
                    .description("Retrieve live daemon connection status and readiness for a workspace.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(state)
}

pub fn routes(
    store: PgCoreControlStore,
    runtime_state: RuntimePlaneState,
    auth: AuthConfig,
) -> Router {
    public_api_routes(store, runtime_state, auth).into()
}

fn detail(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    crate::ApplicationError::known_from_status(status, message)
}

async fn admit_lab_member(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<(), ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewWorkspaces,
    )
    .await
    .map_err(|error| match error {
        athena_core_control_service::store::StoreError::Forbidden(message) => {
            detail(StatusCode::FORBIDDEN, message)
        }
        other => detail(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
    })?;
    Ok(())
}

/// Load visible repository topology for one lab/user with registry liveness
/// blended in. Branch selection and authoring state remain attachment-scoped.
async fn repo_topologies(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<Vec<WorkspaceRepoTopology>, ApplicationError> {
    let connected = {
        let endpoints = runtime
            .endpoints
            .snapshot()
            .map_err(|_| detail(StatusCode::INTERNAL_SERVER_ERROR, "registry poisoned"))?;
        let mut connected = HashMap::new();
        for compute_endpoint_id in endpoints.connected_compute_endpoints_for_lab(lab_id) {
            let generation = endpoints
                .connection_generation(compute_endpoint_id)
                .expect("connected endpoint has a connection generation");
            let generation = i64::try_from(generation.get())
                .expect("registered connection generation was validated as i64");
            for workspace_id in endpoints.workspace_ids(compute_endpoint_id) {
                connected.insert((workspace_id, compute_endpoint_id), generation);
            }
        }
        connected
    };
    list_workspace_repo_topology(store.pool(), lab_id, user_id, &connected)
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

/// Preserve the workspace REST envelope while deriving it only from repository
/// mounts. There is deliberately no selected/preferred authoring surface.
#[derive(Debug, serde::Serialize, JsonSchema)]
pub(crate) struct WorkspaceSummary {
    pub id: Uuid,
    pub name: String,
    pub repo_url: Option<String>,
    pub repo_id: Option<String>,
    pub last_seen_at: Option<String>,
    pub last_commit_sha: Option<String>,
    pub is_dirty: bool,
    pub current_branch: Option<String>,
    pub status: &'static str,
    pub connected_daemon_count: usize,
    pub connected_daemons: Vec<WorkspaceDaemonSummary>,
    pub readiness: WorkspaceReadiness,
    pub created_at: String,
}

#[derive(Debug, serde::Serialize, JsonSchema)]
pub(crate) struct WorkspaceDaemonSummary {
    pub compute_endpoint_id: Uuid,
    pub compute_pool_id: Uuid,
    pub connection_generation: i64,
    pub name: String,
    pub machine_id: String,
    pub local_path: String,
    pub current_branch: Option<String>,
    pub last_commit_sha: Option<String>,
    pub is_dirty: bool,
    pub is_selected_surface: bool,
    pub is_preferred_host: bool,
    pub is_active_host: bool,
}

#[derive(Debug, serde::Serialize, JsonSchema)]
pub(crate) struct WorkspaceReadiness {
    pub has_active_host: bool,
    pub status_label: String,
}

fn workspace_summary(entry: &WorkspaceRepoTopology) -> WorkspaceSummary {
    let repo_id = entry
        .repo_url
        .as_deref()
        .map(athena_core_control::normalize_repo_identity)
        .filter(|value| !value.is_empty());
    let mut connected = entry
        .mounts
        .iter()
        .filter(|mount| mount.connection_generation.is_some())
        .collect::<Vec<_>>();
    connected.sort_by_key(|mount| {
        (
            mount.compute_endpoint_name.to_lowercase(),
            mount.compute_endpoint_id.to_string(),
        )
    });
    let connected_daemons: Vec<WorkspaceDaemonSummary> = connected
        .iter()
        .map(|mount| WorkspaceDaemonSummary {
            compute_endpoint_id: mount.compute_endpoint_id,
            compute_pool_id: mount.compute_pool_id,
            connection_generation: mount
                .connection_generation
                .expect("connected mount has a connection generation"),
            name: mount.compute_endpoint_name.clone(),
            machine_id: mount.machine_id.clone(),
            local_path: mount.local_path.clone(),
            current_branch: mount.observed_branch.clone(),
            last_commit_sha: mount.observed_head_sha.clone(),
            is_dirty: mount.observed_is_dirty,
            is_selected_surface: false,
            is_preferred_host: false,
            is_active_host: false,
        })
        .collect();
    let has_connected_mount = !connected.is_empty();
    let status = if has_connected_mount {
        "connected"
    } else if entry
        .mounts
        .iter()
        .any(|mount| mount.compute_endpoint_status == "reconnecting")
    {
        "reconnecting"
    } else {
        "disconnected"
    };
    let status_label = workspace_status_label(status);
    WorkspaceSummary {
        id: entry.workspace_id,
        name: entry.workspace_name.clone(),
        repo_url: entry.repo_url.clone(),
        repo_id,
        last_seen_at: entry.workspace_last_seen_at.map(|value| value.to_rfc3339()),
        last_commit_sha: None,
        is_dirty: false,
        current_branch: None,
        status,
        connected_daemon_count: connected_daemons.len(),
        connected_daemons,
        readiness: WorkspaceReadiness {
            has_active_host: has_connected_mount,
            status_label,
        },
        created_at: entry.workspace_created_at.to_rfc3339(),
    }
}

pub(crate) fn workspace_payload(entry: &WorkspaceRepoTopology) -> Value {
    serde_json::json!(workspace_summary(entry))
}

/// Project repository topology into the canonical browser notification shared
/// by the caller-private notification watch.
pub(crate) fn workspace_status_notification(
    lab_id: Uuid,
    entry: &WorkspaceRepoTopology,
) -> Result<LiveNotification, String> {
    let snapshot = workspace_summary(entry);
    let status = match snapshot.status {
        "connected" => notification_pb::WorkspaceConnectionStatus::Connected,
        "reconnecting" => notification_pb::WorkspaceConnectionStatus::Reconnecting,
        "disconnected" => notification_pb::WorkspaceConnectionStatus::Disconnected,
        _ => return Err("invalid workspace connection status".into()),
    };
    let last_seen_at = snapshot
        .last_seen_at
        .map(|value| {
            chrono::DateTime::parse_from_rfc3339(&value)
                .map(|value| crate::run_api::proto_timestamp(value.with_timezone(&chrono::Utc)))
                .map_err(|e| e.to_string())
        })
        .transpose()?;
    Ok(LiveNotification::WorkspaceStatus(
        notification_pb::WorkspaceStatus {
            lab_id: lab_id.to_string(),
            workspace_id: entry.workspace_id.to_string(),
            status: status as i32,
            last_seen_at,
            is_dirty: snapshot.is_dirty,
            last_commit_sha: snapshot.last_commit_sha,
            branch_name: snapshot.current_branch,
            connected_daemons: snapshot
                .connected_daemons
                .into_iter()
                .map(|host| {
                    Ok(notification_pb::WorkspaceHost {
                        compute_endpoint_id: host.compute_endpoint_id.to_string(),
                        compute_pool_id: host.compute_pool_id.to_string(),
                        connection_generation: host
                            .connection_generation
                            .try_into()
                            .map_err(|_| "negative connection generation")?,
                        name: host.name,
                        machine_id: host.machine_id,
                        local_path: host.local_path,
                        current_branch: host.current_branch,
                        last_commit_sha: host.last_commit_sha,
                        is_dirty: host.is_dirty,
                        is_selected_surface: host.is_selected_surface,
                        is_preferred_host: host.is_preferred_host,
                        is_active_host: host.is_active_host,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?,
            readiness: Some(notification_pb::WorkspaceReadiness {
                has_active_host: snapshot.readiness.has_active_host,
                status_label: snapshot.readiness.status_label,
            }),
        },
    ))
}

#[derive(serde::Deserialize, JsonSchema)]
struct ListQuery {
    lab_id: Uuid,
}

#[derive(Debug, serde::Serialize, JsonSchema)]
struct WorkspaceListResponse {
    total: usize,
    workspaces: Vec<WorkspaceSummary>,
}

async fn list_workspaces(
    State(state): State<WorkspacesReadState>,
    crate::ApiQuery(query): crate::ApiQuery<ListQuery>,
    headers: HeaderMap,
) -> Result<Json<WorkspaceListResponse>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let user_id = authorize_api_lab_action(
        &state.store,
        &principal,
        query.lab_id,
        athena_core_control::LabAction::ViewWorkspaces,
    )
    .await?;
    list_workspaces_for_user(&state.store, &state.runtime_state, query.lab_id, user_id)
        .await
        .map(|workspaces| {
            Json(WorkspaceListResponse {
                total: workspaces.len(),
                workspaces,
            })
        })
}

pub(crate) async fn list_workspaces_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<Vec<WorkspaceSummary>, ApplicationError> {
    admit_lab_member(store, lab_id, user_id).await?;
    let mut topologies = repo_topologies(store, runtime, lab_id, user_id).await?;
    topologies.sort_by(
        |a, b| match (&b.workspace_last_seen_at, &a.workspace_last_seen_at) {
            (Some(b_seen), Some(a_seen)) => b_seen.cmp(a_seen),
            (Some(_), None) => std::cmp::Ordering::Greater,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (None, None) => std::cmp::Ordering::Equal,
        },
    );
    Ok(topologies.iter().map(workspace_summary).collect())
}

/// Resolve one synced repository's topology after the member check.
async fn workspace_topology_for(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    workspace_id: Uuid,
    user_id: Uuid,
) -> Result<(Uuid, WorkspaceRepoTopology), ApplicationError> {
    let lab_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT lab_id FROM workspaces WHERE id = $1", workspace_id)
            .fetch_optional(store.pool())
            .await
            .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(lab_id) = lab_id else {
        return Err(detail(StatusCode::NOT_FOUND, "Workspace not found"));
    };
    admit_lab_member(store, lab_id, user_id).await?;
    let topologies = repo_topologies(store, runtime, lab_id, user_id).await?;
    topologies
        .into_iter()
        .find(|entry| entry.workspace_id == workspace_id)
        .map(|entry| (lab_id, entry))
        .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Workspace not found"))
}

pub(crate) async fn workspace_status_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    workspace_id: Uuid,
    user_id: Uuid,
) -> Result<LiveNotification, ApplicationError> {
    let (lab_id, entry) = workspace_topology_for(store, runtime, workspace_id, user_id).await?;
    workspace_status_notification(lab_id, &entry)
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error))
}

async fn get_workspace(
    State(state): State<WorkspacesReadState>,
    crate::ApiPath(workspace_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
) -> Result<Json<WorkspaceSummary>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let lab_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT lab_id FROM workspaces WHERE id = $1", workspace_id)
            .fetch_optional(state.store.pool())
            .await
            .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(lab_id) = lab_id else {
        return Err(detail(StatusCode::NOT_FOUND, "Workspace not found"));
    };
    let user_id = authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewWorkspaces,
    )
    .await?;
    let (_lab_id, entry) =
        workspace_topology_for(&state.store, &state.runtime_state, workspace_id, user_id).await?;
    Ok(Json(workspace_summary(&entry)))
}

#[derive(Debug, serde::Serialize, JsonSchema)]
struct WorkspaceStatusResponse {
    sha: Option<String>,
    dirty: bool,
    current_branch: Option<String>,
    status: &'static str,
    last_seen_at: Option<String>,
}

async fn get_workspace_status(
    State(state): State<WorkspacesReadState>,
    crate::ApiPath(workspace_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
) -> Result<Json<WorkspaceStatusResponse>, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let lab_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT lab_id FROM workspaces WHERE id = $1", workspace_id)
            .fetch_optional(state.store.pool())
            .await
            .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(lab_id) = lab_id else {
        return Err(detail(StatusCode::NOT_FOUND, "Workspace not found"));
    };
    let user_id = authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewWorkspaces,
    )
    .await?;
    let (_lab_id, entry) =
        workspace_topology_for(&state.store, &state.runtime_state, workspace_id, user_id).await?;
    let summary = workspace_summary(&entry);
    Ok(Json(WorkspaceStatusResponse {
        sha: summary.last_commit_sha,
        dirty: summary.is_dirty,
        current_branch: summary.current_branch,
        status: summary.status,
        last_seen_at: summary.last_seen_at,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control_service::store::repo_surfaces::WorkspaceMountTopology;
    use chrono::Utc;

    #[test]
    fn connected_daemons_include_exact_pool_and_connection_generation() {
        let workspace_id = Uuid::new_v4();
        let pool_id = Uuid::new_v4();
        let endpoint_id = Uuid::new_v4();
        let disconnected_endpoint_id = Uuid::new_v4();
        let entry = WorkspaceRepoTopology {
            workspace_id,
            workspace_name: "repository".to_string(),
            repo_url: Some("https://github.com/acme/repository.git".to_string()),
            workspace_last_seen_at: None,
            workspace_created_at: Utc::now(),
            mounts: vec![
                WorkspaceMountTopology {
                    compute_endpoint_id: endpoint_id,
                    compute_pool_id: pool_id,
                    workspace_id,
                    authoring_context_id: None,
                    compute_endpoint_name: "connected".to_string(),
                    machine_id: "machine-1".to_string(),
                    local_path: "/tmp/repository".to_string(),
                    observed_branch: Some("main".to_string()),
                    observed_head_sha: None,
                    observed_is_dirty: false,
                    compute_endpoint_status: "connected".to_string(),
                    connection_generation: Some(7),
                },
                WorkspaceMountTopology {
                    compute_endpoint_id: disconnected_endpoint_id,
                    compute_pool_id: pool_id,
                    workspace_id,
                    authoring_context_id: None,
                    compute_endpoint_name: "disconnected".to_string(),
                    machine_id: "machine-2".to_string(),
                    local_path: "/tmp/repository-2".to_string(),
                    observed_branch: Some("main".to_string()),
                    observed_head_sha: None,
                    observed_is_dirty: false,
                    compute_endpoint_status: "disconnected".to_string(),
                    connection_generation: None,
                },
            ],
        };

        let payload = workspace_payload(&entry);

        assert_eq!(payload["connected_daemon_count"], 1);
        assert_eq!(
            payload["connected_daemons"][0]["compute_endpoint_id"],
            endpoint_id.to_string()
        );
        assert_eq!(
            payload["connected_daemons"][0]["compute_pool_id"],
            pool_id.to_string()
        );
        assert_eq!(payload["connected_daemons"][0]["connection_generation"], 7);
    }

    #[test]
    fn workspace_status_notification_is_canonical_and_keeps_repo_state_scoped() {
        let lab_id = Uuid::new_v4();
        let workspace_id = Uuid::new_v4();
        let pool_id = Uuid::new_v4();
        let endpoint_id = Uuid::new_v4();
        let entry = WorkspaceRepoTopology {
            workspace_id,
            workspace_name: "repository".to_string(),
            repo_url: Some("https://github.com/acme/repository.git".to_string()),
            workspace_last_seen_at: None,
            workspace_created_at: Utc::now(),
            mounts: vec![WorkspaceMountTopology {
                compute_endpoint_id: endpoint_id,
                compute_pool_id: pool_id,
                workspace_id,
                authoring_context_id: Some(Uuid::new_v4()),
                compute_endpoint_name: "connected".to_string(),
                machine_id: "machine-1".to_string(),
                local_path: "/tmp/repository".to_string(),
                observed_branch: Some("attachment/private-branch".to_string()),
                observed_head_sha: Some("abc123".to_string()),
                observed_is_dirty: true,
                compute_endpoint_status: "connected".to_string(),
                connection_generation: Some(7),
            }],
        };

        let notification =
            workspace_status_notification(lab_id, &entry).expect("canonical notification");
        let payload =
            crate::live_fanout::notification_value(&notification)["workspaceStatus"].clone();
        assert_eq!(payload["labId"], lab_id.to_string());
        assert_eq!(payload["workspaceId"], workspace_id.to_string());
        assert_eq!(payload["branchName"], Value::Null);
        assert_eq!(payload["lastCommitSha"], Value::Null);
        assert_eq!(payload["isDirty"], false);
        assert_eq!(
            payload["connectedDaemons"][0]["currentBranch"],
            "attachment/private-branch"
        );
        assert_eq!(payload["connectedDaemons"][0]["lastCommitSha"], "abc123");
        assert_eq!(payload["connectedDaemons"][0]["isDirty"], true);
        assert!(payload.get("id").is_none());
        assert!(payload.get("current_branch").is_none());
    }
}
