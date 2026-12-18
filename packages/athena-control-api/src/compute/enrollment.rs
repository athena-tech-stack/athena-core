//! Unified interactive and headless compute-endpoint enrollment.

use std::collections::HashSet;

use athena_core_control::{discovery_model::ExecutionBackend, FailureCertainty};
use athena_core_control_service::store::authoring_context::{
    ApplyComputeEndpointTopology, ComputeEndpointRepositoryMountInput,
};
use athena_core_control_service::store::compute_endpoints::{
    enroll_and_connect_compute_endpoint, ComputeEndpointBackendRegistration,
    ComputeEnrollmentAuthority, EnrollAndConnectComputeEndpoint, EnrollComputeEndpoint,
};
use athena_core_control_service::store::compute_identities::hash_compute_identity_token;
use athena_core_control_service::store::compute_pools::{
    create_compute_pool, resolve_compute_pool_by_ref, ComputePoolRow, CreateComputePool,
};
use athena_core_control_service::store::{
    ComputeEndpointGenerationDisconnect, PgCoreControlStore, StoreError,
};
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::{
    authenticate_compute_endpoint_principal, authenticate_human_user, bearer_token, AuthConfig,
};
use crate::auth_routes::{issue_compute_endpoint_runtime_tokens, ComputeEndpointIdentity};
use crate::edition::EditionExtension;

const ENDPOINT_RUNTIME_LEASE_SECONDS: i64 = 60;

#[derive(Clone)]
struct EnrollmentState {
    store: PgCoreControlStore,
    runtime: athena_runtime_plane_service::state::RuntimePlaneState,
    edition: EditionExtension,
    auth: AuthConfig,
    frontend_url: String,
}

pub fn enrollment_routes(
    store: PgCoreControlStore,
    runtime: athena_runtime_plane_service::state::RuntimePlaneState,
    edition: EditionExtension,
    auth: AuthConfig,
    frontend_url: String,
) -> Router {
    let state = EnrollmentState {
        store,
        runtime,
        edition,
        auth,
        frontend_url: frontend_url.trim_end_matches('/').to_owned(),
    };
    Router::new()
        .route("/api/compute/enroll", post(enroll_endpoint))
        .route(
            "/api/compute/endpoints/:compute_endpoint_id/disconnect",
            post(disconnect_endpoint),
        )
        .with_state(state)
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct EndpointBackendBody {
    pub(crate) backend: String,
    pub(crate) limit: Option<i32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EndpointRepositoryBody {
    pub(crate) git_remote: String,
    #[serde(default)]
    pub(crate) canonical_remote_name: Option<String>,
    #[serde(default)]
    pub(crate) name: Option<String>,
    #[serde(default)]
    pub(crate) local_path: Option<String>,
    #[serde(default)]
    pub(crate) last_commit_sha: Option<String>,
    #[serde(default)]
    pub(crate) current_branch: Option<String>,
    #[serde(default)]
    pub(crate) is_dirty: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EnrollEndpointBody {
    #[serde(default)]
    pub(crate) kubernetes_config:
        Option<athena_core_control::kubernetes::KubernetesInstallationConfig>,
    pub(crate) kind: String,
    pub(crate) endpoint_instance_id: Uuid,
    #[serde(default)]
    pub(crate) expected_connection_generation: Option<i64>,
    pub(crate) launch_id: Uuid,
    pub(crate) name: String,
    pub(crate) machine_id: String,
    pub(crate) limit: Option<i32>,
    pub(crate) backends: Vec<EndpointBackendBody>,
    #[serde(default)]
    pub(crate) repositories: Vec<EndpointRepositoryBody>,
    #[serde(default)]
    pub(crate) lab_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) pool_ref:
        Option<athena_proto::json::ProtoJson<athena_proto::execution::v1::ComputePoolRef>>,
}

pub(crate) struct NormalizedEnrollment {
    pub(crate) kubernetes_config:
        Option<athena_core_control::kubernetes::KubernetesInstallationConfig>,
    pub(crate) kind: String,
    pub(crate) endpoint_instance_id: Uuid,
    pub(crate) expected_connection_generation: Option<i64>,
    pub(crate) launch_id: Uuid,
    pub(crate) name: String,
    pub(crate) machine_id: String,
    pub(crate) limit: Option<i32>,
    pub(crate) backends: Vec<ComputeEndpointBackendRegistration>,
    pub(crate) repositories: Vec<ComputeEndpointRepositoryMountInput>,
    pub(crate) lab_id: Option<Uuid>,
    pub(crate) pool_ref: Option<athena_core_control::launch_policy::ComputePoolRef>,
}

struct EnrollmentTarget {
    pub(crate) team_id: Uuid,
    pub(crate) compute_pool_id: Uuid,
    authority: ComputeEnrollmentAuthority,
}

async fn resolve_interactive_compute_pool(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    pool_ref: &athena_core_control::launch_policy::ComputePoolRef,
    user_id: Uuid,
) -> Result<ComputePoolRow, StoreError> {
    match resolve_compute_pool_by_ref(
        store.pool(),
        lab_id,
        pool_ref.scope.as_str(),
        &pool_ref.name,
        user_id,
    )
    .await
    {
        Ok(pool) => Ok(pool),
        Err(StoreError::Validation(_))
            if pool_ref.scope == athena_core_control::launch_policy::ComputePoolScope::Personal
                && pool_ref.name == "default" =>
        {
            match create_compute_pool(
                store.pool(),
                store.authorization(),
                CreateComputePool {
                    lab_id,
                    scope: "personal".to_owned(),
                    name: "default".to_owned(),
                    metadata: json!({}),
                    user_id,
                },
            )
            .await
            {
                Ok(pool) => Ok(pool),
                Err(StoreError::Conflict(_)) => {
                    resolve_compute_pool_by_ref(
                        store.pool(),
                        lab_id,
                        "personal",
                        "default",
                        user_id,
                    )
                    .await
                }
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(error),
    }
}

fn response(status: StatusCode, detail: impl Into<String>) -> Response {
    response_with_certainty(status, detail, FailureCertainty::Known)
}

fn response_with_certainty(
    status: StatusCode,
    detail: impl Into<String>,
    certainty: FailureCertainty,
) -> Response {
    crate::ApplicationError::known_from_status(status, detail)
        .with_certainty(certainty)
        .into_response()
}

fn store_response(error: StoreError) -> Response {
    store_response_with_certainty(error, FailureCertainty::Known)
}

fn outcome_unknown_store_response(error: StoreError) -> Response {
    store_response_with_certainty(error, FailureCertainty::Unknown)
}

fn dispatched_store_response(error: StoreError) -> Response {
    let certainty = if matches!(error, StoreError::Internal(_) | StoreError::Database(_)) {
        FailureCertainty::Unknown
    } else {
        FailureCertainty::Known
    };
    store_response_with_certainty(error, certainty)
}

fn store_response_with_certainty(error: StoreError, certainty: FailureCertainty) -> Response {
    if matches!(&error, StoreError::Database(_)) {
        crate::endpoint_transport::error_projection::log_store_failure(
            "endpoint_enrollment",
            &error,
        );
        return crate::endpoint_transport::error_projection::application_error(
            crate::ApplicationError::known_from_store_error(error).with_certainty(certainty),
        )
        .into_response();
    }
    let status = match &error {
        StoreError::NotFound { .. } => StatusCode::NOT_FOUND,
        StoreError::Validation(_) => StatusCode::BAD_REQUEST,
        StoreError::Conflict(_) => StatusCode::CONFLICT,
        StoreError::Forbidden(_) => StatusCode::FORBIDDEN,
        StoreError::LimitExceeded { .. } => StatusCode::FORBIDDEN,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    if let StoreError::LimitExceeded {
        resource,
        scope,
        limit,
    } = &error
    {
        #[derive(Serialize)]
        struct LimitDetails<'a> {
            resource: &'a str,
            scope: &'a str,
            limit: i64,
        }

        return crate::ApplicationError::known_resource_exhausted(
            "limit_exceeded",
            error.to_string(),
        )
        .with_certainty(certainty)
        .into_response_with(LimitDetails {
            resource,
            scope,
            limit: *limit,
        });
    }
    response_with_certainty(status, error.to_string(), certainty)
}

// Resolve placement only to load edition limits. Admission validates the original
// evidence again under transaction locks; these routing reads grant no authority.
async fn resolve_enrollment_target(
    store: &PgCoreControlStore,
    auth: &AuthConfig,
    headers: &HeaderMap,
    enrollment: &NormalizedEnrollment,
) -> Result<EnrollmentTarget, Response> {
    let token = bearer_token(headers).map_err(IntoResponse::into_response)?;
    if token.starts_with("athena_ct_") {
        if enrollment.lab_id.is_some() || enrollment.pool_ref.is_some() {
            return Err(response(
                StatusCode::BAD_REQUEST,
                "compute-token enrollment derives its lab and pool from the identity",
            ));
        }
        let token_hash = hash_compute_identity_token(token);
        let target = sqlx::query!(
            "SELECT p.id AS compute_pool_id, l.team_id \
             FROM compute_identity_tokens t \
             JOIN compute_identities i ON i.id = t.compute_identity_id \
             JOIN compute_pools p ON p.id = i.compute_pool_id \
             JOIN labs l ON l.id = p.lab_id WHERE t.token_hash = $1",
            &token_hash
        )
        .fetch_optional(store.pool())
        .await
        .map_err(|error| store_response(StoreError::from(error)))?
        .ok_or_else(|| {
            response(
                StatusCode::FORBIDDEN,
                "Invalid compute identity enrollment token",
            )
        })?;
        return Ok(EnrollmentTarget {
            team_id: target.team_id,
            compute_pool_id: target.compute_pool_id,
            authority: ComputeEnrollmentAuthority::IdentityCredential { token_hash },
        });
    }
    let user = authenticate_human_user(store.pool(), auth, headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let lab_id = enrollment.lab_id.ok_or_else(|| {
        response(
            StatusCode::BAD_REQUEST,
            "interactive enrollment requires lab_id",
        )
    })?;
    let pool_ref = enrollment.pool_ref.as_ref().ok_or_else(|| {
        response(
            StatusCode::BAD_REQUEST,
            "interactive enrollment requires pool_ref",
        )
    })?;
    let pool = resolve_interactive_compute_pool(store, lab_id, pool_ref, user.user_id)
        .await
        .map_err(store_response)?;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
        .fetch_optional(store.pool())
        .await
        .map_err(|error| store_response(StoreError::from(error)))?
        .ok_or_else(|| response(StatusCode::NOT_FOUND, "Lab not found"))?;
    Ok(EnrollmentTarget {
        team_id,
        compute_pool_id: pool.id,
        authority: ComputeEnrollmentAuthority::Human {
            user_id: user.user_id,
        },
    })
}

fn clean_required(value: String, field: &str, max: usize) -> Result<String, Response> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > max {
        return Err(response(
            StatusCode::BAD_REQUEST,
            format!("{field} must contain 1 to {max} characters"),
        ));
    }
    Ok(value.to_owned())
}

fn clean_optional(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn repository_name(remote: &str) -> String {
    remote
        .trim_end_matches('/')
        .rsplit(['/', ':'])
        .next()
        .unwrap_or("workspace")
        .trim_end_matches(".git")
        .to_owned()
}

pub(crate) fn normalize_enrollment(
    body: EnrollEndpointBody,
) -> Result<NormalizedEnrollment, Response> {
    let kind = body.kind.trim().to_lowercase();
    if !matches!(kind.as_str(), "daemon" | "runner") {
        return Err(response(
            StatusCode::BAD_REQUEST,
            "kind must be daemon or runner",
        ));
    }
    if body.limit.is_some_and(|limit| limit < 0) {
        return Err(response(
            StatusCode::BAD_REQUEST,
            "limit must be non-negative or null",
        ));
    }
    if body
        .expected_connection_generation
        .is_some_and(|generation| generation < 1)
    {
        return Err(response(
            StatusCode::BAD_REQUEST,
            "expected_connection_generation must be positive",
        ));
    }

    let backends = normalize_backend_declarations(&kind, body.limit, body.backends)?;

    if kind == "runner" && !body.repositories.is_empty() {
        return Err(response(
            StatusCode::BAD_REQUEST,
            "runner endpoints do not materialize repositories",
        ));
    }
    if kind == "daemon" && body.repositories.is_empty() {
        return Err(response(
            StatusCode::BAD_REQUEST,
            "daemon endpoints require at least one pre-cloned repository",
        ));
    }

    let mut repo_ids = HashSet::new();
    let mut repositories = Vec::with_capacity(body.repositories.len());
    for repository in body.repositories {
        let repo_id = athena_core_control::normalize_repo_identity(repository.git_remote.trim());
        if repo_id.is_empty() || repo_id.chars().count() > 512 {
            return Err(response(
                StatusCode::BAD_REQUEST,
                "repository git_remote must be a valid repository identity",
            ));
        }
        if !repo_ids.insert(repo_id.clone()) {
            return Err(response(
                StatusCode::BAD_REQUEST,
                format!("repository '{repo_id}' is declared more than once"),
            ));
        }
        let requested_name = clean_optional(repository.name);
        let workspace_name = requested_name
            .clone()
            .unwrap_or_else(|| repository_name(&repo_id));
        repositories.push(ComputeEndpointRepositoryMountInput {
            repo_id,
            workspace_name,
            requested_name,
            local_path: clean_optional(repository.local_path),
            canonical_remote_name: clean_optional(repository.canonical_remote_name),
            current_branch: clean_optional(repository.current_branch),
            last_commit_sha: clean_optional(repository.last_commit_sha),
            is_dirty: repository.is_dirty,
        });
    }

    let pool_ref = body
        .pool_ref
        .map(|athena_proto::json::ProtoJson(pool_ref)| {
            use athena_core_control::launch_policy::{ComputePoolRef, ComputePoolScope};
            use athena_proto::execution::v1::ComputePoolScope as WireScope;
            let scope = match WireScope::try_from(pool_ref.scope) {
                Ok(WireScope::Personal) => ComputePoolScope::Personal,
                Ok(WireScope::Lab) => ComputePoolScope::Lab,
                _ => {
                    return Err(response(
                        StatusCode::BAD_REQUEST,
                        "pool_ref.scope must be personal or lab",
                    ))
                }
            };
            Ok(ComputePoolRef {
                scope,
                name: clean_required(pool_ref.name, "pool_ref.name", 255)?,
            })
        })
        .transpose()?;
    Ok(NormalizedEnrollment {
        kubernetes_config: body.kubernetes_config,
        kind,
        endpoint_instance_id: body.endpoint_instance_id,
        expected_connection_generation: body.expected_connection_generation,
        launch_id: body.launch_id,
        name: clean_required(body.name, "name", 255)?,
        machine_id: clean_required(body.machine_id, "machine_id", 255)?,
        limit: body.limit,
        backends,
        repositories,
        lab_id: body.lab_id,
        pool_ref,
    })
}

fn normalize_backend_declarations(
    kind: &str,
    endpoint_limit: Option<i32>,
    declared: Vec<EndpointBackendBody>,
) -> Result<Vec<ComputeEndpointBackendRegistration>, Response> {
    let mut backend_names = HashSet::new();
    let mut backends = Vec::with_capacity(declared.len());
    for backend in declared {
        let name = backend.backend.trim().to_lowercase();
        let Some(backend_kind) = ExecutionBackend::parse(&name) else {
            return Err(response(
                StatusCode::BAD_REQUEST,
                format!("unsupported compute backend '{name}'"),
            ));
        };
        if backend.limit.is_some_and(|limit| limit < 1) {
            return Err(response(
                StatusCode::BAD_REQUEST,
                format!("backend '{name}' limit must be positive or null"),
            ));
        }
        if !backend_names.insert(backend_kind) {
            return Err(response(
                StatusCode::BAD_REQUEST,
                format!("backend '{name}' is declared more than once"),
            ));
        }
        backends.push(ComputeEndpointBackendRegistration {
            backend: backend_kind,
            lane_limit: backend.limit,
        });
    }
    let valid_backend_set = match kind {
        "daemon" if endpoint_limit == Some(0) => backends.is_empty(),
        "daemon" => backends.len() == 1 && backends[0].backend == ExecutionBackend::Process,
        "runner" => {
            endpoint_limit != Some(0) && backends.len() == 1 && backends[0].backend.is_container()
        }
        _ => false,
    };
    if !valid_backend_set {
        return Err(response(
            StatusCode::BAD_REQUEST,
            match (kind, endpoint_limit) {
                ("daemon", Some(0)) => {
                    "authoring-only daemon endpoints cannot advertise compute backends"
                }
                ("daemon", _) => "daemon endpoints require exactly the process backend",
                _ => {
                    "runner endpoints require positive or unbounded capacity and exactly one docker or kubernetes backend"
                }
            },
        ));
    }
    Ok(backends)
}

fn runtime_auth_payload(
    endpoint_id: Uuid,
    access_token: String,
    refresh_token: String,
    expires_at: chrono::DateTime<Utc>,
) -> Value {
    json!({
        "access_token": access_token,
        "refresh_token": refresh_token,
        "token_type": "bearer",
        "actor_type": "compute_endpoint",
        "actor_id": endpoint_id,
        "expires_at": expires_at.to_rfc3339(),
    })
}

/// A same-replica socket can be stopped immediately after a durable takeover.
/// Other replicas are fenced by the generation check on their next mutation;
/// none of this local bookkeeping decides ownership.
async fn fence_local_endpoint_generation(
    state: &EnrollmentState,
    compute_endpoint_id: Uuid,
    previous_generation: i64,
) {
    let Some(generation) = u64::try_from(previous_generation)
        .ok()
        .and_then(|generation| ComputeEndpointConnectionGeneration::new(generation).ok())
    else {
        return;
    };
    let _lifecycle = state
        .runtime
        .lock_compute_endpoint_lifecycle(compute_endpoint_id)
        .await;
    state
        .runtime
        .local_compute_endpoint_connections
        .retire_generation(compute_endpoint_id, generation);
    state
        .runtime
        .endpoints
        .unregister_connection(compute_endpoint_id, &generation, Utc::now());
}

#[tracing::instrument(skip_all, fields(
    endpoint_instance_id = %body.endpoint_instance_id,
    connection_owner_id = %state.runtime.process_id,
))]
async fn enroll_endpoint(
    State(state): State<EnrollmentState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<EnrollEndpointBody>,
) -> Result<Response, Response> {
    let enrollment = normalize_enrollment(body)?;
    let target =
        resolve_enrollment_target(&state.store, &state.auth, &headers, &enrollment).await?;
    let limits = state
        .edition
        .limits
        .team_limits(state.store.pool(), target.team_id)
        .await
        .map_err(store_response)?;
    let live_limit = match enrollment.kind.as_str() {
        "daemon" => limits.live_daemon_endpoint_limit_per_team,
        "runner" => limits.live_runner_endpoint_limit_per_team,
        _ => unreachable!("normalization fixes the endpoint kind"),
    };

    let admitted = enroll_and_connect_compute_endpoint(
        state.store.pool(),
        state.store.authorization(),
        EnrollAndConnectComputeEndpoint {
            enrollment: EnrollComputeEndpoint {
                kubernetes_config: enrollment.kubernetes_config.clone(),
                compute_pool_id: target.compute_pool_id,
                authority: target.authority,
                kind: enrollment.kind.clone(),
                machine_id: enrollment.machine_id.clone(),
                endpoint_instance_id: enrollment.endpoint_instance_id,
                expected_connection_generation: enrollment.expected_connection_generation,
                launch_id: enrollment.launch_id,
                name: enrollment.name.clone(),
                worker_limit: enrollment.limit,
                telemetry: json!({}),
                initial_status: "disconnected".to_owned(),
                reservation_expires_at: None,
            },
            connection_owner_id: state.runtime.process_id,
            connection_lease_expires_at: Utc::now()
                + Duration::seconds(ENDPOINT_RUNTIME_LEASE_SECONDS),
            backends: enrollment.backends.clone(),
            live_endpoint_limit_per_team: live_limit,
        },
    )
    .await
    .map_err(|error| match error {
        StoreError::Conflict(ref code) if code == "supervisor_lease_active" => {
            crate::ApplicationError::known_conflict(
                "supervisor_lease_active",
                "The previous Kubernetes supervisor still holds its lease",
            )
            .into_response()
        }
        error => dispatched_store_response(error),
    })?;
    if let Some(previous_generation) = admitted.superseded_connection_generation {
        fence_local_endpoint_generation(&state, admitted.endpoint.id, previous_generation).await;
    }

    let topology = state
        .store
        .apply_compute_endpoint_topology(ApplyComputeEndpointTopology {
            lab_id: admitted.endpoint.lab_id,
            compute_endpoint_id: admitted.endpoint.id,
            enrolled_by_user_id: admitted.endpoint.enrolled_by_user_id,
            repositories: enrollment.repositories,
            workspace_limit_per_team: limits.workspace_limit_per_team,
        })
        .await;
    // Do not tear down this shared launch generation when a continuation
    // fails: a concurrent retry may already have completed successfully.
    // The normal runtime lease expires an otherwise orphaned connection.
    let topology = match topology {
        Ok(topology) => topology,
        Err(error) => return Err(outcome_unknown_store_response(error)),
    };
    let identity = ComputeEndpointIdentity {
        id: admitted.endpoint.id,
        lab_id: admitted.endpoint.lab_id,
        compute_pool_id: admitted.endpoint.compute_pool_id,
        compute_identity_id: admitted.endpoint.compute_identity_id,
        kind: admitted.endpoint.kind.clone(),
        name: admitted.endpoint.name.clone(),
    };
    let generation = admitted.endpoint.connection_generation.ok_or_else(|| {
        outcome_unknown_store_response(StoreError::Internal(
            "admitted endpoint is missing its connection generation".into(),
        ))
    })?;
    let issued = issue_compute_endpoint_runtime_tokens(
        state.store.pool(),
        &state.auth,
        &identity,
        generation,
        FailureCertainty::Unknown,
    )
    .await;
    let (access_token, refresh_token, expires_at) = match issued {
        Ok(issued) => issued,
        Err(error) => return Err(error),
    };
    let endpoint =
        super::endpoint_payload(&admitted.endpoint, &admitted.backends).map_err(|error| {
            response_with_certainty(
                StatusCode::INTERNAL_SERVER_ERROR,
                error,
                FailureCertainty::Unknown,
            )
        })?;
    let repositories = topology
        .repositories
        .into_iter()
        .map(|repository| {
            json!({
                "workspace_id": repository.workspace_id,
                "workspace_name": repository.workspace_name,
                "repo_url": repository.repo_url,
                "local_path": repository.local_path,
                "created_workspace": repository.created_workspace,
            })
        })
        .collect::<Vec<_>>();
    crate::compute_notifications::publish_compute_status(
        &state.runtime,
        admitted.endpoint.lab_id,
        admitted.endpoint.compute_pool_id,
        Some(admitted.endpoint.id),
    );
    crate::run_engine::wake_scheduler(&state.runtime);
    let dashboard_url = if enrollment.limit == Some(0) {
        format!(
            "{}/app/labs/{}",
            state.frontend_url, admitted.endpoint.lab_id
        )
    } else {
        format!(
            "{}/app/labs/{}?tab=compute",
            state.frontend_url, admitted.endpoint.lab_id,
        )
    };
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "endpoint": endpoint,
            "runtime_auth": runtime_auth_payload(
                admitted.endpoint.id,
                access_token,
                refresh_token,
                expires_at,
            ),
            "repositories": repositories,
            "dashboard_url": dashboard_url,
        })),
    )
        .into_response())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DisconnectEndpointBody {
    connection_generation: i64,
}

async fn disconnect_endpoint(
    State(state): State<EnrollmentState>,
    headers: HeaderMap,
    crate::ApiPath(compute_endpoint_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<DisconnectEndpointBody>,
) -> Result<Json<Value>, Response> {
    let principal = authenticate_compute_endpoint_principal(&state.store, &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    if principal.endpoint_id != compute_endpoint_id {
        return Err(response(
            StatusCode::FORBIDDEN,
            "endpoint credential does not own this route",
        ));
    }
    if body.connection_generation < 1 {
        return Err(response(
            StatusCode::BAD_REQUEST,
            "connection_generation must be positive",
        ));
    }
    let outcome = state
        .store
        .disconnect_compute_endpoint_generation(ComputeEndpointGenerationDisconnect {
            compute_endpoint_id,
            connection_generation: body.connection_generation,
            disconnected_at: Utc::now(),
        })
        .await
        .map_err(dispatched_store_response)?
        .ok_or_else(|| {
            response(
                StatusCode::CONFLICT,
                "compute endpoint disconnect generation is stale",
            )
        })?;
    crate::compute_lifecycle::publish_compute_endpoint_disconnect(
        &state.store,
        &state.runtime,
        &outcome,
    )
    .await;
    Ok(Json(json!({
        "endpoint_id": compute_endpoint_id,
        "status": "disconnected",
        "connection_generation": body.connection_generation,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn daemon_body() -> EnrollEndpointBody {
        EnrollEndpointBody {
            kubernetes_config: None,
            kind: "daemon".to_owned(),
            endpoint_instance_id: Uuid::new_v4(),
            expected_connection_generation: None,
            launch_id: Uuid::new_v4(),
            name: "local".to_owned(),
            machine_id: "machine".to_owned(),
            limit: Some(1),
            backends: vec![EndpointBackendBody {
                backend: "process".to_owned(),
                limit: Some(1),
            }],
            repositories: vec![EndpointRepositoryBody {
                git_remote: "git@github.com:athena/repo.git".to_owned(),
                canonical_remote_name: Some("origin".to_owned()),
                name: None,
                local_path: Some("/work/repo".to_owned()),
                last_commit_sha: Some("abc".to_owned()),
                current_branch: Some("main".to_owned()),
                is_dirty: false,
            }],
            lab_id: Some(Uuid::new_v4()),
            pool_ref: Some(athena_proto::json::ProtoJson(
                athena_proto::execution::v1::ComputePoolRef {
                    scope: athena_proto::execution::v1::ComputePoolScope::Personal as i32,
                    name: "default".to_owned(),
                },
            )),
        }
    }

    #[test]
    fn daemon_has_one_process_capability_and_normalized_repository() {
        let normalized = normalize_enrollment(daemon_body()).expect("valid");
        assert_eq!(normalized.backends[0].backend, ExecutionBackend::Process);
        assert_eq!(normalized.repositories[0].workspace_name, "repo");
        assert_eq!(
            normalized.repositories[0].repo_id,
            athena_core_control::normalize_repo_identity("git@github.com:athena/repo.git")
        );
    }

    #[test]
    fn duplicate_backends_and_repositories_are_rejected() {
        let mut duplicate_backend = daemon_body();
        duplicate_backend.backends.push(EndpointBackendBody {
            backend: "process".to_owned(),
            limit: None,
        });
        assert!(normalize_enrollment(duplicate_backend).is_err());

        let mut duplicate_repo = daemon_body();
        duplicate_repo
            .repositories
            .push(duplicate_repo.repositories[0].clone());
        assert!(normalize_enrollment(duplicate_repo).is_err());
    }

    #[test]
    fn endpoint_capacity_distinguishes_authoring_only_daemons() {
        let mut authoring_only = daemon_body();
        authoring_only.limit = Some(0);
        authoring_only.backends.clear();
        let authoring_only =
            normalize_enrollment(authoring_only).expect("zero-capacity daemon is authoring-only");
        assert_eq!(authoring_only.limit, Some(0));
        assert!(authoring_only.backends.is_empty());

        let mut zero_with_backend = daemon_body();
        zero_with_backend.limit = Some(0);
        assert!(normalize_enrollment(zero_with_backend).is_err());

        let mut empty_with_capacity = daemon_body();
        empty_with_capacity.backends.clear();
        assert!(normalize_enrollment(empty_with_capacity).is_err());

        let mut negative_endpoint = daemon_body();
        negative_endpoint.limit = Some(-1);
        assert!(normalize_enrollment(negative_endpoint).is_err());

        let mut zero_runner = daemon_body();
        zero_runner.kind = "runner".into();
        zero_runner.limit = Some(0);
        zero_runner.repositories.clear();
        assert!(normalize_enrollment(zero_runner).is_err());

        let mut zero_backend = daemon_body();
        zero_backend.backends[0].limit = Some(0);
        assert!(normalize_enrollment(zero_backend).is_err());

        let mut unbounded = daemon_body();
        unbounded.limit = None;
        unbounded.backends[0].limit = None;
        let unbounded = normalize_enrollment(unbounded).expect("null means unbounded");
        assert_eq!(unbounded.limit, None);
        assert_eq!(unbounded.backends[0].lane_limit, None);
    }

    #[tokio::test]
    async fn generation_takeover_waits_for_lifecycle_ownership_before_local_cleanup() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://athena:athena@127.0.0.1:1/athena")
            .expect("lazy test pool");
        let runtime = athena_runtime_plane_service::state::RuntimePlaneState::default();
        let state = EnrollmentState {
            store: PgCoreControlStore::new(pool),
            runtime: runtime.clone(),
            edition: crate::edition::core_edition(),
            auth: AuthConfig::default(),
            frontend_url: "http://athena.test".to_owned(),
        };
        let endpoint_id = Uuid::new_v4();
        let lab_id = Uuid::new_v4();
        let workspace_id = Uuid::new_v4();
        let connection_id = Uuid::new_v4();
        let generation = ComputeEndpointConnectionGeneration::new(7).unwrap();
        let cancellation = tokio_util::sync::CancellationToken::new();
        runtime
            .local_compute_endpoint_connections
            .adopt(
                endpoint_id,
                athena_runtime_plane_service::state::LocalComputeEndpointConnection {
                    connection_id,
                    connection_generation: generation,
                    cancellation: cancellation.clone(),
                },
            )
            .unwrap();
        runtime
            .endpoints
            .register(
                athena_runtime_plane::EndpointRegistration {
                    compute_endpoint_id: endpoint_id,
                    lab_id,
                    connection_generation: generation,
                    workspace_ids: BTreeSet::from([workspace_id]),
                },
                Utc::now(),
            )
            .expect("register endpoint transport");

        let lifecycle = runtime.lock_compute_endpoint_lifecycle(endpoint_id).await;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let cleanup = tokio::spawn(async move {
            let _ = started_tx.send(());
            fence_local_endpoint_generation(&state, endpoint_id, 7).await;
        });
        started_rx.await.expect("takeover cleanup started");
        tokio::task::yield_now().await;
        assert!(
            !cleanup.is_finished(),
            "takeover cleanup must wait for the endpoint lifecycle owner"
        );
        assert!(runtime
            .local_compute_endpoint_connections
            .get(endpoint_id)
            .unwrap()
            .is_some());

        drop(lifecycle);
        cleanup.await.expect("finish takeover cleanup");
        assert!(cancellation.is_cancelled());
        assert!(!runtime
            .local_compute_endpoint_connections
            .get(endpoint_id)
            .unwrap()
            .is_some());
        assert!(runtime
            .endpoints
            .snapshot()
            .expect("endpoint registry")
            .connection_generation(endpoint_id)
            .is_none());
    }
}
