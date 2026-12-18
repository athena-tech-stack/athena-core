use super::pools::{self, visible_pool_for_user, CreatePoolBody, UpdatePoolBody};
use super::{empty_object, normalized_name};
use athena_core_control::LabAction;
use athena_core_control_service::store::compute_endpoints::list_compute_endpoints_for_pools;
use athena_core_control_service::store::compute_identities::{
    create_compute_identity, hash_compute_identity_token, list_compute_identities,
    revoke_compute_identity, rotate_compute_identity_token, AuthorizedComputeIdentity,
    CreateComputeIdentity,
};
use athena_core_control_service::store::compute_pools::ComputePoolRow;
use athena_core_control_service::store::lab_access::require_lab_access;
use athena_core_control_service::store::PgCoreControlStore;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};
use crate::ApplicationError;

#[derive(Clone)]
struct ManagementState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: athena_runtime_plane_service::state::RuntimePlaneState,
}

pub fn management_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: athena_runtime_plane_service::state::RuntimePlaneState,
) -> Router {
    let state = ManagementState {
        store,
        auth,
        runtime,
    };
    Router::new()
        .route(
            "/api/labs/:lab_id/compute-pools",
            get(list_pools).post(create_pool),
        )
        .route(
            "/api/labs/:lab_id/compute-pools/:compute_pool_id",
            axum::routing::patch(update_pool).delete(remove_pool),
        )
        .route(
            "/api/labs/:lab_id/compute-pools/:compute_pool_id/retirement-readiness",
            get(pool_retirement_readiness),
        )
        .route(
            "/api/labs/:lab_id/compute-identities",
            get(list_identities).post(create_identity),
        )
        .route(
            "/api/labs/:lab_id/compute-identities/:compute_identity_id/token",
            axum::routing::post(rotate_identity_token),
        )
        .route(
            "/api/labs/:lab_id/compute-identities/:compute_identity_id",
            axum::routing::delete(revoke_identity),
        )
        .with_state(state)
}

async fn user_id(state: &ManagementState, headers: &HeaderMap) -> Result<Uuid, Response> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(IntoResponse::into_response)
}

async fn list_pools(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, Response> {
    let user_id = user_id(&state, &headers).await?;
    let pools = pools::list_for_user(&state.store, lab_id, user_id)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok(Json(json!({"total": pools.len(), "pools": pools})))
}

async fn create_pool(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreatePoolBody>,
) -> Result<Response, Response> {
    let user_id = user_id(&state, &headers).await?;
    let pool = pools::create_for_user(&state.store, lab_id, user_id, body)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok((StatusCode::CREATED, Json(pool)).into_response())
}

async fn update_pool(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, compute_pool_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<UpdatePoolBody>,
) -> Result<Json<ComputePoolRow>, Response> {
    let user_id = user_id(&state, &headers).await?;
    pools::update_for_user(&state.store, lab_id, user_id, compute_pool_id, body)
        .await
        .map(Json)
        .map_err(IntoResponse::into_response)
}

async fn remove_pool(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, compute_pool_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<StatusCode, Response> {
    let user_id = user_id(&state, &headers).await?;
    pools::delete_for_user(
        &state.store,
        &state.runtime,
        lab_id,
        user_id,
        compute_pool_id,
    )
    .await
    .map_err(IntoResponse::into_response)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn pool_retirement_readiness(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, compute_pool_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<Json<pools::RetirementReadiness>, Response> {
    let user_id = user_id(&state, &headers).await?;
    pools::readiness_for_user(&state.store, lab_id, user_id, compute_pool_id)
        .await
        .map(Json)
        .map_err(IntoResponse::into_response)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateIdentityBody {
    compute_pool_id: Uuid,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    daemon_enabled: bool,
    #[serde(default)]
    allowed_backends: Vec<String>,
    #[serde(default = "empty_object")]
    metadata: Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListIdentitiesQuery {
    #[serde(default)]
    active_only: bool,
}

fn normalize_backends(
    backends: Vec<String>,
) -> Result<Vec<athena_core_control::discovery_model::ExecutionBackend>, ApplicationError> {
    let mut normalized = Vec::new();
    for backend in backends {
        let backend = backend.trim().to_lowercase();
        let Some(backend_kind) =
            athena_core_control::discovery_model::ExecutionBackend::parse(&backend)
                .filter(|backend| backend.is_container())
        else {
            return Err(ApplicationError::known_from_status(
                StatusCode::BAD_REQUEST,
                format!("Unsupported runner backend '{backend}'"),
            ));
        };
        if !normalized.contains(&backend_kind) {
            normalized.push(backend_kind);
        }
    }
    Ok(normalized)
}

fn generate_compute_token() -> String {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    format!(
        "athena_ct_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    )
}

fn identity_payload(result: &AuthorizedComputeIdentity, token: Option<String>) -> Value {
    let identity = &result.identity;
    let mut payload = json!({
        "id": identity.id,
        "compute_pool_id": identity.compute_pool_id,
        "created_by_user_id": identity.created_by_user_id,
        "owner_user_id": identity.owner_user_id,
        "permissions": result.permissions,
        "name": identity.name,
        "status": identity.status,
        "daemon_enabled": identity.daemon_enabled,
        "allowed_backends": identity.allowed_backends,
        "metadata": identity.metadata,
        "created_at": identity.created_at,
        "revoked_at": identity.revoked_at,
    });
    if let Some(token) = token {
        payload["token"] = Value::String(token);
    }
    payload
}

async fn list_identities(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<ListIdentitiesQuery>,
) -> Result<Json<Value>, Response> {
    let user_id = user_id(&state, &headers).await?;
    let value = list_identities_for_user(&state.store, lab_id, user_id, query.active_only)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok(Json(value))
}

pub(crate) async fn list_identities_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    active_only: bool,
) -> Result<Value, ApplicationError> {
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        LabAction::ViewCompute,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let identities = list_compute_identities(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        active_only,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let payloads: Vec<_> = identities
        .identities
        .iter()
        .map(|identity| identity_payload(identity, None))
        .collect();
    Ok(
        json!({"total": payloads.len(), "identities": payloads, "permissions": identities.permissions}),
    )
}

async fn create_identity(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiJson(body): crate::ApiJson<CreateIdentityBody>,
) -> Result<Response, Response> {
    let user_id = user_id(&state, &headers).await?;
    let value = create_identity_for_user(&state.store, lab_id, user_id, body)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok((StatusCode::CREATED, Json(value)).into_response())
}

pub(crate) async fn create_identity_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    body: CreateIdentityBody,
) -> Result<Value, ApplicationError> {
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        LabAction::ManageCompute,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    visible_pool_for_user(store, lab_id, user_id, body.compute_pool_id).await?;
    if !body.metadata.is_object() {
        return Err(ApplicationError::known_from_status(
            StatusCode::BAD_REQUEST,
            "Compute identity metadata must be an object",
        ));
    }
    let allowed_backends = normalize_backends(body.allowed_backends)?;
    if !body.daemon_enabled && allowed_backends.is_empty() {
        return Err(ApplicationError::known_from_status(
            StatusCode::BAD_REQUEST,
            "Compute identity must enable daemon enrollment or a runner backend",
        ));
    }
    let token = generate_compute_token();
    let identity = create_compute_identity(
        store.pool(),
        store.authorization(),
        CreateComputeIdentity {
            lab_id,
            created_by_user_id: user_id,
            name: match body.name.as_deref().map(str::trim) {
                Some(name) if !name.is_empty() => normalized_name(name, "Compute identity")?,
                _ => format!("compute-{}", &Uuid::new_v4().simple().to_string()[..8]),
            },
            daemon_enabled: body.daemon_enabled,
            token_hash: hash_compute_identity_token(&token),
            allowed_backends: json!(allowed_backends),
            metadata: body.metadata,
            compute_pool_id: body.compute_pool_id,
        },
    )
    .await
    .map_err(ApplicationError::from_dispatched_store_mutation)?;
    Ok(identity_payload(&identity, Some(token)))
}

async fn rotate_identity_token(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, compute_identity_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<Json<Value>, Response> {
    let user_id = user_id(&state, &headers).await?;
    let value = rotate_identity_token_for_user(&state.store, lab_id, user_id, compute_identity_id)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok(Json(value))
}

pub(crate) async fn rotate_identity_token_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    compute_identity_id: Uuid,
) -> Result<Value, ApplicationError> {
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        LabAction::ViewCompute,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let token = generate_compute_token();
    let identity = rotate_compute_identity_token(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        compute_identity_id,
        hash_compute_identity_token(&token),
    )
    .await
    .map_err(ApplicationError::from_dispatched_store_mutation)?;
    Ok(identity_payload(&identity, Some(token)))
}

async fn revoke_identity(
    State(state): State<ManagementState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, compute_identity_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<Json<Value>, Response> {
    let user_id = user_id(&state, &headers).await?;
    let value = revoke_identity_for_user(
        &state.store,
        &state.runtime,
        lab_id,
        user_id,
        compute_identity_id,
    )
    .await
    .map_err(IntoResponse::into_response)?;
    Ok(Json(value))
}

pub(crate) async fn revoke_identity_for_user(
    store: &PgCoreControlStore,
    runtime: &athena_runtime_plane_service::state::RuntimePlaneState,
    lab_id: Uuid,
    user_id: Uuid,
    compute_identity_id: Uuid,
) -> Result<Value, ApplicationError> {
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        LabAction::ViewCompute,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let identity =
        athena_core_control_service::store::compute_identities::get_compute_identity_for_user(
            store.pool(),
            store.authorization(),
            lab_id,
            user_id,
            compute_identity_id,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    let endpoints = list_compute_endpoints_for_pools(store.pool(), &[identity.compute_pool_id])
        .await
        .map_err(ApplicationError::known_from_store_error)?
        .into_iter()
        .filter(|endpoint| endpoint.compute_identity_id == Some(compute_identity_id))
        .collect::<Vec<_>>();
    let identity = revoke_compute_identity(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        compute_identity_id,
    )
    .await
    .map_err(ApplicationError::from_dispatched_store_mutation)?;
    for endpoint in endpoints {
        crate::compute_notifications::publish_compute_status(
            runtime,
            lab_id,
            endpoint.compute_pool_id,
            Some(endpoint.id),
        );
    }
    crate::run_engine::wake_scheduler(runtime);
    Ok(identity_payload(&identity, None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_tokens_are_self_identifying_secrets() {
        let first = generate_compute_token();
        let second = generate_compute_token();
        assert!(first.starts_with("athena_ct_"));
        assert_ne!(first, second);
        assert_ne!(
            hash_compute_identity_token(&first),
            hash_compute_identity_token(&second)
        );
    }

    #[test]
    fn identity_requires_at_least_one_capability() {
        assert!(normalize_backends(vec![]).unwrap().is_empty());
        assert_eq!(
            normalize_backends(vec!["Docker".to_owned(), "docker".to_owned()]).unwrap(),
            vec![athena_core_control::discovery_model::ExecutionBackend::Docker]
        );
        assert!(normalize_backends(vec!["process".to_owned()]).is_err());
    }
}
