//! Session image-spec inspection and durable Docker build orchestration.

mod builds;
mod cancellation;
mod inspection;

use crate::ApplicationError;
use athena_core_control_service::store::image_builds::{
    self as build_store, ImageBuildRow, ImageVersionRow,
};

use std::time::Duration;

use athena_core_control::image_specs::{
    image_spec_fingerprint, image_spec_hash, image_version_ref, FINGERPRINT_CONTEXT_DIGEST,
};
use athena_core_control_service::store::{
    session_attachment_mutations::{
        claim_visible_attachment_binding_mutation, complete_attachment_mutation_claim,
        complete_attachment_mutation_claim_tx, renew_attachment_mutation_claim,
        AttachmentMutationClaim,
    },
    session_attachments, PgCoreControlStore, StoreError,
};
use athena_proto::runtime::endpoint::v1::{command_result, endpoint_command, MaterializationFence};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};
use crate::claimed_mutation_target::{
    resolve_claimed_pinned_target, ClaimedMutationTarget, PinnedBindingGeometry,
};

#[derive(Clone)]
struct ImageToolState {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
    claim_lease_ttl_seconds: i32,
}

#[derive(Clone)]
struct ImageToolHttpState {
    auth: AuthConfig,
    tools: ImageToolState,
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    waiters: crate::endpoint_transport::EndpointResponseWaiters,
    claim_lease_ttl_seconds: i32,
) -> Router {
    Router::new()
        .route("/api/compute/images/resolve", post(resolve_endpoint_image))
        .route(
            "/api/labs/:lab_id/sessions/:session_id/image-tools/specs",
            post(list_image_specs),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/image-tools/build",
            post(build_image),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/image-builds/:image_build_id",
            get(get_image_build),
        )
        .with_state(ImageToolHttpState {
            auth,
            tools: ImageToolState {
                store,
                runtime,
                waiters,
                claim_lease_ttl_seconds,
            },
        })
}

async fn resolve_endpoint_image(
    State(ImageToolHttpState { auth, tools: state }): State<ImageToolHttpState>,
    headers: HeaderMap,
    crate::ApiJson(request): crate::ApiJson<athena_core_control::image_specs::ResolveImageRequest>,
) -> Result<Json<athena_core_control::image_specs::ResolveImageResponse>, ApplicationError> {
    let principal =
        crate::auth::authenticate_compute_endpoint_principal(&state.store, &auth, &headers).await?;
    if principal.endpoint_kind != "daemon" {
        return Err(error(
            StatusCode::FORBIDDEN,
            "Scanner images require a daemon endpoint",
        ));
    }
    request
        .image_spec
        .validate()
        .map_err(|message| error(StatusCode::BAD_REQUEST, message))?;
    let repo_url = athena_core_control::normalize_repo_identity(&request.repo_url);
    if repo_url.is_empty() || request.image_spec.fingerprint_mode != FINGERPRINT_CONTEXT_DIGEST {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Scanner images require a repository and context_digest fingerprint",
        ));
    }
    let spec = serde_json::to_value(&request.image_spec)
        .map_err(|failure| error(StatusCode::INTERNAL_SERVER_ERROR, failure.to_string()))?;
    let hash = image_spec_hash(&spec).map_err(|message| error(StatusCode::BAD_REQUEST, message))?;
    let (mode, fingerprint) = image_spec_fingerprint(&spec, "")
        .map_err(|message| error(StatusCode::BAD_REQUEST, message))?;
    let version = athena_core_control_service::store::image_builds::find_image_version(
        state.store.pool(),
        principal.lab_id,
        &repo_url,
        &hash,
        &mode,
        &fingerprint,
        &request.image_spec.platform,
    )
    .await
    .map_err(store_error)?;
    Ok(Json(
        athena_core_control::image_specs::ResolveImageResponse {
            image: version
                .map(|version| image_version_ref(&version.image_uri, &version.image_digest)),
        },
    ))
}

fn error(status: StatusCode, detail: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn outcome_unknown_error(status: StatusCode, detail: impl Into<String>) -> ApplicationError {
    ApplicationError::outcome_unknown_from_status(status, detail)
}

fn store_error(error_value: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error_value)
}

async fn admit(
    state: &ImageToolState,
    auth: &AuthConfig,
    headers: &HeaderMap,
    lab_id: Uuid,
    session_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), auth, headers).await?;
    if session_attachments::visible_session(
        state.store.pool(),
        lab_id,
        session_id,
        user.user_id,
        false,
    )
    .await
    .map_err(store_error)?
    .is_none()
    {
        return Err(error(StatusCode::NOT_FOUND, "Session not found"));
    }
    Ok(user.user_id)
}

/// Settle accepted builds from durable endpoint results. Resultless
/// expired work stays explicitly unknown; recovery never repeats a build/push.
pub async fn reconcile_stale_image_builds(
    pool: &sqlx::PgPool,
    cutoff: DateTime<Utc>,
) -> Result<u64, ApplicationError> {
    builds::recover_builds(pool, cutoff).await
}

fn image_version_payload(version: &ImageVersionRow) -> Value {
    json!({
        "image_version_id": version.id,
        "lab_id": version.lab_id,
        "repo_url": version.repo_url,
        "commit_sha": version.commit_sha,
        "is_dirty": version.is_dirty,
        "image_spec_hash": version.image_spec_hash,
        "fingerprint_mode": version.fingerprint_mode,
        "image_fingerprint": version.image_fingerprint,
        "platform": version.platform,
        "image_spec": version.image_spec,
        "image_uri": version.image_uri,
        "image_digest": version.image_digest,
        "image_ref": image_version_ref(
            &version.image_uri,
            &version.image_digest,
        ),
        "created_by": version.created_by,
        "created_at": version.created_at.to_rfc3339(),
    })
}

fn image_build_payload(build: &ImageBuildRow) -> Value {
    json!({
        "image_build_id": build.id,
        "lab_id": build.lab_id,
        "repo_url": build.repo_url,
        "commit_sha": build.commit_sha,
        "is_dirty": build.is_dirty,
        "image_spec_hash": build.image_spec_hash,
        "fingerprint_mode": build.fingerprint_mode,
        "image_fingerprint": build.image_fingerprint,
        "platform": build.platform,
        "image_spec": build.image_spec,
        "image_uri": build.image_uri,
        "status": build.status,
        "created_by": build.created_by,
        "image_digest": build.image_digest,
        "image_ref": build.image_uri.as_deref().zip(build.image_digest.as_deref())
            .map(|(uri, digest)| image_version_ref(uri, digest)),
        "log_summary": build.log_summary,
        "error_message": build.error_message,
        "created_at": build.created_at.to_rfc3339(),
        "started_at": build.started_at.map(|value| value.to_rfc3339()),
        "completed_at": build.completed_at.map(|value| value.to_rfc3339()),
    })
}

async fn find_image_version(
    state: &ImageToolState,
    lab_id: Uuid,
    repo_url: &str,
    spec: &Value,
    commit_sha: &str,
) -> Result<Option<ImageVersionRow>, ApplicationError> {
    let hash = image_spec_hash(spec)
        .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    let (mode, fingerprint) = image_spec_fingerprint(spec, commit_sha)
        .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    let platform = spec
        .get("platform")
        .and_then(Value::as_str)
        .expect("normalized image spec has a platform");
    build_store::find_image_version(
        state.store.pool(),
        lab_id,
        &athena_core_control::normalize_repo_identity(repo_url),
        &hash,
        &mode,
        &fingerprint,
        platform,
    )
    .await
    .map_err(store_error)
}

async fn list_image_specs(
    State(ImageToolHttpState { auth, tools: state }): State<ImageToolHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, ApplicationError> {
    let user_id = admit(&state, &auth, &headers, lab_id, session_id).await?;
    list_image_specs_for_user(
        &state,
        lab_id,
        Some(session_id),
        user_id,
        body,
        None,
        &CancellationToken::new(),
    )
    .await
    .map(Json)
}

async fn list_image_specs_for_user(
    state: &ImageToolState,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    user_id: Uuid,
    body: Value,
    pinned_attachment_route: Option<athena_core_control::SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    use athena_core_control::image_specs::ImageBuildTarget;
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::View,
    )
    .await
    .map_err(store_error)?;
    let target: ImageBuildTarget = serde_json::from_value(body)
        .map_err(|failure| error(StatusCode::UNPROCESSABLE_ENTITY, failure.to_string()))?;
    let selected = inspection::inspect_target(
        state,
        lab_id,
        session_id,
        user_id,
        &target,
        pinned_attachment_route,
        cancellation,
    )
    .await?;
    let spec = serde_json::to_value(&selected.spec).expect("ImageSpec serializes");
    let hash = image_spec_hash(&spec)
        .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    let commit_sha = selected.commit_sha.as_deref().unwrap_or("");
    let (mode, fingerprint) = image_spec_fingerprint(&spec, commit_sha)
        .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    let version = find_image_version(state, lab_id, &selected.repo_url, &spec, commit_sha).await?;
    Ok(json!({"image_specs": [{
        "target": target,
        "repo_url": selected.repo_url,
        "commit_sha": selected.commit_sha,
        "is_dirty": selected.is_dirty,
        "image_spec_hash": hash,
        "fingerprint_mode": mode,
        "image_fingerprint": fingerprint,
        "platform": selected.spec.platform,
        "image_spec": spec,
        "image_version": version.as_ref().map(image_version_payload),
    }]}))
}

async fn load_image_build(
    state: &ImageToolState,
    image_build_id: Uuid,
) -> Result<Option<ImageBuildRow>, ApplicationError> {
    build_store::load_image_build(state.store.pool(), image_build_id)
        .await
        .map_err(store_error)
}

async fn build_image(
    State(ImageToolHttpState { auth, tools: state }): State<ImageToolHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    let user_id = admit(&state, &auth, &headers, lab_id, session_id).await?;
    builds::build_image_for_user(
        &state,
        lab_id,
        Some(session_id),
        user_id,
        body,
        None,
        &CancellationToken::new(),
    )
    .await
}

/// Close a known failed build and its optional live-source claim together.
/// Published builds have no mutable-checkout reservation.
pub async fn finalize_unfinished_image_build_failure(
    pool: &sqlx::PgPool,
    claim: Option<AttachmentMutationClaim>,
    build_id: Uuid,
    message: &str,
) -> Result<(), ApplicationError> {
    builds::finalize_failure(pool, claim, build_id, message).await
}

async fn get_image_build(
    State(ImageToolHttpState { auth, tools: state }): State<ImageToolHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, image_build_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
) -> Result<Json<Value>, ApplicationError> {
    admit(&state, &auth, &headers, lab_id, session_id).await?;
    get_image_build_for_user(&state, lab_id, image_build_id)
        .await
        .map(Json)
}

async fn get_image_build_for_user(
    state: &ImageToolState,
    lab_id: Uuid,
    image_build_id: Uuid,
) -> Result<Value, ApplicationError> {
    let build = load_image_build(state, image_build_id)
        .await?
        .filter(|build| build.lab_id == lab_id)
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                format!("Image build '{image_build_id}' not found"),
            )
        })?;
    Ok(json!({"image_build": image_build_payload(&build)}))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_session_image_tool_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    claim_lease_ttl_seconds: i32,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    user_id: Uuid,
    operation: &str,
    input: Value,
    attachment_route: Option<athena_core_control::SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    if let Some(session_id) = session_id {
        if session_attachments::visible_session(store.pool(), lab_id, session_id, user_id, false)
            .await
            .map_err(store_error)?
            .is_none()
        {
            return Err(error(StatusCode::NOT_FOUND, "Session not found"));
        }
    }
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::View,
    )
    .await
    .map_err(store_error)?;
    let state = ImageToolState {
        store: store.clone(),
        runtime: runtime.clone(),
        waiters: waiters.clone(),
        claim_lease_ttl_seconds,
    };
    match operation {
        "athena_list_image_specs" => {
            list_image_specs_for_user(
                &state,
                lab_id,
                session_id,
                user_id,
                input,
                attachment_route,
                cancellation,
            )
            .await
        }
        "image_build.start" => {
            let (_, Json(value)) = builds::build_image_for_user(
                &state,
                lab_id,
                session_id,
                user_id,
                input,
                attachment_route,
                cancellation,
            )
            .await?;
            Ok(value)
        }
        "image_build.get" | "image_build.cancel" => {
            let image_build_id = input
                .get("image_build_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value.trim()).ok())
                .ok_or_else(|| {
                    error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "image_build_id must be a UUID",
                    )
                })?;
            if operation == "image_build.cancel" {
                cancellation::cancel_build(&state, lab_id, user_id, image_build_id).await
            } else {
                get_image_build_for_user(&state, lab_id, image_build_id).await
            }
        }
        _ => Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("unsupported image operation: {operation}"),
        )),
    }
}

#[cfg(test)]
mod tests;
