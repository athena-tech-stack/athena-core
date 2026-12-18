//! Code-bundle upload preparation, staged verification/promotion,
//! registration, and repository/commit lookup.

use athena_core_control::normalize_repo_identity;
use athena_core_control_service::store::{
    code_bundles::{
        claim_code_bundle_promotion, code_bundle_by_repo_commit, code_bundle_upload,
        prepare_code_bundle_upload, register_code_bundle, CodeBundleRegistration,
        CodeBundleRegistrationSource, CodeBundleRow, CodeBundleUploadCreate,
        CodeBundleUploadPreparation, CodeBundleUploadRow,
    },
    PgCoreControlStore, StoreError,
};
use athena_data_plane::{code_bundle_key, code_bundle_upload_staging_key};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use uuid::Uuid;

use crate::auth::{
    authenticate_compute_endpoint_principal, authenticate_human_user, AuthConfig,
    ComputeEndpointPrincipal,
};
use athena_data_plane::StoreRole;

use crate::data_plane::{presigned_role_copy, presigned_role_internal_get_url, DataPlaneState};
use crate::edition::EditionExtension;

pub const MODULE_OWNER: &str = "code bundle uploads and registration";

#[derive(Clone)]
struct CodeBundleState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    data_plane: DataPlaneState,
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    data_plane: DataPlaneState,
) -> Router {
    let state = CodeBundleState {
        store,
        auth,
        edition,
        data_plane,
    };
    Router::new()
        .route("/api/code-bundles/uploads", post(create_upload))
        .route("/api/code-bundles/register", post(register_bundle))
        .route("/api/code-bundles", get(get_bundle))
        .with_state(state)
}

fn error_response(status: StatusCode, detail: String) -> Response {
    crate::ApplicationError::known_from_status(status, detail).into_response()
}

fn outcome_unknown_error_response(status: StatusCode, detail: impl Into<String>) -> Response {
    crate::ApplicationError::outcome_unknown_from_status(status, detail).into_response()
}

fn store_error(error: StoreError) -> Response {
    crate::ApplicationError::known_from_store_error(error).into_response()
}

fn dispatched_store_error(error: StoreError) -> Response {
    crate::ApplicationError::from_dispatched_store_mutation(error).into_response()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CodeBundleActor {
    team_id: Uuid,
    /// Human audit identity. A daemon endpoint is its own authenticated
    /// principal and deliberately does not impersonate a user.
    created_by: Option<Uuid>,
}

fn daemon_can_manage_lab_bundles(principal: &ComputeEndpointPrincipal, lab_id: Uuid) -> bool {
    principal.endpoint_kind == "daemon" && principal.lab_id == lab_id
}

async fn authorize_code_bundle_actor(
    state: &CodeBundleState,
    headers: &HeaderMap,
    lab_id: Uuid,
    human_action: athena_core_control::LabAction,
) -> Result<CodeBundleActor, Response> {
    if let Ok(principal) =
        authenticate_compute_endpoint_principal(&state.store, &state.auth, headers).await
    {
        if !daemon_can_manage_lab_bundles(&principal, lab_id) {
            return Err(error_response(
                StatusCode::FORBIDDEN,
                "Only a same-lab daemon endpoint may manage code bundles".to_string(),
            ));
        }
        let team_id =
            athena_core_control_service::store::lab_access::lab_team_id(state.store.pool(), lab_id)
                .await
                .map_err(store_error)?;
        return Ok(CodeBundleActor {
            team_id,
            created_by: None,
        });
    }

    let user_id = authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(IntoResponse::into_response)?;
    let team_id = require_lab_access(state, lab_id, user_id, human_action)
        .await?
        .ok_or_else(|| {
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Code bundle lab is missing its owning team".to_string(),
            )
        })?;
    Ok(CodeBundleActor {
        team_id,
        created_by: Some(user_id),
    })
}

async fn require_lab_access(
    state: &CodeBundleState,
    lab_id: Uuid,
    user_id: Uuid,
    action: athena_core_control::LabAction,
) -> Result<Option<Uuid>, Response> {
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        action,
    )
    .await
    .map_err(store_error)
}

fn validate_content_hash(value: &str) -> Result<String, Response> {
    let normalized = value.trim().to_lowercase();
    if !athena_core_control::content_hash::is_content_hash(&normalized) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "content_hash must be a 64-character lowercase sha256 hex digest".to_string(),
        ));
    }
    Ok(normalized)
}

fn validate_commit_sha(value: &str) -> Result<String, Response> {
    let normalized = value.trim().to_string();
    if normalized.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "commit_sha is required".to_string(),
        ));
    }
    if normalized.len() > 40 {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "commit_sha must be at most 40 characters".to_string(),
        ));
    }
    Ok(normalized)
}

#[derive(Debug, Clone)]
struct BundleIdentity {
    lab_id: Uuid,
    repo_url: String,
    commit_sha: String,
    content_hash: String,
    size_bytes: i64,
    storage_key: String,
}

fn validate_bundle_identity(
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
    content_hash: &str,
    size_bytes: i64,
) -> Result<BundleIdentity, Response> {
    let repo_url = normalize_repo_identity(repo_url);
    if repo_url.is_empty() {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "repo_url is required".to_string(),
        ));
    }
    if repo_url.chars().count() > 512 {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "repo_url must be at most 512 characters".to_string(),
        ));
    }
    let commit_sha = validate_commit_sha(commit_sha)?;
    let content_hash = validate_content_hash(content_hash)?;
    if size_bytes < 0 {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "size_bytes must be non-negative".to_string(),
        ));
    }
    Ok(BundleIdentity {
        lab_id,
        storage_key: code_bundle_key(&lab_id.to_string(), &content_hash),
        repo_url,
        commit_sha,
        content_hash,
        size_bytes,
    })
}

fn bundle_payload(row: &CodeBundleRow) -> Value {
    json!({
        "bundle_id": row.id.to_string(),
        "storage_key": row.storage_key,
        "content_hash": row.content_hash,
        "size_bytes": row.size_bytes,
        "archive_format": "tar.gz",
    })
}

fn bundle_matches_identity(bundle: &CodeBundleRow, identity: &BundleIdentity) -> bool {
    bundle.lab_id == identity.lab_id
        && bundle.repo_url == identity.repo_url
        && bundle.commit_sha == identity.commit_sha
        && bundle.content_hash == identity.content_hash
        && bundle.size_bytes == identity.size_bytes
        && bundle.storage_key == identity.storage_key
}

fn existing_bundle_preparation_response(bundle: &CodeBundleRow) -> Response {
    (
        StatusCode::CREATED,
        Json(json!({
            "upload_required": false,
            "storage_key": bundle.storage_key,
            "upload_id": Value::Null,
            "upload_url": Value::Null,
            "upload_headers": {},
            "expires_at": Value::Null,
            "code_bundle": bundle_payload(bundle),
        })),
    )
        .into_response()
}

async fn bundle_by_repo_commit(
    state: &CodeBundleState,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
) -> Result<Option<CodeBundleRow>, Response> {
    code_bundle_by_repo_commit(state.store.pool(), lab_id, repo_url, commit_sha)
        .await
        .map_err(store_error)
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadCreateBody {
    lab_id: Uuid,
    repo_url: String,
    commit_sha: String,
    content_hash: String,
    size_bytes: i64,
}

async fn create_upload(
    State(state): State<CodeBundleState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<UploadCreateBody>,
) -> Result<Response, Response> {
    let identity = validate_bundle_identity(
        body.lab_id,
        &body.repo_url,
        &body.commit_sha,
        &body.content_hash,
        body.size_bytes,
    )?;
    let actor = authorize_code_bundle_actor(
        &state,
        &headers,
        identity.lab_id,
        athena_core_control::LabAction::PublishCode,
    )
    .await?;
    if let Some(existing) = bundle_by_repo_commit(
        &state,
        identity.lab_id,
        &identity.repo_url,
        &identity.commit_sha,
    )
    .await?
    {
        if !bundle_matches_identity(&existing, &identity) {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Code bundle repository revision already has different immutable bytes".to_string(),
            ));
        }
        return Ok(existing_bundle_preparation_response(&existing));
    }

    let storage_policy = state
        .edition
        .limits
        .team_limits(state.store.pool(), actor.team_id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .storage_policy;

    let upload_id = Uuid::new_v4();
    let staging_key = code_bundle_upload_staging_key(&upload_id.to_string());
    let preparation = prepare_code_bundle_upload(
        state.store.pool(),
        &CodeBundleUploadCreate {
            upload_id,
            lab_id: identity.lab_id,
            repo_url: identity.repo_url.clone(),
            commit_sha: identity.commit_sha.clone(),
            content_hash: identity.content_hash.clone(),
            size_bytes: identity.size_bytes,
            storage_key: identity.storage_key.clone(),
            staging_key,
            created_by: actor.created_by,
            storage_policy,
        },
    )
    .await
    .map_err(dispatched_store_error)?;
    let upload = match preparation {
        CodeBundleUploadPreparation::Existing(existing) => {
            return Ok(existing_bundle_preparation_response(&existing));
        }
        CodeBundleUploadPreparation::Upload(upload) => upload,
    };
    let data_plane = &state.data_plane;
    if remote_object_matches(
        &data_plane,
        &identity.storage_key,
        identity.size_bytes,
        &identity.content_hash,
    )
    .await
    .map_err(|response| {
        outcome_unknown_error_response(
            response.status(),
            "Code bundle object inspection failed after reserving the upload",
        )
    })? {
        let mut registration = CodeBundleRegistration {
            upload_id: upload.id,
            lab_id: identity.lab_id,
            repo_url: identity.repo_url.clone(),
            commit_sha: identity.commit_sha.clone(),
            content_hash: identity.content_hash.clone(),
            size_bytes: identity.size_bytes,
            storage_key: identity.storage_key.clone(),
            created_by: actor.created_by,
            storage_policy,
            promotion_claim_id: None,
            source: CodeBundleRegistrationSource::ExistingCanonicalObject,
        };
        let claim = claim_code_bundle_promotion(
            state.store.pool(),
            &registration,
            promotion_claim_expires_at(&data_plane),
        )
        .await
        .map_err(dispatched_store_error)?;
        registration.promotion_claim_id = claim.claim_id;
        let bundle = register_code_bundle(state.store.pool(), &registration)
            .await
            .map_err(dispatched_store_error)?;
        return Ok(existing_bundle_preparation_response(&bundle));
    }
    let staging_key = upload.staging_key.as_deref().ok_or_else(|| {
        outcome_unknown_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Prepared code bundle upload has no staging key".to_string(),
        )
    })?;

    let put = crate::data_plane::presigned_role_put(
        &data_plane,
        StoreRole::CodeBundle,
        staging_key,
        Some("application/gzip"),
    )
    .await
    .map_err(|response| {
        outcome_unknown_error_response(
            response.status(),
            "Code bundle URL signing failed after reserving the upload",
        )
    })?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "upload_required": true,
            "storage_key": upload.storage_key,
            "upload_id": upload.id.to_string(),
            "upload_url": put.0,
            "upload_headers": put
                .1
                .into_iter()
                .collect::<HashMap<String, String>>(),
            "expires_at": put.2,
            "code_bundle": Value::Null,
        })),
    )
        .into_response())
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterBody {
    lab_id: Uuid,
    repo_url: String,
    commit_sha: String,
    content_hash: String,
    size_bytes: i64,
    upload_id: Uuid,
}

fn promotion_claim_expires_at(data_plane: &DataPlaneState) -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now()
        + chrono::Duration::seconds(
            i64::try_from(crate::data_plane::managed_upload_url_expires_seconds(
                data_plane,
            ))
            .unwrap_or(i64::MAX),
        )
}

fn ensure_upload_matches(
    identity: &BundleIdentity,
    upload: &CodeBundleUploadRow,
) -> Result<(), Response> {
    if upload.lab_id != identity.lab_id
        || upload.repo_url != identity.repo_url
        || upload.commit_sha != identity.commit_sha
        || upload.expected_content_hash != identity.content_hash
        || upload.expected_size_bytes != identity.size_bytes
        || upload.storage_key != identity.storage_key
    {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Code bundle upload does not match the registration".to_string(),
        ));
    }
    Ok(())
}

async fn remote_object_size(
    data_plane: &DataPlaneState,
    key: &str,
    description: &str,
) -> Result<(String, Option<i64>), Response> {
    let get = presigned_role_internal_get_url(data_plane, StoreRole::CodeBundle, key, 300)
        .await
        .map_err(crate::data_plane::signing_error_response)?;
    let size = crate::compute_actions::remote_head_public(data_plane.managed_http_client(), &get)
        .await
        .map_err(|error| error_response(StatusCode::BAD_GATEWAY, error))?;
    let Some(size) = size else {
        return Ok((get, None));
    };
    if size < 0 {
        return Err(error_response(
            StatusCode::BAD_GATEWAY,
            format!("Could not determine {description} size"),
        ));
    }
    Ok((get, Some(size)))
}

async fn remote_object_matches(
    data_plane: &DataPlaneState,
    key: &str,
    expected_size: i64,
    expected_hash: &str,
) -> Result<bool, Response> {
    let (get, size) = remote_object_size(data_plane, key, "Code bundle object").await?;
    if size != Some(expected_size) {
        return Ok(false);
    }
    let actual_hash =
        crate::compute_actions::remote_sha256_public(data_plane.managed_bulk_http_client(), &get)
            .await
            .map_err(|error| error_response(StatusCode::BAD_GATEWAY, error))?;
    Ok(actual_hash == expected_hash)
}

async fn verified_remote_object(
    data_plane: &DataPlaneState,
    key: &str,
    expected_size: i64,
    expected_hash: &str,
    description: &str,
) -> Result<bool, Response> {
    let (get, size) = remote_object_size(data_plane, key, description).await?;
    let Some(size) = size else {
        return Ok(false);
    };
    if size != expected_size {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("{description} size mismatch: expected {expected_size} bytes, got {size}"),
        ));
    }
    let actual_hash =
        crate::compute_actions::remote_sha256_public(data_plane.managed_bulk_http_client(), &get)
            .await
            .map_err(|error| error_response(StatusCode::BAD_GATEWAY, error))?;
    if actual_hash != expected_hash {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("{description} hash mismatch: expected {expected_hash}, got {actual_hash}"),
        ));
    }
    Ok(true)
}

async fn prepare_remote_registration(
    data_plane: &DataPlaneState,
    identity: &BundleIdentity,
    upload: &CodeBundleUploadRow,
) -> Result<(), Response> {
    ensure_upload_matches(identity, upload)?;
    match upload.status.as_str() {
        "finalized" => return Ok(()),
        "abandoned" => {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Code bundle upload has expired".to_string(),
            ));
        }
        "promoting" => {}
        _ => {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Code bundle upload has no live promotion claim".to_string(),
            ));
        }
    }

    // A prior attempt can have promoted the bytes before losing its database
    // response. A verified final object makes that retry safe.
    if verified_remote_object(
        data_plane,
        &identity.storage_key,
        identity.size_bytes,
        &identity.content_hash,
        "Code bundle object",
    )
    .await?
    {
        return Ok(());
    }

    let staging_key = upload
        .staging_key
        .as_deref()
        .filter(|staging_key| !staging_key.is_empty())
        .ok_or_else(|| {
            error_response(
                StatusCode::CONFLICT,
                "Code bundle upload has no staging object".to_string(),
            )
        })?;
    if !verified_remote_object(
        data_plane,
        staging_key,
        identity.size_bytes,
        &identity.content_hash,
        "Code bundle staging object",
    )
    .await?
    {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "Code bundle staging object is missing".to_string(),
        ));
    }

    let (copy_url, copy_headers) = presigned_role_copy(
        data_plane,
        StoreRole::CodeBundle,
        staging_key,
        &identity.storage_key,
        Some("application/gzip"),
    )
    .await?;
    // GCS XML-API copy is a header-only PUT but still requires an explicit
    // zero-length body. S3/MinIO accept this as well.
    let mut request = reqwest::Client::new()
        .put(&copy_url)
        .header(reqwest::header::CONTENT_LENGTH, "0")
        .body("");
    for (name, value) in &copy_headers {
        request = request.header(name, value);
    }
    let copy_response = request.send().await.map_err(|error| {
        outcome_unknown_error_response(StatusCode::BAD_GATEWAY, format!("promote failed: {error}"))
    })?;
    if !copy_response.status().is_success() {
        return Err(error_response(
            StatusCode::BAD_GATEWAY,
            format!("promote failed with {}", copy_response.status()),
        ));
    }
    if !verified_remote_object(
        data_plane,
        &identity.storage_key,
        identity.size_bytes,
        &identity.content_hash,
        "Code bundle object",
    )
    .await
    .map_err(|response| {
        outcome_unknown_error_response(
            response.status(),
            "Code bundle verification failed after promotion",
        )
    })? {
        return Err(outcome_unknown_error_response(
            StatusCode::BAD_GATEWAY,
            "Code bundle promotion did not create the final object".to_string(),
        ));
    }
    Ok(())
}

async fn register_bundle(
    State(state): State<CodeBundleState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<RegisterBody>,
) -> Result<Response, Response> {
    let identity = validate_bundle_identity(
        body.lab_id,
        &body.repo_url,
        &body.commit_sha,
        &body.content_hash,
        body.size_bytes,
    )?;
    let actor = authorize_code_bundle_actor(
        &state,
        &headers,
        identity.lab_id,
        athena_core_control::LabAction::PublishCode,
    )
    .await?;
    let storage_policy = state
        .edition
        .limits
        .team_limits(state.store.pool(), actor.team_id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .storage_policy;
    let data_plane = &state.data_plane;
    let upload_id = body.upload_id;
    let upload = code_bundle_upload(state.store.pool(), upload_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("CodeBundleUpload {upload_id} not found"),
            )
        })?;
    ensure_upload_matches(&identity, &upload)?;

    let mut registration = CodeBundleRegistration {
        upload_id,
        lab_id: identity.lab_id,
        repo_url: identity.repo_url.clone(),
        commit_sha: identity.commit_sha.clone(),
        content_hash: identity.content_hash.clone(),
        size_bytes: identity.size_bytes,
        storage_key: identity.storage_key.clone(),
        created_by: actor.created_by,
        storage_policy,
        promotion_claim_id: None,
        source: CodeBundleRegistrationSource::PromotedStagingObject,
    };
    let claim = claim_code_bundle_promotion(
        state.store.pool(),
        &registration,
        promotion_claim_expires_at(&data_plane),
    )
    .await
    .map_err(dispatched_store_error)?;

    // The durable claim commits before any blob-store verification or
    // promotion. Registration then reacquires the same content/team locks
    // and accepts only this still-live claim.
    if claim.promotion_required {
        prepare_remote_registration(&data_plane, &identity, &claim.upload).await?;
    }
    registration.promotion_claim_id = claim.claim_id;
    let bundle = register_code_bundle(state.store.pool(), &registration)
        .await
        .map_err(dispatched_store_error)?;
    Ok(Json(json!({ "code_bundle": bundle_payload(&bundle) })).into_response())
}

async fn get_bundle(
    State(state): State<CodeBundleState>,
    headers: HeaderMap,
    crate::ApiQuery(params): crate::ApiQuery<HashMap<String, String>>,
) -> Result<Json<Value>, Response> {
    let lab_id = params
        .get("lab_id")
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or_else(|| error_response(StatusCode::BAD_REQUEST, "lab_id is required".to_string()))?;
    authorize_code_bundle_actor(
        &state,
        &headers,
        lab_id,
        athena_core_control::LabAction::ViewWorkspaces,
    )
    .await?;
    let repo_url =
        normalize_repo_identity(params.get("repo_url").map(String::as_str).unwrap_or(""));
    let commit_sha =
        validate_commit_sha(params.get("commit_sha").map(String::as_str).unwrap_or(""))?;
    let bundle = bundle_by_repo_commit(&state, lab_id, &repo_url, &commit_sha)
        .await?
        .ok_or_else(|| {
            error_response(
                StatusCode::NOT_FOUND,
                format!("CodeBundle {repo_url}@{commit_sha} not found"),
            )
        })?;
    Ok(Json(json!({ "code_bundle": bundle_payload(&bundle) })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_content_hash_normalizes_before_canonical_validation() {
        assert_eq!(
            validate_content_hash(&format!(" {}\n", "AB".repeat(32))).unwrap(),
            "ab".repeat(32)
        );
        assert!(validate_content_hash(&"g".repeat(64)).is_err());
    }

    fn endpoint_principal(lab_id: Uuid, endpoint_kind: &str) -> ComputeEndpointPrincipal {
        ComputeEndpointPrincipal {
            endpoint_id: Uuid::new_v4(),
            pool_id: Uuid::new_v4(),
            lab_id,
            identity_id: Some(Uuid::new_v4()),
            endpoint_kind: endpoint_kind.to_string(),
            credential_id: Uuid::new_v4(),
        }
    }

    #[test]
    fn only_a_same_lab_daemon_can_manage_code_bundles() {
        let lab_id = Uuid::new_v4();
        assert!(daemon_can_manage_lab_bundles(
            &endpoint_principal(lab_id, "daemon"),
            lab_id,
        ));
        assert!(!daemon_can_manage_lab_bundles(
            &endpoint_principal(lab_id, "runner"),
            lab_id,
        ));
        assert!(!daemon_can_manage_lab_bundles(
            &endpoint_principal(Uuid::new_v4(), "daemon"),
            lab_id,
        ));
    }

    #[test]
    fn existing_revision_must_match_the_prepared_immutable_bytes() {
        let lab_id = Uuid::new_v4();
        let content_hash = "a".repeat(64);
        let identity = BundleIdentity {
            lab_id,
            repo_url: "github.com/athena/example".to_string(),
            commit_sha: "b".repeat(40),
            storage_key: code_bundle_key(&lab_id.to_string(), &content_hash),
            content_hash: content_hash.clone(),
            size_bytes: 42,
        };
        let mut bundle = CodeBundleRow {
            id: Uuid::new_v4(),
            lab_id,
            repo_url: identity.repo_url.clone(),
            commit_sha: identity.commit_sha.clone(),
            storage_key: identity.storage_key.clone(),
            content_hash,
            size_bytes: identity.size_bytes,
            gc_claim_id: None,
            gc_claim_expires_at: None,
        };
        assert!(bundle_matches_identity(&bundle, &identity));

        bundle.content_hash = "c".repeat(64);
        assert!(!bundle_matches_identity(&bundle, &identity));
    }
}
