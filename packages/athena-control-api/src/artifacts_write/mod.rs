//! Browser artifact writes: upload preparation/completion (the
//! quota-enforced staged flow), registration (managed + from-upload),
//! external registration (provider-bound), and lineage reads.

use athena_core_control::FailureCertainty;
use athena_core_control_service::store::{
    artifacts_write::{
        ArtifactRegistration, ArtifactStorageRegistration, ArtifactUploadOwner,
        ManagedArtifactUpload, UploadSessionCreate,
    },
    PgCoreControlStore, StoreError,
};
use athena_data_plane::StoreRole;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::artifacts_read::{artifact_json, load_artifact_row, ArtifactsReadState};
use crate::auth::{authenticate_human_user, AuthConfig};
use crate::data_plane::{
    presigned_role_internal_delete, presigned_role_internal_get_url, presigned_role_put,
    DataPlaneState,
};
use crate::edition::EditionExtension;

mod delete;
pub(crate) use delete::delete_artifact_in_lab_for_user;

#[cfg(test)]
mod tests;

pub const MODULE_OWNER: &str = "browser artifact writes and lineage";

#[derive(Clone)]
struct ArtifactsWriteState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    data_plane: DataPlaneState,
    public_server_url: String,
}

impl ArtifactsWriteState {
    fn read_state(&self) -> ArtifactsReadState {
        ArtifactsReadState {
            store: self.store.clone(),
            cipher: self.data_plane.credential_cipher(),
        }
    }
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    data_plane: DataPlaneState,
    public_server_url: String,
) -> Router {
    let state = ArtifactsWriteState {
        store,
        auth,
        edition,
        data_plane,
        public_server_url,
    };
    Router::new()
        .route("/api/artifacts/uploads", post(create_upload))
        .route(
            "/api/artifacts/uploads/:upload_id/complete",
            post(complete_upload),
        )
        .route("/api/artifacts/external", post(register_external))
        .route("/api/artifacts", post(register_artifact))
        .with_state(state)
}

fn error_response(status: StatusCode, detail: String) -> Response {
    error_response_with_certainty(status, detail, FailureCertainty::Known)
}

fn store_error_with_certainty(error: StoreError, certainty: FailureCertainty) -> Response {
    crate::ApplicationError::from_store_error_with_certainty(error, certainty).into_response()
}

fn known_store_error(error: StoreError) -> Response {
    crate::ApplicationError::known_from_store_error(error).into_response()
}

fn outcome_unknown_store_error(error: StoreError) -> Response {
    crate::ApplicationError::outcome_unknown_from_store_error(error).into_response()
}

fn dispatched_store_error(error: StoreError) -> Response {
    crate::ApplicationError::from_dispatched_store_mutation(error).into_response()
}

fn error_response_with_certainty(
    status: StatusCode,
    detail: impl Into<String>,
    certainty: FailureCertainty,
) -> Response {
    match certainty {
        FailureCertainty::Known => crate::ApplicationError::known_from_status(status, detail),
        FailureCertainty::Unknown => {
            crate::ApplicationError::outcome_unknown_from_status(status, detail)
        }
    }
    .into_response()
}

async fn authenticate(state: &ArtifactsWriteState, headers: &HeaderMap) -> Result<Uuid, Response> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map(|user| user.user_id)
        .map_err(IntoResponse::into_response)
}

async fn require_lab_access(
    state: &ArtifactsWriteState,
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
    .map_err(known_store_error)
}

async fn serialized(
    state: &ArtifactsWriteState,
    artifact_id: Uuid,
    certainty: FailureCertainty,
) -> Result<Json<Value>, Response> {
    let row = load_artifact_row(state.store.pool(), artifact_id)
        .await
        .map_err(|error| store_error_with_certainty(StoreError::from(error), certainty))?;
    let Some(row) = row else {
        return Err(error_response_with_certainty(
            StatusCode::NOT_FOUND,
            format!("Artifact {artifact_id} not found"),
            certainty,
        ));
    };
    let read_state = state.read_state();
    Ok(Json(artifact_json(&read_state, row).await))
}

fn validate_required_string(
    field: &str,
    value: &str,
    max_length: Option<usize>,
) -> Result<(), String> {
    let length = value.chars().count();
    if length == 0 {
        return Err(format!("{field} must contain at least 1 character"));
    }
    if let Some(max_length) = max_length {
        if length > max_length {
            return Err(format!(
                "{field} must contain at most {max_length} characters"
            ));
        }
    }
    Ok(())
}

fn validate_optional_string(
    field: &str,
    value: Option<&str>,
    max_length: usize,
) -> Result<(), String> {
    if value.is_some_and(|value| value.chars().count() > max_length) {
        return Err(format!(
            "{field} must contain at most {max_length} characters"
        ));
    }
    Ok(())
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagedArtifactFinalizeRequest {
    upload_id: Uuid,
    lab_id: Uuid,
    #[serde(default)]
    run_id: Option<Uuid>,
    #[serde(default)]
    node_id: Option<String>,
    name: String,
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    size_bytes: Option<i64>,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    metadata: Map<String, Value>,
    #[serde(default)]
    code_sha: Option<String>,
}

impl ManagedArtifactFinalizeRequest {
    fn validate(&self) -> Result<(), String> {
        validate_required_string("name", &self.name, Some(255))?;
        validate_optional_string("format", self.format.as_deref(), 32)?;
        validate_optional_string("mime_type", self.mime_type.as_deref(), 255)?;
        validate_optional_string("code_sha", self.code_sha.as_deref(), 40)?;
        if self.size_bytes.is_some_and(|size_bytes| size_bytes < 0) {
            return Err("size_bytes must be greater than or equal to 0".to_string());
        }
        Ok(())
    }

    fn into_registration(
        self,
        created_by: Uuid,
        content_hash: String,
        size_bytes: i64,
        upload: ManagedArtifactUpload,
    ) -> ArtifactRegistration {
        ArtifactRegistration {
            lab_id: self.lab_id,
            run_id: self.run_id,
            node_id: self.node_id,
            producer_attempt_id: None,
            created_by: Some(created_by),
            content_hash: Some(content_hash),
            size_bytes: Some(size_bytes),
            name: self.name,
            format: self.format,
            mime_type: self.mime_type,
            tags: self.tags,
            metadata: Value::Object(self.metadata),
            params_hash: None,
            code_sha: self.code_sha,
            storage: ArtifactStorageRegistration::Managed { upload },
        }
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ExternalArtifactCreate {
    lab_id: Uuid,
    uri: String,
    #[serde(default)]
    run_id: Option<Uuid>,
    #[serde(default)]
    node_id: Option<String>,
    name: String,
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    size_bytes: Option<i64>,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    metadata: Map<String, Value>,
    #[serde(default)]
    content_hash: Option<String>,
    #[serde(default)]
    params_hash: Option<String>,
    #[serde(default)]
    code_sha: Option<String>,
    connection_name: String,
}

impl ExternalArtifactCreate {
    fn validate(&self) -> Result<(), String> {
        validate_required_string("uri", &self.uri, None)?;
        validate_required_string("name", &self.name, Some(255))?;
        validate_required_string("connection_name", &self.connection_name, Some(255))?;
        validate_optional_string("format", self.format.as_deref(), 32)?;
        validate_optional_string("mime_type", self.mime_type.as_deref(), 255)?;
        validate_optional_string("params_hash", self.params_hash.as_deref(), 64)?;
        validate_optional_string("code_sha", self.code_sha.as_deref(), 40)?;
        if let Some(content_hash) = self.content_hash.as_deref() {
            let length = content_hash.chars().count();
            if length != 64 {
                return Err("content_hash must contain exactly 64 characters".to_string());
            }
        }
        if self.size_bytes.is_some_and(|size_bytes| size_bytes < 0) {
            return Err("size_bytes must be greater than or equal to 0".to_string());
        }
        Ok(())
    }

    fn into_registration(self, created_by: Uuid) -> ArtifactRegistration {
        ArtifactRegistration {
            lab_id: self.lab_id,
            run_id: self.run_id,
            node_id: self.node_id,
            producer_attempt_id: None,
            created_by: Some(created_by),
            content_hash: self.content_hash,
            size_bytes: self.size_bytes,
            name: self.name,
            format: self.format,
            mime_type: self.mime_type,
            tags: self.tags,
            metadata: Value::Object(self.metadata),
            params_hash: self.params_hash,
            code_sha: self.code_sha,
            storage: ArtifactStorageRegistration::External {
                external_uri: self.uri,
                connection_name: self.connection_name,
            },
        }
    }
}

/// The shared browser upload preparation (create_managed_upload_session +
/// build_upload_create_response parity).
async fn prepare_managed_upload(
    state: &ArtifactsWriteState,
    lab_id: Uuid,
    team_id: Option<Uuid>,
    user_id: Uuid,
    content_hash: &str,
    size_bytes: i64,
    mime_type: Option<&str>,
) -> Result<Value, Response> {
    let content_hash = content_hash.trim().to_lowercase();
    if !athena_core_control::content_hash::is_content_hash(&content_hash) {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "content_hash must be a 64-character lowercase sha256 hex digest".to_string(),
        ));
    }
    let team_id = team_id.ok_or_else(|| {
        error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Artifact lab is missing its owning team".to_string(),
        )
    })?;
    let storage_policy = state
        .edition
        .limits
        .team_limits(state.store.pool(), team_id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .storage_policy;
    let upload_id = Uuid::new_v4();
    let upload = athena_core_control_service::store::artifacts_write::reserve_upload_session(
        state.store.pool(),
        Some(state.store.authorization()),
        &UploadSessionCreate {
            upload_id,
            lab_id,
            content_hash: content_hash.clone(),
            size_bytes,
            mime_type: mime_type.map(str::to_string),
            owner: ArtifactUploadOwner::User(user_id),
        },
        storage_policy,
    )
    .await
    .map_err(dispatched_store_error)?;
    let staging_key = upload
        .staging_key
        .clone()
        .expect("managed upload reservations always have a staging key");
    let upload_required = upload.status == "pending";
    let data_plane = &state.data_plane;

    let mut response = json!({
        "upload_id": upload.id.to_string(),
        "upload_required": upload_required,
        "upload_url": Value::Null,
        "delivery_kind": "none",
        "upload_headers": {},
        "completion_url": Value::Null,
        "expires_at": Value::Null,
    });
    if upload_required {
        let put = presigned_role_put(
            &data_plane,
            StoreRole::ManagedArtifact,
            &staging_key,
            mime_type,
        )
        .await
        .map_err(|response| {
            error_response_with_certainty(
                response.status(),
                "Artifact URL signing failed after reserving the upload",
                FailureCertainty::Unknown,
            )
        })?;
        response["delivery_kind"] = json!("signed_url");
        response["upload_url"] = json!(put.0);
        response["upload_headers"] = Value::Object(
            put.1
                .into_iter()
                .map(|(name, value)| (name, Value::String(value)))
                .collect(),
        );
        response["expires_at"] = json!(put.2);
        response["completion_url"] = json!(format!(
            "{}/api/artifacts/uploads/{}/complete",
            state.public_server_url, upload.id
        ));
    }
    Ok(response)
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadCreateBody {
    lab_id: Uuid,
    content_hash: String,
    size_bytes: i64,
    #[serde(default)]
    mime_type: Option<String>,
}

impl UploadCreateBody {
    fn validate(&self) -> Result<(), String> {
        if self.size_bytes < 0 {
            return Err("size_bytes must be greater than or equal to 0".to_string());
        }
        validate_optional_string("mime_type", self.mime_type.as_deref(), 255)
    }
}

async fn create_upload(
    State(state): State<ArtifactsWriteState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<UploadCreateBody>,
) -> Result<Response, Response> {
    body.validate()
        .map_err(|detail| error_response(StatusCode::UNPROCESSABLE_ENTITY, detail))?;
    let user_id = authenticate(&state, &headers).await?;
    let team_id = require_lab_access(
        &state,
        body.lab_id,
        user_id,
        athena_core_control::LabAction::ManageArtifacts,
    )
    .await?;
    let response = prepare_managed_upload(
        &state,
        body.lab_id,
        team_id,
        user_id,
        &body.content_hash,
        body.size_bytes,
        body.mime_type.as_deref(),
    )
    .await?;
    Ok((StatusCode::CREATED, Json(response)).into_response())
}

async fn complete_upload(
    State(state): State<ArtifactsWriteState>,
    headers: HeaderMap,
    crate::ApiPath(upload_id): crate::ApiPath<Uuid>,
) -> Result<Response, Response> {
    let user_id = authenticate(&state, &headers).await?;
    let owner = ArtifactUploadOwner::User(user_id);
    let claim = athena_core_control_service::store::artifacts_write::claim_upload_promotion(
        state.store.pool(),
        Some(state.store.authorization()),
        upload_id,
        owner,
    )
    .await
    .map_err(known_store_error)?;
    require_lab_access(
        &state,
        claim.upload.lab_id,
        user_id,
        athena_core_control::LabAction::ManageArtifacts,
    )
    .await?;
    if !claim.promotion_required {
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    crate::compute_actions::validate_staged_upload(
        &state.data_plane,
        &claim.upload.staging_key,
        &claim.upload.expected_content_hash,
        claim.upload.expected_size_bytes,
        claim.upload.mime_type.as_deref(),
        &claim.upload.blob_key,
    )
    .await?;
    athena_core_control_service::store::artifacts_write::complete_upload_promotion(
        state.store.pool(),
        Some(state.store.authorization()),
        upload_id,
        owner,
        claim.claim_id.expect("promotion-required claim has an id"),
    )
    .await
    .map_err(outcome_unknown_store_error)?;
    if let Some(staging_key) = claim.upload.staging_key.as_deref() {
        let data_plane = &state.data_plane;
        if let Ok(delete_url) =
            presigned_role_internal_delete(&data_plane, StoreRole::ManagedArtifact, staging_key)
                .await
        {
            let _ = data_plane
                .managed_http_client()
                .delete(&delete_url)
                .send()
                .await;
        }
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn register_artifact(
    State(state): State<ArtifactsWriteState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<ManagedArtifactFinalizeRequest>,
) -> Result<Response, Response> {
    body.validate()
        .map_err(|detail| error_response(StatusCode::UNPROCESSABLE_ENTITY, detail))?;

    let user_id = authenticate(&state, &headers).await?;
    let upload_id = body.upload_id;
    let row = sqlx::query!(
        "SELECT lab_id, status, expected_content_hash, expected_size_bytes, blob_key \
             FROM artifact_uploads WHERE id = $1 AND owner_kind = 'user'",
        upload_id,
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(|error| known_store_error(StoreError::from(error)))?
    .map(|row| {
        (
            row.lab_id,
            row.status,
            row.expected_content_hash,
            row.expected_size_bytes,
            row.blob_key,
        )
    });
    let Some((lab_id, status, expected_hash, size, blob_key)) = row else {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            format!("ArtifactUpload {upload_id} not found"),
        ));
    };
    if lab_id != body.lab_id {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Managed artifact upload does not match lab".to_string(),
        ));
    }
    require_lab_access(
        &state,
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageArtifacts,
    )
    .await?
    .ok_or_else(|| {
        error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Artifact lab is missing its owning team".to_string(),
        )
    })?;
    if body
        .size_bytes
        .is_some_and(|supplied_size| supplied_size != size)
    {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Managed artifact finalize size does not match verified upload".to_string(),
        ));
    }
    if status == "abandoned" {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Managed artifact upload has expired".to_string(),
        ));
    }
    if !matches!(status.as_str(), "uploaded" | "reused" | "finalized") {
        return Err(error_response(
            StatusCode::CONFLICT,
            "Managed artifact upload is not complete".to_string(),
        ));
    }

    // Verify bytes before first publication. Replays still reach the same
    // transactional owner/provenance validation below without repeating I/O.
    if status != "finalized" {
        let data_plane = &state.data_plane;
        let blob_get = presigned_role_internal_get_url(
            &data_plane,
            StoreRole::ManagedArtifact,
            &blob_key,
            300,
        )
        .await
        .map_err(crate::data_plane::signing_error_response)?;
        let head =
            crate::compute_actions::remote_head_public(data_plane.managed_http_client(), &blob_get)
                .await
                .map_err(|error| error_response(StatusCode::BAD_GATEWAY, error))?;
        if head.is_none() {
            return Err(error_response(
                StatusCode::CONFLICT,
                "Managed artifact bytes are missing".to_string(),
            ));
        }
    }

    let owner = ArtifactUploadOwner::User(user_id);
    let mut tx = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| known_store_error(StoreError::from(error)))?;
    let registration = body.into_registration(
        user_id,
        expected_hash,
        size,
        ManagedArtifactUpload { upload_id, owner },
    );
    let artifact_id = athena_core_control_service::store::artifacts_write::register_artifact_tx(
        &mut tx,
        Some(state.store.authorization()),
        &registration,
    )
    .await
    .map_err(known_store_error)?
    .artifact_id;
    tx.commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let payload = serialized(&state, artifact_id, FailureCertainty::Unknown).await?;
    Ok((StatusCode::CREATED, payload).into_response())
}

async fn register_external(
    State(state): State<ArtifactsWriteState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<ExternalArtifactCreate>,
) -> Result<Response, Response> {
    body.validate()
        .map_err(|detail| error_response(StatusCode::UNPROCESSABLE_ENTITY, detail))?;
    let user_id = authenticate(&state, &headers).await?;
    let lab_id = body.lab_id;
    require_lab_access(
        &state,
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageArtifacts,
    )
    .await?;
    let mut tx = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| known_store_error(StoreError::from(error)))?;
    let registration = body.into_registration(user_id);
    let artifact_id = athena_core_control_service::store::artifacts_write::register_artifact_tx(
        &mut tx,
        Some(state.store.authorization()),
        &registration,
    )
    .await
    .map_err(known_store_error)?
    .artifact_id;
    tx.commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let payload = serialized(&state, artifact_id, FailureCertainty::Unknown).await?;
    Ok((StatusCode::CREATED, payload).into_response())
}

// ---------------------------------------------------------------------------
// The delete pair: preview + delete with tombstoning and blob GC.
// ---------------------------------------------------------------------------

pub fn delete_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    data_plane: DataPlaneState,
    public_server_url: String,
) -> Router {
    let state = ArtifactsWriteState {
        store,
        auth,
        edition,
        data_plane,
        public_server_url,
    };
    Router::new()
        .route(
            "/api/artifacts/:artifact_id/delete-preview",
            get(delete::preview),
        )
        .route(
            "/api/artifacts/:artifact_id",
            axum::routing::delete(delete::delete_artifact),
        )
        .with_state(state)
}

#[cfg(test)]
mod request_contract_tests {
    use super::*;

    fn finalize_payload() -> Value {
        json!({
            "upload_id": "11111111-1111-4111-8111-111111111111",
            "lab_id": "22222222-2222-4222-8222-222222222222",
            "run_id": "33333333-3333-4333-8333-333333333333",
            "node_id": "transform",
            "name": "result.parquet",
            "format": "parquet",
            "mime_type": "application/vnd.apache.parquet",
            "size_bytes": 42,
            "tags": ["canonical", "output"],
            "metadata": {"partition": 3},
            "code_sha": "0123456789012345678901234567890123456789"
        })
    }

    fn external_payload() -> Value {
        json!({
            "lab_id": "22222222-2222-4222-8222-222222222222",
            "uri": "s3://bucket/result.parquet",
            "run_id": "33333333-3333-4333-8333-333333333333",
            "node_id": "publish",
            "name": "result.parquet",
            "format": "parquet",
            "mime_type": "application/vnd.apache.parquet",
            "size_bytes": 42,
            "tags": ["external"],
            "metadata": {"partition": 3},
            "content_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "params_hash": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "code_sha": "0123456789012345678901234567890123456789",
            "connection_name": "warehouse"
        })
    }

    #[test]
    fn finalized_upload_accepts_only_the_canonical_contract() {
        let parsed: ManagedArtifactFinalizeRequest =
            serde_json::from_value(finalize_payload()).expect("canonical payload");
        parsed.validate().expect("canonical bounds");
        assert_eq!(parsed.name, "result.parquet");
        assert_eq!(parsed.tags, ["canonical", "output"]);

        let mut forbidden = finalize_payload();
        forbidden["content_hash"] = json!("a".repeat(64));
        assert!(serde_json::from_value::<ManagedArtifactFinalizeRequest>(forbidden).is_err());
    }

    #[test]
    fn managed_registration_requires_the_finalize_contract() {
        let payload = json!({
            "lab_id": "22222222-2222-4222-8222-222222222222",
            "name": "result.parquet",
            "content_hash": "a".repeat(64),
            "size_bytes": 42
        });
        assert!(serde_json::from_value::<ManagedArtifactFinalizeRequest>(payload).is_err());
    }

    #[test]
    fn finalized_upload_rejects_malformed_fields_instead_of_dropping_them() {
        let mut malformed_uuid = finalize_payload();
        malformed_uuid["run_id"] = json!("not-a-uuid");
        assert!(serde_json::from_value::<ManagedArtifactFinalizeRequest>(malformed_uuid).is_err());

        let mut malformed_tags = finalize_payload();
        malformed_tags["tags"] = json!(["valid", 7]);
        assert!(serde_json::from_value::<ManagedArtifactFinalizeRequest>(malformed_tags).is_err());

        let mut malformed_inputs = finalize_payload();
        malformed_inputs["input_artifact_ids"] = json!(["source-artifact"]);
        assert!(
            serde_json::from_value::<ManagedArtifactFinalizeRequest>(malformed_inputs).is_err()
        );

        let mut malformed_metadata = finalize_payload();
        malformed_metadata["metadata"] = json!(["not", "an", "object"]);
        assert!(
            serde_json::from_value::<ManagedArtifactFinalizeRequest>(malformed_metadata).is_err()
        );
    }

    #[test]
    fn finalized_upload_enforces_pydantic_bounds() {
        let mut empty_name = finalize_payload();
        empty_name["name"] = json!("");
        let empty_name: ManagedArtifactFinalizeRequest =
            serde_json::from_value(empty_name).expect("empty string is structurally valid");
        assert!(empty_name.validate().is_err());

        let mut long_name = finalize_payload();
        long_name["name"] = json!("x".repeat(256));
        let long_name: ManagedArtifactFinalizeRequest =
            serde_json::from_value(long_name).expect("long string is structurally valid");
        assert!(long_name.validate().is_err());

        let mut long_format = finalize_payload();
        long_format["format"] = json!("x".repeat(33));
        let long_format: ManagedArtifactFinalizeRequest =
            serde_json::from_value(long_format).expect("long string is structurally valid");
        assert!(long_format.validate().is_err());

        let mut negative_size = finalize_payload();
        negative_size["size_bytes"] = json!(-1);
        let negative_size: ManagedArtifactFinalizeRequest =
            serde_json::from_value(negative_size).expect("negative integer is structurally valid");
        assert!(negative_size.validate().is_err());
    }

    #[test]
    fn external_registration_accepts_only_the_canonical_contract() {
        let parsed: ExternalArtifactCreate =
            serde_json::from_value(external_payload()).expect("canonical payload");
        parsed.validate().expect("canonical bounds");

        let mut forbidden = external_payload();
        forbidden["upload_id"] = json!("11111111-1111-4111-8111-111111111111");
        assert!(serde_json::from_value::<ExternalArtifactCreate>(forbidden).is_err());

        let mut malformed_uuid = external_payload();
        malformed_uuid["lab_id"] = json!("not-a-uuid");
        assert!(serde_json::from_value::<ExternalArtifactCreate>(malformed_uuid).is_err());

        let mut malformed_metadata = external_payload();
        malformed_metadata["metadata"] = json!(null);
        assert!(serde_json::from_value::<ExternalArtifactCreate>(malformed_metadata).is_err());
    }

    #[test]
    fn external_registration_enforces_pydantic_bounds() {
        let mut negative_size: ExternalArtifactCreate =
            serde_json::from_value(external_payload()).expect("canonical payload");
        negative_size.size_bytes = Some(-1);
        assert!(negative_size.validate().is_err());

        let mut short_hash: ExternalArtifactCreate =
            serde_json::from_value(external_payload()).expect("canonical payload");
        short_hash.content_hash = Some("abc".to_string());
        assert!(short_hash.validate().is_err());

        let mut long_connection: ExternalArtifactCreate =
            serde_json::from_value(external_payload()).expect("canonical payload");
        long_connection.connection_name = "x".repeat(256);
        assert!(long_connection.validate().is_err());
    }

    #[test]
    fn upload_preparation_rejects_negative_size_and_oversized_mime_type() {
        let body = UploadCreateBody {
            lab_id: Uuid::nil(),
            content_hash: "a".repeat(64),
            size_bytes: -1,
            mime_type: None,
        };
        assert!(body.validate().is_err());

        let body = UploadCreateBody {
            size_bytes: 0,
            mime_type: Some("x".repeat(256)),
            ..body
        };
        assert!(body.validate().is_err());
    }
}
