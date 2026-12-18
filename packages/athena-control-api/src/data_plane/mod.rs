//! Internal data-plane presign surface (loopback-only listener).
//!
//! Exposes the `athena-data-plane` signers as internal HTTP commands so
//! trusted internal callers obtain presigned blob URLs without holding storage
//! credentials themselves:
//!
//!   POST /v1/data-plane/presign-get  {role, key, expires_in_seconds, response_content_type?}
//!   POST /v1/data-plane/presign-put  {role, key, expires_in_seconds, content_type?}
//!   POST /v1/data-plane/presign-delete  {role, key}
//!
//! `role` is `managed_artifact` | `code_bundle`; `key` is the FULL object key
//! (callers derive it via the shared key-derivation rules; the store prefix
//! is applied here from config, matching `BlobStore._make_key`). GCS uses a
//! either a local service-account key file or keyless IAM Credentials signing
//! through the GKE metadata server.

use crate::ApplicationError;
use athena_data_plane::artifact_access::ArtifactDirectAccess;
use athena_data_plane::{
    gcs::{BlobSigner, GcsSigningRequest, GcsUrlBuilder, KeyFileSigner},
    BlobStoreConfig, GcsSigningConfig, S3Signer, SigningError, StoreRole,
};
use aws_config::default_provider::credentials::DefaultCredentialsChain;
use aws_credential_types::provider::ProvideCredentials;
use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};

pub const MODULE_OWNER: &str = "internal data-plane presign commands";

mod gcs_iam;
pub(crate) mod http_error;

#[cfg(test)]
mod http_tests;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PresignGetRequest {
    role: String,
    key: String,
    expires_in_seconds: u64,
    response_content_type: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PresignPutRequest {
    role: String,
    key: String,
    expires_in_seconds: u64,
    content_type: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PresignDeleteRequest {
    role: String,
    key: String,
}

#[derive(Debug, Serialize)]
struct PresignResponse {
    url: String,
    headers: Vec<(String, String)>,
    expires_at: String,
}

#[derive(Clone)]
enum StoreSnapshot {
    Configured(BlobStoreConfig),
    Unavailable(SigningError),
}

impl StoreSnapshot {
    fn resolve(role: StoreRole, lookup: &dyn Fn(&str) -> Option<String>) -> Self {
        let provider_name = match role {
            StoreRole::ManagedArtifact => "MANAGED_ARTIFACT_STORE_PROVIDER",
            StoreRole::CodeBundle | StoreRole::InspectorBundle => "CODE_BUNDLE_STORE_PROVIDER",
        };
        let provider_declared = lookup(provider_name).is_some_and(|value| !value.trim().is_empty());
        match BlobStoreConfig::resolve(role, lookup) {
            Ok(config) => Self::Configured(config),
            Err(SigningError::Config(message)) if !provider_declared => {
                Self::Unavailable(SigningError::Invalid(message))
            }
            Err(error) => Self::Unavailable(error),
        }
    }

    fn configured(&self) -> bool {
        matches!(self, Self::Configured(_))
    }
}

#[derive(Clone)]
pub struct DataPlaneState {
    values: Arc<HashMap<String, String>>,
    managed_store: StoreSnapshot,
    code_bundle_store: StoreSnapshot,
    managed_upload_url_expiry: std::time::Duration,
    artifact_download_url_expiry: std::time::Duration,
    credential_cipher: Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
    aws_credentials_provider: Arc<tokio::sync::OnceCell<DefaultCredentialsChain>>,
    gcs_iam_signer: Arc<tokio::sync::OnceCell<gcs_iam::GcsIamSigner>>,
    allow_ambient_aws_credentials: bool,
    managed_http_client: reqwest::Client,
    managed_bulk_http_client: reqwest::Client,
}

impl DataPlaneState {
    pub(crate) fn managed_http_client(&self) -> &reqwest::Client {
        &self.managed_http_client
    }

    /// Bulk validation may outlast the control-request deadline while bytes
    /// keep arriving. Connection and read-stall deadlines still apply.
    pub(crate) fn managed_bulk_http_client(&self) -> &reqwest::Client {
        &self.managed_bulk_http_client
    }

    pub(crate) fn credential_cipher(
        &self,
    ) -> Option<Arc<athena_core_control_service::crypto::CredentialCipher>> {
        self.credential_cipher.clone()
    }

    pub fn from_core_config(config: &crate::config::CoreConfig) -> Result<Self, String> {
        let values = config.storage.ambient_aws_credentials.clone();
        let managed_store = StoreSnapshot::Configured(config.storage.managed_store.clone());
        let code_bundle_store = match &config.storage.code_bundle_store {
            Some(store) => StoreSnapshot::Configured(store.clone()),
            None => StoreSnapshot::Unavailable(SigningError::Invalid(
                "CODE_BUNDLE_STORE_PROVIDER must be explicitly set.".into(),
            )),
        };
        Ok(Self {
            values,
            managed_store,
            code_bundle_store,
            managed_upload_url_expiry: config.runtime.managed_artifact_upload_url_expiry,
            artifact_download_url_expiry: config.runtime.artifact_download_url_expiry,
            credential_cipher: Some(config.credential_cipher.clone()),
            aws_credentials_provider: Arc::default(),
            gcs_iam_signer: Arc::default(),
            allow_ambient_aws_credentials: true,
            managed_http_client: managed_http_client(Some(std::time::Duration::from_secs(30))),
            managed_bulk_http_client: managed_http_client(None),
        })
    }

    pub fn from_pairs(pairs: Vec<(String, String)>) -> Self {
        let values: Arc<HashMap<String, String>> = Arc::new(pairs.into_iter().collect());
        let lookup = |name: &str| {
            values
                .get(name)
                .cloned()
                .or_else(|| crate::config::defaults::lookup(name).map(str::to_owned))
        };
        let runtime = crate::config::RuntimeConfig::from_values(&values)
            .expect("data-plane runtime configuration must be valid");
        Self {
            managed_store: StoreSnapshot::resolve(StoreRole::ManagedArtifact, &lookup),
            code_bundle_store: StoreSnapshot::resolve(StoreRole::CodeBundle, &lookup),
            managed_upload_url_expiry: runtime.managed_artifact_upload_url_expiry,
            artifact_download_url_expiry: runtime.artifact_download_url_expiry,
            credential_cipher: None,
            values,
            aws_credentials_provider: Arc::default(),
            gcs_iam_signer: Arc::default(),
            allow_ambient_aws_credentials: false,
            managed_http_client: managed_http_client(Some(std::time::Duration::from_secs(30))),
            managed_bulk_http_client: managed_http_client(None),
        }
    }

    fn resolve(&self, role: StoreRole) -> Result<BlobStoreConfig, SigningError> {
        let store = match role {
            StoreRole::ManagedArtifact => &self.managed_store,
            StoreRole::CodeBundle | StoreRole::InspectorBundle => &self.code_bundle_store,
        };
        match store {
            StoreSnapshot::Configured(config) => Ok(config.clone()),
            StoreSnapshot::Unavailable(error) => Err(error.clone()),
        }
    }

    fn env_value(&self, name: &str) -> Option<String> {
        self.values
            .get(name)
            .cloned()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    }
}

impl Default for DataPlaneState {
    fn default() -> Self {
        Self::from_pairs(Vec::new())
    }
}

// Storage owns both request policies: control operations have a total deadline;
// bulk reads can continue while making progress. Neither client retries writes.
fn managed_http_client(total_timeout: Option<std::time::Duration>) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(5))
        .read_timeout(std::time::Duration::from_secs(30));
    if let Some(timeout) = total_timeout {
        builder = builder.timeout(timeout);
    }
    builder
        .build()
        .expect("managed storage HTTP client configuration is valid")
}

pub(crate) fn managed_upload_url_expires_seconds(state: &DataPlaneState) -> u64 {
    state.managed_upload_url_expiry.as_secs()
}

pub(crate) fn artifact_download_url_expires_seconds(state: &DataPlaneState) -> u64 {
    state.artifact_download_url_expiry.as_secs()
}

pub fn routes(state: DataPlaneState) -> Router {
    Router::new()
        .route("/v1/data-plane/presign-get", post(presign_get))
        .route("/v1/data-plane/presign-put", post(presign_put))
        .route("/v1/data-plane/presign-delete", post(presign_delete))
        .with_state(state)
}

/// Internal artifact-access command surface: resolves an artifact's direct
/// browser access (capability + signed URL) with the Rust classification
/// core, the credentials domain for provider payloads, and the deployment
/// blob store for the managed branch.
pub fn artifact_access_routes(
    store: athena_core_control_service::store::PgCoreControlStore,
    state: DataPlaneState,
) -> Router {
    let cipher = state.credential_cipher.clone();
    let access_state = ArtifactAccessState {
        store,
        data_plane: state,
        cipher,
    };
    Router::new()
        .route(
            "/v1/data-plane/artifacts/:artifact_id/access",
            post(resolve_artifact_access),
        )
        .with_state(access_state)
}

#[derive(Clone)]
struct ArtifactAccessState {
    store: athena_core_control_service::store::PgCoreControlStore,
    data_plane: DataPlaneState,
    cipher: Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArtifactAccessRequest {
    expires_in: i64,
}

#[derive(Clone, Copy)]
enum ArtifactAccessScope {
    Public,
    Worker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArtifactTransferAudience {
    Public,
    Runner,
}

// Transfer audience selects only the network origin embedded in a signed URL.
// Artifact authorization is enforced independently through ArtifactAccessScope.
pub(crate) async fn presigned_managed_transfer_put(
    state: &DataPlaneState,
    key: &str,
    content_type: Option<&str>,
    audience: ArtifactTransferAudience,
) -> Result<(String, Vec<(String, String)>, String), Response> {
    match audience {
        ArtifactTransferAudience::Public => {
            signing::presigned_role_put(state, StoreRole::ManagedArtifact, key, content_type).await
        }
        ArtifactTransferAudience::Runner => {
            signing::presigned_managed_runner_put(state, key, content_type).await
        }
    }
}

pub(crate) async fn presigned_managed_transfer_get_url(
    state: &DataPlaneState,
    key: &str,
    expires_in_seconds: u64,
    audience: ArtifactTransferAudience,
) -> Result<String, Response> {
    match audience {
        ArtifactTransferAudience::Public => {
            signing::presigned_role_get_url(
                state,
                StoreRole::ManagedArtifact,
                key,
                expires_in_seconds,
            )
            .await
        }
        ArtifactTransferAudience::Runner => {
            signing::presigned_managed_runner_get_url(state, key, expires_in_seconds).await
        }
    }
}

fn scope_accepts_source(scope: ArtifactAccessScope, source_kind: &str) -> bool {
    !matches!(scope, ArtifactAccessScope::Worker)
        || source_kind == athena_data_plane::artifact_access::MANAGED_ARTIFACT_SOURCE
}

async fn resolve_artifact_access(
    State(state): State<ArtifactAccessState>,
    crate::ApiPath(artifact_id): crate::ApiPath<uuid::Uuid>,
    crate::ApiJson(request): crate::ApiJson<ArtifactAccessRequest>,
) -> Response {
    resolve_artifact_access_for(
        &state,
        artifact_id,
        request.expires_in,
        ArtifactAccessScope::Public,
        ArtifactTransferAudience::Public,
        None,
    )
    .await
    .map(artifact_access_json)
    .into_response()
}

fn artifact_access_json(access: ArtifactDirectAccess) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "delivery_kind": access.delivery_kind,
        "access_url": access.access_url,
        "expires_at": access.expires_at.to_rfc3339(),
        "data_access_kind": access.data_access_kind,
        "data_access_reason": access.data_access_reason,
    }))
}

#[derive(Clone)]
struct ArtifactTransportRouteState {
    access: ArtifactAccessState,
    auth: crate::auth::AuthConfig,
}

/// Browser and daemon artifact transport routes: the data descriptor and the
/// daemon-internal hydration download.
pub fn artifact_transport_routes(
    store: athena_core_control_service::store::PgCoreControlStore,
    state: DataPlaneState,
    auth: crate::auth::AuthConfig,
) -> Router {
    let cipher = state.credential_cipher.clone();
    let route_state = ArtifactTransportRouteState {
        access: ArtifactAccessState {
            store,
            data_plane: state,
            cipher,
        },
        auth,
    };
    Router::new()
        .route(
            "/api/artifacts/:artifact_id/data",
            axum::routing::get(get_artifact_data),
        )
        .route(
            "/api/artifacts/:artifact_id/download",
            axum::routing::get(download_artifact),
        )
        .with_state(route_state)
}

#[derive(serde::Deserialize)]
struct ArtifactDataQuery {
    #[serde(default = "default_data_expires")]
    expires_in: i64,
    #[serde(default)]
    download: bool,
}

fn default_data_expires() -> i64 {
    3600
}

fn artifact_download_content_disposition(name: &str) -> String {
    let safe_name: String = name
        .chars()
        .map(|character| match character {
            '/' | '\\' => '_',
            character if character.is_control() => '_',
            character => character,
        })
        .collect();
    let safe_name = if safe_name.trim().is_empty() {
        "artifact"
    } else {
        safe_name.as_str()
    };
    let ascii_fallback: String = safe_name
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, ' ' | '.' | '_' | '-') {
                character
            } else {
                '_'
            }
        })
        .collect();
    let encoded_name = safe_name.as_bytes().iter().fold(
        String::with_capacity(safe_name.len()),
        |mut encoded, byte| {
            use std::fmt::Write as _;
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                encoded.push(char::from(*byte));
            } else {
                let _ = write!(encoded, "%{byte:02X}");
            }
            encoded
        },
    );
    format!("attachment; filename=\"{ascii_fallback}\"; filename*=UTF-8''{encoded_name}")
}

async fn artifact_download_meta(
    pool: &sqlx::PgPool,
    artifact_id: uuid::Uuid,
) -> Result<Option<(uuid::Uuid, String)>, Response> {
    sqlx::query!(
        "SELECT lab_id, name FROM artifacts WHERE id = $1",
        artifact_id,
    )
    .fetch_optional(pool)
    .await
    .map(|row| row.map(|row| (row.lab_id, row.name)))
    .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()))
}

async fn get_artifact_data(
    State(state): State<ArtifactTransportRouteState>,
    crate::ApiPath(artifact_id): crate::ApiPath<uuid::Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<ArtifactDataQuery>,
    headers: axum::http::HeaderMap,
) -> Response {
    // Browser auth + lab membership on the artifact's lab.
    let user = match crate::auth::authenticate_human_user(
        state.access.store.pool(),
        &state.auth,
        &headers,
    )
    .await
    {
        Ok(user) => user,
        Err(error) => return error.into_response(),
    };
    let meta = match sqlx::query!(
        "SELECT lab_id, content_hash, size_bytes FROM artifacts WHERE id = $1",
        artifact_id,
    )
    .fetch_optional(state.access.store.pool())
    .await
    {
        Ok(meta) => meta.map(|row| (row.lab_id, row.content_hash, row.size_bytes)),
        Err(error) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    };
    let Some((lab_id, content_hash, size_bytes)) = meta else {
        return error_response(StatusCode::NOT_FOUND, "Artifact not found");
    };
    if let Err(response) = require_lab_member(&state.access.store, lab_id, user.user_id).await {
        return response;
    }
    let expires_in = query.expires_in.clamp(60, 3600);
    let content_disposition = if query.download {
        let Some((_, name)) =
            (match artifact_download_meta(state.access.store.pool(), artifact_id).await {
                Ok(meta) => meta,
                Err(response) => return response,
            })
        else {
            return error_response(StatusCode::NOT_FOUND, "Artifact not found");
        };
        Some(artifact_download_content_disposition(&name))
    } else {
        None
    };
    let access = match resolve_artifact_access_for(
        &state.access,
        artifact_id,
        expires_in,
        ArtifactAccessScope::Public,
        ArtifactTransferAudience::Public,
        content_disposition.as_deref(),
    )
    .await
    {
        Ok(access) => access,
        Err(error) => return error.into_response(),
    };
    Json(ArtifactDataDescriptor::new(
        artifact_id,
        content_hash,
        size_bytes,
        access,
    ))
    .into_response()
}

async fn download_artifact(
    State(state): State<ArtifactTransportRouteState>,
    crate::ApiPath(artifact_id): crate::ApiPath<uuid::Uuid>,
    headers: axum::http::HeaderMap,
) -> Response {
    let principal = match crate::auth::authenticate_compute_endpoint_principal(
        &state.access.store,
        &state.auth,
        &headers,
    )
    .await
    {
        Ok(principal) => principal,
        Err(error) => {
            return error_response(StatusCode::UNAUTHORIZED, &error.message().to_string())
        }
    };
    let meta = match artifact_download_meta(state.access.store.pool(), artifact_id).await {
        Ok(meta) => meta,
        Err(response) => return response,
    };
    let Some((lab_id, name)) = meta else {
        return error_response(StatusCode::NOT_FOUND, "Artifact not found");
    };
    if principal.lab_id != lab_id {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "compute endpoint is not authorized for this lab",
        );
    }
    let content_disposition = artifact_download_content_disposition(&name);
    let access = match resolve_artifact_access_for(
        &state.access,
        artifact_id,
        artifact_download_url_expires_seconds(&state.access.data_plane) as i64,
        ArtifactAccessScope::Public,
        ArtifactTransferAudience::Public,
        Some(&content_disposition),
    )
    .await
    {
        Ok(access) => access,
        Err(error) => return error.into_response(),
    };
    let url = access.access_url;
    let mut redirect = axum::response::Redirect::temporary(&url).into_response();
    redirect.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    redirect
}

async fn require_lab_member(
    store: &athena_core_control_service::store::PgCoreControlStore,
    lab_id: uuid::Uuid,
    user_id: uuid::Uuid,
) -> Result<(), Response> {
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewArtifacts,
    )
    .await
    .map_err(|error| match error {
        athena_core_control_service::store::StoreError::Forbidden(message) => {
            error_response(StatusCode::FORBIDDEN, &message)
        }
        other => error_response(StatusCode::INTERNAL_SERVER_ERROR, &other.to_string()),
    })?;
    Ok(())
}

/// Resolve the signed artifact URL for a caller that has already authorized
/// access to the artifact. The returned URL is a short-lived data-plane
/// capability, never a provider credential.
pub(crate) async fn artifact_direct_access_url(
    store: athena_core_control_service::store::PgCoreControlStore,
    data_plane: DataPlaneState,
    artifact_id: uuid::Uuid,
    expires_in: i64,
    transfer_audience: ArtifactTransferAudience,
) -> Result<String, ApplicationError> {
    let cipher = data_plane.credential_cipher.clone();
    let access = ArtifactAccessState {
        store,
        data_plane,
        cipher,
    };
    let access = resolve_artifact_access_for(
        &access,
        artifact_id,
        expires_in,
        ArtifactAccessScope::Worker,
        transfer_audience,
        None,
    )
    .await?;
    validated_http_access_url(access.access_url)
}

fn validated_http_access_url(access_url: String) -> Result<String, ApplicationError> {
    let parsed = url::Url::parse(&access_url).map_err(|_| {
        ApplicationError::known_from_status(
            StatusCode::INTERNAL_SERVER_ERROR,
            "artifact signing returned an invalid access URL",
        )
    })?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(ApplicationError::known_from_status(
            StatusCode::INTERNAL_SERVER_ERROR,
            "artifact signing returned an invalid access URL",
        ));
    }
    Ok(parsed.into())
}

/// The artifact data descriptor for a caller that has already performed its
/// own authorization (e.g. the inspector session-scope check). Builds the
/// configured data-plane resource, resolves the presigned access, and wraps it in the
/// same descriptor get_artifact_data returns. Caller owns auth; this owns only
/// the descriptor generation.
pub(crate) async fn artifact_data_descriptor(
    store: athena_core_control_service::store::PgCoreControlStore,
    data_plane: DataPlaneState,
    artifact_id: uuid::Uuid,
    expires_in: i64,
) -> Result<ArtifactDataDescriptor, ApplicationError> {
    let cipher = data_plane.credential_cipher.clone();
    let meta = match sqlx::query!(
        "SELECT content_hash, size_bytes FROM artifacts WHERE id = $1",
        artifact_id,
    )
    .fetch_optional(store.pool())
    .await
    {
        Ok(meta) => meta.map(|row| (row.content_hash, row.size_bytes)),
        Err(error) => {
            return Err(ApplicationError::known_from_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                error.to_string(),
            ))
        }
    };
    let Some((content_hash, size_bytes)) = meta else {
        return Err(ApplicationError::known_from_status(
            StatusCode::NOT_FOUND,
            "Artifact not found",
        ));
    };
    let access = ArtifactAccessState {
        store,
        data_plane,
        cipher,
    };
    let direct = resolve_artifact_access_for(
        &access,
        artifact_id,
        expires_in.clamp(60, 3600),
        ArtifactAccessScope::Public,
        ArtifactTransferAudience::Public,
        None,
    )
    .await?;
    Ok(ArtifactDataDescriptor::new(
        artifact_id,
        content_hash,
        size_bytes,
        direct,
    ))
}

#[derive(Serialize)]
pub(crate) struct ArtifactDataDescriptor {
    artifact_id: uuid::Uuid,
    delivery_kind: &'static str,
    access_url: String,
    expires_at: String,
    content_hash: Option<String>,
    size_bytes: Option<i64>,
}

impl ArtifactDataDescriptor {
    fn new(
        artifact_id: uuid::Uuid,
        content_hash: Option<String>,
        size_bytes: Option<i64>,
        access: ArtifactDirectAccess,
    ) -> Self {
        Self {
            artifact_id,
            delivery_kind: access.delivery_kind,
            access_url: access.access_url,
            expires_at: access.expires_at.to_rfc3339(),
            content_hash,
            size_bytes,
        }
    }
}

async fn resolve_artifact_access_for(
    state: &ArtifactAccessState,
    artifact_id: uuid::Uuid,
    expires_in: i64,
    access_scope: ArtifactAccessScope,
    transfer_audience: ArtifactTransferAudience,
    response_content_disposition: Option<&str>,
) -> Result<ArtifactDirectAccess, ApplicationError> {
    let request = ArtifactAccessRequest { expires_in };
    use athena_core_control_service::store::credentials as creds;
    use athena_data_plane::artifact_access as access;

    let row = match sqlx::query!(
        "SELECT source_kind, content_hash, external_uri, mime_type, lab_id,                 provider_connection_id          FROM artifacts WHERE id = $1",
        artifact_id,
    )
    .fetch_optional(state.store.pool())
    .await
    {
        Ok(row) => row.map(|row| {
            (
                row.source_kind,
                row.content_hash,
                row.external_uri,
                row.mime_type,
                row.lab_id,
                row.provider_connection_id,
            )
        }),
        Err(error) => {
            return Err(ApplicationError::known_from_status(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
        }
    };
    let Some((source_kind, content_hash, external_uri, mime_type, lab_id, provider_id)) = row
    else {
        return Err(ApplicationError::known_from_status(
            StatusCode::NOT_FOUND,
            "Artifact not found",
        ));
    };

    // Actions consume only Athena-managed immutable bytes. Public/browser
    // artifact access may independently mint provider capabilities, but that
    // is not part of the action data plane and must not be inherited through
    // this shared resolver.
    if !scope_accepts_source(access_scope, &source_kind) {
        return Err(access_error(
            StatusCode::CONFLICT,
            "artifact_reference_only",
            "External artifacts are reference-only for action execution.",
        ));
    }

    // Provider payload via the credentials domain (decrypt failures degrade
    // to reference-only capability).
    let provider = match (provider_id, &state.cipher) {
        (Some(provider_id), Some(cipher)) => {
            match creds::resolve_lab_provider_active_payload(
                state.store.pool(),
                cipher,
                lab_id,
                provider_id,
            )
            .await
            {
                Ok(Some((connection, payload))) => Some(access::ProviderAccessInputs {
                    provider_type: connection.provider_type,
                    config: connection
                        .config_json
                        .unwrap_or_else(|| serde_json::json!({})),
                    payload,
                }),
                _ => None,
            }
        }
        _ => None,
    };
    let inputs = access::ArtifactAccessInputs {
        source_kind: source_kind.clone(),
        content_hash: content_hash.clone(),
        external_uri,
        mime_type: mime_type.clone(),
        provider,
    };
    let capability = access::describe_artifact_access(&inputs);
    let expires_in = access::clamp_expires_in(request.expires_in);
    let now = Utc::now();

    if source_kind == access::MANAGED_ARTIFACT_SOURCE {
        let Some(content_hash) = content_hash.filter(|hash| !hash.is_empty()) else {
            return Err(access_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "artifact_signing_unavailable",
                "Managed artifact is missing a verified content hash.",
            ));
        };
        let config = match state.data_plane.resolve(StoreRole::ManagedArtifact) {
            Ok(config) => config,
            Err(_) => {
                return Err(access_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "artifact_signing_unavailable",
                    "Managed artifact signing is not configured.",
                ))
            }
        };
        let key = config.make_object_key(&athena_data_plane::managed_blob_key(
            &lab_id.to_string(),
            &content_hash,
        ));
        let url = match &config {
            BlobStoreConfig::S3 { .. } => s3_signer_for(
                &state.data_plane,
                &config,
                match transfer_audience {
                    ArtifactTransferAudience::Public => SignedUrlAudience::Public,
                    ArtifactTransferAudience::Runner => SignedUrlAudience::Runner,
                },
            )
            .await
            .ok()
            .and_then(|signer| {
                signer
                    .presign_get_with_response_headers(
                        &key,
                        expires_in,
                        mime_type.as_deref(),
                        response_content_disposition,
                        now,
                    )
                    .ok()
                    .map(|presigned| presigned.url)
            }),
            BlobStoreConfig::Gcs { .. } => gcs_presign_get_with_response_headers(
                &state.data_plane,
                &config,
                &key,
                expires_in,
                mime_type.as_deref(),
                response_content_disposition,
                now,
            )
            .await
            .ok(),
        };
        let Some(url) = url else {
            return Err(access_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "artifact_signing_unavailable",
                "Managed artifact signing is not configured.",
            ));
        };
        return Ok(ArtifactDirectAccess {
            delivery_kind: access::DELIVERY_KIND_SIGNED_URL,
            access_url: url,
            expires_at: now + chrono::Duration::seconds(expires_in as i64),
            data_access_kind: capability.data_access_kind,
            data_access_reason: capability.data_access_reason,
        });
    }

    access::resolve_external_direct_access_with_disposition(
        &inputs,
        request.expires_in,
        response_content_disposition,
        now,
    )
    .map_err(|error| {
        access_error(
            StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            error.error_code(),
            &error.to_string(),
        )
    })
}

fn access_error(status: StatusCode, error_code: &str, message: &str) -> ApplicationError {
    let mut error = crate::ApplicationError::known_from_status(status, message);
    error.failure.code = error_code.to_owned();
    error
}

mod signing;
pub use signing::validate_durable_storage;
use signing::{
    error_response, gcs_presign_get_with_response_headers, presign_delete, presign_get,
    presign_put, s3_signer_for, SignedUrlAudience,
};
pub(crate) use signing::{
    presigned_managed_copy, presigned_managed_delete, presigned_managed_get_url,
    presigned_managed_internal_get_url, presigned_managed_internal_put, presigned_role_copy,
    presigned_role_create, presigned_role_get_url, presigned_role_internal_delete,
    presigned_role_internal_get_url, presigned_role_put, signing_error_response,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_scope_accepts_only_managed_artifact_bytes() {
        assert!(scope_accepts_source(
            ArtifactAccessScope::Worker,
            athena_data_plane::artifact_access::MANAGED_ARTIFACT_SOURCE,
        ));
        assert!(!scope_accepts_source(
            ArtifactAccessScope::Worker,
            athena_data_plane::artifact_access::EXTERNAL_S3_SOURCE,
        ));
        assert!(!scope_accepts_source(
            ArtifactAccessScope::Worker,
            athena_data_plane::artifact_access::EXTERNAL_GCS_SOURCE,
        ));
        assert!(scope_accepts_source(
            ArtifactAccessScope::Public,
            athena_data_plane::artifact_access::EXTERNAL_S3_SOURCE,
        ));
    }

    #[test]
    fn download_disposition_is_safe_and_preserves_unicode_filename() {
        assert_eq!(
            artifact_download_content_disposition("../résumé\n.json"),
            "attachment; filename=\".._r_sum__.json\"; filename*=UTF-8''.._r%C3%A9sum%C3%A9_.json"
        );
        assert_eq!(
            artifact_download_content_disposition(" "),
            "attachment; filename=\"artifact\"; filename*=UTF-8''artifact"
        );
    }
}
