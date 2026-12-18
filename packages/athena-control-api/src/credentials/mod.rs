//! Lab-scoped credential application operations and HTTP/tool adapters. The
//! store domain owns encryption, version rotation, and same-transaction audit
//! rows; shared application operations own admission and response shaping.

use crate::ApplicationError;

use athena_core_control::LabAction;
use athena_core_control_service::{
    crypto::CredentialCipher,
    store::{credentials as creds, PgCoreControlStore, StoreError},
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use serde_json::Value;
use std::sync::Arc;
use uuid::Uuid;

use crate::auth::{authenticate_api_caller, authorize_api_lab_action, AuthConfig};

pub const MODULE_OWNER: &str = "lab credentials: secrets and provider connections";

#[derive(Clone)]
struct CredentialsState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    /// Absent only in isolated router tests that do not install process
    /// configuration. Every running server supplies the required cipher.
    cipher: Option<Arc<CredentialCipher>>,
}

impl CredentialsState {
    fn application(&self) -> CredentialApplication<'_> {
        CredentialApplication {
            store: &self.store,
            cipher: self.cipher.as_deref(),
        }
    }

    fn cipher(&self) -> Result<&CredentialCipher, ApplicationError> {
        require_cipher(self.cipher.as_deref())
    }
}

fn require_cipher(
    cipher: Option<&CredentialCipher>,
) -> Result<&CredentialCipher, ApplicationError> {
    cipher.ok_or_else(|| {
        detail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Server encryption not configured",
        )
    })
}

pub fn public_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    cipher: Option<Arc<CredentialCipher>>,
) -> aide::axum::ApiRouter {
    let state = CredentialsState {
        store,
        auth,
        cipher,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs/:lab_id/credentials",
            aide::axum::routing::get_with(list_credentials, |op| {
                op.id("list_credentials")
                    .tag("Credentials")
                    .summary("List lab credentials")
                    .description("List secret and provider credential metadata configured in a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/credentials/secrets",
            aide::axum::routing::post_with(create_secret, |op| {
                op.id("create_secret_credential")
                    .tag("Credentials")
                    .summary("Create a lab secret")
                    .description("Store a new encrypted secret credential in a lab.")
                    .response::<201, Json<CredentialJson>>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/credentials/providers",
            aide::axum::routing::post_with(create_provider, |op| {
                op.id("create_provider_credential")
                    .tag("Credentials")
                    .summary("Create a lab provider credential")
                    .description("Store a new encrypted external provider credential in a lab.")
                    .response::<201, Json<CredentialJson>>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/credentials/:credential_id",
            aide::axum::routing::get_with(get_credential, |op| {
                op.id("get_credential")
                    .tag("Credentials")
                    .summary("Get a lab credential")
                    .description("Retrieve metadata for one credential in a lab.")
                    .security_requirement("bearerAuth")
            })
            .patch_with(update_credential, |op| {
                op.id("update_credential")
                    .tag("Credentials")
                    .summary("Update a lab credential")
                    .description("Update metadata, active status, or rotate the secret value for a lab credential.")
                    .security_requirement("bearerAuth")
            })
            .delete_with(delete_credential, |op| {
                op.id("delete_credential")
                    .tag("Credentials")
                    .summary("Delete a lab credential")
                    .description("Delete a credential from a lab.")
                    .response::<204, ()>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/audit-log",
            aide::axum::routing::get_with(get_audit_log, |op| {
                op.id("list_lab_audit_log")
                    .tag("Credentials")
                    .summary("List lab credential audit log")
                    .description("List credential audit entries recorded for a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(state)
}

pub fn internal_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    cipher: Option<Arc<CredentialCipher>>,
) -> Router {
    let state = CredentialsState {
        store,
        auth,
        cipher,
    };
    Router::new()
        .route(
            "/api/labs/:lab_id/credentials/secrets/resolve",
            post(resolve_secrets),
        )
        .with_state(state)
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    cipher: Option<Arc<CredentialCipher>>,
) -> Router {
    internal_routes(store.clone(), auth.clone(), cipher.clone())
        .merge(public_api_routes(store, auth, cipher))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct AuditQuery {
    action: Option<String>,
    resource_type: Option<String>,
    #[serde(default)]
    offset: i64,
    #[serde(default = "default_audit_limit")]
    limit: i64,
}

fn default_audit_limit() -> i64 {
    50
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct AuditLogEntry {
    id: Uuid,
    user_id: Option<Uuid>,
    action: String,
    resource_type: String,
    resource_id: String,
    lab_id: Option<Uuid>,
    details: Option<Value>,
    ip_address: Option<String>,
    created_at: String,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct AuditLogResponse {
    entries: Vec<AuditLogEntry>,
    total: usize,
}

/// Lab-member read of the canonical audit rows. Details are stored as JSON
/// text and projected as null when an older malformed row cannot be decoded.
async fn get_audit_log(
    State(state): State<CredentialsState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<AuditQuery>,
    headers: HeaderMap,
) -> Result<Json<AuditLogResponse>, ApplicationError> {
    admit(&state, &headers, lab_id, LabAction::ViewCredentials).await?;
    let offset = query.offset.max(0);
    let limit = query.limit.clamp(1, 200);
    let rows = sqlx::query!(
        "SELECT id, user_id, action, resource_type, resource_id, lab_id,                 details, ip_address, created_at          FROM audit_logs          WHERE lab_id = $1            AND ($2::text IS NULL OR action = $2)            AND ($3::text IS NULL OR resource_type = $3)          ORDER BY created_at DESC OFFSET $4 LIMIT $5",
        lab_id,
        query.action.as_deref(),
        query.resource_type.as_deref(),
        offset,
        limit,
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let entries: Vec<AuditLogEntry> = rows
        .into_iter()
        .map(|row| {
            let details = row
                .details
                .as_deref()
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .filter(Value::is_object);
            AuditLogEntry {
                id: row.id,
                user_id: row.user_id,
                action: row.action,
                resource_type: row.resource_type,
                resource_id: row.resource_id,
                lab_id: row.lab_id,
                details,
                ip_address: row.ip_address,
                created_at: row.created_at.to_rfc3339(),
            }
        })
        .collect();
    let total = entries.len();
    Ok(Json(AuditLogResponse { entries, total }))
}

mod application;
use application::*;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveBody {
    names: Vec<String>,
}

// ---------------------------------------------------------------------------
// Admission + errors
// ---------------------------------------------------------------------------

async fn admit(
    state: &CredentialsState,
    headers: &HeaderMap,
    lab_id: Uuid,
    action: LabAction,
) -> Result<Uuid, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, headers).await?;
    authorize_api_lab_action(&state.store, &principal, lab_id, action).await
}

fn detail(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}

/// Duplicate names and invalid provider configuration are conflicts; failures
/// to decrypt stored secrets are internal errors.
fn credential_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::Forbidden(message) => detail(StatusCode::FORBIDDEN, message),
        StoreError::Conflict(message) => detail(StatusCode::CONFLICT, message),
        StoreError::CredentialDecryption => detail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to decrypt secrets",
        ),
        StoreError::Validation(message) => detail(StatusCode::CONFLICT, message),
        StoreError::NotFound { .. } => detail(StatusCode::NOT_FOUND, "Credential not found"),
        _ => detail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Credential storage operation failed",
        ),
    }
}

fn dispatched_credential_error(error: StoreError) -> ApplicationError {
    let outcome_unknown = matches!(error, StoreError::Internal(_) | StoreError::Database(_));
    let error = credential_error(error);
    if outcome_unknown {
        error.with_certainty(athena_core_control::FailureCertainty::Unknown)
    } else {
        error
    }
}

// HTTP adapters authenticate; the application owns resource authorization.
async fn list_credentials(
    State(state): State<CredentialsState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(query): crate::ApiQuery<ListQuery>,
    headers: HeaderMap,
) -> Result<Json<CredentialList>, ApplicationError> {
    let user_id = admit(&state, &headers, lab_id, LabAction::ViewCredentials).await?;
    state
        .application()
        .list(lab_id, user_id, query)
        .await
        .map(Json)
}

async fn get_credential(
    State(state): State<CredentialsState>,
    crate::ApiPath((lab_id, credential_id)): crate::ApiPath<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<CredentialJson>, ApplicationError> {
    let user_id = admit(&state, &headers, lab_id, LabAction::ViewCredentials).await?;
    state
        .application()
        .get(lab_id, user_id, credential_id)
        .await
        .map(Json)
}

async fn create_secret(
    State(state): State<CredentialsState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
    aide::UseApi(crate::ApiJson(body), _): aide::UseApi<
        crate::ApiJson<Value>,
        Json<CreateSecretBody>,
    >,
) -> Result<(StatusCode, Json<CredentialJson>), ApplicationError> {
    let user_id = admit(&state, &headers, lab_id, LabAction::ManageCredentials).await?;
    let credential = state
        .application()
        .create(lab_id, user_id, CreateCredential::Secret(decode(body)?))
        .await?;
    Ok((StatusCode::CREATED, Json(credential)))
}

async fn create_provider(
    State(state): State<CredentialsState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
    aide::UseApi(crate::ApiJson(body), _): aide::UseApi<
        crate::ApiJson<Value>,
        Json<CreateProviderBody>,
    >,
) -> Result<(StatusCode, Json<CredentialJson>), ApplicationError> {
    let user_id = admit(&state, &headers, lab_id, LabAction::ManageCredentials).await?;
    let credential = state
        .application()
        .create(lab_id, user_id, CreateCredential::Provider(decode(body)?))
        .await?;
    Ok((StatusCode::CREATED, Json(credential)))
}

async fn update_credential(
    State(state): State<CredentialsState>,
    crate::ApiPath((lab_id, credential_id)): crate::ApiPath<(Uuid, Uuid)>,
    headers: HeaderMap,
    aide::UseApi(crate::ApiJson(body), _): aide::UseApi<
        crate::ApiJson<Value>,
        Json<CredentialPatch>,
    >,
) -> Result<Json<CredentialJson>, ApplicationError> {
    let user_id = admit(&state, &headers, lab_id, LabAction::ManageCredentials).await?;
    state
        .application()
        .update(lab_id, user_id, credential_id, decode(body)?)
        .await
        .map(Json)
}

async fn delete_credential(
    State(state): State<CredentialsState>,
    crate::ApiPath((lab_id, credential_id)): crate::ApiPath<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<StatusCode, ApplicationError> {
    let user_id = admit(&state, &headers, lab_id, LabAction::ManageCredentials).await?;
    state
        .application()
        .delete(lab_id, user_id, credential_id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Both agent surfaces arrive with an already authenticated caller and lab.
pub(crate) async fn execute_credential_tool_for_user(
    store: &PgCoreControlStore,
    cipher: Option<&CredentialCipher>,
    lab_id: Uuid,
    user_id: Uuid,
    operation: &str,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let application = CredentialApplication { store, cipher };
    let mut fields = input.as_object().cloned().ok_or_else(|| {
        detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Credential arguments must be an object",
        )
    })?;
    fields.remove("action");
    let credential_id = fields.remove("credential_id");
    let input = Value::Object(fields);
    use crate::tool_application::project;
    match operation {
        "list" => project(application.list(lab_id, user_id, decode(input)?).await?),
        "get" => project(
            application
                .get(
                    lab_id,
                    user_id,
                    decode(credential_id.unwrap_or(Value::Null))?,
                )
                .await?,
        ),
        "create" => project(application.create(lab_id, user_id, decode(input)?).await?),
        "update" => project(
            application
                .update(
                    lab_id,
                    user_id,
                    decode(credential_id.unwrap_or(Value::Null))?,
                    decode(input)?,
                )
                .await?,
        ),
        "delete" => project(
            application
                .delete(
                    lab_id,
                    user_id,
                    decode(credential_id.unwrap_or(Value::Null))?,
                )
                .await?,
        ),
        _ => Err(detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Unsupported credential action",
        )),
    }
}

async fn resolve_secrets(
    State(state): State<CredentialsState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<ResolveBody>,
) -> Result<Json<Value>, ApplicationError> {
    admit(&state, &headers, lab_id, LabAction::ManageCredentials).await?;
    let resolved =
        creds::resolve_secret_values(state.store.pool(), state.cipher()?, lab_id, &body.names)
            .await
            .map_err(resolve_secrets_error)?;
    let secrets: serde_json::Map<String, Value> = resolved
        .into_iter()
        .map(|(name, value)| (name, value.map(Value::String).unwrap_or(Value::Null)))
        .collect();
    Ok(Json(serde_json::json!({ "secrets": secrets })))
}

fn resolve_secrets_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::CredentialDecryption | StoreError::Validation(_) => {
            detail(StatusCode::CONFLICT, "Failed to decrypt secrets")
        }
        other => credential_error(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::FailureCertainty;

    #[test]
    fn decryption_reason_preserves_each_routes_status_and_redaction() {
        for map in [credential_error, dispatched_credential_error] {
            let error = map(StoreError::CredentialDecryption);
            assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(error.failure.message, "Failed to decrypt secrets");
            assert_eq!(error.failure.certainty, FailureCertainty::Known);
        }
        let error = resolve_secrets_error(StoreError::CredentialDecryption);
        assert_eq!(error.status(), StatusCode::CONFLICT);
        assert_eq!(error.failure.message, "Failed to decrypt secrets");
        assert_eq!(error.failure.certainty, FailureCertainty::Known);
    }

    #[test]
    fn credential_classification_does_not_infer_a_reason_from_prose() {
        for message in [
            "failed to decrypt is only a name",
            "invalid provider configuration",
        ] {
            let error = credential_error(StoreError::Validation(message.to_owned()));
            assert_eq!(error.status(), StatusCode::CONFLICT);
        }
        let error = dispatched_credential_error(StoreError::Internal("storage failed".into()));
        assert_eq!(error.failure.certainty, FailureCertainty::Unknown);
    }
}

#[cfg(test)]
mod crud_tests;
