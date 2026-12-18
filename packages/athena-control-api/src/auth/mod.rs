pub mod agent_repl;
pub mod compute_endpoint;
pub(crate) mod mcp_repl;

// Unverified claims select the decoder only. The selected decoder must verify the token.
fn has_jwt_kind(token: &str, expected: &str) -> bool {
    let mut parts = token.split('.');
    let (Some(_header), Some(payload), Some(_sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    let Ok(bytes) = URL_SAFE_NO_PAD.decode(payload) else {
        return false;
    };
    #[derive(serde::Deserialize)]
    struct KindPeek {
        kind: Option<String>,
    }
    serde_json::from_slice::<KindPeek>(&bytes)
        .ok()
        .and_then(|peek| peek.kind)
        .is_some_and(|kind| kind == expected)
}

pub use agent_repl::{
    authenticate_agent_repl_jwt, enforce_managed_agent_lab_action, issue_agent_repl_jwt,
    verify_agent_repl_jwt, AgentReplJwtClaims, ManagedAgentCaller, AGENT_REPL_TOKEN_KIND,
};
pub use compute_endpoint::{
    authenticate_compute_endpoint_principal, authenticate_compute_endpoint_token,
    ComputeEndpointPrincipal,
};

use crate::ApplicationError;

use axum::{
    http::{header::AUTHORIZATION, HeaderMap},
    response::{IntoResponse, Response},
};
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

pub const MODULE_OWNER: &str = "auth, users, teams, labs, and daemon runtime credentials";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthConfig {
    pub secret_key: String,
    pub algorithm: Algorithm,
    pub secure_cookies: bool,
    pub access_token_expire_minutes: i64,
    pub refresh_token_expire_minutes: i64,
    pub refresh_token_grace_period_seconds: i64,
    pub compute_endpoint_access_token_expire_minutes: i64,
    pub compute_endpoint_refresh_token_expire_minutes: i64,
    pub compute_endpoint_refresh_token_grace_period_seconds: i64,
    pub local_password_enabled: bool,
    pub email_verification_required: bool,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self::try_from_lookup(&|_| None, false).expect("embedded auth defaults must be valid")
    }
}

impl AuthConfig {
    pub fn try_from_lookup(
        get: &dyn Fn(&str) -> Option<String>,
        secure_cookies: bool,
    ) -> Result<Self, String> {
        let secret_key = get("ATHENA_CONTROL_API_SECRET_KEY")
            .unwrap_or_else(|| crate::config::defaults::value("ATHENA_CONTROL_API_SECRET_KEY"));
        if secret_key.trim().is_empty() {
            return Err("ATHENA_CONTROL_API_SECRET_KEY must not be blank".to_string());
        }
        let raw_algorithm = get("ATHENA_CONTROL_API_JWT_ALGORITHM")
            .unwrap_or_else(|| crate::config::defaults::value("ATHENA_CONTROL_API_JWT_ALGORITHM"));
        let algorithm = jwt_algorithm(raw_algorithm.trim()).ok_or_else(|| {
            format!(
                "ATHENA_CONTROL_API_JWT_ALGORITHM must be HS256, HS384, or HS512 (got '{raw_algorithm}')"
            )
        })?;
        let local_password_enabled = bool_setting(get, "ATHENA_AUTH_LOCAL_PASSWORD_ENABLED")?;
        let skip_email_verification = bool_setting(get, "SKIP_EMAIL_VERIFICATION")?;
        let email_verification_required = !skip_email_verification;
        Ok(Self {
            secret_key,
            algorithm,
            secure_cookies,
            access_token_expire_minutes: duration_setting(
                get,
                "ATHENA_CONTROL_API_ACCESS_TOKEN_EXPIRE_MINUTES",
                false,
            )?,
            refresh_token_expire_minutes: duration_setting(
                get,
                "ATHENA_CONTROL_API_REFRESH_TOKEN_EXPIRE_MINUTES",
                false,
            )?,
            refresh_token_grace_period_seconds: duration_setting(
                get,
                "ATHENA_CONTROL_API_REFRESH_TOKEN_GRACE_PERIOD_SECONDS",
                true,
            )?,
            compute_endpoint_access_token_expire_minutes: duration_setting(
                get,
                "ATHENA_CONTROL_API_COMPUTE_ENDPOINT_ACCESS_TOKEN_EXPIRE_MINUTES",
                false,
            )?,
            compute_endpoint_refresh_token_expire_minutes: duration_setting(
                get,
                "ATHENA_CONTROL_API_COMPUTE_ENDPOINT_REFRESH_TOKEN_EXPIRE_MINUTES",
                false,
            )?,
            compute_endpoint_refresh_token_grace_period_seconds: duration_setting(
                get,
                "ATHENA_CONTROL_API_COMPUTE_ENDPOINT_REFRESH_TOKEN_GRACE_PERIOD_SECONDS",
                true,
            )?,
            local_password_enabled,
            email_verification_required,
        })
    }

    /// Sign an Athena-owned JWT with the process configuration captured at
    /// application construction. Callers must not choose their own key or
    /// algorithm; every Athena token family shares this codec.
    pub(crate) fn encode_token<T: Serialize>(
        &self,
        claims: &T,
    ) -> Result<String, jsonwebtoken::errors::Error> {
        encode(
            &Header::new(self.algorithm),
            claims,
            &EncodingKey::from_secret(self.secret_key.as_bytes()),
        )
    }

    /// Decode an Athena-owned JWT with the same key, algorithm, and zero-leeway
    /// expiry contract used for issuance and Python-edge parity.
    pub(crate) fn decode_token<T: DeserializeOwned>(
        &self,
        token: &str,
    ) -> Result<T, jsonwebtoken::errors::Error> {
        let mut validation = Validation::new(self.algorithm);
        validation.validate_exp = true;
        validation.leeway = 0;
        decode::<T>(
            token,
            &DecodingKey::from_secret(self.secret_key.as_bytes()),
            &validation,
        )
        .map(|data| data.claims)
    }
}

fn bool_setting(get: &dyn Fn(&str) -> Option<String>, name: &str) -> Result<bool, String> {
    let raw = get(name)
        .or_else(|| crate::config::defaults::lookup(name).map(str::to_owned))
        .ok_or_else(|| format!("{name} is required"))?;
    crate::config::parse_bool(name, &raw).map_err(|error| error.to_string())
}

fn duration_setting(
    get: &dyn Fn(&str) -> Option<String>,
    name: &str,
    allow_zero: bool,
) -> Result<i64, String> {
    let raw = get(name)
        .or_else(|| crate::config::defaults::lookup(name).map(str::to_owned))
        .ok_or_else(|| format!("{name} is required"))?;
    let value = raw
        .trim()
        .parse::<i64>()
        .map_err(|_| format!("{name} must be an integer (got '{raw}')"))?;
    if value < 0 || (!allow_zero && value == 0) {
        let requirement = if allow_zero {
            "non-negative"
        } else {
            "positive"
        };
        return Err(format!("{name} must be {requirement} (got '{raw}')"));
    }
    Ok(value)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthenticatedUser {
    pub user_id: Uuid,
}

#[derive(Debug, Clone)]
pub enum AuthenticatedPrincipal {
    HumanUser(AuthenticatedUser),
    ApiCredential(athena_core_control_service::store::rbac::AuthenticatedApiCredential),
}

impl AuthenticatedPrincipal {
    pub fn human_user_id(&self) -> Option<Uuid> {
        match self {
            Self::HumanUser(user) => Some(user.user_id),
            Self::ApiCredential(_) => None,
        }
    }

    fn acting_user_id(&self) -> Uuid {
        match self {
            Self::HumanUser(user) => user.user_id,
            Self::ApiCredential(cred) => cred.created_by_user_id,
        }
    }

    pub fn credential_id(&self) -> Option<Uuid> {
        match self {
            Self::HumanUser(_) => None,
            Self::ApiCredential(cred) => Some(cred.id),
        }
    }

    pub fn into_caller_principal(
        self,
    ) -> Result<athena_core_control_service::store::ApiCallerPrincipal, AuthError> {
        use athena_core_control::ApiCredentialKind;
        use athena_core_control_service::store::ApiCallerPrincipal;
        match self {
            Self::HumanUser(user) => Ok(ApiCallerPrincipal::HumanUser(user.user_id)),
            Self::ApiCredential(cred) => match cred.kind {
                ApiCredentialKind::TeamApiKey => {
                    let effective_role = cred.effective_team_role.ok_or_else(|| {
                        AuthError::forbidden("Team API key is missing an effective team role")
                    })?;
                    Ok(ApiCallerPrincipal::TeamCredential {
                        credential_id: cred.id,
                        team_id: cred.team_id,
                        effective_role,
                    })
                }
                ApiCredentialKind::LabApiKey | ApiCredentialKind::LabMcp => {
                    let lab_id = cred.lab_id.ok_or_else(|| {
                        AuthError::forbidden("Lab credential is not scoped to a lab")
                    })?;
                    let effective_role = cred.effective_lab_role.ok_or_else(|| {
                        AuthError::forbidden("Lab credential is missing an effective lab role")
                    })?;
                    Ok(ApiCallerPrincipal::LabCredential {
                        credential_id: cred.id,
                        lab_id,
                        effective_role,
                    })
                }
            },
        }
    }
}

/// Authenticate either a human browser JWT or a scoped API key (`ath_team_...` / `ath_lab_...`).
/// Lab MCP tokens (`ath_mcp_...`) are explicitly rejected on REST API routes.
pub async fn authenticate_api_caller(
    pool: &PgPool,
    config: &AuthConfig,
    headers: &HeaderMap,
) -> Result<AuthenticatedPrincipal, AuthError> {
    let token = bearer_token(headers)?;
    if let Some(kind) = athena_core_control::ApiCredentialKind::from_token(token) {
        if !kind.is_api_key() {
            return Err(AuthError::forbidden(
                "MCP credentials can only access /mcp/labs/{lab_id}",
            ));
        }
        let credential =
            athena_core_control_service::store::rbac::authenticate_api_credential(pool, token)
                .await
                .map_err(|_| AuthError::unauthorized("credential lookup failed"))?
                .ok_or_else(|| AuthError::unauthorized("Invalid, expired, or revoked API key"))?;
        return Ok(AuthenticatedPrincipal::ApiCredential(credential));
    }
    let claims = decode_access_claims(config, token)?;
    authenticated_user_from_claims(pool, &claims)
        .await
        .map(AuthenticatedPrincipal::HumanUser)
}

/// Enforce a `LabAction` for a non-human `AuthenticatedApiCredential` (Lab API key or Team API key).
pub(crate) async fn enforce_credential_lab_action(
    store: &athena_core_control_service::store::PgCoreControlStore,
    cred: &athena_core_control_service::store::rbac::AuthenticatedApiCredential,
    target_lab_id: Option<Uuid>,
    required_action: athena_core_control::LabAction,
) -> Result<(), crate::ApplicationError> {
    use crate::ApplicationError;
    use athena_core_control::{ApiCredentialKind, PrincipalRef};
    use athena_core_control_service::store::{
        authorization::authorize_lab_principal_action,
        rbac::resolve_credential_effective_lab_role_tx,
    };

    let mut conn = store.pool().acquire().await.map_err(|error| {
        ApplicationError::known_unavailable("db_unavailable", error.to_string())
    })?;
    let (lab_id, principal_ref) = match cred.kind {
        ApiCredentialKind::LabApiKey => {
            let bound_lab = cred
                .lab_id
                .ok_or_else(|| ApplicationError::known_forbidden("Lab API key has no bound lab"))?;
            let lab_id = target_lab_id.unwrap_or(bound_lab);
            (lab_id, PrincipalRef::LabCredential(cred.id))
        }
        ApiCredentialKind::TeamApiKey => {
            let Some(lab_id) = target_lab_id else {
                cred.effective_team_role.as_ref().ok_or_else(|| {
                    ApplicationError::known_forbidden("Team API key has no bound team role")
                })?;
                return Ok(());
            };
            (lab_id, PrincipalRef::TeamCredential(cred.id))
        }
        ApiCredentialKind::LabMcp => {
            return Err(ApplicationError::known_forbidden(
                "MCP tokens cannot call this API",
            ));
        }
    };
    let effective_role = resolve_credential_effective_lab_role_tx(&mut conn, lab_id, cred)
        .await
        .map_err(|error| ApplicationError::known_forbidden(error.to_string()))?;
    authorize_lab_principal_action(
        &mut conn,
        store.authorization(),
        principal_ref,
        lab_id,
        cred.team_id,
        &effective_role,
        required_action,
    )
    .await
    .map_err(|error| ApplicationError::known_forbidden(error.to_string()))?;
    Ok(())
}

/// Authorize a `LabAction` for any canonical HTTP API caller (human JWT, Team API key, or Lab API key).
/// Returns the authorized acting `user_id` for post-authorization attribution and scoping.
pub(crate) async fn authorize_api_lab_action(
    store: &athena_core_control_service::store::PgCoreControlStore,
    principal: &AuthenticatedPrincipal,
    lab_id: Uuid,
    action: athena_core_control::LabAction,
) -> Result<Uuid, crate::ApplicationError> {
    match principal {
        AuthenticatedPrincipal::HumanUser(user) => {
            athena_core_control_service::store::lab_access::require_lab_access(
                store.pool(),
                store.authorization(),
                lab_id,
                user.user_id,
                action,
            )
            .await
            .map(|_| user.user_id)
            .map_err(|error| match error {
                athena_core_control_service::store::StoreError::Forbidden(message) => {
                    crate::ApplicationError::known_forbidden(message)
                }
                athena_core_control_service::store::StoreError::NotFound { entity, id } => {
                    crate::ApplicationError::known_from_status(
                        axum::http::StatusCode::NOT_FOUND,
                        format!("{entity} {id} not found"),
                    )
                }
                other => crate::ApplicationError::known_internal(other.to_string()),
            })
        }
        AuthenticatedPrincipal::ApiCredential(cred) => {
            enforce_credential_lab_action(store, cred, Some(lab_id), action).await?;
            Ok(cred.created_by_user_id)
        }
    }
}

/// Authorize a `LabAction` across a set of Run IDs for any canonical HTTP API caller.
/// Returns the resolved `(run_id, lab_id)` grants and the authorized acting `user_id`.
pub(crate) async fn authorize_api_runs_action(
    store: &athena_core_control_service::store::PgCoreControlStore,
    principal: &AuthenticatedPrincipal,
    run_ids: &[Uuid],
    action: athena_core_control::LabAction,
) -> Result<
    (
        Vec<athena_core_control_service::store::lab_access::RunAccessGrant>,
        Uuid,
    ),
    crate::ApplicationError,
> {
    match principal {
        AuthenticatedPrincipal::HumanUser(user) => {
            let grants = athena_core_control_service::store::lab_access::require_runs_access(
                store.pool(),
                store.authorization(),
                run_ids,
                user.user_id,
                action,
            )
            .await
            .map_err(crate::ApplicationError::known_from_store_error)?;
            Ok((grants, user.user_id))
        }
        AuthenticatedPrincipal::ApiCredential(cred) => {
            let rows = sqlx::query!(
                r#"
                SELECT requested.run_id AS "requested_run_id!",
                       run_record.id AS "existing_run_id?",
                       run_record.lab_id AS "lab_id?"
                FROM UNNEST($1::uuid[]) WITH ORDINALITY AS requested(run_id, ordinal)
                LEFT JOIN runs AS run_record ON run_record.id = requested.run_id
                ORDER BY requested.ordinal
                "#,
                run_ids,
            )
            .fetch_all(store.pool())
            .await
            .map_err(athena_core_control_service::store::StoreError::from)
            .map_err(crate::ApplicationError::known_from_store_error)?;

            let mut grants = Vec::with_capacity(rows.len());
            for row in rows {
                let (Some(run_id), Some(lab_id)) = (row.existing_run_id, row.lab_id) else {
                    return Err(crate::ApplicationError::known_not_found(
                        "Run",
                        row.requested_run_id,
                    ));
                };
                enforce_credential_lab_action(store, cred, Some(lab_id), action).await?;
                grants.push(
                    athena_core_control_service::store::lab_access::RunAccessGrant {
                        run_id,
                        lab_id,
                    },
                );
            }
            Ok((grants, cred.created_by_user_id))
        }
    }
}

/// Authorize a `TeamAction` for any canonical HTTP API caller (human JWT or Team API key).
/// Returns the authorized acting `user_id` for post-authorization attribution and scoping.
pub(crate) async fn authorize_api_team_action(
    store: &athena_core_control_service::store::PgCoreControlStore,
    principal: &AuthenticatedPrincipal,
    team_id: Uuid,
    action: athena_core_control::TeamAction,
) -> Result<Uuid, crate::ApplicationError> {
    let user_id = principal.acting_user_id();
    let caller = principal.clone().into_caller_principal()?;
    athena_core_control_service::store::authorization::authorize_principal_team_action(
        store.pool(),
        store.authorization(),
        &caller,
        team_id,
        action,
    )
    .await
    .map(|_| user_id)
    .map_err(|error| match error {
        athena_core_control_service::store::StoreError::Forbidden(message) => {
            crate::ApplicationError::known_forbidden(message)
        }
        athena_core_control_service::store::StoreError::NotFound { entity, id } => {
            crate::ApplicationError::known_from_status(
                axum::http::StatusCode::NOT_FOUND,
                format!("{entity} {id} not found"),
            )
        }
        other => crate::ApplicationError::known_internal(other.to_string()),
    })
}

/// Authenticate a Lab-scoped MCP bearer token (`ath_mcp_...`) for an exact lab.
pub async fn authenticate_lab_mcp_credential(
    pool: &PgPool,
    headers: &HeaderMap,
    expected_lab_id: Uuid,
) -> Result<athena_core_control_service::store::rbac::AuthenticatedApiCredential, AuthError> {
    let token = bearer_token(headers)?;
    let Some(kind) = athena_core_control::ApiCredentialKind::from_token(token) else {
        return Err(AuthError::unauthorized(
            "Lab MCP endpoint requires a Lab MCP bearer token",
        ));
    };
    if !kind.is_mcp() {
        return Err(AuthError::forbidden(
            "API keys cannot access Lab MCP endpoints; use a Lab MCP token",
        ));
    }
    let credential =
        athena_core_control_service::store::rbac::authenticate_api_credential(pool, token)
            .await
            .map_err(|_| AuthError::unauthorized("credential lookup failed"))?
            .ok_or_else(|| AuthError::unauthorized("Invalid, expired, or revoked MCP token"))?;
    if credential.lab_id != Some(expected_lab_id) {
        return Err(AuthError::forbidden(
            "MCP token is not authorized for this lab",
        ));
    }
    Ok(credential)
}

#[derive(Debug, Deserialize)]
pub(crate) struct AccessClaims {
    pub(crate) sub: String,
    #[serde(rename = "type")]
    pub(crate) token_type: String,
    pub(crate) scope: Option<String>,
}

#[derive(Debug)]
pub struct AuthError {
    application: ApplicationError,
}

impl AuthError {
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            application: ApplicationError::known_unauthenticated(message),
        }
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self {
            application: ApplicationError::known_forbidden(message),
        }
    }

    pub fn message(&self) -> &str {
        &self.application.failure.message
    }
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response {
        self.application.into_response()
    }
}

impl From<AuthError> for ApplicationError {
    fn from(error: AuthError) -> Self {
        error.application
    }
}

/// Validate access claims and load the active user.
async fn authenticated_user_from_claims(
    pool: &PgPool,
    claims: &AccessClaims,
) -> Result<AuthenticatedUser, AuthError> {
    if claims.token_type != "access" {
        return Err(AuthError::unauthorized("expected access token"));
    }
    if claims.scope.as_deref().is_some() {
        return Err(AuthError::forbidden(
            "scoped tokens cannot access browser API routes",
        ));
    }
    let user_id = Uuid::parse_str(&claims.sub)
        .map_err(|_| AuthError::unauthorized("invalid user ID in token"))?;
    authenticate_active_user(pool, user_id).await
}

/// Resolve the authenticated principal only while its user remains active.
/// Every browser-derived credential, including scoped inspector asset grants,
/// converges on this check.
pub(crate) async fn authenticate_active_user(
    pool: &PgPool,
    user_id: Uuid,
) -> Result<AuthenticatedUser, AuthError> {
    let is_active = sqlx::query_scalar!("SELECT is_active FROM users WHERE id = $1", user_id)
        .fetch_optional(pool)
        .await
        .map_err(|_| AuthError::unauthorized("user lookup failed"))?;
    match is_active {
        Some(true) => Ok(AuthenticatedUser { user_id }),
        Some(false) => Err(AuthError::unauthorized("User is inactive")),
        None => Err(AuthError::unauthorized("User not found")),
    }
}

pub async fn authenticate_human_user(
    pool: &PgPool,
    config: &AuthConfig,
    headers: &HeaderMap,
) -> Result<AuthenticatedUser, AuthError> {
    let token = bearer_token(headers)?;
    let claims = decode_access_claims(config, token)?;
    authenticated_user_from_claims(pool, &claims).await
}

pub(crate) fn bearer_token(headers: &HeaderMap) -> Result<&str, AuthError> {
    let raw = headers
        .get(AUTHORIZATION)
        .ok_or_else(|| AuthError::unauthorized("Not authenticated"))?
        .to_str()
        .map_err(|_| AuthError::unauthorized("Invalid authorization header"))?;
    raw.strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .ok_or_else(|| AuthError::unauthorized("Invalid authorization header"))
}

pub(crate) fn decode_access_claims(
    config: &AuthConfig,
    token: &str,
) -> Result<AccessClaims, AuthError> {
    config
        .decode_token::<AccessClaims>(token)
        .map_err(|error| AuthError::unauthorized(format!("invalid token: {error}")))
}

/// Extract the authenticated user id from a request's `Authorization: Bearer`
/// header, or `None` when absent/invalid (OptionalUser parity). Only a genuine
/// access token (no scope) yields a user. Public so edition crates can gate
/// optional-auth routes without reaching into the crate-private claims type.
pub fn optional_user_id(
    config: &AuthConfig,
    headers: &axum::http::HeaderMap,
) -> Option<uuid::Uuid> {
    let token = headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?
        .trim();
    let claims = decode_access_claims(config, token).ok()?;
    if claims.token_type != "access" || claims.scope.is_some() {
        return None;
    }
    uuid::Uuid::parse_str(&claims.sub).ok()
}

fn jwt_algorithm(value: &str) -> Option<Algorithm> {
    match value {
        "HS256" => Some(Algorithm::HS256),
        "HS384" => Some(Algorithm::HS384),
        "HS512" => Some(Algorithm::HS512),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde::Serialize;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[derive(Serialize)]
    struct TestClaims {
        sub: String,
        exp: i64,
        #[serde(rename = "type")]
        token_type: String,
    }

    fn test_config() -> AuthConfig {
        AuthConfig {
            secret_key: "test-secret".to_string(),
            algorithm: Algorithm::HS256,
            secure_cookies: false,
            ..AuthConfig::default()
        }
    }

    fn signed_token(config: &AuthConfig, exp_offset_seconds: i64) -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch")
            .as_secs() as i64;
        let claims = TestClaims {
            sub: "11111111-1111-1111-1111-111111111111".to_string(),
            exp: now + exp_offset_seconds,
            token_type: "access".to_string(),
        };
        encode(
            &Header::new(config.algorithm),
            &claims,
            &EncodingKey::from_secret(config.secret_key.as_bytes()),
        )
        .expect("token encodes")
    }

    #[test]
    fn accepts_unexpired_access_token() {
        let config = test_config();
        let token = signed_token(&config, 300);
        let claims = decode_access_claims(&config, &token).expect("valid token decodes");
        assert_eq!(claims.token_type, "access");
    }

    #[test]
    fn optional_user_id_reads_a_valid_bearer_token() {
        let config = test_config();
        let token = signed_token(&config, 300);
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        assert_eq!(
            optional_user_id(&config, &headers),
            Some(uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap())
        );
    }

    #[test]
    fn optional_user_id_is_none_without_or_with_a_bad_header() {
        let config = test_config();
        // No header → anonymous (OptionalUser).
        assert_eq!(
            optional_user_id(&config, &axum::http::HeaderMap::new()),
            None
        );
        // A malformed token → anonymous, not an error.
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            "Bearer not-a-jwt".parse().unwrap(),
        );
        assert_eq!(optional_user_id(&config, &headers), None);
    }

    #[test]
    fn rejects_token_expired_within_default_leeway_window() {
        // Athena tokens use an exact expiry boundary with no implicit leeway.
        let config = test_config();
        let token = signed_token(&config, -30);
        assert!(decode_access_claims(&config, &token).is_err());
    }

    #[test]
    fn rejects_token_signed_with_other_secret() {
        let config = test_config();
        let other = AuthConfig {
            secret_key: "other-secret".to_string(),
            algorithm: Algorithm::HS256,
            secure_cookies: false,
            ..AuthConfig::default()
        };
        let token = signed_token(&other, 300);
        assert!(decode_access_claims(&config, &token).is_err());
    }

    #[test]
    fn auth_booleans_accept_the_supported_spellings() {
        for value in ["1", "true", "TRUE", "yes", "on"] {
            let get = |name: &str| (name == "ATHENA_TEST_AUTH_BOOL").then(|| value.to_string());
            assert!(bool_setting(&get, "ATHENA_TEST_AUTH_BOOL").unwrap());
        }
        for value in ["0", "false", "FALSE", "no", "off"] {
            let get = |name: &str| (name == "ATHENA_TEST_AUTH_BOOL").then(|| value.to_string());
            assert!(!bool_setting(&get, "ATHENA_TEST_AUTH_BOOL").unwrap());
        }
    }

    #[test]
    fn email_verification_is_controlled_independently_of_secure_cookies() {
        for secure_cookies in [false, true] {
            let required = AuthConfig::try_from_lookup(&|_| None, secure_cookies).unwrap();
            assert!(required.email_verification_required);

            let skipped = AuthConfig::try_from_lookup(
                &|name| (name == "SKIP_EMAIL_VERIFICATION").then(|| "true".to_string()),
                secure_cookies,
            )
            .unwrap();
            assert!(!skipped.email_verification_required);
        }
    }

    #[tokio::test]
    async fn human_auth_rejects_endpoint_scope_before_user_lookup() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://127.0.0.1:1/unreachable")
            .unwrap();
        let claims = AccessClaims {
            sub: Uuid::new_v4().to_string(),
            token_type: "access".to_string(),
            scope: Some("compute_endpoint".to_string()),
        };
        let error = authenticated_user_from_claims(&pool, &claims)
            .await
            .expect_err("endpoint-scoped credentials are not human credentials");
        assert!(error.message().contains("scoped tokens"));
    }
}
