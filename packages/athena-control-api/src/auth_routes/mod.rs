//! Authentication routes for login, `/api/auth/me`, logout, registration,
//! email flows, and session management. Passwords use bcrypt, refresh tokens
//! are stored as SHA-256 hashes, and refresh cookies are scoped to `/api/auth`.

use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use axum::{
    extract::{Extension, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};
use crate::edge::middleware::client_ip::ClientIp;

pub const MODULE_OWNER: &str = "auth login path";

const GENERIC_AUTH_ERROR: &str = "Incorrect email or password";

#[derive(Clone)]
struct AuthRoutesState {
    store: PgCoreControlStore,
    auth: AuthConfig,
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    let state = AuthRoutesState { store, auth };
    Router::new()
        .route("/api/auth/login", post(login))
        .route("/api/auth/me", get(me))
        .route("/api/auth/logout", post(logout))
        .with_state(state)
}

fn error_response(status: StatusCode, detail: String) -> Response {
    error_response_with_certainty(status, detail, athena_core_control::FailureCertainty::Known)
}

fn error_response_with_certainty(
    status: StatusCode,
    detail: String,
    certainty: athena_core_control::FailureCertainty,
) -> Response {
    crate::ApplicationError::known_from_status(status, detail)
        .with_certainty(certainty)
        .into_response()
}

fn unauthorized(message: &str) -> Response {
    error_response(StatusCode::UNAUTHORIZED, message.to_string())
}

fn store_error(error: StoreError) -> Response {
    crate::ApplicationError::known_from_store_error(error).into_response()
}

fn outcome_unknown_store_error(error: StoreError) -> Response {
    crate::ApplicationError::outcome_unknown_from_store_error(error).into_response()
}

fn store_error_with_certainty(
    error: StoreError,
    certainty: athena_core_control::FailureCertainty,
) -> Response {
    crate::ApplicationError::from_store_error_with_certainty(error, certainty).into_response()
}

mod session_tokens;
pub(crate) use session_tokens::issue_browser_session_on;
use session_tokens::{clear_refresh_cookie, issue_refresh_token, issue_token, refresh_cookie};
pub use session_tokens::{hash_token, issue_browser_session, refresh_cookie_value};

#[derive(Deserialize)]
struct LoginForm {
    username: String,
    password: String,
}

async fn audit_failed_login(
    pool: &sqlx::PgPool,
    user_id: Option<Uuid>,
    email: &str,
    reason: &str,
    source_ip: Option<&str>,
) -> Result<(), Response> {
    sqlx::query!(
        "INSERT INTO audit_logs \
             (id, user_id, action, resource_type, resource_id, details, ip_address, created_at) \
         VALUES ($1, $2, 'auth.login_failed', 'user', $3, $4, $5, now())",
        Uuid::new_v4(),
        user_id,
        email.chars().take(255).collect::<String>(),
        json!({ "reason": reason }).to_string(),
        source_ip
    )
    .execute(pool)
    .await
    .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(())
}

async fn login(
    State(state): State<AuthRoutesState>,
    client_ip: Option<Extension<ClientIp>>,
    crate::ApiForm(form): crate::ApiForm<LoginForm>,
) -> Result<Response, Response> {
    if !state.auth.local_password_enabled {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Local password login is disabled".to_string(),
        ));
    }
    let email = form.username.trim().to_lowercase();
    let source_ip = client_ip
        .as_ref()
        .map(|Extension(client_ip)| client_ip.0.as_str());
    let row: Option<(Uuid, Option<String>, bool, bool)> = sqlx::query!(
        "SELECT id, password_hash, is_active, email_verified FROM users WHERE email = $1",
        &email,
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .map(|row| (row.id, row.password_hash, row.is_active, row.email_verified));
    let Some((user_id, password_hash, _is_active, _email_verified)) = row else {
        audit_failed_login(state.store.pool(), None, &email, "unknown_user", source_ip).await?;
        return Err(error_response(
            StatusCode::UNAUTHORIZED,
            GENERIC_AUTH_ERROR.to_string(),
        ));
    };
    let Some(password_hash) = password_hash else {
        audit_failed_login(
            state.store.pool(),
            Some(user_id),
            &email,
            "passwordless_user",
            source_ip,
        )
        .await?;
        return Err(error_response(
            StatusCode::UNAUTHORIZED,
            GENERIC_AUTH_ERROR.to_string(),
        ));
    };
    let valid = bcrypt::verify(&form.password, &password_hash).unwrap_or(false);
    if !valid {
        audit_failed_login(
            state.store.pool(),
            Some(user_id),
            &email,
            "bad_password",
            source_ip,
        )
        .await?;
        return Err(error_response(
            StatusCode::UNAUTHORIZED,
            GENERIC_AUTH_ERROR.to_string(),
        ));
    }
    // Lock the user row before updating last_login_at and issuing a refresh
    // token so concurrent admin deactivation cannot leave a freshly minted
    // refresh token unrevoked.
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let locked_user = sqlx::query!(
        "SELECT is_active, email_verified FROM users WHERE id = $1 FOR UPDATE",
        user_id
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    let Some(locked_user) = locked_user else {
        let _ = transaction.rollback().await;
        audit_failed_login(
            state.store.pool(),
            Some(user_id),
            &email,
            "unknown_user",
            source_ip,
        )
        .await?;
        return Err(error_response(
            StatusCode::UNAUTHORIZED,
            GENERIC_AUTH_ERROR.to_string(),
        ));
    };
    if !locked_user.is_active {
        let _ = transaction.rollback().await;
        audit_failed_login(
            state.store.pool(),
            Some(user_id),
            &email,
            "inactive_user",
            source_ip,
        )
        .await?;
        return Err(error_response(
            StatusCode::UNAUTHORIZED,
            GENERIC_AUTH_ERROR.to_string(),
        ));
    }
    if state.auth.email_verification_required && !locked_user.email_verified {
        let _ = transaction.rollback().await;
        audit_failed_login(
            state.store.pool(),
            Some(user_id),
            &email,
            "email_unverified",
            source_ip,
        )
        .await?;
        return Err(crate::ApplicationError::known(
            athena_core_control::FailureKind::Unauthenticated,
            "email_unverified",
            "Email not verified. Please check your inbox for a verification link.",
        )
        .into_response());
    }
    sqlx::query!(
        "UPDATE users SET last_login_at = now() WHERE id = $1",
        user_id
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let (access_token, refresh_token) = issue_browser_session_on(
        &mut *transaction,
        &state.auth,
        user_id,
        athena_core_control::FailureCertainty::Known,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    let mut response = Json(json!({
        "access_token": access_token,
        "token_type": "bearer",
    }))
    .into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        refresh_cookie(&state.auth, &refresh_token).parse().unwrap(),
    );
    Ok(response)
}

async fn me(
    State(state): State<AuthRoutesState>,
    headers: HeaderMap,
) -> Result<Json<CurrentUserSummary>, Response> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    current_user_for_id(&state.store, user.user_id)
        .await
        .map(Json)
        .map_err(IntoResponse::into_response)
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct CurrentUserSummary {
    pub id: Uuid,
    pub email: String,
    pub display_name: Option<String>,
    pub is_active: bool,
    pub email_verified: bool,
    pub selected_team_id: Uuid,
    pub created_at: String,
    pub has_password: bool,
    pub linked_identity_providers: Vec<String>,
}

pub(crate) async fn current_user_for_id(
    store: &PgCoreControlStore,
    user_id: Uuid,
) -> Result<CurrentUserSummary, crate::ApplicationError> {
    let row: Option<(
        String,
        Option<String>,
        bool,
        bool,
        Uuid,
        chrono::DateTime<chrono::Utc>,
        bool,
    )> = athena_core_control_service::query_as_checked!(
        "SELECT email, display_name, is_active, email_verified, selected_team_id, \
                created_at, password_hash IS NOT NULL \
         FROM users WHERE id = $1",
        user_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| crate::ApplicationError::known_internal(error.to_string()))?;
    let Some((
        email,
        display_name,
        is_active,
        email_verified,
        selected_team_id,
        created_at,
        has_password,
    )) = row
    else {
        return Err(crate::ApplicationError::known_from_status(
            StatusCode::NOT_FOUND,
            "User not found".to_string(),
        ));
    };
    let linked_identity_providers: Vec<String> = sqlx::query_scalar!(
        "SELECT DISTINCT provider_id FROM identity_links WHERE user_id = $1 ORDER BY provider_id",
        user_id
    )
    .fetch_all(store.pool())
    .await
    .map_err(|error| crate::ApplicationError::known_internal(error.to_string()))?;
    Ok(CurrentUserSummary {
        id: user_id,
        email,
        display_name,
        is_active,
        email_verified,
        selected_team_id,
        created_at: created_at.to_rfc3339(),
        has_password,
        linked_identity_providers,
    })
}

async fn logout(
    State(state): State<AuthRoutesState>,
    headers: HeaderMap,
) -> Result<Response, Response> {
    // Revoke before clearing so callers never receive a false-success logout.
    if let Some(cookie_header) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        for cookie in cookie_header.split(';') {
            if let Some(raw) = cookie.trim().strip_prefix("refresh_token=") {
                sqlx::query!(
                    "UPDATE refresh_tokens SET revoked_at = now() \
                     WHERE token_hash = $1 AND revoked_at IS NULL",
                    hash_token(raw),
                )
                .execute(state.store.pool())
                .await
                .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
            }
        }
    }
    let mut response = Json(json!({ "message": "Logged out" })).into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        clear_refresh_cookie(&state.auth).parse().unwrap(),
    );
    Ok(response)
}

mod refresh;
pub use refresh::{refresh_routes, refresh_session_with_hash};

// ---------------------------------------------------------------------------
// Stage three: register (+ from-invite) and the email flows.
// ---------------------------------------------------------------------------

use crate::edition::EditionExtension;

#[derive(Clone)]
struct RegisterState {
    inner: AuthRoutesState,
    edition: EditionExtension,
    frontend_url: String,
    email: crate::config::EmailConfig,
}

pub fn register_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    frontend_url: String,
    email: crate::config::EmailConfig,
) -> Router {
    let state = RegisterState {
        inner: AuthRoutesState { store, auth },
        edition,
        frontend_url,
        email,
    };
    Router::new()
        .route("/api/auth/register", post(register))
        .route("/api/auth/register-from-invite", post(register_from_invite))
        .route("/api/auth/verify-email", post(verify_email))
        .route("/api/auth/resend-verification", post(resend_verification))
        .route("/api/auth/forgot-password", post(forgot_password))
        .route("/api/auth/reset-password", post(reset_password))
        .with_state(state)
}

/// The HMAC password fingerprint for single-use reset tokens
/// (_password_fingerprint parity: first 32 hex chars).
fn password_fingerprint(password_hash: &str, secret: &str) -> String {
    use hmac::{Hmac, Mac};
    type HmacSha256 = Hmac<Sha256>;
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(password_hash.as_bytes());
    let full = format!("{:x}", ByteWrap(mac.finalize().into_bytes().to_vec()));
    full[..32].to_string()
}

struct ByteWrap(Vec<u8>);
impl std::fmt::LowerHex for ByteWrap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for byte in &self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

#[derive(Debug)]
enum AuthEmailError {
    TokenIssuance(String),
    Provider(String),
}

impl std::fmt::Display for AuthEmailError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TokenIssuance(error) => write!(f, "token issuance failed: {error}"),
            Self::Provider(error) => write!(f, "provider delivery failed: {error}"),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum AuthEmailFlow {
    RegistrationVerification,
    ResendVerification,
    PasswordReset,
}

impl AuthEmailFlow {
    const fn as_str(self) -> &'static str {
        match self {
            Self::RegistrationVerification => "registration_verification",
            Self::ResendVerification => "resend_verification",
            Self::PasswordReset => "password_reset",
        }
    }
}

#[derive(Serialize, Deserialize)]
struct PurposeClaims {
    sub: String,
    exp: i64,
    #[serde(rename = "type")]
    token_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pwd_fp: Option<String>,
}

fn issue_purpose_token(
    auth: &AuthConfig,
    user_id: Uuid,
    hours: i64,
    token_type: &str,
    pwd_fp: Option<String>,
) -> Result<String, AuthEmailError> {
    let claims = PurposeClaims {
        sub: user_id.to_string(),
        exp: (chrono::Utc::now() + chrono::Duration::hours(hours)).timestamp(),
        token_type: token_type.to_string(),
        pwd_fp,
    };
    auth.encode_token(&claims)
        .map_err(|error| AuthEmailError::TokenIssuance(error.to_string()))
}

fn decode_purpose_token(
    auth: &AuthConfig,
    raw: &str,
    expected_type: &str,
) -> Result<PurposeClaims, Response> {
    let claims = auth
        .decode_token::<PurposeClaims>(raw)
        .map_err(|_| unauthorized("Invalid or expired token"))?;
    if claims.token_type != expected_type || claims.sub.is_empty() {
        return Err(unauthorized("Invalid or expired token"));
    }
    Ok(claims)
}

async fn send_verification_email(
    state: &RegisterState,
    user_id: Uuid,
    email: &str,
    return_to: Option<&str>,
) -> Result<(), AuthEmailError> {
    let token = issue_purpose_token(&state.inner.auth, user_id, 24, "email_verification", None)?;
    let verify_url = verification_url(&state.frontend_url, &token, return_to);
    send_simple_email(
        &state.email,
        email,
        "Verify your Athena email",
        &format!(
            "<p>Welcome to Athena! Verify your email to activate your account.</p>\
             <p><a href=\"{verify_url}\">Verify email</a></p>"
        ),
    )
    .await
}

fn verification_url(frontend_url: &str, token: &str, return_to: Option<&str>) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("token", &token);
    if let Some(return_to) = return_to {
        query.append_pair("return_to", return_to);
    }
    format!("{frontend_url}/verify-email?{}", query.finish())
}

fn auth_return_to(body: &Value) -> Option<&str> {
    body.get("return_to")
        .and_then(Value::as_str)
        .filter(|value| {
            value.starts_with('/')
                && !value.starts_with("//")
                && !value.contains(['\\', '\r', '\n'])
        })
}

async fn send_password_reset_email(
    state: &RegisterState,
    user_id: Uuid,
    email: &str,
    password_hash: &str,
) -> Result<(), AuthEmailError> {
    let fingerprint = password_fingerprint(password_hash, &state.inner.auth.secret_key);
    let token = issue_purpose_token(
        &state.inner.auth,
        user_id,
        1,
        "password_reset",
        Some(fingerprint),
    )?;
    let reset_url = format!("{}/reset-password?token={token}", state.frontend_url);
    send_simple_email(
        &state.email,
        email,
        "Reset your Athena password",
        &format!(
            "<p>A password reset was requested for your account.</p>\
             <p><a href=\"{reset_url}\">Reset password</a></p>\
             <p>This link expires in 1 hour.</p>"
        ),
    )
    .await
}

async fn deliver_auth_email_best_effort<F>(flow: AuthEmailFlow, user_id: Uuid, delivery: F)
where
    F: std::future::Future<Output = Result<(), AuthEmailError>>,
{
    if let Err(error) = delivery.await {
        tracing::error!(
            flow = flow.as_str(),
            %user_id,
            %error,
            "auth email delivery failed"
        );
    }
}

/// The Resend egress shared by the auth flows (skip-log without a key).
async fn send_simple_email(
    email: &crate::config::EmailConfig,
    to: &str,
    subject: &str,
    html: &str,
) -> Result<(), AuthEmailError> {
    send_simple_email_to(email, to, subject, html, "https://api.resend.com/emails").await
}

async fn send_simple_email_to(
    email: &crate::config::EmailConfig,
    to: &str,
    subject: &str,
    html: &str,
    endpoint: &str,
) -> Result<(), AuthEmailError> {
    let Some(api_key) = email.resend_api_key.as_deref() else {
        tracing::warn!("RESEND_API_KEY not configured — skipping email to {to}");
        return Ok(());
    };
    reqwest::Client::new()
        .post(endpoint)
        .bearer_auth(api_key)
        .json(&json!({
            "from": email.from,
            "to": [to],
            "subject": subject,
            "html": html,
        }))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| AuthEmailError::Provider(error.to_string()))?;
    Ok(())
}

fn normalize_registration_email(raw: &str) -> Result<String, &'static str> {
    crate::config::normalize_email_address(raw)
}

fn registration_display_name(body: &Value) -> Result<Option<&str>, &'static str> {
    match body.get("display_name") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.chars().count() <= 255 => Ok(Some(value)),
        Some(Value::String(_)) => Err("display_name must be at most 255 characters"),
        Some(_) => Err("display_name must be a string or null"),
    }
}

/// Password-strength contract: 8-128 bytes,
/// at least two distinct characters, at least two character classes.
fn password_strength_error(password: &str) -> Option<&'static str> {
    if password.len() < 8 {
        return Some("Password must be at least 8 characters");
    }
    if password.len() > 128 {
        return Some("Password must be at most 128 characters");
    }
    let distinct: std::collections::HashSet<char> = password.chars().collect();
    if distinct.len() < 2 {
        return Some("Password must contain at least 2 different characters");
    }
    let classes = [
        password.chars().any(|c| c.is_lowercase()),
        password.chars().any(|c| c.is_uppercase()),
        password.chars().any(|c| c.is_ascii_digit()),
        password.chars().any(|c| !c.is_alphanumeric()),
    ]
    .iter()
    .filter(|present| **present)
    .count();
    if classes < 2 {
        return Some("Password must include at least 2 of: lowercase, uppercase, digits, symbols");
    }
    None
}

fn fake_registration_response(
    email: &str,
    display_name: Option<&str>,
    email_verification_required: bool,
) -> Value {
    json!({
        "id": Uuid::new_v4().to_string(),
        "email": email,
        "display_name": display_name,
        "is_active": true,
        "email_verified": !email_verification_required,
        "created_at": chrono::Utc::now().to_rfc3339(),
        "has_password": true,
        "linked_identity_providers": [],
    })
}

fn resend_verification_response() -> Json<Value> {
    Json(json!({
        "message": "If that address has an unverified account, a new link is on its way."
    }))
}

fn forgot_password_response() -> Json<Value> {
    Json(json!({
        "message": "If that address has an account, a reset link is on its way."
    }))
}

async fn register(
    State(state): State<RegisterState>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Response, Response> {
    if !state.inner.auth.local_password_enabled {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Local email/password authentication is disabled.".to_string(),
        ));
    }
    let return_to = auth_return_to(&body).map(str::to_owned);
    let email = body
        .get("email")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "email must be a valid address of at most 255 characters".to_string(),
            )
        })
        .and_then(|email| {
            normalize_registration_email(email).map_err(|message| {
                error_response(StatusCode::UNPROCESSABLE_ENTITY, message.to_string())
            })
        })?;
    if email.is_empty() {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "a valid email is required".to_string(),
        ));
    }
    let Some(password) = body.get("password").and_then(Value::as_str) else {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "password is required".to_string(),
        ));
    };
    if password.len() > 72 {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "password cannot be longer than 72 bytes".to_string(),
        ));
    }
    if let Some(reason) = password_strength_error(password) {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            reason.to_string(),
        ));
    }
    let display_name = registration_display_name(&body)
        .map_err(|message| error_response(StatusCode::UNPROCESSABLE_ENTITY, message.to_string()))?;

    let mut registration_connection = state
        .inner
        .store
        .pool()
        .acquire()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let admission = state
        .edition
        .limits
        .check_registration(&mut registration_connection, &email)
        .await
        .map_err(store_error)?;
    drop(registration_connection);
    if !admission.allowed {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            if admission.reason.is_empty() {
                "Registration is closed.".to_string()
            } else {
                admission.reason
            },
        ));
    }

    let password_hash = bcrypt::hash(password, bcrypt::DEFAULT_COST)
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let user_id = Uuid::new_v4();
    let verified = !state.inner.auth.email_verification_required;
    let mut transaction = state
        .inner
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let personal_team = crate::teams::service::personal_team_spec(user_id, &email, display_name);
    athena_core_control_service::store::teams::create_team(
        &mut transaction,
        personal_team.id,
        &personal_team.name,
        &personal_team.slug,
    )
    .await
    .map_err(|error| crate::teams::team_service_error(error).into_response())?;
    let inserted: Option<(Uuid, chrono::DateTime<chrono::Utc>)> =
        athena_core_control_service::query_as_checked!(
            "INSERT INTO users \
             (id, email, password_hash, display_name, is_active, email_verified, \
              personal_team_id, selected_team_id, created_at) \
         VALUES ($1, $2, $3, $4, true, $5, $6, $6, now()) \
         ON CONFLICT (email) DO NOTHING RETURNING id, created_at",
            user_id,
            &email,
            &password_hash,
            display_name,
            verified,
            personal_team.id
        )
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let Some((user_id, created_at)) = inserted else {
        transaction
            .rollback()
            .await
            .map_err(|error| store_error(StoreError::from(error)))?;
        return Ok((
            StatusCode::CREATED,
            Json(fake_registration_response(
                &email,
                display_name,
                state.inner.auth.email_verification_required,
            )),
        )
            .into_response());
    };
    athena_core_control_service::store::teams::add_initial_admin(
        &mut transaction,
        personal_team.id,
        user_id,
    )
    .await
    .map_err(|error| crate::teams::team_service_error(error).into_response())?;
    state
        .edition
        .team_hooks
        .initialize_team(&mut transaction, personal_team.id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    state
        .edition
        .team_hooks
        .initialize_team_entitlements(&mut transaction, personal_team.id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;

    if state.inner.auth.email_verification_required {
        deliver_auth_email_best_effort(
            AuthEmailFlow::RegistrationVerification,
            user_id,
            send_verification_email(&state, user_id, &email, return_to.as_deref()),
        )
        .await;
    }
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": user_id.to_string(),
            "email": email,
            "display_name": display_name,
            "is_active": true,
            "email_verified": verified,
            "created_at": created_at.to_rfc3339(),
            "has_password": true,
            "linked_identity_providers": [],
        })),
    )
        .into_response())
}

async fn register_from_invite(
    State(state): State<RegisterState>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Response, Response> {
    if !state.inner.auth.local_password_enabled {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Local email/password authentication is disabled.".to_string(),
        ));
    }
    let Some(token) = body
        .get("token")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "token is required".to_string(),
        ));
    };
    let Some(password) = body.get("password").and_then(Value::as_str) else {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "password is required".to_string(),
        ));
    };
    if password.len() > 72 {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "password cannot be longer than 72 bytes".to_string(),
        ));
    }
    if let Some(reason) = password_strength_error(password) {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            reason.to_string(),
        ));
    }
    let display_name = body.get("display_name").and_then(Value::as_str);
    if display_name.map(|value| value.chars().count()).unwrap_or(0) > 255 {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "display_name must be at most 255 characters".to_string(),
        ));
    }

    let team_id =
        athena_core_control_service::store::teams::invite_team_id(state.inner.store.pool(), token)
            .await
            .map_err(|error| crate::teams::team_service_error(error).into_response())?;
    let max_seats = crate::teams::service::effective_max_seats(
        state.inner.store.pool(),
        &state.edition,
        team_id,
    )
    .await
    .map_err(|error| crate::teams::team_service_error(error).into_response())?;
    let password_hash = bcrypt::hash(password, bcrypt::DEFAULT_COST)
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut transaction = state
        .inner
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let invite =
        athena_core_control_service::store::teams::registration_invite(&mut transaction, token)
            .await
            .map_err(|error| match error {
                athena_core_control_service::store::teams::TeamStoreError::Forbidden(message) => {
                    error_response(StatusCode::UNAUTHORIZED, message)
                }
                other => crate::teams::team_service_error(other).into_response(),
            })?;
    let existing: bool = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM users WHERE lower(email) = lower($1)) AS \"value!\"",
        &invite.email
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    if existing {
        return Err(error_response(
            StatusCode::CONFLICT,
            "An account with that email already exists. Sign in to accept the invite.".to_string(),
        ));
    }

    let user_id = Uuid::new_v4();
    let personal_team =
        crate::teams::service::personal_team_spec(user_id, &invite.email, display_name);
    athena_core_control_service::store::teams::create_team(
        &mut transaction,
        personal_team.id,
        &personal_team.name,
        &personal_team.slug,
    )
    .await
    .map_err(|error| crate::teams::team_service_error(error).into_response())?;
    let inserted: Option<Uuid> = sqlx::query_scalar!(
        "INSERT INTO users \
             (id, email, password_hash, display_name, is_active, email_verified, \
              personal_team_id, selected_team_id, created_at, last_login_at) \
         VALUES ($1, $2, $3, $4, true, true, $5, $5, now(), now()) \
         ON CONFLICT (email) DO NOTHING RETURNING id",
        user_id,
        &invite.email,
        &password_hash,
        display_name,
        personal_team.id
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    let Some(user_id) = inserted else {
        return Err(error_response(
            StatusCode::CONFLICT,
            "An account with that email already exists. Sign in to accept the invite.".to_string(),
        ));
    };
    athena_core_control_service::store::teams::add_initial_admin(
        &mut transaction,
        personal_team.id,
        user_id,
    )
    .await
    .map_err(|error| crate::teams::team_service_error(error).into_response())?;
    state
        .edition
        .team_hooks
        .initialize_team(&mut transaction, personal_team.id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    state
        .edition
        .team_hooks
        .initialize_team_entitlements(&mut transaction, personal_team.id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    athena_core_control_service::store::teams::accept_registration_invite(
        &mut transaction,
        state.inner.store.authorization(),
        &invite,
        user_id,
        max_seats,
    )
    .await
    .map_err(|error| crate::teams::team_service_error(error).into_response())?;
    let (access_token, refresh_token) = issue_browser_session_on(
        &mut transaction,
        &state.inner.auth,
        user_id,
        athena_core_control::FailureCertainty::Known,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;

    if let Err(error) = state
        .edition
        .team_hooks
        .reconcile_team_entitlements(state.inner.store.pool(), invite.team_id)
        .await
    {
        tracing::warn!(team_id = %invite.team_id, %error, "invite registration seat sync failed");
    }
    let mut response = (
        StatusCode::CREATED,
        Json(json!({
            "access_token": access_token,
            "token_type": "bearer",
        })),
    )
        .into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        refresh_cookie(&state.inner.auth, &refresh_token)
            .parse()
            .unwrap(),
    );
    Ok(response)
}

async fn verify_email(
    State(state): State<RegisterState>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, Response> {
    let Some(token) = body.get("token").and_then(Value::as_str) else {
        return Err(unauthorized("Invalid verification token"));
    };
    let claims = decode_purpose_token(&state.inner.auth, token, "email_verification")
        .map_err(|_| unauthorized("Invalid or expired verification token"))?;
    let user_id =
        Uuid::parse_str(&claims.sub).map_err(|_| unauthorized("Invalid verification token"))?;
    let verified: Option<bool> =
        sqlx::query_scalar!("SELECT email_verified FROM users WHERE id = $1", user_id)
            .fetch_optional(state.inner.store.pool())
            .await
            .map_err(|error| store_error(StoreError::from(error)))?;
    let Some(verified) = verified else {
        return Err(unauthorized("Invalid verification token"));
    };
    if verified {
        return Ok(Json(
            json!({ "message": "Email already verified. You can sign in." }),
        ));
    }
    sqlx::query!(
        "UPDATE users SET email_verified = true WHERE id = $1",
        user_id
    )
    .execute(state.inner.store.pool())
    .await
    .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(Json(
        json!({ "message": "Email verified. You can sign in." }),
    ))
}

async fn resend_verification(
    State(state): State<RegisterState>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, Response> {
    if !state.inner.auth.local_password_enabled {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Local email/password authentication is disabled.".to_string(),
        ));
    }
    if !state.inner.auth.email_verification_required {
        return Ok(resend_verification_response());
    }
    let return_to = auth_return_to(&body).map(str::to_owned);
    let Some(email) = body
        .get("email")
        .and_then(Value::as_str)
        .map(|email| email.trim().to_lowercase())
    else {
        return Ok(resend_verification_response());
    };
    let row: Option<(Uuid, bool)> = sqlx::query!(
        "SELECT id, email_verified FROM users WHERE email = $1",
        &email
    )
    .fetch_optional(state.inner.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .map(|row| (row.id, row.email_verified));
    if let Some((user_id, false)) = row {
        deliver_auth_email_best_effort(
            AuthEmailFlow::ResendVerification,
            user_id,
            send_verification_email(&state, user_id, &email, return_to.as_deref()),
        )
        .await;
    }
    Ok(resend_verification_response())
}

async fn forgot_password(
    State(state): State<RegisterState>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, Response> {
    if !state.inner.auth.local_password_enabled {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Local email/password authentication is disabled.".to_string(),
        ));
    }
    let Some(email) = body
        .get("email")
        .and_then(Value::as_str)
        .map(|email| email.trim().to_lowercase())
    else {
        return Ok(forgot_password_response());
    };
    let row: Option<(Uuid, Option<String>, bool)> = sqlx::query!(
        "SELECT id, password_hash, is_active FROM users WHERE email = $1",
        &email
    )
    .fetch_optional(state.inner.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .map(|row| (row.id, row.password_hash, row.is_active));
    if let Some((user_id, Some(password_hash), true)) = row {
        deliver_auth_email_best_effort(
            AuthEmailFlow::PasswordReset,
            user_id,
            send_password_reset_email(&state, user_id, &email, &password_hash),
        )
        .await;
    }
    Ok(forgot_password_response())
}

async fn reset_password(
    State(state): State<RegisterState>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, Response> {
    if !state.inner.auth.local_password_enabled {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "Local email/password authentication is disabled.".to_string(),
        ));
    }
    let (Some(token), Some(new_password)) = (
        body.get("token").and_then(Value::as_str),
        body.get("new_password").and_then(Value::as_str),
    ) else {
        return Err(unauthorized("Invalid or expired reset token"));
    };
    if new_password.len() > 72 {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "password cannot be longer than 72 bytes".to_string(),
        ));
    }
    if let Some(reason) = password_strength_error(new_password) {
        return Err(error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            reason.to_string(),
        ));
    }
    let claims = decode_purpose_token(&state.inner.auth, token, "password_reset")
        .map_err(|_| unauthorized("Invalid or expired reset token"))?;
    let Some(pwd_fp) = claims.pwd_fp else {
        return Err(unauthorized("Invalid or expired reset token"));
    };
    let user_id =
        Uuid::parse_str(&claims.sub).map_err(|_| unauthorized("Invalid or expired reset token"))?;
    let new_hash = bcrypt::hash(new_password, bcrypt::DEFAULT_COST)
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut transaction = state
        .inner
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let current_user: Option<(Option<String>, bool)> =
        athena_core_control_service::query_as_checked!(
            "SELECT password_hash, is_active FROM users WHERE id = $1 FOR UPDATE",
            user_id
        )
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let Some((Some(current_hash), true)) = current_user else {
        return Err(unauthorized("Invalid or expired reset token"));
    };
    if password_fingerprint(&current_hash, &state.inner.auth.secret_key) != pwd_fp {
        return Err(unauthorized("Invalid or expired reset token"));
    }
    sqlx::query!(
        "UPDATE users SET password_hash = $2 WHERE id = $1",
        user_id,
        new_hash
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    // Revoke every live refresh token on password change.
    sqlx::query!(
        "UPDATE refresh_tokens SET revoked_at = now() \
         WHERE user_id = $1 AND revoked_at IS NULL",
        user_id
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(Json(
        json!({ "message": "Password updated. You can sign in." }),
    ))
}

// ---------------------------------------------------------------------------
// Endpoint runtime credentials are isolated from human sessions.
// ---------------------------------------------------------------------------

mod compute_endpoint;
pub use compute_endpoint::{
    compute_endpoint_auth_routes, issue_compute_endpoint_runtime_tokens, ComputeEndpointIdentity,
};

mod login_session;

pub use login_session::login_session_routes;

// ---------------------------------------------------------------------------
// The public auth-config read: what the login page renders.
// ---------------------------------------------------------------------------

mod config;
pub use config::config_routes;

#[cfg(test)]
mod tests;
