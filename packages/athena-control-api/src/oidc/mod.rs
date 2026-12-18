//! Native OIDC: the authorization-code flow with the signed-state cookie,
//! discovery-issuer matching, JWKS-verified ID tokens (RS256/ES256), and the
//! identity-link decision tree over the edition seam's registration trait.

use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use axum::{
    extract::State,
    http::{header, HeaderMap},
    response::{IntoResponse, Redirect, Response},
    routing::get,
    Router,
};
use jsonwebtoken::{decode, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

use crate::auth::AuthConfig;
use crate::edition::EditionExtension;

pub const MODULE_OWNER: &str = "OIDC login";

const STATE_COOKIE: &str = "athena_oidc_state";
const STATE_TTL_SECONDS: i64 = 600;

#[derive(Clone)]
struct OidcState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    config: OidcRouteConfig,
}

#[derive(Clone)]
pub struct OidcRouteConfig {
    providers: Vec<crate::config::OidcProviderConfig>,
    frontend_url: String,
    public_server_url: String,
}

impl OidcRouteConfig {
    pub fn new(
        providers: Vec<crate::config::OidcProviderConfig>,
        frontend_url: impl Into<String>,
        public_server_url: impl Into<String>,
    ) -> Self {
        Self {
            providers,
            frontend_url: frontend_url.into().trim_end_matches('/').to_string(),
            public_server_url: public_server_url.into().trim_end_matches('/').to_string(),
        }
    }

    pub fn from_core(config: &crate::config::CoreConfig) -> Self {
        Self::new(
            config.oidc_providers.clone(),
            config.frontend_url.clone(),
            config.public_server_url.clone(),
        )
    }

    fn provider(&self, provider_id: &str) -> Option<crate::config::OidcProviderConfig> {
        self.providers
            .iter()
            .find(|provider| provider.id == provider_id)
            .cloned()
    }
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
    config: OidcRouteConfig,
) -> Router {
    let state = OidcState {
        store,
        auth,
        edition,
        config,
    };
    Router::new()
        .route("/api/auth/oidc/:provider_id/start", get(oidc_start))
        .route("/api/auth/oidc/:provider_id/callback", get(oidc_callback))
        .with_state(state)
}

/// safe_auth_return_to parity: same-origin paths only.
fn safe_return_to(value: Option<&str>) -> String {
    let value = value.map(str::trim).unwrap_or("/auth/complete");
    if !value.starts_with('/') || value.starts_with("//") {
        return "/auth/complete".to_string();
    }
    value.to_string()
}

fn error_redirect(config: &OidcRouteConfig, code: &str) -> Response {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("auth_error", code)
        .finish();
    Redirect::temporary(&format!("{}/login?{query}", config.frontend_url)).into_response()
}

fn cookie_security_suffix(auth: &AuthConfig) -> &'static str {
    if auth.secure_cookies {
        "; Secure"
    } else {
        ""
    }
}

fn state_cookie(auth: &AuthConfig, value: &str, max_age: i64) -> String {
    format!(
        "{STATE_COOKIE}={value}; HttpOnly; SameSite=Lax; Max-Age={max_age}; Path=/{}",
        cookie_security_suffix(auth),
    )
}

#[derive(Serialize, Deserialize)]
struct StateClaims {
    #[serde(rename = "type")]
    token_type: String,
    provider_id: String,
    return_to: String,
    nonce: String,
    state: String,
    iat: i64,
    exp: i64,
}

async fn fetch_discovery(config: &OidcRouteConfig, issuer: &str) -> Result<Value, Response> {
    let url = format!(
        "{}/.well-known/openid-configuration",
        issuer.trim_end_matches('/')
    );
    let response = reqwest::Client::new()
        .get(&url)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
        .map_err(|_| error_redirect(config, "oidc_provider_error"))?;
    if !response.status().is_success() {
        return Err(error_redirect(config, "oidc_provider_error"));
    }
    let metadata: Value = response
        .json()
        .await
        .map_err(|_| error_redirect(config, "oidc_provider_error"))?;
    if metadata.get("issuer").and_then(Value::as_str) != Some(issuer.trim_end_matches('/')) {
        return Err(error_redirect(config, "oidc_provider_error"));
    }
    Ok(metadata)
}

fn random_token() -> String {
    use base64::Engine as _;
    let mut bytes = [0u8; 24];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(&Uuid::new_v4().as_bytes()[..8]);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

async fn oidc_start(
    State(state): State<OidcState>,
    crate::ApiPath(provider_id): crate::ApiPath<String>,
    crate::ApiQuery(params): crate::ApiQuery<HashMap<String, String>>,
) -> Result<Response, Response> {
    let Some(provider) = state.config.provider(&provider_id) else {
        return Err(error_redirect(&state.config, "oidc_provider_error"));
    };
    let metadata = fetch_discovery(&state.config, &provider.issuer).await?;
    let Some(authorization_endpoint) = metadata
        .get("authorization_endpoint")
        .and_then(Value::as_str)
    else {
        return Err(error_redirect(&state.config, "oidc_provider_error"));
    };
    let return_to = safe_return_to(params.get("return_to").map(String::as_str));
    let nonce = random_token();
    let csrf_state = random_token();
    let now = chrono::Utc::now().timestamp();
    let state_token = state
        .auth
        .encode_token(&StateClaims {
            token_type: "oidc_state".to_string(),
            provider_id: provider.id.clone(),
            return_to,
            nonce: nonce.clone(),
            state: csrf_state,
            iat: now,
            exp: now + STATE_TTL_SECONDS,
        })
        .map_err(|_| error_redirect(&state.config, "oidc_provider_error"))?;

    let callback_url = format!(
        "{}/api/auth/oidc/{}/callback",
        state.config.public_server_url, provider.id
    );
    let authorize_url = format!(
        "{authorization_endpoint}?{}",
        url::form_urlencoded::Serializer::new(String::new())
            .append_pair("response_type", "code")
            .append_pair("client_id", &provider.client_id)
            .append_pair("redirect_uri", &callback_url)
            .append_pair("scope", &provider.scopes.join(" "))
            .append_pair("state", &state_token)
            .append_pair("nonce", &nonce)
            .finish()
    );
    let cookie = state_cookie(&state.auth, &state_token, STATE_TTL_SECONDS);
    let mut response = Redirect::temporary(&authorize_url).into_response();
    response
        .headers_mut()
        .insert(header::SET_COOKIE, cookie.parse().unwrap());
    Ok(response)
}

/// The JWKS-verified ID-token claims.
async fn verify_id_token(
    config: &OidcRouteConfig,
    id_token: &str,
    jwks_uri: &str,
    audience: &str,
    issuer: &str,
) -> Result<Value, Response> {
    let jwks: Value = reqwest::Client::new()
        .get(jwks_uri)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
        .map_err(|_| error_redirect(config, "oidc_provider_error"))?
        .json()
        .await
        .map_err(|_| error_redirect(config, "oidc_provider_error"))?;
    let header = jsonwebtoken::decode_header(id_token)
        .map_err(|_| error_redirect(config, "oidc_invalid_token"))?;
    if !matches!(
        header.alg,
        jsonwebtoken::Algorithm::RS256 | jsonwebtoken::Algorithm::ES256
    ) {
        return Err(error_redirect(config, "oidc_invalid_token"));
    }
    let keys = jwks
        .get("keys")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let jwk_value = keys
        .into_iter()
        .find(|key| {
            header.kid.is_none() || key.get("kid").and_then(Value::as_str) == header.kid.as_deref()
        })
        .ok_or_else(|| error_redirect(config, "oidc_invalid_token"))?;
    let jwk: jsonwebtoken::jwk::Jwk = serde_json::from_value(jwk_value)
        .map_err(|_| error_redirect(config, "oidc_invalid_token"))?;
    let decoding_key =
        DecodingKey::from_jwk(&jwk).map_err(|_| error_redirect(config, "oidc_invalid_token"))?;
    let mut validation = Validation::new(header.alg);
    validation.leeway = 0;
    validation.set_audience(&[audience]);
    validation.set_issuer(&[issuer]);
    let data = decode::<Value>(id_token, &decoding_key, &validation)
        .map_err(|_| error_redirect(config, "oidc_invalid_token"))?;
    Ok(data.claims)
}

async fn oidc_callback(
    State(state): State<OidcState>,
    crate::ApiPath(provider_id): crate::ApiPath<String>,
    crate::ApiQuery(params): crate::ApiQuery<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Response, Response> {
    if params.contains_key("error") {
        return Ok(error_redirect(&state.config, "oidc_provider_error"));
    }
    let (Some(code), Some(state_param)) = (params.get("code"), params.get("state")) else {
        return Ok(error_redirect(&state.config, "oidc_missing_response"));
    };
    let cookie_state = headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|cookies| {
            cookies.split(';').find_map(|cookie| {
                cookie
                    .trim()
                    .strip_prefix(&format!("{STATE_COOKIE}="))
                    .map(str::to_string)
            })
        });
    if cookie_state.as_deref() != Some(state_param.as_str()) {
        return Ok(error_redirect(&state.config, "oidc_invalid_state"));
    }
    let state_claims = match state.auth.decode_token::<StateClaims>(state_param) {
        Ok(claims) => claims,
        Err(_) => return Ok(error_redirect(&state.config, "oidc_invalid_state")),
    };
    if state_claims.token_type != "oidc_state" || state_claims.provider_id != provider_id {
        return Ok(error_redirect(&state.config, "oidc_invalid_state"));
    }
    let Some(provider) = state.config.provider(&provider_id) else {
        return Ok(error_redirect(&state.config, "oidc_provider_error"));
    };

    // The code exchange.
    let metadata = fetch_discovery(&state.config, &provider.issuer).await?;
    let (Some(token_endpoint), Some(jwks_uri)) = (
        metadata.get("token_endpoint").and_then(Value::as_str),
        metadata.get("jwks_uri").and_then(Value::as_str),
    ) else {
        return Ok(error_redirect(&state.config, "oidc_provider_error"));
    };
    let callback_url = format!(
        "{}/api/auth/oidc/{}/callback",
        state.config.public_server_url, provider.id
    );
    let token_response = reqwest::Client::new()
        .post(token_endpoint)
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", code.as_str()),
            ("redirect_uri", callback_url.as_str()),
            ("client_id", provider.client_id.as_str()),
            ("client_secret", provider.client_secret.as_str()),
        ])
        .header(header::ACCEPT, "application/json")
        .timeout(std::time::Duration::from_secs(15))
        .send()
        .await
        .map_err(|_| error_redirect(&state.config, "oidc_provider_error"))?;
    if !token_response.status().is_success() {
        return Ok(error_redirect(&state.config, "oidc_provider_error"));
    }
    let token_data: Value = token_response
        .json()
        .await
        .map_err(|_| error_redirect(&state.config, "oidc_provider_error"))?;
    let Some(id_token) = token_data.get("id_token").and_then(Value::as_str) else {
        return Ok(error_redirect(&state.config, "oidc_provider_error"));
    };
    let claims = verify_id_token(
        &state.config,
        id_token,
        jwks_uri,
        &provider.client_id,
        provider.issuer.trim_end_matches('/'),
    )
    .await?;
    if claims.get("nonce").and_then(Value::as_str) != Some(state_claims.nonce.as_str()) {
        return Ok(error_redirect(&state.config, "oidc_invalid_state"));
    }
    let (Some(subject), Some(email)) = (
        claims.get("sub").and_then(Value::as_str),
        claims.get("email").and_then(Value::as_str),
    ) else {
        return Ok(error_redirect(&state.config, "oidc_provider_error"));
    };
    let Ok(email) = athena_core_control::email::normalize_email_address(email) else {
        return Ok(error_redirect(&state.config, "oidc_provider_error"));
    };
    let email_verified = claims
        .get("email_verified")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let display_name = claims.get("name").and_then(Value::as_str);
    let issuer = claims
        .get("iss")
        .and_then(Value::as_str)
        .unwrap_or(provider.issuer.trim_end_matches('/'))
        .to_string();

    // Serialize the full identity decision and commit the user, personal team,
    // edition state, link metadata, and refresh credential as one unit.
    let pool = state.store.pool();
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("athena:oidc-identity:{}:{issuer}:{subject}", provider.id)
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
    let linked = sqlx::query!(
        "SELECT id, user_id FROM identity_links \
         WHERE provider_id = $1 AND issuer = $2 AND subject = $3 FOR UPDATE",
        &provider.id,
        &issuer,
        subject,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;

    let (identity_id, user_id) = if let Some(linked) = linked {
        let identity_id = linked.id;
        let user_id = linked.user_id;
        let active = sqlx::query_scalar!(
            "SELECT is_active FROM users WHERE id = $1 FOR UPDATE",
            user_id,
        )
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
        if !active.unwrap_or(false) {
            return Ok(error_redirect(&state.config, "oidc_account_inactive"));
        }
        (identity_id, user_id)
    } else {
        if !email_verified {
            return Ok(error_redirect(&state.config, "oidc_email_unverified"));
        }
        sqlx::query!(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            format!("athena:oidc-email:{email}"),
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
        let existing = sqlx::query!(
            "SELECT id, is_active FROM users WHERE email = $1 FOR UPDATE",
            &email,
        )
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
        let user_id = match existing {
            Some(existing) if !existing.is_active => {
                return Ok(error_redirect(&state.config, "oidc_account_inactive"));
            }
            Some(existing) => {
                if !provider.auto_link_verified_email {
                    return Ok(error_redirect(&state.config, "oidc_account_not_linked"));
                }
                existing.id
            }
            None => {
                let admission = state
                    .edition
                    .limits
                    .check_registration(&mut transaction, &email)
                    .await
                    .map_err(|error| store_error_redirect(&state.config, error))?;
                if !admission.allowed {
                    return Ok(error_redirect(&state.config, "registration_closed"));
                }
                let user_id = Uuid::new_v4();
                let personal_team =
                    crate::teams::service::personal_team_spec(user_id, &email, display_name);
                athena_core_control_service::store::teams::create_team(
                    &mut transaction,
                    personal_team.id,
                    &personal_team.name,
                    &personal_team.slug,
                )
                .await
                .map_err(|_| error_redirect(&state.config, "oidc_provider_error"))?;
                sqlx::query!(
                    "INSERT INTO users \
                         (id, email, display_name, is_active, email_verified, \
                          personal_team_id, selected_team_id, created_at) \
                     VALUES ($1, $2, $3, true, true, $4, $4, now())",
                    user_id,
                    &email,
                    display_name,
                    personal_team.id,
                )
                .execute(&mut *transaction)
                .await
                .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
                athena_core_control_service::store::teams::add_initial_admin(
                    &mut transaction,
                    personal_team.id,
                    user_id,
                )
                .await
                .map_err(|_| error_redirect(&state.config, "oidc_provider_error"))?;
                state
                    .edition
                    .team_hooks
                    .initialize_team(&mut transaction, personal_team.id)
                    .await
                    .map_err(|_| error_redirect(&state.config, "oidc_provider_error"))?;
                state
                    .edition
                    .team_hooks
                    .initialize_team_entitlements(&mut transaction, personal_team.id)
                    .await
                    .map_err(|_| error_redirect(&state.config, "oidc_provider_error"))?;
                user_id
            }
        };
        let identity_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO identity_links \
                 (id, user_id, provider_id, issuer, subject, email, email_verified, \
                  display_name, raw_claims, last_login_at, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now(), now(), now())",
            identity_id,
            user_id,
            &provider.id,
            &issuer,
            subject,
            &email,
            email_verified,
            display_name,
            &claims,
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
        (identity_id, user_id)
    };

    sqlx::query!(
        "UPDATE identity_links SET email = $2, email_verified = $3, display_name = $4, \
             raw_claims = $5, last_login_at = now(), updated_at = now() WHERE id = $1",
        identity_id,
        &email,
        email_verified,
        display_name,
        &claims,
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
    sqlx::query!(
        "UPDATE users SET email_verified = email_verified OR $2, last_login_at = now(), \
             updated_at = now() WHERE id = $1",
        user_id,
        email_verified,
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
    let (_, refresh_token) = crate::auth_routes::issue_browser_session_on(
        &mut transaction,
        &state.auth,
        user_id,
        athena_core_control::FailureCertainty::Known,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|error| store_error_redirect(&state.config, StoreError::from(error)))?;
    let mut response = Redirect::temporary(&format!(
        "{}{}",
        state.config.frontend_url, state_claims.return_to
    ))
    .into_response();
    response.headers_mut().append(
        header::SET_COOKIE,
        crate::auth_routes::refresh_cookie_value(&state.auth, &refresh_token)
            .parse()
            .unwrap(),
    );
    response.headers_mut().append(
        header::SET_COOKIE,
        state_cookie(&state.auth, "", 0).parse().unwrap(),
    );
    Ok(response)
}

fn store_error_redirect(config: &OidcRouteConfig, _error: StoreError) -> Response {
    error_redirect(config, "oidc_provider_error")
}
