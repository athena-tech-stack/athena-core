//! OAuth authorization for external MCP clients. Existing browser login owns
//! human authentication. These resource-bound grants never authorize CLI or UI
//! requests, and no protocol state lives in an API replica.

use crate::{
    auth::{authenticate_human_user, AuthConfig},
    auth_routes::hash_token,
    config::CoreConfig,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Form, Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

const SCOPE: &str = "athena:tools";
const ACCESS_SECONDS: i64 = 900;

#[derive(Clone)]
pub(super) struct OAuthState {
    pool: PgPool,
    auth: AuthConfig,
    issuer: String,
    resource: String,
    authorize_url: String,
}

impl OAuthState {
    pub(super) fn new(pool: PgPool, config: &CoreConfig) -> Self {
        let issuer = config.public_server_url.trim_end_matches('/').to_owned();
        Self {
            pool,
            auth: config.auth.clone(),
            resource: format!("{issuer}/mcp"),
            issuer,
            authorize_url: format!("{}/auth/mcp", config.frontend_url.trim_end_matches('/')),
        }
    }

    pub(super) async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<super::Principal, OAuthError> {
        let token = headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token)
            .filter(|s| !s.is_empty());
        let user = if let Some(token) = token {
            sqlx::query_as!(super::Principal,
                "SELECT g.user_id, g.id AS grant_id, g.resource FROM mcp_oauth_tokens t JOIN mcp_oauth_grants g ON g.id = t.grant_id \
                 JOIN users u ON u.id = g.user_id WHERE t.token_hash = $1 AND t.kind = 'access' \
                 AND t.expires_at > now() AND g.expires_at > now() AND g.revoked_at IS NULL \
                 AND g.resource = $2 AND g.scope = $3 AND u.is_active = true",
                hash_token(token), self.resource, SCOPE
            ).fetch_optional(&self.pool).await?
        } else {
            None
        };
        user.ok_or_else(|| OAuthError { status: StatusCode::UNAUTHORIZED, code: "invalid_token",
            description: "Authorize this client to access Athena".into(),
            challenge: Some(format!("Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource/mcp\", scope=\"{SCOPE}\"", self.issuer)) })
    }
}

pub(super) fn routes(state: OAuthState) -> Router {
    Router::new()
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(resource_metadata),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(server_metadata),
        )
        .route("/api/mcp/oauth/register", post(register))
        .route(
            "/api/mcp/oauth/authorize",
            get(authorization_info).post(authorize),
        )
        .route("/api/mcp/oauth/token", post(token))
        .route("/api/mcp/oauth/revoke", post(revoke))
        .route("/api/mcp/oauth/grants", get(grants))
        .route(
            "/api/mcp/oauth/grants/:id",
            axum::routing::delete(revoke_grant),
        )
        .with_state(state)
}

#[derive(Debug)]
pub(super) struct OAuthError {
    status: StatusCode,
    code: &'static str,
    description: String,
    challenge: Option<String>,
}

fn invalid(code: &'static str, description: impl Into<String>) -> OAuthError {
    OAuthError {
        status: StatusCode::BAD_REQUEST,
        code,
        description: description.into(),
        challenge: None,
    }
}
impl From<sqlx::Error> for OAuthError {
    fn from(error: sqlx::Error) -> Self {
        tracing::error!(error = %error, "MCP OAuth storage failure");
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "server_error",
            description: "Authorization storage is unavailable".into(),
            challenge: None,
        }
    }
}
impl IntoResponse for OAuthError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            Json(json!({"error": self.code, "error_description": self.description})),
        )
            .into_response();
        if let Some(challenge) = self.challenge {
            response.headers_mut().insert(
                "www-authenticate",
                challenge.parse().expect("configured metadata URL"),
            );
        }
        response
            .headers_mut()
            .insert("cache-control", "no-store".parse().unwrap());
        response
    }
}

fn browser_error(error: OAuthError) -> Response {
    crate::ApplicationError::known_from_status(error.status, error.description).into_response()
}

fn no_store(value: Value) -> Response {
    (
        [("cache-control", "no-store"), ("pragma", "no-cache")],
        Json(value),
    )
        .into_response()
}
fn secret() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

async fn cleanup_credentials(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), sqlx::Error> {
    // Access-token replay has no security value after expiry. Consumed refresh
    // tokens remain until their grant ends so reuse can still revoke the grant.
    sqlx::query!("DELETE FROM mcp_oauth_tokens WHERE kind = 'access' AND expires_at <= now()")
        .execute(&mut **tx)
        .await?;
    sqlx::query!(
        "DELETE FROM mcp_oauth_grants WHERE expires_at <= now() OR revoked_at IS NOT NULL"
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "DELETE FROM mcp_oauth_clients client \
         WHERE client.created_at < now() - interval '24 hours' \
           AND NOT EXISTS (SELECT 1 FROM mcp_oauth_grants grant_row \
                           WHERE grant_row.client_id = client.id)"
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn resource_metadata(State(state): State<OAuthState>) -> Json<Value> {
    Json(
        json!({"resource":state.resource,"authorization_servers":[state.issuer],
        "scopes_supported":[SCOPE],"bearer_methods_supported":["header"],"resource_name":"Athena Labs"}),
    )
}
async fn server_metadata(State(state): State<OAuthState>) -> Json<Value> {
    Json(
        json!({"issuer":state.issuer,"authorization_endpoint":state.authorize_url,
        "token_endpoint":format!("{}/api/mcp/oauth/token",state.issuer),
        "registration_endpoint":format!("{}/api/mcp/oauth/register",state.issuer),
        "revocation_endpoint":format!("{}/api/mcp/oauth/revoke",state.issuer),
        "response_types_supported":["code"],"grant_types_supported":["authorization_code","refresh_token"],
        "token_endpoint_auth_methods_supported":["none"],"revocation_endpoint_auth_methods_supported":["none"],
        "code_challenge_methods_supported":["S256"],"scopes_supported":[SCOPE],
        "authorization_response_iss_parameter_supported":true}),
    )
}

#[derive(Deserialize)]
struct Registration {
    #[serde(default = "default_client_name")]
    client_name: String,
    redirect_uris: Vec<String>,
    token_endpoint_auth_method: Option<String>,
    grant_types: Option<Vec<String>>,
    response_types: Option<Vec<String>>,
}

fn default_client_name() -> String {
    "External agent".to_owned()
}

fn canonical_registration_id(client_name: &str, redirect_uris: &[String]) -> String {
    let mut digest = Sha256::new();
    digest.update((client_name.len() as u64).to_be_bytes());
    digest.update(client_name.as_bytes());
    for redirect_uri in redirect_uris {
        digest.update((redirect_uri.len() as u64).to_be_bytes());
        digest.update(redirect_uri.as_bytes());
    }
    format!("mcp_{:x}", digest.finalize())
}

fn redirect_matches(registered: &str, requested: &str) -> bool {
    if registered == requested {
        return true;
    }
    // RFC 8252 permits the native client's ephemeral loopback port to vary.
    // The code is still bound to the exact URI approved for this grant.
    if !valid_redirect(requested) {
        return false;
    }
    let (Ok(mut registered), Ok(mut requested)) =
        (url::Url::parse(registered), url::Url::parse(requested))
    else {
        return false;
    };
    if registered.scheme() != "http" || requested.scheme() != "http" {
        return false;
    }
    registered.set_port(None).expect("HTTP URL");
    requested.set_port(None).expect("HTTP URL");
    registered == requested
}

fn valid_redirect(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    let loopback = matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
        || matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback());
    value.len() <= 2048
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https" || url.scheme() == "http" && loopback)
}

async fn register(
    State(state): State<OAuthState>,
    input: Result<Json<Registration>, axum::extract::rejection::JsonRejection>,
) -> Result<Response, OAuthError> {
    let Json(input) =
        input.map_err(|_| invalid("invalid_client_metadata", "Invalid client registration"))?;
    let redirect_uri_count = input.redirect_uris.len();
    let client_name = input.client_name.trim().to_owned();
    let mut redirect_uris = input.redirect_uris;
    redirect_uris.sort();
    redirect_uris.dedup();
    if client_name.is_empty()
        || client_name.len() > 200
        || redirect_uris.is_empty()
        || redirect_uri_count > 10
        || !redirect_uris.iter().all(|uri| valid_redirect(uri))
    {
        return Err(invalid(
            "invalid_client_metadata",
            "Provide a client name and exact HTTPS or loopback HTTP redirect URIs",
        ));
    }
    if input
        .token_endpoint_auth_method
        .as_deref()
        .is_some_and(|m| m != "none")
        || input.grant_types.as_ref().is_some_and(|types| {
            types.is_empty()
                || types
                    .iter()
                    .any(|t| t != "authorization_code" && t != "refresh_token")
        })
        || input
            .response_types
            .as_ref()
            .is_some_and(|types| types != &["code"])
    {
        return Err(invalid("invalid_client_metadata", "This server supports public clients using authorization code with PKCE and refresh tokens"));
    }
    let id = canonical_registration_id(&client_name, &redirect_uris);
    let uris = json!(redirect_uris);
    let mut transaction = state.pool.begin().await?;
    cleanup_credentials(&mut transaction).await?;
    sqlx::query!(
        "INSERT INTO mcp_oauth_clients (id, name, redirect_uris) VALUES ($1, $2, $3) \
         ON CONFLICT (id) DO UPDATE \
         SET name = EXCLUDED.name, redirect_uris = EXCLUDED.redirect_uris",
        id,
        client_name,
        uris
    )
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await?;
    let mut response = no_store(
        json!({"client_id":id,"client_name":client_name,"redirect_uris":redirect_uris,
        "token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}),
    );
    *response.status_mut() = StatusCode::CREATED;
    Ok(response)
}

#[derive(Clone, Deserialize, Serialize)]
struct Authorization {
    client_id: String,
    redirect_uri: String,
    response_type: String,
    code_challenge: String,
    code_challenge_method: String,
    resource: String,
    scope: Option<String>,
    state: Option<String>,
}

async fn check_authorization(
    state: &OAuthState,
    input: &Authorization,
) -> Result<String, OAuthError> {
    if input.response_type != "code"
        || input.code_challenge_method != "S256"
        || URL_SAFE_NO_PAD
            .decode(&input.code_challenge)
            .ok()
            .is_none_or(|bytes| bytes.len() != 32)
        || input.resource != state.resource
        || input.scope.as_deref().is_some_and(|scope| scope != SCOPE)
        || input.state.as_ref().is_some_and(|s| s.len() > 4096)
    {
        return Err(invalid(
            "invalid_request",
            "Authorization requires code, S256 PKCE, and this MCP resource and scope",
        ));
    }
    let client = sqlx::query!(
        "SELECT client.name, client.redirect_uris FROM mcp_oauth_clients client \
         WHERE client.id = $1 \
           AND (client.created_at >= now() - interval '24 hours' \
                OR EXISTS (SELECT 1 FROM mcp_oauth_grants grant_row \
                           WHERE grant_row.client_id = client.id))",
        input.client_id
    )
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| invalid("invalid_client", "Unknown client"))?;
    if !client.redirect_uris.as_array().is_some_and(|uris| {
        uris.iter().any(|uri| {
            uri.as_str()
                .is_some_and(|registered| redirect_matches(registered, &input.redirect_uri))
        })
    }) {
        return Err(invalid(
            "invalid_request",
            "Redirect URI does not match the client registration",
        ));
    }
    Ok(client.name)
}

async fn authorization_info(
    State(state): State<OAuthState>,
    headers: HeaderMap,
    crate::ApiQuery(input): crate::ApiQuery<Authorization>,
) -> Result<Response, Response> {
    authenticate_human_user(&state.pool, &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let name = check_authorization(&state, &input)
        .await
        .map_err(browser_error)?;
    Ok(no_store(
        json!({"client_name":name,"redirect_uri":input.redirect_uri,"resource":state.resource,"scope":SCOPE}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Consent {
    request: Authorization,
    approve: bool,
}

async fn authorize(
    State(state): State<OAuthState>,
    headers: HeaderMap,
    crate::ApiJson(consent): crate::ApiJson<Consent>,
) -> Result<Response, Response> {
    let user = authenticate_human_user(&state.pool, &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let input = consent.request;
    check_authorization(&state, &input)
        .await
        .map_err(browser_error)?;
    let mut redirect = url::Url::parse(&input.redirect_uri).expect("registered URL");
    if consent.approve {
        let code = secret();
        let now = Utc::now();
        sqlx::query!(
            "INSERT INTO mcp_oauth_grants (id,user_id,client_id,resource,scope,redirect_uri,code_hash,code_challenge,code_expires_at,expires_at) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            Uuid::new_v4(), user.user_id, input.client_id, state.resource, SCOPE, input.redirect_uri,
            hash_token(&code), input.code_challenge, now + Duration::minutes(5), now + Duration::days(30)
        ).execute(&state.pool).await.map_err(|e| browser_error(e.into()))?;
        redirect.query_pairs_mut().append_pair("code", &code);
    } else {
        redirect
            .query_pairs_mut()
            .append_pair("error", "access_denied");
    }
    if let Some(value) = input.state {
        redirect.query_pairs_mut().append_pair("state", &value);
    }
    redirect.query_pairs_mut().append_pair("iss", &state.issuer);
    Ok(no_store(json!({"redirect_uri":redirect.as_str()})))
}

#[derive(Deserialize)]
struct TokenRequest {
    grant_type: String,
    client_id: String,
    resource: String,
    scope: Option<String>,
    code: Option<String>,
    redirect_uri: Option<String>,
    code_verifier: Option<String>,
    refresh_token: Option<String>,
}

async fn token(
    State(state): State<OAuthState>,
    input: Result<Form<TokenRequest>, axum::extract::rejection::FormRejection>,
) -> Result<Response, OAuthError> {
    let Form(input) = input.map_err(|_| invalid("invalid_request", "Invalid token request"))?;
    if input.resource != state.resource {
        return Err(invalid(
            "invalid_target",
            "Token is restricted to this MCP resource",
        ));
    }
    if input.scope.as_deref().is_some_and(|s| s != SCOPE) {
        return Err(invalid("invalid_scope", "Unsupported scope"));
    }
    let mut tx = state.pool.begin().await?;
    cleanup_credentials(&mut tx).await?;
    let now = Utc::now();
    let (grant_id, expires_at) = match input.grant_type.as_str() {
        "authorization_code" => {
            let code = input
                .code
                .as_deref()
                .ok_or_else(|| invalid("invalid_request", "code is required"))?;
            let verifier = input
                .code_verifier
                .as_deref()
                .ok_or_else(|| invalid("invalid_request", "code_verifier is required"))?;
            if !(43..=128).contains(&verifier.len())
                || !verifier
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
            {
                return Err(invalid("invalid_grant", "Invalid PKCE verifier"));
            }
            let grant = sqlx::query!(
                "SELECT g.id,g.client_id,g.resource,g.redirect_uri,g.code_challenge,g.code_expires_at,g.code_consumed_at,g.expires_at,g.revoked_at \
                 FROM mcp_oauth_grants g JOIN users u ON u.id = g.user_id WHERE g.code_hash = $1 AND u.is_active = true FOR UPDATE OF g",
                hash_token(code)
            ).fetch_optional(&mut *tx).await?.ok_or_else(|| invalid("invalid_grant", "Invalid authorization code"))?;
            if grant.client_id != input.client_id
                || grant.resource != input.resource
                || Some(&grant.redirect_uri) != input.redirect_uri.as_ref()
                || grant.code_challenge
                    != URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
            {
                return Err(invalid(
                    "invalid_grant",
                    "Authorization code does not match the client, redirect, resource, or verifier",
                ));
            }
            if grant.code_consumed_at.is_some() {
                revoke_in_transaction(&mut tx, grant.id).await?;
                tx.commit().await?;
                return Err(invalid(
                    "invalid_grant",
                    "Authorization code was already used; authorize again",
                ));
            }
            if grant.code_expires_at <= now || grant.expires_at <= now || grant.revoked_at.is_some()
            {
                return Err(invalid(
                    "invalid_grant",
                    "Authorization code expired or was revoked",
                ));
            }
            sqlx::query!(
                "UPDATE mcp_oauth_grants SET code_consumed_at = now() WHERE id = $1",
                grant.id
            )
            .execute(&mut *tx)
            .await?;
            (grant.id, grant.expires_at)
        }
        "refresh_token" => {
            let refresh = input
                .refresh_token
                .as_deref()
                .ok_or_else(|| invalid("invalid_request", "refresh_token is required"))?;
            let hash = hash_token(refresh);
            let grant = sqlx::query!(
                "SELECT g.id,g.client_id,g.resource,g.expires_at,g.revoked_at,t.consumed_at,t.expires_at AS token_expires_at \
                 FROM mcp_oauth_tokens t JOIN mcp_oauth_grants g ON g.id = t.grant_id JOIN users u ON u.id = g.user_id \
                 WHERE t.token_hash = $1 AND t.kind = 'refresh' AND u.is_active = true FOR UPDATE OF g,t", hash
            ).fetch_optional(&mut *tx).await?.ok_or_else(|| invalid("invalid_grant", "Invalid refresh token"))?;
            if grant.client_id != input.client_id || grant.resource != input.resource {
                return Err(invalid(
                    "invalid_grant",
                    "Refresh token belongs to another client or resource",
                ));
            }
            if grant.consumed_at.is_some() {
                revoke_in_transaction(&mut tx, grant.id).await?;
                tx.commit().await?;
                return Err(invalid(
                    "invalid_grant",
                    "Refresh token was already used; authorize again",
                ));
            }
            if grant.expires_at <= now
                || grant.token_expires_at <= now
                || grant.revoked_at.is_some()
            {
                return Err(invalid(
                    "invalid_grant",
                    "Refresh token expired or was revoked",
                ));
            }
            sqlx::query!(
                "UPDATE mcp_oauth_tokens SET consumed_at = now() WHERE token_hash = $1",
                hash
            )
            .execute(&mut *tx)
            .await?;
            (grant.id, grant.expires_at)
        }
        _ => {
            return Err(invalid(
                "unsupported_grant_type",
                "Use authorization_code or refresh_token",
            ))
        }
    };
    let access = secret();
    let refresh = secret();
    let access_expiry = (now + Duration::seconds(ACCESS_SECONDS)).min(expires_at);
    sqlx::query!(
        "INSERT INTO mcp_oauth_tokens (token_hash,grant_id,kind,expires_at) VALUES ($1,$2,'access',$3),($4,$2,'refresh',$5)",
        hash_token(&access), grant_id, access_expiry, hash_token(&refresh), expires_at
    ).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(no_store(
        json!({"access_token":access,"token_type":"Bearer","expires_in":(access_expiry-now).num_seconds(),
        "refresh_token":refresh,"scope":SCOPE}),
    ))
}

async fn revoke_in_transaction(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        "UPDATE mcp_oauth_grants SET revoked_at = now() WHERE id = $1",
        id
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[derive(Deserialize)]
struct Revocation {
    client_id: String,
    token: String,
}
async fn revoke(
    State(state): State<OAuthState>,
    input: Result<Form<Revocation>, axum::extract::rejection::FormRejection>,
) -> Result<Response, OAuthError> {
    let Form(input) =
        input.map_err(|_| invalid("invalid_request", "Invalid revocation request"))?;
    sqlx::query!(
        "UPDATE mcp_oauth_grants SET revoked_at = now() WHERE client_id = $1 AND id IN \
         (SELECT grant_id FROM mcp_oauth_tokens WHERE token_hash = $2)",
        input.client_id,
        hash_token(&input.token)
    )
    .execute(&state.pool)
    .await?;
    Ok(no_store(json!({})))
}

async fn grants(State(state): State<OAuthState>, headers: HeaderMap) -> Result<Response, Response> {
    let user = authenticate_human_user(&state.pool, &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let rows = sqlx::query!(
        "SELECT g.id,c.name,g.created_at,g.expires_at FROM mcp_oauth_grants g JOIN mcp_oauth_clients c ON c.id = g.client_id \
         WHERE g.user_id = $1 AND g.revoked_at IS NULL AND g.expires_at > now() AND g.code_consumed_at IS NOT NULL ORDER BY g.created_at DESC", user.user_id
    ).fetch_all(&state.pool).await.map_err(|e| browser_error(e.into()))?;
    Ok(no_store(
        json!({"grants": rows.into_iter().map(|r| json!({"id":r.id,"client_name":r.name,"created_at":r.created_at,"expires_at":r.expires_at})).collect::<Vec<_>>()}),
    ))
}
async fn revoke_grant(
    State(state): State<OAuthState>,
    headers: HeaderMap,
    crate::ApiPath(id): crate::ApiPath<Uuid>,
) -> Result<StatusCode, Response> {
    let user = authenticate_human_user(&state.pool, &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    sqlx::query!(
        "UPDATE mcp_oauth_grants SET revoked_at = now() WHERE id = $1 AND user_id = $2",
        id,
        user.user_id
    )
    .execute(&state.pool)
    .await
    .map_err(|e| browser_error(e.into()))?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_native_loopback_ports_may_vary() {
        assert!(redirect_matches(
            "http://127.0.0.1:1000/callback",
            "http://127.0.0.1:2000/callback"
        ));
        assert!(!redirect_matches(
            "http://127.0.0.1:1000/callback",
            "http://127.0.0.1:2000/other"
        ));
        assert!(!redirect_matches(
            "https://client.test/callback",
            "https://client.test:8000/callback"
        ));
        assert!(!redirect_matches(
            "http://127.0.0.1:1000/callback",
            "http://127.0.0.2:2000/callback"
        ));
        assert!(!redirect_matches(
            "http://127.0.0.1:1000/callback",
            "http://127.0.0.1:2000/callback#fragment"
        ));
    }
    #[test]
    fn redirects_are_exact_web_or_native_loopback_urls() {
        for good in [
            "https://claude.ai/api/mcp/auth_callback",
            "http://127.0.0.1:4321/callback",
            "http://[::1]:9000/callback",
        ] {
            assert!(valid_redirect(good), "{good}");
        }
        for bad in [
            "http://example.com/callback",
            "http://localhost/callback",
            "https://user:password@example.com",
            "https://example.com/#fragment",
            "javascript:alert(1)",
            "file:///tmp/token",
        ] {
            assert!(!valid_redirect(bad), "{bad}");
        }
    }

    #[test]
    fn canonical_client_identity_is_order_independent() {
        let first = vec![
            "https://client.test/second".to_owned(),
            "https://client.test/first".to_owned(),
        ];
        let second = vec![
            "https://client.test/first".to_owned(),
            "https://client.test/second".to_owned(),
        ];
        let mut first = first;
        first.sort();
        assert_eq!(
            canonical_registration_id("Client", &first),
            canonical_registration_id("Client", &second)
        );
    }
}
