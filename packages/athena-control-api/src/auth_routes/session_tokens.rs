use super::{error_response, outcome_unknown_store_error, store_error};
use crate::auth::AuthConfig;
use athena_core_control::FailureCertainty;
use athena_core_control_service::store::StoreError;
use axum::{http::StatusCode, response::Response};
use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Serialize)]
struct Claims {
    sub: String,
    exp: i64,
    #[serde(rename = "type")]
    token_type: &'static str,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    jti: Option<String>,
}

pub(super) fn issue_token(
    auth: &AuthConfig,
    user_id: Uuid,
    minutes: i64,
    token_type: &'static str,
) -> Result<String, Response> {
    let claims = Claims {
        sub: user_id.to_string(),
        exp: (chrono::Utc::now() + chrono::Duration::minutes(minutes)).timestamp(),
        token_type,
        jti: None,
    };
    auth.encode_token(&claims)
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

pub(super) fn issue_refresh_token(
    auth: &AuthConfig,
    user_id: Uuid,
) -> Result<(Uuid, String), Response> {
    let id = Uuid::new_v4();
    let claims = Claims {
        sub: user_id.to_string(),
        exp: (chrono::Utc::now() + chrono::Duration::minutes(auth.refresh_token_expire_minutes))
            .timestamp(),
        token_type: "refresh",
        jti: Some(id.to_string()),
    };
    let token = auth
        .encode_token(&claims)
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    Ok((id, token))
}

pub fn hash_token(raw: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// Issue a browser session pair and persist the refresh row (login parity).
pub async fn issue_browser_session(
    pool: &sqlx::PgPool,
    auth: &AuthConfig,
    user_id: Uuid,
) -> Result<(String, String), Response> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    issue_browser_session_on(&mut connection, auth, user_id, FailureCertainty::Unknown).await
}

pub(crate) async fn issue_browser_session_on(
    connection: &mut sqlx::PgConnection,
    auth: &AuthConfig,
    user_id: Uuid,
    persistence_failure_certainty: FailureCertainty,
) -> Result<(String, String), Response> {
    let access_token = issue_token(auth, user_id, auth.access_token_expire_minutes, "access")?;
    let (refresh_id, refresh_token) = issue_refresh_token(auth, user_id)?;
    sqlx::query!(
        "INSERT INTO refresh_tokens (id, user_id, token_hash, expires_at, created_at) \
         VALUES ($1, $2, $3, now() + ($4 || ' minutes')::interval, now())",
        refresh_id,
        user_id,
        hash_token(&refresh_token),
        auth.refresh_token_expire_minutes.to_string()
    )
    .execute(connection)
    .await
    .map_err(|error| match persistence_failure_certainty {
        FailureCertainty::Known => store_error(StoreError::from(error)),
        FailureCertainty::Unknown => outcome_unknown_store_error(StoreError::from(error)),
    })?;
    Ok((access_token, refresh_token))
}

pub fn refresh_cookie_value(auth: &AuthConfig, raw_refresh: &str) -> String {
    refresh_cookie(auth, raw_refresh)
}

fn cookie_security_suffix(auth: &AuthConfig) -> &'static str {
    if auth.secure_cookies {
        "; Secure"
    } else {
        ""
    }
}

pub(super) fn refresh_cookie(auth: &AuthConfig, raw_refresh: &str) -> String {
    format!(
        "refresh_token={raw_refresh}; HttpOnly; SameSite=Lax; Max-Age={}; Path=/api/auth{}",
        auth.refresh_token_expire_minutes * 60,
        cookie_security_suffix(auth),
    )
}

pub(super) fn clear_refresh_cookie(auth: &AuthConfig) -> String {
    format!(
        "refresh_token=; HttpOnly; SameSite=Lax; Max-Age=0; Path=/api/auth{}",
        cookie_security_suffix(auth),
    )
}
