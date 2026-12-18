use crate::auth::{AuthConfig, AuthError, AuthenticatedUser};
use axum::http::{header::COOKIE, HeaderMap};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const ASSET_GRANT_TYPE: &str = "inspector_asset";
const ASSET_GRANT_COOKIE: &str = "_athena_inspector_grant";
pub(super) const ASSET_GRANT_TTL_SECONDS: i64 = 15 * 60;
// Leave one-third of the grant lifetime for network retries before expiry.
pub(super) const ASSET_GRANT_RENEW_AFTER_SECONDS: i64 = ASSET_GRANT_TTL_SECONDS * 2 / 3;

#[derive(Debug, Serialize, Deserialize)]
struct InspectorAssetGrantClaims {
    sub: String,
    exp: i64,
    #[serde(rename = "type")]
    token_type: String,
    attachment_id: Uuid,
    package_name: String,
}

pub(super) fn issue(
    auth: &AuthConfig,
    user_id: Uuid,
    attachment_id: Uuid,
    package_name: &str,
) -> Result<String, jsonwebtoken::errors::Error> {
    auth.encode_token(&InspectorAssetGrantClaims {
        sub: user_id.to_string(),
        exp: (chrono::Utc::now() + chrono::Duration::seconds(ASSET_GRANT_TTL_SECONDS)).timestamp(),
        token_type: ASSET_GRANT_TYPE.to_owned(),
        attachment_id,
        package_name: package_name.to_owned(),
    })
}

pub(super) async fn authenticate(
    pool: &sqlx::PgPool,
    auth: &AuthConfig,
    headers: &HeaderMap,
    query_grant: Option<&str>,
    attachment_id: Uuid,
    package_name: &str,
) -> Result<(AuthenticatedUser, String), AuthError> {
    let (user_id, raw) = validate(auth, headers, query_grant, attachment_id, package_name)?;
    let user = crate::auth::authenticate_active_user(pool, user_id).await?;
    Ok((user, raw))
}

fn validate(
    auth: &AuthConfig,
    headers: &HeaderMap,
    query_grant: Option<&str>,
    attachment_id: Uuid,
    package_name: &str,
) -> Result<(Uuid, String), AuthError> {
    let raw = query_grant
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .or_else(|| cookie_grant(headers))
        .ok_or_else(|| AuthError::unauthorized("inspector asset grant required"))?;
    let claims = auth
        .decode_token::<InspectorAssetGrantClaims>(&raw)
        .map_err(|error| {
            AuthError::unauthorized(format!("invalid inspector asset grant: {error}"))
        })?;
    if claims.token_type != ASSET_GRANT_TYPE {
        return Err(AuthError::unauthorized("expected inspector asset grant"));
    }
    if claims.attachment_id != attachment_id || claims.package_name != package_name {
        return Err(AuthError::forbidden(
            "inspector asset grant does not match the requested package",
        ));
    }
    let user_id = Uuid::parse_str(&claims.sub)
        .map_err(|_| AuthError::unauthorized("invalid user ID in inspector asset grant"))?;
    Ok((user_id, raw))
}

pub(super) fn cookie(token: &str, path: &str, secure: bool) -> String {
    let secure_attribute = if secure { "; Secure" } else { "" };
    format!(
        "{ASSET_GRANT_COOKIE}={token}; Max-Age={ASSET_GRANT_TTL_SECONDS}; Path={path}; HttpOnly; SameSite=Strict{secure_attribute}"
    )
}

fn cookie_grant(headers: &HeaderMap) -> Option<String> {
    let cookie_header = headers.get(COOKIE)?.to_str().ok()?;
    cookie_header.split(';').find_map(|pair| {
        pair.trim()
            .strip_prefix(&format!("{ASSET_GRANT_COOKIE}="))
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renewal_precedes_grant_expiry() {
        assert!(ASSET_GRANT_RENEW_AFTER_SECONDS > 0);
        assert!(ASSET_GRANT_RENEW_AFTER_SECONDS < ASSET_GRANT_TTL_SECONDS);
    }

    #[test]
    fn grant_is_exactly_scoped_to_one_attachment_package() {
        let auth = AuthConfig::default();
        let attachment_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let grant = issue(&auth, user_id, attachment_id, "chart").unwrap();
        let headers = HeaderMap::new();

        let (validated_user_id, _) =
            validate(&auth, &headers, Some(&grant), attachment_id, "chart").unwrap();
        assert_eq!(validated_user_id, user_id);
        assert!(validate(&auth, &headers, Some(&grant), attachment_id, "other").is_err());
        assert!(validate(&auth, &headers, Some(&grant), Uuid::new_v4(), "chart").is_err());
    }

    #[test]
    fn cookie_is_host_only_http_only_and_path_scoped() {
        let value = cookie("grant", "/api/attachments/id/inspector/chart", true);
        assert!(value.contains("HttpOnly; SameSite=Strict; Secure"));
        assert!(value.contains("Max-Age=900"));
        assert!(!value.contains("Domain="));
    }

    #[test]
    fn browser_credentials_are_not_an_asset_grant_channel() {
        let auth = AuthConfig::default();
        let attachment_id = Uuid::new_v4();
        let grant = issue(&auth, Uuid::new_v4(), attachment_id, "chart").unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {grant}").parse().unwrap(),
        );

        assert!(validate(&auth, &headers, None, attachment_id, "chart").is_err());
    }

    #[test]
    fn ordinary_access_tokens_are_rejected_even_in_the_grant_parameter() {
        let auth = AuthConfig::default();
        let attachment_id = Uuid::new_v4();
        let access_token = auth
            .encode_token(&serde_json::json!({
                "sub": Uuid::new_v4().to_string(),
                "exp": (chrono::Utc::now() + chrono::Duration::minutes(15)).timestamp(),
                "type": "access",
                "scope": null,
            }))
            .unwrap();

        assert!(validate(
            &auth,
            &HeaderMap::new(),
            Some(&access_token),
            attachment_id,
            "chart",
        )
        .is_err());
    }
}
