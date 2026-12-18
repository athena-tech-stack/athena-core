//! Authentication for endpoint-scoped runtime credentials.
//!
//! Compute endpoints are independent runtime principals and cannot use human
//! browser/session routes. Each request checks the durable credential and the
//! enrollment identity's current authority on every replica.

use athena_core_control_service::store::PgCoreControlStore;
use axum::http::HeaderMap;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use sha2::{Digest, Sha256};
#[cfg(test)]
use sqlx::PgPool;
use uuid::Uuid;

use super::{AuthConfig, AuthError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputeEndpointPrincipal {
    pub endpoint_id: Uuid,
    pub pool_id: Uuid,
    pub lab_id: Uuid,
    pub identity_id: Option<Uuid>,
    pub endpoint_kind: String,
    pub credential_id: Uuid,
}

#[derive(Debug, Deserialize)]
struct ComputeEndpointClaims {
    jti: String,
    sub: String,
    lab_id: String,
    compute_pool_id: String,
    compute_identity_id: Option<String>,
    endpoint_kind: String,
    #[allow(dead_code)]
    exp: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct EndpointCredentialRow {
    compute_endpoint_id: Uuid,
    compute_pool_id: Uuid,
    lab_id: Uuid,
    compute_identity_id: Option<Uuid>,
    endpoint_kind: String,
    token_hash: String,
    revoked_at: Option<DateTime<Utc>>,
    expires_at: DateTime<Utc>,
    endpoint_revoked_at: Option<DateTime<Utc>>,
    endpoint_status: String,
}

fn token_hash(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}

pub async fn authenticate_compute_endpoint_principal(
    store: &PgCoreControlStore,
    config: &AuthConfig,
    headers: &HeaderMap,
) -> Result<ComputeEndpointPrincipal, AuthError> {
    let token = super::bearer_token(headers)?;
    authenticate_compute_endpoint_token(store, config, token).await
}

pub async fn authenticate_compute_endpoint_token(
    store: &PgCoreControlStore,
    config: &AuthConfig,
    token: &str,
) -> Result<ComputeEndpointPrincipal, AuthError> {
    // Decode the common envelope first. Human credentials intentionally do not
    // carry endpoint-only fields, so attempting the full endpoint projection
    // first would report a misleading missing-field error instead of rejecting
    // the credential by principal scope.
    let envelope = super::decode_access_claims(config, token)?;
    if envelope.scope.as_deref() != Some("compute_endpoint") || envelope.token_type != "access" {
        return Err(AuthError::unauthorized(
            "Compute endpoint access token required",
        ));
    }
    let claims = config
        .decode_token::<ComputeEndpointClaims>(token)
        .map_err(|error| AuthError::unauthorized(format!("invalid token: {error}")))?;
    let credential_id = Uuid::parse_str(&claims.jti)
        .map_err(|_| AuthError::unauthorized("invalid endpoint credential ID"))?;
    let claimed_endpoint_id = Uuid::parse_str(&claims.sub)
        .map_err(|_| AuthError::unauthorized("invalid compute endpoint ID"))?;
    let claimed_pool_id = Uuid::parse_str(&claims.compute_pool_id)
        .map_err(|_| AuthError::unauthorized("invalid compute pool ID"))?;
    let claimed_lab_id =
        Uuid::parse_str(&claims.lab_id).map_err(|_| AuthError::unauthorized("invalid lab ID"))?;
    let claimed_identity_id = claims
        .compute_identity_id
        .as_deref()
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| AuthError::unauthorized("invalid compute identity ID"))?;

    let row = sqlx::query_as!(
        EndpointCredentialRow,
        "SELECT c.compute_endpoint_id, e.compute_pool_id, p.lab_id, \
                e.compute_identity_id, e.kind AS endpoint_kind, c.token_hash, \
                c.revoked_at, c.expires_at, e.revoked_at AS endpoint_revoked_at, \
                e.status AS endpoint_status \
         FROM compute_endpoint_credentials c \
         JOIN compute_endpoints e ON e.id = c.compute_endpoint_id \
         JOIN compute_pools p ON p.id = e.compute_pool_id \
         WHERE c.id = $1 AND c.kind = 'access' AND p.retired_at IS NULL",
        credential_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| {
        tracing::warn!(
            operation = "authenticate_endpoint_credential",
            compute_endpoint_id = %claimed_endpoint_id,
            %credential_id,
            %error,
            "endpoint credential storage lookup failed"
        );
        AuthError {
            application: crate::ApplicationError::known_from_store_error(error.into()),
        }
    })?;
    let Some(row) = row else {
        return Err(AuthError::unauthorized("Token has been revoked"));
    };
    if row.revoked_at.is_some()
        || row.endpoint_revoked_at.is_some()
        || row.endpoint_status == "revoked"
    {
        return Err(AuthError::unauthorized("Token has been revoked"));
    }
    if row.expires_at < Utc::now() {
        return Err(AuthError::unauthorized("Token has expired"));
    }
    if row.token_hash != token_hash(token) {
        return Err(AuthError::unauthorized("Invalid endpoint credential"));
    }
    if claimed_endpoint_id != row.compute_endpoint_id
        || claimed_pool_id != row.compute_pool_id
        || claimed_lab_id != row.lab_id
        || claimed_identity_id != row.compute_identity_id
        || claims.endpoint_kind != row.endpoint_kind
    {
        return Err(AuthError::unauthorized(
            "Endpoint token claims do not match durable identity",
        ));
    }
    athena_core_control_service::store::compute_endpoints::require_endpoint_use(
        store.pool(),
        store.authorization(),
        row.compute_endpoint_id,
    )
    .await
    .map_err(|error| {
        tracing::warn!(
            operation = "authorize_endpoint_credential",
            compute_endpoint_id = %row.compute_endpoint_id,
            %error,
            "endpoint credential authorization failed"
        );
        AuthError {
            application: crate::ApplicationError::known_from_store_error(error),
        }
    })?;
    Ok(ComputeEndpointPrincipal {
        endpoint_id: row.compute_endpoint_id,
        pool_id: row.compute_pool_id,
        lab_id: row.lab_id,
        identity_id: row.compute_identity_id,
        endpoint_kind: row.endpoint_kind,
        credential_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
    use serde_json::json;

    fn config() -> AuthConfig {
        AuthConfig {
            secret_key: "test-secret".to_owned(),
            algorithm: Algorithm::HS256,
            secure_cookies: false,
            ..AuthConfig::default()
        }
    }

    fn sign(claims: serde_json::Value) -> String {
        encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(config().secret_key.as_bytes()),
        )
        .expect("token encodes")
    }

    fn future_exp() -> i64 {
        (Utc::now() + chrono::Duration::minutes(10)).timestamp()
    }

    fn dead_pool() -> PgPool {
        sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nobody@127.0.0.1:9/none")
            .expect("lazy pool")
    }

    #[tokio::test]
    async fn rejects_human_scope_before_database_access() {
        let token = sign(json!({
            "sub": Uuid::new_v4().to_string(),
            "type": "access",
            "scope": null,
            "exp": future_exp(),
        }));
        let error = authenticate_compute_endpoint_token(
            &PgCoreControlStore::new(dead_pool()),
            &config(),
            &token,
        )
        .await
        .expect_err("must reject");
        assert!(error.message().contains("Compute endpoint"));
    }

    #[tokio::test]
    async fn rejects_refresh_token_before_database_access() {
        let endpoint_id = Uuid::new_v4();
        let token = sign(json!({
            "sub": endpoint_id.to_string(),
            "type": "refresh",
            "scope": "compute_endpoint",
            "jti": Uuid::new_v4().to_string(),
            "lab_id": Uuid::new_v4().to_string(),
            "compute_pool_id": Uuid::new_v4().to_string(),
            "compute_identity_id": null,
            "endpoint_kind": "daemon",
            "exp": future_exp(),
        }));
        let error = authenticate_compute_endpoint_token(
            &PgCoreControlStore::new(dead_pool()),
            &config(),
            &token,
        )
        .await
        .expect_err("must reject");
        assert!(error.message().contains("access token required"));
    }

    #[tokio::test]
    async fn credential_pool_timeout_requests_reconnect_without_refreshing_credentials() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_secs(1))
            .connect(&url)
            .await
            .unwrap();
        let _occupied = pool.acquire().await.unwrap();
        let token = sign(json!({
            "sub": Uuid::new_v4().to_string(),
            "type": "access",
            "scope": "compute_endpoint",
            "jti": Uuid::new_v4().to_string(),
            "lab_id": Uuid::new_v4().to_string(),
            "compute_pool_id": Uuid::new_v4().to_string(),
            "compute_identity_id": null,
            "endpoint_kind": "daemon",
            "exp": future_exp(),
        }));
        let authority = crate::endpoint_transport::PgEndpointSessionAuthority::new(
            PgCoreControlStore::new(pool),
            athena_runtime_plane_service::state::RuntimePlaneState::default(),
            config(),
            crate::config::PlatformExecutionImages::default(),
            crate::endpoint_transport::EndpointResponseWaiters::default(),
        );
        use crate::endpoint_transport::EndpointSessionAuthority;
        let status = authority.authenticate(&token).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert!(status.message().contains("temporarily unavailable"));
    }
}
