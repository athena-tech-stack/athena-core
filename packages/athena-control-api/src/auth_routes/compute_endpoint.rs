use super::*;

pub fn compute_endpoint_auth_routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    let state = AuthRoutesState { store, auth };
    Router::new()
        .route("/api/compute/auth/refresh", post(refresh_endpoint))
        .with_state(state)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ComputeEndpointClaims {
    pub(crate) sub: String,
    pub(crate) scope: String,
    pub(crate) jti: String,
    pub(crate) lab_id: String,
    pub(crate) compute_pool_id: String,
    pub(crate) compute_identity_id: Option<String>,
    pub(crate) endpoint_kind: String,
    pub(crate) exp: i64,
    #[serde(rename = "type")]
    pub(crate) token_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) refresh_jti: Option<String>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ComputeEndpointIdentity {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub compute_pool_id: Uuid,
    pub compute_identity_id: Option<Uuid>,
    pub kind: String,
    pub name: String,
}

struct MintedComputeEndpointTokens {
    access_id: Uuid,
    refresh_id: Uuid,
    access_token: String,
    refresh_token: String,
    access_expires_at: chrono::DateTime<chrono::Utc>,
    refresh_expires_at: chrono::DateTime<chrono::Utc>,
}

fn mint_compute_endpoint_tokens(
    auth: &AuthConfig,
    endpoint: &ComputeEndpointIdentity,
    failure_certainty: athena_core_control::FailureCertainty,
) -> Result<MintedComputeEndpointTokens, Response> {
    let access_id = Uuid::new_v4();
    let refresh_id = Uuid::new_v4();
    let now = chrono::Utc::now();
    let access_expires_at =
        now + chrono::Duration::minutes(auth.compute_endpoint_access_token_expire_minutes);
    let refresh_expires_at =
        now + chrono::Duration::minutes(auth.compute_endpoint_refresh_token_expire_minutes);
    let claims = |jti: Uuid,
                  token_type: &str,
                  exp: chrono::DateTime<chrono::Utc>,
                  refresh_jti: Option<Uuid>| ComputeEndpointClaims {
        sub: endpoint.id.to_string(),
        scope: "compute_endpoint".to_owned(),
        jti: jti.to_string(),
        lab_id: endpoint.lab_id.to_string(),
        compute_pool_id: endpoint.compute_pool_id.to_string(),
        compute_identity_id: endpoint.compute_identity_id.map(|id| id.to_string()),
        endpoint_kind: endpoint.kind.clone(),
        exp: exp.timestamp(),
        token_type: token_type.to_owned(),
        refresh_jti: refresh_jti.map(|id| id.to_string()),
    };
    let encode = |claims: &ComputeEndpointClaims| {
        auth.encode_token(claims).map_err(|error| {
            error_response_with_certainty(
                StatusCode::INTERNAL_SERVER_ERROR,
                error.to_string(),
                failure_certainty,
            )
        })
    };
    Ok(MintedComputeEndpointTokens {
        access_id,
        refresh_id,
        access_token: encode(&claims(
            access_id,
            "access",
            access_expires_at,
            Some(refresh_id),
        ))?,
        refresh_token: encode(&claims(refresh_id, "refresh", refresh_expires_at, None))?,
        access_expires_at,
        refresh_expires_at,
    })
}

async fn persist_compute_endpoint_tokens(
    connection: &mut sqlx::PgConnection,
    endpoint_id: Uuid,
    minted: &MintedComputeEndpointTokens,
    failure_certainty: athena_core_control::FailureCertainty,
) -> Result<(), Response> {
    sqlx::query!(
        "INSERT INTO compute_endpoint_credentials \
             (id, compute_endpoint_id, kind, token_hash, expires_at, created_at) \
         VALUES ($1, $2, 'access', $3, $4, now()), \
                ($5, $2, 'refresh', $6, $7, now())",
        minted.access_id,
        endpoint_id,
        hash_token(&minted.access_token),
        minted.access_expires_at,
        minted.refresh_id,
        hash_token(&minted.refresh_token),
        minted.refresh_expires_at
    )
    .execute(&mut *connection)
    .await
    .map_err(|error| store_error_with_certainty(StoreError::from(error), failure_certainty))?;
    Ok(())
}

/// Issue a credential pair for the launch admitted at this connection generation.
pub async fn issue_compute_endpoint_runtime_tokens(
    pool: &sqlx::PgPool,
    auth: &AuthConfig,
    endpoint: &ComputeEndpointIdentity,
    admitted_generation: i64,
    failure_certainty: athena_core_control::FailureCertainty,
) -> Result<(String, String, chrono::DateTime<chrono::Utc>), Response> {
    let minted = mint_compute_endpoint_tokens(auth, endpoint, failure_certainty)?;
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| store_error_with_certainty(StoreError::from(error), failure_certainty))?;
    // Match refresh/revocation lock order before touching any family credentials.
    let current = sqlx::query_scalar!(
        "SELECT id FROM compute_endpoints WHERE id = $1 AND connection_generation = $2
         AND revoked_at IS NULL AND status <> 'revoked' FOR UPDATE",
        endpoint.id,
        admitted_generation,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error_with_certainty(StoreError::from(error), failure_certainty))?;
    if current.is_none() {
        return Err(error_response_with_certainty(
            StatusCode::CONFLICT,
            "endpoint_superseded".into(),
            failure_certainty,
        ));
    }
    persist_compute_endpoint_tokens(&mut transaction, endpoint.id, &minted, failure_certainty)
        .await?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok((
        minted.access_token,
        minted.refresh_token,
        minted.access_expires_at,
    ))
}

#[derive(Debug, sqlx::FromRow)]
struct ComputeEndpointRefreshRow {
    id: Uuid,
    compute_endpoint_id: Uuid,
    expires_at: chrono::DateTime<chrono::Utc>,
    revoked_at: Option<chrono::DateTime<chrono::Utc>>,
    replaced_by_id: Option<Uuid>,
}

async fn load_endpoint(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    endpoint_id: Uuid,
) -> Result<ComputeEndpointIdentity, Response> {
    let endpoint = sqlx::query_as!(
        ComputeEndpointIdentity,
        "SELECT e.id, p.lab_id, e.compute_pool_id, e.compute_identity_id, e.kind, e.name \
         FROM compute_endpoints e \
         JOIN compute_pools p ON p.id = e.compute_pool_id \
         WHERE e.id = $1 AND e.revoked_at IS NULL AND e.status <> 'revoked' \
           AND p.retired_at IS NULL FOR UPDATE OF e FOR SHARE OF p",
        endpoint_id
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    endpoint.ok_or_else(|| unauthorized("Unknown or revoked compute endpoint"))
}

async fn rotate_from_transaction(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    auth: &AuthConfig,
    endpoint: &ComputeEndpointIdentity,
    presented: &ComputeEndpointRefreshRow,
) -> Result<MintedComputeEndpointTokens, Response> {
    let minted =
        mint_compute_endpoint_tokens(auth, endpoint, athena_core_control::FailureCertainty::Known)?;
    sqlx::query!(
        "UPDATE compute_endpoint_credentials SET revoked_at = now() \
             WHERE compute_endpoint_id = $1 AND kind = 'access' AND revoked_at IS NULL",
        endpoint.id
    )
    .execute(&mut **transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    persist_compute_endpoint_tokens(
        &mut *transaction,
        endpoint.id,
        &minted,
        athena_core_control::FailureCertainty::Known,
    )
    .await?;
    let updated = sqlx::query!(
        "UPDATE compute_endpoint_credentials \
         SET revoked_at = now(), replaced_by_id = $2 \
         WHERE id = $1 AND kind = 'refresh' AND revoked_at IS NULL",
        presented.id,
        minted.refresh_id
    )
    .execute(&mut **transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .rows_affected();
    if updated != 1 {
        return Err(unauthorized("Invalid refresh token"));
    }
    Ok(minted)
}

fn refresh_response(
    endpoint: &ComputeEndpointIdentity,
    minted: MintedComputeEndpointTokens,
) -> Response {
    Json(json!({
        "runtime_auth": {
            "access_token": minted.access_token,
            "refresh_token": minted.refresh_token,
            "token_type": "bearer",
            "actor_type": "compute_endpoint",
            "actor_id": endpoint.id,
            "expires_at": minted.access_expires_at.to_rfc3339(),
        }
    }))
    .into_response()
}

#[derive(Debug, Default, serde::Deserialize)]
struct RefreshEndpointBody {
    #[serde(default)]
    refresh_token: Option<String>,
}

async fn refresh_endpoint(
    State(state): State<AuthRoutesState>,
    crate::OptionalApiJson(body): crate::OptionalApiJson<RefreshEndpointBody>,
) -> Result<Response, Response> {
    let raw_refresh = body
        .refresh_token
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| unauthorized("Missing refresh token"))?
        .to_owned();
    let claims = state
        .auth
        .decode_token::<ComputeEndpointClaims>(&raw_refresh)
        .map_err(|_| unauthorized("Invalid refresh token"))?;
    if claims.token_type != "refresh" || claims.scope != "compute_endpoint" {
        return Err(unauthorized("Invalid refresh token"));
    }
    let claim_id =
        Uuid::parse_str(&claims.jti).map_err(|_| unauthorized("Invalid refresh token"))?;
    let claim_endpoint_id =
        Uuid::parse_str(&claims.sub).map_err(|_| unauthorized("Invalid refresh token"))?;

    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    athena_core_control_service::store::compute_endpoints::require_endpoint_use_tx(
        &mut transaction,
        state.store.authorization(),
        claim_endpoint_id,
    )
    .await
    .map_err(|error| match error {
        StoreError::NotFound { .. } | StoreError::Forbidden { .. } => {
            unauthorized("Compute endpoint owner no longer has access")
        }
        other => store_error(other),
    })?;
    // Serialize the whole credential family before locking individual tokens.
    let endpoint = load_endpoint(&mut transaction, claim_endpoint_id).await?;
    let row = sqlx::query_as!(
        ComputeEndpointRefreshRow,
        "SELECT id, compute_endpoint_id, expires_at, revoked_at, replaced_by_id \
         FROM compute_endpoint_credentials \
         WHERE token_hash = $1 AND kind = 'refresh' FOR UPDATE",
        hash_token(&raw_refresh)
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .ok_or_else(|| unauthorized("Invalid refresh token"))?;
    if claim_id != row.id || claim_endpoint_id != row.compute_endpoint_id {
        return Err(unauthorized("Invalid refresh token"));
    }
    if claims.lab_id != endpoint.lab_id.to_string()
        || claims.compute_pool_id != endpoint.compute_pool_id.to_string()
        || claims.compute_identity_id != endpoint.compute_identity_id.map(|id| id.to_string())
        || claims.endpoint_kind != endpoint.kind
    {
        return Err(unauthorized("Invalid refresh token"));
    }

    if let Some(revoked_at) = row.revoked_at {
        let since = (chrono::Utc::now() - revoked_at).num_seconds();
        if let Some(replacement_id) = row.replaced_by_id {
            if since
                <= state
                    .auth
                    .compute_endpoint_refresh_token_grace_period_seconds
            {
                let mut next_id = Some(replacement_id);
                while let Some(replacement_id) = next_id {
                    let replacement = sqlx::query_as!(
                        ComputeEndpointRefreshRow,
                        "SELECT id, compute_endpoint_id, expires_at, revoked_at, replaced_by_id \
                     FROM compute_endpoint_credentials \
                     WHERE id = $1 AND compute_endpoint_id = $2 AND kind = 'refresh' \
                       FOR UPDATE",
                        replacement_id,
                        row.compute_endpoint_id
                    )
                    .fetch_optional(&mut *transaction)
                    .await
                    .map_err(|error| store_error(StoreError::from(error)))?;
                    let Some(replacement) = replacement else {
                        break;
                    };
                    if replacement.revoked_at.is_some() {
                        next_id = replacement.replaced_by_id;
                        continue;
                    }
                    if replacement.expires_at <= chrono::Utc::now() {
                        return Err(unauthorized("Refresh token expired"));
                    }
                    let minted = rotate_from_transaction(
                        &mut transaction,
                        &state.auth,
                        &endpoint,
                        &replacement,
                    )
                    .await?;
                    transaction
                        .commit()
                        .await
                        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
                    return Ok(refresh_response(&endpoint, minted));
                }
            }
            sqlx::query!(
                "UPDATE compute_endpoint_credentials SET revoked_at = now() \
                 WHERE compute_endpoint_id = $1 AND revoked_at IS NULL",
                row.compute_endpoint_id
            )
            .execute(&mut *transaction)
            .await
            .map_err(|error| store_error(StoreError::from(error)))?;
            transaction
                .commit()
                .await
                .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
        }
        return Err(unauthorized("Refresh token has been revoked"));
    }
    if row.expires_at < chrono::Utc::now() {
        return Err(unauthorized("Refresh token expired"));
    }
    let minted = rotate_from_transaction(&mut transaction, &state.auth, &endpoint, &row).await?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(refresh_response(&endpoint, minted))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_claims_do_not_contain_a_user_identity() {
        let endpoint = ComputeEndpointIdentity {
            id: Uuid::new_v4(),
            lab_id: Uuid::new_v4(),
            compute_pool_id: Uuid::new_v4(),
            compute_identity_id: Some(Uuid::new_v4()),
            kind: "runner".to_owned(),
            name: "worker".to_owned(),
        };
        let minted = mint_compute_endpoint_tokens(
            &AuthConfig::default(),
            &endpoint,
            athena_core_control::FailureCertainty::Known,
        )
        .expect("tokens mint");
        let claims = AuthConfig::default()
            .decode_token::<ComputeEndpointClaims>(&minted.access_token)
            .expect("claims decode");
        let value = serde_json::to_value(claims).expect("claims serialize");
        assert_eq!(value["scope"], "compute_endpoint");
        assert!(value.get("user_id").is_none());
        assert!(value.get("owner_user_id").is_none());
    }

    #[test]
    fn endpoint_token_expiries_follow_captured_configuration() {
        let auth = AuthConfig {
            secret_key: "endpoint-lifetime-test-secret".to_owned(),
            compute_endpoint_access_token_expire_minutes: 2,
            compute_endpoint_refresh_token_expire_minutes: 5,
            ..AuthConfig::default()
        };
        let endpoint = ComputeEndpointIdentity {
            id: Uuid::new_v4(),
            lab_id: Uuid::new_v4(),
            compute_pool_id: Uuid::new_v4(),
            compute_identity_id: None,
            kind: "daemon".to_owned(),
            name: "local".to_owned(),
        };
        let before = chrono::Utc::now();
        let minted = mint_compute_endpoint_tokens(
            &auth,
            &endpoint,
            athena_core_control::FailureCertainty::Known,
        )
        .expect("tokens mint");
        assert!((119..=120).contains(&(minted.access_expires_at - before).num_seconds()));
        assert!((299..=300).contains(&(minted.refresh_expires_at - before).num_seconds()));
    }
}
