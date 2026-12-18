use super::*;

// ---------------------------------------------------------------------------
// Stage two: refresh rotation with the grace window and family revocation.
// ---------------------------------------------------------------------------

pub fn refresh_routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    let state = AuthRoutesState { store, auth };
    Router::new()
        .route("/api/auth/refresh", post(refresh))
        .with_state(state)
}

#[derive(Debug, sqlx::FromRow)]
struct RefreshRow {
    id: Uuid,
    user_id: Uuid,
    expires_at: chrono::DateTime<chrono::Utc>,
    revoked_at: Option<chrono::DateTime<chrono::Utc>>,
    replaced_by_id: Option<Uuid>,
}

#[derive(Deserialize)]
struct RefreshClaims {
    sub: String,
    #[serde(rename = "type")]
    token_type: String,
    #[serde(default)]
    scope: Option<String>,
    jti: String,
}

/// Issue-and-rotate inside the caller's row-locked transaction.
async fn rotate_from_transaction(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    auth: &AuthConfig,
    presented: &RefreshRow,
) -> Result<(String, String), Response> {
    let user: Option<bool> = sqlx::query_scalar!(
        "SELECT is_active FROM users WHERE id = $1",
        presented.user_id
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    if !user.unwrap_or(false) {
        return Err(unauthorized("User not found or inactive"));
    }
    let new_access = issue_token(
        auth,
        presented.user_id,
        auth.access_token_expire_minutes,
        "access",
    )?;
    let (new_id, new_refresh) = issue_refresh_token(auth, presented.user_id)?;
    sqlx::query!(
        "INSERT INTO refresh_tokens (id, user_id, token_hash, expires_at, created_at) \
         VALUES ($1, $2, $3, now() + ($4 || ' minutes')::interval, now())",
        new_id,
        presented.user_id,
        hash_token(&new_refresh),
        auth.refresh_token_expire_minutes.to_string()
    )
    .execute(&mut **transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    let updated = sqlx::query!(
        "UPDATE refresh_tokens SET revoked_at = now(), replaced_by_id = $2 WHERE id = $1",
        presented.id,
        new_id
    )
    .execute(&mut **transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?
    .rows_affected();
    if updated != 1 {
        return Err(unauthorized("Invalid refresh token"));
    }
    Ok((new_access, new_refresh))
}

fn refresh_response(
    auth: &AuthConfig,
    new_access: String,
    new_refresh: String,
    browser_session: bool,
) -> Response {
    let mut body = json!({
        "access_token": new_access,
        "token_type": "bearer",
    });
    if !browser_session {
        body["refresh_token"] = Value::String(new_refresh.clone());
    }
    let mut response = Json(body).into_response();
    if browser_session {
        response.headers_mut().insert(
            header::SET_COOKIE,
            refresh_cookie(auth, &new_refresh).parse().unwrap(),
        );
    }
    response
}

#[derive(Debug, Default, serde::Deserialize)]
struct RefreshBody {
    #[serde(default)]
    refresh_token: Option<String>,
}

async fn refresh(
    State(state): State<AuthRoutesState>,
    headers: HeaderMap,
    crate::OptionalApiJson(body): crate::OptionalApiJson<RefreshBody>,
) -> Result<Response, Response> {
    let cookie_refresh = headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|cookies| {
            cookies.split(';').find_map(|cookie| {
                cookie
                    .trim()
                    .strip_prefix("refresh_token=")
                    .map(str::to_string)
            })
        });
    let (raw_refresh, browser_session) = match cookie_refresh {
        Some(token) => (token, true),
        None => {
            let token = body
                .refresh_token
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| unauthorized("Missing refresh token"))?;
            (token.to_string(), false)
        }
    };

    // Decode with zero leeway (PyJWT parity) and validate the claim shape.
    let claims = state
        .auth
        .decode_token::<RefreshClaims>(&raw_refresh)
        .map_err(|_| unauthorized("Invalid refresh token"))?;
    if claims.token_type != "refresh" || claims.scope.is_some() {
        return Err(unauthorized("Invalid refresh token"));
    }
    if claims.sub.is_empty() {
        return Err(unauthorized("Invalid refresh token"));
    }
    let claim_jti =
        Uuid::parse_str(&claims.jti).map_err(|_| unauthorized("Invalid refresh token"))?;

    let incoming_hash = hash_token(&raw_refresh);
    refresh_session_with_hash_mode(
        state.store.pool(),
        &state.auth,
        &incoming_hash,
        Some(claim_jti),
        browser_session,
    )
    .await
}

/// The refresh decision core, hash-in: row lookup, the grace-window
/// recovery, reuse-triggered family revocation, expiry, and rotation.
/// Public so the PG suite can prove the contract against seeded rows.
pub async fn refresh_session_with_hash(
    pool: &sqlx::PgPool,
    auth: &AuthConfig,
    incoming_hash: &str,
) -> Result<Response, Response> {
    refresh_session_with_hash_mode(pool, auth, incoming_hash, None, true).await
}

async fn refresh_session_with_hash_mode(
    pool: &sqlx::PgPool,
    auth: &AuthConfig,
    incoming_hash: &str,
    expected_id: Option<Uuid>,
    browser_session: bool,
) -> Result<Response, Response> {
    let mut transaction = pool
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    // Look up the token's owning user first, then lock `users` FOR SHARE before
    // locking `refresh_tokens` FOR UPDATE so concurrent deactivation
    // (`users -> refresh_tokens`) serializes cleanly without deadlock or leaked
    // refresh tokens.
    let token_user_id: Option<Uuid> = sqlx::query_scalar!(
        "SELECT user_id FROM refresh_tokens WHERE token_hash = $1",
        incoming_hash
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    let Some(token_user_id) = token_user_id else {
        return Err(unauthorized("Invalid refresh token"));
    };
    let user_active: Option<bool> = sqlx::query_scalar!(
        "SELECT is_active FROM users WHERE id = $1 FOR SHARE",
        token_user_id
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    if !user_active.unwrap_or(false) {
        return Err(unauthorized("User not found or inactive"));
    }
    let row = sqlx::query_as!(
        RefreshRow,
        "SELECT id, user_id, expires_at, revoked_at, replaced_by_id \
         FROM refresh_tokens WHERE token_hash = $1 FOR UPDATE",
        incoming_hash
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    let Some(row) = row else {
        return Err(unauthorized("Invalid refresh token"));
    };
    if expected_id.is_some_and(|expected_id| expected_id != row.id) {
        return Err(unauthorized("Invalid refresh token"));
    }

    if let Some(revoked_at) = row.revoked_at {
        let since = (chrono::Utc::now() - revoked_at).num_seconds();
        if let Some(replacement_id) = row.replaced_by_id {
            if since <= auth.refresh_token_grace_period_seconds {
                // A concurrent refresh may already have rotated the immediate
                // replacement. Walk forward under row locks to the live leaf;
                // the originally presented token's grace window remains the limit.
                let mut next_id = Some(replacement_id);
                while let Some(replacement_id) = next_id {
                    let replacement = sqlx::query_as!(
                        RefreshRow,
                        "SELECT id, user_id, expires_at, revoked_at, replaced_by_id \
                     FROM refresh_tokens WHERE id = $1 AND user_id = $2 FOR UPDATE",
                        replacement_id,
                        row.user_id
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
                    let (access, refresh) =
                        rotate_from_transaction(&mut transaction, auth, &replacement).await?;
                    transaction
                        .commit()
                        .await
                        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
                    return Ok(refresh_response(auth, access, refresh, browser_session));
                }
            }
            // Reuse detected: revoke the forward chain (the recursive CTE).
            sqlx::query!(
                "WITH RECURSIVE token_chain AS ( \
                     SELECT id, replaced_by_id FROM refresh_tokens WHERE id = $1 \
                     UNION ALL \
                     SELECT rt.id, rt.replaced_by_id FROM refresh_tokens rt \
                     JOIN token_chain tc ON rt.id = tc.replaced_by_id \
                 ) \
                 UPDATE refresh_tokens SET revoked_at = now() \
                 WHERE id IN (SELECT id FROM token_chain) AND revoked_at IS NULL",
                replacement_id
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
    let (access, refresh) = rotate_from_transaction(&mut transaction, auth, &row).await?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(refresh_response(auth, access, refresh, browser_session))
}
