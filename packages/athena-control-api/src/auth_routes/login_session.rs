//! CLI device login-session flow, extracted verbatim from auth_routes.

use super::*;

#[derive(Clone)]
struct LoginSessionState {
    inner: AuthRoutesState,
    frontend_url: String,
}

impl std::ops::Deref for LoginSessionState {
    type Target = AuthRoutesState;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

// ---------------------------------------------------------------------------
// Stage five: the CLI device flow over login_sessions — create (public),
// poll with the atomic claim, approve, deny.
// ---------------------------------------------------------------------------

pub fn login_session_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    frontend_url: String,
) -> Router {
    let state = LoginSessionState {
        inner: AuthRoutesState { store, auth },
        frontend_url,
    };
    Router::new()
        .route("/api/auth/login-session", post(create_login_session))
        .route(
            "/api/auth/login-session/:session_id",
            get(get_login_session),
        )
        .route(
            "/api/auth/login-session/:session_id/approve",
            post(approve_login_session),
        )
        .route(
            "/api/auth/login-session/:session_id/deny",
            post(deny_login_session),
        )
        .with_state(state)
}

async fn create_login_session(
    State(state): State<LoginSessionState>,
) -> Result<Response, Response> {
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO login_sessions (id, status, created_at, expires_at) \
         VALUES ($1, 'pending', now(), now() + interval '10 minutes')",
        session_id,
    )
    .execute(state.store.pool())
    .await
    .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "session_id": session_id.to_string(),
            "auth_url": format!("{}/auth/cli?session={session_id}", state.frontend_url),
            "expires_in": 600,
        })),
    )
        .into_response())
}

// Polling and approval decide from the locked row. Evaluate the deadline with the
// database wall clock after acquiring the lock, including any time spent waiting.
async fn lock_and_expire_login_session(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    session_id: Uuid,
) -> Result<(String, Option<Uuid>), Response> {
    let row: Option<(String, Option<Uuid>)> = athena_core_control_service::query_as_checked!(
        "SELECT status::text, user_id FROM login_sessions WHERE id = $1 FOR UPDATE",
        session_id
    )
    .fetch_optional(&mut **transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    let Some((mut status, user_id)) = row else {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "Login session not found".to_string(),
        ));
    };
    if matches!(status.as_str(), "pending" | "approved") {
        let expired = sqlx::query!(
            "UPDATE login_sessions SET status = 'expired' \
             WHERE id = $1 AND expires_at <= clock_timestamp()",
            session_id
        )
        .execute(&mut **transaction)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
        if expired.rows_affected() == 1 {
            status = "expired".to_string();
        }
    }
    Ok((status, user_id))
}

async fn get_login_session(
    State(state): State<LoginSessionState>,
    crate::ApiPath(session_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, Response> {
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let (status, user_id) = lock_and_expire_login_session(&mut transaction, session_id).await?;
    if status == "approved" {
        let user_id = user_id.ok_or_else(|| {
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Approved login session has no user".to_string(),
            )
        })?;
        // The row lock serializes expiry, claim, approval, and denial. Claim and
        // credential persistence remain one atomic boundary.
        sqlx::query!(
            "UPDATE login_sessions SET status = 'claimed' WHERE id = $1",
            session_id
        )
        .execute(&mut *transaction)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
        let (access_token, refresh_token) = issue_browser_session_on(
            &mut transaction,
            &state.auth,
            user_id,
            athena_core_control::FailureCertainty::Known,
        )
        .await?;
        transaction
            .commit()
            .await
            .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
        return Ok(Json(json!({
            "status": "approved",
            "access_token": access_token,
            "refresh_token": refresh_token,
        })));
    }
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(Json(json!({ "status": status })))
}

async fn approve_login_session(
    State(state): State<LoginSessionState>,
    headers: HeaderMap,
    crate::ApiPath(session_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, Response> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let mut transaction = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let (status, _) = lock_and_expire_login_session(&mut transaction, session_id).await?;
    if status == "expired" {
        transaction
            .commit()
            .await
            .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "Login session has expired".to_string(),
        ));
    }
    if status != "pending" {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("Login session is not pending (status={status})"),
        ));
    }
    sqlx::query!(
        "UPDATE login_sessions SET status = 'approved', user_id = $2, \
             access_token = NULL, refresh_token = NULL \
         WHERE id = $1",
        session_id,
        user.user_id
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    transaction
        .commit()
        .await
        .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    Ok(Json(json!({ "status": "approved" })))
}

async fn deny_login_session(
    State(state): State<LoginSessionState>,
    headers: HeaderMap,
    crate::ApiPath(session_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, Response> {
    authenticate_human_user(state.store.pool(), &state.auth, &headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let updated = sqlx::query!(
        "UPDATE login_sessions SET status = 'denied', user_id = NULL, \
             access_token = NULL, refresh_token = NULL \
         WHERE id = $1 AND status = 'pending'",
        session_id,
    )
    .execute(state.store.pool())
    .await
    .map_err(|error| outcome_unknown_store_error(StoreError::from(error)))?;
    if updated.rows_affected() == 0 {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "Pending login session not found".to_string(),
        ));
    }
    Ok(Json(json!({ "status": "denied" })))
}
