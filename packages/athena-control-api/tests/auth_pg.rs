//! PG-backed proof of the auth contract: rotation, the grace window,
//! reuse-triggered family revocation, and expiry — against seeded rows,
//! exactly as the plan requires. Skips without ATHENA_TEST_DATABASE_URL.

use athena_control_api::auth::AuthConfig;
use athena_control_api::auth_routes::{
    compute_endpoint_auth_routes, hash_token, issue_browser_session,
    issue_compute_endpoint_runtime_tokens, login_session_routes, refresh_routes,
    refresh_session_with_hash, ComputeEndpointIdentity,
};
use athena_core_control::FailureCertainty;
use jsonwebtoken::Algorithm;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use uuid::Uuid;

/// The auth PG tests share refresh-token rows, so keep their state transitions
/// serial even though signing configuration is now explicit and immutable.
fn serial() -> &'static tokio::sync::Mutex<()> {
    static SERIAL: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    SERIAL.get_or_init(|| tokio::sync::Mutex::new(()))
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

fn auth_config() -> AuthConfig {
    AuthConfig {
        secret_key: "test-secret-key-for-auth-pg".to_string(),
        algorithm: Algorithm::HS384,
        secure_cookies: false,
        ..AuthConfig::default()
    }
}

async fn seed_user(pool: &PgPool) -> Uuid {
    let user_id = Uuid::new_v4();
    let personal_team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'auth personal team', $2, now())",
        personal_team_id,
        format!("auth-personal-{personal_team_id}")
    )
    .execute(pool)
    .await
    .expect("seed personal team");
    sqlx::query!(
        "INSERT INTO users (id, email, is_active, email_verified, personal_team_id, selected_team_id, created_at) \
         VALUES ($1, $2, true, true, $3, $3, now())",
        user_id,
        format!("auth-pg-{user_id}@test.local"),
        personal_team_id
    )
    .execute(pool)
    .await
    .expect("seed user");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role, created_at) \
         VALUES (gen_random_uuid(), $1, $2, 'admin', now())",
        personal_team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed personal membership");
    user_id
}

async fn seed_compute_endpoint(pool: &PgPool, user_id: Uuid) -> ComputeEndpointIdentity {
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'auth endpoint', $2, now())",
        team_id,
        format!("auth-endpoint-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'auth endpoint', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("auth-endpoint-lab-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("endpoint owner lab membership");
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, 'default', '{}'::jsonb, now())",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("compute pool");
    let endpoint = ComputeEndpointIdentity {
        id: Uuid::new_v4(),
        lab_id,
        compute_pool_id,
        compute_identity_id: None,
        kind: "daemon".to_string(),
        name: format!("auth-endpoint-{lab_id}"),
    };
    sqlx::query!("INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connection_generation) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, $6, 'connected', '{}'::jsonb, 1)", endpoint.id, endpoint.compute_pool_id, user_id, format!("machine-{}", endpoint.id), Uuid::new_v4(), &endpoint.name)
    .execute(pool)
    .await
    .expect("compute endpoint");
    endpoint
}

async fn post_compute_endpoint_refresh(router: axum::Router, token: String) -> (u16, Value) {
    use tower::ServiceExt;
    let response = router
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/api/compute/auth/refresh")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::to_vec(&json!({"refresh_token": token})).expect("json"),
                ))
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status().as_u16();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn post_user_refresh(
    router: axum::Router,
    body_token: Option<&str>,
    cookie_token: Option<&str>,
) -> (u16, Value, Option<String>) {
    use tower::ServiceExt;

    let body = body_token
        .map(|token| serde_json::to_vec(&json!({"refresh_token": token})).expect("json"))
        .unwrap_or_default();
    let mut request = axum::http::Request::builder()
        .method("POST")
        .uri("/api/auth/refresh")
        .header("content-type", "application/json");
    if let Some(token) = cookie_token {
        request = request.header("cookie", format!("refresh_token={token}"));
    }
    let response = router
        .oneshot(request.body(axum::body::Body::from(body)).expect("request"))
        .await
        .expect("response");
    let status = response.status().as_u16();
    let set_cookie = response
        .headers()
        .get(axum::http::header::SET_COOKIE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        set_cookie,
    )
}

async fn login_session_request(
    router: axum::Router,
    method: &str,
    uri: String,
    bearer: Option<&str>,
    body: Option<Value>,
) -> (u16, Value) {
    use tower::ServiceExt;

    let mut request = axum::http::Request::builder().method(method).uri(uri);
    if let Some(token) = bearer {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let bytes = if let Some(body) = body {
        request = request.header("content-type", "application/json");
        serde_json::to_vec(&body).expect("json")
    } else {
        Vec::new()
    };
    let response = router
        .oneshot(
            request
                .body(axum::body::Body::from(bytes))
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status().as_u16();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn create_login_session(router: axum::Router) -> Uuid {
    let (status, body) = login_session_request(
        router,
        "POST",
        "/api/auth/login-session".to_string(),
        None,
        None,
    )
    .await;
    assert_eq!(status, 201, "create login session: {body}");
    Uuid::parse_str(body["session_id"].as_str().expect("session id")).expect("UUID")
}

async fn row_state(pool: &PgPool, hash: &str) -> (bool, Option<Uuid>) {
    let row: Option<(Option<chrono::DateTime<chrono::Utc>>, Option<Uuid>)> =
        athena_core_control_service::query_as_checked!(
            "SELECT revoked_at, replaced_by_id FROM refresh_tokens WHERE token_hash = $1",
            hash
        )
        .fetch_optional(pool)
        .await
        .expect("row state");
    let (revoked_at, replaced_by) = row.expect("row exists");
    (revoked_at.is_some(), replaced_by)
}

#[tokio::test]
async fn happy_rotation_revokes_and_links_the_presented_row() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let (_, refresh) = issue_browser_session(&pool, &auth_config(), user_id)
        .await
        .expect("issue");
    let presented_hash = hash_token(&refresh);

    let response = refresh_session_with_hash(&pool, &auth_config(), &presented_hash).await;
    assert!(response.is_ok(), "rotation should succeed");

    let (revoked, replaced_by) = row_state(&pool, &presented_hash).await;
    assert!(revoked, "the presented row must be revoked");
    assert!(replaced_by.is_some(), "the chain must link forward");
}

#[tokio::test]
async fn refresh_route_supports_one_explicit_browser_and_non_browser_contract() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let auth = auth_config();

    let cli_user_id = seed_user(&pool).await;
    let (_, cli_refresh) = issue_browser_session(&pool, &auth, cli_user_id)
        .await
        .expect("issue CLI session");
    let router = refresh_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth.clone(),
    );
    let (status, body, set_cookie) = post_user_refresh(router, Some(&cli_refresh), None).await;
    assert_eq!(status, 200, "non-browser refresh: {body}");
    assert_eq!(body["token_type"], "bearer");
    assert!(body["access_token"]
        .as_str()
        .is_some_and(|token| !token.is_empty()));
    assert!(body["refresh_token"]
        .as_str()
        .is_some_and(|token| !token.is_empty()));
    assert!(
        set_cookie.is_none(),
        "non-browser clients receive JSON only"
    );

    let browser_user_id = seed_user(&pool).await;
    let (_, browser_refresh) = issue_browser_session(&pool, &auth, browser_user_id)
        .await
        .expect("issue browser session");
    let router = refresh_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool),
        auth,
    );
    let (status, body, set_cookie) = post_user_refresh(
        router,
        Some("ignored-invalid-body-token"),
        Some(&browser_refresh),
    )
    .await;
    assert_eq!(status, 200, "browser refresh: {body}");
    assert!(body.get("refresh_token").is_none());
    assert!(set_cookie
        .as_deref()
        .is_some_and(|cookie| cookie.starts_with("refresh_token=") && cookie.contains("HttpOnly")));
}

#[tokio::test]
async fn login_session_preserves_selected_team_and_claims_credentials_atomically() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let auth = auth_config();
    let user_id = seed_user(&pool).await;
    let selected_team_id =
        sqlx::query_scalar!("SELECT selected_team_id FROM users WHERE id = $1", user_id)
            .fetch_one(&pool)
            .await
            .expect("initial selected team");
    let (access_token, _) = issue_browser_session(&pool, &auth, user_id)
        .await
        .expect("approver session");
    let router = login_session_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth,
        "http://frontend.test".to_string(),
    );

    let session_id = create_login_session(router.clone()).await;
    let (status, body) = login_session_request(
        router.clone(),
        "POST",
        format!("/api/auth/login-session/{session_id}/approve"),
        Some(&access_token),
        None,
    )
    .await;
    assert_eq!(status, 200, "approve login session: {body}");
    assert_eq!(body, json!({"status": "approved"}));
    let stored_selected_team_id: Uuid =
        sqlx::query_scalar!("SELECT selected_team_id FROM users WHERE id = $1", user_id)
            .fetch_one(&pool)
            .await
            .expect("selected team");
    assert_eq!(stored_selected_team_id, selected_team_id);

    let refresh_rows_before: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM refresh_tokens WHERE user_id = $1",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("refresh count before claim");
    let uri = format!("/api/auth/login-session/{session_id}");
    let (left, right) = tokio::join!(
        login_session_request(router.clone(), "GET", uri.clone(), None, None),
        login_session_request(router.clone(), "GET", uri, None, None),
    );
    assert_eq!(left.0, 200);
    assert_eq!(right.0, 200);
    let responses = [left.1, right.1];
    let approved = responses
        .iter()
        .filter(|response| response["status"] == "approved")
        .count();
    let claimed = responses
        .iter()
        .filter(|response| response["status"] == "claimed")
        .count();
    assert_eq!((approved, claimed), (1, 1));
    let issued = responses
        .iter()
        .find(|response| response["status"] == "approved")
        .expect("one poller receives credentials");
    assert!(issued["access_token"].as_str().is_some());
    assert!(issued["refresh_token"].as_str().is_some());
    let refresh_rows_after: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM refresh_tokens WHERE user_id = $1",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("refresh count after claim");
    assert_eq!(refresh_rows_after, refresh_rows_before + 1);

    let denied_id = create_login_session(router.clone()).await;
    let (status, body) = login_session_request(
        router,
        "POST",
        format!("/api/auth/login-session/{denied_id}/deny"),
        Some(&access_token),
        None,
    )
    .await;
    assert_eq!(status, 200, "deny login session: {body}");
    assert_eq!(body, json!({"status": "denied"}));
}

#[tokio::test]
async fn login_session_expiry_is_persisted_without_issuing_credentials_or_rewriting_terminal_states(
) {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let auth = auth_config();
    let user_id = seed_user(&pool).await;
    let (access_token, _) = issue_browser_session(&pool, &auth, user_id)
        .await
        .expect("approver session");
    let router = login_session_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth,
        "http://frontend.test".to_string(),
    );
    let refresh_rows_before = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM refresh_tokens WHERE user_id = $1",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("refresh count before expiry");

    for initial_status in ["pending", "approved", "claimed", "denied", "expired"] {
        for method in ["GET", "POST"] {
            let session_id = Uuid::new_v4();
            sqlx::query!(
                "INSERT INTO login_sessions (id, status, user_id, expires_at) \
                 VALUES ($1, $2::text::loginsessionstatus, $3, clock_timestamp() - interval '1 second')",
                session_id,
                initial_status,
                user_id
            )
            .execute(&pool)
            .await
            .expect("expired login fixture");
            let uri = if method == "GET" {
                format!("/api/auth/login-session/{session_id}")
            } else {
                format!("/api/auth/login-session/{session_id}/approve")
            };
            let expected = match initial_status {
                "pending" | "approved" => "expired",
                terminal => terminal,
            };
            let (status, body) =
                login_session_request(router.clone(), method, uri, Some(&access_token), None).await;
            if method == "GET" {
                assert_eq!(status, 200, "poll {initial_status}: {body}");
                assert_eq!(body, json!({"status": expected}));
            } else {
                assert_eq!(status, 400, "approve {initial_status}: {body}");
            }
            assert!(body.get("access_token").is_none());
            assert!(body.get("refresh_token").is_none());
            let stored_status = sqlx::query_scalar!(
                "SELECT status::text FROM login_sessions WHERE id = $1",
                session_id
            )
            .fetch_one(&pool)
            .await
            .expect("persisted login status");
            assert_eq!(stored_status.as_deref(), Some(expected));
        }
    }
    let refresh_rows_after = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM refresh_tokens WHERE user_id = $1",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("refresh count after expiry");
    assert_eq!(refresh_rows_after, refresh_rows_before);
}

#[tokio::test]
async fn login_session_checks_expiry_after_waiting_for_the_row_lock() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let auth = auth_config();
    let user_id = seed_user(&pool).await;
    let (access_token, _) = issue_browser_session(&pool, &auth, user_id)
        .await
        .expect("approver session");
    let router = login_session_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth,
        "http://frontend.test".to_string(),
    );
    for (initial_status, method) in [("approved", "GET"), ("pending", "POST")] {
        let session_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO login_sessions (id, status, user_id, expires_at) \
             VALUES ($1, $2::text::loginsessionstatus, $3, clock_timestamp() + interval '10 minutes')",
            session_id,
            initial_status,
            user_id
        )
        .execute(&pool)
        .await
        .expect("live login fixture");
        let mut transaction = pool.begin().await.expect("lock holder");
        sqlx::query!(
            "UPDATE login_sessions SET expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
            session_id
        )
        .execute(&mut *transaction)
        .await
        .expect("expire under lock");
        let uri = if method == "GET" {
            format!("/api/auth/login-session/{session_id}")
        } else {
            format!("/api/auth/login-session/{session_id}/approve")
        };
        let request = login_session_request(router.clone(), method, uri, Some(&access_token), None);
        tokio::pin!(request);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut request)
                .await
                .is_err(),
            "the request must wait for the row lock"
        );
        transaction.commit().await.expect("release expired row");
        let (status, body) = request.await;
        assert_eq!(status, if method == "GET" { 200 } else { 400 }, "{body}");
        let (status, body) = login_session_request(
            router.clone(),
            "GET",
            format!("/api/auth/login-session/{session_id}"),
            None,
            None,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, json!({"status": "expired"}));
    }
}

#[tokio::test]
async fn reuse_after_rotation_revokes_the_forward_family() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let (_, refresh) = issue_browser_session(&pool, &auth_config(), user_id)
        .await
        .expect("issue");
    let presented_hash = hash_token(&refresh);

    // Newer rotations must not extend the original token's grace window.
    for _ in 0..3 {
        refresh_session_with_hash(&pool, &auth_config(), &presented_hash)
            .await
            .expect("rotation within grace");
    }
    sqlx::query!(
        "UPDATE refresh_tokens SET revoked_at = now() - interval '10 minutes' \
         WHERE token_hash = $1",
        &presented_hash
    )
    .execute(&pool)
    .await
    .expect("age the revocation");

    // The replay is reuse: denied, and the replacement family dies.
    let replay = refresh_session_with_hash(&pool, &auth_config(), &presented_hash).await;
    assert!(replay.is_err(), "reuse must be denied");
    let (_, replaced_by) = row_state(&pool, &presented_hash).await;
    let replacement_id = replaced_by.expect("chain link");
    let replacement_revoked: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar!(
        "SELECT revoked_at FROM refresh_tokens WHERE id = $1",
        replacement_id
    )
    .fetch_one(&pool)
    .await
    .expect("replacement row");
    assert!(
        replacement_revoked.is_some(),
        "the forward family must be revoked on reuse"
    );
    let live: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM refresh_tokens WHERE user_id = $1 AND revoked_at IS NULL",
        user_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        live, 0,
        "reuse beyond the original grace must revoke the newest leaf"
    );
}

#[tokio::test]
async fn grace_window_replay_recovers_from_the_live_replacement() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let (_, refresh) = issue_browser_session(&pool, &auth_config(), user_id)
        .await
        .expect("issue");
    let presented_hash = hash_token(&refresh);

    refresh_session_with_hash(&pool, &auth_config(), &presented_hash)
        .await
        .expect("first rotation");

    // Within the 120s grace the replay recovers (lost-response semantics).
    for _ in 0..3 {
        let replay = refresh_session_with_hash(&pool, &auth_config(), &presented_hash).await;
        assert!(
            replay.is_ok(),
            "repeated lost-response recovery must reach the live leaf"
        );
    }
}

#[tokio::test]
async fn grace_recovery_cannot_revive_a_revoked_or_expired_family_leaf() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    for revoke in [true, false] {
        let user_id = seed_user(&pool).await;
        let (_, refresh) = issue_browser_session(&pool, &auth_config(), user_id)
            .await
            .unwrap();
        let hash = hash_token(&refresh);
        for _ in 0..3 {
            refresh_session_with_hash(&pool, &auth_config(), &hash)
                .await
                .unwrap();
        }
        if revoke {
            sqlx::query!("UPDATE refresh_tokens SET revoked_at = now() WHERE user_id = $1 AND revoked_at IS NULL", user_id)
                .execute(&pool).await.unwrap();
        } else {
            sqlx::query!("UPDATE refresh_tokens SET expires_at = now() - interval '1 minute' WHERE user_id = $1 AND revoked_at IS NULL", user_id)
                .execute(&pool).await.unwrap();
        }
        assert!(refresh_session_with_hash(&pool, &auth_config(), &hash)
            .await
            .is_err());
    }
}

#[tokio::test]
async fn compute_grace_recovery_cannot_revive_a_revoked_or_expired_family_leaf() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    for revoke in [true, false] {
        let user_id = seed_user(&pool).await;
        let endpoint = seed_compute_endpoint(&pool, user_id).await;
        let (_, refresh, _) = issue_compute_endpoint_runtime_tokens(
            &pool,
            &auth_config(),
            &endpoint,
            1,
            FailureCertainty::Known,
        )
        .await
        .unwrap();
        let router = compute_endpoint_auth_routes(
            athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
            auth_config(),
        );
        for _ in 0..3 {
            assert_eq!(
                post_compute_endpoint_refresh(router.clone(), refresh.clone())
                    .await
                    .0,
                200
            );
        }
        if revoke {
            sqlx::query!("UPDATE compute_endpoint_credentials SET revoked_at = now() WHERE compute_endpoint_id = $1 AND revoked_at IS NULL", endpoint.id)
                .execute(&pool).await.unwrap();
        } else {
            sqlx::query!("UPDATE compute_endpoint_credentials SET expires_at = now() - interval '1 minute' WHERE compute_endpoint_id = $1 AND kind = 'refresh' AND revoked_at IS NULL", endpoint.id)
                .execute(&pool).await.unwrap();
        }
        assert_eq!(post_compute_endpoint_refresh(router, refresh).await.0, 401);
    }
}

#[tokio::test]
async fn concurrent_refreshes_leave_one_live_family_leaf() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let (_, refresh) = issue_browser_session(&pool, &auth_config(), user_id)
        .await
        .expect("issue");
    let presented_hash = hash_token(&refresh);
    let results = futures_util::future::join_all((0..4).map(|_| async {
        refresh_session_with_hash(&pool, &auth_config(), &presented_hash).await
    }))
    .await;
    for (index, result) in results.iter().enumerate() {
        assert!(result.is_ok(), "concurrent rotation {index}: {result:?}");
    }

    let live_rows: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM refresh_tokens WHERE user_id = $1 AND revoked_at IS NULL",
        user_id
    )
    .fetch_one(&pool)
    .await
    .expect("live family leaves");
    assert_eq!(
        live_rows, 1,
        "a refresh family cannot branch across replicas"
    );
}

#[tokio::test]
async fn concurrent_compute_endpoint_refreshes_leave_one_live_family_leaf() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let endpoint = seed_compute_endpoint(&pool, user_id).await;
    let (_, refresh, _) = issue_compute_endpoint_runtime_tokens(
        &pool,
        &auth_config(),
        &endpoint,
        1,
        FailureCertainty::Known,
    )
    .await
    .expect("issue compute endpoint tokens");
    let router = compute_endpoint_auth_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth_config(),
    );
    let results = futures_util::future::join_all(
        (0..4).map(|_| post_compute_endpoint_refresh(router.clone(), refresh.clone())),
    )
    .await;
    for (index, (status, body)) in results.iter().enumerate() {
        assert_eq!(*status, 200, "concurrent rotation {index}: {body}");
    }
    let live_rows: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1 AND kind = 'refresh' AND revoked_at IS NULL",
        endpoint.id
    )
    .fetch_one(&pool)
    .await
    .expect("live compute endpoint refresh leaves");
    assert_eq!(
        live_rows, 1,
        "compute endpoint refresh family cannot branch"
    );
}

#[tokio::test]
async fn compute_endpoint_refresh_reuse_revokes_every_live_endpoint_credential() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let endpoint = seed_compute_endpoint(&pool, user_id).await;
    let (_, refresh, _) = issue_compute_endpoint_runtime_tokens(
        &pool,
        &auth_config(),
        &endpoint,
        1,
        FailureCertainty::Known,
    )
    .await
    .expect("issue compute endpoint tokens");
    let presented_hash = hash_token(&refresh);
    let router = compute_endpoint_auth_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool.clone()),
        auth_config(),
    );

    let (status, _) = post_compute_endpoint_refresh(router.clone(), refresh.clone()).await;
    assert_eq!(status, 200, "initial compute endpoint rotation");
    sqlx::query!(
        "UPDATE compute_endpoint_credentials \
         SET revoked_at = now() - interval '10 minutes' \
         WHERE token_hash = $1 AND kind = 'refresh'",
        presented_hash
    )
    .execute(&pool)
    .await
    .expect("age the compute endpoint refresh revocation");

    let (status, _) = post_compute_endpoint_refresh(router, refresh).await;
    assert_eq!(
        status, 401,
        "reused compute endpoint refresh must be rejected"
    );
    let live_access: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1 AND kind = 'access' AND revoked_at IS NULL",
        endpoint.id
    )
    .fetch_one(&pool)
    .await
    .expect("live compute endpoint access rows");
    let live_refresh: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM compute_endpoint_credentials \
         WHERE compute_endpoint_id = $1 AND kind = 'refresh' AND revoked_at IS NULL",
        endpoint.id
    )
    .fetch_one(&pool)
    .await
    .expect("live compute endpoint refresh rows");
    assert_eq!((live_access, live_refresh), (0, 0));
}

#[tokio::test]
async fn compute_endpoint_refresh_row_identity_is_authoritative_over_jwt_claims() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let endpoint = seed_compute_endpoint(&pool, user_id).await;
    let (_, refresh, _) = issue_compute_endpoint_runtime_tokens(
        &pool,
        &auth_config(),
        &endpoint,
        1,
        FailureCertainty::Known,
    )
    .await
    .expect("issue compute endpoint tokens");
    let other_endpoint_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'other endpoint', 'connected', '{}'::jsonb)", other_endpoint_id, endpoint.compute_pool_id, user_id, format!("machine-{other_endpoint_id}"), Uuid::new_v4())
    .execute(&pool)
    .await
    .expect("other compute endpoint");
    sqlx::query!(
        "UPDATE compute_endpoint_credentials SET compute_endpoint_id = $2 \
         WHERE token_hash = $1 AND kind = 'refresh'",
        hash_token(&refresh),
        other_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("move credential row");
    let router = compute_endpoint_auth_routes(
        athena_core_control_service::store::PgCoreControlStore::new(pool),
        auth_config(),
    );
    let (status, _) = post_compute_endpoint_refresh(router, refresh).await;
    assert_eq!(status, 401);
}

#[tokio::test]
async fn expired_rows_are_denied() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let (_, refresh) = issue_browser_session(&pool, &auth_config(), user_id)
        .await
        .expect("issue");
    let presented_hash = hash_token(&refresh);
    sqlx::query!(
        "UPDATE refresh_tokens SET expires_at = now() - interval '1 hour' \
         WHERE token_hash = $1",
        &presented_hash
    )
    .execute(&pool)
    .await
    .expect("expire");

    let outcome = refresh_session_with_hash(&pool, &auth_config(), &presented_hash).await;
    assert!(outcome.is_err(), "expired refresh must be denied");
}

#[tokio::test]
async fn inactive_users_cannot_rotate() {
    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let user_id = seed_user(&pool).await;
    let (_, refresh) = issue_browser_session(&pool, &auth_config(), user_id)
        .await
        .expect("issue");
    sqlx::query!("UPDATE users SET is_active = false WHERE id = $1", user_id)
        .execute(&pool)
        .await
        .expect("deactivate");

    let outcome = refresh_session_with_hash(&pool, &auth_config(), &hash_token(&refresh)).await;
    assert!(outcome.is_err(), "inactive users must be denied");
}

#[tokio::test]
async fn bcrypt_cost12_hashes_verify() {
    let _serial = serial().lock().await;
    // Bytes-compatible crypto: a Python-bcrypt cost-12 hash of "athena-test"
    // must verify through the Rust side.
    let hash = bcrypt::hash("athena-test", 12).expect("hash");
    assert!(bcrypt::verify("athena-test", &hash).unwrap());
    assert!(!bcrypt::verify("wrong-password", &hash).unwrap());
}

#[tokio::test]
async fn login_rejects_unverified_email_when_verification_is_required() {
    use athena_control_api::auth_routes::{register_routes, routes};
    use athena_core_control_service::store::PgCoreControlStore;
    use axum::{
        body::Body,
        http::{header, Request, StatusCode},
    };
    use tower::ServiceExt;

    let _serial = serial().lock().await;
    let Some(pool) = connect().await else { return };
    let store = PgCoreControlStore::new(pool);
    let auth = AuthConfig {
        email_verification_required: true,
        ..auth_config()
    };
    let email = format!("unverified-{}@test.local", Uuid::new_v4());
    let password = "StrongPass123!@#";
    let registration = register_routes(
        store.clone(),
        auth.clone(),
        athena_control_api::edition::core_edition(),
        "http://localhost:5173".to_string(),
        Default::default(),
    );
    let (status, body) = login_session_request(
        registration,
        "POST",
        "/api/auth/register".to_string(),
        None,
        Some(json!({"email": email, "password": password})),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["email_verified"], false);

    // The same credentials are rejected only when the verification policy is enabled.
    for required in [true, false] {
        let auth = AuthConfig {
            email_verification_required: required,
            ..auth.clone()
        };
        let form = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("username", &email)
            .append_pair("password", password)
            .finish();
        let response = routes(store.clone(), auth)
            .oneshot(
                Request::post("/api/auth/login")
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Body::from(form))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let has_cookie = response.headers().contains_key(header::SET_COOKIE);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        if required {
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
            assert_eq!(
                body["failure"]["message"],
                "Email not verified. Please check your inbox for a verification link."
            );
            assert!(!has_cookie);
            assert!(body.get("access_token").is_none());
        } else {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(has_cookie);
            assert!(body["access_token"].is_string());
        }
    }
}
