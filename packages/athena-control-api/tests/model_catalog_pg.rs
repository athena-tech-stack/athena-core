//! PG-backed proof of atomic team Connection route-set creation and editing.
//! Skips without ATHENA_TEST_DATABASE_URL.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use std::{collections::HashMap, sync::Arc};

use athena_control_api::{
    auth::AuthConfig,
    auth_routes::issue_browser_session,
    models_catalog,
    turn_driver::model_access::{
        select_constructible_session_model, ConstructibleSessionModelScan,
    },
};
use athena_core_control_service::{crypto::CredentialCipher, store::PgCoreControlStore};
use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    Router,
};
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tower::ServiceExt;
use uuid::Uuid;

const TEST_CREDENTIAL_KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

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

fn router(pool: PgPool) -> Router {
    router_with_credentials(pool, HashMap::new())
}

fn router_with_credentials(pool: PgPool, inference: HashMap<String, String>) -> Router {
    models_catalog::routes(
        PgCoreControlStore::new(pool),
        AuthConfig::default(),
        Arc::new(inference.into()),
        Some(Arc::new(
            CredentialCipher::from_keys(TEST_CREDENTIAL_KEY, None).expect("test credential cipher"),
        )),
    )
}

async fn json_request(
    router: &Router,
    token: &str,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
        .expect("request");
    let response = router.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, body)
}

async fn seed_team(pool: &PgPool, user_id: Uuid, label: &str) -> Uuid {
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, $2, $3, now())",
        team_id,
        format!("Model Catalog {label}"),
        format!("model-catalog-{label}-{team_id}"),
    )
    .execute(pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id,
    )
    .execute(pool)
    .await
    .expect("team member");
    team_id
}

async fn seed_installation_model(pool: &PgPool, ordinal: i32) -> Uuid {
    let model_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, model_key, name, label, provenance, context_window_tokens, \
              auto_compact_input_tokens, is_active, sort_order, bootstrap_key) \
         VALUES ($1, 'installation', $2, $3, $4, 'test', 100000, 90000, true, $5, $6)",
        model_id,
        format!("catalog-model-{ordinal}-{model_id}"),
        format!("catalog-model-{ordinal}"),
        format!("Catalog Model {ordinal}"),
        ordinal,
        format!("catalog-model-{model_id}"),
    )
    .execute(pool)
    .await
    .expect("model");
    model_id
}

#[tokio::test]
async fn lab_model_routes_share_agent_configuration_readiness() {
    let Some(pool) = connect().await else { return };
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("model-readiness-{user_id}@test.local"),
    )
    .await;
    let team_id = seed_team(&pool, user_id, "readiness").await;
    let model_id = seed_installation_model(&pool, 101).await;
    let model_without_connection = seed_installation_model(&pool, 102).await;
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Model readiness', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("model-readiness-{lab_id}"),
    )
    .execute(&pool)
    .await
    .expect("lab");

    let missing_connection_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, \
              secret_env_var, is_active) \
         VALUES ($1, 'team', $2, 'Missing credential', \
                 'https://missing-credential.example.test/v1', 'bearer', \
                 'environment', 'CATALOG_READINESS_SECRET', true)",
        missing_connection_id,
        team_id,
    )
    .execute(&pool)
    .await
    .expect("missing-credential connection");
    let invalid_connection_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, is_active) \
         VALUES ($1, 'team', $2, 'Invalid connection', 'http://127.0.0.1:9000/v1', \
                 'none', 'none', true)",
        invalid_connection_id,
        team_id,
    )
    .execute(&pool)
    .await
    .expect("invalid connection");
    let ready_connection_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, is_active) \
         VALUES ($1, 'team', $2, 'Ready connection', 'https://ready.example.test/v1', \
                 'none', 'none', true)",
        ready_connection_id,
        team_id,
    )
    .execute(&pool)
    .await
    .expect("ready connection");

    let missing_route_id = Uuid::new_v4();
    let invalid_route_id = Uuid::new_v4();
    let ready_route_id = Uuid::new_v4();
    for (route_id, connection_id, sort_order) in [
        (missing_route_id, missing_connection_id, 0),
        (invalid_route_id, invalid_connection_id, 1),
        (ready_route_id, ready_connection_id, 2),
    ] {
        sqlx::query!(
            "INSERT INTO model_routes \
                 (id, model_id, inference_connection_id, adapter, \
                  is_active, sort_order) \
             VALUES ($1, $2, $3, 'openai_chat_completions', true, $4)",
            route_id,
            model_id,
            connection_id,
            sort_order,
        )
        .execute(&pool)
        .await
        .expect("model route");
    }

    let (token, _) = issue_browser_session(&pool, &AuthConfig::default(), user_id)
        .await
        .expect("browser token");
    let no_credentials = router_with_credentials(pool.clone(), HashMap::new());
    let (status, catalog) = json_request(
        &no_credentials,
        &token,
        Method::GET,
        &format!("/api/v1/labs/{lab_id}/model-routes?include_unavailable=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{catalog}");
    assert!(catalog["default_route_id"].is_null());
    assert_eq!(catalog["effective_default_route_id"], json!(ready_route_id));
    let unrouted = catalog["unrouted_models"]
        .as_array()
        .expect("unrouted models");
    assert!(unrouted
        .iter()
        .any(|model| model["id"] == json!(model_without_connection)));
    assert!(unrouted.iter().all(|model| model["id"] != json!(model_id)));
    assert!(!catalog.to_string().contains("CATALOG_READINESS_SECRET"));
    let omitted_selection =
        select_constructible_session_model(&pool, None, &Default::default(), team_id)
            .await
            .expect("omitted-model selection without credentials");
    assert!(matches!(
        omitted_selection,
        ConstructibleSessionModelScan::Selected(selection)
            if selection.model_route_id == ready_route_id
    ));
    let routes = catalog["routes"].as_array().expect("catalog routes");
    let route = |id: Uuid| {
        routes
            .iter()
            .find(|route| route["id"] == json!(id))
            .expect("route projection")
    };
    assert_eq!(
        route(missing_route_id)["unavailable_reason"]["code"],
        "credential_missing"
    );
    assert_eq!(
        route(missing_route_id)["unavailable_reason"]["required_action"],
        "configure_connection"
    );
    assert!(!route(missing_route_id)["unavailable_reason"]["detail"]
        .as_str()
        .expect("safe detail")
        .contains("CATALOG_READINESS_SECRET"));
    assert_eq!(
        route(invalid_route_id)["unavailable_reason"]["code"],
        "connection_invalid"
    );
    assert_eq!(route(ready_route_id)["selectable"], true);
    assert!(route(ready_route_id)["unavailable_reason"].is_null());

    let (status, selectable_catalog) = json_request(
        &no_credentials,
        &token,
        Method::GET,
        &format!("/api/v1/labs/{lab_id}/model-routes"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{selectable_catalog}");
    assert_eq!(
        selectable_catalog["routes"]
            .as_array()
            .expect("selectable routes")
            .iter()
            .map(|route| route["id"].clone())
            .collect::<Vec<_>>(),
        vec![json!(ready_route_id)]
    );

    let configured_secrets = HashMap::from([(
        "CATALOG_READINESS_SECRET".to_string(),
        "configured-value".to_string(),
    )]);
    let configured = router_with_credentials(pool.clone(), configured_secrets.clone());
    let (status, configured_catalog) = json_request(
        &configured,
        &token,
        Method::GET,
        &format!("/api/v1/labs/{lab_id}/model-routes"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{configured_catalog}");
    let configured_ids: Vec<Value> = configured_catalog["routes"]
        .as_array()
        .expect("configured routes")
        .iter()
        .map(|route| route["id"].clone())
        .collect();
    assert_eq!(
        configured_catalog["effective_default_route_id"],
        json!(missing_route_id)
    );
    assert!(!configured_catalog.to_string().contains("configured-value"));
    let configured_omitted_selection =
        select_constructible_session_model(&pool, None, &configured_secrets.into(), team_id)
            .await
            .expect("omitted-model selection with credential");
    assert!(matches!(
        configured_omitted_selection,
        ConstructibleSessionModelScan::Selected(selection)
            if selection.model_route_id == missing_route_id
    ));
    assert!(configured_ids.contains(&json!(missing_route_id)));
    assert!(configured_ids.contains(&json!(ready_route_id)));
    assert!(!configured_ids.contains(&json!(invalid_route_id)));
}

#[tokio::test]
async fn team_connection_routes_create_reconcile_and_preserve_history_atomically() {
    let Some(pool) = connect().await else { return };
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("model-catalog-{user_id}@test.local"),
    )
    .await;
    let team_id = seed_team(&pool, user_id, "owner").await;
    let other_team_id = seed_team(&pool, user_id, "other").await;
    let model_a = seed_installation_model(&pool, 1).await;
    let model_b = seed_installation_model(&pool, 2).await;
    let model_c = seed_installation_model(&pool, 3).await;
    let (token, _) = issue_browser_session(&pool, &AuthConfig::default(), user_id)
        .await
        .expect("browser token");
    let router = router(pool.clone());

    let create_body = json!({
        "name": "Shared endpoint",
        "endpoint_url": "https://inference.example.test/v1",
        "auth_mode": "bearer",
        "credential": "one-connection-secret",
        "routes": [{
            "model_id": model_a,
            "adapter": "openai_chat_completions"
        }, {
            "model_id": model_b,
            "adapter": "openai_chat_completions"
        }]
    });
    let (status, created) = json_request(
        &router,
        &token,
        Method::POST,
        &format!("/api/v1/teams/{team_id}/inference-connections"),
        Some(create_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let connection_id =
        Uuid::parse_str(created["id"].as_str().expect("connection id")).expect("connection UUID");
    assert_eq!(created["routes"].as_array().expect("routes").len(), 2);
    let connection_count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_connections \
         WHERE id = $1 AND team_id = $2 AND scope = 'team'",
        connection_id,
        team_id,
    )
    .fetch_one(&pool)
    .await
    .expect("connection count");
    let route_count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM model_routes \
         WHERE inference_connection_id = $1 AND is_active = true",
        connection_id,
    )
    .fetch_one(&pool)
    .await
    .expect("route count");
    assert_eq!((connection_count, route_count), (1, 2));
    let credential_before: String = sqlx::query_scalar!(
        "SELECT encrypted_credential AS \"encrypted_credential!\" \
         FROM inference_connections WHERE id = $1",
        connection_id,
    )
    .fetch_one(&pool)
    .await
    .expect("encrypted credential");

    let duplicate_name = format!("Duplicate route request {connection_id}");
    let mut duplicate_body = create_body.clone();
    duplicate_body["name"] = json!(duplicate_name.clone());
    duplicate_body["routes"] = json!([
        duplicate_body["routes"][0].clone(),
        duplicate_body["routes"][0].clone()
    ]);
    let (status, _) = json_request(
        &router,
        &token,
        Method::POST,
        &format!("/api/v1/teams/{team_id}/inference-connections"),
        Some(duplicate_body),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let duplicate_rolled_back = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_connections WHERE name = $1",
        duplicate_name,
    )
    .fetch_one(&pool)
    .await
    .expect("duplicate connection rollback");
    assert_eq!(duplicate_rolled_back, 0);

    let invalid_name = format!("Invalid route request {connection_id}");
    let invalid_body = json!({
        "name": invalid_name,
        "endpoint_url": "https://invalid.example.test/v1",
        "auth_mode": "none",
        "routes": [{
            "model_id": model_a,
            "adapter": "openai_chat_completions"
        }, {
            "model_id": Uuid::new_v4(),
            "adapter": "openai_chat_completions"
        }]
    });
    let (status, _) = json_request(
        &router,
        &token,
        Method::POST,
        &format!("/api/v1/teams/{team_id}/inference-connections"),
        Some(invalid_body),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let rolled_back = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_connections WHERE name = $1",
        invalid_name,
    )
    .fetch_one(&pool)
    .await
    .expect("rolled back connection");
    assert_eq!(rolled_back, 0);

    let route_a_id = sqlx::query_scalar!(
        "SELECT id FROM model_routes \
         WHERE inference_connection_id = $1 AND model_id = $2 AND is_active = true",
        connection_id,
        model_a,
    )
    .fetch_one(&pool)
    .await
    .expect("route A");
    let route_b_id = sqlx::query_scalar!(
        "SELECT id FROM model_routes \
         WHERE inference_connection_id = $1 AND model_id = $2 AND is_active = true",
        connection_id,
        model_b,
    )
    .fetch_one(&pool)
    .await
    .expect("route B");

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Catalog history', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("catalog-history-{lab_id}"),
    )
    .execute(&pool)
    .await
    .expect("lab");
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, \
              total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'Historical route', 0, 0, 0, 0, now(), now())",
        session_id,
        lab_id,
        user_id,
    )
    .execute(&pool)
    .await
    .expect("session");
    let transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, starter_preview, status, \
              pending_directive_count, model_route_id) \
         VALUES ($1, $2, $3, 1, 'Historical route', 'idle', 0, $4)",
        transcript_id,
        session_id,
        user_id,
        route_a_id,
    )
    .execute(&pool)
    .await
    .expect("transcript");
    let usage_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO usage_ledger \
             (id, user_id, lab_id, session_id, input_tokens, output_tokens, num_turns, \
              team_id, model_id, model_route_id, inference_connection_id) \
         VALUES ($1, $2, $3, $4, 10, 5, 1, $5, $6, $7, $8)",
        usage_id,
        user_id,
        lab_id,
        session_id.to_string(),
        team_id,
        model_a,
        route_a_id,
        connection_id,
    )
    .execute(&pool)
    .await
    .expect("usage");

    let edit_body = json!({
        "routes": [{
            "model_id": model_b,
            "adapter": "openai_chat_completions",
            "thinking_options": [{"effort": "low"}, {"effort": "high"}]
        }, {
            "model_id": model_c,
            "adapter": "anthropic_messages"
        }]
    });
    let (status, edited) = json_request(
        &router,
        &token,
        Method::PUT,
        &format!("/api/v1/teams/{team_id}/inference-connections/{connection_id}/routes"),
        Some(edit_body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{edited}");
    let edited_routes = edited["routes"].as_array().expect("edited routes");
    assert_eq!(edited_routes.len(), 2);
    let retained = edited_routes
        .iter()
        .find(|route| route["id"] == json!(route_b_id))
        .expect("changing thinking options preserves the route");
    assert_eq!(
        retained["thinking_options"],
        json!([{"effort": "low"}, {"effort": "high"}])
    );
    let route_states: Vec<(Uuid, bool)> = sqlx::query_as!(
        RouteState,
        "SELECT model_id, is_active FROM model_routes \
         WHERE inference_connection_id = $1 ORDER BY model_id",
        connection_id,
    )
    .fetch_all(&pool)
    .await
    .expect("route states")
    .into_iter()
    .map(|row| (row.model_id, row.is_active))
    .collect();
    assert!(route_states.contains(&(model_a, false)));
    assert!(route_states.contains(&(model_b, true)));
    assert!(route_states.contains(&(model_c, true)));
    let credential_after: String = sqlx::query_scalar!(
        "SELECT encrypted_credential AS \"encrypted_credential!\" \
         FROM inference_connections WHERE id = $1",
        connection_id,
    )
    .fetch_one(&pool)
    .await
    .expect("unchanged credential");
    assert_eq!(credential_after, credential_before);
    let historical_refs = sqlx::query_as!(
        HistoricalRefs,
        "SELECT transcript.model_route_id AS transcript_route_id, usage.model_route_id AS usage_route_id \
         FROM session_transcripts transcript \
         JOIN usage_ledger usage ON usage.id = $2 \
         WHERE transcript.id = $1",
        transcript_id,
        usage_id,
    )
    .fetch_one(&pool)
    .await
    .expect("historical route references");
    assert_eq!(historical_refs.transcript_route_id, route_a_id);
    assert_eq!(historical_refs.usage_route_id, route_a_id);

    let (status, catalog) = json_request(
        &router,
        &token,
        Method::GET,
        &format!("/api/v1/teams/{team_id}/models?include_unavailable=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{catalog}");
    let models = catalog["models"].as_array().expect("catalog models");
    let model_a_projection = models
        .iter()
        .find(|model| model["id"] == json!(model_a))
        .expect("model A projection");
    let model_c_projection = models
        .iter()
        .find(|model| model["id"] == json!(model_c))
        .expect("model C projection");
    assert!(model_a_projection["routes"]
        .as_array()
        .expect("model A routes")
        .iter()
        .all(|route| route["connection"]["id"] != json!(connection_id)));
    assert!(model_c_projection["routes"]
        .as_array()
        .expect("model C routes")
        .iter()
        .any(|route| route["connection"]["id"] == json!(connection_id)));

    let (status, _) = json_request(
        &router,
        &token,
        Method::PUT,
        &format!("/api/v1/teams/{other_team_id}/inference-connections/{connection_id}/routes"),
        Some(json!({ "routes": [{
            "model_id": model_b,
            "adapter": "openai_chat_completions"
        }] })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let installation_connection_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, name, endpoint_url, auth_mode, secret_source, is_active, bootstrap_key) \
         VALUES ($1, 'installation', 'Platform endpoint', 'https://platform.example.test/v1', \
                 'none', 'none', true, $2)",
        installation_connection_id,
        format!("platform-connection-{installation_connection_id}"),
    )
    .execute(&pool)
    .await
    .expect("installation connection");
    let (status, _) = json_request(
        &router,
        &token,
        Method::PUT,
        &format!(
            "/api/v1/teams/{team_id}/inference-connections/{installation_connection_id}/routes"
        ),
        Some(json!({ "routes": [{
            "model_id": model_a,
            "adapter": "openai_chat_completions"
        }] })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, reactivated) = json_request(
        &router,
        &token,
        Method::PUT,
        &format!("/api/v1/teams/{team_id}/inference-connections/{connection_id}/routes"),
        Some(json!({ "routes": [{
            "model_id": model_a,
            "adapter": "openai_chat_completions"
        }, {
            "model_id": model_c,
            "adapter": "anthropic_messages"
        }] })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reactivated}");
    let reactivated_route_a = sqlx::query_scalar!(
        "SELECT id FROM model_routes \
         WHERE inference_connection_id = $1 AND model_id = $2 AND is_active = true",
        connection_id,
        model_a,
    )
    .fetch_one(&pool)
    .await
    .expect("reactivated route A");
    assert_eq!(reactivated_route_a, route_a_id);
    let route_b_still_exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM model_routes WHERE id = $1) AS \"exists!\"",
        route_b_id,
    )
    .fetch_one(&pool)
    .await
    .expect("route B retained");
    assert!(route_b_still_exists);
}

#[tokio::test]
async fn team_connection_admission_is_plan_neutral() {
    let Some(pool) = connect().await else { return };
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("plan-neutral-connection-{user_id}@test.local"),
    )
    .await;
    let team_id = seed_team(&pool, user_id, "plan-neutral-connections").await;
    let (token, _) = issue_browser_session(&pool, &AuthConfig::default(), user_id)
        .await
        .expect("browser token");
    let router = router(pool.clone());

    // Six active connections deliberately crosses both retired plan caps (Free=1, Pro=5).
    for ordinal in 1..=6 {
        let model_id = seed_installation_model(&pool, 300 + ordinal).await;
        let (status, response) = json_request(
            &router,
            &token,
            Method::POST,
            &format!("/api/v1/teams/{team_id}/inference-connections"),
            Some(json!({
                "name": format!("Plan-neutral connection {ordinal}"),
                "endpoint_url": format!("https://plan-neutral-{ordinal}.example.test/v1"),
                "auth_mode": "none",
                "routes": [{
                    "model_id": model_id,
                    "adapter": "openai_chat_completions"
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{response}");
    }
    let active_connections = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_connections \
         WHERE team_id = $1 AND scope = 'team' AND is_active = true",
        team_id,
    )
    .fetch_one(&pool)
    .await
    .expect("active connection count");
    assert_eq!(active_connections, 6);
}

#[tokio::test]
async fn team_connection_rejects_duplicate_model_selector_keys_atomically() {
    let Some(pool) = connect().await else { return };
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("model-selector-{user_id}@test.local"),
    )
    .await;
    let team_id = seed_team(&pool, user_id, "selector-uniqueness").await;
    let installation_model_id = seed_installation_model(&pool, 201).await;
    let model_key = sqlx::query_scalar!(
        "SELECT model_key FROM models WHERE id = $1",
        installation_model_id,
    )
    .fetch_one(&pool)
    .await
    .expect("installation model key");
    let team_model_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, $3, 'Team selector collision', 'test', \
                 100000, 90000, true, 0)",
        team_model_id,
        team_id,
        model_key,
    )
    .execute(&pool)
    .await
    .expect("team model with scope-local duplicate key");
    let (token, _) = issue_browser_session(&pool, &AuthConfig::default(), user_id)
        .await
        .expect("browser token");
    let router = router(pool.clone());
    let connection_name = format!("Ambiguous selector {team_id}");

    let (status, response) = json_request(
        &router,
        &token,
        Method::POST,
        &format!("/api/v1/teams/{team_id}/inference-connections"),
        Some(json!({
            "name": connection_name,
            "endpoint_url": "https://ambiguous-selector.example.test/v1",
            "auth_mode": "none",
            "routes": [{
                "model_id": installation_model_id,
                "adapter": "openai_chat_completions"
            }, {
                "model_id": team_model_id,
                "adapter": "openai_chat_completions"
            }]
        })),
    )
    .await;

    assert_eq!(status, StatusCode::CONFLICT, "{response}");
    assert_eq!(
        response["failure"]["message"],
        "a connection may expose each model selector once"
    );
    let persisted_connection_count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_connections \
         WHERE team_id = $1 AND name = $2",
        team_id,
        connection_name,
    )
    .fetch_one(&pool)
    .await
    .expect("rolled-back connection count");
    assert_eq!(persisted_connection_count, 0);
}

#[tokio::test]
async fn team_models_have_immutable_provider_ids_and_disable_their_routes() {
    let Some(pool) = connect().await else { return };
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("team-model-{user_id}@test.local"),
    )
    .await;
    let team_id = seed_team(&pool, user_id, "model-owner").await;
    let other_team_id = seed_team(&pool, user_id, "model-other").await;
    let installation_model_id = seed_installation_model(&pool, 90).await;
    sqlx::query!(
        "UPDATE models SET created_at = TIMESTAMPTZ '2020-01-01 00:00:00+00' WHERE id = $1",
        installation_model_id,
    )
    .execute(&pool)
    .await
    .expect("stable installation model creation time");
    let (token, _) = issue_browser_session(&pool, &AuthConfig::default(), user_id)
        .await
        .expect("browser token");
    let router = router(pool.clone());
    let model_key = format!("provider-model-{team_id}");

    let (status, created) = json_request(
        &router,
        &token,
        Method::POST,
        &format!("/api/v1/teams/{team_id}/models"),
        Some(json!({
            "model_key": model_key,
            "label": "Provider Model",
            "description": "Created by the team",
            "context_window_tokens": 131072,
            "auto_compact_input_tokens": 110000
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let model_id = Uuid::parse_str(created["id"].as_str().expect("model id")).expect("model UUID");
    assert_eq!(created["model_key"], model_key);
    assert_eq!(created["scope"], "team");

    let (status, catalog) = json_request(
        &router,
        &token,
        Method::GET,
        &format!("/api/v1/teams/{team_id}/models?include_unavailable=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{catalog}");
    let listed_model_ids: Vec<&str> = catalog["models"]
        .as_array()
        .expect("model catalog")
        .iter()
        .filter_map(|model| model["id"].as_str())
        .collect();
    let installation_model_id_text = installation_model_id.to_string();
    let team_model_id_text = model_id.to_string();
    let installation_position = listed_model_ids
        .iter()
        .position(|id| *id == installation_model_id_text)
        .expect("installation model position");
    let team_position = listed_model_ids
        .iter()
        .position(|id| *id == team_model_id_text)
        .expect("team model position");
    assert!(installation_position < team_position);

    let (status, _) = json_request(
        &router,
        &token,
        Method::PATCH,
        &format!("/api/v1/teams/{team_id}/models/{model_id}"),
        Some(json!({
            "model_key": "cannot-change",
            "label": "Renamed Provider Model",
            "description": null,
            "context_window_tokens": 131072,
            "auto_compact_input_tokens": 100000
        })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    let (status, updated) = json_request(
        &router,
        &token,
        Method::PATCH,
        &format!("/api/v1/teams/{team_id}/models/{model_id}"),
        Some(json!({
            "label": "Renamed Provider Model",
            "description": null,
            "context_window_tokens": 131072,
            "auto_compact_input_tokens": 100000
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["model_key"], model_key);
    assert_eq!(updated["label"], "Renamed Provider Model");

    let (status, _) = json_request(
        &router,
        &token,
        Method::PATCH,
        &format!("/api/v1/teams/{other_team_id}/models/{model_id}"),
        Some(json!({
            "label": "Wrong Team",
            "description": null,
            "context_window_tokens": 131072,
            "auto_compact_input_tokens": 100000
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = json_request(
        &router,
        &token,
        Method::DELETE,
        &format!("/api/v1/teams/{team_id}/models/{installation_model_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, connection) = json_request(
        &router,
        &token,
        Method::POST,
        &format!("/api/v1/teams/{team_id}/inference-connections"),
        Some(json!({
            "name": "Team provider endpoint",
            "endpoint_url": "https://team-provider.example.test/v1",
            "auth_mode": "none",
            "routes": [{
                "model_id": model_id,
                "adapter": "openai_chat_completions"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{connection}");
    let connection_id = Uuid::parse_str(connection["id"].as_str().expect("connection id"))
        .expect("connection UUID");

    let (status, _) = json_request(
        &router,
        &token,
        Method::DELETE,
        &format!("/api/v1/teams/{team_id}/models/{model_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let state = sqlx::query!(
        "SELECT model.is_active AS model_active, route.is_active AS route_active, \
                connection.is_active AS connection_active \
         FROM models model \
         JOIN model_routes route ON route.model_id = model.id \
         JOIN inference_connections connection ON connection.id = route.inference_connection_id \
         WHERE model.id = $1 AND connection.id = $2",
        model_id,
        connection_id,
    )
    .fetch_one(&pool)
    .await
    .expect("disabled model state");
    assert!(!state.model_active);
    assert!(!state.route_active);
    assert!(state.connection_active);
}

#[derive(Debug)]
struct RouteState {
    model_id: Uuid,
    is_active: bool,
}

#[derive(Debug)]
struct HistoricalRefs {
    transcript_route_id: Uuid,
    usage_route_id: Uuid,
}
