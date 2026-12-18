//! Wire-level OAuth and stateless MCP across two independent API instances.
use super::*;
use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

mod team_access;

async fn request(
    app: &Router,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    value: Value,
    form: bool,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "127.0.0.1:8000");
    if let Some(token) = bearer {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    let body = if form {
        let mut encoded = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in value.as_object().unwrap() {
            encoded.append_pair(key, value.as_str().unwrap());
        }
        builder = builder.header("content-type", "application/x-www-form-urlencoded");
        encoded.finish()
    } else {
        builder = builder.header("content-type", "application/json");
        if path == "/mcp" {
            builder = builder
                .header("accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2026-07-28")
                .header("Mcp-Method", value["method"].as_str().unwrap());
            if let Some(name) = value["params"]["name"].as_str() {
                builder = builder.header("Mcp-Name", name);
            }
        }
        value.to_string()
    };
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    assert!(!response.headers().contains_key("mcp-session-id"));
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let output = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"text":String::from_utf8_lossy(&bytes)}))
    };
    (status, output)
}

async fn rpc(app: &Router, bearer: &str, method: &str, mut params: Value) -> (StatusCode, Value) {
    params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion":"2026-07-28",
        "io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"test-client","version":"1"}});
    request(
        app,
        "POST",
        "/mcp",
        Some(bearer),
        json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
        false,
    )
    .await
}

async fn authorize(app: &Router, browser: &str, client_id: &str, verifier: &str) -> Value {
    let (status, output) = request(app,"POST","/api/mcp/oauth/authorize",Some(browser),json!({
        "approve":true,"request":{"client_id":client_id,"redirect_uri":"http://127.0.0.1:7777/callback",
        "response_type":"code","code_challenge_method":"S256","code_challenge":URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
        "resource":"http://127.0.0.1:8000/mcp","scope":"athena:tools","state":"client-state"}}),false).await;
    assert_eq!(status, StatusCode::OK, "{output}");
    let redirect = url::Url::parse(output["redirect_uri"].as_str().unwrap()).unwrap();
    let params = redirect.query_pairs().collect::<HashMap<_, _>>();
    assert_eq!(params["state"], "client-state");
    assert_eq!(params["iss"], "http://127.0.0.1:8000");
    json!({"grant_type":"authorization_code","client_id":client_id,"code":params["code"],
        "redirect_uri":"http://127.0.0.1:7777/callback","code_verifier":verifier,"resource":"http://127.0.0.1:8000/mcp"})
}

#[tokio::test]
async fn hosted_mcp_oauth_is_resource_bound_revocable_and_replica_independent() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let config = crate::config::CoreConfig::from_values(&HashMap::from([
        ("ENVIRONMENT".into(), "development".into()),
        ("MANAGED_ARTIFACT_STORE_PROVIDER".into(), "s3".into()),
        (
            "MANAGED_ARTIFACT_STORE_S3_BUCKET".into(),
            "athena-test".into(),
        ),
        (
            "ATHENA_CREDENTIAL_KEY".into(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
        ),
    ]))
    .unwrap();
    let application =
        || crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let a = crate::mcp::routes(application(), &config);
    let second = application();
    let runtime = second.runtime.clone();
    let b = crate::mcp::routes(second, &config);
    let (browser, _) =
        crate::auth_routes::issue_browser_session(&pool, &config.auth, seed.owner_user_id)
            .await
            .unwrap();
    let (peer_browser, _) =
        crate::auth_routes::issue_browser_session(&pool, &config.auth, seed.peer_user_id)
            .await
            .unwrap();
    assert_eq!(
        rpc(&a, &browser, "tools/list", json!({})).await.0,
        StatusCode::UNAUTHORIZED
    );
    let (_, metadata) = request(
        &a,
        "GET",
        "/.well-known/oauth-protected-resource/mcp",
        None,
        json!({}),
        false,
    )
    .await;
    assert_eq!(metadata["resource"], "http://127.0.0.1:8000/mcp");
    let (status, client) = request(
        &a,
        "POST",
        "/api/mcp/oauth/register",
        None,
        json!({"client_name":"External test agent",
        "redirect_uris":["http://127.0.0.1:7777/callback"],"token_endpoint_auth_method":"none"}),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let client_id = client["client_id"].as_str().unwrap();
    let verifier = "v".repeat(64);
    let exchange = authorize(&a, &browser, client_id, &verifier).await;
    let mut bad = exchange.clone();
    bad["code_verifier"] = json!("x".repeat(64));
    assert_eq!(
        request(&b, "POST", "/api/mcp/oauth/token", None, bad, true)
            .await
            .1["error"],
        "invalid_grant"
    );
    let mut bad = exchange.clone();
    bad["resource"] = json!("https://other.test/mcp");
    assert_eq!(
        request(&b, "POST", "/api/mcp/oauth/token", None, bad, true)
            .await
            .1["error"],
        "invalid_target"
    );
    let (status, tokens) = request(
        &b,
        "POST",
        "/api/mcp/oauth/token",
        None,
        exchange.clone(),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tokens}");
    let access = tokens["access_token"].as_str().unwrap();
    let (status, discovery) = rpc(&b, access, "server/discover", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{discovery}");
    assert_eq!(
        discovery["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "athenalabs"
    );
    let (status, catalog) = rpc(&a, access, "tools/list", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{catalog}");
    assert!(catalog["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["name"] == "athena_lab"));
    let (_, created) = rpc(
        &a,
        access,
        "tools/call",
        json!({"name":"athena_session","arguments":{
            "action":"create","lab_id":seed.lab_id,"repos":[],"idempotency_key":"mcp-visible-session"}}),
    )
    .await;
    let session_id = created["result"]["structuredContent"]["id"]
        .as_str()
        .expect("created session ID");
    let subscriber = Uuid::new_v4();
    runtime
        .live_events
        .subscribe("lab-notifications", [seed.lab_id], subscriber)
        .unwrap();
    let (_, renamed) = rpc(
        &b,
        access,
        "tools/call",
        json!({"name":"athena_session","arguments":{
        "action":"rename","session_id":session_id,"title":"MCP across replicas"}}),
    )
    .await;
    assert_ne!(renamed["result"]["isError"], true, "{renamed}");
    let event = runtime
        .live_events
        .next("lab-notifications", subscriber)
        .envelope
        .unwrap();
    assert_eq!(
        event.payload["sessionCollectionInvalidated"]["sessionId"],
        session_id
    );
    let (_, session) = rpc(
        &a,
        access,
        "tools/call",
        json!({"name":"athena_session","arguments":{"action":"get","session_id":session_id}}),
    )
    .await;
    assert_eq!(
        session["result"]["structuredContent"]["title"],
        "MCP across replicas"
    );
    let (_, sent) = rpc(&a,access,"tools/call",json!({"name":"athena_agent_control","arguments":{
        "action":"send","agent_id":seed.agent_id,"text":"inspect the workflow","idempotency_key":"hosted-mcp-send"}})).await;
    assert_ne!(sent["result"]["isError"], true, "{sent}");
    let (_, stopped) = rpc(
        &b,
        access,
        "tools/call",
        json!({"name":"athena_agent_control","arguments":{
        "action":"stop","agent_id":seed.agent_id,"idempotency_key":"hosted-mcp-stop"}}),
    )
    .await;
    assert_ne!(stopped["result"]["isError"], true, "{stopped}");
    let (_, read) = rpc(
        &b,
        access,
        "tools/call",
        json!({"name":"athena_lab","arguments":{"action":"get","lab_id":seed.lab_id}}),
    )
    .await;
    assert_eq!(
        read["result"]["structuredContent"]["lab"]["id"],
        seed.lab_id.to_string(),
        "{read}"
    );
    // Single-use code replay revokes the issued grant on every replica.
    assert_eq!(
        request(&a, "POST", "/api/mcp/oauth/token", None, exchange, true)
            .await
            .1["error"],
        "invalid_grant"
    );
    assert_eq!(
        rpc(&b, access, "tools/list", json!({})).await.0,
        StatusCode::UNAUTHORIZED
    );
    let exchange = authorize(&a, &browser, client_id, &verifier).await;
    let (_, tokens) = request(&b, "POST", "/api/mcp/oauth/token", None, exchange, true).await;
    let refresh = json!({"grant_type":"refresh_token","client_id":client_id,"resource":"http://127.0.0.1:8000/mcp","refresh_token":tokens["refresh_token"]});
    let (status, rotated) = request(
        &a,
        "POST",
        "/api/mcp/oauth/token",
        None,
        refresh.clone(),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated}");
    assert_ne!(rotated["refresh_token"], tokens["refresh_token"]);
    assert_eq!(
        request(&b, "POST", "/api/mcp/oauth/token", None, refresh, true)
            .await
            .1["error"],
        "invalid_grant"
    );
    assert_eq!(
        rpc(
            &a,
            rotated["access_token"].as_str().unwrap(),
            "tools/list",
            json!({})
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    let exchange = authorize(&b, &browser, client_id, &verifier).await;
    let (_, tokens) = request(&a, "POST", "/api/mcp/oauth/token", None, exchange, true).await;
    let access = tokens["access_token"].as_str().unwrap();
    let (_, grants) = request(
        &b,
        "GET",
        "/api/mcp/oauth/grants",
        Some(&browser),
        json!({}),
        false,
    )
    .await;
    let grant = grants["grants"][0]["id"].as_str().unwrap();
    request(
        &a,
        "DELETE",
        &format!("/api/mcp/oauth/grants/{grant}"),
        Some(&peer_browser),
        json!({}),
        false,
    )
    .await;
    assert_eq!(
        rpc(&b, access, "tools/list", json!({})).await.0,
        StatusCode::OK
    );
    request(
        &a,
        "DELETE",
        &format!("/api/mcp/oauth/grants/{grant}"),
        Some(&browser),
        json!({}),
        false,
    )
    .await;
    assert_eq!(
        rpc(&b, access, "tools/list", json!({})).await.0,
        StatusCode::UNAUTHORIZED
    );
    pool.close().await;
}

#[tokio::test]
async fn mcp_oauth_cleanup_reclaims_dead_credentials_and_preserves_refresh_replay_records() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let expired_client = format!("expired-{}", Uuid::new_v4());
    let revoked_client = format!("revoked-{}", Uuid::new_v4());
    let active_client = format!("active-{}", Uuid::new_v4());
    for client_id in [&expired_client, &revoked_client, &active_client] {
        sqlx::query!(
            "INSERT INTO mcp_oauth_clients (id, name, redirect_uris, created_at) \
             VALUES ($1, 'Retention test', $2, now() - interval '2 days')",
            client_id,
            json!(["http://127.0.0.1:7777/callback"]),
        )
        .execute(&pool)
        .await
        .unwrap();
    }

    let expired_grant = Uuid::new_v4();
    let revoked_grant = Uuid::new_v4();
    let active_grant = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO mcp_oauth_grants \
           (id,user_id,client_id,resource,scope,redirect_uri,code_hash,code_challenge,code_expires_at,code_consumed_at,expires_at,revoked_at) \
         VALUES \
           ($1,$4,$5,'http://127.0.0.1:8000/mcp','athena:tools','http://127.0.0.1:7777/callback',$8,'challenge',now() - interval '2 days',now() - interval '2 days',now() - interval '1 day',NULL), \
           ($2,$4,$6,'http://127.0.0.1:8000/mcp','athena:tools','http://127.0.0.1:7777/callback',$9,'challenge',now() + interval '5 minutes',now(),now() + interval '1 day',now()), \
           ($3,$4,$7,'http://127.0.0.1:8000/mcp','athena:tools','http://127.0.0.1:7777/callback',$10,'challenge',now() + interval '5 minutes',now(),now() + interval '1 day',NULL)",
        expired_grant,
        revoked_grant,
        active_grant,
        seed.owner_user_id,
        expired_client,
        revoked_client,
        active_client,
        format!("expired-code-{}", Uuid::new_v4()),
        format!("revoked-code-{}", Uuid::new_v4()),
        format!("active-code-{}", Uuid::new_v4()),
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO mcp_oauth_tokens (token_hash,grant_id,kind,expires_at,consumed_at) \
         VALUES \
           ($1,$6,'access',now() - interval '1 day',NULL), \
           ($2,$6,'refresh',now() - interval '1 day',now() - interval '2 days'), \
           ($3,$7,'access',now() + interval '15 minutes',NULL), \
           ($4,$8,'access',now() - interval '1 minute',NULL), \
           ($5,$8,'refresh',now() + interval '1 day',now())",
        format!("expired-access-{}", Uuid::new_v4()),
        format!("expired-refresh-{}", Uuid::new_v4()),
        format!("revoked-access-{}", Uuid::new_v4()),
        format!("active-expired-access-{}", Uuid::new_v4()),
        format!("active-consumed-refresh-{}", Uuid::new_v4()),
        expired_grant,
        revoked_grant,
        active_grant,
    )
    .execute(&pool)
    .await
    .unwrap();

    let config = crate::config::CoreConfig::from_values(&HashMap::from([
        ("ENVIRONMENT".into(), "development".into()),
        ("MANAGED_ARTIFACT_STORE_PROVIDER".into(), "s3".into()),
        (
            "MANAGED_ARTIFACT_STORE_S3_BUCKET".into(),
            "athena-test".into(),
        ),
        (
            "ATHENA_CREDENTIAL_KEY".into(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".into(),
        ),
    ]))
    .unwrap();
    let app = crate::mcp::routes(
        crate::tool_application::execution::test_application(pool.clone(), 1).unwrap(),
        &config,
    );
    let (status, _) = request(
        &app,
        "POST",
        "/api/mcp/oauth/register",
        None,
        json!({
            "client_name":"Cleanup trigger",
            "redirect_uris":["http://127.0.0.1:8888/callback"],
            "token_endpoint_auth_method":"none"
        }),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    for grant_id in [expired_grant, revoked_grant] {
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT count(*) AS \"count!\" FROM mcp_oauth_grants WHERE id = $1",
                grant_id
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
    }
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT count(*) AS \"count!\" FROM mcp_oauth_tokens WHERE grant_id = $1",
            active_grant
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT count(*) AS \"count!\" FROM mcp_oauth_tokens \
             WHERE grant_id = $1 AND kind = 'refresh' AND consumed_at IS NOT NULL",
            active_grant
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    for client_id in [&expired_client, &revoked_client] {
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT count(*) AS \"count!\" FROM mcp_oauth_clients WHERE id = $1",
                client_id
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
    }
    pool.close().await;
}

#[tokio::test]
async fn lab_tools_share_browser_permissions_and_crud() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", seed.lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1,$2,$3,'admin')",
        Uuid::new_v4(),
        team_id,
        seed.owner_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let call = |user, input| {
        app.execute_external(
            user,
            "athena_lab".into(),
            input,
            tokio_util::sync::CancellationToken::new(),
        )
    };
    assert!(call(
        seed.peer_user_id,
        json!({"action":"create","team_id":team_id,"name":"Forbidden"})
    )
    .await
    .is_err());
    let created = call(seed.owner_user_id,json!({"action":"create","team_id":team_id,"name":"Shared lab CRUD","description":"Initial"})).await.unwrap();
    let lab_id = created["lab"]["id"].as_str().unwrap();
    assert!(created["lab"]["initial_session_id"].is_string());
    let updated = call(
        seed.owner_user_id,
        json!({"action":"update","lab_id":lab_id,"name":"Renamed lab","description":null}),
    )
    .await
    .unwrap();
    assert_eq!(updated["lab"]["name"], "Renamed lab");
    assert!(updated["lab"]["description"].is_null());
    assert!(call(
        seed.peer_user_id,
        json!({"action":"update","lab_id":lab_id,"name":"Forbidden"})
    )
    .await
    .is_err());
    assert!(call(
        seed.peer_user_id,
        json!({"action":"delete","lab_id":lab_id})
    )
    .await
    .is_err());
    let listed = call(
        seed.owner_user_id,
        json!({"action":"list","team_id":team_id}),
    )
    .await
    .unwrap();
    assert!(listed["labs"]
        .as_array()
        .unwrap()
        .iter()
        .any(|lab| lab["id"] == lab_id));
    assert_eq!(
        call(
            seed.owner_user_id,
            json!({"action":"delete","lab_id":lab_id})
        )
        .await
        .unwrap()["deleted"],
        true
    );
    assert!(
        call(seed.owner_user_id, json!({"action":"get","lab_id":lab_id}))
            .await
            .is_err()
    );
    pool.close().await;
}

#[tokio::test]
async fn external_mcp_lab_role_crud_enforces_rbac_subset_and_self_edit_guards() {
    use athena_core_control::{ApiCredentialKind, LabRole, LabRoleRef};
    use athena_core_control_service::store::rbac::authenticate_api_credential;

    let Some(pool) = connect().await else { return };
    let seed = seed_with_owner_role(&pool, LabRole::Admin).await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let call_human = |user_id: Uuid, input: Value| {
        app.execute_external(
            user_id,
            "athena_lab_role".into(),
            input,
            tokio_util::sync::CancellationToken::new(),
        )
    };

    // Non-admin peer (no ViewRoles/ManageRoles) cannot list or create lab roles.
    assert!(call_human(
        seed.peer_user_id,
        json!({"action": "list", "lab_id": seed.lab_id})
    )
    .await
    .is_err());
    assert!(call_human(
        seed.peer_user_id,
        json!({
            "action": "create",
            "lab_id": seed.lab_id,
            "name": "Peer Role",
            "actions": ["lab.runs.view"]
        })
    )
    .await
    .is_err());

    // Admin human creates a narrow Role Manager custom role (ManageRoles + ViewRuns).
    let narrow = call_human(
        seed.owner_user_id,
        json!({
            "action": "create",
            "lab_id": seed.lab_id,
            "name": "Narrow Role Manager",
            "description": "Can manage narrow run-viewer roles",
            "actions": ["lab.roles.manage", "lab.runs.view"]
        }),
    )
    .await
    .unwrap();
    let narrow_role_id: Uuid = narrow["role"]["id"].as_str().unwrap().parse().unwrap();
    assert!(narrow["role"]["mcp_tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool == "athena_lab_role"));

    let listed = call_human(
        seed.owner_user_id,
        json!({"action": "list", "lab_id": seed.lab_id}),
    )
    .await
    .unwrap();
    assert!(listed["custom_roles"]
        .as_array()
        .unwrap()
        .iter()
        .any(|role| role["id"] == narrow_role_id.to_string()));
    assert!(!listed["action_catalog"].as_array().unwrap().is_empty());

    let fetched = call_human(
        seed.owner_user_id,
        json!({"action": "get", "lab_id": seed.lab_id, "role_id": narrow_role_id}),
    )
    .await
    .unwrap();
    assert_eq!(fetched["role"]["name"], "Narrow Role Manager");

    let credential = async |name: &str, role| {
        let created = app
            .store
            .create_lab_credential(
                seed.lab_id,
                seed.owner_user_id,
                ApiCredentialKind::LabMcp,
                name,
                role,
                None,
            )
            .await
            .unwrap();
        let grant = authenticate_api_credential(&pool, &created.token)
            .await
            .unwrap()
            .unwrap();
        (
            grant.id,
            crate::tool_application::ExternalToolCaller::LabCredential(Box::new(grant)),
        )
    };
    let (_, editor_cred) = credential("Editor", LabRoleRef::built_in(LabRole::Editor)).await;
    assert!(app
        .execute_external(
            editor_cred,
            "athena_lab_role".into(),
            json!({"action": "list"}),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .is_err());

    let (narrow_id, narrow_cred) =
        credential("Role manager", LabRoleRef::custom(narrow_role_id)).await;

    // 1. Can create a subset role (lab_id auto-injected from LabCredential).
    let child = app
        .execute_external(
            narrow_cred.clone(),
            "athena_lab_role".into(),
            json!({
                "action": "create",
                "name": "Runs Only",
                "actions": ["lab.runs.view"]
            }),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    let child_role_id: Uuid = child["role"]["id"].as_str().unwrap().parse().unwrap();

    // 2. Cannot mint permissions outside its own effective action set.
    assert!(app
        .execute_external(
            narrow_cred.clone(),
            "athena_lab_role".into(),
            json!({
                "action": "create",
                "name": "Escalated Role",
                "actions": ["lab.credentials.manage"]
            }),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .is_err());
    assert!(app
        .execute_external(
            narrow_cred.clone(),
            "athena_lab_role".into(),
            json!({
                "action": "update",
                "role_id": child_role_id,
                "actions": ["lab.runs.view", "lab.credentials.manage"]
            }),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .is_err());

    // 3. Cannot modify or delete its own bound custom role.
    assert!(app
        .execute_external(
            narrow_cred.clone(),
            "athena_lab_role".into(),
            json!({
                "action": "update",
                "role_id": narrow_role_id,
                "name": "Renamed Self"
            }),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .is_err());
    assert!(app
        .execute_external(
            narrow_cred.clone(),
            "athena_lab_role".into(),
            json!({
                "action": "delete",
                "role_id": narrow_role_id
            }),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .is_err());

    // 4. Can update and delete the child role it created.
    let updated_child = app
        .execute_external(
            narrow_cred.clone(),
            "athena_lab_role".into(),
            json!({
                "action": "update",
                "role_id": child_role_id,
                "name": "Runs Only Renamed",
                "description": null
            }),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(updated_child["role"]["name"], "Runs Only Renamed");

    let deleted_child = app
        .execute_external(
            narrow_cred.clone(),
            "athena_lab_role".into(),
            json!({
                "action": "delete",
                "role_id": child_role_id
            }),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(deleted_child["deleted"], true);

    // The manager role is still assigned to a credential.
    let in_use = call_human(
        seed.owner_user_id,
        json!({"action": "delete", "lab_id": seed.lab_id, "role_id": narrow_role_id}),
    )
    .await
    .unwrap_err();
    assert_eq!(
        in_use.failure.kind,
        athena_core_control::FailureKind::Conflict
    );
    app.store
        .revoke_lab_credential(seed.lab_id, narrow_id, seed.owner_user_id)
        .await
        .unwrap();
    assert!(app
        .execute_external(
            narrow_cred,
            "athena_lab_role".into(),
            json!({"action":"create","name":"After revocation","actions":["lab.runs.view"]}),
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .is_err());
    pool.close().await;
}
