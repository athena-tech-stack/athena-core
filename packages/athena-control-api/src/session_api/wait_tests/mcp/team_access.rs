use super::*;
use athena_proto::session::v1 as pb;

fn human_request<T>(body: T, token: &str) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

#[tokio::test]
async fn suspended_team_is_read_only_over_mcp_and_grpc() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let team = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", seed.lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let store = PgCoreControlStore::new(pool.clone())
        .with_team_access(Arc::new(crate::team_access_tests::SuspendedTeam(team)));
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
    let tools =
        crate::tool_application::execution::test_application_with_store(store, 4, Arc::default())
            .unwrap();
    let grpc = crate::session_api::grpc_services(tools.sessions.clone(), config.auth.clone(), 60)
        .into_axum_router();
    let app = crate::mcp::routes(tools, &config);
    let (browser, _) =
        crate::auth_routes::issue_browser_session(&pool, &config.auth, seed.owner_user_id)
            .await
            .unwrap();
    let (status, client) = request(&app, "POST", "/api/mcp/oauth/register", None, json!({
        "client_name":"Suspension test", "redirect_uris":["http://127.0.0.1:7777/callback"], "token_endpoint_auth_method":"none"
    }), false).await;
    assert_eq!(status, StatusCode::CREATED, "{client}");
    let exchange = authorize(
        &app,
        &browser,
        client["client_id"].as_str().unwrap(),
        &"v".repeat(64),
    )
    .await;
    let (status, tokens) =
        request(&app, "POST", "/api/mcp/oauth/token", None, exchange, true).await;
    assert_eq!(status, StatusCode::OK, "{tokens}");
    let access = tokens["access_token"].as_str().unwrap();
    let (status, read) = rpc(
        &app,
        access,
        "tools/call",
        json!({"name":"athena_lab", "arguments":{"action":"get", "lab_id":seed.lab_id}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        read["result"]["structuredContent"]["lab"]["id"],
        seed.lab_id.to_string(),
        "{read}"
    );
    for (tool, arguments) in [
        (
            "athena_session",
            json!({"action":"rename", "session_id":seed.session_id, "title":"Forbidden"}),
        ),
        (
            "athena_agent_control",
            json!({"action":"send", "agent_id":seed.agent_id, "text":"Start work", "idempotency_key":"suspended-send"}),
        ),
    ] {
        let (status, denied) = rpc(
            &app,
            access,
            "tools/call",
            json!({"name":tool, "arguments":arguments}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{denied}");
        assert_eq!(denied["result"]["isError"], true, "{denied}");
        assert!(denied.to_string().contains("permission_denied"), "{denied}");
    }
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT title FROM athena_sessions WHERE id = $1",
            seed.session_id
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        "Wait for turn"
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, grpc).await.unwrap();
    });
    let mut client = pb::session_service_client::SessionServiceClient::connect(endpoint)
        .await
        .unwrap();
    client
        .get_session(human_request(
            pb::GetSessionRequest {
                session_id: seed.session_id.to_string(),
            },
            &browser,
        ))
        .await
        .unwrap();
    let denied = client
        .create_session(human_request(
            pb::CreateSessionRequest {
                lab_id: Some(seed.lab_id.to_string()),
                title: Some("Forbidden".into()),
                repos: vec![],
                idempotency_key: Uuid::new_v4().to_string(),
                authoring_pool: None,
            },
            &browser,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    server.abort();
}
