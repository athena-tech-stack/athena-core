use super::*;

fn configured_route() -> RouteRow {
    RouteRow {
        thinking_options: sqlx::types::Json(vec![]),
        route_id: Uuid::new_v4(),
        model_id: Uuid::new_v4(),
        model_key: "gemini-flash".to_string(),
        model_name: "gemini-flash".to_string(),
        model_label: "Gemini Flash".to_string(),
        model_description: None,
        connection_id: Uuid::new_v4(),
        connection_name: "Vertex".to_string(),
        connection_scope: "installation".to_string(),
        adapter: "openai_chat_completions".to_string(),
        endpoint_url: "https://inference.example.test/v1".to_string(),
        auth_mode: "none".to_string(),
        auth_header_name: None,
        secret_source: "none".to_string(),
        secret_env_var: None,
        encrypted_credential: None,
        context_window_tokens: 100_000,
        auto_compact_input_tokens: 90_000,
        route_sort_order: 0,
        model_sort_order: 0,
    }
}

fn valid_connection() -> CreateConnectionBody {
    CreateConnectionBody {
        name: "Acme endpoint".to_string(),
        endpoint_url: "https://inference.example.test/v1".to_string(),
        auth_mode: InferenceConnectionAuthMode::Bearer,
        auth_header_name: None,
        credential: Some("secret".to_string()),
        routes: vec![ConnectionRouteInput {
            thinking_options: vec![],
            model_id: Uuid::new_v4(),
            adapter: "openai_chat_completions".to_string(),
        }],
    }
}

#[test]
fn model_tool_commands_decode_through_the_browser_command_types() {
    let input = serde_json::json!({
        "action": "create",
        "team_id": Uuid::new_v4(),
        "connection": {
            "name": "Research endpoint", "endpoint_url": "https://inference.example.test/v1",
            "auth_mode": "api_key_header", "auth_header_name": "x-api-key",
            "credential": "provided-at-creation",
            "routes": [{"model_id": Uuid::new_v4(), "adapter": "anthropic_messages"}]
        }
    });
    athena_core_control::validate_and_classify_tool(
        athena_core_control::ToolSurface::Mcp,
        "athena_model_connection",
        &input,
    )
    .unwrap();
    let command: CreateConnectionBody =
        serde_json::from_value(input["connection"].clone()).unwrap();
    validate_connection(&crate::config::InferenceConfig::default(), &command).unwrap();
    assert_eq!(command.auth_mode, InferenceConnectionAuthMode::ApiKeyHeader);
    assert!(athena_core_control::validate_and_classify_session_tool(
        "athena_model_connection",
        &input
    )
    .is_err());
}

#[test]
fn connection_tool_output_accepts_public_projection_and_rejects_credentials() {
    let connection = ConnectionProjection {
        id: Uuid::new_v4(),
        name: "Research endpoint".into(),
        scope: "team".into(),
        endpoint_url: Some("https://inference.example.test/v1".into()),
        auth_mode: "bearer".into(),
        auth_header_name: None,
        credential_configured: true,
        is_active: true,
        last_used_at: None,
        read_only: false,
        routes: Vec::new(),
    };
    let mut output = serde_json::to_value(connection).unwrap();
    athena_core_control::validate_session_tool_output("athena_model_connection", &output).unwrap();
    output["credential"] = serde_json::json!("must-not-be-returned");
    assert!(
        athena_core_control::validate_session_tool_output("athena_model_connection", &output)
            .is_err()
    );
}

#[test]
fn connection_validation_accepts_one_complete_team_route() {
    validate_connection(
        &crate::config::InferenceConfig::default(),
        &valid_connection(),
    )
    .expect("valid model endpoint");
}

#[test]
fn team_connection_safety_ceiling_is_code_owned() {
    assert!(!team_connection_safety_limit_reached(
        TEAM_CONNECTION_SAFETY_LIMIT - 1
    ));
    assert!(team_connection_safety_limit_reached(
        TEAM_CONNECTION_SAFETY_LIMIT
    ));
}

#[test]
fn transaction_authorization_maps_denials_and_faults_distinctly() {
    let denied = authorization_store_error(StoreError::Forbidden("revoked".to_string()));
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    let fault = authorization_store_error(StoreError::Internal("evaluator failed".to_string()));
    assert_eq!(fault.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
fn connection_validation_requires_routes() {
    let mut request = valid_connection();
    request.routes.clear();
    assert!(validate_connection(&crate::config::InferenceConfig::default(), &request).is_err());
}

#[test]
fn connection_validation_rejects_duplicate_route_mappings() {
    let mut request = valid_connection();
    request.routes.push(request.routes[0].clone());
    assert!(validate_connection(&crate::config::InferenceConfig::default(), &request).is_err());
}

#[test]
fn connection_validation_rejects_invalid_header_names() {
    let mut request = valid_connection();
    request.auth_mode = InferenceConnectionAuthMode::ApiKeyHeader;
    request.auth_header_name = Some("not a header".to_string());
    assert!(validate_connection(&crate::config::InferenceConfig::default(), &request).is_err());
}

#[test]
fn connection_validation_rejects_invalid_credential_header_values() {
    let mut request = valid_connection();
    request.credential = Some("secret\r\nx-injected: true".to_string());
    assert!(validate_connection(&crate::config::InferenceConfig::default(), &request).is_err());
}

#[test]
fn configured_route_is_selectable_without_runtime_health_in_catalog() {
    let projection = project_route(&configured_route(), ModelRouteAvailability::Available);

    assert!(projection.selectable);
    assert!(projection.unavailable_reason.is_none());
}

#[test]
fn session_model_routes_match_the_public_agent_selector() {
    let platform_row = configured_route();
    let platform_route_id = platform_row.route_id;
    let platform_projection = project_route(&platform_row, ModelRouteAvailability::Available);
    let mut team_row = configured_route();
    team_row.route_id = Uuid::new_v4();
    team_row.connection_id = Uuid::new_v4();
    team_row.connection_name = "Team endpoint".to_string();
    team_row.connection_scope = "team".to_string();
    let team_route_id = team_row.route_id;
    team_row.thinking_options = sqlx::types::Json(vec![
        athena_core_control::inference::ThinkingChoice::Effort("high".into()),
    ]);
    let team_projection = project_route(&team_row, ModelRouteAvailability::Available);

    let routes = session_model_routes(vec![
        (platform_row, platform_projection),
        (team_row, team_projection),
    ]);

    assert_eq!(
        json!(routes),
        json!([
            {
                "model_key": "gemini-flash",
                "connection": null,
                "label": "Gemini Flash · Vertex",
                "model_route_id": platform_route_id,
                "thinking_options": [],
            },
            {
                "model_key": "gemini-flash",
                "connection": "Team endpoint",
                "label": "Gemini Flash · Team endpoint",
                "model_route_id": team_route_id,
                "thinking_options": [{"effort": "high"}],
            },
        ])
    );
}

#[test]
fn installation_configuration_failures_name_only_the_connection_and_owner_action() {
    let projection = project_route(
        &configured_route(),
        ModelRouteAvailability::Unavailable(ModelRouteUnavailable::CredentialMissing),
    );
    let reason = projection.unavailable_reason.expect("unavailable reason");

    assert_eq!(reason.code, "credential_missing");
    assert_eq!(
        reason.required_action.as_deref(),
        Some("contact_installation_admin")
    );
    assert!(reason.detail.contains("Vertex"));
    assert!(!reason.detail.contains("ATHENA_INFERENCE_SECRET"));

    let mut team_route = configured_route();
    team_route.connection_scope = "team".to_string();
    let team_projection = project_route(
        &team_route,
        ModelRouteAvailability::Unavailable(ModelRouteUnavailable::CredentialMissing),
    );
    assert_eq!(
        team_projection
            .unavailable_reason
            .expect("team unavailable reason")
            .required_action
            .as_deref(),
        Some("configure_connection")
    );
}

#[test]
fn catalog_model_context_policy_uses_domain_invariants() {
    for (window, compact) in [(0, 1), (1, 0), (10, 10), (10, 11)] {
        assert!(validate_model_fields(Some("model"), "Model", window, compact).is_err());
    }
    validate_model_fields(Some("model"), "Model", 10, 9).unwrap();
}
