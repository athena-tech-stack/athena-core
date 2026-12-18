use super::*;
use athena_core_control_service::crypto::CredentialCipher;
use common_pb::{thinking_choice::Control, ThinkingChoice};

#[tokio::test]
async fn lab_inference_registration_and_agent_selection_through_authenticated_rpc() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let second = seed_other_session(&pool, &seed).await;
    let auth = AuthConfig::default();
    let (owner, _) = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap();
    let (peer, _) = issue_browser_session(&pool, &auth, seed.peer_user_id)
        .await
        .unwrap();
    let cipher = Arc::new(
        CredentialCipher::from_keys("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", None).unwrap(),
    );
    let store = PgCoreControlStore::new(pool.clone());
    let app = SessionApplication::new(
        store.clone(),
        RuntimePlaneState::default(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        Some(cipher.clone()),
        Default::default(),
        new_response_waiters(),
        auth.secret_key.clone(),
        4,
    );
    let router = grpc_services(app, auth, 60).into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut inference =
        pb::inference_service_client::InferenceServiceClient::connect(endpoint.clone())
            .await
            .unwrap();
    let mut agents = pb::agent_service_client::AgentServiceClient::connect(endpoint)
        .await
        .unwrap();
    let choice = |value: &str| ThinkingChoice {
        control: Some(Control::Effort(value.into())),
    };
    let register = pb::RegisterConnectionRequest {
        lab_id: Some(seed.lab_id.to_string()),
        idempotency_key: "trajectory-a".into(),
        name: "Trajectory A".into(),
        endpoint_url: "https://capture.example.test/trajectories/a/v1/chat/completions".into(),
        model_key: "qwen-experiment".into(),
        adapter: "openai_chat_completions".into(),
        auth_mode: "bearer".into(),
        credential: Some("test-trajectory-only".into()),
        auth_header_name: None,
        context_window_tokens: Some(65536),
        auto_compact_input_tokens: Some(49152),
        thinking_options: vec![choice("low"), choice("high")],
    };
    assert_eq!(
        inference
            .register_connection(human_request(register.clone(), &peer))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let receipt = inference
        .register_connection(action_request(register.clone(), &seed.action))
        .await
        .unwrap()
        .into_inner();
    let replay = inference
        .register_connection(action_request(register.clone(), &seed.action))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, receipt);
    let route_id = Uuid::parse_str(&receipt.model_route_id).unwrap();
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", seed.lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let routes = crate::models_catalog::list_session_model_routes_for_user(
        &store,
        Some(&cipher),
        &Default::default(),
        seed.lab_id,
        seed.owner_user_id,
    )
    .await
    .unwrap();
    assert!(!routes.to_string().contains(&receipt.model_route_id));
    let catalog = crate::models_catalog::ModelCatalogApplication::new(
        store.clone(),
        Default::default(),
        Some(cipher.clone()),
    );
    let picker = crate::models_catalog::list_lab_routes_for_user(
        &catalog,
        seed.owner_user_id,
        seed.lab_id,
        serde_json::from_value(serde_json::json!({"include_unavailable": true})).unwrap(),
    )
    .await
    .unwrap();
    assert!(picker["routes"]
        .as_array()
        .unwrap()
        .iter()
        .all(|route| route["id"] != receipt.model_route_id
            && route["model"]["model_key"] != register.model_key));
    assert!(picker["unrouted_models"]
        .as_array()
        .unwrap()
        .iter()
        .all(|model| model["model_key"] != register.model_key));
    let resolution = crate::turn_driver::model_access::resolve_model_access(
        &pool,
        Some(&cipher),
        &Default::default(),
        &crate::edition::core_edition(),
        team_id,
        seed.lab_id,
        route_id,
    )
    .await
    .unwrap();
    let crate::turn_driver::model_access::ModelAccessResolution::Ready(target) = resolution else {
        panic!("registered route was unavailable")
    };
    assert_eq!(target.endpoint_url, register.endpoint_url);
    assert_eq!(target.credential, register.credential);
    let create = pb::CreateAgentRequest {
        session_id: seed.session_id.to_string(),
        idempotency_key: "agent-a".into(),
        model_route_id: Some(receipt.model_route_id.clone()),
        thinking: Some(choice("high")),
        approval_mode: Some(common_pb::AgentApprovalMode::Ask as i32),
        ..Default::default()
    };
    let mut other = create.clone();
    other.session_id = second.to_string();
    assert_eq!(
        agents
            .create_agent(human_request(other, &owner))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let viewer_agent = agents
        .create_agent(human_request(create.clone(), &peer))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(viewer_agent.model_route_id, receipt.model_route_id);
    let agent = agents
        .create_agent(human_request(create.clone(), &owner))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(agent.thinking, Some(choice("high")));
    let mut change = pb::SetAgentModelRequest {
        agent_id: agent.id,
        model_route_id: String::new(),
        thinking: None,
        idempotency_key: "think".into(),
        model_selector: None,
    };
    assert_eq!(
        agents
            .set_agent_model(human_request(change.clone(), &owner))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    change.thinking = Some(choice("unsupported"));
    assert_eq!(
        agents
            .set_agent_model(human_request(change.clone(), &owner))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    change.thinking = Some(choice("low"));
    let updated = agents
        .set_agent_model(human_request(change.clone(), &owner))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(updated.model_route_id, receipt.model_route_id);
    assert_eq!(updated.thinking, Some(choice("low")));
    assert_eq!(
        updated.approval_mode,
        common_pb::AgentApprovalMode::Ask as i32
    );
    let disable = pb::DisableConnectionRequest {
        lab_id: register.lab_id,
        connection_id: receipt.connection_id,
    };
    assert_eq!(
        inference
            .disable_connection(human_request(disable.clone(), &peer))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    inference
        .disable_connection(action_request(disable, &seed.action))
        .await
        .unwrap();
    let mut after = create;
    after.idempotency_key = "after-disable".into();
    assert!(agents
        .create_agent(human_request(after, &owner))
        .await
        .is_err());
    assert_eq!(
        agents
            .get_agent(human_request(
                pb::GetAgentRequest {
                    agent_id: updated.id
                },
                &owner
            ))
            .await
            .unwrap()
            .into_inner()
            .model_route_id,
        receipt.model_route_id
    );
    // A retry after a route switch must never reapply the old thinking choice.
    agents
        .set_agent_model(human_request(
            pb::SetAgentModelRequest {
                agent_id: change.agent_id.clone(),
                idempotency_key: "switch-route".into(),
                model_route_id: seed.platform_route_id.to_string(),
                ..Default::default()
            },
            &owner,
        ))
        .await
        .unwrap();
    let replayed = agents
        .set_agent_model(human_request(change, &owner))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replayed.model_route_id, seed.platform_route_id.to_string());
    assert_eq!(replayed.thinking, None);
    server.abort();
}

async fn seed_other_session(pool: &PgPool, seed: &Seed) -> Uuid {
    let lab = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id,creator_id,team_id,name,slug,default_branch)
        SELECT $1,creator_id,team_id,'Sibling lab',$2,'main' FROM labs WHERE id=$3",
        lab,
        lab.to_string(),
        seed.lab_id
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id,lab_id,user_id,role) VALUES ($1,$2,$3,'editor')",
        Uuid::new_v4(),
        lab,
        seed.owner_user_id
    )
    .execute(pool)
    .await
    .unwrap();
    let session = Uuid::new_v4();
    sqlx::query!("INSERT INTO athena_sessions (id,lab_id,created_by_user_id,title,input_tokens,output_tokens,total_turns,total_cost_microusd)
        VALUES ($1,$2,$3,'Sibling',0,0,0,0)",session,lab,seed.owner_user_id).execute(pool).await.unwrap();
    session
}
