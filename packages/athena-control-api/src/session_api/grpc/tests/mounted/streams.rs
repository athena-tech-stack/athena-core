use super::*;

#[tokio::test]
async fn mounted_agent_watch_preserves_private_authority_and_web_resync() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let owner_token = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap()
        .0;
    let peer_token = issue_browser_session(&pool, &auth, seed.peer_user_id)
        .await
        .unwrap()
        .0;
    let runtime = RuntimePlaneState::default();
    let fanout = crate::session_fanout::SessionStreamFanout::new(pool.clone(), runtime.clone());
    let gateway = RuntimeWorkerGateway::with_options(crate::runtime::GatewayOptions {
        worker_token: None,
        heartbeat_timeout: Duration::from_secs(5),
        shutdown_grace: crate::runtime::DEFAULT_WORKER_DRAIN_GRACE,
        echo_selftest: false,
        session_fanout: Some(fanout),
    });
    let application = SessionApplication::new(
        PgCoreControlStore::new(pool),
        runtime,
        gateway,
        None,
        Default::default(),
        new_response_waiters(),
        auth.secret_key.clone(),
        4,
    );
    let router = grpc_services(application, auth, 60).into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let stop = shutdown.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
            .unwrap();
    });
    let endpoint = format!("http://{address}");
    let mut client = pb::agent_service_client::AgentServiceClient::connect(endpoint.clone())
        .await
        .unwrap();
    let private_agent = client
        .create_agent(human_request(
            pb::CreateAgentRequest {
                thinking: None,
                session_id: seed.session_id.to_string(),
                idempotency_key: Uuid::new_v4().to_string(),
                ..Default::default()
            },
            &owner_token,
        ))
        .await
        .unwrap()
        .into_inner();
    let watch = pb::WatchAgentRequest {
        agent_id: private_agent.id,
        resume_token: None,
    };
    assert_eq!(
        client
            .watch_agent(human_request(watch.clone(), &peer_token))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        client
            .watch_agent(action_request(watch.clone(), &seed.action))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let mut stream = client
        .watch_agent(human_request(watch.clone(), &owner_token))
        .await
        .unwrap()
        .into_inner();
    let connected = stream.message().await.unwrap().unwrap();
    assert!(matches!(
        connected.event.unwrap().payload,
        Some(pb::session_stream_payload::Payload::Connected(_))
    ));
    assert!(connected.resume_token.starts_with("ssc1."));
    drop(stream);

    // The same mounted service also speaks binary gRPC-Web. A bad cursor
    // delivers one domain resync message and successful trailers, then closes.
    let message = pb::WatchAgentRequest {
        resume_token: Some("invalid-cursor".into()),
        ..watch
    }
    .encode_to_vec();
    let mut body = vec![0];
    body.extend_from_slice(&(message.len() as u32).to_be_bytes());
    body.extend_from_slice(&message);
    let response = reqwest::Client::new()
        .post(format!(
            "{endpoint}/athena.session.v1.AgentService/WatchAgent"
        ))
        .bearer_auth(owner_token)
        .header("content-type", "application/grpc-web+proto")
        .body(body)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    assert_eq!(
        response.headers()["content-type"],
        "application/grpc-web+proto"
    );
    let bytes = tokio::time::timeout(Duration::from_secs(5), response.bytes())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes[0], 0);
    let size = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    let message = pb::WatchAgentResponse::decode(&bytes[5..5 + size]).unwrap();
    assert!(matches!(
        message.event.unwrap().payload,
        Some(pb::session_stream_payload::Payload::ResyncRequired(_))
    ));
    assert_eq!(bytes[5 + size], 0x80);
    let trailer_size = u32::from_be_bytes(bytes[6 + size..10 + size].try_into().unwrap()) as usize;
    assert_eq!(bytes.len(), 10 + size + trailer_size);
    let trailers = std::str::from_utf8(&bytes[10 + size..]).unwrap();
    assert!(
        trailers.lines().any(|line| line
            .split_once(':')
            .is_some_and(|(name, value)| name == "grpc-status" && value.trim() == "0")),
        "unexpected trailers: {trailers}"
    );
    drop(client);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}
