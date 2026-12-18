use super::*;

#[tokio::test]
async fn action_cleanup_uses_existing_lifecycle_and_replays_after_archive() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd)
         VALUES ($1, $2, $3, 'Finished candidate from another controller', 0, 0, 0, 0)",
        session_id, seed.lab_id, seed.peer_user_id,
    ).execute(&pool).await.unwrap();
    let retained = Uuid::new_v4();
    let removed = Uuid::new_v4();
    for (id, source) in [
        (retained, seed.owner_attachment_ids[0]),
        (removed, seed.owner_attachment_ids[1]),
    ] {
        sqlx::query!(
            "INSERT INTO session_attachments (id, session_id, user_id, workspace_id, position, selected_authoring_context_id)
             SELECT $1, $2, user_id, workspace_id, position, selected_authoring_context_id
             FROM session_attachments WHERE id = $3", id, session_id, source,
        ).execute(&pool).await.unwrap();
    }
    let auth = AuthConfig::default();
    let application = SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        auth.secret_key.clone(),
        4,
    );
    let router = grpc_services(application, auth, 60).into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let mut client =
        pb::session_service_client::SessionServiceClient::connect(format!("http://{address}"))
            .await
            .unwrap();

    // Configuration must project the target Agent, not assume its owner is
    // the controller's launch principal.
    sqlx::query!(
        "UPDATE session_transcripts SET user_id = $2 WHERE id = $1",
        seed.agent_id,
        seed.peer_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut agents =
        pb::agent_service_client::AgentServiceClient::connect(format!("http://{address}"))
            .await
            .unwrap();
    let mode_request = pb::SetAgentApprovalModeRequest {
        agent_id: seed.agent_id.to_string(),
        approval_mode: athena_proto::common::v1::AgentApprovalMode::Edits as i32,
        idempotency_key: "peer-controller-mode".into(),
    };
    for _ in 0..2 {
        let agent = agents
            .set_agent_approval_mode(action_request(mode_request.clone(), &seed.action))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(agent.id, seed.agent_id.to_string());
        assert_eq!(
            agent.approval_mode,
            athena_proto::common::v1::AgentApprovalMode::Edits as i32
        );
    }
    let model_request = pb::SetAgentModelRequest {
        thinking: None,
        agent_id: seed.agent_id.to_string(),
        model_route_id: seed.team_route_id.to_string(),
        model_selector: None,
        idempotency_key: "peer-controller-model".into(),
    };
    for _ in 0..2 {
        let agent = agents
            .set_agent_model(action_request(model_request.clone(), &seed.action))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(agent.model_route_id, seed.team_route_id.to_string());
    }

    let denied = client
        .remove_session_repo(action_request(
            pb::RemoveSessionRepoRequest {
                session_id: seed.session_id.to_string(),
                attachment_id: seed.peer_attachment_id.to_string(),
                operation_id: Uuid::new_v4().to_string(),
            },
            &seed.action,
        ))
        .await;
    assert!(
        denied.is_err(),
        "other users' attachment selections remain private"
    );
    let remove = pb::RemoveSessionRepoRequest {
        session_id: session_id.to_string(),
        attachment_id: removed.to_string(),
        operation_id: Uuid::new_v4().to_string(),
    };
    let receipt = client
        .remove_session_repo(action_request(remove.clone(), &seed.action))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipt.attachment_id, removed.to_string());
    assert_eq!(
        client
            .remove_session_repo(action_request(remove.clone(), &seed.action))
            .await
            .unwrap()
            .into_inner(),
        receipt
    );

    let archive = pb::ArchiveSessionRequest {
        session_id: session_id.to_string(),
        operation_id: Uuid::new_v4().to_string(),
        lab_id: None,
    };
    let archived = client
        .archive_session(action_request(archive.clone(), &seed.action))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(archived.session_id, session_id.to_string());
    assert_eq!(
        client
            .archive_session(action_request(archive, &seed.action))
            .await
            .unwrap()
            .into_inner(),
        archived
    );
    assert_eq!(
        client
            .remove_session_repo(action_request(remove, &seed.action))
            .await
            .unwrap()
            .into_inner(),
        receipt,
        "completed deletion replays after the session is archived"
    );
    let state = sqlx::query!(
        "SELECT archived_at FROM athena_sessions WHERE id = $1",
        session_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(state.archived_at.is_some());
    let remaining = sqlx::query_scalar!(
        "SELECT id FROM session_attachments WHERE session_id = $1",
        session_id
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        remaining,
        vec![retained],
        "archival retains historical selections"
    );
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'failed', completed_at = now() WHERE id = $1",
        seed.action.execution_attempt_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        client
            .archive_session(action_request(
                pb::ArchiveSessionRequest {
                    session_id: session_id.to_string(),
                    operation_id: Uuid::new_v4().to_string(),
                    lab_id: None,
                },
                &seed.action
            ))
            .await
            .is_err(),
        "stale attempts cannot issue new lifecycle commands"
    );
    server.abort();
}
