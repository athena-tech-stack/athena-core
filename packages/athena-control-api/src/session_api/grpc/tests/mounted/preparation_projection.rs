use super::*;
use crate::{run_api::RunCaller, tool_application::execution::test_application};
use athena_core_control_service::store::{
    session_api_authority::SessionApiPrincipal,
    session_attachment_mutations::claim_public_attachment_selection_mutation,
    session_attachments::fail_attachment_preparation_claim,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn preparation_failure_reads_are_per_attachment_private_and_selection_fenced() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = test_application(pool.clone(), 4).unwrap();
    let failure = athena_core_control::Failure::known(
        athena_core_control::FailureKind::FailedPrecondition,
        "git_failed",
        "error: unknown switch 'z'\nusage: git worktree list",
    );
    let owner = RunCaller::Human {
        user_id: seed.owner_user_id,
    };
    let before = app
        .sessions
        .get_session(&owner, seed.session_id)
        .await
        .unwrap();
    assert_eq!(before.repos.len(), 2);
    let failed_repo = &before.repos[1];
    let claim = claim_public_attachment_selection_mutation(
        &pool,
        app.store.authorization(),
        &SessionApiPrincipal::Human {
            user_id: seed.owner_user_id,
        },
        seed.session_id,
        failed_repo.id,
        failed_repo.selection_version as i32,
        "attachment_initialization",
        chrono::Duration::minutes(2),
    )
    .await
    .unwrap();
    fail_attachment_preparation_claim(&pool, claim, &failure)
        .await
        .unwrap();

    let mut shared_repos = None;
    for (tool, action) in [("athena_session", "get"), ("athena_session_repo", "list")] {
        // Exercise MCP admission and its closed output contract as well as the
        // shared resource projection. Reading must not retry failed preparation.
        let output = app
            .execute_external(
                seed.owner_user_id,
                tool.into(),
                json!({"action": action, "session_id": seed.session_id}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let repos = &output["repos"];
        assert_eq!(repos.as_array().unwrap().len(), 2);
        assert_eq!(repos[0]["id"], seed.owner_attachment_ids[0].to_string());
        assert_eq!(repos[0]["authoring"]["state"], "unknown");
        assert!(repos[0]["authoring"]["preparation_failure"].is_null());
        assert_eq!(repos[1]["id"], failed_repo.id.to_string());
        assert_eq!(repos[1]["selection_version"], failed_repo.selection_version);
        assert_eq!(repos[1]["authoring"]["state"], "unavailable");
        assert_eq!(repos[1]["authoring"]["preparation_failure"], json!(failure));
        if let Some(previous) = shared_repos.replace(repos.clone()) {
            assert_eq!(*repos, previous);
        }
        // The peer selects the same context through its own attachment. The
        // owner's diagnostic must not leak through that shared branch identity.
        let peer = app
            .execute_external(
                seed.peer_user_id,
                tool.into(),
                json!({"action": action, "session_id": seed.session_id}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(peer["repos"].as_array().unwrap().len(), 1);
        assert_eq!(peer["repos"][0]["id"], seed.peer_attachment_id.to_string());
        assert!(peer["repos"][0]["authoring"]["preparation_failure"].is_null());
    }

    // SDK and browser gRPC use the same existing Failure message.
    let auth = AuthConfig::default();
    let token = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap()
        .0;
    let router = grpc_services(app.sessions.clone(), auth, 60).into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut client = pb::session_service_client::SessionServiceClient::connect(endpoint)
        .await
        .unwrap();
    let wire = client
        .get_session(human_request(
            pb::GetSessionRequest {
                session_id: seed.session_id.to_string(),
            },
            &token,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(wire.repos[0]
        .authoring
        .as_ref()
        .unwrap()
        .preparation_failure
        .is_none());
    assert_eq!(
        wire.repos[1]
            .authoring
            .as_ref()
            .unwrap()
            .preparation_failure,
        Some(crate::application_error::encode_protocol_failure(failure))
    );
    server.abort();

    // A later selection version must not inherit the previous failure, even
    // while the same stored outcome is retained for its original version.
    sqlx::query!(
        "UPDATE session_attachments SET version = version + 1 WHERE id = $1",
        failed_repo.id
    )
    .execute(&pool)
    .await
    .unwrap();
    let current = app
        .sessions
        .get_session(&owner, seed.session_id)
        .await
        .unwrap();
    assert_eq!(
        current.repos[1].selection_version,
        failed_repo.selection_version + 1
    );
    assert_eq!(
        current.repos[1].authoring.state,
        crate::session_api::SessionRepoAuthoringState::Unknown
    );
    assert!(current.repos[1].authoring.preparation_failure.is_none());
}
