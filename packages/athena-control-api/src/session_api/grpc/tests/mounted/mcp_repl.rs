use super::*;
use crate::session_api::test_support::mcp_grant as grant;

async fn new_session(pool: &PgPool, user_id: Uuid, lab_id: Uuid) -> Uuid {
    let other = Uuid::new_v4();
    sqlx::query!("INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, visible, input_tokens, output_tokens, total_turns, total_cost_microusd)
        VALUES ($1, $2, $3, 'Other Session', true, 0, 0, 0, 0)", other, lab_id, user_id).execute(pool).await.unwrap();
    other
}

async fn new_member_lab(pool: &PgPool, user_id: Uuid) -> Uuid {
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let slug = format!("mcp-second-{}", Uuid::new_v4().simple());
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, 'Second Lab Team', $2)",
        team_id,
        slug
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Second Member Lab', $4, 'main')",
        lab_id,
        user_id,
        team_id,
        slug
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .unwrap();
    lab_id
}

#[tokio::test]
async fn delegated_human_is_bound_to_grant_lab_and_session() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let (_, endpoint, server) = mount_services(&pool, &auth).await;
    let mut sessions = pb::session_service_client::SessionServiceClient::connect(endpoint.clone())
        .await
        .unwrap();
    let mut inference = pb::inference_service_client::InferenceServiceClient::connect(endpoint)
        .await
        .unwrap();
    let other = new_session(&pool, seed.owner_user_id, seed.lab_id).await;
    let second_lab = new_member_lab(&pool, seed.owner_user_id).await;
    let scope = grant(&pool, seed.owner_user_id, seed.lab_id, seed.session_id).await;
    let grant_id = scope.grant_id;
    let token = crate::auth::mcp_repl::issue(&auth, scope, 300).unwrap();
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
    assert!(crate::auth::authenticate_api_caller(&pool, &auth, &headers)
        .await
        .is_err());
    let list = || {
        human_request(
            pb::ListSessionsRequest {
                include_archived: true,
                include_unlisted: true,
                ..Default::default()
            },
            &token,
        )
    };
    let rows = sessions
        .list_sessions(list())
        .await
        .unwrap()
        .into_inner()
        .sessions;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].session_id, seed.session_id.to_string());
    // Must reject a second real lab where the same user IS an admin.
    let err = sessions
        .list_sessions(human_request(
            pb::ListSessionsRequest {
                lab_id: Some(second_lab.to_string()),
                ..Default::default()
            },
            &token,
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert!(sessions
        .get_session(human_request(
            pb::GetSessionRequest {
                session_id: other.to_string()
            },
            &token
        ))
        .await
        .is_err());
    let create = pb::CreateSessionRequest {
        lab_id: Some(seed.lab_id.to_string()),
        idempotency_key: Uuid::new_v4().to_string(),
        ..Default::default()
    };
    for _ in 0..2 {
        let err = sessions
            .create_session(human_request(create.clone(), &token))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }
    // MCP Python kernels cannot archive Sessions or manage lab inference connections.
    let err = sessions
        .archive_session(human_request(
            pb::ArchiveSessionRequest {
                session_id: seed.session_id.to_string(),
                operation_id: Uuid::new_v4().to_string(),
                lab_id: Some(seed.lab_id.to_string()),
            },
            &token,
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    let err = inference
        .disable_connection(human_request(
            pb::DisableConnectionRequest {
                lab_id: Some(seed.lab_id.to_string()),
                connection_id: Uuid::new_v4().to_string(),
            },
            &token,
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    sqlx::query!(
        "UPDATE mcp_oauth_grants SET revoked_at = now() WHERE id = $1",
        grant_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(sessions.list_sessions(list()).await.is_err());
    server.abort();
}

#[tokio::test]
async fn run_profile_mutations_enforce_api_credential_and_mcp_repl_scope() {
    use athena_core_control_service::store::run_profiles::{
        create_run_profile, delete_run_profile_by_id, CreateRunProfile,
    };
    use athena_core_control_service::store::session_api_authority::SessionApiPrincipal;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let second_lab = new_member_lab(&pool, seed.owner_user_id).await;
    let scope = grant(&pool, seed.owner_user_id, seed.lab_id, seed.session_id).await;
    let grant_id = scope.grant_id;
    let mcp = SessionApiPrincipal::McpRepl(scope);

    // Seed one profile in the second real member lab as the owner.
    let foreign_profile = create_run_profile(
        &pool,
        store.authorization(),
        &SessionApiPrincipal::Human {
            user_id: seed.owner_user_id,
        },
        CreateRunProfile {
            lab_id: second_lab,
            name: "foreign-profile".into(),
            document: serde_json::json!({"version": 1}),
        },
    )
    .await
    .unwrap();

    // McpRepl can create in its pinned lab, cannot create in second_lab, and
    // gets NotFound (no existence oracle) trying to delete foreign_profile.
    let pinned_profile = create_run_profile(
        &pool,
        store.authorization(),
        &mcp,
        CreateRunProfile {
            lab_id: seed.lab_id,
            name: "pinned-profile".into(),
            document: serde_json::json!({"version": 1}),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        create_run_profile(
            &pool,
            store.authorization(),
            &mcp,
            CreateRunProfile {
                lab_id: second_lab,
                name: "cross-lab-profile".into(),
                document: serde_json::json!({"version": 1}),
            },
        )
        .await,
        Err(athena_core_control_service::store::StoreError::Forbidden(_))
    ));
    assert!(matches!(
        delete_run_profile_by_id(&pool, store.authorization(), &mcp, foreign_profile.id).await,
        Err(athena_core_control_service::store::StoreError::NotFound { .. })
    ));

    // A Viewer-role Lab API key created by the Admin owner must be rejected on
    // both create and delete (never flattened to the owner's bare user_id).
    let viewer_cred_id = Uuid::new_v4();
    let lab_team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", seed.lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let token_hash = format!("{:064x}", viewer_cred_id.as_u128());
    sqlx::query!(
        "INSERT INTO api_credentials \
         (id, kind, team_id, lab_id, name, token_prefix, token_hash, lab_role, created_by_user_id) \
         VALUES ($1, 'lab_api_key', $2, $3, 'viewer-key', 'ath_lab_test', $4, 'viewer', $5)",
        viewer_cred_id,
        lab_team_id,
        seed.lab_id,
        token_hash,
        seed.outsider_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let viewer_cred = athena_core_control_service::store::rbac::AuthenticatedApiCredential {
        id: viewer_cred_id,
        kind: athena_core_control::ApiCredentialKind::LabApiKey,
        team_id: lab_team_id,
        lab_id: Some(seed.lab_id),
        name: "viewer-key".into(),
        effective_team_role: None,
        effective_lab_role: Some(athena_core_control::EffectiveLabRole::BuiltIn(
            athena_core_control::LabRole::Viewer,
        )),
        created_by_user_id: seed.outsider_user_id,
    };
    let viewer_principal = SessionApiPrincipal::ApiCredential(Box::new(viewer_cred));
    assert!(store
        .list_note_namespaces(seed.lab_id, seed.outsider_user_id)
        .await
        .is_err());
    store
        .note_reader(
            pool.begin().await.unwrap(),
            seed.lab_id,
            &viewer_principal,
            None,
        )
        .await
        .unwrap()
        .list_note_namespaces()
        .await
        .unwrap();
    assert!(matches!(
        create_run_profile(
            &pool,
            store.authorization(),
            &viewer_principal,
            CreateRunProfile {
                lab_id: seed.lab_id,
                name: "viewer-blocked".into(),
                document: serde_json::json!({"version": 1}),
            },
        )
        .await,
        Err(athena_core_control_service::store::StoreError::Forbidden(_))
    ));
    assert!(matches!(
        delete_run_profile_by_id(
            &pool,
            store.authorization(),
            &viewer_principal,
            pinned_profile.id,
        )
        .await,
        Err(athena_core_control_service::store::StoreError::Forbidden(_))
    ));

    // Revoking the MCP OAuth grant immediately blocks subsequent RunProfile mutations.
    sqlx::query!(
        "UPDATE mcp_oauth_grants SET revoked_at = now() WHERE id = $1",
        grant_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        delete_run_profile_by_id(&pool, store.authorization(), &mcp, pinned_profile.id).await,
        Err(athena_core_control_service::store::StoreError::Forbidden(_))
    ));
}

#[tokio::test]
async fn delegated_human_can_fail_and_delete_a_run_in_the_pinned_lab() {
    use athena_proto::run::v1 as run;
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    let pool = fixture.store.pool();
    let user = fixture.user_id;
    let lab = fixture.lab_id;
    let session = new_session(pool, user, lab).await;
    let auth = AuthConfig::default();
    let token =
        crate::auth::mcp_repl::issue(&auth, grant(pool, user, lab, session).await, 300).unwrap();
    let router = crate::run_api::run_api_services_from_parts(
        athena_core_control::references::ReferenceUrls::new("https://test.example").unwrap(),
        fixture.store.clone(),
        RuntimePlaneState::default(),
        crate::edition::core_edition(),
        None,
        Arc::default(),
        new_response_waiters(),
        Default::default(),
        60,
        crate::data_plane::DataPlaneState::default(),
        auth,
        60,
    )
    .into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let mut runs = run::run_service_client::RunServiceClient::connect(format!("http://{address}"))
        .await
        .unwrap();
    let run_id = fixture.run_id.to_string();
    let fail = || {
        human_request(
            run::FailRunRequest {
                run_id: run_id.clone(),
                idempotency_key: "fail".into(),
                error_message: None,
            },
            &token,
        )
    };
    let snapshot = runs.fail_run(fail()).await.unwrap().into_inner();
    assert_eq!(runs.fail_run(fail()).await.unwrap().into_inner(), snapshot);
    fixture.settle_policy().await;
    for _ in 0..2 {
        let deleted = runs
            .delete_run(human_request(
                run::DeleteRunRequest {
                    run_id: run_id.clone(),
                    lab_id: lab.to_string(),
                    idempotency_key: "delete".into(),
                },
                &token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(deleted.run_id, run_id);
    }
    server.abort();
}
