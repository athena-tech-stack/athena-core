use super::*;

use crate::{run_api::RunCaller, session_api::SessionResource};
use athena_core_control_service::store::{session_attachment_mutations, session_attachments};
use serde_json::json;

fn application(pool: &PgPool, runtime: RuntimePlaneState) -> SessionApplication {
    SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        runtime,
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        "session-admission-tests".into(),
        20,
    )
}

async fn assert_unprepared(pool: &PgPool, seed: &Seed, session: &SessionResource) {
    for repo in &session.repos {
        let selection = session_attachments::resolve_attachment_selection(
            pool,
            seed.lab_id,
            session.id,
            seed.owner_user_id,
            repo.id,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(selection.surface.materialization_binding_id.is_none());
        let mut tx = pool.begin().await.unwrap();
        assert!(
            !session_attachment_mutations::attachment_mutation_in_progress_tx(&mut tx, repo.id,)
                .await
                .unwrap()
        );
        assert!(session_attachments::attachment_preparation_failure_tx(
            &mut tx,
            repo.id,
            seed.owner_user_id,
            selection.selection_version,
        )
        .await
        .unwrap()
        .is_none());
        tx.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn create_and_add_persist_without_preparing_even_with_connected_compute() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let runtime = RuntimePlaneState::default();
    let app = application(&pool, runtime.clone());
    let caller = RunCaller::Human {
        user_id: seed.owner_user_id,
    };
    let source = app.get_session(&caller, seed.session_id).await.unwrap();
    let endpoint_id = seed.action.compute_endpoint_id;
    sqlx::query!(
        "UPDATE compute_endpoints SET kind = 'daemon', connection_owner_id = $2, \
         connection_lease_expires_at = now() + interval '10 minutes' WHERE id = $1",
        endpoint_id,
        runtime.process_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut workspace_ids = Vec::new();
    for repo in &source.repos {
        let selection = session_attachments::resolve_attachment_selection(
            &pool,
            seed.lab_id,
            seed.session_id,
            seed.owner_user_id,
            repo.id,
        )
        .await
        .unwrap()
        .unwrap();
        workspace_ids.push(selection.workspace_id);
        sqlx::query!(
            "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
             VALUES ($1, $2, $3, $4, 'origin')",
            Uuid::new_v4(),
            endpoint_id,
            selection.workspace_id,
            format!("/repos/{}", selection.workspace_id),
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id: endpoint_id,
                lab_id: seed.lab_id,
                connection_generation:
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(1).unwrap(),
                workspace_ids: workspace_ids.into_iter().collect(),
            },
            chrono::Utc::now(),
        )
        .unwrap();

    // The endpoint is advertised but cannot answer checkout commands. Admission
    // must not wait on it or turn its failure into a preparation observation.
    let create = json!({
        "action":"create", "lab_id":seed.lab_id, "idempotency_key":"create",
        "repos":[{"canonical_ref":seed.canonical_refs[0], "branch_name":"main"}],
    });
    let created = tokio::time::timeout(
        Duration::from_secs(3),
        crate::tool_application::sessions::execute(
            &app,
            seed.owner_user_id,
            "athena_session",
            &create,
        ),
    )
    .await
    .expect("creation does not wait for checkout work")
    .unwrap();
    let session_id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    let session = app.get_session(&caller, session_id).await.unwrap();
    assert_eq!(session.repos.len(), 1);
    assert_unprepared(&pool, &seed, &session).await;
    let replay = crate::tool_application::sessions::execute(
        &app,
        seed.owner_user_id,
        "athena_session",
        &create,
    )
    .await
    .unwrap();
    assert_eq!(replay, created);

    let add = json!({
        "action":"add", "session_id":session_id, "idempotency_key":"add",
        "repos":[{"canonical_ref":seed.canonical_refs[1], "branch_name":"main"}],
    });
    let added = tokio::time::timeout(
        Duration::from_secs(3),
        crate::tool_application::sessions::execute(
            &app,
            seed.owner_user_id,
            "athena_session_repo",
            &add,
        ),
    )
    .await
    .expect("adding repos does not wait for checkout work")
    .unwrap();
    let replay = crate::tool_application::sessions::execute(
        &app,
        seed.owner_user_id,
        "athena_session_repo",
        &add,
    )
    .await
    .unwrap();
    assert_eq!(replay, added);
    let session = app.get_session(&caller, session_id).await.unwrap();
    assert_eq!(session.repos.len(), 2);
    assert_unprepared(&pool, &seed, &session).await;

    let error = crate::tool_application::sessions::execute(
        &app,
        seed.owner_user_id,
        "athena_session",
        &json!({"action":"prepare", "session_id":session_id, "timeout_s":1}),
    )
    .await
    .expect_err("explicit preparation cannot report unusable checkouts as ready");
    assert!(!error.failure.code.is_empty());
    let retained = app.get_session(&caller, session_id).await.unwrap();
    assert_eq!(
        retained
            .repos
            .iter()
            .map(|repo| repo.id)
            .collect::<Vec<_>>(),
        session.repos.iter().map(|repo| repo.id).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn mcp_preparation_timeout_keeps_the_session_recoverable() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = application(&pool, RuntimePlaneState::default());
    let error = crate::tool_application::sessions::execute(
        &app,
        seed.owner_user_id,
        "athena_session",
        &json!({"action":"prepare", "session_id":seed.session_id, "timeout_s":1}),
    )
    .await
    .expect_err("offline checkouts time out");
    assert_eq!(error.failure.code, "session_prepare_deadline");
    let retained = app
        .get_session(
            &RunCaller::Human {
                user_id: seed.owner_user_id,
            },
            seed.session_id,
        )
        .await
        .unwrap();
    assert_eq!(retained.repos.len(), 2);
}
