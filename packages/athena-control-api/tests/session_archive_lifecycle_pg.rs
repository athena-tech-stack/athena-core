//! Canonical shared-session archive lifecycle over the fresh baseline.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

#[path = "../../athena-core-control-service/tests/model_route_fixture/mod.rs"]
mod model_route_fixture;

use std::{env, time::Duration};

use athena_control_api::{
    auth::AuthConfig, endpoint_transport::new_response_waiters, runtime::RuntimeWorkerGateway,
    session_attachments,
};
use athena_core_control_service::store::session_lifecycle::{
    archive_session, prepare_archive_session, PrepareArchiveSessionOutcome,
};
use athena_core_control_service::store::session_work::session_has_active_agent_work;
use athena_core_control_service::store::PgCoreControlStore;
use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tower::ServiceExt;
use uuid::Uuid;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

#[derive(Clone)]
struct Seed {
    editor_user_id: Uuid,
    collaborator_user_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    transcript_ids: [Uuid; 2],
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    attachment_id: Uuid,
    run_id: Uuid,
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect archive lifecycle test database"),
    )
}

async fn seed_shared_session(pool: &PgPool) -> Seed {
    let editor_user_id = Uuid::new_v4();
    let collaborator_user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let transcript_ids = [Uuid::new_v4(), Uuid::new_v4()];
    let workspace_id = Uuid::new_v4();
    let authoring_context_id = Uuid::new_v4();
    let attachment_id = Uuid::new_v4();
    let experiment_id = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();

    for (user_id, label) in [
        (editor_user_id, "editor"),
        (collaborator_user_id, "collaborator"),
    ] {
        test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("session-archive-{label}-{unique}@example.test"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Session archive', $2)",
        team_id,
        format!("session-archive-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Session archive', $4, 'main')",
        lab_id,
        editor_user_id,
        team_id,
        format!("session-archive-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    for (user_id, role) in [(editor_user_id, "editor"), (collaborator_user_id, "viewer")] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, $4)",
            Uuid::new_v4(),
            lab_id,
            user_id,
            role
        )
        .execute(pool)
        .await
        .expect("seed lab member");
    }
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Shared session', 0, 0, 0, 0)",
        session_id,
        lab_id,
        editor_user_id
    )
    .execute(pool)
    .await
    .expect("seed shared session");
    for user_id in [editor_user_id, collaborator_user_id] {
        sqlx::query!(
            "INSERT INTO session_user_states \
                 (id, session_id, user_id) \
             VALUES ($1, $2, $3)",
            Uuid::new_v4(),
            session_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed actor session state");
    }
    let route = model_route_fixture::seed_model_route(
        pool,
        team_id,
        "openai_chat_completions",
        "archive-test",
    )
    .await;
    for (ordinal, (transcript_id, user_id)) in transcript_ids
        .iter()
        .zip([editor_user_id, collaborator_user_id])
        .enumerate()
    {
        sqlx::query!(
            "INSERT INTO session_transcripts \
                 (id, session_id, user_id, lifecycle_generation, ordinal, \
                  model_route_id, starter_preview, status, pending_directive_count) \
             VALUES ($1, $2, $3, 1, $4, \
                      $5, \
                     'Private agent', 'idle', 0)",
            transcript_id,
            session_id,
            user_id,
            i32::try_from(ordinal + 1).expect("small ordinal"),
            route.model_route_id
        )
        .execute(pool)
        .await
        .expect("seed private transcript");
    }

    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'repo', 'https://github.com/example/repo.git')",
        workspace_id,
        lab_id
    )
    .execute(pool)
    .await
    .expect("seed workspace");
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, 'github.com/example/repo', \
                 'https://github.com/example/repo.git', 'main', 'main')",
        authoring_context_id,
        lab_id,
        workspace_id
    )
    .execute(pool)
    .await
    .expect("seed authoring context");
    sqlx::query!(
        "INSERT INTO authoring_context_verification_states (id, authoring_context_id) \
         VALUES ($1, $2)",
        Uuid::new_v4(),
        authoring_context_id
    )
    .execute(pool)
    .await
    .expect("seed authoring context verification state");
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        attachment_id,
        session_id,
        editor_user_id,
        workspace_id,
        authoring_context_id
    )
    .execute(pool)
    .await
    .expect("seed caller-owned attachment");
    sqlx::query!(
        "INSERT INTO experiments \
             (id, lab_id, name, status, plan, created_by) \
         VALUES ($1, $2, 'Archived session run', 'completed', '{}'::jsonb, $3)",
        experiment_id,
        lab_id,
        editor_user_id
    )
    .execute(pool)
    .await
    .expect("seed experiment");
    let launch_source = serde_json::json!({
        "kind": "attachment",
        "attachment_id": attachment_id,
        "workspace_id": workspace_id,
        "authoring_context_id": authoring_context_id,
        "repo_id": "github.com/example/repo",
        "repo_url": "https://github.com/example/repo.git",
        "branch_name": "main",
        "revision": {"state": "published", "commit_sha": "abc123"}
    });
    sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, \
              launch_session_id, launch_transcript_id, name, run_number, workflow_key, \
              status, completed_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'Archived session run', 1, \
                 'workflow', 'succeeded', now())",
        run_id,
        lab_id,
        experiment_id,
        editor_user_id,
        launch_source,
        session_id,
        transcript_ids[0]
    )
    .execute(pool)
    .await
    .expect("seed run");

    Seed {
        editor_user_id,
        collaborator_user_id,
        lab_id,
        session_id,
        transcript_ids,
        workspace_id,
        authoring_context_id,
        attachment_id,
        run_id,
    }
}

fn command_router(pool: &PgPool) -> Router {
    session_attachments::command_routes(
        PgCoreControlStore::new(pool.clone()),
        AuthConfig::default(),
        athena_runtime_plane_service::state::RuntimePlaneState::default(),
        new_response_waiters(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
    )
}

async fn delete_session(
    router: &Router,
    lab_id: Uuid,
    session_id: Uuid,
    token: &str,
) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/labs/{lab_id}/sessions/{session_id}"))
                .header("Authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({"operation_id": Uuid::new_v4()}))
                        .expect("encode archive request"),
                ))
                .expect("build archive request"),
        )
        .await
        .expect("archive response");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read archive response");
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

#[tokio::test]
async fn archive_returns_409_for_any_users_active_or_queued_agent() {
    let Some(pool) = connect().await else { return };
    env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-archive-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let (viewer_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("viewer token");
    let router = command_router(&pool);
    let (viewer_status, _) =
        delete_session(&router, seed.lab_id, seed.session_id, &viewer_token).await;
    assert_eq!(viewer_status, StatusCode::FORBIDDEN);

    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_ids[1]
    )
    .execute(&pool)
    .await
    .expect("activate collaborator agent");
    let (status, body) = delete_session(&router, seed.lab_id, seed.session_id, &token).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body,
        json!({
            "failure": {
                "kind": "conflict",
                "code": "session_archive_unavailable",
                "message": "Session cannot be archived right now.",
                "retryable": false,
                "certainty": "known",
            }
        })
    );

    sqlx::query!(
        "UPDATE session_transcripts SET status = 'idle' WHERE id = $1",
        seed.transcript_ids[1]
    )
    .execute(&pool)
    .await
    .expect("idle collaborator agent");
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb)",
        Uuid::new_v4(),
        seed.transcript_ids[1]
    )
    .execute(&pool)
    .await
    .expect("queue collaborator agent");
    let (status, body) = delete_session(&router, seed.lab_id, seed.session_id, &token).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body,
        json!({
            "failure": {
                "kind": "conflict",
                "code": "session_archive_unavailable",
                "message": "Session cannot be archived right now.",
                "retryable": false,
                "certainty": "known",
            }
        })
    );

    let lifecycle: (bool, Option<Uuid>, i64) = athena_core_control_service::query_as_checked!(
        "SELECT archived_at IS NOT NULL, archive_operation_id, lifecycle_generation \
         FROM athena_sessions WHERE id = $1",
        seed.session_id
    )
    .fetch_one(&pool)
    .await
    .expect("read blocked lifecycle");
    assert_eq!(lifecycle, (false, None, 1));
}

#[tokio::test]
async fn archive_work_predicate_follows_canonical_agent_ownership() {
    let Some(pool) = connect().await else { return };
    let seed = seed_shared_session(&pool).await;
    let transcript_id = seed.transcript_ids[1];

    for status in ["processing", "waiting"] {
        sqlx::query!(
            "UPDATE session_transcripts SET status = $2 WHERE id = $1",
            transcript_id,
            status,
        )
        .execute(&pool)
        .await
        .expect("set active transcript status");
        assert!(session_has_active_agent_work(&pool, seed.session_id)
            .await
            .expect("read transcript work"));
    }
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'idle' WHERE id = $1",
        transcript_id,
    )
    .execute(&pool)
    .await
    .expect("reset transcript status");

    for status in ["pending", "processing"] {
        let directive_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO session_directives (id, transcript_id, kind, status, payload) \
             VALUES ($1, $2, 'user_message', $3, '{}'::jsonb)",
            directive_id,
            transcript_id,
            status,
        )
        .execute(&pool)
        .await
        .expect("seed active directive");
        assert!(session_has_active_agent_work(&pool, seed.session_id)
            .await
            .expect("read directive work"));
        sqlx::query!("DELETE FROM session_directives WHERE id = $1", directive_id)
            .execute(&pool)
            .await
            .expect("remove active directive");
    }

    for (turn_index, phase) in [
        "model_running",
        "scheduling",
        "waiting_approval",
        "waiting_session_question",
    ]
    .into_iter()
    .enumerate()
    {
        let turn_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO session_turns \
                 (id, session_id, transcript_id, turn_index, phase, model_id, \
                  model_route_id, inference_connection_id) \
             SELECT $1, $2, $3, $4, $5, route.model_id, route.id, \
                    route.inference_connection_id \
             FROM model_routes route \
             WHERE route.id = (SELECT model_route_id FROM session_transcripts WHERE id = $3)",
            turn_id,
            seed.session_id,
            transcript_id,
            i32::try_from(turn_index).expect("small turn index"),
            phase,
        )
        .execute(&pool)
        .await
        .expect("seed active turn");
        assert!(
            !session_has_active_agent_work(&pool, seed.session_id)
                .await
                .expect("read historical turn"),
            "a turn without active directive ownership cannot block archive"
        );
        sqlx::query!("DELETE FROM session_turns WHERE id = $1", turn_id)
            .execute(&pool)
            .await
            .expect("remove active turn");
    }

    assert!(!session_has_active_agent_work(&pool, seed.session_id)
        .await
        .expect("read idle session"));
}

#[tokio::test]
async fn archive_allows_active_workflow_and_last_session_and_preserves_shared_history() {
    let Some(pool) = connect().await else { return };
    let seed = seed_shared_session(&pool).await;
    sqlx::query!(
        "UPDATE runs SET status = 'running', completed_at = NULL WHERE id = $1",
        seed.run_id
    )
    .execute(&pool)
    .await
    .expect("activate workflow run");
    let operation_id = Uuid::new_v4();

    let fence = match prepare_archive_session(
        &pool,
        authorization(),
        operation_id,
        seed.lab_id,
        seed.session_id,
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.editor_user_id,
        },
    )
    .await
    .expect("prepare shared session archive")
    {
        PrepareArchiveSessionOutcome::Fenced(fence) => fence,
        PrepareArchiveSessionOutcome::Completed(_) => panic!("fresh archive cannot replay"),
    };
    assert_eq!(fence.open_transcript_ids.len(), 2);
    assert!(seed
        .transcript_ids
        .iter()
        .all(|transcript_id| fence.open_transcript_ids.contains(transcript_id)));

    let outcome = archive_session(&pool, &fence)
        .await
        .expect("archive shared session");
    assert_eq!(outcome.session_id, seed.session_id);
    assert!(!outcome.idempotent_replay);

    let archived: bool = sqlx::query_scalar!(
        "SELECT archived_at IS NOT NULL AS \"value!\" FROM athena_sessions WHERE id = $1",
        seed.session_id
    )
    .fetch_one(&pool)
    .await
    .expect("read archived session");
    assert!(archived);
    let remaining_active_sessions: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM athena_sessions \
         WHERE lab_id = $1 AND archived_at IS NULL",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("count remaining active sessions");
    assert_eq!(
        remaining_active_sessions, 0,
        "the lab's last session is archivable"
    );
    let open_transcript_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_transcripts \
         WHERE session_id = $1 AND ended_at IS NULL",
        seed.session_id
    )
    .fetch_one(&pool)
    .await
    .expect("read closed private transcripts");
    assert_eq!(open_transcript_count, 0);

    for (table, exists) in [
        (
            "workspaces",
            sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = $1) AS \"exists!\"",
                seed.workspace_id
            )
            .fetch_one(&pool)
            .await,
        ),
        (
            "authoring_contexts",
            sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM authoring_contexts WHERE id = $1) AS \"exists!\"",
                seed.authoring_context_id
            )
            .fetch_one(&pool)
            .await,
        ),
        (
            "session_attachments",
            sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM session_attachments WHERE id = $1) AS \"exists!\"",
                seed.attachment_id
            )
            .fetch_one(&pool)
            .await,
        ),
        (
            "runs",
            sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE id = $1) AS \"exists!\"",
                seed.run_id
            )
            .fetch_one(&pool)
            .await,
        ),
    ] {
        let exists: bool = exists.expect("read preserved session history");
        assert!(exists, "{table} must survive session archive");
    }
    let run_status: String =
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", seed.run_id)
            .fetch_one(&pool)
            .await
            .expect("read active workflow after archive");
    assert_eq!(run_status, "running");

    let replay = prepare_archive_session(
        &pool,
        authorization(),
        operation_id,
        seed.lab_id,
        seed.session_id,
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.editor_user_id,
        },
    )
    .await
    .expect("replay shared session archive");
    let PrepareArchiveSessionOutcome::Completed(replay) = replay else {
        panic!("completed archive must replay its outcome");
    };
    assert!(replay.idempotent_replay);
    assert_eq!(replay.session_id, seed.session_id);
}

#[tokio::test]
async fn archive_expires_abandoned_placement_intents() {
    let Some(pool) = connect().await else { return };
    let seed = seed_shared_session(&pool).await;
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let intent_id = Uuid::new_v4();

    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, name, metadata) \
         VALUES ($1, $2, 'lab', 'archive recovery', '{}'::jsonb)",
        compute_pool_id,
        seed.lab_id
    )
    .execute(&pool)
    .await
    .expect("seed compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, compute_pool_id, enrolled_by_user_id, kind, machine_id, \
              endpoint_instance_id, launch_id, name, status, telemetry_json) \
         VALUES ($1, $2, $3, 'daemon', $4, $5, $6, \
                 'archive recovery', 'disconnected', '{}'::jsonb)",
        compute_endpoint_id,
        compute_pool_id,
        seed.editor_user_id,
        format!("archive-recovery-{}", Uuid::new_v4()),
        Uuid::new_v4(),
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("seed compute endpoint");
    sqlx::query!(
        "INSERT INTO session_attachment_placement_intents \
             (id, operation_id, attachment_id, user_id, authoring_context_id, \
              target_compute_endpoint_id, workspace_id, selection_version, \
              authoring_compute_pool_id, authoring_pool_version, \
              strategy, status, lease_expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 1, NULL, 1, \
                 'reuse_existing', 'dispatching', now() - interval '1 minute')",
        intent_id,
        Uuid::new_v4(),
        seed.attachment_id,
        seed.editor_user_id,
        seed.authoring_context_id,
        compute_endpoint_id,
        seed.workspace_id
    )
    .execute(&pool)
    .await
    .expect("seed expired placement intent");

    let fence = match prepare_archive_session(
        &pool,
        authorization(),
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.editor_user_id,
        },
    )
    .await
    .expect("prepare archive with abandoned placement")
    {
        PrepareArchiveSessionOutcome::Fenced(fence) => fence,
        PrepareArchiveSessionOutcome::Completed(_) => panic!("fresh archive cannot replay"),
    };

    let intent: (String, Option<chrono::DateTime<chrono::Utc>>, bool) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, lease_expires_at, completed_at IS NOT NULL \
         FROM session_attachment_placement_intents WHERE id = $1",
            intent_id
        )
        .fetch_one(&pool)
        .await
        .expect("read recovered placement intent");
    assert_eq!(intent, ("expired".to_string(), None, true));
    archive_session(&pool, &fence)
        .await
        .expect("archive after recovering placement intent");
}
