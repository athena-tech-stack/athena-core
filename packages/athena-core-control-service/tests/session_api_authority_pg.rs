//! Focused PostgreSQL authority coverage for the canonical Session API.
//! Skips when `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

#[path = "session_api_authority_pg/controller_scope.rs"]
mod controller_scope;

use athena_core_control::AttemptStatus;
use athena_core_control_service::store::{
    session_api_authority::{
        authorize_agent_historical_read, authorize_agent_mutation_tx, authorize_agent_read,
        authorize_session_private_mutation_tx, authorize_session_read,
        authorize_session_shared_mutation_tx, SessionApiPrincipal,
    },
    session_attachments::{
        add_public_session_repos, create_public_session, list_session_attachments,
        preflight_add_public_session_repos, preflight_create_public_session, AddPublicSessionRepos,
        CreatePublicSession, SessionAttachmentAdmissionInput,
    },
    session_authoring_placement::{
        preflight_public_session_authoring_pool, set_public_session_authoring_pool,
        SetPublicSessionAuthoringPool,
    },
    session_idempotency::IDEMPOTENCY_CONFLICT,
    session_ingress::{
        ingest_manual_response, ingest_user_message, IngestManualResponse, IngestUserMessage,
        MessageSubmissionOrigin, SessionManualResponse,
    },
    session_lifecycle::{
        create_public_agent, prepare_archive_session, CreatePublicAgent,
        PrepareArchiveSessionOutcome,
    },
    ActionAttemptCapability, ActionAttemptIdentity, ActionAttemptMatch, StoreError,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

mod model_route_fixture;
use model_route_fixture::seed_model_route;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

struct Seed {
    lab_id: Uuid,
    session_id: Uuid,
    viewer_user_id: Uuid,
    editor_user_id: Uuid,
    viewer_agent_id: Uuid,
    model_route_id: Uuid,
}

async fn seed(pool: &PgPool) -> Seed {
    let viewer_user_id = Uuid::new_v4();
    let editor_user_id = Uuid::new_v4();
    for (user_id, label) in [(viewer_user_id, "viewer"), (editor_user_id, "editor")] {
        test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("session-api-authority-{label}-{user_id}@test.local"),
        )
        .await;
    }

    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Session API authority', $2, now())",
        team_id,
        format!("session-api-authority-{team_id}"),
    )
    .execute(pool)
    .await
    .expect("team");
    let model_route = seed_model_route(pool, team_id, "anthropic_messages", "test").await;

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Session API authority', $4, 'main', now())",
        lab_id,
        editor_user_id,
        team_id,
        format!("session-api-authority-{lab_id}"),
    )
    .execute(pool)
    .await
    .expect("lab");
    for (user_id, role) in [(viewer_user_id, "viewer"), (editor_user_id, "editor")] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, $4)",
            Uuid::new_v4(),
            lab_id,
            user_id,
            role,
        )
        .execute(pool)
        .await
        .expect("lab member");
    }

    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, \
              total_turns, total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'Session API authority', 0, 0, 0, 0, now(), now())",
        session_id,
        lab_id,
        editor_user_id,
    )
    .execute(pool)
    .await
    .expect("session");

    let viewer_agent_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, model_route_id, approval_mode, \
              starter_preview, status, pending_directive_count, created_at) \
         VALUES ($1, $2, $3, 1, $4, 'skip', 'Empty agent', 'idle', 0, now())",
        viewer_agent_id,
        session_id,
        viewer_user_id,
        model_route.model_route_id,
    )
    .execute(pool)
    .await
    .expect("viewer Agent");

    Seed {
        lab_id,
        session_id,
        viewer_user_id,
        editor_user_id,
        viewer_agent_id,
        model_route_id: model_route.model_route_id,
    }
}

fn human(user_id: Uuid) -> SessionApiPrincipal {
    SessionApiPrincipal::Human { user_id }
}

struct ActionRunFixture {
    run_id: Uuid,
    execution_plan_id: Uuid,
    compute_pool_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    connection_generation: i64,
}

async fn seed_action_run(
    pool: &PgPool,
    seed: &Seed,
    run_number: i32,
    launch_session_id: Option<Uuid>,
    launch_transcript_id: Option<Uuid>,
) -> ActionRunFixture {
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, $4, '{}'::jsonb, now())",
        compute_pool_id,
        seed.lab_id,
        seed.viewer_user_id,
        format!("session-api-action-pool-{compute_pool_id}"),
    )
    .execute(pool)
    .await
    .expect("action compute pool");

    let compute_endpoint_id = Uuid::new_v4();
    let connection_generation = 1_i64;
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connection_generation, created_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, $7, now())",
        compute_endpoint_id,
        compute_pool_id,
        seed.viewer_user_id,
        format!("session-api-action-machine-{compute_endpoint_id}"),
        Uuid::new_v4(),
        format!("session-api-action-endpoint-{compute_endpoint_id}"),
        connection_generation,
    )
    .execute(pool)
    .await
    .expect("action compute endpoint");

    let compute_endpoint_backend_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status, created_at) \
         VALUES ($1, $2, 'process', 'connected', now())",
        compute_endpoint_backend_id,
        compute_endpoint_id,
    )
    .execute(pool)
    .await
    .expect("action compute endpoint backend");

    let experiment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO experiments \
             (id, lab_id, name, status, plan, created_by, created_at) \
         VALUES ($1, $2, $3, 'active', '{}'::jsonb, $4, now())",
        experiment_id,
        seed.lab_id,
        format!("session-api-action-experiment-{experiment_id}"),
        seed.viewer_user_id,
    )
    .execute(pool)
    .await
    .expect("action experiment");

    let run_id = Uuid::new_v4();
    let launch_source = serde_json::json!({
        "kind": "published_ref",
        "repo_id": "example.test/session-api-action",
        "repo_url": "https://example.test/session-api-action.git",
        "requested_ref": {"kind": "commit", "commit_sha": "abc123"},
        "commit_sha": "abc123"
    });
    sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, \
              launch_session_id, launch_transcript_id, name, run_number, workflow_key, \
              status, started_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'workflow', \
                 'running', now(), now())",
        run_id,
        seed.lab_id,
        experiment_id,
        seed.viewer_user_id,
        launch_source,
        launch_session_id,
        launch_transcript_id,
        format!("session-api-action-run-{run_id}"),
        run_number,
    )
    .execute(pool)
    .await
    .expect("action Run");
    sqlx::query!("INSERT INTO run_event_heads (run_id) VALUES ($1)", run_id)
        .execute(pool)
        .await
        .expect("Run event head");

    let execution_plan_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compiled_execution_plans \
             (id, run_id, workflow_key, payload, created_at) \
         VALUES ($1, $2, 'workflow', $3, now())",
        execution_plan_id,
        run_id,
        serde_json::json!({"execution": {}}),
    )
    .execute(pool)
    .await
    .expect("action execution plan");

    ActionRunFixture {
        run_id,
        execution_plan_id,
        compute_pool_id,
        compute_endpoint_id,
        compute_endpoint_backend_id,
        connection_generation,
    }
}

async fn seed_action_attempt(
    pool: &PgPool,
    fixture: &ActionRunFixture,
    node_id: &str,
    attempt_number: i32,
    tag: &str,
) -> ActionAttemptMatch {
    let execution_attempt_id = Uuid::new_v4();
    let dispatch_id = format!("session-api-action-dispatch-{tag}-{execution_attempt_id}");
    let capability = ActionAttemptCapability::new(format!(
        "session-api-action-token-{tag}-{execution_attempt_id}"
    ))
    .expect("action capability");
    sqlx::query!(
        "INSERT INTO execution_attempts \
             (id, execution_plan_id, run_id, node_id, attempt_number, status, resolution, \
              dispatch_id, dispatch_token, claimed_connection_generation, execution_backend, \
              compute_pool_id, compute_endpoint_id, compute_endpoint_backend_id, \
              placement_backends, queue_timeout_s, priority, system_retry_count, \
              system_retry_limit, runner_reconnect_grace_s, placement_failures, \
              claimed_at, lease_expires_at, started_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, 'running', 'executed', $6, $7, $8, 'process', \
                 $9, $10, $11, '[\"process\"]'::jsonb, 86400, 0, 0, 2, 60, \
                 '[]'::jsonb, now(), now() + interval '10 minutes', now(), now())",
        execution_attempt_id,
        fixture.execution_plan_id,
        fixture.run_id,
        node_id,
        attempt_number,
        dispatch_id,
        capability.expose(),
        fixture.connection_generation,
        fixture.compute_pool_id,
        fixture.compute_endpoint_id,
        fixture.compute_endpoint_backend_id,
    )
    .execute(pool)
    .await
    .expect("action execution attempt");
    ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id,
            compute_endpoint_id: fixture.compute_endpoint_id,
            compute_endpoint_backend_id: fixture.compute_endpoint_backend_id,

            dispatch_id,
            capability,
        },
        accepted_statuses: vec![AttemptStatus::Running],
    }
}

fn action(action_match: ActionAttemptMatch) -> SessionApiPrincipal {
    SessionApiPrincipal::Action { action_match }
}

#[tokio::test]
async fn checkout_admission_does_not_upgrade_action_endpoint_fence() {
    use athena_core_control_service::store::{
        session_api_authority::authorize_session_read_tx,
        session_attachment_mutations::lock_mutation_checkout_endpoints_tx,
    };
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let run = seed_action_run(&pool, &seed, 1, Some(seed.session_id), None).await;
    let principal = action(seed_action_attempt(&pool, &run, "controller", 1, "checkout").await);

    // Reconciliation retains action authority through checkout reservation.
    let mut mutation = pool.begin().await.unwrap();
    authorize_session_private_mutation_tx(
        &mut mutation,
        authorization(),
        &principal,
        seed.session_id,
    )
    .await
    .unwrap();
    let mut read = pool.begin().await.unwrap();
    let reader_pid = sqlx::query_scalar!("SELECT pg_backend_pid()")
        .fetch_one(&mut *read)
        .await
        .unwrap()
        .unwrap();
    let reader = tokio::spawn(async move {
        let result =
            authorize_session_read_tx(&mut read, authorization(), &principal, seed.session_id)
                .await;
        read.rollback().await.unwrap();
        result
    });
    // The second call holds the endpoint SHARE fence while waiting for the
    // first call's Run lock. Admission must coexist with that endpoint reader.
    timeout(Duration::from_secs(5), async {
        loop {
            let blocked = sqlx::query_scalar!(
                "SELECT cardinality(pg_blocking_pids($1)) > 0 AS \"blocked!\"",
                reader_pid,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if blocked {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reader waits for controller Run");

    let admitted = timeout(
        Duration::from_secs(3),
        lock_mutation_checkout_endpoints_tx(&mut mutation, &[run.compute_endpoint_id]),
    )
    .await;
    mutation.rollback().await.unwrap();
    let read_result = timeout(Duration::from_secs(3), reader)
        .await
        .unwrap()
        .unwrap();
    admitted
        .expect("admission cannot wait on its own action readers")
        .unwrap();
    read_result.expect("concurrent controller read survives checkout admission");
}

async fn create_action_controlled_session_agent(
    pool: &PgPool,
    seed: &Seed,
    principal: &SessionApiPrincipal,
    tag: &str,
) -> (Uuid, Uuid) {
    let session_id = Uuid::new_v4();
    let created = create_public_session(
        pool,
        authorization(),
        CreatePublicSession {
            principal: principal.clone(),
            lab_id: seed.lab_id,
            session_id,
            title: format!("Action-controlled {tag}"),
            visible: false,
            idempotency_key: format!("create-action-session:{tag}"),
            request_digest: "a".repeat(64),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("create action-controlled Session");
    assert_eq!(created.session_id, session_id);
    assert_eq!(created.principal_user_id, seed.viewer_user_id);
    assert!(!created.idempotent_replay);

    let agent = create_public_agent(
        pool,
        authorization(),
        CreatePublicAgent {
            thinking: None,
            principal: principal.clone(),
            session_id,
            model_route_id: Some(seed.model_route_id),
            approval_mode: Some(athena_core_control::AgentApprovalMode::Skip),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: format!("create-action-agent:{tag}"),
            request_digest: "b".repeat(64),
        },
    )
    .await
    .expect("create action-controlled Agent");
    assert_eq!(agent.transcript.session_id, session_id);
    assert!(!agent.idempotent_replay);
    (session_id, agent.transcript.id)
}

#[tokio::test]
async fn public_session_creation_uses_exact_string_replay_before_lifecycle_state() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let idempotency_key = " controller:candidate/七 ";
    let request_digest = "a".repeat(64);
    let principal = human(seed.editor_user_id);

    let preflight = preflight_create_public_session(
        &pool,
        authorization(),
        &principal,
        Some(seed.lab_id),
        idempotency_key,
        &request_digest,
    )
    .await
    .expect("new command preflight");
    assert!(preflight.replay.is_none());

    let winning_session_id = Uuid::new_v4();
    let winning_default_title = format!("session-{}", &winning_session_id.to_string()[..8]);
    let created = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: principal.clone(),
            lab_id: seed.lab_id,
            session_id: winning_session_id,
            title: winning_default_title,
            visible: true,
            idempotency_key: idempotency_key.to_string(),
            request_digest: request_digest.clone(),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("create public Session");
    assert_eq!(created.session_id, winning_session_id);
    assert!(!created.idempotent_replay);

    let losing_session_id = Uuid::new_v4();
    let losing_default_title = format!("session-{}", &losing_session_id.to_string()[..8]);
    let replay = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: principal.clone(),
            lab_id: seed.lab_id,
            session_id: losing_session_id,
            title: losing_default_title,
            visible: true,
            idempotency_key: idempotency_key.to_string(),
            request_digest: request_digest.clone(),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("exact replay");
    assert_eq!(replay.session_id, winning_session_id);
    assert!(replay.idempotent_replay);

    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        winning_session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive created Session");
    let archived_replay = preflight_create_public_session(
        &pool,
        authorization(),
        &principal,
        Some(seed.lab_id),
        idempotency_key,
        &request_digest,
    )
    .await
    .expect("replay before current lifecycle checks")
    .replay
    .expect("durable replay");
    assert_eq!(archived_replay.session_id, winning_session_id);

    let changed = preflight_create_public_session(
        &pool,
        authorization(),
        &principal,
        Some(seed.lab_id),
        idempotency_key,
        &"b".repeat(64),
    )
    .await
    .expect_err("changed request conflicts");
    assert!(matches!(changed, StoreError::Conflict(_)));

    let denied = preflight_create_public_session(
        &pool,
        authorization(),
        &human(seed.viewer_user_id),
        Some(seed.lab_id),
        "viewer-create",
        &"c".repeat(64),
    )
    .await
    .expect_err("Viewer cannot create a shared Session");
    assert!(matches!(denied, StoreError::Forbidden(_)));
}

#[tokio::test]
async fn public_session_creation_atomically_persists_caller_private_pool_selection() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let selected_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, 'selected', '{}'::jsonb, now())",
        selected_pool_id,
        seed.lab_id,
        seed.editor_user_id,
    )
    .execute(&pool)
    .await
    .expect("selected personal pool");

    let selected_session_id = Uuid::new_v4();
    create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: human(seed.editor_user_id),
            lab_id: seed.lab_id,
            session_id: selected_session_id,
            title: "Selected authoring pool".to_string(),
            visible: false,
            idempotency_key: "create-with-selected-pool".to_string(),
            request_digest: "d".repeat(64),
            authoring_compute_pool_id: Some(selected_pool_id),
            attachments: Vec::new(),
        },
    )
    .await
    .expect("create with exact personal pool");
    let selected = sqlx::query!(
        "SELECT authoring_compute_pool_id, authoring_pool_version \
         FROM session_user_states WHERE session_id = $1 AND user_id = $2",
        selected_session_id,
        seed.editor_user_id,
    )
    .fetch_one(&pool)
    .await
    .expect("selected caller state");
    assert_eq!(selected.authoring_compute_pool_id, Some(selected_pool_id));
    assert_eq!(selected.authoring_pool_version, 1);

    let mutation_digest = "9".repeat(64);
    let preflight = preflight_public_session_authoring_pool(
        &pool,
        authorization(),
        &human(seed.editor_user_id),
        selected_session_id,
        "set-any-visible",
        &mutation_digest,
    )
    .await
    .expect("new pool mutation preflight");
    assert!(!preflight.idempotent_replay);
    let switched = set_public_session_authoring_pool(
        &pool,
        authorization(),
        SetPublicSessionAuthoringPool {
            principal: human(seed.editor_user_id),
            session_id: selected_session_id,
            selected_compute_pool_id: None,
            expected_version: 1,
            idempotency_key: "set-any-visible".to_string(),
            request_digest: mutation_digest.clone(),
        },
    )
    .await
    .expect("switch to any visible pool");
    assert!(switched.changed);
    assert!(!switched.idempotent_replay);
    let replayed = set_public_session_authoring_pool(
        &pool,
        authorization(),
        SetPublicSessionAuthoringPool {
            principal: human(seed.editor_user_id),
            session_id: selected_session_id,
            selected_compute_pool_id: None,
            expected_version: 1,
            idempotency_key: "set-any-visible".to_string(),
            request_digest: mutation_digest,
        },
    )
    .await
    .expect("pool mutation replay wins before stale CAS");
    assert!(replayed.idempotent_replay);
    assert!(!replayed.changed);

    let automatic_session_id = Uuid::new_v4();
    create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: human(seed.editor_user_id),
            lab_id: seed.lab_id,
            session_id: automatic_session_id,
            title: "Any visible authoring pool".to_string(),
            visible: false,
            idempotency_key: "create-with-any-pool".to_string(),
            request_digest: "e".repeat(64),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("create with any visible pool");
    let automatic = sqlx::query!(
        "SELECT authoring_compute_pool_id, authoring_pool_version \
         FROM session_user_states WHERE session_id = $1 AND user_id = $2",
        automatic_session_id,
        seed.editor_user_id,
    )
    .fetch_one(&pool)
    .await
    .expect("automatic caller state");
    assert_eq!(automatic.authoring_compute_pool_id, None);
    assert_eq!(automatic.authoring_pool_version, 1);

    let inaccessible_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, 'inaccessible', '{}'::jsonb, now())",
        inaccessible_pool_id,
        seed.lab_id,
        seed.viewer_user_id,
    )
    .execute(&pool)
    .await
    .expect("another member's personal pool");

    let inaccessible_session_id = Uuid::new_v4();
    let inaccessible = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: human(seed.editor_user_id),
            lab_id: seed.lab_id,
            session_id: inaccessible_session_id,
            title: "Inaccessible authoring pool".to_string(),
            visible: false,
            idempotency_key: "create-with-inaccessible-pool".to_string(),
            request_digest: "f".repeat(64),
            authoring_compute_pool_id: Some(inaccessible_pool_id),
            attachments: Vec::new(),
        },
    )
    .await
    .expect_err("another caller cannot select a personal pool");
    assert!(matches!(inaccessible, StoreError::Validation(_)));
    let exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM athena_sessions WHERE id = $1) AS \"value!\"",
        inaccessible_session_id,
    )
    .fetch_one(&pool)
    .await
    .expect("inaccessible Session absence");
    assert!(!exists);
}

#[tokio::test]
async fn public_session_repo_append_is_private_idempotent_and_lifecycle_fenced() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let workspace_id = Uuid::new_v4();
    let repo_id = format!("example.test/session-api-{}", workspace_id);
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'private repo', $3)",
        workspace_id,
        seed.lab_id,
        &repo_id,
    )
    .execute(&pool)
    .await
    .expect("workspace");

    let principal = human(seed.viewer_user_id);
    let idempotency_key = "append:private:repo";
    let request_digest = "d".repeat(64);
    let preflight = preflight_add_public_session_repos(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        idempotency_key,
        &request_digest,
    )
    .await
    .expect("Viewer append preflight");
    assert!(preflight.replay.is_none());

    let attachment_id = Uuid::new_v4();
    let created = add_public_session_repos(
        &pool,
        authorization(),
        AddPublicSessionRepos {
            principal: principal.clone(),
            session_id: seed.session_id,
            idempotency_key: idempotency_key.to_string(),
            request_digest: request_digest.clone(),
            attachments: vec![SessionAttachmentAdmissionInput {
                attachment_id,
                workspace_id,
                expected_repo_id: repo_id.clone(),
                seed_branch_name: "main".to_string(),
                seed_commit_sha: None,
                branch_name: "main".to_string(),
            }],
        },
    )
    .await
    .expect("append private SessionRepo");
    assert!(!created.idempotent_replay);
    assert_eq!(created.attachments[0].attachment_id, attachment_id);
    assert_eq!(created.attachments[0].position, 0);

    let viewer_repos = list_session_attachments(&pool, seed.session_id, seed.viewer_user_id)
        .await
        .expect("Viewer SessionRepos");
    assert_eq!(viewer_repos.len(), 1);
    assert_eq!(viewer_repos[0].id, attachment_id);
    let peer_repos = list_session_attachments(&pool, seed.session_id, seed.editor_user_id)
        .await
        .expect("peer SessionRepos");
    assert!(peer_repos.is_empty());

    let replay = add_public_session_repos(
        &pool,
        authorization(),
        AddPublicSessionRepos {
            principal: principal.clone(),
            session_id: seed.session_id,
            idempotency_key: idempotency_key.to_string(),
            request_digest: request_digest.clone(),
            attachments: vec![SessionAttachmentAdmissionInput {
                attachment_id: Uuid::new_v4(),
                workspace_id,
                expected_repo_id: repo_id,
                seed_branch_name: "main".to_string(),
                seed_commit_sha: None,
                branch_name: "main".to_string(),
            }],
        },
    )
    .await
    .expect("exact append replay");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.attachments[0].attachment_id, attachment_id);

    let changed = preflight_add_public_session_repos(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        idempotency_key,
        &"e".repeat(64),
    )
    .await
    .expect_err("changed append conflicts");
    assert!(matches!(changed, StoreError::Conflict(_)));

    let archive_operation_id = Uuid::new_v4();
    let archive_fence = prepare_archive_session(
        &pool,
        authorization(),
        archive_operation_id,
        seed.lab_id,
        seed.session_id,
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.editor_user_id,
        },
    )
    .await
    .expect("begin Session archive after accepted append");
    assert!(matches!(
        archive_fence,
        PrepareArchiveSessionOutcome::Fenced(fence)
            if fence.operation_id == archive_operation_id
                && fence.session_id == seed.session_id
                && fence.lifecycle_generation == 2
    ));

    let archived_replay = preflight_add_public_session_repos(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        idempotency_key,
        &request_digest,
    )
    .await
    .expect("exact append replay wins before archive-in-progress lifecycle")
    .replay
    .expect("durable append replay");
    assert_eq!(archived_replay.session_id, seed.session_id);
    assert_eq!(archived_replay.attachments[0].attachment_id, attachment_id);

    let fresh = preflight_add_public_session_repos(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        "append:archived:fresh",
        &"f".repeat(64),
    )
    .await
    .expect_err("fresh archive-fenced append is rejected before ambient repo compilation");
    assert!(matches!(
        fresh,
        StoreError::NotFound {
            entity: "Session",
            id,
        } if id == seed.session_id
    ));
}

#[tokio::test]
async fn human_authority_preserves_roles_privacy_and_replay_geometry() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;

    authorize_session_read(
        &pool,
        authorization(),
        &human(seed.viewer_user_id),
        seed.session_id,
    )
    .await
    .expect("Viewer reads shared Session");

    let mut viewer_tx = pool.begin().await.expect("viewer transaction");
    authorize_session_private_mutation_tx(
        &mut viewer_tx,
        authorization(),
        &human(seed.viewer_user_id),
        seed.session_id,
    )
    .await
    .expect("Viewer mutates caller-private Session state");
    viewer_tx.rollback().await.expect("rollback viewer probe");

    let mut denied_shared_tx = pool.begin().await.expect("shared mutation transaction");
    let denied = authorize_session_shared_mutation_tx(
        &mut denied_shared_tx,
        authorization(),
        &human(seed.viewer_user_id),
        seed.session_id,
    )
    .await
    .expect_err("Viewer cannot mutate shared Session metadata");
    assert!(matches!(denied, StoreError::Forbidden(_)));
    denied_shared_tx
        .rollback()
        .await
        .expect("rollback denied probe");

    let mut editor_tx = pool.begin().await.expect("editor transaction");
    authorize_session_shared_mutation_tx(
        &mut editor_tx,
        authorization(),
        &human(seed.editor_user_id),
        seed.session_id,
    )
    .await
    .expect("Editor mutates shared Session metadata");
    editor_tx.rollback().await.expect("rollback editor probe");

    authorize_agent_read(
        &pool,
        authorization(),
        &human(seed.viewer_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect("owner reads private Agent");
    let peer_denied = authorize_agent_read(
        &pool,
        authorization(),
        &human(seed.editor_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect_err("lab peer cannot read another user's Agent");
    assert!(matches!(
        peer_denied,
        StoreError::NotFound {
            entity: "Agent",
            ..
        }
    ));

    let archive_operation_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        archive_operation_id,
    )
    .execute(&pool)
    .await
    .expect("archive Session");
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.viewer_agent_id,
    )
    .execute(&pool)
    .await
    .expect("end Agent");

    let archived_read = authorize_session_read(
        &pool,
        authorization(),
        &human(seed.viewer_user_id),
        seed.session_id,
    )
    .await
    .expect_err("archived Session is not readable");
    assert!(matches!(
        archived_read,
        StoreError::NotFound {
            entity: "Session",
            ..
        }
    ));
    let ended_read = authorize_agent_read(
        &pool,
        authorization(),
        &human(seed.viewer_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect_err("ended Agent is not readable");
    assert!(matches!(
        ended_read,
        StoreError::NotFound {
            entity: "Agent",
            ..
        }
    ));
    authorize_agent_historical_read(
        &pool,
        authorization(),
        &human(seed.viewer_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect("owner can resolve a durable receipt after Agent and Session end");
    let peer_history = authorize_agent_historical_read(
        &pool,
        authorization(),
        &human(seed.editor_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect_err("lab peer cannot resolve another user's durable receipt");
    assert!(matches!(
        peer_history,
        StoreError::NotFound {
            entity: "Agent",
            ..
        }
    ));

    let mut replay_tx = pool.begin().await.expect("replay transaction");
    authorize_session_private_mutation_tx(
        &mut replay_tx,
        authorization(),
        &human(seed.viewer_user_id),
        seed.session_id,
    )
    .await
    .expect("archived Session geometry remains authorizable for replay");
    authorize_agent_mutation_tx(
        &mut replay_tx,
        authorization(),
        &human(seed.viewer_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect("ended Agent geometry remains authorizable for replay");
    replay_tx.rollback().await.expect("rollback replay probe");

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id,
    )
    .execute(&pool)
    .await
    .expect("remove Viewer membership");
    let mut former_member_tx = pool.begin().await.expect("former member transaction");
    let former_member = authorize_agent_mutation_tx(
        &mut former_member_tx,
        authorization(),
        &human(seed.viewer_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect_err("private ownership does not replace current lab membership");
    assert!(matches!(former_member, StoreError::Forbidden(_)));
    former_member_tx
        .rollback()
        .await
        .expect("rollback former member probe");
    let former_member_history = authorize_agent_historical_read(
        &pool,
        authorization(),
        &human(seed.viewer_user_id),
        seed.viewer_agent_id,
    )
    .await
    .expect_err("durable ownership does not replace current lab membership");
    assert!(matches!(former_member_history, StoreError::Forbidden(_)));
}

#[tokio::test]
async fn action_attempt_authority_is_lab_scoped_revocable_and_retry_idempotent() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let controller_node_id = "controller";
    let action_run = seed_action_run(
        &pool,
        &seed,
        1,
        Some(seed.session_id),
        Some(seed.viewer_agent_id),
    )
    .await;
    let first_attempt = seed_action_attempt(
        &pool,
        &action_run,
        controller_node_id,
        1,
        "controller-first",
    )
    .await;
    let first_principal = action(first_attempt.clone());

    let origin_session =
        authorize_session_read(&pool, authorization(), &first_principal, seed.session_id)
            .await
            .expect("exact launch Session is action-readable");
    assert_eq!(
        origin_session.authority.principal_user_id,
        seed.viewer_user_id
    );
    assert_eq!(
        origin_session
            .authority
            .controller
            .as_ref()
            .expect("action controller")
            .run_id(),
        action_run.run_id
    );
    authorize_agent_read(
        &pool,
        authorization(),
        &first_principal,
        seed.viewer_agent_id,
    )
    .await
    .expect("exact launch Agent is action-readable");

    let (controlled_session_id, controlled_agent_id) =
        create_action_controlled_session_agent(&pool, &seed, &first_principal, "controller").await;
    authorize_session_read(
        &pool,
        authorization(),
        &first_principal,
        controlled_session_id,
    )
    .await
    .expect("exact controller-created Session is action-readable");
    authorize_agent_read(
        &pool,
        authorization(),
        &first_principal,
        controlled_agent_id,
    )
    .await
    .expect("exact controller-created Agent is action-readable");
    let peer_read = authorize_agent_read(
        &pool,
        authorization(),
        &human(seed.editor_user_id),
        controlled_agent_id,
    )
    .await
    .expect("lab peer with Run visibility reads controller-created Agent");
    assert_eq!(peer_read.authority.principal_user_id, seed.editor_user_id);
    let mut peer_mutation_tx = pool.begin().await.expect("peer mutation transaction");
    let peer_mutation = authorize_agent_mutation_tx(
        &mut peer_mutation_tx,
        authorization(),
        &human(seed.editor_user_id),
        controlled_agent_id,
    )
    .await
    .expect_err("lab peer cannot mutate controller-created Agent");
    assert!(matches!(
        peer_mutation,
        StoreError::NotFound {
            entity: "Agent",
            ..
        }
    ));
    peer_mutation_tx
        .rollback()
        .await
        .expect("rollback peer mutation probe");
    let controlled_session = sqlx::query!(
        "SELECT controller_run_id, controller_node_id \
         FROM athena_sessions WHERE id = $1",
        controlled_session_id,
    )
    .fetch_one(&pool)
    .await
    .expect("controlled Session provenance");
    assert_eq!(
        controlled_session.controller_run_id,
        Some(action_run.run_id)
    );
    assert_eq!(
        controlled_session.controller_node_id.as_deref(),
        Some(controller_node_id)
    );
    let controlled_agent = sqlx::query!(
        "SELECT user_id, visible, controller_run_id, controller_node_id \
         FROM session_transcripts WHERE id = $1",
        controlled_agent_id,
    )
    .fetch_one(&pool)
    .await
    .expect("controlled Agent provenance");
    assert_eq!(controlled_agent.user_id, seed.viewer_user_id);
    assert!(!controlled_agent.visible);
    assert_eq!(controlled_agent.controller_run_id, Some(action_run.run_id));
    assert_eq!(
        controlled_agent.controller_node_id.as_deref(),
        Some(controller_node_id)
    );

    let sibling_attempt =
        seed_action_attempt(&pool, &action_run, "sibling", 1, "sibling-first").await;
    let sibling_principal = action(sibling_attempt);
    let (sibling_session_id, sibling_agent_id) =
        create_action_controlled_session_agent(&pool, &seed, &sibling_principal, "sibling").await;
    authorize_session_read(&pool, authorization(), &first_principal, sibling_session_id)
        .await
        .expect("a current controller can read another controller's session in its lab");
    authorize_agent_read(&pool, authorization(), &first_principal, sibling_agent_id)
        .await
        .expect("a current controller can read another controller's agent in its lab");

    let other_run = seed_action_run(&pool, &seed, 2, None, None).await;
    let other_attempt =
        seed_action_attempt(&pool, &other_run, controller_node_id, 1, "other-run").await;
    let other_principal = action(other_attempt);
    let (other_session_id, other_agent_id) =
        create_action_controlled_session_agent(&pool, &seed, &other_principal, "other-run").await;
    authorize_session_read(&pool, authorization(), &first_principal, other_session_id)
        .await
        .expect("a current controller can read another controller's session in its lab");
    authorize_agent_read(&pool, authorization(), &first_principal, other_agent_id)
        .await
        .expect("a current controller can read another controller's agent in its lab");

    let mut wrong_capability = first_attempt.clone();
    wrong_capability.identity.capability =
        ActionAttemptCapability::new("wrong-session-api-action-token").expect("wrong capability");
    let wrong_capability_denied = authorize_agent_read(
        &pool,
        authorization(),
        &action(wrong_capability),
        seed.viewer_agent_id,
    )
    .await
    .expect_err("opaque dispatch capability must match exactly");
    assert!(matches!(wrong_capability_denied, StoreError::Forbidden(_)));

    let idempotency_key = "send:from-action-across-attempt-retry";
    let request_digest = "c".repeat(64);
    let first_send = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.viewer_agent_id,
            principal: first_principal.clone(),
            idempotency_key: idempotency_key.to_string(),
            request_digest: request_digest.clone(),
            content: "  exact action-authored message  ".to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .expect("current action sends to its exact origin Agent");
    assert!(!first_send.idempotent_replay);
    assert_eq!(
        first_send.submission_origin,
        Some(MessageSubmissionOrigin::Action {
            principal_user_id: seed.viewer_user_id,
            run_id: action_run.run_id,
            node_id: controller_node_id.to_string(),
            execution_attempt_id: first_attempt.identity.execution_attempt_id,
        })
    );

    let durable_origin = sqlx::query!(
        "SELECT effective_principal_user_id, submission_origin_kind, submission_run_id, \
                submission_node_id, submission_execution_attempt_id \
         FROM session_directives WHERE id = $1",
        first_send.directive_id,
    )
    .fetch_one(&pool)
    .await
    .expect("durable action submission origin");
    assert_eq!(
        durable_origin.effective_principal_user_id,
        Some(seed.viewer_user_id)
    );
    assert_eq!(
        durable_origin.submission_origin_kind.as_deref(),
        Some("action")
    );
    assert_eq!(durable_origin.submission_run_id, Some(action_run.run_id));
    assert_eq!(
        durable_origin.submission_node_id.as_deref(),
        Some(controller_node_id)
    );
    assert_eq!(
        durable_origin.submission_execution_attempt_id,
        Some(first_attempt.identity.execution_attempt_id)
    );

    sqlx::query!(
        "UPDATE execution_attempts \
         SET status = 'failed', completed_at = now(), dispatch_id = NULL, \
             dispatch_token = NULL, lease_expires_at = NULL \
         WHERE id = $1",
        first_attempt.identity.execution_attempt_id,
    )
    .execute(&pool)
    .await
    .expect("terminalize first action attempt");
    let stale_denied = authorize_agent_read(
        &pool,
        authorization(),
        &first_principal,
        seed.viewer_agent_id,
    )
    .await
    .expect_err("terminal attempt capability is revoked");
    assert!(matches!(stale_denied, StoreError::Forbidden(_)));

    let retry_attempt = seed_action_attempt(
        &pool,
        &action_run,
        controller_node_id,
        2,
        "controller-retry",
    )
    .await;
    let retry_principal = action(retry_attempt.clone());
    let replay = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.viewer_agent_id,
            principal: retry_principal.clone(),
            idempotency_key: idempotency_key.to_string(),
            request_digest: request_digest.clone(),
            content: "  exact action-authored message  ".to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .expect("same controller command replays across attempt retry");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.directive_id, first_send.directive_id);
    assert_eq!(replay.event_id, first_send.event_id);
    assert_eq!(replay.transcript_item_id, first_send.transcript_item_id);
    assert_eq!(
        replay.submission_origin,
        Some(MessageSubmissionOrigin::Action {
            principal_user_id: seed.viewer_user_id,
            run_id: action_run.run_id,
            node_id: controller_node_id.to_string(),
            execution_attempt_id: first_attempt.identity.execution_attempt_id,
        }),
        "replay projects the originally accepted attempt, not the retrying attempt"
    );
    assert_ne!(
        retry_attempt.identity.execution_attempt_id,
        first_attempt.identity.execution_attempt_id
    );

    let changed_retry = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.viewer_agent_id,
            principal: retry_principal,
            idempotency_key: idempotency_key.to_string(),
            request_digest: "d".repeat(64),
            content: "changed action-authored message".to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .expect_err("same key with a changed request conflicts across attempt retry");
    assert!(matches!(changed_retry, StoreError::Conflict(_)));
    let accepted_message_count = sqlx::query_scalar!(
        "SELECT COUNT(*) FROM session_directives \
         WHERE transcript_id = $1 AND kind = 'user_message'",
        seed.viewer_agent_id,
    )
    .fetch_one(&pool)
    .await
    .expect("accepted message count");
    assert_eq!(accepted_message_count, Some(1));

    let response_denied = ingest_manual_response(
        &pool,
        authorization(),
        IngestManualResponse {
            session_id: seed.session_id,
            transcript_id: seed.viewer_agent_id,
            principal: action(retry_attempt),
            idempotency_key: "action-cannot-answer-agent-request".to_string(),
            request_digest: "e".repeat(64),
            response: SessionManualResponse::PermissionRequest {
                request_id: "human-interaction".to_string(),
                approved: true,
            },
        },
    )
    .await
    .expect_err("action attempts cannot answer human Agent requests");
    assert!(matches!(
        response_denied,
        StoreError::Forbidden(message)
            if message == "Only the human owner can respond to Agent requests"
    ));
}

#[tokio::test]
async fn action_session_agent_identities_are_run_node_scoped_and_attempt_stable() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.viewer_user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let controller_node_id = "controller";
    let session_key = "mutation-0123456789abcdefabcd-1";
    let agent_key = "mutation-fedcba9876543210abcd-1";
    let session_digest = "1".repeat(64);
    let agent_digest = "2".repeat(64);

    let action_run = seed_action_run(
        &pool,
        &seed,
        1,
        Some(seed.session_id),
        Some(seed.viewer_agent_id),
    )
    .await;
    let first_attempt =
        seed_action_attempt(&pool, &action_run, controller_node_id, 1, "identity-first").await;
    let first_principal = action(first_attempt.clone());

    let original_session_id = Uuid::new_v4();
    let original_session = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: first_principal.clone(),
            lab_id: seed.lab_id,
            session_id: original_session_id,
            title: "Original action Session".to_string(),
            visible: false,
            idempotency_key: session_key.to_string(),
            request_digest: session_digest.clone(),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("first attempt creates the Session");
    assert_eq!(original_session.session_id, original_session_id);
    assert!(!original_session.idempotent_replay);

    let original_agent = create_public_agent(
        &pool,
        authorization(),
        CreatePublicAgent {
            thinking: None,
            principal: first_principal.clone(),
            session_id: seed.session_id,
            model_route_id: Some(seed.model_route_id),
            approval_mode: Some(athena_core_control::AgentApprovalMode::Skip),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: agent_key.to_string(),
            request_digest: agent_digest.clone(),
        },
    )
    .await
    .expect("first attempt creates the Agent");
    assert!(!original_agent.idempotent_replay);

    sqlx::query!(
        "UPDATE execution_attempts \
         SET status = 'failed', completed_at = now(), dispatch_id = NULL, \
             dispatch_token = NULL, lease_expires_at = NULL \
         WHERE id = $1",
        first_attempt.identity.execution_attempt_id,
    )
    .execute(&pool)
    .await
    .expect("terminalize the original action attempt");

    let replacement_attempt = seed_action_attempt(
        &pool,
        &action_run,
        controller_node_id,
        2,
        "identity-replacement",
    )
    .await;
    let replacement_principal = action(replacement_attempt.clone());
    let losing_session_id = Uuid::new_v4();
    let replayed_session = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: replacement_principal.clone(),
            lab_id: seed.lab_id,
            session_id: losing_session_id,
            title: "Original action Session".to_string(),
            visible: false,
            idempotency_key: session_key.to_string(),
            request_digest: session_digest.clone(),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("replacement attempt replays the original Session");
    assert!(replayed_session.idempotent_replay);
    assert_eq!(replayed_session.session_id, original_session_id);
    assert_ne!(replayed_session.session_id, losing_session_id);

    let replayed_agent = create_public_agent(
        &pool,
        authorization(),
        CreatePublicAgent {
            thinking: None,
            principal: replacement_principal.clone(),
            session_id: seed.session_id,
            model_route_id: Some(seed.model_route_id),
            approval_mode: Some(athena_core_control::AgentApprovalMode::Skip),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: agent_key.to_string(),
            request_digest: agent_digest.clone(),
        },
    )
    .await
    .expect("replacement attempt replays the original Agent");
    assert!(replayed_agent.idempotent_replay);
    assert_eq!(replayed_agent.transcript.id, original_agent.transcript.id);

    let changed_session = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: replacement_principal.clone(),
            lab_id: seed.lab_id,
            session_id: Uuid::new_v4(),
            title: "Changed action Session".to_string(),
            visible: false,
            idempotency_key: session_key.to_string(),
            request_digest: "3".repeat(64),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect_err("replacement attempt cannot change the Session request at the same slot");
    assert!(matches!(
        changed_session,
        StoreError::Conflict(message) if message == IDEMPOTENCY_CONFLICT
    ));

    let changed_agent = create_public_agent(
        &pool,
        authorization(),
        CreatePublicAgent {
            thinking: None,
            principal: replacement_principal,
            session_id: seed.session_id,
            model_route_id: Some(seed.model_route_id),
            approval_mode: Some(athena_core_control::AgentApprovalMode::Ask),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: agent_key.to_string(),
            request_digest: "4".repeat(64),
        },
    )
    .await
    .expect_err("replacement attempt cannot change the Agent request at the same slot");
    assert!(matches!(
        changed_agent,
        StoreError::Conflict(message) if message == IDEMPOTENCY_CONFLICT
    ));

    let sibling_attempt =
        seed_action_attempt(&pool, &action_run, "sibling", 1, "identity-sibling").await;
    let sibling_principal = action(sibling_attempt);
    let sibling_session_id = Uuid::new_v4();
    let sibling_session = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: sibling_principal.clone(),
            lab_id: seed.lab_id,
            session_id: sibling_session_id,
            title: "Sibling-node action Session".to_string(),
            visible: false,
            idempotency_key: session_key.to_string(),
            request_digest: session_digest.clone(),
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("a sibling node independently uses the same raw Session key");
    assert!(!sibling_session.idempotent_replay);
    assert_eq!(sibling_session.session_id, sibling_session_id);
    assert_ne!(sibling_session.session_id, original_session_id);

    let sibling_agent = create_public_agent(
        &pool,
        authorization(),
        CreatePublicAgent {
            thinking: None,
            principal: sibling_principal,
            session_id: seed.session_id,
            model_route_id: Some(seed.model_route_id),
            approval_mode: Some(athena_core_control::AgentApprovalMode::Skip),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: agent_key.to_string(),
            request_digest: agent_digest.clone(),
        },
    )
    .await
    .expect("a sibling node independently uses the same raw Agent key");
    assert!(!sibling_agent.idempotent_replay);
    assert_ne!(sibling_agent.transcript.id, original_agent.transcript.id);

    let other_run = seed_action_run(
        &pool,
        &seed,
        2,
        Some(seed.session_id),
        Some(seed.viewer_agent_id),
    )
    .await;
    let other_attempt = seed_action_attempt(
        &pool,
        &other_run,
        controller_node_id,
        1,
        "identity-other-run",
    )
    .await;
    let other_principal = action(other_attempt);
    let other_session_id = Uuid::new_v4();
    let other_session = create_public_session(
        &pool,
        authorization(),
        CreatePublicSession {
            principal: other_principal.clone(),
            lab_id: seed.lab_id,
            session_id: other_session_id,
            title: "Other-Run action Session".to_string(),
            visible: false,
            idempotency_key: session_key.to_string(),
            request_digest: session_digest,
            authoring_compute_pool_id: None,
            attachments: Vec::new(),
        },
    )
    .await
    .expect("another Run independently uses the same raw Session key");
    assert!(!other_session.idempotent_replay);
    assert_eq!(other_session.session_id, other_session_id);
    assert_ne!(other_session.session_id, original_session_id);
    assert_ne!(other_session.session_id, sibling_session_id);

    let other_agent = create_public_agent(
        &pool,
        authorization(),
        CreatePublicAgent {
            thinking: None,
            principal: other_principal,
            session_id: seed.session_id,
            model_route_id: Some(seed.model_route_id),
            approval_mode: Some(athena_core_control::AgentApprovalMode::Skip),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: agent_key.to_string(),
            request_digest: agent_digest,
        },
    )
    .await
    .expect("another Run independently uses the same raw Agent key");
    assert!(!other_agent.idempotent_replay);
    assert_ne!(other_agent.transcript.id, original_agent.transcript.id);
    assert_ne!(other_agent.transcript.id, sibling_agent.transcript.id);

    assert_ne!(
        replacement_attempt.identity.execution_attempt_id,
        first_attempt.identity.execution_attempt_id,
        "replay stability must not depend on the execution-attempt identity"
    );
}
