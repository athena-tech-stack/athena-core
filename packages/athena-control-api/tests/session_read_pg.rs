//! Canonical lab-visible sessions with caller-private agents and attachments.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control::workflow_model::executable_test_support as xt;
use std::{collections::BTreeSet, time::Duration};

use athena_control_api::{
    auth::AuthConfig, runs_browser, session_api::SessionApplication, session_attachments,
    sessions_read,
};
use athena_core_control::{
    default_session_title, AttachmentSourceRevision, PublishedRefSelector,
    RunAttachmentSelectionFence, RunLaunchSource,
};
use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;
use athena_core_control_service::store::{
    PgCoreControlStore, PreparedRunAdmission, PreparedRunCreate,
};
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, CommandResult, EndpointCommand, EnsureMaterializationCommand,
    MaterializationResult,
};

use athena_runtime_plane_service::state::{EndpointCommandPersistenceAck, RuntimePlaneState};
use axum::{
    body::Body,
    http::{Method, Request, StatusCode},
    Router,
};
use prost::Message;
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tower::ServiceExt;
use uuid::Uuid;

fn decode_endpoint_command(bytes: &[u8]) -> EndpointCommand {
    EndpointCommand::decode(bytes).expect("decode typed endpoint command")
}

fn ensure_materialization(command: &EndpointCommand) -> &EnsureMaterializationCommand {
    match command.payload.as_ref() {
        Some(endpoint_command::Payload::EnsureMaterialization(ensure)) => ensure,
        _ => panic!("expected typed ensure-materialization command"),
    }
}

fn materialization_result(
    command: &EndpointCommand,
    ensure: &EnsureMaterializationCommand,
    materialized_path: &str,
) -> CommandResult {
    CommandResult {
        fence: None,
        command_id: command.command_id.clone(),
        result_id: Uuid::new_v4().to_string(),
        outcome: Some(command_result::Outcome::Materialization(
            MaterializationResult {
                materialization: ensure.materialization.clone(),
                materialized_path: materialized_path.to_owned(),
                head_sha: Some(ensure.commit_sha.clone()),
                is_dirty: false,
            },
        )),
    }
}

struct Seed {
    lab_id: Uuid,
    editor_user_id: Uuid,
    collaborator_user_id: Uuid,
    session_id: Uuid,
    editor_transcript_id: Uuid,
    collaborator_transcript_id: Uuid,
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
            .unwrap_or_else(|error| panic!("connect to ATHENA_TEST_DATABASE_URL: {error}")),
    )
}

async fn seed_shared_session(pool: &PgPool) -> Seed {
    let editor_user_id = Uuid::new_v4();
    let collaborator_user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let editor_transcript_id = Uuid::new_v4();
    let collaborator_transcript_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();

    for (user_id, label) in [
        (editor_user_id, "editor"),
        (collaborator_user_id, "collaborator"),
    ] {
        test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("shared-session-{label}-{unique}@example.test"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Shared sessions', $2)",
        team_id,
        format!("shared-sessions-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0) ON CONFLICT (team_id) DO NOTHING",
        Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
    for user_id in [editor_user_id, collaborator_user_id] {
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role) \
             VALUES ($1, $2, $3, 'member')",
            Uuid::new_v4(),
            team_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed team member");
    }
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Shared sessions', $4, 'main')",
        lab_id,
        editor_user_id,
        team_id,
        format!("shared-sessions-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    let model_id = Uuid::new_v4();
    let inference_connection_id = Uuid::new_v4();
    let model_route_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, $3, $3, 'test', 100000, 90000, true, 0)",
        model_id,
        team_id,
        format!("shared-sessions-{model_id}"),
    )
    .execute(pool)
    .await
    .expect("seed model");
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, is_active) \
         VALUES ($1, 'team', $2, $3, 'https://inference.test/v1', 'none', 'none', true)",
        inference_connection_id,
        team_id,
        format!("shared-sessions-{inference_connection_id}"),
    )
    .execute(pool)
    .await
    .expect("seed inference connection");
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, is_active, sort_order) \
         VALUES ($1, $2, $3, 'anthropic_messages', true, 0)",
        model_route_id,
        model_id,
        inference_connection_id,
    )
    .execute(pool)
    .await
    .expect("seed model route");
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
             (id, lab_id, created_by_user_id, title, visible, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'shared work', true, 0, 0, 0, 0)",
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
            user_id,
        )
        .execute(pool)
        .await
        .expect("seed actor session state");
    }
    for (transcript_id, user_id, approval_mode, starter_preview) in [
        (
            editor_transcript_id,
            editor_user_id,
            "skip",
            "editor private agent",
        ),
        (
            collaborator_transcript_id,
            collaborator_user_id,
            "ask",
            "collaborator private agent",
        ),
    ] {
        sqlx::query!(
            "INSERT INTO session_transcripts \
                 (id, session_id, user_id, visible, lifecycle_generation, ordinal, \
                  model_route_id, approval_mode, starter_preview, status, \
                  pending_directive_count) \
             VALUES ($1, $2, $3, true, 1, 1, \
                     $4, \
                     $5, $6, 'idle', 0)",
            transcript_id,
            session_id,
            user_id,
            model_route_id,
            approval_mode,
            starter_preview
        )
        .execute(pool)
        .await
        .expect("seed private transcript");
    }

    Seed {
        lab_id,
        editor_user_id,
        collaborator_user_id,
        session_id,
        editor_transcript_id,
        collaborator_transcript_id,
    }
}

fn workspace_canonical_ref(workspace_id: Uuid) -> String {
    format!("https://example.test/shared-session-{workspace_id}.git")
}

async fn seed_workspace(pool: &PgPool, seed: &Seed, published_head: Option<&str>) -> Uuid {
    let workspace_id = Uuid::new_v4();
    let repo_url = workspace_canonical_ref(workspace_id);
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'Shared session repo', $3)",
        workspace_id,
        seed.lab_id,
        &repo_url
    )
    .execute(pool)
    .await
    .expect("seed workspace");
    if let Some(published_head) = published_head {
        sqlx::query!(
            "INSERT INTO published_branch_heads \
                 (id, lab_id, repo_id, branch_name, commit_sha) \
             VALUES ($1, $2, $3, 'main', $4)",
            Uuid::new_v4(),
            seed.lab_id,
            athena_core_control::normalize_repo_identity(&repo_url),
            published_head
        )
        .execute(pool)
        .await
        .expect("seed published branch head");
        sqlx::query!(
            "INSERT INTO published_snapshots \
                 (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
             VALUES ($1, $2, $3, $4, '{}'::jsonb, '{}'::jsonb, '[]'::jsonb)",
            Uuid::new_v4(),
            seed.lab_id,
            athena_core_control::normalize_repo_identity(&repo_url),
            published_head
        )
        .execute(pool)
        .await
        .expect("seed published snapshot");
    }
    workspace_id
}

struct AttachedWorkspace {
    workspace_id: Uuid,
    attachment_id: Uuid,
    selected_context_id: Uuid,
    repo_id: String,
}

async fn attach_workspace_to_seed_session(
    pool: &PgPool,
    seed: &Seed,
    owner_user_id: Uuid,
    workspace_id: Uuid,
) -> AttachedWorkspace {
    let repo_url: String = sqlx::query_scalar!(
        "SELECT repo_url AS \"repo_url!\" FROM workspaces WHERE id = $1",
        workspace_id
    )
    .fetch_one(pool)
    .await
    .expect("read seeded repository URL");
    let repo_id = athena_core_control::normalize_repo_identity(&repo_url);
    let selected_context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $5, 'main', 'main')",
        selected_context_id,
        seed.lab_id,
        workspace_id,
        &repo_id,
        &repo_url
    )
    .execute(pool)
    .await
    .expect("seed selected authoring context");
    sqlx::query!(
        "INSERT INTO authoring_context_verification_states \
             (id, authoring_context_id) VALUES ($1, $2)",
        Uuid::new_v4(),
        selected_context_id
    )
    .execute(pool)
    .await
    .expect("seed selected context verification");
    let attachment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        attachment_id,
        seed.session_id,
        owner_user_id,
        workspace_id,
        selected_context_id
    )
    .execute(pool)
    .await
    .expect("seed session attachment");
    AttachedWorkspace {
        workspace_id,
        attachment_id,
        selected_context_id,
        repo_id,
    }
}

async fn seed_personal_authoring_pool(pool: &PgPool, seed: &Seed, name: &str) -> Uuid {
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, $4, '{}'::jsonb)",
        compute_pool_id,
        seed.lab_id,
        seed.editor_user_id,
        name
    )
    .execute(pool)
    .await
    .expect("seed personal authoring pool");
    compute_pool_id
}

async fn seed_connected_authoring_endpoint(
    pool: &PgPool,
    seed: &Seed,
    compute_pool_id: Uuid,
    workspace_id: Uuid,
    generation: i64,
    label: &str,
) -> Uuid {
    let compute_endpoint_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, connected_at, \
              last_heartbeat_at, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, $6, 'connected', \
                 '{}'::jsonb, now(), now(), $7, $8, now() + interval '10 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        seed.editor_user_id,
        format!("session-read-{label}-{compute_endpoint_id}"),
        Uuid::new_v4(),
        label,
        Uuid::new_v4(),
        generation
    )
    .execute(pool)
    .await
    .expect("seed connected authoring endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, $4, 'origin')",
        Uuid::new_v4(),
        compute_endpoint_id,
        workspace_id,
        format!("/repos/{label}")
    )
    .execute(pool)
    .await
    .expect("seed authoring endpoint repository mount");
    compute_endpoint_id
}

fn router(pool: &PgPool) -> Router {
    router_with_runtime(pool, RuntimePlaneState::default())
}

fn router_with_runtime(pool: &PgPool, runtime: RuntimePlaneState) -> Router {
    router_with_runtime_and_waiters(
        pool,
        runtime,
        athena_control_api::endpoint_transport::new_response_waiters(),
    )
}

fn router_with_runtime_and_waiters(
    pool: &PgPool,
    runtime: RuntimePlaneState,
    waiters: athena_control_api::endpoint_transport::EndpointResponseWaiters,
) -> Router {
    let store = PgCoreControlStore::new(pool.clone());
    let auth = AuthConfig::default();
    let gateway =
        athena_control_api::runtime::RuntimeWorkerGateway::new(None, Duration::from_secs(5));
    let application = SessionApplication::new(
        store.clone(),
        runtime.clone(),
        gateway.clone(),
        None,
        Default::default(),
        waiters.clone(),
        auth.secret_key.clone(),
        1,
    );
    sessions_read::routes(store, auth, gateway, runtime, waiters, application)
}

fn prepare_router(pool: &PgPool, runtime: RuntimePlaneState) -> Router {
    prepare_router_with_waiters(
        pool,
        runtime,
        athena_control_api::endpoint_transport::new_response_waiters(),
    )
}

fn prepare_router_with_waiters(
    pool: &PgPool,
    runtime: RuntimePlaneState,
    waiters: athena_control_api::endpoint_transport::EndpointResponseWaiters,
) -> Router {
    session_attachments::command_routes(
        PgCoreControlStore::new(pool.clone()),
        AuthConfig::default(),
        runtime,
        waiters,
        athena_control_api::runtime::RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
    )
}

fn attachment_router(pool: &PgPool, runtime: RuntimePlaneState) -> Router {
    attachment_router_with_waiters(
        pool,
        runtime,
        athena_control_api::endpoint_transport::new_response_waiters(),
    )
}

fn attachment_router_with_waiters(
    pool: &PgPool,
    runtime: RuntimePlaneState,
    waiters: athena_control_api::endpoint_transport::EndpointResponseWaiters,
) -> Router {
    let store = PgCoreControlStore::new(pool.clone());
    let auth = AuthConfig::default();
    let application = SessionApplication::new(
        store.clone(),
        runtime.clone(),
        athena_control_api::runtime::RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        waiters.clone(),
        auth.secret_key.clone(),
        1,
    );
    session_attachments::routes(store, auth, runtime, waiters, application)
}

async fn request_json(
    router: &Router,
    method: Method,
    uri: String,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("Authorization", format!("Bearer {token}"));
    let body = match body {
        Some(body) => {
            request = request.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&body).expect("encode request body"))
        }
        None => Body::empty(),
    };
    let response = router
        .clone()
        .oneshot(request.body(body).expect("build request"))
        .await
        .expect("route response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn historical_run_inspection_never_dereferences_its_private_source_attachment() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "historical-private-attachment-run-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let published_commit = "a".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&published_commit)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    sqlx::query!(
        "UPDATE authoring_contexts SET seed_branch_name = 'release/seed' WHERE id = $1",
        attached.selected_context_id
    )
    .execute(&pool)
    .await
    .expect("seed the source branch creation fact");
    let repo_url: String = sqlx::query_scalar!(
        "SELECT repo_url AS \"repo_url!\" FROM workspaces WHERE id = $1",
        workspace_id
    )
    .fetch_one(&pool)
    .await
    .expect("read run source repository URL");
    let launch_source = RunLaunchSource::Attachment {
        attachment_id: attached.attachment_id,
        workspace_id: attached.workspace_id,
        authoring_context_id: attached.selected_context_id,
        repo_id: attached.repo_id.clone(),
        repo_url: repo_url.clone(),
        branch_name: "main".to_string(),
        revision: AttachmentSourceRevision::Published {
            commit_sha: published_commit.clone(),
        },
    };
    let expected_launch_source =
        serde_json::to_value(&launch_source).expect("serialize expected launch source");
    let store = PgCoreControlStore::new(pool.clone());
    let created = store
        .create_prepared_run(
            &format!("historical-private-attachment-run-{}", Uuid::new_v4()),
            PreparedRunCreate {
                lab_id: seed.lab_id,
                experiment_id: None,
                principal_user_id: seed.editor_user_id,
                principal_credential_id: None,
                authority: athena_core_control::AgentAuthority::Owner,
                launch_source,
                root_selection_fence: Some(RunAttachmentSelectionFence {
                    attachment_id: attached.attachment_id,
                    selected_authoring_context_id: attached.selected_context_id,
                    selection_version: 1,
                }),
                name: Some("historical private attachment run".to_string()),
                workflow_key: "tests.historical_private_attachment".to_string(),
                launch_session_id: Some(seed.session_id),
                launch_transcript_id: Some(seed.editor_transcript_id),
                wake_transcript_seed: None,
                admission: PreparedRunAdmission {
                    max_concurrent_runs_for_team: i64::MAX,
                    storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX)
                        .expect("unbounded test storage policy"),
                },
                compiled_plan: {
                    let mut plan = xt::workflow(std::collections::BTreeMap::new());
                    plan.root_code_ref = serde_json::from_value(serde_json::json!({
                        "repo_url": repo_url,
                        "commit_sha": published_commit,
                    }))
                    .unwrap();
                    plan.root_code_ref = athena_core_control::cross_repo::CodeRef::try_new(
                        &plan.root_code_ref.repo_url,
                        &plan.root_code_ref.commit_sha,
                    )
                    .unwrap();
                    plan
                },
                gates: Vec::new(),
                initial_attempts: Vec::new(),
                launch_command: None,
            },
        )
        .await
        .expect("admit run from private attachment");
    let run_id = created.run_id;

    let alternate_context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $5, 'feature/later', 'feature/later')",
        alternate_context_id,
        seed.lab_id,
        workspace_id,
        &attached.repo_id,
        &repo_url
    )
    .execute(&pool)
    .await
    .expect("seed later private selection");
    sqlx::query!(
        "UPDATE session_attachments \
         SET selected_authoring_context_id = $2, version = version + 1, updated_at = now() \
         WHERE id = $1 AND user_id = $3",
        attached.attachment_id,
        alternate_context_id,
        seed.editor_user_id
    )
    .execute(&pool)
    .await
    .expect("change private source attachment after admission");

    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let (collaborator_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("collaborator token");
    let run_router = runs_browser::read_routes(store, auth, RuntimePlaneState::default());
    let inspect_router = runs_browser::inspect_routes(
        PgCoreControlStore::new(pool.clone()),
        AuthConfig::default(),
        RuntimePlaneState::default(),
    );
    let run_uri = format!("/api/v1/runs/{run_id}");
    let inspect_uri = format!("/api/v1/runs/{run_id}/inspect");

    for token in [&editor_token, &collaborator_token] {
        let (status, run) =
            request_json(&run_router, Method::GET, run_uri.clone(), token, None).await;
        assert_eq!(status, StatusCode::OK, "{run}");
        assert_eq!(run["launch_source"], expected_launch_source);
        assert!(run.get("discovery_target").is_none(), "{run}");
        let (status, inspected) = request_json(
            &inspect_router,
            Method::GET,
            inspect_uri.clone(),
            token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{inspected}");
        assert_eq!(inspected["source_branch_seed_name"], "release/seed");
    }

    athena_core_control_service::store::session_attachments::delete_session_attachment(
        &pool,
        &Default::default(),
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.editor_user_id,
        },
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        attached.attachment_id,
        "delete-historical-run-source",
    )
    .await
    .expect("delete private source attachment after admission");

    for token in [&editor_token, &collaborator_token] {
        let (status, run) =
            request_json(&run_router, Method::GET, run_uri.clone(), token, None).await;
        assert_eq!(status, StatusCode::OK, "{run}");
        assert_eq!(run["launch_source"], expected_launch_source);
        assert!(run.get("discovery_target").is_none(), "{run}");
        let (status, inspected) = request_json(
            &inspect_router,
            Method::GET,
            inspect_uri.clone(),
            token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{inspected}");
        assert_eq!(inspected["source_branch_seed_name"], "release/seed");
    }
}

#[tokio::test]
async fn run_session_links_preserve_shared_session_and_private_agent_boundaries() {
    let Some(pool) = connect().await else { return };
    let seed = seed_shared_session(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let repo_url = format!(
        "https://example.test/run-session-links-{}.git",
        Uuid::new_v4()
    );
    let commit_sha = "c".repeat(40);
    let created = store
        .create_prepared_run(
            &format!("run-session-links-{}", Uuid::new_v4()),
            PreparedRunCreate {
                lab_id: seed.lab_id,
                experiment_id: None,
                principal_user_id: seed.editor_user_id,
                principal_credential_id: None,
                authority: athena_core_control::AgentAuthority::Owner,
                launch_source: RunLaunchSource::PublishedRef {
                    repo_id: athena_core_control::normalize_repo_identity(&repo_url),
                    repo_url: repo_url.clone(),
                    requested_ref: PublishedRefSelector::Commit {
                        commit_sha: commit_sha.clone(),
                    },
                    commit_sha: commit_sha.clone(),
                },
                root_selection_fence: None,
                name: Some("Run session links".to_string()),
                workflow_key: "tests.run_session_links".to_string(),
                launch_session_id: Some(seed.session_id),
                launch_transcript_id: Some(seed.editor_transcript_id),
                wake_transcript_seed: None,
                admission: PreparedRunAdmission {
                    max_concurrent_runs_for_team: i64::MAX,
                    storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX)
                        .expect("unbounded test storage policy"),
                },
                compiled_plan: {
                    let mut plan = xt::workflow(std::collections::BTreeMap::new());
                    plan.root_code_ref = serde_json::from_value(serde_json::json!({
                        "repo_url": repo_url,
                        "commit_sha": commit_sha,
                    }))
                    .unwrap();
                    plan.root_code_ref = athena_core_control::cross_repo::CodeRef::try_new(
                        &plan.root_code_ref.repo_url,
                        &plan.root_code_ref.commit_sha,
                    )
                    .unwrap();
                    plan
                },
                gates: Vec::new(),
                initial_attempts: Vec::new(),
                launch_command: None,
            },
        )
        .await
        .expect("create Run with exact launch surface");
    let run_id = created.run_id;

    sqlx::query!(
        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.editor_user_id
    )
    .execute(&pool)
    .await
    .expect("limit Run principal to Viewer admission");

    let active_session_id = Uuid::new_v4();
    let archived_session_id = Uuid::new_v4();
    let wrong_node_session_id = Uuid::new_v4();
    let archive_operation_id = Uuid::new_v4();
    let node_id = "candidate-node";
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, visible, controller_run_id, controller_node_id, \
              title, archived_at, archive_operation_id, lifecycle_generation, input_tokens, \
              output_tokens, total_turns, total_cost_microusd) \
         VALUES \
             ($1, $4, $5, false, $6, $7, 'active unlisted candidate', NULL, NULL, 1, 0, 0, 0, 0), \
             ($2, $4, $5, false, $6, $7, 'archived candidate', now(), $8, 2, 0, 0, 0, 0), \
             ($3, $4, $5, false, $6, 'different-node', 'different node', NULL, NULL, 1, 0, 0, 0, 0)",
        active_session_id,
        archived_session_id,
        wrong_node_session_id,
        seed.lab_id,
        seed.editor_user_id,
        run_id,
        node_id,
        archive_operation_id,
    )
    .execute(&pool)
    .await
    .expect("seed exact, archived, and nonmatching controller Sessions");

    let ordinary_agent_id = Uuid::new_v4();
    let controller_agent_id = Uuid::new_v4();
    let ended_controller_agent_id = Uuid::new_v4();
    let unrelated_controller_agent_id = Uuid::new_v4();
    let peer_agent_id = Uuid::new_v4();
    let unrelated_controller_run_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, visible, controller_run_id, controller_node_id, \
              lifecycle_generation, ordinal, model_route_id, approval_mode, starter_preview, \
              status, pending_directive_count, ended_at) \
         VALUES \
             ($1, $6, $7, true, NULL, NULL, 1, 1, \
              (SELECT id FROM model_routes ORDER BY sort_order, id LIMIT 1), 'skip', \
              'ordinary manual agent', 'idle', 0, NULL), \
             ($2, $6, $7, false, $9, $10, 1, 2, \
              (SELECT id FROM model_routes ORDER BY sort_order, id LIMIT 1), 'skip', \
              'active controller agent', 'idle', 0, NULL), \
             ($3, $6, $7, false, $9, $10, 1, 3, \
              (SELECT id FROM model_routes ORDER BY sort_order, id LIMIT 1), 'skip', \
              'ended controller agent', 'idle', 0, now()), \
             ($4, $6, $7, false, $11, 'gate-wake-node', 1, 4, \
              (SELECT id FROM model_routes ORDER BY sort_order, id LIMIT 1), 'skip', \
              'unrelated controller agent', 'idle', 0, NULL), \
             ($5, $6, $8, true, NULL, NULL, 1, 1, \
              (SELECT id FROM model_routes ORDER BY sort_order, id LIMIT 1), 'ask', \
              'peer private agent', 'idle', 0, NULL)",
        ordinary_agent_id,
        controller_agent_id,
        ended_controller_agent_id,
        unrelated_controller_agent_id,
        peer_agent_id,
        active_session_id,
        seed.editor_user_id,
        seed.collaborator_user_id,
        run_id,
        node_id,
        unrelated_controller_run_id,
    )
    .execute(&pool)
    .await
    .expect("seed ordinary, controller, ended, and peer-private Agents");

    let auth = AuthConfig::default();
    let (principal_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("Run principal token");
    let (peer_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("lab peer token");
    let run_router = runs_browser::read_routes(store, auth, RuntimePlaneState::default());
    let node_sessions_uri = format!("/api/runs/{run_id}/node-sessions?node_id={node_id}");

    let (status, related) = request_json(
        &run_router,
        Method::GET,
        node_sessions_uri.clone(),
        &principal_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{related}");
    assert_eq!(related["sessions"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        related["sessions"][0]["id"],
        json!(active_session_id.to_string())
    );
    assert_eq!(related["sessions"][0]["agent_count"], json!(2));
    assert_eq!(
        related["sessions"][0]["agents"][0]["id"],
        json!(controller_agent_id.to_string())
    );
    assert_eq!(
        related["sessions"][0]["agents"][1]["id"],
        json!(ended_controller_agent_id.to_string())
    );
    assert_eq!(related["sessions"][0]["agents"][0]["is_open"], json!(true));
    assert_eq!(related["sessions"][0]["agents"][1]["is_open"], json!(false));
    assert!(!related.to_string().contains(&peer_agent_id.to_string()));
    assert!(!related.to_string().contains(&ordinary_agent_id.to_string()));
    assert!(!related
        .to_string()
        .contains(&unrelated_controller_agent_id.to_string()));
    assert!(!related
        .to_string()
        .contains(&archived_session_id.to_string()));
    assert!(!related
        .to_string()
        .contains(&wrong_node_session_id.to_string()));
    assert!(related["sessions"][0].get("controller_run_id").is_none());
    assert!(related["sessions"][0]["agents"][1]
        .get("controller_node_id")
        .is_none());

    let (status, peer_related) = request_json(
        &run_router,
        Method::GET,
        node_sessions_uri,
        &peer_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{peer_related}");
    assert_eq!(peer_related, related);
    assert!(!peer_related
        .to_string()
        .contains(&ordinary_agent_id.to_string()));
    assert!(!peer_related
        .to_string()
        .contains(&peer_agent_id.to_string()));

    let launch_surface_uri = format!("/api/runs/{run_id}/launch-surface");
    let (status, principal_surface) = request_json(
        &run_router,
        Method::GET,
        launch_surface_uri.clone(),
        &principal_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{principal_surface}");
    assert_eq!(
        principal_surface,
        json!({
            "session_id": seed.session_id.to_string(),
            "agent_id": seed.editor_transcript_id.to_string(),
        })
    );

    let (status, peer_surface) = request_json(
        &run_router,
        Method::GET,
        launch_surface_uri.clone(),
        &peer_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{peer_surface}");
    assert_eq!(
        peer_surface,
        json!({
            "session_id": seed.session_id.to_string(),
            "agent_id": null,
        })
    );

    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive the Run launch Session");
    let (status, archived_surface) = request_json(
        &run_router,
        Method::GET,
        launch_surface_uri,
        &principal_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_surface}");
    assert_eq!(archived_surface, json!(null));
}

#[tokio::test]
async fn explicit_attachment_commands_preserve_repeated_workspaces_and_allow_an_empty_session() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-membership-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' \
         WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.collaborator_user_id
    )
    .execute(&pool)
    .await
    .expect("grant collaborator attachment mutation access");
    let workspace_id = seed_workspace(&pool, &seed, None).await;
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let (collaborator_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("collaborator token");
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.collaborator_transcript_id
    )
    .execute(&pool)
    .await
    .expect("activate another user's transcript");
    let router = attachment_router(&pool, RuntimePlaneState::default());
    let append_operation_id = " browser append / exact key ";
    let append_request = json!({
        "idempotency_key": append_operation_id,
        "repos": [
            {
                "canonical_ref": workspace_canonical_ref(workspace_id),
                "branch_name": "main",
            },
            {
                "canonical_ref": workspace_canonical_ref(workspace_id),
                "branch_name": "review",
            }
        ],
    });
    let attachments_uri = format!(
        "/api/labs/{}/sessions/{}/attachments",
        seed.lab_id, seed.session_id
    );
    let (append_status, appended) = request_json(
        &router,
        Method::POST,
        attachments_uri.clone(),
        &editor_token,
        Some(append_request.clone()),
    )
    .await;
    assert_eq!(append_status, StatusCode::OK, "{appended}");
    assert_eq!(appended["session"]["id"], seed.session_id.to_string());
    let (editor_list_status, editor_list) = request_json(
        &router,
        Method::GET,
        attachments_uri.clone(),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(editor_list_status, StatusCode::OK, "{editor_list}");
    assert_eq!(editor_list.as_array().map(Vec::len), Some(2));
    assert_eq!(editor_list[0]["position"], 0);
    assert_eq!(editor_list[1]["position"], 1);
    assert!(editor_list[0].get("user_id").is_none());
    let exact_key_persisted: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'add_public_session_repos') AS \"value!\"",
        append_operation_id
    )
    .fetch_one(&pool)
    .await
    .expect("check exact append operation identity");
    assert!(exact_key_persisted);
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'idle' WHERE id = $1",
        seed.collaborator_transcript_id
    )
    .execute(&pool)
    .await
    .expect("idle another user's transcript");
    let first_attachment_id = Uuid::parse_str(
        editor_list[0]["attachment_id"]
            .as_str()
            .expect("first attachment id"),
    )
    .expect("uuid");
    let second_attachment_id = Uuid::parse_str(
        editor_list[1]["attachment_id"]
            .as_str()
            .expect("second attachment id"),
    )
    .expect("uuid");

    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.editor_transcript_id
    )
    .execute(&pool)
    .await
    .expect("activate attachment owner's transcript");
    let (owner_busy_status, _) = request_json(
        &router,
        Method::DELETE,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}",
            seed.lab_id, seed.session_id, first_attachment_id
        ),
        &editor_token,
        Some(json!({"operation_id": Uuid::new_v4()})),
    )
    .await;
    assert_eq!(owner_busy_status, StatusCode::CONFLICT);
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'idle' WHERE id = $1",
        seed.editor_transcript_id
    )
    .execute(&pool)
    .await
    .expect("idle attachment owner's transcript");

    let (collaborator_list_status, collaborator_list) = request_json(
        &router,
        Method::GET,
        attachments_uri.clone(),
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(
        collaborator_list_status,
        StatusCode::OK,
        "{collaborator_list}"
    );
    assert_eq!(collaborator_list, json!([]));
    let (foreign_delete_status, _) = request_json(
        &router,
        Method::DELETE,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}",
            seed.lab_id, seed.session_id, first_attachment_id
        ),
        &collaborator_token,
        Some(json!({"operation_id": Uuid::new_v4()})),
    )
    .await;
    assert_eq!(foreign_delete_status, StatusCode::NOT_FOUND);

    sqlx::query!(
        "UPDATE workspaces SET repo_url = $2 WHERE id = $1",
        workspace_id,
        format!("https://example.test/moved-{workspace_id}.git")
    )
    .execute(&pool)
    .await
    .expect("move ambient workspace metadata before exact replay");
    let (replay_status, replayed) = request_json(
        &router,
        Method::POST,
        attachments_uri,
        &editor_token,
        Some(append_request),
    )
    .await;
    assert_eq!(replay_status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["session"]["id"], seed.session_id.to_string());
    let attachment_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_attachments \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("count replayed attachments");
    assert_eq!(attachment_count, 2);

    for attachment_id in [second_attachment_id, first_attachment_id] {
        let delete_operation_id = Uuid::new_v4();
        let delete_uri = format!(
            "/api/labs/{}/sessions/{}/attachments/{}",
            seed.lab_id, seed.session_id, attachment_id
        );
        let delete_request = json!({"operation_id": delete_operation_id});
        let (delete_status, deleted) = request_json(
            &router,
            Method::DELETE,
            delete_uri.clone(),
            &editor_token,
            Some(delete_request.clone()),
        )
        .await;
        assert_eq!(delete_status, StatusCode::OK, "{deleted}");
        assert_eq!(deleted["attachment_id"], attachment_id.to_string());
        assert_eq!(deleted["idempotent_replay"], false);

        let (replay_status, replayed) = request_json(
            &router,
            Method::DELETE,
            delete_uri,
            &editor_token,
            Some(delete_request),
        )
        .await;
        assert_eq!(replay_status, StatusCode::OK, "{replayed}");
        assert_eq!(replayed["idempotent_replay"], true);
    }

    let remaining: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_attachments WHERE session_id = $1",
        seed.session_id
    )
    .fetch_one(&pool)
    .await
    .expect("count remaining attachments");
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn duplicate_attachment_context_commands_fail_closed_without_partial_changes() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-duplicate-context-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let workspace_id = seed_workspace(&pool, &seed, None).await;
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = attachment_router(&pool, RuntimePlaneState::default());
    let attachments_uri = format!(
        "/api/labs/{}/sessions/{}/attachments",
        seed.lab_id, seed.session_id
    );
    let (initial_status, initial) = request_json(
        &router,
        Method::POST,
        attachments_uri.clone(),
        &editor_token,
        Some(json!({
            "idempotency_key": Uuid::new_v4(),
            "repos": [
                {
                    "canonical_ref": workspace_canonical_ref(workspace_id),
                    "branch_name": "main",
                },
                {
                    "canonical_ref": workspace_canonical_ref(workspace_id),
                    "branch_name": "review",
                }
            ],
        })),
    )
    .await;
    assert_eq!(initial_status, StatusCode::OK, "{initial}");
    assert_eq!(initial["session"]["id"], seed.session_id.to_string());
    let (initial_list_status, initial_list) = request_json(
        &router,
        Method::GET,
        attachments_uri.clone(),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(initial_list_status, StatusCode::OK, "{initial_list}");
    assert_eq!(initial_list.as_array().map(Vec::len), Some(2));
    let main_attachment_id = Uuid::parse_str(
        initial_list[0]["attachment_id"]
            .as_str()
            .expect("main attachment id"),
    )
    .expect("main attachment UUID");
    let review_attachment_id = Uuid::parse_str(
        initial_list[1]["attachment_id"]
            .as_str()
            .expect("review attachment id"),
    )
    .expect("review attachment UUID");
    let main_before: (Uuid, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        main_attachment_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read main selection before rejected commands");

    let duplicate_operation_id = Uuid::new_v4();
    let (duplicate_status, duplicate) = request_json(
        &router,
        Method::POST,
        attachments_uri.clone(),
        &editor_token,
        Some(json!({
            "idempotency_key": duplicate_operation_id,
            "repos": [
                {
                    "canonical_ref": workspace_canonical_ref(workspace_id),
                    "branch_name": "feature/atomic",
                },
                {
                    "canonical_ref": workspace_canonical_ref(workspace_id),
                    "branch_name": "main",
                }
            ],
        })),
    )
    .await;
    assert_eq!(duplicate_status, StatusCode::CONFLICT, "{duplicate}");
    assert_eq!(
        duplicate["failure"]["message"],
        "session already has an attachment for this repository branch"
    );

    let (list_status, after_duplicate) = request_json(
        &router,
        Method::GET,
        attachments_uri.clone(),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(list_status, StatusCode::OK, "{after_duplicate}");
    assert_eq!(after_duplicate.as_array().map(Vec::len), Some(2));
    assert_eq!(
        after_duplicate
            .as_array()
            .expect("attachment list")
            .iter()
            .map(|attachment| {
                attachment["attachment_id"]
                    .as_str()
                    .expect("listed attachment id")
                    .to_string()
            })
            .collect::<Vec<_>>(),
        vec![
            main_attachment_id.to_string(),
            review_attachment_id.to_string(),
        ]
    );

    let (retry_status, retried) = request_json(
        &router,
        Method::POST,
        attachments_uri.clone(),
        &editor_token,
        Some(json!({
            "idempotency_key": duplicate_operation_id,
            "repos": [{
                "canonical_ref": workspace_canonical_ref(workspace_id),
                "branch_name": "feature/atomic",
            }],
        })),
    )
    .await;
    assert_eq!(retry_status, StatusCode::OK, "{retried}");
    assert_eq!(retried["session"]["id"], seed.session_id.to_string());
    let (retry_list_status, retry_list) =
        request_json(&router, Method::GET, attachments_uri, &editor_token, None).await;
    assert_eq!(retry_list_status, StatusCode::OK, "{retry_list}");
    assert_eq!(retry_list.as_array().map(Vec::len), Some(3));

    let (selection_status, selection) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}/selection",
            seed.lab_id, seed.session_id, main_attachment_id
        ),
        &editor_token,
        Some(json!({
            "branch_name": "review",
            "expected_version": main_before.2,
        })),
    )
    .await;
    assert_eq!(selection_status, StatusCode::CONFLICT, "{selection}");
    assert_eq!(
        selection["failure"]["message"],
        "session already has an attachment for this repository branch"
    );
    let main_after: (Uuid, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        main_attachment_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read main selection after rejected branch switch");
    assert_eq!(main_after, main_before);
}

#[tokio::test]
async fn peers_share_session_metadata_and_controller_agent_reads_but_keep_ordinary_agents_private()
{
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-read-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let (collaborator_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("collaborator token");
    let runtime = RuntimePlaneState::default();
    let lab_subscriber_id = Uuid::new_v4();
    runtime
        .live_events
        .subscribe("lab-notifications", [seed.lab_id], lab_subscriber_id)
        .unwrap();
    let router = router_with_runtime(&pool, runtime.clone());
    let sessions_uri = format!("/api/v1/labs/{}/sessions", seed.lab_id);

    let hidden_session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, visible, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'linked hidden session', false, 0, 0, 0, 0)",
        hidden_session_id,
        seed.lab_id,
        seed.editor_user_id,
    )
    .execute(&pool)
    .await
    .expect("seed hidden Session");
    let controller_agent_id = Uuid::new_v4();
    let controller_run_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, visible, ordinal, model_route_id, approval_mode, \
              starter_preview, status, pending_directive_count, controller_run_id, \
              controller_node_id) \
         VALUES ($1, $2, $3, false, 2, \
                 (SELECT id FROM model_routes ORDER BY sort_order, id LIMIT 1), 'skip', \
                 'controller observer agent', 'idle', 0, $4, 'candidate-node')",
        controller_agent_id,
        seed.session_id,
        seed.editor_user_id,
        controller_run_id,
    )
    .execute(&pool)
    .await
    .expect("seed hidden controller Agent");

    let visible_workspace_id = seed_workspace(&pool, &seed, None).await;
    let visible_attachment =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, visible_workspace_id)
            .await;
    let hidden_seed = Seed {
        lab_id: seed.lab_id,
        editor_user_id: seed.editor_user_id,
        collaborator_user_id: seed.collaborator_user_id,
        session_id: hidden_session_id,
        editor_transcript_id: Uuid::new_v4(),
        collaborator_transcript_id: Uuid::new_v4(),
    };
    let hidden_workspace_id = seed_workspace(&pool, &hidden_seed, None).await;
    let hidden_attachment = attach_workspace_to_seed_session(
        &pool,
        &hidden_seed,
        seed.editor_user_id,
        hidden_workspace_id,
    )
    .await;

    let (editor_status, editor_sessions) = request_json(
        &router,
        Method::GET,
        sessions_uri.clone(),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(editor_status, StatusCode::OK);
    assert_eq!(editor_sessions.as_array().map(Vec::len), Some(1));
    assert_eq!(
        editor_sessions[0]["session"]["id"],
        seed.session_id.to_string()
    );
    assert_eq!(editor_sessions[0]["session"]["title"], "shared work");
    assert_eq!(
        editor_sessions[0]["createdByUserId"],
        seed.editor_user_id.to_string()
    );
    assert!(editor_sessions[0].get("approval_mode").is_none());
    assert_eq!(
        editor_sessions[0]["session"]["authoringComputePoolId"],
        Value::Null
    );
    assert_eq!(editor_sessions[0]["session"]["authoringPoolVersion"], 1);
    assert_eq!(
        editor_sessions[0]["openAgentId"],
        seed.editor_transcript_id.to_string()
    );

    let (collaborator_status, collaborator_sessions) = request_json(
        &router,
        Method::GET,
        sessions_uri,
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(collaborator_status, StatusCode::OK);
    assert_eq!(collaborator_sessions.as_array().map(Vec::len), Some(1));
    assert_eq!(
        collaborator_sessions[0]["session"]["id"],
        seed.session_id.to_string()
    );
    assert_eq!(collaborator_sessions[0]["session"]["title"], "shared work");
    assert_eq!(
        collaborator_sessions[0]["createdByUserId"],
        seed.editor_user_id.to_string()
    );
    assert!(collaborator_sessions[0].get("approval_mode").is_none());
    assert_eq!(
        collaborator_sessions[0]["session"]["authoringComputePoolId"],
        Value::Null
    );
    assert_eq!(
        collaborator_sessions[0]["session"]["authoringPoolVersion"],
        1
    );
    assert_eq!(
        collaborator_sessions[0]["openAgentId"],
        seed.collaborator_transcript_id.to_string()
    );

    let transcripts_uri = format!(
        "/api/v1/labs/{}/sessions/{}/agents",
        seed.lab_id, seed.session_id
    );
    let (_, editor_transcripts) = request_json(
        &router,
        Method::GET,
        transcripts_uri.clone(),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(editor_transcripts.as_array().map(Vec::len), Some(1));
    assert_eq!(
        editor_transcripts[0]["agent"]["id"],
        seed.editor_transcript_id.to_string()
    );
    assert_eq!(
        editor_transcripts[0]["agent"]["approvalMode"],
        "AGENT_APPROVAL_MODE_SKIP"
    );
    let (_, collaborator_transcripts) = request_json(
        &router,
        Method::GET,
        transcripts_uri,
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(collaborator_transcripts.as_array().map(Vec::len), Some(1));
    assert_eq!(
        collaborator_transcripts[0]["agent"]["id"],
        seed.collaborator_transcript_id.to_string()
    );
    assert_eq!(
        collaborator_transcripts[0]["agent"]["approvalMode"],
        "AGENT_APPROVAL_MODE_ASK"
    );

    let (hidden_session_status, hidden_session) = request_json(
        &router,
        Method::GET,
        format!("/api/v1/labs/{}/sessions/{hidden_session_id}", seed.lab_id),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(hidden_session_status, StatusCode::OK, "{hidden_session}");
    assert_eq!(
        hidden_session["session"]["id"],
        hidden_session_id.to_string()
    );

    let ordinary_agent_uri = format!(
        "/api/v1/labs/{}/sessions/{}/agents/{}",
        seed.lab_id, seed.session_id, seed.editor_transcript_id
    );
    let (ordinary_agent_status, ordinary_agent) = request_json(
        &router,
        Method::GET,
        ordinary_agent_uri.clone(),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(ordinary_agent_status, StatusCode::OK, "{ordinary_agent}");
    assert_eq!(
        ordinary_agent["agent"]["id"],
        seed.editor_transcript_id.to_string()
    );
    assert_eq!(
        ordinary_agent["agent"]["sessionId"],
        seed.session_id.to_string()
    );
    assert_eq!(ordinary_agent["starterPreview"], "editor private agent");

    let (peer_ordinary_agent_status, peer_ordinary_agent) = request_json(
        &router,
        Method::GET,
        ordinary_agent_uri,
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(
        peer_ordinary_agent_status,
        StatusCode::NOT_FOUND,
        "{peer_ordinary_agent}"
    );

    let controller_agent_uri = format!(
        "/api/v1/labs/{}/sessions/{}/agents/{controller_agent_id}",
        seed.lab_id, seed.session_id
    );
    let (peer_controller_agent_status, peer_controller_agent) = request_json(
        &router,
        Method::GET,
        controller_agent_uri.clone(),
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(
        peer_controller_agent_status,
        StatusCode::OK,
        "{peer_controller_agent}"
    );
    assert_eq!(
        peer_controller_agent["agent"]["id"],
        controller_agent_id.to_string()
    );
    assert_eq!(
        peer_controller_agent["starterPreview"],
        "controller observer agent"
    );

    let (peer_controller_queue_status, peer_controller_queue) = request_json(
        &router,
        Method::GET,
        format!(
            "/api/labs/{}/sessions/{}/agents/{controller_agent_id}/queue",
            seed.lab_id, seed.session_id
        ),
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(
        peer_controller_queue_status,
        StatusCode::OK,
        "{peer_controller_queue}"
    );

    let (peer_controller_mutation_status, peer_controller_mutation) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/agents/{controller_agent_id}/approval-mode",
            seed.lab_id, seed.session_id
        ),
        &collaborator_token,
        Some(json!({
            "idempotency_key": Uuid::new_v4().to_string(),
            "approval_mode": "ask",
        })),
    )
    .await;
    assert_eq!(
        peer_controller_mutation_status,
        StatusCode::NOT_FOUND,
        "{peer_controller_mutation}"
    );

    let (mismatched_agent_status, mismatched_agent) = request_json(
        &router,
        Method::GET,
        format!(
            "/api/v1/labs/{}/sessions/{hidden_session_id}/agents/{}",
            seed.lab_id, seed.editor_transcript_id
        ),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(
        mismatched_agent_status,
        StatusCode::NOT_FOUND,
        "{mismatched_agent}"
    );

    let (ordinary_agent_status, ordinary_agent_queue) = request_json(
        &router,
        Method::GET,
        format!(
            "/api/labs/{}/sessions/{}/agents/{}/queue",
            seed.lab_id, seed.session_id, seed.editor_transcript_id
        ),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(
        ordinary_agent_status,
        StatusCode::OK,
        "{ordinary_agent_queue}"
    );

    let (attachment_collection_status, attachment_collection) = request_json(
        &attachment_router(&pool, RuntimePlaneState::default()),
        Method::GET,
        format!("/api/labs/{}/session-attachments", seed.lab_id),
        &editor_token,
        None,
    )
    .await;
    assert_eq!(attachment_collection_status, StatusCode::OK);
    let attachment_collection = attachment_collection
        .as_array()
        .expect("lab attachment collection");
    assert_eq!(attachment_collection.len(), 1, "{attachment_collection:?}");
    assert_eq!(
        attachment_collection[0]["attachment_id"],
        visible_attachment.attachment_id.to_string()
    );
    assert_eq!(
        attachment_collection[0]["session_id"],
        seed.session_id.to_string()
    );
    assert_eq!(attachment_collection[0]["session_status"], "idle");
    assert!(attachment_collection.iter().all(|entry| {
        entry["attachment_id"] != hidden_attachment.attachment_id.to_string()
            && entry["session_id"] != hidden_session_id.to_string()
    }));

    let (hidden_archive_status, hidden_archive) = request_json(
        &prepare_router(&pool, runtime.clone()),
        Method::DELETE,
        format!("/api/labs/{}/sessions/{hidden_session_id}", seed.lab_id),
        &editor_token,
        Some(json!({"operation_id": Uuid::new_v4()})),
    )
    .await;
    assert_eq!(hidden_archive_status, StatusCode::OK, "{hidden_archive}");
    assert!(runtime
        .live_events
        .next("lab-notifications", lab_subscriber_id)
        .envelope
        .is_none());

    let detail_uri = format!("/api/v1/labs/{}/sessions/{}", seed.lab_id, seed.session_id);
    let (_, collaborator_view) = request_json(
        &router,
        Method::GET,
        detail_uri.clone(),
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(collaborator_view["session"]["title"], "shared work");
    assert!(collaborator_view.get("approval_mode").is_none());

    let operation_id = Uuid::new_v4();
    let (create_status, created) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(json!({
            "idempotency_key": operation_id,
            "title": "Empty shared session",
            "repos": [],
        })),
    )
    .await;
    assert_eq!(create_status, StatusCode::CREATED, "{created}");
    assert_eq!(created["session"]["title"], "Empty shared session");
    assert_eq!(created["createdByUserId"], seed.editor_user_id.to_string());
    assert_eq!(created["openAgentId"], Value::Null);
    assert_eq!(created["session"]["authoringComputePoolId"], Value::Null);
    assert_eq!(created["session"]["authoringPoolVersion"], 1);
    let created_session_id = Uuid::parse_str(
        created["session"]["id"]
            .as_str()
            .expect("created session id"),
    )
    .expect("uuid");
    let created_row = sqlx::query!(
        "SELECT created_by_user_id, visible FROM athena_sessions WHERE id = $1",
        created_session_id
    )
    .fetch_one(&pool)
    .await
    .expect("read creator attribution");
    assert_eq!(created_row.created_by_user_id, Some(seed.editor_user_id));
    assert!(created_row.visible);
    let creator_policy: (Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT authoring_compute_pool_id, authoring_pool_version \
             FROM session_user_states WHERE session_id = $1 AND user_id = $2",
        created_session_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read creator authoring policy");
    assert_eq!(creator_policy, (None, 1));
    let created_transcript_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_transcripts WHERE session_id = $1",
        created_session_id
    )
    .fetch_one(&pool)
    .await
    .expect("read lazy agents");
    assert_eq!(created_transcript_count, 0);

    let (automatic_replay_status, automatic_replay) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(json!({
            "idempotency_key": operation_id,
            "title": "Empty shared session",
            "repos": [],
        })),
    )
    .await;
    assert_eq!(
        automatic_replay_status,
        StatusCode::CREATED,
        "{automatic_replay}"
    );
    assert_eq!(
        automatic_replay["session"]["id"],
        created_session_id.to_string()
    );
}

#[tokio::test]
async fn omitted_session_title_generates_and_replays_one_friendly_name() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "generated-session-title-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = router(&pool);
    let operation_id = Uuid::new_v4();
    let request = json!({
        "idempotency_key": operation_id,
        "repos": [],
    });

    let (create_status, created) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(request.clone()),
    )
    .await;
    assert_eq!(create_status, StatusCode::CREATED, "{created}");
    let session_id = Uuid::parse_str(
        created["session"]["id"]
            .as_str()
            .expect("created Session id"),
    )
    .expect("Session UUID");
    let generated_title = default_session_title(session_id);
    assert_eq!(created["session"]["title"], generated_title);

    let (replay_status, replay) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(request),
    )
    .await;
    assert_eq!(replay_status, StatusCode::CREATED, "{replay}");
    assert_eq!(replay["session"]["id"], created["session"]["id"]);
    assert_eq!(replay["session"]["title"], generated_title);

    let (changed_status, changed) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(json!({
            "idempotency_key": operation_id,
            "title": generated_title,
            "repos": [],
        })),
    )
    .await;
    assert_eq!(changed_status, StatusCode::CONFLICT, "{changed}");
}

#[tokio::test]
async fn absent_session_user_state_defaults_monitor_and_authoring_without_agent_runtime_fields() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "missing-session-user-state-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    sqlx::query!(
        "DELETE FROM session_user_states WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.collaborator_user_id
    )
    .execute(&pool)
    .await
    .expect("remove collaborator session state");

    let auth = AuthConfig::default();
    let (collaborator_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("collaborator token");
    let app = router(&pool);
    let (status, session) = request_json(
        &app,
        Method::GET,
        format!("/api/v1/labs/{}/sessions/{}", seed.lab_id, seed.session_id),
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert!(session.get("approval_mode").is_none());
    assert_eq!(session["session"]["authoringComputePoolId"], Value::Null);
    assert_eq!(session["session"]["authoringPoolVersion"], 0);

    let (transcript_status, transcripts) = request_json(
        &app,
        Method::GET,
        format!(
            "/api/v1/labs/{}/sessions/{}/agents",
            seed.lab_id, seed.session_id
        ),
        &collaborator_token,
        None,
    )
    .await;
    assert_eq!(transcript_status, StatusCode::OK, "{transcripts}");
    assert_eq!(
        transcripts[0]["agent"]["approvalMode"],
        "AGENT_APPROVAL_MODE_ASK"
    );
}

#[tokio::test]
async fn agent_role_picker_reads_saved_authority_only_for_the_exact_owner_and_session() {
    use athena_core_control::{AgentAuthority, LabRole, LabRoleRef};
    use athena_core_control_service::store::StoreError;

    let Some(pool) = connect().await else { return };
    let seed = seed_shared_session(&pool).await;
    let store = PgCoreControlStore::new(pool);
    let read = |session, user| {
        store.read_owned_agent_authority(seed.lab_id, session, seed.editor_transcript_id, user)
    };
    assert_eq!(
        read(seed.session_id, seed.editor_user_id).await.unwrap(),
        AgentAuthority::Owner,
    );
    let fixed = AgentAuthority::LabRole {
        role: LabRoleRef::built_in(LabRole::Viewer),
    };
    store
        .update_agent_authority(
            seed.lab_id,
            seed.session_id,
            seed.editor_transcript_id,
            seed.editor_user_id,
            fixed,
        )
        .await
        .unwrap();
    assert_eq!(
        read(seed.session_id, seed.editor_user_id).await.unwrap(),
        fixed
    );
    for (session, user) in [
        (seed.session_id, seed.collaborator_user_id),
        (Uuid::new_v4(), seed.editor_user_id),
    ] {
        assert!(matches!(
            read(session, user).await,
            Err(StoreError::NotFound { .. })
        ));
    }
}

#[tokio::test]
async fn agent_role_api_enforces_defaults_ceilings_replay_and_launcher_propagation() {
    use athena_core_control::{AgentAuthority, LabAction, LabRole, LabRoleRef};
    use athena_core_control_service::store::{
        rbac::authenticate_api_credential,
        session_agent_config::{set_public_agent_role, SetPublicAgentRole},
        session_api_authority::SessionApiPrincipal,
        session_lifecycle::{create_public_agent, CreatePublicAgent},
        ActionAttemptCapability, ActionAttemptIdentity, ActionAttemptMatch, StoreError,
    };

    let Some(pool) = connect().await else { return };
    let seed = seed_shared_session(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let route_id = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        seed.editor_transcript_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    // Promote collaborator to lab Admin so we can create custom roles and scoped credentials.
    sqlx::query!(
        "UPDATE lab_members SET role = 'admin', custom_role_id = NULL \
         WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.collaborator_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();

    let viewer_subset = store
        .create_lab_role(
            seed.lab_id,
            seed.collaborator_user_id,
            "Read Only Observer",
            None,
            &[
                LabAction::ViewRuns.id().to_string(),
                LabAction::ViewSessions.id().to_string(),
            ],
        )
        .await
        .unwrap();
    let auditor_role = store
        .create_lab_role(
            seed.lab_id,
            seed.collaborator_user_id,
            "Audit Reader",
            None,
            &[LabAction::ManageRoles.id().to_string()],
        )
        .await
        .unwrap();

    // 1. Human Editor default unset -> Owner.
    let default_agent = create_public_agent(
        &pool,
        store.authorization(),
        CreatePublicAgent {
            principal: SessionApiPrincipal::Human {
                user_id: seed.editor_user_id,
            },
            session_id: seed.session_id,
            model_route_id: Some(route_id),
            thinking: None,
            approval_mode: Some(athena_core_control::AgentApprovalMode::Edits),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: format!("role-default-{}", Uuid::new_v4()),
            request_digest: "d1".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(default_agent.transcript.authority, AgentAuthority::Owner);
    assert_eq!(
        store
            .read_owned_agent_authority(
                seed.lab_id,
                seed.session_id,
                default_agent.transcript.id,
                seed.editor_user_id,
            )
            .await
            .unwrap(),
        AgentAuthority::Owner,
    );

    // 2. Human Editor explicit narrowing to Viewer and custom subset role + idempotent replay.
    let set_key = format!("role-set-viewer-{}", Uuid::new_v4());
    let set_cmd = SetPublicAgentRole {
        principal: SessionApiPrincipal::Human {
            user_id: seed.editor_user_id,
        },
        agent_id: default_agent.transcript.id,
        authority: AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Viewer),
        },
        idempotency_key: set_key,
        request_digest: "r1".to_string(),
    };
    let set_first = set_public_agent_role(&pool, store.authorization(), set_cmd.clone())
        .await
        .unwrap();
    assert!(!set_first.idempotent_replay);
    let set_replay = set_public_agent_role(&pool, store.authorization(), set_cmd)
        .await
        .unwrap();
    assert!(set_replay.idempotent_replay);
    assert_eq!(
        store
            .read_owned_agent_authority(
                seed.lab_id,
                seed.session_id,
                default_agent.transcript.id,
                seed.editor_user_id,
            )
            .await
            .unwrap(),
        AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Viewer),
        },
    );

    // 3. Human Editor fail-closed on Admin or custom role with permissions outside Editor.
    for forbidden_authority in [
        AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Admin),
        },
        AgentAuthority::LabRole {
            role: LabRoleRef::custom(auditor_role.id),
        },
    ] {
        let err = set_public_agent_role(
            &pool,
            store.authorization(),
            SetPublicAgentRole {
                principal: SessionApiPrincipal::Human {
                    user_id: seed.editor_user_id,
                },
                agent_id: default_agent.transcript.id,
                authority: forbidden_authority,
                idempotency_key: format!("role-forbid-{}", Uuid::new_v4()),
                request_digest: format!("rf-{}", Uuid::new_v4()),
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, StoreError::Forbidden(_)));
    }

    // 4. Scoped Lab API keys enforce both LabAction admission AND role ceiling:
    //    - A custom read-only key lacking UseSessions is denied on create_public_agent.
    //    - Editor key (created by Admin) pins default authority to Editor, blocks
    //      escalating to Owner (Admin) or Admin, and allows narrowing to Viewer/subset.
    let viewer_cred = store
        .create_lab_credential(
            seed.lab_id,
            seed.collaborator_user_id,
            athena_core_control::ApiCredentialKind::LabApiKey,
            "Read Only Observer Key",
            LabRoleRef::custom(viewer_subset.id),
            None,
        )
        .await
        .unwrap();
    let auth_viewer_cred = authenticate_api_credential(&pool, &viewer_cred.token)
        .await
        .unwrap()
        .expect("authenticated viewer lab key");
    let viewer_create_err = create_public_agent(
        &pool,
        store.authorization(),
        CreatePublicAgent {
            principal: SessionApiPrincipal::ApiCredential(Box::new(auth_viewer_cred.clone())),
            session_id: seed.session_id,
            model_route_id: Some(route_id),
            thinking: None,
            approval_mode: Some(athena_core_control::AgentApprovalMode::Edits),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: format!("role-viewer-cred-denied-{}", Uuid::new_v4()),
            request_digest: "vc1".to_string(),
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(viewer_create_err, StoreError::Forbidden(_)));

    let created_cred = store
        .create_lab_credential(
            seed.lab_id,
            seed.collaborator_user_id,
            athena_core_control::ApiCredentialKind::LabApiKey,
            "Editor Key",
            LabRoleRef::built_in(LabRole::Editor),
            None,
        )
        .await
        .unwrap();
    let auth_cred = authenticate_api_credential(&pool, &created_cred.token)
        .await
        .unwrap()
        .expect("authenticated editor lab key");
    let cred_agent = create_public_agent(
        &pool,
        store.authorization(),
        CreatePublicAgent {
            principal: SessionApiPrincipal::ApiCredential(Box::new(auth_cred.clone())),
            session_id: seed.session_id,
            model_route_id: Some(route_id),
            thinking: None,
            approval_mode: Some(athena_core_control::AgentApprovalMode::Edits),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: format!("role-cred-default-{}", Uuid::new_v4()),
            request_digest: "c1".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        cred_agent.transcript.authority,
        AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Editor),
        },
    );
    let stored_cred_id = sqlx::query_scalar!(
        "SELECT owner_credential_id FROM session_transcripts WHERE id = $1",
        cred_agent.transcript.id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored_cred_id, Some(auth_cred.id));

    // Scoped Editor key cannot switch Agent to Owner (Admin) or Admin.
    for forbidden_authority in [
        AgentAuthority::Owner,
        AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Admin),
        },
    ] {
        let err = set_public_agent_role(
            &pool,
            store.authorization(),
            SetPublicAgentRole {
                principal: SessionApiPrincipal::ApiCredential(Box::new(auth_cred.clone())),
                agent_id: cred_agent.transcript.id,
                authority: forbidden_authority,
                idempotency_key: format!("role-cred-forbid-{}", Uuid::new_v4()),
                request_digest: format!("cf-{}", Uuid::new_v4()),
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, StoreError::Forbidden(_)));
    }
    // Scoped Editor key can narrow to Read Only Observer subset.
    set_public_agent_role(
        &pool,
        store.authorization(),
        SetPublicAgentRole {
            principal: SessionApiPrincipal::ApiCredential(Box::new(auth_cred.clone())),
            agent_id: cred_agent.transcript.id,
            authority: AgentAuthority::LabRole {
                role: LabRoleRef::custom(viewer_subset.id),
            },
            idempotency_key: format!("role-cred-subset-{}", Uuid::new_v4()),
            request_digest: "cs1".to_string(),
        },
    )
    .await
    .unwrap();

    // Clearing the transcript preserves both custom authority and owner_credential_id.
    let cleared = athena_core_control_service::store::session_lifecycle::clear_session_transcript(
        &pool,
        store.authorization(),
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        cred_agent.transcript.id,
        seed.collaborator_user_id,
    )
    .await
    .unwrap()
    .transcript;
    assert_eq!(
        cleared.authority,
        AgentAuthority::LabRole {
            role: LabRoleRef::custom(viewer_subset.id),
        },
    );
    let cleared_cred_id = sqlx::query_scalar!(
        "SELECT owner_credential_id FROM session_transcripts WHERE id = $1",
        cleared.id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(cleared_cred_id, Some(auth_cred.id));

    // 5. Narrowed-launcher ceiling propagation: a Run with a narrowed custom role
    //    (ViewRuns + ViewSessions + UseSessions, no ManageSessions / ManageRoles)
    //    caps blocks executing inside it on both Agent role assignment AND Session mutations.
    let narrowed_run_role = store
        .create_lab_role(
            seed.lab_id,
            seed.collaborator_user_id,
            "Narrowed Session Runner",
            None,
            &[
                LabAction::ViewRuns.id().to_string(),
                LabAction::ViewSessions.id().to_string(),
                LabAction::UseSessions.id().to_string(),
            ],
        )
        .await
        .unwrap();
    let narrowed_run_id = Uuid::new_v4();
    let experiment_id = Uuid::new_v4();
    let execution_plan_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let endpoint_id = Uuid::new_v4();
    let backend_id = Uuid::new_v4();
    let attempt_id = Uuid::new_v4();
    let dispatch_id = format!("disp-{}", Uuid::new_v4());
    let capability_token = format!("cap-{}", Uuid::new_v4());
    let capability = ActionAttemptCapability::new(&capability_token).unwrap();

    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, $4, '{}'::jsonb, now())",
        compute_pool_id,
        seed.lab_id,
        seed.collaborator_user_id,
        format!("narrowed-pool-{compute_pool_id}"),
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, \
              launch_id, name, status, telemetry_json, connection_generation, created_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, 1, now())",
        endpoint_id,
        compute_pool_id,
        seed.collaborator_user_id,
        format!("narrowed-machine-{endpoint_id}"),
        Uuid::new_v4(),
        format!("narrowed-ep-{endpoint_id}"),
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status, created_at) \
         VALUES ($1, $2, 'process', 'connected', now())",
        backend_id,
        endpoint_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by, created_at) \
         VALUES ($1, $2, 'narrowed-exp', 'active', '{}'::jsonb, $3, now())",
        experiment_id,
        seed.lab_id,
        seed.collaborator_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, principal_credential_id, \
         authority_kind, authority_role, authority_custom_role_id, launch_source, run_number, \
         workflow_key, status) \
         VALUES ($1, $2, $3, $4, $5, 'lab_role', 'custom', $6, \
                 '{\"kind\":\"published_ref\"}'::jsonb, 99, 'wf:narrowed', 'running')",
        narrowed_run_id,
        seed.lab_id,
        experiment_id,
        seed.collaborator_user_id,
        auth_cred.id,
        narrowed_run_role.id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compiled_execution_plans (id, run_id, workflow_key, payload, created_at) \
         VALUES ($1, $2, 'wf:narrowed', '{\"execution\":{}}'::jsonb, now())",
        execution_plan_id,
        narrowed_run_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO execution_attempts \
             (id, execution_plan_id, run_id, node_id, attempt_number, status, resolution, \
              dispatch_id, dispatch_token, claimed_connection_generation, execution_backend, \
              compute_pool_id, compute_endpoint_id, compute_endpoint_backend_id, \
              placement_backends, queue_timeout_s, priority, system_retry_count, \
              system_retry_limit, runner_reconnect_grace_s, placement_failures, \
              claimed_at, lease_expires_at, started_at, created_at) \
         VALUES ($1, $2, $3, 'controller', 1, 'running', 'executed', $4, $5, 1, 'process', \
                 $6, $7, $8, '[\"process\"]'::jsonb, 86400, 0, 0, 2, 60, \
                 '[]'::jsonb, now(), now() + interval '10 minutes', now(), now())",
        attempt_id,
        execution_plan_id,
        narrowed_run_id,
        dispatch_id,
        capability.expose(),
        compute_pool_id,
        endpoint_id,
        backend_id,
    )
    .execute(&pool)
    .await
    .unwrap();

    let action_match = ActionAttemptMatch {
        identity: ActionAttemptIdentity {
            execution_attempt_id: attempt_id,
            compute_endpoint_id: endpoint_id,
            compute_endpoint_backend_id: backend_id,
            dispatch_id,
            capability,
        },
        accepted_statuses:
            athena_core_control::compute_endpoint_action_attempt_match_accepted_statuses(
                athena_core_control::ComputeEndpointActionAttemptMatchKind::Startable,
            ),
    };

    // Unset authority from narrowed-launcher block defaults to narrowed_run_role (NOT Owner/Admin!).
    let block_agent = create_public_agent(
        &pool,
        store.authorization(),
        CreatePublicAgent {
            principal: SessionApiPrincipal::Action {
                action_match: action_match.clone(),
            },
            session_id: seed.session_id,
            model_route_id: Some(route_id),
            thinking: None,
            approval_mode: Some(athena_core_control::AgentApprovalMode::Edits),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: format!("role-block-default-{}", Uuid::new_v4()),
            request_digest: "b1".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        block_agent.transcript.authority,
        AgentAuthority::LabRole {
            role: LabRoleRef::custom(narrowed_run_role.id),
        },
    );

    // Block cannot escalate to Owner or Editor.
    for forbidden_authority in [
        AgentAuthority::Owner,
        AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Editor),
        },
    ] {
        let err = set_public_agent_role(
            &pool,
            store.authorization(),
            SetPublicAgentRole {
                principal: SessionApiPrincipal::Action {
                    action_match: action_match.clone(),
                },
                agent_id: block_agent.transcript.id,
                authority: forbidden_authority,
                idempotency_key: format!("role-block-forbid-{}", Uuid::new_v4()),
                request_digest: format!("bf-{}", Uuid::new_v4()),
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, StoreError::Forbidden(_)));
    }

    // Block can narrow to Read Only Observer subset.
    set_public_agent_role(
        &pool,
        store.authorization(),
        SetPublicAgentRole {
            principal: SessionApiPrincipal::Action {
                action_match: action_match.clone(),
            },
            agent_id: block_agent.transcript.id,
            authority: AgentAuthority::LabRole {
                role: LabRoleRef::custom(viewer_subset.id),
            },
            idempotency_key: format!("role-block-subset-{}", Uuid::new_v4()),
            request_digest: "bs1".to_string(),
        },
    )
    .await
    .unwrap();

    // Narrowed-launcher block is also bounded on non-Agent Session mutations:
    // even though the human owner is Admin, a Viewer-ceiling Run cannot create/manage sessions.
    let mut tx = pool.begin().await.unwrap();
    let manage_err =
        athena_core_control_service::store::session_api_authority::authorize_requested_lab_shared_mutation_tx(
            &mut tx,
            store.authorization(),
            &SessionApiPrincipal::Action { action_match },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(manage_err, StoreError::Forbidden(_)));
    tx.rollback().await.unwrap();

    // Audit log recorded agent.authority_updated entries.
    let audit_count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM audit_logs \
         WHERE action = 'agent.authority_updated' AND resource_id = $1",
        block_agent.transcript.id.to_string(),
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(audit_count, 2);
}

#[tokio::test]
async fn browser_agent_approval_adapter_is_private_and_durably_idempotent() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "browser-agent-approval-adapter-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let auth = AuthConfig::default();
    let (collaborator_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("collaborator token");
    let app = router(&pool);
    let operation_id = Uuid::new_v4();
    let uri = format!(
        "/api/labs/{}/sessions/{}/agents/{}/approval-mode",
        seed.lab_id, seed.session_id, seed.collaborator_transcript_id
    );
    let request = json!({
        "idempotency_key": operation_id,
        "approval_mode": "skip",
    });

    let (status, updated) = request_json(
        &app,
        Method::PUT,
        uri.clone(),
        &collaborator_token,
        Some(request.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(
        updated["agent"]["agent"]["id"],
        seed.collaborator_transcript_id.to_string()
    );
    assert_eq!(
        updated["agent"]["agent"]["approvalMode"],
        "AGENT_APPROVAL_MODE_SKIP"
    );
    assert!(updated["session"].get("approval_mode").is_none());

    let (replay_status, replay) = request_json(
        &app,
        Method::PUT,
        uri.clone(),
        &collaborator_token,
        Some(request),
    )
    .await;
    assert_eq!(replay_status, StatusCode::OK, "{replay}");

    let (conflict_status, conflict) = request_json(
        &app,
        Method::PUT,
        uri,
        &collaborator_token,
        Some(json!({
            "idempotency_key": operation_id,
            "approval_mode": "ask",
        })),
    )
    .await;
    assert_eq!(conflict_status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["failure"]["code"], "idempotency_conflict");

    let (cross_user_status, cross_user) = request_json(
        &app,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/agents/{}/approval-mode",
            seed.lab_id, seed.session_id, seed.editor_transcript_id
        ),
        &collaborator_token,
        Some(json!({
            "idempotency_key": Uuid::new_v4(),
            "approval_mode": "ask",
        })),
    )
    .await;
    assert_eq!(cross_user_status, StatusCode::NOT_FOUND, "{cross_user}");

    let collaborator_mode: String = sqlx::query_scalar!(
        "SELECT approval_mode FROM session_transcripts WHERE id = $1",
        seed.collaborator_transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read collaborator Agent approval mode");
    let editor_mode: String = sqlx::query_scalar!(
        "SELECT approval_mode FROM session_transcripts WHERE id = $1",
        seed.editor_transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read editor Agent approval mode");
    assert_eq!(collaborator_mode, "skip");
    assert_eq!(editor_mode, "skip");
}

#[tokio::test]
async fn authoring_pool_cas_is_private_versioned_and_preserves_retired_selection() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "session-authoring-pool-cas-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'lab', NULL, 'session authoring', '{}'::jsonb)",
        compute_pool_id,
        seed.lab_id
    )
    .execute(&pool)
    .await
    .expect("seed authoring pool");

    let auth = AuthConfig::default();
    let (editor_token, _) =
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
    let app = router(&pool);
    let uri = format!(
        "/api/labs/{}/sessions/{}/authoring-pool",
        seed.lab_id, seed.session_id
    );

    let (set_status, selected) = request_json(
        &app,
        Method::PUT,
        uri.clone(),
        &editor_token,
        Some(json!({
            "authoring_compute_pool_id": compute_pool_id,
            "expected_version": 1,
        })),
    )
    .await;
    assert_eq!(set_status, StatusCode::OK, "{selected}");
    assert_eq!(
        selected["session"]["authoringComputePoolId"],
        compute_pool_id.to_string()
    );
    assert_eq!(selected["session"]["authoringPoolVersion"], 2);

    let (stale_status, stale) = request_json(
        &app,
        Method::PUT,
        uri.clone(),
        &editor_token,
        Some(json!({
            "authoring_compute_pool_id": null,
            "expected_version": 1,
        })),
    )
    .await;
    assert_eq!(stale_status, StatusCode::CONFLICT, "{stale}");

    let (viewer_status, viewer_response) = request_json(
        &app,
        Method::PUT,
        uri.clone(),
        &viewer_token,
        Some(json!({
            "authoring_compute_pool_id": compute_pool_id,
            "expected_version": 1,
        })),
    )
    .await;
    assert_eq!(viewer_status, StatusCode::FORBIDDEN, "{viewer_response}");

    sqlx::query!(
        "UPDATE compute_pools SET retired_at = now() WHERE id = $1",
        compute_pool_id
    )
    .execute(&pool)
    .await
    .expect("retire selected pool");
    let (noop_status, preserved) = request_json(
        &app,
        Method::PUT,
        uri.clone(),
        &editor_token,
        Some(json!({
            "authoring_compute_pool_id": compute_pool_id,
            "expected_version": 2,
        })),
    )
    .await;
    assert_eq!(noop_status, StatusCode::OK, "{preserved}");
    assert_eq!(
        preserved["session"]["authoringComputePoolId"],
        compute_pool_id.to_string()
    );
    assert_eq!(preserved["session"]["authoringPoolVersion"], 2);

    let (clear_status, automatic) = request_json(
        &app,
        Method::PUT,
        uri,
        &editor_token,
        Some(json!({
            "authoring_compute_pool_id": null,
            "expected_version": 2,
        })),
    )
    .await;
    assert_eq!(clear_status, StatusCode::OK, "{automatic}");
    assert_eq!(automatic["session"]["authoringComputePoolId"], Value::Null);
    assert_eq!(automatic["session"]["authoringPoolVersion"], 3);

    let collaborator_policy: (Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT authoring_compute_pool_id, authoring_pool_version \
             FROM session_user_states WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.collaborator_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read collaborator policy");
    assert_eq!(collaborator_policy, (None, 1));
}

#[tokio::test]
async fn authoring_pool_response_does_not_wait_for_attachment_preparation() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "session-authoring-pool-response-boundary-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let published_head = "a".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&published_head)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let connection_generation = 73_i64;
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'lab', NULL, 'response boundary', '{}'::jsonb)",
        compute_pool_id,
        seed.lab_id
    )
    .execute(&pool)
    .await
    .expect("seed authoring pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, connected_at, \
              last_heartbeat_at, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'response boundary', \
                 'connected', '{}'::jsonb, now(), now(), $6, $7, \
                 now() + interval '10 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        seed.editor_user_id,
        format!("response-boundary-{compute_endpoint_id}"),
        Uuid::new_v4(),
        Uuid::new_v4(),
        connection_generation
    )
    .execute(&pool)
    .await
    .expect("seed connected authoring endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, '/repos/response-boundary', 'origin')",
        Uuid::new_v4(),
        compute_endpoint_id,
        attached.workspace_id
    )
    .execute(&pool)
    .await
    .expect("seed endpoint repository mount");

    let runtime = RuntimePlaneState::default();
    let runtime_generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
        u64::try_from(connection_generation).expect("positive generation"),
    )
    .expect("valid connection generation");
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation: runtime_generation,
                workspace_ids: BTreeSet::from([attached.workspace_id]),
            },
            chrono::Utc::now(),
        )
        .expect("register connected authoring endpoint");
    let waiters = athena_control_api::endpoint_transport::new_response_waiters();
    let response_waiters = waiters.clone();
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(1);
    *runtime
        .endpoint_command_ingress
        .lock()
        .expect("endpoint command ingress lock") = Some(command_tx);

    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let app = router_with_runtime_and_waiters(&pool, runtime, waiters);
    let uri = format!(
        "/api/labs/{}/sessions/{}/authoring-pool",
        seed.lab_id, seed.session_id
    );
    let (status, selected) = tokio::time::timeout(
        Duration::from_secs(5),
        request_json(
            &app,
            Method::PUT,
            uri,
            &editor_token,
            Some(json!({
                "authoring_compute_pool_id": compute_pool_id,
                "expected_version": 1,
            })),
        ),
    )
    .await
    .expect("committed policy response must not wait for daemon preparation");
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(
        selected["session"]["authoringComputePoolId"],
        compute_pool_id.to_string()
    );
    assert_eq!(selected["session"]["authoringPoolVersion"], 2);

    let command = tokio::time::timeout(Duration::from_secs(5), command_rx.recv())
        .await
        .expect("best-effort preparation was scheduled")
        .expect("endpoint command ingress remained open");
    assert_eq!(command.compute_endpoint_id, compute_endpoint_id);
    let typed_command = decode_endpoint_command(&command.command_proto);
    let ensure = ensure_materialization(&typed_command);
    let materialization = ensure
        .materialization
        .as_ref()
        .expect("exact materialization fence");
    assert_eq!(
        materialization.authoring_context_id,
        attached.selected_context_id.to_string()
    );
    assert_eq!(ensure.commit_sha, published_head);
    let expected_binding_id = Uuid::parse_str(&materialization.context_materialization_binding_id)
        .expect("planned materialization binding id");
    let command_id = command.command_id;
    command
        .persisted
        .expect("durable materialization command")
        .send(EndpointCommandPersistenceAck::Persisted)
        .expect("acknowledge durable command");
    response_waiters
        .lock()
        .expect("response waiters lock")
        .remove(&command_id)
        .expect("registered materialization waiter")
        .send(materialization_result(
            &typed_command,
            ensure,
            "/worktrees/response-boundary",
        ))
        .expect("deliver materialization response");

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let preferred: Option<Uuid> = sqlx::query_scalar!(
                "SELECT preferred_compute_endpoint_id \
                 FROM session_attachments \
                 WHERE id = $1 AND user_id = $2",
                attached.attachment_id,
                seed.editor_user_id
            )
            .fetch_one(&pool)
            .await
            .expect("read attachment preference");
            if preferred == Some(compute_endpoint_id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("background attachment preparation finalized");
    let binding_id: Uuid = sqlx::query_scalar!(
        "SELECT id FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2",
        attached.selected_context_id,
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("read finalized planned materialization binding");
    assert_eq!(binding_id, expected_binding_id);
}

#[tokio::test]
async fn archive_preview_is_editor_only_and_exposes_only_aggregate_availability() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-preview-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let auth = AuthConfig::default();
    let (editor_token, _) =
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
    let router = router(&pool);
    let uri = format!(
        "/api/labs/{}/sessions/{}/delete-preview",
        seed.lab_id, seed.session_id
    );

    let (viewer_status, _) =
        request_json(&router, Method::GET, uri.clone(), &viewer_token, None).await;
    assert_eq!(viewer_status, StatusCode::FORBIDDEN);

    let (ready_status, ready) =
        request_json(&router, Method::GET, uri.clone(), &editor_token, None).await;
    assert_eq!(ready_status, StatusCode::OK, "{ready}");
    assert_eq!(
        ready,
        json!({
            "session_id": seed.session_id,
            "archived_session": true,
            "can_archive_now": true,
        })
    );

    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.collaborator_transcript_id
    )
    .execute(&pool)
    .await
    .expect("activate another user's transcript");
    let (blocked_status, blocked) =
        request_json(&router, Method::GET, uri, &editor_token, None).await;
    assert_eq!(blocked_status, StatusCode::OK, "{blocked}");
    assert_eq!(
        blocked,
        json!({
            "session_id": seed.session_id,
            "archived_session": true,
            "can_archive_now": false,
        })
    );
}

#[tokio::test]
async fn session_admission_selects_existing_branch_without_seed_and_replays() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-seed-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let seed_commit_sha = "a".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&seed_commit_sha)).await;
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = router(&pool);
    let operation_id = Uuid::new_v4();
    let request = json!({
        "idempotency_key": operation_id,
        "title": "Pinned hostless seed",
        "repos": [{
            "canonical_ref": workspace_canonical_ref(workspace_id),
            "branch_name": "main",
        }],
    });

    let mut obsolete = request.clone();
    obsolete["repos"][0]["new_branch"] = json!(true);
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/labs/{}/sessions", seed.lab_id))
                .header("Authorization", format!("Bearer {editor_token}"))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&obsolete).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let (status, created) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(request.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let session_id = Uuid::parse_str(
        created["session"]["id"]
            .as_str()
            .expect("created session id"),
    )
    .expect("uuid");
    let pinned: (String, Option<String>, String, Option<String>) =
        athena_core_control_service::query_as_checked!(
            "SELECT attachment.seed_branch_name, attachment.seed_commit_sha, \
                context.branch_name, context.seed_branch_name \
         FROM session_attachments attachment \
         JOIN authoring_contexts context \
           ON context.id = attachment.selected_authoring_context_id \
         WHERE attachment.session_id = $1 AND attachment.user_id = $2",
            session_id,
            seed.editor_user_id
        )
        .fetch_one(&pool)
        .await
        .expect("read pinned branch seed");
    assert_eq!(pinned.0, "main");
    assert_eq!(pinned.1, None);
    assert_eq!(pinned.2, "main");
    assert_eq!(pinned.3, None);

    // A later explicit command may legitimately append another attachment.
    // Mutable session membership must not invalidate the already-committed
    // create operation's replay.
    let fanout_head = "b".repeat(40);
    let fanout_workspace_id = seed_workspace(&pool, &seed, Some(&fanout_head)).await;
    let fanout_repo_url: String = sqlx::query_scalar!(
        "SELECT repo_url AS \"repo_url!\" FROM workspaces WHERE id = $1",
        fanout_workspace_id
    )
    .fetch_one(&pool)
    .await
    .expect("read fanout repository URL");
    let fanout_context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $5, 'main', 'fanout main')",
        fanout_context_id,
        seed.lab_id,
        fanout_workspace_id,
        athena_core_control::normalize_repo_identity(&fanout_repo_url,),
        &fanout_repo_url
    )
    .execute(&pool)
    .await
    .expect("seed fanout authoring context");
    sqlx::query!(
        "INSERT INTO authoring_context_verification_states \
             (id, authoring_context_id) VALUES ($1, $2)",
        Uuid::new_v4(),
        fanout_context_id
    )
    .execute(&pool)
    .await
    .expect("seed fanout verification state");
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 1, 'main', $5)",
        Uuid::new_v4(),
        session_id,
        seed.editor_user_id,
        fanout_workspace_id,
        fanout_context_id
    )
    .execute(&pool)
    .await
    .expect("append legitimate fanout attachment");

    // A committed operation replay is independent of current canonical or
    // daemon availability; it must not attempt to resolve the source again.
    sqlx::query!(
        "DELETE FROM published_branch_heads \
         WHERE lab_id = $1 AND branch_name = 'main'",
        seed.lab_id
    )
    .execute(&pool)
    .await
    .expect("remove ambient source pointer");
    let (replay_status, replayed) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(request),
    )
    .await;
    assert_eq!(replay_status, StatusCode::CREATED, "{replayed}");
    assert_eq!(replayed["session"]["id"], session_id.to_string());
    let replayed_seed: Option<String> = sqlx::query_scalar!(
        "SELECT seed_commit_sha FROM session_attachments \
         WHERE session_id = $1 AND position = 0",
        session_id
    )
    .fetch_one(&pool)
    .await
    .expect("read replayed seed");
    assert_eq!(replayed_seed, None);
    let attachment_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_attachments WHERE session_id = $1",
        session_id
    )
    .fetch_one(&pool)
    .await
    .expect("count replayed session attachments");
    assert_eq!(attachment_count, 2);
}

#[tokio::test]
async fn session_creation_rejects_duplicate_contexts_atomically() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-duplicate-create-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let workspace_id = seed_workspace(&pool, &seed, None).await;
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = router(&pool);
    let operation_id = Uuid::new_v4();
    let sessions_before: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM athena_sessions WHERE lab_id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("count sessions before rejected creation");

    let (status, rejected) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(json!({
            "idempotency_key": operation_id,
            "title": "Duplicate context must roll back",
            "repos": [
                {
                    "canonical_ref": workspace_canonical_ref(workspace_id),
                    "branch_name": "main",
                },
                {
                    "canonical_ref": workspace_canonical_ref(workspace_id),
                    "branch_name": "main",
                }
            ],
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
    assert_eq!(
        rejected["failure"]["message"],
        "session already has an attachment for this repository branch"
    );

    let sessions_after: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM athena_sessions WHERE lab_id = $1",
        seed.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("count sessions after rejected creation");
    assert_eq!(sessions_after, sessions_before);
    let admitted: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'create_public_session') AS \"value!\"",
        operation_id.to_string()
    )
    .fetch_one(&pool)
    .await
    .expect("check rejected creation replay");
    assert!(!admitted);

    let (retry_status, retried) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(json!({
            "idempotency_key": operation_id,
            "title": "Valid retry",
            "repos": [{
                "canonical_ref": workspace_canonical_ref(workspace_id),
                "branch_name": "main",
            }],
        })),
    )
    .await;
    assert_eq!(retry_status, StatusCode::CREATED, "{retried}");
}

#[tokio::test]
async fn explicit_preparation_initializes_each_attachment_even_when_endpoint_commands_fail() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-independent-init-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let first_head = "a".repeat(40);
    let second_head = "b".repeat(40);
    let first_workspace_id = seed_workspace(&pool, &seed, Some(&first_head)).await;
    let second_workspace_id = seed_workspace(&pool, &seed, Some(&second_head)).await;
    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'independent init', '{}'::jsonb)",
        compute_pool_id,
        seed.lab_id,
        seed.editor_user_id
    )
    .execute(&pool)
    .await
    .expect("seed initialization compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, connected_at, \
              last_heartbeat_at, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, \
                 'independent init', 'connected', '{}'::jsonb, now(), now(), $6, 51, \
                 now() + interval '10 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        seed.editor_user_id,
        format!("independent-init-{compute_endpoint_id}"),
        Uuid::new_v4(),
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("seed initialization endpoint");
    for (position, workspace_id) in [first_workspace_id, second_workspace_id]
        .into_iter()
        .enumerate()
    {
        sqlx::query!(
            "INSERT INTO compute_endpoint_repository_mounts \
                 (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
             VALUES ($1, $2, $3, $4, 'origin')",
            Uuid::new_v4(),
            compute_endpoint_id,
            workspace_id,
            format!("/repos/independent-{position}")
        )
        .execute(&pool)
        .await
        .expect("seed initialization repository mount");
    }

    let runtime = RuntimePlaneState::default();
    let connection_generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(51)
        .expect("positive test connection generation");
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation,
                workspace_ids: BTreeSet::from([first_workspace_id, second_workspace_id]),
            },
            chrono::Utc::now(),
        )
        .expect("register initialization endpoint");
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(4);
    *runtime
        .endpoint_command_ingress
        .lock()
        .expect("endpoint command ingress lock") = Some(command_tx);
    let persistence_worker = tokio::spawn(async move {
        while let Some(command) = command_rx.recv().await {
            command
                .persisted
                .expect("attachment initialization requires durable acknowledgement")
                .send(EndpointCommandPersistenceAck::NotPersisted {
                    message: "generation disappeared before insert".to_string(),
                })
                .expect("return definite non-persistence");
        }
    });

    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = router_with_runtime(&pool, runtime.clone());
    let (status, created) = request_json(
        &router,
        Method::POST,
        format!("/api/labs/{}/sessions", seed.lab_id),
        &editor_token,
        Some(json!({
            "idempotency_key": Uuid::new_v4(),
            "title": "Independent initialization",
            "repos": [
                {
                    "canonical_ref": workspace_canonical_ref(first_workspace_id),
                    "branch_name": "main",
                },
                {
                    "canonical_ref": workspace_canonical_ref(second_workspace_id),
                    "branch_name": "main",
                }
            ],
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");

    let session_id = Uuid::parse_str(
        created["session"]["id"]
            .as_str()
            .expect("created session id"),
    )
    .expect("uuid");
    let attachment_state_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" \
         FROM session_attachments \
         WHERE session_id = $1 AND user_id = $2",
        session_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("count durable attachment demands");
    assert_eq!(attachment_state_count, 2);
    let claim_counts = || async {
        let counts: (i64, i64) = athena_core_control_service::query_as_checked!(
            "SELECT \
             count(*) FILTER (WHERE status = 'failed') AS \"failed!\", \
             count(*) FILTER (WHERE status = 'active') AS \"active!\" \
         FROM session_attachment_mutation_claims \
         WHERE session_id = $1 AND user_id = $2 \
           AND operation_kind = 'attachment_initialization'",
            session_id,
            seed.editor_user_id
        )
        .fetch_one(&pool)
        .await
        .expect("read initialization claim outcomes");
        counts
    };
    assert_eq!(
        claim_counts().await,
        (0, 0),
        "creation must not prepare checkouts"
    );
    let (status, prepared) = request_json(
        &prepare_router(&pool, runtime),
        Method::POST,
        format!("/api/labs/{}/sessions/{session_id}/prepare", seed.lab_id),
        &editor_token,
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{prepared}");
    assert_eq!(prepared.as_array().expect("prepared attachments").len(), 2);
    assert_eq!(
        claim_counts().await,
        (2, 0),
        "every definite pre-persistence failure must release its exact claim"
    );
    persistence_worker.abort();
}

#[tokio::test]
async fn collaborator_prepare_succeeds_for_an_empty_private_collection_without_copying_attachments()
{
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-prepare-demand-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' \
         WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.collaborator_user_id
    )
    .execute(&pool)
    .await
    .expect("grant collaborator authoring access");
    let published_head = "a".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&published_head)).await;
    let editor_attachment =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let auth = AuthConfig::default();
    let (collaborator_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("collaborator token");
    let router = prepare_router(&pool, RuntimePlaneState::default());
    let prepare_uri = format!(
        "/api/labs/{}/sessions/{}/prepare",
        seed.lab_id, seed.session_id
    );

    for _ in 0..2 {
        let (status, prepared) = request_json(
            &router,
            Method::POST,
            prepare_uri.clone(),
            &collaborator_token,
            Some(json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{prepared}");
        assert_eq!(prepared, json!([]));
    }

    let collaborator_row_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_attachments \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.collaborator_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("count idempotent collaborator demand");
    assert_eq!(collaborator_row_count, 0);
    let editor_row_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_attachments \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("count editor attachments");
    assert_eq!(editor_row_count, 1);
    let owner: Uuid = sqlx::query_scalar!(
        "SELECT user_id FROM session_attachments WHERE id = $1",
        editor_attachment.attachment_id
    )
    .fetch_one(&pool)
    .await
    .expect("read private attachment owner");
    assert_eq!(owner, seed.editor_user_id);
}

#[tokio::test]
async fn prepare_materializes_the_exact_hostless_nondefault_selection_on_a_fresh_daemon() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-selected-context-prepare-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let main_head = "a".repeat(40);
    let feature_head = "b".repeat(40);
    let feature_branch = "feature/selected-prepare";
    let workspace_id = seed_workspace(&pool, &seed, Some(&main_head)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let feature_context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         SELECT $2, lab_id, workspace_id, repo_id, repo_url, $3, $3 \
         FROM authoring_contexts WHERE id = $1",
        attached.selected_context_id,
        feature_context_id,
        feature_branch
    )
    .execute(&pool)
    .await
    .expect("seed selected authoring context");
    sqlx::query!(
        "INSERT INTO published_branch_heads \
             (id, lab_id, repo_id, branch_name, commit_sha) \
         VALUES ($1, $2, $3, $4, $5)",
        Uuid::new_v4(),
        seed.lab_id,
        &attached.repo_id,
        feature_branch,
        &feature_head
    )
    .execute(&pool)
    .await
    .expect("seed selected branch publication");
    sqlx::query!(
        "UPDATE session_attachments \
         SET selected_authoring_context_id = $3, \
             preferred_compute_endpoint_id = NULL, version = 2 \
         WHERE id = $1 AND user_id = $2",
        attached.attachment_id,
        seed.editor_user_id,
        feature_context_id
    )
    .execute(&pool)
    .await
    .expect("seed hostless selected context");

    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    let connection_generation = 61_i64;
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'selected prepare', '{}'::jsonb)",
        compute_pool_id,
        seed.lab_id,
        seed.editor_user_id
    )
    .execute(&pool)
    .await
    .expect("seed selected-prepare compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, connected_at, \
              last_heartbeat_at, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'selected prepare', \
                 'connected', '{}'::jsonb, now(), now(), $6, $7, \
                 now() + interval '10 minutes')",
        compute_endpoint_id,
        compute_pool_id,
        seed.editor_user_id,
        format!("selected-prepare-{compute_endpoint_id}"),
        Uuid::new_v4(),
        Uuid::new_v4(),
        connection_generation
    )
    .execute(&pool)
    .await
    .expect("seed fresh selected-prepare endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, '/repos/selected-prepare', 'origin')",
        Uuid::new_v4(),
        compute_endpoint_id,
        attached.workspace_id
    )
    .execute(&pool)
    .await
    .expect("seed selected-prepare repository mount");

    let runtime = RuntimePlaneState::default();
    let runtime_generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
        u64::try_from(connection_generation).expect("positive generation"),
    )
    .expect("valid connection generation");
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation: runtime_generation,
                workspace_ids: BTreeSet::from([attached.workspace_id]),
            },
            chrono::Utc::now(),
        )
        .expect("register fresh selected-prepare endpoint");
    let waiters = athena_control_api::endpoint_transport::new_response_waiters();
    let response_waiters = waiters.clone();
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(1);
    *runtime
        .endpoint_command_ingress
        .lock()
        .expect("endpoint command ingress lock") = Some(command_tx);
    let expected_workspace_id = attached.workspace_id;
    let expected_branch = feature_branch.to_string();
    let expected_head = feature_head.clone();
    let command_task = tokio::spawn(async move {
        let command = tokio::time::timeout(Duration::from_secs(5), command_rx.recv())
            .await
            .expect("hostless selected context dispatched")
            .expect("endpoint command ingress remained open");
        assert_eq!(command.compute_endpoint_id, compute_endpoint_id);
        let typed_command = decode_endpoint_command(&command.command_proto);
        let ensure = ensure_materialization(&typed_command);
        let materialization = ensure
            .materialization
            .as_ref()
            .expect("exact materialization fence");
        assert_eq!(
            materialization.workspace_id,
            expected_workspace_id.to_string()
        );
        assert_eq!(
            materialization.authoring_context_id,
            feature_context_id.to_string()
        );
        assert_eq!(materialization.branch_name, expected_branch);
        assert_eq!(ensure.commit_sha, expected_head);
        let expected_binding_id =
            Uuid::parse_str(&materialization.context_materialization_binding_id)
                .expect("planned materialization binding id");
        let command_id = command.command_id;
        command
            .persisted
            .expect("durable materialization command")
            .send(EndpointCommandPersistenceAck::Persisted)
            .expect("acknowledge durable command");
        response_waiters
            .lock()
            .expect("response waiters lock")
            .remove(&command_id)
            .expect("registered materialization waiter")
            .send(materialization_result(
                &typed_command,
                ensure,
                "/worktrees/selected-prepare",
            ))
            .expect("deliver materialization response");
        expected_binding_id
    });

    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = prepare_router_with_waiters(&pool, runtime, waiters);
    let (status, prepared) = request_json(
        &router,
        Method::POST,
        format!(
            "/api/labs/{}/sessions/{}/prepare",
            seed.lab_id, seed.session_id
        ),
        &editor_token,
        Some(json!({})),
    )
    .await;
    let expected_binding_id = command_task.await.expect("join selected-prepare command");
    assert_eq!(status, StatusCode::OK, "{prepared}");
    assert_eq!(prepared[0]["branch_name"], feature_branch);
    assert_eq!(
        prepared[0]["host_compute_endpoint_id"],
        compute_endpoint_id.to_string(),
        "{prepared}"
    );
    let actor_state: (Uuid, Option<Uuid>) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        attached.attachment_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read prepared selected context");
    assert_eq!(actor_state, (feature_context_id, Some(compute_endpoint_id)));
    let binding_contexts: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT authoring_context_id FROM context_materialization_bindings \
         WHERE compute_endpoint_id = $1 AND workspace_id = $2",
        compute_endpoint_id,
        attached.workspace_id
    )
    .fetch_all(&pool)
    .await
    .expect("read exact prepared binding");
    assert_eq!(binding_contexts, vec![feature_context_id]);
    let binding_id: Uuid = sqlx::query_scalar!(
        "SELECT id FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2",
        feature_context_id,
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("read planned selected-context binding identity");
    assert_eq!(binding_id, expected_binding_id);
}

#[tokio::test]
async fn prepare_rechecks_a_released_root_after_claiming_and_before_daemon_dispatch() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-released-root-race-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let published_head = "a".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&published_head)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let connection_generation = 67_i64;
    let compute_pool_id = seed_personal_authoring_pool(&pool, &seed, "released root race").await;
    let compute_endpoint_id = seed_connected_authoring_endpoint(
        &pool,
        &seed,
        compute_pool_id,
        attached.workspace_id,
        connection_generation,
        "released-root-race",
    )
    .await;

    let runtime = RuntimePlaneState::default();
    let runtime_generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
        u64::try_from(connection_generation).expect("positive generation"),
    )
    .expect("valid connection generation");
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation: runtime_generation,
                workspace_ids: BTreeSet::from([attached.workspace_id]),
            },
            chrono::Utc::now(),
        )
        .expect("register released-root-race endpoint");
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(1);
    *runtime
        .endpoint_command_ingress
        .lock()
        .expect("endpoint command ingress lock") = Some(command_tx);
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let app = prepare_router(&pool, runtime);

    // Hold an uncommitted conflicting claim so preparation finishes target
    // selection and waits exactly at its own claim insertion. The direct
    // tombstone write models root reconciliation winning immediately before
    // that claim; once released, the real claim must guard the recheck through
    // the daemon-dispatch boundary.
    let mut blocking_claim = pool.begin().await.expect("begin blocking claim");
    let blocking_backend_pid: i32 = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"value!\"")
        .fetch_one(&mut *blocking_claim)
        .await
        .expect("read blocking backend pid");
    sqlx::query!(
        "INSERT INTO session_attachment_mutation_claims \
             (id, session_id, attachment_id, user_id, authoring_context_id, claim_token, \
              operation_kind, status, lease_expires_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, 'released_root_race_blocker', 'active', \
                 now() + interval '2 minutes', now())",
        Uuid::new_v4(),
        seed.session_id,
        attached.attachment_id,
        seed.editor_user_id,
        attached.selected_context_id,
        Uuid::new_v4()
    )
    .execute(&mut *blocking_claim)
    .await
    .expect("seed uncommitted blocking claim");

    let request_app = app.clone();
    let request_token = editor_token.clone();
    let prepare_uri = format!(
        "/api/labs/{}/sessions/{}/prepare",
        seed.lab_id, seed.session_id
    );
    let request_task = tokio::spawn(async move {
        request_json(
            &request_app,
            Method::POST,
            prepare_uri,
            &request_token,
            Some(json!({})),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let claim_insert_is_waiting: bool = sqlx::query_scalar!(
                "SELECT EXISTS( \
                     SELECT 1 FROM pg_stat_activity activity \
                     WHERE $1 = ANY(pg_blocking_pids(activity.pid)) \
                 ) AS \"value!\"",
                blocking_backend_pid
            )
            .fetch_one(&pool)
            .await
            .expect("inspect blocked initialization claim");
            if claim_insert_is_waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("preparation reached the blocked claim insertion");

    let released_binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at, released_at) \
         VALUES ($1, $2, $3, $4, 'repository_root', 'released', \
                 '/repos/released-root-race', now(), now())",
        released_binding_id,
        attached.selected_context_id,
        compute_endpoint_id,
        attached.workspace_id
    )
    .execute(&pool)
    .await
    .expect("race released repository-root state");
    blocking_claim
        .rollback()
        .await
        .expect("release blocking claim");

    let (status, prepared) = tokio::time::timeout(Duration::from_secs(5), request_task)
        .await
        .expect("prepare completed after releasing claim blocker")
        .expect("join prepare request");
    assert_eq!(status, StatusCode::OK, "{prepared}");
    assert_eq!(prepared[0]["host_compute_endpoint_id"], Value::Null);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), command_rx.recv())
            .await
            .is_err(),
        "released-root recheck must happen before materialization dispatch"
    );

    let claim_counts: (i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
             count(*) FILTER (WHERE status = 'failed') AS \"failed!\", \
             count(*) FILTER (WHERE status = 'active') AS \"active!\" \
         FROM session_attachment_mutation_claims \
         WHERE attachment_id = $1 AND operation_kind = 'attachment_initialization'",
        attached.attachment_id
    )
    .fetch_one(&pool)
    .await
    .expect("read released-root initialization claim outcome");
    assert_eq!(claim_counts, (1, 0));
    let attachment_preference: Option<Uuid> = sqlx::query_scalar!(
        "SELECT preferred_compute_endpoint_id FROM session_attachments WHERE id = $1",
        attached.attachment_id
    )
    .fetch_one(&pool)
    .await
    .expect("read attachment preference after released-root race");
    assert_eq!(attachment_preference, None);
    let binding_state: (String, String, Option<chrono::DateTime<chrono::Utc>>) =
        athena_core_control_service::query_as_checked!(
            "SELECT binding_kind, binding_state, released_at \
             FROM context_materialization_bindings WHERE id = $1",
            released_binding_id
        )
        .fetch_one(&pool)
        .await
        .expect("read released root after rejected initialization");
    assert_eq!(binding_state.0, "repository_root");
    assert_eq!(binding_state.1, "released");
    assert!(binding_state.2.is_some());
    let managed_binding_exists: bool = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM context_materialization_bindings \
             WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
               AND binding_kind = 'managed_worktree' \
         ) AS \"value!\"",
        attached.selected_context_id,
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("check rejected managed binding");
    assert!(!managed_binding_exists);
}

#[tokio::test]
async fn prepare_resolves_the_published_head_after_acquiring_the_attachment_claim() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-published-head-race-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let prior_published_head = "a".repeat(40);
    let current_published_head = "b".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&prior_published_head)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let connection_generation = 68_i64;
    let compute_pool_id = seed_personal_authoring_pool(&pool, &seed, "published head race").await;
    let compute_endpoint_id = seed_connected_authoring_endpoint(
        &pool,
        &seed,
        compute_pool_id,
        attached.workspace_id,
        connection_generation,
        "published-head-race",
    )
    .await;

    let runtime = RuntimePlaneState::default();
    let runtime_generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
        u64::try_from(connection_generation).expect("positive generation"),
    )
    .expect("valid connection generation");
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation: runtime_generation,
                workspace_ids: BTreeSet::from([attached.workspace_id]),
            },
            chrono::Utc::now(),
        )
        .expect("register published-head-race endpoint");
    let waiters = athena_control_api::endpoint_transport::new_response_waiters();
    let response_waiters = waiters.clone();
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(1);
    *runtime
        .endpoint_command_ingress
        .lock()
        .expect("endpoint command ingress lock") = Some(command_tx);
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let app = prepare_router_with_waiters(&pool, runtime, waiters);

    // Hold the authoring-context claim after target selection. Advancing the
    // durable branch pointer while preparation waits proves the ensure request
    // is built from state serialized by the acquired claim, not its stale
    // pre-claim selection snapshot.
    let mut blocking_claim = pool.begin().await.expect("begin blocking claim");
    let blocking_backend_pid: i32 = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"value!\"")
        .fetch_one(&mut *blocking_claim)
        .await
        .expect("read blocking backend pid");
    sqlx::query!(
        "INSERT INTO session_attachment_mutation_claims \
             (id, session_id, attachment_id, user_id, authoring_context_id, claim_token, \
              operation_kind, status, lease_expires_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, 'released_root_race_blocker', 'active', \
                 now() + interval '2 minutes', now())",
        Uuid::new_v4(),
        seed.session_id,
        attached.attachment_id,
        seed.editor_user_id,
        attached.selected_context_id,
        Uuid::new_v4()
    )
    .execute(&mut *blocking_claim)
    .await
    .expect("seed uncommitted blocking claim");

    let request_app = app.clone();
    let request_token = editor_token.clone();
    let prepare_uri = format!(
        "/api/labs/{}/sessions/{}/prepare",
        seed.lab_id, seed.session_id
    );
    let request_task = tokio::spawn(async move {
        request_json(
            &request_app,
            Method::POST,
            prepare_uri,
            &request_token,
            Some(json!({})),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let claim_insert_is_waiting: bool = sqlx::query_scalar!(
                "SELECT EXISTS( \
                     SELECT 1 FROM pg_stat_activity activity \
                     WHERE $1 = ANY(pg_blocking_pids(activity.pid)) \
                 ) AS \"value!\"",
                blocking_backend_pid
            )
            .fetch_one(&pool)
            .await
            .expect("inspect blocked initialization claim");
            if claim_insert_is_waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("preparation reached the blocked claim insertion");

    sqlx::query!(
        "UPDATE published_branch_heads SET commit_sha = $1, updated_at = now() \
         WHERE lab_id = $2 AND repo_id = $3 AND branch_name = 'main'",
        &current_published_head,
        seed.lab_id,
        &attached.repo_id
    )
    .execute(&pool)
    .await
    .expect("advance published head before preparation acquires its claim");
    blocking_claim
        .rollback()
        .await
        .expect("release blocking claim");

    let command = tokio::time::timeout(Duration::from_secs(5), command_rx.recv())
        .await
        .expect("published-head initialization dispatched")
        .expect("endpoint command ingress remained open");
    assert_eq!(command.compute_endpoint_id, compute_endpoint_id);
    let typed_command = decode_endpoint_command(&command.command_proto);
    let ensure = ensure_materialization(&typed_command);
    let materialization = ensure
        .materialization
        .as_ref()
        .expect("exact materialization fence");
    assert_eq!(
        materialization.authoring_context_id,
        attached.selected_context_id.to_string()
    );
    assert_eq!(ensure.commit_sha, current_published_head);
    let expected_binding_id = Uuid::parse_str(&materialization.context_materialization_binding_id)
        .expect("planned materialization binding id");
    let command_id = command.command_id;
    command
        .persisted
        .expect("durable materialization command")
        .send(EndpointCommandPersistenceAck::Persisted)
        .expect("acknowledge durable command");
    response_waiters
        .lock()
        .expect("response waiters lock")
        .remove(&command_id)
        .expect("registered materialization waiter")
        .send(materialization_result(
            &typed_command,
            ensure,
            "/worktrees/published-head-race",
        ))
        .expect("deliver materialization response");

    let (status, prepared) = tokio::time::timeout(Duration::from_secs(5), request_task)
        .await
        .expect("prepare completed after published-head race")
        .expect("join prepare request");
    assert_eq!(status, StatusCode::OK, "{prepared}");
    assert_eq!(
        prepared[0]["host_compute_endpoint_id"],
        compute_endpoint_id.to_string(),
        "{prepared}"
    );
    let preference: Option<Uuid> = sqlx::query_scalar!(
        "SELECT preferred_compute_endpoint_id FROM session_attachments WHERE id = $1",
        attached.attachment_id
    )
    .fetch_one(&pool)
    .await
    .expect("read attachment preference after published-head race");
    assert_eq!(preference, Some(compute_endpoint_id));
    let binding_ids: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT id FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2",
        attached.selected_context_id,
        compute_endpoint_id
    )
    .fetch_all(&pool)
    .await
    .expect("read finalized published-head binding");
    assert_eq!(binding_ids, vec![expected_binding_id]);
    let observation: (Option<String>, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        binding_ids[0]
    )
    .fetch_one(&pool)
    .await
    .expect("read finalized published-head observation");
    assert_eq!(observation, (Some(current_published_head), false));
}

#[tokio::test]
async fn prepare_keeps_an_unavailable_dirty_preference_host_affine() {
    prepare_dirty_preference(false).await;
}

#[tokio::test]
async fn prepare_adopts_the_existing_dirty_checkout_before_portability_checks() {
    prepare_dirty_preference(true).await;
}

async fn prepare_dirty_preference(adopt: bool) {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-dirty-preference-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let published_head = "b".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&published_head)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let compute_pool_id = seed_personal_authoring_pool(&pool, &seed, "dirty affinity").await;
    let preferred_generation = 71_i64;
    let alternate_generation = 72_i64;
    let preferred_endpoint_id = seed_connected_authoring_endpoint(
        &pool,
        &seed,
        compute_pool_id,
        attached.workspace_id,
        preferred_generation,
        "dirty-preferred",
    )
    .await;
    let alternate_endpoint_id = seed_connected_authoring_endpoint(
        &pool,
        &seed,
        compute_pool_id,
        attached.workspace_id,
        alternate_generation,
        "clean-alternate",
    )
    .await;
    if adopt {
        // Automatic continuity is a new endpoint on the same physical clone.
        sqlx::query!("UPDATE compute_endpoints target SET machine_id = source.machine_id FROM compute_endpoints source WHERE source.id = $1 AND target.id = $2", preferred_endpoint_id, alternate_endpoint_id)
            .execute(&pool).await.unwrap();
        sqlx::query!("UPDATE compute_endpoint_repository_mounts target SET local_path = source.local_path FROM compute_endpoint_repository_mounts source WHERE source.compute_endpoint_id = $1 AND target.compute_endpoint_id = $2 AND source.workspace_id = $3 AND target.workspace_id = $3", preferred_endpoint_id, alternate_endpoint_id, attached.workspace_id)
            .execute(&pool).await.unwrap();
    }
    let preferred_binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', \
                 '/worktrees/dirty-preferred', now())",
        preferred_binding_id,
        attached.selected_context_id,
        preferred_endpoint_id,
        attached.workspace_id
    )
    .execute(&pool)
    .await
    .expect("seed dirty preferred binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, true, now(), now(), now())",
        preferred_binding_id,
        attached.selected_context_id,
        preferred_generation,
        &published_head
    )
    .execute(&pool)
    .await
    .expect("seed dirty preferred observation");
    sqlx::query!(
        "UPDATE session_attachments \
         SET preferred_compute_endpoint_id = $2, updated_at = now() \
         WHERE id = $1",
        attached.attachment_id,
        preferred_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("select dirty preferred endpoint");
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_lease_expires_at = NULL \
         WHERE id = $1",
        preferred_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("disconnect dirty preferred endpoint");

    let runtime = RuntimePlaneState::default();
    let runtime_generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
        u64::try_from(alternate_generation).expect("positive generation"),
    )
    .expect("valid connection generation");
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id: alternate_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation: runtime_generation,
                workspace_ids: BTreeSet::from([attached.workspace_id]),
            },
            chrono::Utc::now(),
        )
        .expect("register alternate endpoint");
    let waiters = athena_control_api::endpoint_transport::new_response_waiters();
    let response_waiters = waiters.clone();
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(1);
    *runtime
        .endpoint_command_ingress
        .lock()
        .expect("endpoint command ingress lock") = Some(command_tx);
    let command_task = tokio::spawn(async move {
        use athena_proto::runtime::endpoint::v1::ManagedWorktreeFoundResult;
        let probe = tokio::time::timeout(Duration::from_secs(5), command_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(probe.compute_endpoint_id, alternate_endpoint_id);
        let typed = decode_endpoint_command(&probe.command_proto);
        let Some(endpoint_command::Payload::FindManagedWorktree(find)) = typed.payload.as_ref()
        else {
            panic!("expected adoption inspection");
        };
        assert!(!find.branch_name.is_empty());
        let discovered_path = "/worktrees/dirty-preferred".to_owned();
        probe
            .persisted
            .unwrap()
            .send(EndpointCommandPersistenceAck::Persisted)
            .unwrap();
        response_waiters
            .lock()
            .unwrap()
            .remove(&probe.command_id)
            .unwrap()
            .send(CommandResult {
                fence: None,
                command_id: typed.command_id,
                result_id: Uuid::new_v4().to_string(),
                outcome: Some(command_result::Outcome::ManagedWorktreeFound(
                    ManagedWorktreeFoundResult {
                        worktree_path: adopt.then_some(discovered_path.clone()),
                    },
                )),
            })
            .unwrap();
        if adopt {
            let command = tokio::time::timeout(Duration::from_secs(5), command_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let typed = decode_endpoint_command(&command.command_proto);
            let Some(endpoint_command::Payload::AdoptManagedWorktree(adoption)) =
                typed.payload.as_ref()
            else {
                panic!("expected adoption without checkout/reconstruction");
            };
            assert_eq!(adoption.worktree_path, discovered_path);
            command
                .persisted
                .unwrap()
                .send(EndpointCommandPersistenceAck::Persisted)
                .unwrap();
            response_waiters
                .lock()
                .unwrap()
                .remove(&command.command_id)
                .unwrap()
                .send(CommandResult {
                    fence: None,
                    command_id: typed.command_id.clone(),
                    result_id: Uuid::new_v4().to_string(),
                    outcome: Some(command_result::Outcome::Materialization(
                        MaterializationResult {
                            materialization: adoption.materialization.clone(),
                            materialized_path: discovered_path.clone(),
                            head_sha: Some("b".repeat(40)),
                            is_dirty: true,
                        },
                    )),
                })
                .unwrap();
            // Discovery refresh may still inspect the adopted checkout while
            // preparation settles.
            while let Some(command) = command_rx.recv().await {
                let typed = decode_endpoint_command(&command.command_proto);
                let Some(endpoint_command::Payload::GetMaterializationStatus(status)) =
                    typed.payload.as_ref()
                else {
                    // Discovery refresh can also issue commands after adoption.
                    continue;
                };
                command
                    .persisted
                    .unwrap()
                    .send(EndpointCommandPersistenceAck::Persisted)
                    .unwrap();
                response_waiters
                    .lock()
                    .unwrap()
                    .remove(&command.command_id)
                    .unwrap()
                    .send(CommandResult {
                        fence: None,
                        command_id: typed.command_id.clone(),
                        result_id: Uuid::new_v4().to_string(),
                        outcome: Some(command_result::Outcome::Materialization(
                            MaterializationResult {
                                materialization: status.materialization.clone(),
                                materialized_path: discovered_path.clone(),
                                head_sha: Some("b".repeat(40)),
                                is_dirty: true,
                            },
                        )),
                    })
                    .unwrap();
            }
        } else {
            assert!(
                tokio::time::timeout(Duration::from_millis(150), command_rx.recv())
                    .await
                    .is_err(),
                "a missing local checkout cannot authorize dirty portability"
            );
        }
    });
    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let app = prepare_router_with_waiters(&pool, runtime, waiters);
    let (status, prepared) = request_json(
        &app,
        Method::POST,
        format!(
            "/api/labs/{}/sessions/{}/prepare",
            seed.lab_id, seed.session_id
        ),
        &editor_token,
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{prepared}");
    if adopt {
        assert_eq!(prepared[0]["is_dirty"], true, "{prepared}");
        assert_eq!(prepared[0]["worktree_path"], "/worktrees/dirty-preferred");
        assert!(prepared[0]["preparation_failure"].is_null());
    } else {
        assert!(prepared[0]["preparation_failure"]["message"]
            .as_str()
            .unwrap()
            .contains("source checkout is dirty"));
    }
    if adopt && !command_task.is_finished() {
        command_task.abort();
        assert!(command_task.await.unwrap_err().is_cancelled());
    } else {
        command_task.await.unwrap();
    }
    let preference_after: Option<Uuid> = sqlx::query_scalar!(
        "SELECT preferred_compute_endpoint_id FROM session_attachments WHERE id = $1",
        attached.attachment_id
    )
    .fetch_one(&pool)
    .await
    .expect("read dirty preference after prepare");
    assert_eq!(
        preference_after,
        Some(if adopt {
            alternate_endpoint_id
        } else {
            preferred_endpoint_id
        })
    );
    let alternate_binding_exists: bool = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM context_materialization_bindings \
             WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
               AND binding_state = 'active' AND released_at IS NULL \
         ) AS \"value!\"",
        attached.selected_context_id,
        alternate_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("check alternate binding after dirty portability rejection");
    assert_eq!(alternate_binding_exists, adopt);
}

#[tokio::test]
async fn branch_selection_refreshes_dirty_observation_before_switching() {
    for live_dirty in [true, false] {
        branch_selection_observation_case(Some(live_dirty)).await;
    }
}

#[tokio::test]
async fn branch_selection_cannot_use_cached_observation_when_host_is_unavailable() {
    branch_selection_observation_case(None).await;
}

async fn branch_selection_observation_case(live_dirty: Option<bool>) {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-dirty-preference-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let published_head = "b".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&published_head)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let compute_pool_id = seed_personal_authoring_pool(&pool, &seed, "dirty affinity").await;
    let preferred_generation = 71_i64;
    let preferred_endpoint_id = seed_connected_authoring_endpoint(
        &pool,
        &seed,
        compute_pool_id,
        attached.workspace_id,
        preferred_generation,
        "dirty-preferred",
    )
    .await;
    let preferred_binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', \
                 '/worktrees/dirty-preferred', now())",
        preferred_binding_id,
        attached.selected_context_id,
        preferred_endpoint_id,
        attached.workspace_id
    )
    .execute(&pool)
    .await
    .expect("seed dirty preferred binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, true, now(), now(), now())",
        preferred_binding_id,
        attached.selected_context_id,
        preferred_generation,
        &published_head
    )
    .execute(&pool)
    .await
    .expect("seed dirty preferred observation");
    sqlx::query!(
        "UPDATE session_attachments \
         SET preferred_compute_endpoint_id = $2, updated_at = now() \
         WHERE id = $1",
        attached.attachment_id,
        preferred_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("select dirty preferred endpoint");

    let runtime = RuntimePlaneState::default();
    if live_dirty.is_some() {
        runtime
            .endpoints
            .register(
                athena_runtime_plane::EndpointRegistration {
                    compute_endpoint_id: preferred_endpoint_id,
                    lab_id: seed.lab_id,
                    connection_generation:
                        athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
                            preferred_generation as u64,
                        )
                        .unwrap(),
                    workspace_ids: BTreeSet::from([attached.workspace_id]),
                },
                chrono::Utc::now(),
            )
            .unwrap();
    }
    let waiters = athena_control_api::endpoint_transport::new_response_waiters();
    let response_waiters = waiters.clone();
    let (command_tx, mut command_rx) = tokio::sync::mpsc::channel(1);
    *runtime.endpoint_command_ingress.lock().unwrap() = Some(command_tx);
    let command_task = tokio::spawn(async move {
        let Some(is_dirty) = live_dirty else { return };
        let command = tokio::time::timeout(Duration::from_secs(10), command_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(command.compute_endpoint_id, preferred_endpoint_id);
        let typed = decode_endpoint_command(&command.command_proto);
        let Some(endpoint_command::Payload::GetMaterializationStatus(status)) =
            typed.payload.as_ref()
        else {
            panic!("selection must inspect current checkout first")
        };
        assert_eq!(
            status
                .materialization
                .as_ref()
                .unwrap()
                .context_materialization_binding_id,
            preferred_binding_id.to_string(),
        );
        command
            .persisted
            .unwrap()
            .send(EndpointCommandPersistenceAck::Persisted)
            .unwrap();
        response_waiters
            .lock()
            .unwrap()
            .remove(&command.command_id)
            .unwrap()
            .send(CommandResult {
                fence: None,
                command_id: typed.command_id.clone(),
                result_id: Uuid::new_v4().to_string(),
                outcome: Some(command_result::Outcome::Materialization(
                    MaterializationResult {
                        materialization: status.materialization.clone(),
                        materialized_path: "/worktrees/dirty-preferred".into(),
                        head_sha: Some(published_head),
                        is_dirty,
                    },
                )),
            })
            .unwrap();
    });
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .unwrap();
    let router = attachment_router_with_waiters(&pool, runtime, waiters);
    let (status, response) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}/selection",
            seed.lab_id, seed.session_id, attached.attachment_id
        ),
        &token,
        Some(json!({"branch_name": "feature/after-stash", "expected_version": 1})),
    )
    .await;
    command_task.await.unwrap();
    match live_dirty {
        Some(false) => {
            assert_eq!(status, StatusCode::OK, "{response}");
            assert_eq!(response["branch_name"], "feature/after-stash");
            assert_eq!(response["version"], 2);
        }
        Some(true) => {
            assert_eq!(status, StatusCode::CONFLICT, "{response}");
            assert!(response["failure"]["message"]
                .as_str()
                .unwrap()
                .contains("commit or stash"));
        }
        None => {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{response}");
            assert!(response["failure"]["message"]
                .as_str()
                .unwrap()
                .contains("no longer connected"));
        }
    }
    let current =
        athena_core_control_service::store::session_attachments::resolve_attachment_selection(
            &pool,
            seed.lab_id,
            seed.session_id,
            seed.editor_user_id,
            attached.attachment_id,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        current.selection_version,
        if live_dirty == Some(false) { 2 } else { 1 }
    );
    let mut tx = pool.begin().await.unwrap();
    assert!(!athena_core_control_service::store::session_attachment_mutations::attachment_mutation_in_progress_tx(
        &mut tx, attached.attachment_id,
    ).await.unwrap(), "selection must release its claim on success and failure");
}

#[tokio::test]
async fn attachment_branch_selection_requires_a_positive_version() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-default-selection-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let workspace_id = seed_workspace(&pool, &seed, None).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    let initial_version: i32 = sqlx::query_scalar!(
        "SELECT version FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        attached.attachment_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read initial attachment version");
    assert_eq!(initial_version, 1);

    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = attachment_router(&pool, RuntimePlaneState::default());
    let (status, selected) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}/selection",
            seed.lab_id, seed.session_id, attached.attachment_id
        ),
        &editor_token,
        Some(json!({
            "branch_name": "main",
            "expected_version": 0,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{selected}");
    assert_eq!(
        selected["failure"]["message"],
        "expected_version must be positive"
    );

    let persisted: (Uuid, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        attached.attachment_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read unchanged attachment");
    assert_eq!(persisted, (attached.selected_context_id, None, 1));
}

#[tokio::test]
async fn viewers_can_read_their_private_attachment_but_cannot_mutate_its_repo_state() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-viewer-attachment-mutation-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let workspace_id = seed_workspace(&pool, &seed, None).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.collaborator_user_id, workspace_id)
            .await;
    let auth = AuthConfig::default();
    let (viewer_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &auth,
        seed.collaborator_user_id,
    )
    .await
    .expect("viewer token");
    let router = prepare_router(&pool, RuntimePlaneState::default());
    let attachment_uri = format!(
        "/api/labs/{}/sessions/{}/attachments/{}",
        seed.lab_id, seed.session_id, attached.attachment_id
    );
    let attachment_collection_uri = format!(
        "/api/labs/{}/sessions/{}/attachments",
        seed.lab_id, seed.session_id
    );

    let (read_status, read) = request_json(
        &attachment_router(&pool, RuntimePlaneState::default()),
        Method::GET,
        attachment_collection_uri,
        &viewer_token,
        None,
    )
    .await;
    assert_eq!(read_status, StatusCode::OK, "{read}");
    assert_eq!(read.as_array().map(Vec::len), Some(1));
    assert_eq!(read[0]["attachment_id"], attached.attachment_id.to_string());

    let (status, denied) = request_json(
        &router,
        Method::POST,
        format!("{attachment_uri}/commit"),
        &viewer_token,
        Some(json!({"message": null})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");

    let persisted: i32 = sqlx::query_scalar!(
        "SELECT version FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        attached.attachment_id,
        seed.collaborator_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read viewer attachment after denied mutations");
    assert_eq!(persisted, 1);
}

#[tokio::test]
async fn branch_selection_commits_hostlessly_without_a_published_head_or_daemon() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-hostless-selection-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let workspace_id = seed_workspace(&pool, &seed, None).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;

    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let runtime = RuntimePlaneState::default();
    let owner_subscriber_id = Uuid::new_v4();
    let peer_subscriber_id = Uuid::new_v4();
    let lab_subscriber_id = Uuid::new_v4();
    {
        let subscribe = |keys, id| {
            runtime
                .live_events
                .subscribe("user-notifications", keys, id)
                .unwrap()
        };
        subscribe([seed.editor_user_id], owner_subscriber_id);
        subscribe([seed.collaborator_user_id], peer_subscriber_id);
        runtime
            .live_events
            .subscribe("lab-notifications", [seed.lab_id], lab_subscriber_id)
            .unwrap();
    }
    let router = attachment_router(&pool, runtime.clone());
    let branch_name = "feature/hostless-selection";
    let (status, selected) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}/selection",
            seed.lab_id, seed.session_id, attached.attachment_id
        ),
        &editor_token,
        Some(json!({
            "branch_name": branch_name,
            "expected_version": 1,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(selected["branch_name"], branch_name);
    assert_eq!(selected["version"], 2);
    assert_eq!(selected["state"], "pending_initialization");
    assert_eq!(selected["host_compute_endpoint_id"], Value::Null);

    let committed: (String, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT context.branch_name, attachment.preferred_compute_endpoint_id, attachment.version \
         FROM session_attachments attachment \
         JOIN authoring_contexts context \
           ON context.id = attachment.selected_authoring_context_id \
         WHERE attachment.id = $1 AND attachment.user_id = $2",
        attached.attachment_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read committed hostless branch selection");
    assert_eq!(committed, (branch_name.to_string(), None, 2));
    let published_head_exists: bool = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM published_branch_heads \
             WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3) AS \"value!\"",
        seed.lab_id,
        &attached.repo_id,
        branch_name
    )
    .fetch_one(&pool)
    .await
    .expect("check absent published head");
    assert!(!published_head_exists);

    {
        let owner_event = runtime
            .live_events
            .next("user-notifications", owner_subscriber_id)
            .envelope
            .expect("branch selection owner notification");
        assert_eq!(owner_event.key, seed.editor_user_id);
        assert!(owner_event
            .payload
            .get("sessionCollectionInvalidated")
            .is_some());
        assert_eq!(
            owner_event.payload["sessionCollectionInvalidated"]["labId"],
            seed.lab_id.to_string()
        );
        assert_eq!(
            owner_event.payload["sessionCollectionInvalidated"]["sessionId"],
            seed.session_id.to_string()
        );
        assert!(runtime
            .live_events
            .next("user-notifications", peer_subscriber_id)
            .envelope
            .is_none());
        assert!(runtime
            .live_events
            .next("lab-notifications", lab_subscriber_id)
            .envelope
            .is_none());
    }

    let (noop_status, noop) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}/selection",
            seed.lab_id, seed.session_id, attached.attachment_id
        ),
        &editor_token,
        Some(json!({
            "branch_name": branch_name,
            "expected_version": 2,
        })),
    )
    .await;
    assert_eq!(noop_status, StatusCode::OK, "{noop}");
    assert_eq!(noop["version"], 2);
    assert!(runtime
        .live_events
        .next("user-notifications", owner_subscriber_id)
        .envelope
        .is_none());

    let (stale_status, stale) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}/selection",
            seed.lab_id, seed.session_id, attached.attachment_id
        ),
        &editor_token,
        Some(json!({
            "branch_name": "main",
            "expected_version": 1,
        })),
    )
    .await;
    assert_eq!(stale_status, StatusCode::CONFLICT, "{stale}");
    assert!(runtime
        .live_events
        .next("user-notifications", owner_subscriber_id)
        .envelope
        .is_none());
}

#[tokio::test]
async fn branch_selection_returns_committed_pending_projection_after_placement_failure() {
    let Some(pool) = connect().await else { return };
    std::env::set_var(
        "ATHENA_CONTROL_API_SECRET_KEY",
        "shared-session-selection-pg-secret",
    );
    let seed = seed_shared_session(&pool).await;
    let main_head = "a".repeat(40);
    let feature_head = "b".repeat(40);
    let workspace_id = seed_workspace(&pool, &seed, Some(&main_head)).await;
    let attached =
        attach_workspace_to_seed_session(&pool, &seed, seed.editor_user_id, workspace_id).await;
    sqlx::query!(
        "INSERT INTO published_branch_heads \
             (id, lab_id, repo_id, branch_name, commit_sha) \
         VALUES ($1, $2, $3, 'feature/shared-inspection', $4)",
        Uuid::new_v4(),
        seed.lab_id,
        &attached.repo_id,
        &feature_head
    )
    .execute(&pool)
    .await
    .expect("seed selected branch head");

    let compute_pool_id = Uuid::new_v4();
    let compute_endpoint_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'selection failure', '{}'::jsonb)",
        compute_pool_id,
        seed.lab_id,
        seed.editor_user_id
    )
    .execute(&pool)
    .await
    .expect("seed personal compute pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, disconnected_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, \
                 'selection failure', 'disconnected', '{}'::jsonb, now())",
        compute_endpoint_id,
        compute_pool_id,
        seed.editor_user_id,
        format!("selection-failure-{compute_endpoint_id}"),
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("seed durably disconnected endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, '/repos/shared', 'origin')",
        Uuid::new_v4(),
        compute_endpoint_id,
        attached.workspace_id
    )
    .execute(&pool)
    .await
    .expect("seed endpoint repository mount");

    // The live registry makes this endpoint eligible for placement selection,
    // while its durable disconnected state deterministically rejects the
    // post-CAS placement preflight.
    let runtime = RuntimePlaneState::default();
    let connection_generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(41)
        .expect("positive test connection generation");
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id,
                lab_id: seed.lab_id,
                connection_generation,
                workspace_ids: BTreeSet::from([attached.workspace_id]),
            },
            chrono::Utc::now(),
        )
        .expect("register intentionally inconsistent live endpoint");

    let auth = AuthConfig::default();
    let (editor_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("editor token");
    let router = attachment_router(&pool, runtime);
    let (status, selected) = request_json(
        &router,
        Method::PUT,
        format!(
            "/api/labs/{}/sessions/{}/attachments/{}/selection",
            seed.lab_id, seed.session_id, attached.attachment_id
        ),
        &editor_token,
        Some(json!({
            "branch_name": "feature/shared-inspection",
            "expected_version": 1,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(selected["branch_name"], "feature/shared-inspection");
    assert_eq!(selected["version"], 2);
    assert_eq!(selected["state"], "pending_initialization");
    assert_eq!(selected["host_compute_endpoint_id"], Value::Null);

    let committed: (String, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT context.branch_name, attachment.preferred_compute_endpoint_id, attachment.version \
         FROM session_attachments attachment \
         JOIN authoring_contexts context \
           ON context.id = attachment.selected_authoring_context_id \
         WHERE attachment.id = $1 AND attachment.user_id = $2",
        attached.attachment_id,
        seed.editor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read committed branch selection");
    assert_eq!(
        committed,
        ("feature/shared-inspection".to_string(), None, 2)
    );
}

#[tokio::test]
async fn agent_rename_rejects_revoked_browser_membership() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "agent-rename-pg-secret");
    let seed = seed_shared_session(&pool).await;
    let team_id = athena_core_control_service::store::lab_access::lab_team_id(&pool, seed.lab_id)
        .await
        .expect("lab team");
    sqlx::query!(
        "DELETE FROM team_members WHERE team_id = $1 AND user_id = $2",
        team_id,
        seed.editor_user_id,
    )
    .execute(&pool)
    .await
    .expect("use explicit lab membership without inherited team access");
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.editor_user_id)
            .await
            .expect("browser token");
    let router = router(&pool);
    let uri = format!(
        "/api/labs/{}/sessions/{}/agents/{}/title",
        seed.lab_id, seed.session_id, seed.editor_transcript_id,
    );
    let (status, body) = request_json(
        &router,
        Method::PUT,
        uri.clone(),
        &token,
        Some(json!({"title": "Renamed Agent"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["agent"]["displayName"], "Renamed Agent");
    assert_eq!(
        body["session"]["session"]["id"],
        seed.session_id.to_string()
    );
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.editor_user_id,
    )
    .execute(&pool)
    .await
    .expect("revoke lab access");
    let (status, body) = request_json(
        &router,
        Method::PUT,
        uri,
        &token,
        Some(json!({"title": "Forbidden rename"})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body.get("session").is_none(),
        "must not expose session summary"
    );
    assert!(body.get("agent").is_none(), "must not expose Agent summary");
    let snapshot = athena_core_control_service::store::session_live::agent_snapshot(
        &pool,
        seed.session_id,
        seed.editor_transcript_id,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snapshot.transcript.title.as_deref(), Some("Renamed Agent"));
}
