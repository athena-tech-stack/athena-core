mod branch_provenance;
mod branches;
mod cleanup;
mod delegation;
mod inference;
mod mcp_repl;
mod preparation_projection;
mod repo_usage;
mod retirement;
mod streams;

use std::{sync::Arc, time::Duration};

use athena_core_control::normalize_repo_identity;
use athena_core_control_service::store::PgCoreControlStore;
use athena_proto::{common::v1 as common_pb, google::rpc as rpc_pb, session::v1 as pb};
use athena_runtime_plane_service::state::RuntimePlaneState;
use prost::Message;
use sqlx::{postgres::PgPoolOptions, PgPool};
use tokio::net::TcpListener;
use tonic::{metadata::MetadataValue, Code, Request};
use uuid::Uuid;

use crate::{
    auth::AuthConfig,
    auth_routes::issue_browser_session,
    endpoint_transport::new_response_waiters,
    runtime::RuntimeWorkerGateway,
    session_api::{grpc::grpc_services, SessionApplication},
};

struct ActionCredentials {
    execution_attempt_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    dispatch_id: String,
    capability: String,
}

struct Seed {
    owner_user_id: Uuid,
    peer_user_id: Uuid,
    outsider_user_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
    platform_model_key: String,
    platform_route_id: Uuid,
    team_connection_name: String,
    team_route_id: Uuid,
    owner_attachment_ids: [Uuid; 2],
    peer_attachment_id: Uuid,
    canonical_refs: [String; 2],
    action: ActionCredentials,
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(8)
            .connect(&url)
            .await
            .expect("connect mounted Session gRPC test database"),
    )
}

async fn seed(pool: &PgPool) -> Seed {
    seed_with_run_origin(pool, false).await
}

async fn seed_with_run_origin(pool: &PgPool, from_session: bool) -> Seed {
    let owner_user_id = Uuid::new_v4();
    let peer_user_id = Uuid::new_v4();
    let outsider_user_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    for (user_id, label) in [
        (owner_user_id, "owner"),
        (peer_user_id, "peer"),
        (outsider_user_id, "outsider"),
    ] {
        crate::test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("session-grpc-{label}-{unique}@example.test"),
        )
        .await;
    }

    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Session gRPC', $2)",
        team_id,
        format!("session-grpc-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed mounted gRPC team");
    for user_id in [owner_user_id, peer_user_id] {
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role) \
             VALUES ($1, $2, $3, 'member')",
            Uuid::new_v4(),
            team_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed mounted gRPC team member");
    }

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Session gRPC', $4, 'main')",
        lab_id,
        owner_user_id,
        team_id,
        format!("session-grpc-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed mounted gRPC lab");
    for (user_id, role) in [(owner_user_id, "admin"), (peer_user_id, "viewer")] {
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
        .expect("seed mounted gRPC lab member");
    }

    let platform_connection_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, bootstrap_key, name, endpoint_url, auth_mode, secret_source, \
              is_active, created_by, created_at, updated_at) \
         VALUES ($1, 'installation', $2, $3, 'https://platform.example.test/v1', \
                 'none', 'none', true, $4, now(), now())",
        platform_connection_id,
        format!("session-grpc-connection-{unique}"),
        format!("Session platform {unique}"),
        owner_user_id,
    )
    .execute(pool)
    .await
    .expect("seed platform inference connection");
    let platform_model_id = Uuid::new_v4();
    let platform_model_key = format!("session-model-{unique}");
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, bootstrap_key, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order, \
              created_at, updated_at) \
         VALUES ($1, 'installation', $2, $3, $3, 'Session model', 'test', \
                 100000, 90000, true, 10000, now(), now())",
        platform_model_id,
        format!("session-grpc-model-{unique}"),
        platform_model_key,
    )
    .execute(pool)
    .await
    .expect("seed platform model");
    let platform_route_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, bootstrap_key, adapter, \
              is_active, sort_order, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 'openai_chat_completions', \
                 true, 10000, now(), now())",
        platform_route_id,
        platform_model_id,
        platform_connection_id,
        format!("session-grpc-route-{unique}"),
    )
    .execute(pool)
    .await
    .expect("seed platform model route");
    let team_connection_id = Uuid::new_v4();
    let team_connection_name = format!("Session inference {unique}");
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, \
              is_active, created_by, created_at, updated_at) \
         VALUES ($1, 'team', $2, $3, 'https://inference.example.test/v1', \
                 'none', 'none', true, $4, now(), now())",
        team_connection_id,
        team_id,
        team_connection_name,
        owner_user_id,
    )
    .execute(pool)
    .await
    .expect("seed named team inference connection");
    let team_route_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, \
              is_active, sort_order, created_at, updated_at) \
         VALUES ($1, $2, $3, 'openai_chat_completions', \
                 true, 10000, now(), now())",
        team_route_id,
        platform_model_id,
        team_connection_id,
    )
    .execute(pool)
    .await
    .expect("seed named team model route");

    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'mounted Session transport', 0, 0, 0, 0)",
        session_id,
        lab_id,
        owner_user_id
    )
    .execute(pool)
    .await
    .expect("seed mounted gRPC Session");

    let repo_urls = [
        format!("https://github.com/athena-{unique}/alpha.git"),
        format!("https://github.com/athena-{unique}/beta.git"),
    ];
    let canonical_refs = repo_urls
        .each_ref()
        .map(|repo_url| normalize_repo_identity(repo_url));
    let workspace_ids = [Uuid::new_v4(), Uuid::new_v4()];
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'alpha', $3)",
        workspace_ids[0],
        lab_id,
        &repo_urls[0]
    )
    .execute(pool)
    .await
    .expect("seed alpha workspace");
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'beta', $3)",
        workspace_ids[1],
        lab_id,
        &repo_urls[1]
    )
    .execute(pool)
    .await
    .expect("seed beta workspace");

    let context_ids = [Uuid::new_v4(), Uuid::new_v4()];
    for index in 0..2 {
        sqlx::query!(
            "INSERT INTO authoring_contexts \
                 (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
             VALUES ($1, $2, $3, $4, $5, 'main', 'main')",
            context_ids[index],
            lab_id,
            workspace_ids[index],
            &canonical_refs[index],
            &repo_urls[index]
        )
        .execute(pool)
        .await
        .expect("seed selected authoring context");
        sqlx::query!(
            "INSERT INTO authoring_context_verification_states \
                 (id, authoring_context_id) VALUES ($1, $2)",
            Uuid::new_v4(),
            context_ids[index]
        )
        .execute(pool)
        .await
        .expect("seed selected context verification");
    }

    // Insert in the opposite order from the public position to prove the
    // mounted projection uses the caller-private ordering owner.
    let owner_attachment_ids = [Uuid::new_v4(), Uuid::new_v4()];
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 1, 'main', $5)",
        owner_attachment_ids[1],
        session_id,
        owner_user_id,
        workspace_ids[1],
        context_ids[1]
    )
    .execute(pool)
    .await
    .expect("seed owner position one");
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        owner_attachment_ids[0],
        session_id,
        owner_user_id,
        workspace_ids[0],
        context_ids[0]
    )
    .execute(pool)
    .await
    .expect("seed owner position zero");

    let peer_attachment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        peer_attachment_id,
        session_id,
        peer_user_id,
        workspace_ids[1],
        context_ids[1]
    )
    .execute(pool)
    .await
    .expect("seed peer-private attachment");

    // A tempting hidden controller Agent exists, but the action Run deliberately
    // has no launch provenance. GetOriginSession must not fall back to this row.
    let agent_id = Uuid::new_v4();
    let unrelated_controller_run_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, visible, controller_run_id, controller_node_id, \
              ordinal, model_route_id, approval_mode, \
              starter_preview, status, pending_directive_count, created_at) \
         SELECT $1, $2, $3, false, $4, 'unrelated-controller', 1, route.id, 'ask', \
                'No origin fallback', 'idle', 0, now() \
         FROM model_routes route ORDER BY route.sort_order, route.id LIMIT 1",
        agent_id,
        session_id,
        owner_user_id,
        unrelated_controller_run_id,
    )
    .execute(pool)
    .await
    .expect("seed unrelated Agent");

    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, $4, '{}'::jsonb, now())",
        compute_pool_id,
        lab_id,
        owner_user_id,
        format!("session-grpc-action-pool-{compute_pool_id}"),
    )
    .execute(pool)
    .await
    .expect("seed action compute pool");

    let compute_endpoint_id = Uuid::new_v4();
    let connection_generation = 1_i64;
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connection_generation, created_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, $6, 'connected', '{}'::jsonb, $7, now())",
        compute_endpoint_id,
        compute_pool_id,
        owner_user_id,
        format!("session-grpc-action-machine-{compute_endpoint_id}"),
        Uuid::new_v4(),
        format!("session-grpc-action-endpoint-{compute_endpoint_id}"),
        connection_generation,
    )
    .execute(pool)
    .await
    .expect("seed action compute endpoint");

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
    .expect("seed action compute endpoint backend");

    let experiment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO experiments \
             (id, lab_id, name, status, plan, created_by, created_at) \
         VALUES ($1, $2, $3, 'active', '{}'::jsonb, $4, now())",
        experiment_id,
        lab_id,
        format!("session-grpc-action-experiment-{experiment_id}"),
        owner_user_id,
    )
    .execute(pool)
    .await
    .expect("seed action experiment");

    let run_id = Uuid::new_v4();
    let launch_source = serde_json::json!({
        "kind": "published_ref",
        "repo_id": canonical_refs[0].clone(),
        "repo_url": repo_urls[0].clone(),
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
        lab_id,
        experiment_id,
        owner_user_id,
        launch_source,
        from_session.then_some(session_id),
        None::<Uuid>,
        format!("session-grpc-action-run-{run_id}"),
        1_i32,
    )
    .execute(pool)
    .await
    .expect("seed action Run");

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
    .expect("seed action execution plan");

    let execution_attempt_id = Uuid::new_v4();
    let dispatch_id = format!("session-grpc-action-dispatch-{execution_attempt_id}");
    let capability = format!("session-grpc-action-token-{execution_attempt_id}");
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
        execution_plan_id,
        run_id,
        "root",
        1_i32,
        dispatch_id,
        capability,
        connection_generation,
        compute_pool_id,
        compute_endpoint_id,
        compute_endpoint_backend_id,
    )
    .execute(pool)
    .await
    .expect("seed action execution attempt");

    Seed {
        owner_user_id,
        peer_user_id,
        outsider_user_id,
        lab_id,
        session_id,
        agent_id,
        platform_model_key,
        platform_route_id,
        team_connection_name,
        team_route_id,
        owner_attachment_ids,
        peer_attachment_id,
        canonical_refs,
        action: ActionCredentials {
            execution_attempt_id,
            compute_endpoint_id,
            compute_endpoint_backend_id,
            dispatch_id,
            capability,
        },
    }
}

fn human_request<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))
            .expect("valid browser authorization metadata"),
    );
    request
}

fn action_request<T>(message: T, action: &ActionCredentials) -> Request<T> {
    let mut request = Request::new(message);
    for (name, value) in [
        ("authorization", format!("Bearer {}", action.capability)),
        ("x-athena-dispatch-id", action.dispatch_id.clone()),
        (
            "x-athena-execution-attempt-id",
            action.execution_attempt_id.to_string(),
        ),
        (
            "x-athena-compute-endpoint-id",
            action.compute_endpoint_id.to_string(),
        ),
        (
            "x-athena-compute-endpoint-backend-id",
            action.compute_endpoint_backend_id.to_string(),
        ),
    ] {
        request.metadata_mut().insert(
            name,
            MetadataValue::try_from(value).expect("valid action authorization metadata"),
        );
    }
    request
}

fn rpc_error_reason(status: &tonic::Status) -> String {
    let detail = rpc_pb::Status::decode(status.details()).expect("decode google.rpc.Status");
    detail
        .details
        .iter()
        .find(|detail| detail.type_url.ends_with("athena.common.v1.Failure"))
        .map(|detail| common_pb::Failure::decode(detail.value.as_slice()))
        .transpose()
        .expect("decode athena.common.v1.Failure")
        .expect("athena.common.v1.Failure detail")
        .code
}

async fn mount_services(
    pool: &PgPool,
    auth: &AuthConfig,
) -> (SessionApplication, String, tokio::task::JoinHandle<()>) {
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
    let router = grpc_services(application.clone(), auth.clone(), 60).into_axum_router();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mounted Session gRPC server");
    let address = listener.local_addr().expect("mounted server address");
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("serve mounted Session gRPC router");
    });

    let endpoint = format!("http://{address}");
    (application, endpoint, server)
}

#[tokio::test]
async fn mounted_generated_services_preserve_repo_authority_private_order_and_exact_origin() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let owner_token = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .expect("issue owner browser session")
        .0;
    let peer_token = issue_browser_session(&pool, &auth, seed.peer_user_id)
        .await
        .expect("issue peer browser session")
        .0;
    let outsider_token = issue_browser_session(&pool, &auth, seed.outsider_user_id)
        .await
        .expect("issue outsider browser session")
        .0;

    let (_, endpoint, server) = mount_services(&pool, &auth).await;
    let mut repo_client = pb::repo_service_client::RepoServiceClient::connect(endpoint.clone())
        .await
        .expect("connect generated Repo client");
    let alternate_ref = seed.canonical_refs[0].replacen('/', ":", 1);
    let repo = repo_client
        .get_repo(human_request(
            pb::GetRepoRequest {
                lab_id: Some(seed.lab_id.to_string()),
                canonical_ref: format!("git@{alternate_ref}.git"),
            },
            &owner_token,
        ))
        .await
        .expect("resolve canonical repository through mounted generated client")
        .into_inner();
    assert_eq!(repo.canonical_ref, seed.canonical_refs[0]);
    assert_eq!(repo.name, "alpha");

    let unknown = repo_client
        .get_repo(human_request(
            pb::GetRepoRequest {
                lab_id: Some(seed.lab_id.to_string()),
                canonical_ref: "https://github.com/athena/not-present.git".to_string(),
            },
            &owner_token,
        ))
        .await
        .expect_err("unknown repository must not synthesize a resource");
    assert_eq!(unknown.code(), Code::NotFound);
    assert_eq!(rpc_error_reason(&unknown), "repo_not_found");

    let unauthorized = repo_client
        .get_repo(human_request(
            pb::GetRepoRequest {
                lab_id: Some(seed.lab_id.to_string()),
                canonical_ref: seed.canonical_refs[0].clone(),
            },
            &outsider_token,
        ))
        .await
        .expect_err("non-member must not inspect lab repositories");
    assert_eq!(unauthorized.code(), Code::PermissionDenied);

    let action_repo = repo_client
        .get_repo(action_request(
            pb::GetRepoRequest {
                lab_id: None,
                canonical_ref: seed.canonical_refs[1].clone(),
            },
            &seed.action,
        ))
        .await
        .expect("action metadata derives the exact parent Run lab")
        .into_inner();
    assert_eq!(action_repo.canonical_ref, seed.canonical_refs[1]);

    let mut session_client =
        pb::session_service_client::SessionServiceClient::connect(endpoint.clone())
            .await
            .expect("connect generated Session client");
    let owner_session = session_client
        .get_session(human_request(
            pb::GetSessionRequest {
                session_id: seed.session_id.to_string(),
            },
            &owner_token,
        ))
        .await
        .expect("owner mounted Session read")
        .into_inner();
    let actual_owner_attachment_ids = owner_session
        .repos
        .iter()
        .map(|repo| repo.id.clone())
        .collect::<Vec<_>>();
    let expected_owner_attachment_ids = seed
        .owner_attachment_ids
        .iter()
        .map(Uuid::to_string)
        .collect::<Vec<_>>();
    assert_eq!(actual_owner_attachment_ids, expected_owner_attachment_ids);
    assert_eq!(
        owner_session
            .repos
            .iter()
            .map(|repo| repo.position)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );

    let peer_session = session_client
        .get_session(human_request(
            pb::GetSessionRequest {
                session_id: seed.session_id.to_string(),
            },
            &peer_token,
        ))
        .await
        .expect("peer mounted Session read")
        .into_inner();
    assert_eq!(peer_session.repos.len(), 1);
    assert_eq!(
        peer_session.repos[0].id,
        seed.peer_attachment_id.to_string()
    );
    assert!(
        peer_session.repos.iter().all(|repo| !seed
            .owner_attachment_ids
            .iter()
            .any(|id| repo.id == id.to_string())),
        "shared Session reads must not expose another caller's attachments"
    );

    let reconcile = pb::ReconcileSessionRepoRequest {
        session_id: seed.session_id.to_string(),
        attachment_id: seed.owner_attachment_ids[0].to_string(),
        expected_selection_version: owner_session.repos[0].selection_version,
        mode: pb::SessionRepoReconcileMode::FfOnly as i32,
        expected_remote_head_sha: None,
    };
    let private = session_client
        .reconcile_session_repo(human_request(reconcile.clone(), &peer_token))
        .await
        .expect_err("cannot reconcile another caller's attachment");
    assert_eq!(private.code(), Code::NotFound);

    let viewer = session_client
        .reconcile_session_repo(human_request(
            pb::ReconcileSessionRepoRequest {
                attachment_id: seed.peer_attachment_id.to_string(),
                expected_selection_version: peer_session.repos[0].selection_version,
                ..reconcile.clone()
            },
            &peer_token,
        ))
        .await
        .expect_err("a viewer cannot mutate its checkout");
    assert_eq!(viewer.code(), Code::PermissionDenied);

    let mut unrelated_reconcile = action_request(reconcile.clone(), &seed.action);
    unrelated_reconcile.set_timeout(Duration::from_millis(150));
    let unrelated_action = session_client
        .reconcile_session_repo(unrelated_reconcile)
        .await
        .expect_err("authorized reconciliation waits for offline compute");
    assert!(matches!(
        unrelated_action.code(),
        Code::Cancelled | Code::DeadlineExceeded
    ));

    let stale = session_client
        .reconcile_session_repo(human_request(
            pb::ReconcileSessionRepoRequest {
                expected_selection_version: reconcile.expected_selection_version + 1,
                ..reconcile.clone()
            },
            &owner_token,
        ))
        .await
        .expect_err("stale selection is rejected before claiming");
    assert_eq!(stale.code(), Code::FailedPrecondition);

    let mut owner_reconcile = human_request(reconcile.clone(), &owner_token);
    owner_reconcile.set_timeout(Duration::from_millis(150));
    let unprepared = session_client
        .reconcile_session_repo(owner_reconcile)
        .await
        .expect_err("offline reconciliation waits for placement");
    assert!(matches!(
        unprepared.code(),
        Code::Cancelled | Code::DeadlineExceeded
    ));

    let prepare = pb::PrepareSessionRepoRequest {
        session_id: seed.session_id.to_string(),
        attachment_id: seed.owner_attachment_ids[0].to_string(),
        expected_selection_version: reconcile.expected_selection_version,
    };
    let private = session_client
        .prepare_session_repo(human_request(prepare.clone(), &peer_token))
        .await
        .expect_err("viewer cannot prepare a private attachment");
    assert_eq!(private.code(), Code::PermissionDenied);
    let mut action_prepare = action_request(prepare.clone(), &seed.action);
    action_prepare.set_timeout(Duration::from_millis(100));
    let pending_action = session_client
        .prepare_session_repo(action_prepare)
        .await
        .expect_err("a lab-scoped controller waits for unavailable compute");
    assert!(
        matches!(
            pending_action.code(),
            Code::Cancelled | Code::DeadlineExceeded
        ),
        "{pending_action:?}"
    );
    let stale = session_client
        .prepare_session_repo(human_request(
            pb::PrepareSessionRepoRequest {
                expected_selection_version: prepare.expected_selection_version + 1,
                ..prepare.clone()
            },
            &owner_token,
        ))
        .await
        .expect_err("stale preparation selection must be rejected");
    assert_eq!(stale.code(), Code::FailedPrecondition);
    let mut pending_prepare = human_request(prepare, &owner_token);
    pending_prepare.set_timeout(Duration::from_millis(100));
    let pending = session_client
        .prepare_session_repo(pending_prepare)
        .await
        .expect_err("no compute must not return a ready repository");
    assert!(
        matches!(pending.code(), Code::Cancelled | Code::DeadlineExceeded),
        "{pending:?}"
    );

    let child_session = session_client
        .create_session(action_request(
            pb::CreateSessionRequest {
                repos: vec![pb::RequestedRepoSelection {
                    canonical_ref: seed.canonical_refs[0].clone(),
                    branch_name: "main".to_string(),
                }],
                idempotency_key: "reconcile-controller-child".to_string(),
                ..Default::default()
            },
            &seed.action,
        ))
        .await
        .expect("controller creates its own Session")
        .into_inner();
    let mut child_reconcile = action_request(
        pb::ReconcileSessionRepoRequest {
            session_id: child_session.id,
            attachment_id: child_session.repos[0].id.clone(),
            expected_selection_version: child_session.repos[0].selection_version,
            ..reconcile.clone()
        },
        &seed.action,
    );
    child_reconcile.set_timeout(Duration::from_millis(150));
    let child_unprepared = session_client
        .reconcile_session_repo(child_reconcile)
        .await
        .expect_err("authorized controller waits for offline compute");
    assert!(matches!(
        child_unprepared.code(),
        Code::Cancelled | Code::DeadlineExceeded
    ));

    let missing_origin = session_client
        .get_origin_session(action_request(pb::GetOriginSessionRequest {}, &seed.action))
        .await
        .expect_err("origin lookup must not fall back to an unrelated Agent");
    assert_eq!(missing_origin.code(), Code::FailedPrecondition);
    assert_eq!(
        rpc_error_reason(&missing_origin),
        "run_has_no_origin_session"
    );

    let mut agent_client = pb::agent_service_client::AgentServiceClient::connect(endpoint)
        .await
        .expect("connect generated Agent client");
    let selected_agent = agent_client
        .create_agent(human_request(
            pb::CreateAgentRequest {
                thinking: None,
                session_id: seed.session_id.to_string(),
                approval_mode: Some(athena_proto::common::v1::AgentApprovalMode::Edits as i32),
                idempotency_key: "mounted-platform-model-selector".to_string(),
                model_route_id: None,
                model_selector: Some(pb::AgentModelSelector {
                    model_key: seed.platform_model_key.clone(),
                    connection_name: None,
                }),
                authority: None,
                memory_namespaces: None,
                title: None,
            },
            &owner_token,
        ))
        .await
        .expect("create Agent through the platform model selector")
        .into_inner();
    assert_eq!(
        selected_agent.model_route_id,
        seed.platform_route_id.to_string()
    );
    assert_eq!(
        selected_agent.authority,
        Some(athena_proto::common::v1::AgentAuthority {
            authority: Some(athena_proto::common::v1::agent_authority::Authority::Owner(
                athena_proto::common::v1::AgentOwnerAuthority {},
            ),),
        })
    );

    let selected_agent = agent_client
        .set_agent_model(human_request(
            pb::SetAgentModelRequest {
                thinking: None,
                agent_id: selected_agent.id.clone(),
                idempotency_key: "mounted-team-model-selector".to_string(),
                model_route_id: String::new(),
                model_selector: Some(pb::AgentModelSelector {
                    model_key: seed.platform_model_key.clone(),
                    connection_name: Some(seed.team_connection_name.clone()),
                }),
            },
            &owner_token,
        ))
        .await
        .expect("reselect the same model through a named team connection")
        .into_inner();
    assert_eq!(
        selected_agent.model_route_id,
        seed.team_route_id.to_string()
    );
    let context_generation = sqlx::query_scalar!(
        "SELECT context_generation AS \"context_generation!\" \
         FROM session_transcripts WHERE id = $1",
        Uuid::parse_str(&selected_agent.id).expect("selected Agent UUID"),
    )
    .fetch_one(&pool)
    .await
    .expect("read selected Agent context generation");
    assert_eq!(context_generation, 2);

    let exact_hidden_controller_agent = agent_client
        .get_agent(human_request(
            pb::GetAgentRequest {
                agent_id: seed.agent_id.to_string(),
            },
            &owner_token,
        ))
        .await
        .expect("an exact authorized link resolves an unlisted controller Agent")
        .into_inner();
    assert_eq!(exact_hidden_controller_agent.id, seed.agent_id.to_string());
    let owner_agent_list = agent_client
        .list_agents(human_request(
            pb::ListAgentsRequest {
                include_unlisted: false,
                session_id: seed.session_id.to_string(),
                page: None,
            },
            &owner_token,
        ))
        .await
        .expect("list the owner's ordinary Agent collection")
        .into_inner();
    assert_eq!(owner_agent_list.agents.len(), 1);
    assert_eq!(owner_agent_list.agents[0].id, selected_agent.id);
    assert_ne!(owner_agent_list.agents[0].id, seed.agent_id.to_string());

    // Exercise mounted gRPC SetAgentRole + scoped Lab API key pinning & ceiling.
    let editor_key = PgCoreControlStore::new(pool.clone())
        .create_lab_credential(
            seed.lab_id,
            seed.owner_user_id,
            athena_core_control::ApiCredentialKind::LabApiKey,
            "Mounted Editor Key",
            athena_core_control::LabRoleRef::built_in(athena_core_control::LabRole::Editor),
            None,
        )
        .await
        .expect("create mounted editor lab key");
    let key_agent = agent_client
        .create_agent(human_request(
            pb::CreateAgentRequest {
                thinking: None,
                session_id: seed.session_id.to_string(),
                approval_mode: Some(athena_proto::common::v1::AgentApprovalMode::Edits as i32),
                idempotency_key: "mounted-lab-key-agent".to_string(),
                model_route_id: None,
                model_selector: Some(pb::AgentModelSelector {
                    model_key: seed.platform_model_key.clone(),
                    connection_name: None,
                }),
                authority: None,
                memory_namespaces: None,
                title: None,
            },
            &editor_key.token,
        ))
        .await
        .expect("create Agent with scoped Lab API key")
        .into_inner();
    assert_eq!(
        key_agent.authority,
        Some(athena_proto::common::v1::AgentAuthority {
            authority: Some(
                athena_proto::common::v1::agent_authority::Authority::BuiltInRole(
                    athena_proto::common::v1::BuiltInLabRole::Editor as i32,
                ),
            ),
        })
    );
    // Scoped Editor key can narrow to Viewer over mounted gRPC.
    let narrowed_key_agent = agent_client
        .set_agent_role(human_request(
            pb::SetAgentRoleRequest {
                agent_id: key_agent.id.clone(),
                authority: Some(athena_proto::common::v1::AgentAuthority {
                    authority: Some(
                        athena_proto::common::v1::agent_authority::Authority::BuiltInRole(
                            athena_proto::common::v1::BuiltInLabRole::Viewer as i32,
                        ),
                    ),
                }),
                idempotency_key: "mounted-lab-key-narrow".to_string(),
            },
            &editor_key.token,
        ))
        .await
        .expect("narrow Agent role over mounted gRPC")
        .into_inner();
    assert_eq!(
        narrowed_key_agent.authority,
        Some(athena_proto::common::v1::AgentAuthority {
            authority: Some(
                athena_proto::common::v1::agent_authority::Authority::BuiltInRole(
                    athena_proto::common::v1::BuiltInLabRole::Viewer as i32,
                ),
            ),
        })
    );
    // Scoped Editor key is rejected when trying to escalate to Admin or Owner over mounted gRPC.
    let escalated = agent_client
        .set_agent_role(human_request(
            pb::SetAgentRoleRequest {
                agent_id: key_agent.id.clone(),
                authority: Some(athena_proto::common::v1::AgentAuthority {
                    authority: Some(
                        athena_proto::common::v1::agent_authority::Authority::BuiltInRole(
                            athena_proto::common::v1::BuiltInLabRole::Admin as i32,
                        ),
                    ),
                }),
                idempotency_key: "mounted-lab-key-escalate".to_string(),
            },
            &editor_key.token,
        ))
        .await
        .expect_err("Editor Lab API key must not escalate Agent to Admin");
    assert_eq!(escalated.code(), tonic::Code::PermissionDenied);
    let escalated_owner = agent_client
        .set_agent_role(human_request(
            pb::SetAgentRoleRequest {
                agent_id: key_agent.id.clone(),
                authority: Some(athena_proto::common::v1::AgentAuthority {
                    authority: Some(athena_proto::common::v1::agent_authority::Authority::Owner(
                        athena_proto::common::v1::AgentOwnerAuthority {},
                    )),
                }),
                idempotency_key: "mounted-lab-key-escalate-owner".to_string(),
            },
            &editor_key.token,
        ))
        .await
        .expect_err("Editor Lab API key must not widen Agent to Owner (Admin)");
    assert_eq!(escalated_owner.code(), tonic::Code::PermissionDenied);

    let accepted_request = pb::SendMessageRequest {
        agent_id: seed.agent_id.to_string(),
        text: "accepted before close".to_string(),
        idempotency_key: "mounted-agent-before-close".to_string(),
        attachments: Vec::new(),
    };
    let accepted = agent_client
        .send_message(human_request(accepted_request.clone(), &owner_token))
        .await
        .expect("accept message before Agent close")
        .into_inner();
    let historical_digest = crate::session_api::application::canonical_digest(serde_json::json!({
        "chat_id": seed.agent_id,
        "text": accepted_request.text,
        "attachments": [],
    }))
    .unwrap();
    let persisted_digest = sqlx::query_scalar!(
        "SELECT request_digest FROM core_control_idempotency_keys WHERE request_id = $1 AND command_kind = 'send_agent_message' AND command_scope = $2",
        accepted_request.idempotency_key,
        format!("{}:{}:human", seed.agent_id, seed.owner_user_id),
    )
    .fetch_one(&pool)
    .await
    .expect("read accepted Agent request fingerprint");
    assert_eq!(
        persisted_digest.as_deref(),
        Some(historical_digest.as_str())
    );
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.agent_id
    )
    .execute(&pool)
    .await
    .expect("close mounted Agent");

    let replay = agent_client
        .send_message(human_request(accepted_request, &owner_token))
        .await
        .expect("exact accepted message replays after Agent close")
        .into_inner();
    assert_eq!(replay.id, accepted.id);

    let closed = agent_client
        .send_message(human_request(
            pb::SendMessageRequest {
                agent_id: seed.agent_id.to_string(),
                text: "new message after close".to_string(),
                idempotency_key: "mounted-agent-after-close".to_string(),
                attachments: Vec::new(),
            },
            &owner_token,
        ))
        .await
        .expect_err("owner's new closed Agent mutation must be classified");
    assert_eq!(closed.code(), Code::FailedPrecondition);
    assert_eq!(closed.message(), "Agent is closed");
    assert_eq!(rpc_error_reason(&closed), "AGENT_CLOSED");

    let closed_config = agent_client
        .set_agent_model(human_request(
            pb::SetAgentModelRequest {
                thinking: None,
                agent_id: seed.agent_id.to_string(),
                idempotency_key: "mounted-closed-agent-model".to_string(),
                model_route_id: Uuid::new_v4().to_string(),
                model_selector: None,
            },
            &owner_token,
        ))
        .await
        .expect_err("closed Agent configuration must use the same classification");
    assert_eq!(closed_config.code(), Code::FailedPrecondition);
    assert_eq!(rpc_error_reason(&closed_config), "AGENT_CLOSED");

    let concealed = agent_client
        .send_message(human_request(
            pb::SendMessageRequest {
                agent_id: seed.agent_id.to_string(),
                text: "peer must not learn Agent lifecycle".to_string(),
                idempotency_key: "mounted-peer-closed-agent".to_string(),
                attachments: Vec::new(),
            },
            &peer_token,
        ))
        .await
        .expect_err("foreign Agent remains concealed");
    assert_eq!(concealed.code(), Code::NotFound);
    assert_eq!(rpc_error_reason(&concealed), "not_found");

    let token = crate::auth::issue_agent_repl_jwt(
        &auth,
        selected_agent.id.parse().unwrap(),
        seed.owner_user_id,
        seed.lab_id,
        seed.session_id,
        None,
    )
    .unwrap();
    let current = agent_client
        .get_agent_context(human_request(pb::GetAgentContextRequest {}, &token))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(current.current.unwrap().id, selected_agent.id);
    let request = pb::CreateAgentRequest {
        session_id: seed.session_id.to_string(),
        idempotency_key: "delegate".into(),
        memory_namespaces: Some(athena_proto::common::v1::MemoryNamespaces { names: vec![] }),
        ..Default::default()
    };
    let child = agent_client
        .create_agent(human_request(request.clone(), &token))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(child.parent_agent_id.as_ref(), Some(&selected_agent.id));
    assert_eq!(child.memory_namespaces.unwrap().names.len(), 0);
    assert_eq!(child.model_route_id, selected_agent.model_route_id);
    let retry = agent_client
        .create_agent(human_request(request, &token))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(child.id, retry.id);
    let unexpected = agent_client
        .get_agent(human_request(
            pb::GetAgentRequest {
                agent_id: key_agent.id.clone(),
            },
            &token,
        ))
        .await
        .expect_err("same user cannot inspect an unrelated private root");
    assert_eq!(unexpected.code(), Code::NotFound);
    let listed = agent_client
        .list_agents(human_request(
            pb::ListAgentsRequest {
                include_unlisted: true,
                session_id: seed.session_id.to_string(),
                page: None,
            },
            &token,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(listed.agents.iter().any(|a| a.id == child.id));
    assert!(!listed.agents.iter().any(|a| a.id == key_agent.id));
    let send = agent_client
        .send_message(human_request(
            pb::SendMessageRequest {
                agent_id: selected_agent.id.clone(),
                text: "self".into(),
                idempotency_key: "self".into(),
                ..Default::default()
            },
            &token,
        ))
        .await
        .unwrap_err();
    assert_eq!(send.code(), Code::NotFound);
    server.abort();
}

mod admission;
mod preparation;

#[tokio::test]
async fn agent_snapshot_retries_concurrent_updates_and_reauthorizes() {
    let Some(pool) = connect().await else { return };
    for change_owner in [false, true] {
        let seed = seed(&pool).await;
        let mut writer = pool.begin().await.unwrap();
        if change_owner {
            sqlx::query!(
                "UPDATE session_transcripts SET user_id = $2, visible = true, controller_run_id = NULL, controller_node_id = NULL WHERE id = $1",
                seed.agent_id,
                seed.peer_user_id
            )
            .execute(&mut *writer)
            .await
            .unwrap();
        } else {
            sqlx::query!(
                "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
                seed.agent_id
            )
            .execute(&mut *writer)
            .await
            .unwrap();
        }
        let name = format!("agent-snapshot-retry-{}", Uuid::new_v4());
        let options = std::env::var("ATHENA_TEST_DATABASE_URL")
            .unwrap()
            .parse::<sqlx::postgres::PgConnectOptions>()
            .unwrap()
            .application_name(&name);
        let reader = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        let application = SessionApplication::new(
            PgCoreControlStore::new(reader),
            RuntimePlaneState::default(),
            RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
            None,
            Default::default(),
            new_response_waiters(),
            AuthConfig::default().secret_key,
            4,
        );
        let task = tokio::spawn(async move {
            application
                .get_agent(
                    &crate::run_api::RunCaller::Human {
                        user_id: seed.owner_user_id,
                    },
                    seed.agent_id,
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let waiting = sqlx::query_scalar!(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock') AS \"exists!\"", name,
                ).fetch_one(&pool).await.unwrap();
                if waiting { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("Agent projection must wait on the concurrent writer");
        writer.commit().await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        if change_owner {
            assert_eq!(
                result.unwrap_err().failure.kind,
                athena_core_control::FailureKind::NotFound,
                "restarted snapshot must recheck private Agent ownership"
            );
        } else {
            assert!(result
                .expect("concurrent close must not surface a serialization error")
                .closed_at
                .is_some());
        }
    }
}

#[tokio::test]
async fn controller_discovery_preserves_pagination_and_private_agents() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        "secret".into(),
        4,
    );
    let run_id = sqlx::query_scalar!(
        "SELECT run_id FROM execution_attempts WHERE id = $1",
        seed.action.execution_attempt_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE athena_sessions SET visible = false, controller_run_id = $2, controller_node_id = 'controller' WHERE id = $1",
        seed.session_id, run_id,
    ).execute(&pool).await.unwrap();
    let second_session = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, visible, controller_run_id, controller_node_id, input_tokens, output_tokens, total_turns, total_cost_microusd) VALUES ($1, $2, $3, 'Second controller Session', false, $4, 'controller', 0, 0, 0, 0)",
        second_session, seed.lab_id, seed.owner_user_id, run_id,
    ).execute(&pool).await.unwrap();
    let ordinary = app
        .list_sessions(seed.peer_user_id, seed.lab_id, 1, 0, None, None)
        .await
        .unwrap();
    assert!(ordinary["sessions"].as_array().unwrap().is_empty());
    let first = app
        .list_sessions(
            seed.peer_user_id,
            seed.lab_id,
            1,
            0,
            Some(run_id),
            Some("controller".into()),
        )
        .await
        .unwrap();
    assert_eq!(first["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(first["next_offset"], 1);
    let second = app
        .list_sessions(
            seed.peer_user_id,
            seed.lab_id,
            1,
            1,
            Some(run_id),
            Some("controller".into()),
        )
        .await
        .unwrap();
    assert_eq!(second["sessions"].as_array().unwrap().len(), 1);
    assert!(second["next_offset"].is_null());
    assert_ne!(first["sessions"][0]["id"], second["sessions"][0]["id"]);
    let wrong_node = app
        .list_sessions(
            seed.peer_user_id,
            seed.lab_id,
            50,
            0,
            Some(run_id),
            Some("other".into()),
        )
        .await
        .unwrap();
    assert!(wrong_node["sessions"].as_array().unwrap().is_empty());
    assert!(app
        .list_sessions(seed.peer_user_id, seed.lab_id, 50, 0, Some(run_id), None)
        .await
        .is_err());
    assert!(app
        .list_sessions(
            seed.outsider_user_id,
            seed.lab_id,
            50,
            0,
            Some(run_id),
            Some("controller".into())
        )
        .await
        .is_err());

    // Two hidden controller Agents and one ordinary owner-private Agent.
    for (ordinal, controller) in [(2_i32, true), (3_i32, false)] {
        sqlx::query!(
            "INSERT INTO session_transcripts (id, session_id, user_id, visible, controller_run_id, controller_node_id, ordinal, model_route_id, approval_mode, starter_preview, status, pending_directive_count) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'ask', 'Discovery test', 'idle', 0)",
            Uuid::new_v4(), seed.session_id, seed.owner_user_id, !controller,
            controller.then_some(run_id), controller.then_some("controller"), ordinal, seed.platform_route_id,
        ).execute(&pool).await.unwrap();
    }
    let human = crate::run_api::RunCaller::Human {
        user_id: seed.peer_user_id,
    };
    let command = |include_unlisted, page_token| crate::session_api::ListAgentsCommand {
        session_id: seed.session_id,
        page_size: 1,
        page_token,
        include_unlisted,
    };
    assert!(app
        .list_agents(&human, command(false, String::new()))
        .await
        .unwrap()
        .agents
        .is_empty());
    let first = app
        .list_agents(&human, command(true, String::new()))
        .await
        .unwrap();
    assert_eq!(first.agents.len(), 1);
    assert!(!first.next_page_token.is_empty());
    assert!(app
        .list_agents(&human, command(false, first.next_page_token.clone()))
        .await
        .is_err());
    let second = app
        .list_agents(&human, command(true, first.next_page_token))
        .await
        .unwrap();
    assert_eq!(second.agents.len(), 1);
    assert!(second.next_page_token.is_empty());
    assert_ne!(first.agents[0].id, second.agents[0].id);
    let mut tx = crate::session_api::resources::begin_session_projection(&pool)
        .await
        .unwrap();
    let action_agents = crate::session_api::resources::list_agents_before_tx(
        &mut tx,
        seed.session_id,
        seed.owner_user_id,
        None,
        100,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        action_agents.len(),
        3,
        "listing includes same-owner chats and all controller-created Agents"
    );
    tx.commit().await.unwrap();
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.agent_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let remaining = app
        .list_agents(&human, command(true, String::new()))
        .await
        .unwrap();
    assert_eq!(remaining.agents.len(), 1);
    assert!(remaining.next_page_token.is_empty());
}

#[tokio::test]
async fn session_collection_filters_visibility_and_counts_persisted_launches() {
    let Some(pool) = connect().await else { return };
    let seed = seed_with_run_origin(&pool, true).await;
    let auth = AuthConfig::default();
    let token = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap()
        .0;
    let (_, endpoint, server) = mount_services(&pool, &auth).await;
    let mut sessions = pb::session_service_client::SessionServiceClient::connect(endpoint)
        .await
        .unwrap();
    let request = |include_archived, include_unlisted| {
        human_request(
            pb::ListSessionsRequest {
                lab_id: Some(seed.lab_id.to_string()),
                include_archived,
                include_unlisted,
            },
            &token,
        )
    };
    assert!(sessions
        .list_sessions(request(false, false))
        .await
        .unwrap()
        .into_inner()
        .sessions
        .is_empty());
    let rows = sessions
        .list_sessions(request(false, true))
        .await
        .unwrap()
        .into_inner()
        .sessions;
    assert_eq!(rows.len(), 1);
    assert!(rows[0].unlisted);
    assert_eq!(rows[0].run_count, 1);
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&pool)
    .await
    .unwrap();
    for flags in [(false, true), (true, false)] {
        assert!(sessions
            .list_sessions(request(flags.0, flags.1))
            .await
            .unwrap()
            .into_inner()
            .sessions
            .is_empty());
    }
    let rows = sessions
        .list_sessions(request(true, true))
        .await
        .unwrap()
        .into_inner()
        .sessions;
    assert_eq!(rows.len(), 1);
    assert!(rows[0].archived);
    assert_eq!(rows[0].run_count, 1);
    server.abort();
}
