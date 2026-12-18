//! PostgreSQL-backed correctness oracles for the canonical unary Agent turn wait.
//!
//! These tests live inside the crate so they exercise the neutral application
//! owner directly without widening its production visibility. They skip when
//! `ATHENA_TEST_DATABASE_URL` is unset.

use std::{collections::HashMap, sync::Arc, time::Duration};

use athena_core_control::AttemptStatus;
use athena_core_control_service::store::{
    ActionAttemptCapability, ActionAttemptIdentity, ActionAttemptMatch, PgCoreControlStore,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use sqlx::{postgres::PgPoolOptions, PgPool};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{
    auth::AuthConfig,
    run_api::RunCaller,
    runtime::{GatewayOptions, RuntimeWorkerGateway, DEFAULT_WORKER_DRAIN_GRACE},
    session_fanout::SessionStreamFanout,
};

use super::{AgentTurnStatus, SessionApplication, TurnPendingRequest};

struct Seed {
    lab_id: Uuid,
    owner_user_id: Uuid,
    peer_user_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
}

struct ActionSeed {
    run_id: Uuid,
    attempt_id: Uuid,
    action_match: ActionAttemptMatch,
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
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

async fn seed(pool: &PgPool) -> Seed {
    seed_with_owner_role(pool, athena_core_control::LabRole::Editor).await
}

async fn seed_with_owner_role(pool: &PgPool, owner_role: athena_core_control::LabRole) -> Seed {
    let owner_user_id = Uuid::new_v4();
    let peer_user_id = Uuid::new_v4();
    for (user_id, label) in [(owner_user_id, "owner"), (peer_user_id, "peer")] {
        crate::test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("wait-for-turn-{label}-{user_id}@test.local"),
        )
        .await;
    }

    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Wait for turn', $2, now())",
        team_id,
        format!("wait-for-turn-{team_id}"),
    )
    .execute(pool)
    .await
    .expect("team");

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Wait for turn', $4, 'main', now())",
        lab_id,
        owner_user_id,
        team_id,
        format!("wait-for-turn-{lab_id}"),
    )
    .execute(pool)
    .await
    .expect("lab");
    for (user_id, role) in [
        (owner_user_id, owner_role.as_str()),
        (peer_user_id, "viewer"),
    ] {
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
         VALUES ($1, $2, $3, 'Wait for turn', 0, 0, 0, 0, now(), now())",
        session_id,
        lab_id,
        owner_user_id,
    )
    .execute(pool)
    .await
    .expect("Session");
    sqlx::query!(
        "INSERT INTO session_user_states (id, session_id, user_id) \
         VALUES ($1, $2, $3)",
        Uuid::new_v4(),
        session_id,
        owner_user_id,
    )
    .execute(pool)
    .await
    .expect("Session user state");

    // Own this fixture's route; a fresh database has no installation models.
    let model_id = Uuid::new_v4();
    let connection_id = Uuid::new_v4();
    let route_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, $3, $3, 'test', 100000, 90000, true, 0)",
        model_id,
        team_id,
        format!("wait-model-{model_id}"),
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, is_active) \
         VALUES ($1, 'team', $2, $3, 'https://inference.test/v1', 'none', 'none', true)",
        connection_id,
        team_id,
        format!("wait-connection-{connection_id}"),
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, is_active, sort_order) \
         VALUES ($1, $2, $3, $4, true, 0)",
        route_id,
        model_id,
        connection_id,
        "openai_chat_completions",
    )
    .execute(pool)
    .await
    .unwrap();

    let agent_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, model_route_id, approval_mode, \
              starter_preview, status, pending_directive_count, created_at) \
         SELECT $1, $2, $3, 1, route.id, 'ask', \
                'Wait for turn', 'idle', 0, now() \
         FROM model_routes route WHERE route.id = $4",
        agent_id,
        session_id,
        owner_user_id,
        route_id,
    )
    .execute(pool)
    .await
    .expect("Agent");

    Seed {
        lab_id,
        owner_user_id,
        peer_user_id,
        session_id,
        agent_id,
    }
}

fn human(user_id: Uuid) -> RunCaller {
    RunCaller::Human { user_id }
}

async fn application(
    pool: &PgPool,
    capacity: u32,
    listen: bool,
) -> (SessionApplication, Option<JoinHandle<()>>) {
    let runtime = RuntimePlaneState::default();
    let fanout = SessionStreamFanout::new(pool.clone(), runtime.clone());
    let listener = if listen {
        Some(fanout.start_listener().await.expect("receipt listener"))
    } else {
        None
    };
    let gateway = RuntimeWorkerGateway::with_options(GatewayOptions {
        worker_token: None,
        heartbeat_timeout: Duration::from_secs(5),
        shutdown_grace: DEFAULT_WORKER_DRAIN_GRACE,
        echo_selftest: false,
        session_fanout: Some(fanout),
    });
    let auth = AuthConfig::default();
    (
        SessionApplication::new(
            PgCoreControlStore::new(pool.clone()),
            runtime,
            gateway,
            None,
            Default::default(),
            crate::endpoint_transport::new_response_waiters(),
            auth.secret_key,
            capacity,
        ),
        listener,
    )
}

async fn insert_human_receipt(pool: &PgPool, seed: &Seed, status: &str, label: &str) -> Uuid {
    let receipt_id = Uuid::new_v4();
    let payload = serde_json::json!({"content": label});
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, effective_principal_user_id, submission_origin_kind, \
              kind, status, payload, created_at) \
         VALUES ($1, $2, $3, 'human', 'user_message', $4, $5, now())",
        receipt_id,
        seed.agent_id,
        seed.owner_user_id,
        status,
        payload,
    )
    .execute(pool)
    .await
    .expect("message receipt");
    receipt_id
}

async fn insert_turn(
    pool: &PgPool,
    seed: &Seed,
    source_directive_id: Uuid,
    turn_index: i32,
    phase: &str,
) -> Uuid {
    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, \
              model_id, model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, $5, route.model_id, route.id, \
                route.inference_connection_id, $6, now() \
         FROM model_routes route \
         WHERE route.id = (SELECT model_route_id FROM session_transcripts WHERE id = $3)",
        turn_id,
        seed.session_id,
        seed.agent_id,
        source_directive_id,
        turn_index,
        phase,
    )
    .execute(pool)
    .await
    .expect("turn");
    turn_id
}

async fn lease_count(pool: &PgPool, receipt_id: Uuid) -> i64 {
    let resource_key = format!("agent_receipt:{receipt_id}");
    sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" \
         FROM interactive_connection_leases \
         WHERE surface = 'agent_turn_wait' AND resource_key = $1",
        resource_key,
    )
    .fetch_one(pool)
    .await
    .expect("count turn-wait leases")
}

async fn wait_for_lease(pool: &PgPool, receipt_id: Uuid) {
    for _ in 0..100 {
        if lease_count(pool, receipt_id).await == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("turn wait did not acquire its interactive lease");
}

async fn wait_for_lease_release(pool: &PgPool, receipt_id: Uuid) {
    for _ in 0..100 {
        if lease_count(pool, receipt_id).await == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("turn wait retained its interactive lease");
}

#[tokio::test]
async fn folded_terminal_receipt_survives_close_and_archive_without_cross_user_disclosure() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let owner_id = insert_human_receipt(&pool, &seed, "completed", "causal owner").await;
    let turn_id = insert_turn(&pool, &seed, owner_id, 0, "complete").await;
    let receipt_id = insert_human_receipt(&pool, &seed, "processed", "folded message").await;
    sqlx::query!(
        "UPDATE session_directives \
         SET turn_owner_directive_id = $2, completed_at = now() \
         WHERE id = $1",
        receipt_id,
        owner_id,
    )
    .execute(&pool)
    .await
    .expect("fold receipt into causal owner");

    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'archived', ended_at = now(), lifecycle_generation = 2 \
         WHERE id = $1",
        seed.agent_id,
    )
    .execute(&pool)
    .await
    .expect("close Agent");
    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive Session");

    let (application, _) = application(&pool, 0, false).await;
    let turn = application
        .wait_for_turn(&human(seed.owner_user_id), receipt_id)
        .await
        .expect("owner resolves accepted receipt after archival");
    assert_eq!(turn.receipt_id, receipt_id);
    assert_eq!(turn.agent_id, seed.agent_id);
    assert_eq!(turn.turn_id, Some(turn_id));
    assert_eq!(turn.status, AgentTurnStatus::Completed);
    assert_eq!(turn.pending_request, None);
    assert_eq!(lease_count(&pool, receipt_id).await, 0);

    let hidden = application
        .wait_for_turn(&human(seed.peer_user_id), receipt_id)
        .await
        .expect_err("lab peer must not discover another user's receipt");
    assert_eq!(
        hidden.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
    assert_eq!(hidden.failure.code, "not_found");
}

#[tokio::test]
async fn durable_approval_and_question_are_exact_receipt_scoped_terminal_results() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let (application, _) = application(&pool, 0, false).await;

    let approval_receipt =
        insert_human_receipt(&pool, &seed, "processing", "approval message").await;
    sqlx::query!(
        "UPDATE session_directives SET turn_owner_directive_id = id WHERE id = $1",
        approval_receipt,
    )
    .execute(&pool)
    .await
    .expect("link approval receipt owner");
    let approval_turn = insert_turn(&pool, &seed, approval_receipt, 0, "waiting_approval").await;
    let approval_request_id = format!("approval-{approval_receipt}");
    let approval_payload = serde_json::json!({
        "public_request": {
            "request_id": approval_request_id,
            "kind": "command",
            "summary": "Run focused tests",
            "reason": "The caller requested verification",
            "command": ["cargo", "test"],
            "cwd": ".",
            "file_changes": [],
        }
    });
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, request_id, turn_id, approval_phase_index, kind, state, payload, created_at) \
         VALUES ($1, $2, $3, 0, 'permission_request', 'pending', $4, now())",
        Uuid::new_v4(),
        &approval_request_id,
        approval_turn,
        approval_payload,
    )
    .execute(&pool)
    .await
    .expect("approval request");

    let approval = application
        .wait_for_turn(&human(seed.owner_user_id), approval_receipt)
        .await
        .expect("approval is a terminal unary wait result");
    assert_eq!(approval.status, AgentTurnStatus::WaitingForApproval);
    assert_eq!(approval.turn_id, Some(approval_turn));
    let Some(TurnPendingRequest::Approval(request)) = approval.pending_request else {
        panic!("approval projection");
    };
    assert_eq!(request.request_id, approval_request_id);
    assert_eq!(request.ordinal, 1);
    assert_eq!(request.total, 1);
    assert_eq!(
        request.command,
        vec!["cargo".to_string(), "test".to_string()]
    );
    assert_eq!(lease_count(&pool, approval_receipt).await, 0);

    let question_receipt =
        insert_human_receipt(&pool, &seed, "processing", "question message").await;
    sqlx::query!(
        "UPDATE session_directives SET turn_owner_directive_id = id WHERE id = $1",
        question_receipt,
    )
    .execute(&pool)
    .await
    .expect("link question receipt owner");
    let question_turn = insert_turn(
        &pool,
        &seed,
        question_receipt,
        1,
        "waiting_session_question",
    )
    .await;
    let question_request_id = format!("question-{question_receipt}");
    let question_payload = serde_json::json!({
        "request_id": question_request_id,
        "questions": [{
            "id": "choice",
            "question": "Which path should the turn take?",
            "header": "Path",
            "options": [
                {"label": "A", "description": "Take path A"},
                {"label": "B", "description": "Take path B"}
            ],
            "multi_select": false,
            "allow_other": false,
            "secret": false
        }]
    });
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, request_id, turn_id, kind, state, payload, created_at) \
         VALUES ($1, $2, $3, 'session_question', 'pending', $4, now())",
        Uuid::new_v4(),
        &question_request_id,
        question_turn,
        question_payload,
    )
    .execute(&pool)
    .await
    .expect("question request");

    let question = application
        .wait_for_turn(&human(seed.owner_user_id), question_receipt)
        .await
        .expect("question is a terminal unary wait result");
    assert_eq!(question.status, AgentTurnStatus::WaitingForInput);
    assert_eq!(question.turn_id, Some(question_turn));
    let Some(TurnPendingRequest::Question(request)) = question.pending_request else {
        panic!("question projection");
    };
    assert_eq!(request.request_id, question_request_id);
    assert_eq!(request.ordinal, 1);
    assert_eq!(request.total, 1);
    assert_eq!(request.questions[0].question_id, "choice");
    assert_eq!(lease_count(&pool, question_receipt).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_wakes_only_after_the_terminal_transition_commits() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let receipt_id = insert_human_receipt(&pool, &seed, "pending", "commit wake").await;
    let (application, listener) = application(&pool, 10_000, true).await;

    let caller = human(seed.owner_user_id);
    let mut waiting =
        tokio::spawn(async move { application.wait_for_turn(&caller, receipt_id).await });
    wait_for_lease(&pool, receipt_id).await;

    let mut terminal = pool.begin().await.expect("begin terminal transition");
    sqlx::query!(
        "UPDATE session_directives \
         SET status = 'completed', turn_owner_directive_id = id, completed_at = now() \
         WHERE id = $1",
        receipt_id,
    )
    .execute(&mut *terminal)
    .await
    .expect("stage terminal receipt");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut waiting)
            .await
            .is_err(),
        "an uncommitted transition must not complete the wait"
    );

    terminal.commit().await.expect("commit terminal receipt");
    let turn = tokio::time::timeout(Duration::from_secs(3), waiting)
        .await
        .expect("committed receipt wake")
        .expect("wait task")
        .expect("turn result");
    assert_eq!(turn.receipt_id, receipt_id);
    assert_eq!(turn.status, AgentTurnStatus::Completed);
    wait_for_lease_release(&pool, receipt_id).await;
    listener.expect("listener").abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_reconciles_a_committed_result_across_a_listener_gap() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let receipt_id = insert_human_receipt(&pool, &seed, "pending", "reconcile gap").await;
    let (application, listener) = application(&pool, 10_000, false).await;
    assert!(listener.is_none());

    let caller = human(seed.owner_user_id);
    let waiting = tokio::spawn(async move { application.wait_for_turn(&caller, receipt_id).await });
    wait_for_lease(&pool, receipt_id).await;
    sqlx::query!(
        "UPDATE session_directives \
         SET status = 'completed', turn_owner_directive_id = id, completed_at = now() \
         WHERE id = $1",
        receipt_id,
    )
    .execute(&pool)
    .await
    .expect("commit while listener is absent");

    let turn = tokio::time::timeout(Duration::from_secs(4), waiting)
        .await
        .expect("durable reconciliation")
        .expect("wait task")
        .expect("turn result");
    assert_eq!(turn.status, AgentTurnStatus::Completed);
    wait_for_lease_release(&pool, receipt_id).await;
}

#[tokio::test]
async fn pending_wait_is_rejected_when_deployment_capacity_is_full() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let receipt_id = insert_human_receipt(&pool, &seed, "pending", "capacity").await;
    let (application, _) = application(&pool, 0, false).await;

    let error = application
        .wait_for_turn(&human(seed.owner_user_id), receipt_id)
        .await
        .expect_err("zero capacity rejects a nonterminal wait");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::ResourceExhausted
    );
    assert_eq!(error.failure.code, "interactive_connection_capacity");
    assert_eq!(lease_count(&pool, receipt_id).await, 0);
}

async fn seed_current_action(pool: &PgPool, seed: &Seed) -> ActionSeed {
    let experiment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO experiments \
             (id, lab_id, name, status, plan, created_by, created_at) \
         VALUES ($1, $2, 'Wait action', 'running', '{}'::jsonb, $3, now())",
        experiment_id,
        seed.lab_id,
        seed.owner_user_id,
    )
    .execute(pool)
    .await
    .expect("experiment");

    let run_id = Uuid::new_v4();
    let launch_source = serde_json::json!({"kind": "published_ref"});
    sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, \
              launch_session_id, launch_transcript_id, run_number, workflow_key, \
              status, started_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 1, 'wait-action', \
                 'running', now(), now())",
        run_id,
        seed.lab_id,
        experiment_id,
        seed.owner_user_id,
        launch_source,
        seed.session_id,
        seed.agent_id,
    )
    .execute(pool)
    .await
    .expect("Run");

    let plan_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compiled_execution_plans \
             (id, run_id, workflow_key, payload, created_at) \
         VALUES ($1, $2, 'wait-action', '{}'::jsonb, now())",
        plan_id,
        run_id,
    )
    .execute(pool)
    .await
    .expect("execution plan");

    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, $4, '{}'::jsonb, now())",
        compute_pool_id,
        seed.lab_id,
        seed.owner_user_id,
        format!("wait-action-{compute_pool_id}"),
    )
    .execute(pool)
    .await
    .expect("compute pool");

    let endpoint_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connection_owner_id, connection_generation, \
              connection_lease_expires_at, created_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, 'wait action', 'connected', \
                 '{}'::jsonb, $6, 1, now() + interval '5 minutes', now())",
        endpoint_id,
        compute_pool_id,
        seed.owner_user_id,
        format!("machine-{endpoint_id}"),
        Uuid::new_v4(),
        Uuid::new_v4(),
    )
    .execute(pool)
    .await
    .expect("compute endpoint");

    let endpoint_backend_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status, created_at) \
         VALUES ($1, $2, 'process', 'connected', now())",
        endpoint_backend_id,
        endpoint_id,
    )
    .execute(pool)
    .await
    .expect("compute endpoint backend");

    let attempt_id = Uuid::new_v4();
    let dispatch_id = format!("dispatch-{attempt_id}");
    let capability = format!("capability-{attempt_id}");
    sqlx::query!(
        "INSERT INTO execution_attempts \
             (id, execution_plan_id, run_id, node_id, attempt_number, status, resolution, \
              dispatch_id, dispatch_token, claimed_connection_generation, execution_backend, \
              compute_endpoint_id, compute_pool_id, compute_endpoint_backend_id, \
              queue_timeout_s, priority, system_retry_count, system_retry_limit, \
              placement_failures, runner_reconnect_grace_s, claimed_at, lease_expires_at, \
              created_at) \
         VALUES ($1, $2, $3, 'controller', 1, 'running', 'executed', \
                 $4, $5, 1, 'process', $6, $7, $8, \
                 3600, 0, 0, 3, '[]'::jsonb, 30, now(), \
                 now() + interval '5 minutes', now())",
        attempt_id,
        plan_id,
        run_id,
        dispatch_id,
        capability,
        endpoint_id,
        compute_pool_id,
        endpoint_backend_id,
    )
    .execute(pool)
    .await
    .expect("execution attempt");

    ActionSeed {
        run_id,
        attempt_id,
        action_match: ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: attempt_id,
                compute_endpoint_id: endpoint_id,
                compute_endpoint_backend_id: endpoint_backend_id,

                dispatch_id,
                capability: ActionAttemptCapability::new(capability).expect("action capability"),
            },
            accepted_statuses: vec![AttemptStatus::Running],
        },
    }
}

#[tokio::test]
async fn current_action_keeps_its_exact_origin_after_session_archive() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let action = seed_current_action(&pool, &seed).await;
    let (application, _) = application(&pool, 10_000, false).await;

    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive Session while its Run remains active");
    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'archived', ended_at = now(), lifecycle_generation = 2 \
         WHERE id = $1",
        seed.agent_id,
    )
    .execute(&pool)
    .await
    .expect("end archived Session Agent");

    let active_read = application
        .get_session(&human(seed.owner_user_id), seed.session_id)
        .await
        .expect_err("ordinary Session reads remain active-only");
    assert_eq!(
        active_read.failure.kind,
        athena_core_control::FailureKind::NotFound
    );

    let origin = application
        .get_origin_session(&RunCaller::Action {
            action_match: action.action_match,
        })
        .await
        .expect("current attempt resolves immutable origin through archive");
    assert_eq!(origin.session.id, seed.session_id);
    assert_eq!(origin.agent.id, seed.agent_id);
    assert_eq!(origin.agent.session_id, seed.session_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn origin_read_keeps_session_before_agent_lock_order_during_archive() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let action = seed_current_action(&pool, &seed).await;
    let (application, _) = application(&pool, 10_000, false).await;

    let mut archive = pool.begin().await.expect("begin archive geometry lock");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        seed.session_id
    )
    .fetch_one(&mut *archive)
    .await
    .expect("lock Session first");

    let caller = RunCaller::Action {
        action_match: action.action_match,
    };
    let origin = tokio::spawn(async move { application.get_origin_session(&caller).await });
    tokio::time::sleep(Duration::from_millis(100)).await;

    tokio::time::timeout(
        Duration::from_secs(2),
        sqlx::query_scalar!(
            "SELECT id FROM session_transcripts WHERE id = $1 FOR UPDATE",
            seed.agent_id
        )
        .fetch_one(&mut *archive),
    )
    .await
    .expect("origin read must not hold Agent while waiting for Session")
    .expect("lock Agent after Session");
    archive.commit().await.expect("release archive locks");

    let resolved = tokio::time::timeout(Duration::from_secs(2), origin)
        .await
        .expect("origin read resumes")
        .expect("origin task")
        .expect("origin projection");
    assert_eq!(resolved.session.id, seed.session_id);
    assert_eq!(resolved.agent.id, seed.agent_id);
}

#[tokio::test]
async fn origin_read_conceals_mismatched_cross_lab_provenance() {
    let Some(pool) = connect().await else { return };
    let origin_seed = seed(&pool).await;
    let action = seed_current_action(&pool, &origin_seed).await;
    let unrelated = seed(&pool).await;
    let (application, _) = application(&pool, 10_000, false).await;

    sqlx::query!(
        "UPDATE runs SET launch_session_id = $2, launch_transcript_id = $3 \
         WHERE id = $1",
        action.run_id,
        unrelated.session_id,
        unrelated.agent_id,
    )
    .execute(&pool)
    .await
    .expect("corrupt Run provenance across labs");

    let hidden = application
        .get_origin_session(&RunCaller::Action {
            action_match: action.action_match,
        })
        .await
        .expect_err("cross-lab provenance must remain concealed");
    assert_eq!(
        hidden.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
    assert_eq!(hidden.failure.code, "not_found");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_action_is_reauthorized_and_concealed_after_attempt_revocation() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let action = seed_current_action(&pool, &seed).await;
    let receipt_id = Uuid::new_v4();
    let payload = serde_json::json!({"content": "wait under action authority"});
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, effective_principal_user_id, submission_origin_kind, \
              submission_run_id, submission_node_id, submission_execution_attempt_id, \
              kind, status, payload, created_at) \
         VALUES ($1, $2, $3, 'action', $4, 'controller', $5, \
                 'user_message', 'pending', $6, now())",
        receipt_id,
        seed.agent_id,
        seed.owner_user_id,
        action.run_id,
        action.attempt_id,
        payload,
    )
    .execute(&pool)
    .await
    .expect("action message receipt");

    let (application, listener) = application(&pool, 10_000, true).await;
    let caller = RunCaller::Action {
        action_match: action.action_match,
    };
    let waiting = tokio::spawn(async move { application.wait_for_turn(&caller, receipt_id).await });
    wait_for_lease(&pool, receipt_id).await;

    let mut revoked = pool.begin().await.expect("begin action revocation");
    sqlx::query!(
        "UPDATE execution_attempts SET dispatch_token = $2 WHERE id = $1",
        action.attempt_id,
        format!("revoked-{}", action.attempt_id),
    )
    .execute(&mut *revoked)
    .await
    .expect("revoke current attempt capability");
    sqlx::query!(
        "UPDATE session_directives \
         SET status = 'completed', turn_owner_directive_id = id, completed_at = now() \
         WHERE id = $1",
        receipt_id,
    )
    .execute(&mut *revoked)
    .await
    .expect("stage otherwise-visible terminal result");
    revoked.commit().await.expect("commit action revocation");

    let error = tokio::time::timeout(Duration::from_secs(3), waiting)
        .await
        .expect("revocation wake")
        .expect("wait task")
        .expect_err("revoked action must not observe the receipt result");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
    assert_eq!(error.failure.code, "not_found");
    wait_for_lease_release(&pool, receipt_id).await;
    listener.expect("listener").abort();
}

#[tokio::test]
async fn external_tools_share_agent_receipts_queue_history_and_private_authority() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let tools = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let call = |user_id, name: &str, input| {
        let tools = tools.clone();
        let name = name.to_owned();
        async move {
            tools
                .execute_external(
                    user_id,
                    name,
                    input,
                    tokio_util::sync::CancellationToken::new(),
                )
                .await
        }
    };
    let agent = call(
        seed.owner_user_id,
        "athena_agent_get",
        serde_json::json!({"action":"get","agent_id":seed.agent_id}),
    )
    .await
    .unwrap();
    assert_eq!(agent["id"], seed.agent_id.to_string());
    assert!(call(
        seed.peer_user_id,
        "athena_agent_get",
        serde_json::json!({"action":"get","agent_id":seed.agent_id})
    )
    .await
    .is_err());
    let input = serde_json::json!({"action":"send","agent_id":seed.agent_id,"text":"inspect the workflow","idempotency_key":"mcp-send"});
    let receipt = call(seed.owner_user_id, "athena_agent_control", input.clone())
        .await
        .unwrap();
    assert_eq!(
        call(seed.owner_user_id, "athena_agent_control", input)
            .await
            .unwrap(),
        receipt
    );
    let queue = call(
        seed.owner_user_id,
        "athena_agent_get",
        serde_json::json!({"action":"inputs","agent_id":seed.agent_id}),
    )
    .await
    .unwrap();
    assert_eq!(queue["manual_pending_count"], 1);
    assert_eq!(queue["pending_inputs"].as_array().unwrap().len(), 1);
    let history = call(
        seed.owner_user_id,
        "athena_agent_get",
        serde_json::json!({"action":"items","agent_id":seed.agent_id}),
    )
    .await
    .unwrap();
    let native = tools
        .sessions
        .list_agent_items(
            &human(seed.owner_user_id),
            super::ListAgentItemsCommand {
                agent_id: seed.agent_id,
                turn_id: None,
                page_size: 50,
                page_token: String::new(),
                page_anchor: super::AgentItemPageAnchor::Beginning,
            },
        )
        .await
        .unwrap();
    assert_eq!(history, serde_json::to_value(native).unwrap());
    let turn = call(
        seed.owner_user_id,
        "athena_agent_get",
        serde_json::json!({"action":"turn","receipt_id":receipt["id"]}),
    )
    .await
    .unwrap();
    assert_eq!(turn["settled"], false);
    let stopped = call(
        seed.owner_user_id,
        "athena_agent_control",
        serde_json::json!({"action":"stop","agent_id":seed.agent_id,"idempotency_key":"mcp-stop"}),
    )
    .await
    .unwrap();
    assert_eq!(stopped["agent_id"], seed.agent_id.to_string());
    assert!(call(
        seed.peer_user_id,
        "athena_agent_control",
        serde_json::json!({"action":"stop","agent_id":seed.agent_id,"idempotency_key":"peer-stop"})
    )
    .await
    .is_err());
    pool.close().await;
}

mod mcp;

mod compute_pools;
mod compute_settings;

mod artifact_run_tools;
