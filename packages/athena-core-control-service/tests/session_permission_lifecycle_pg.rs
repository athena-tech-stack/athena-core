//! PostgreSQL-backed coverage for permission-phase writes at the session
//! lifecycle boundary. Skips when `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control_service::store::{
    session_permissions, session_runtime_claims::TranscriptDriverClaim, StoreError,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

#[path = "session_permission_lifecycle_pg/agent_item_reads.rs"]
mod agent_item_reads;
mod model_route_fixture;
use model_route_fixture::seed_model_route;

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
    user_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    model_route_id: Uuid,
    claim: TranscriptDriverClaim,
}

struct ApprovalSeed {
    source_directive_id: Uuid,
    response_directive_id: Uuid,
    turn_id: Uuid,
    call_id: Uuid,
    pending_request_id: Uuid,
    request_id: String,
}

async fn seed(pool: &PgPool) -> Seed {
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("permission-lifecycle-{user_id}@test.local"),
    )
    .await;
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'permission lifecycle', $2, now())",
        team_id,
        format!("permission-lifecycle-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    let model_route = seed_model_route(pool, team_id, "anthropic_messages", "claude").await;
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'permission lifecycle', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("permission-lifecycle-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, \
              total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'permission lifecycle', \
                 0, 0, 0, 0, now(), now())",
        session_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("session");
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
    .expect("session user state");
    let transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, \
              model_route_id) \
         VALUES ($1, $2, $3, 1, 'permission lifecycle', 'idle', 0, $4)",
        transcript_id,
        session_id,
        user_id,
        model_route.model_route_id,
    )
    .execute(pool)
    .await
    .expect("transcript");
    let claim = TranscriptDriverClaim {
        transcript_id,
        team_id,
        lifecycle_generation: 1,
        claim_token: Uuid::new_v4(),
        owner_process_id: Uuid::new_v4(),
    };
    sqlx::query!(
        "INSERT INTO session_transcript_runtime_claims \
             (transcript_id, team_id, lifecycle_generation, claim_token, owner_process_id, \
              lease_expires_at, claimed_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now() + interval '90 seconds', now(), now())",
        claim.transcript_id,
        claim.team_id,
        claim.lifecycle_generation,
        claim.claim_token,
        claim.owner_process_id
    )
    .execute(pool)
    .await
    .expect("runtime claim");
    Seed {
        lab_id,
        user_id,
        session_id,
        transcript_id,
        model_route_id: model_route.model_route_id,
        claim,
    }
}

async fn seed_approval(pool: &PgPool, seed: &Seed) -> ApprovalSeed {
    let fixture = ApprovalSeed {
        source_directive_id: Uuid::new_v4(),
        response_directive_id: Uuid::new_v4(),
        turn_id: Uuid::new_v4(),
        call_id: Uuid::new_v4(),
        pending_request_id: Uuid::new_v4(),
        request_id: Uuid::new_v4().to_string(),
    };
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $3, 'user_message', 'processing', '{}'::jsonb, now()), \
                ($2, $3, 'permission_response', 'processing', \
                 jsonb_build_object('request_id', $4::text, 'approved', true), now())",
        fixture.source_directive_id,
        fixture.response_directive_id,
        seed.transcript_id,
        &fixture.request_id
    )
    .execute(pool)
    .await
    .expect("approval directives");
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, model_id, \
              model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, 0, route.model_id, route.id, \
                route.inference_connection_id, 'waiting_approval', now() \
         FROM model_routes route WHERE route.id = $5",
        fixture.turn_id,
        seed.session_id,
        seed.transcript_id,
        fixture.source_directive_id,
        seed.model_route_id,
    )
    .execute(pool)
    .await
    .expect("approval turn");
    sqlx::query!(
        "INSERT INTO session_turn_calls \
             (id, turn_id, tool_index, tool_name, tool_input, routing_facts, invocation_meta, \
              permission_decision, approval_phase_index, state, created_at) \
         VALUES ($1, $2, 0, 'approval_test', '{}'::jsonb, '{}'::jsonb, '{}'::jsonb, \
                 '{\"action\":\"needs_confirmation\",\"mode\":\"ask\",\"reason\":null,\"chain\":[]}'::jsonb, 1, 'waiting_approval', now())",
        fixture.call_id,
        fixture.turn_id
    )
    .execute(pool)
    .await
    .expect("approval call");
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, request_id, turn_id, turn_call_id, approval_phase_index, kind, state, payload, \
              created_at) \
         VALUES ($1, $2, $3, $4, 1, 'permission_request', 'response_queued', '{}'::jsonb, now())",
        fixture.pending_request_id,
        &fixture.request_id,
        fixture.turn_id,
        fixture.call_id
    )
    .execute(pool)
    .await
    .expect("approval request");
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'waiting' WHERE id = $1",
        seed.transcript_id
    )
    .execute(pool)
    .await
    .expect("approval transcript");
    fixture
}

fn assert_not_found<T>(result: Result<T, StoreError>, entity: &'static str, id: Uuid) {
    match result {
        Err(StoreError::NotFound {
            entity: actual,
            id: actual_id,
        }) => {
            assert_eq!(actual, entity);
            assert_eq!(actual_id, id);
        }
        Err(error) => panic!("expected {entity} not found, got {error}"),
        Ok(_) => panic!("expected {entity} mutation to be rejected"),
    }
}

async fn exercise_permission_writes(pool: &PgPool, seed: &Seed, entity: &'static str, id: Uuid) {
    let call_id = Uuid::new_v4();
    assert_not_found(
        session_permissions::terminalize_policy_denials(
            pool,
            &seed.claim,
            seed.session_id,
            seed.transcript_id,
            Uuid::new_v4(),
            Uuid::new_v4(),
        )
        .await,
        entity,
        id,
    );
    assert_not_found(
        session_permissions::create_approval_phase(
            pool,
            &seed.claim,
            session_permissions::CreateApprovalPhase {
                session_id: seed.session_id,
                transcript_id: seed.transcript_id,
                directive_id: Uuid::new_v4(),
                turn_id: Uuid::new_v4(),
                call_ids: &[call_id],
            },
        )
        .await,
        entity,
        id,
    );
    assert_not_found(
        session_permissions::resume_approval(
            pool,
            &seed.claim,
            seed.transcript_id,
            Uuid::new_v4(),
            "permission-request",
            true,
        )
        .await,
        entity,
        id,
    );
}

#[tokio::test]
async fn permission_phase_writes_reject_archived_sessions() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&pool)
    .await
    .expect("archive session");

    exercise_permission_writes(&pool, &seed, "Session", seed.session_id).await;
}

#[tokio::test]
async fn permission_phase_writes_reject_ended_transcripts() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("end transcript");

    exercise_permission_writes(&pool, &seed, "SessionTranscript", seed.transcript_id).await;
}

#[tokio::test]
async fn permission_phase_writes_reject_mismatched_child_parentage() {
    let Some(pool) = connect().await else { return };
    let left = seed(&pool).await;
    let right = seed(&pool).await;
    let left_approval = seed_approval(&pool, &left).await;
    let right_approval = seed_approval(&pool, &right).await;

    assert_not_found(
        session_permissions::terminalize_policy_denials(
            &pool,
            &left.claim,
            left.session_id,
            left.transcript_id,
            left_approval.source_directive_id,
            right_approval.turn_id,
        )
        .await,
        "SessionTurn",
        right_approval.turn_id,
    );
    assert_not_found(
        session_permissions::create_approval_phase(
            &pool,
            &left.claim,
            session_permissions::CreateApprovalPhase {
                session_id: left.session_id,
                transcript_id: left.transcript_id,
                directive_id: left_approval.source_directive_id,
                turn_id: left_approval.turn_id,
                call_ids: &[right_approval.call_id],
            },
        )
        .await,
        "SessionTurnCall",
        right_approval.call_id,
    );
    assert_not_found(
        session_permissions::resume_approval(
            &pool,
            &left.claim,
            left.transcript_id,
            right_approval.response_directive_id,
            &left_approval.request_id,
            true,
        )
        .await,
        "SessionDirective",
        right_approval.response_directive_id,
    );

    let durable: (String, String) = athena_core_control_service::query_as_checked!(
        "SELECT request.state, call.state \
         FROM session_pending_requests request \
         JOIN session_turn_calls call ON call.id = request.turn_call_id \
         WHERE request.id = $1",
        left_approval.pending_request_id
    )
    .fetch_one(&pool)
    .await
    .expect("mismatched approval remains untouched");
    assert_eq!(
        durable,
        (
            "response_queued".to_string(),
            "waiting_approval".to_string()
        )
    );
}

#[tokio::test]
async fn approval_resume_validates_response_payload_then_updates_one_parent_chain() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let approval = seed_approval(&pool, &seed).await;
    let mismatched_response_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'permission_response', 'processing', \
                 jsonb_build_object('request_id', $3::text, 'approved', true), now())",
        mismatched_response_id,
        seed.transcript_id,
        Uuid::new_v4().to_string()
    )
    .execute(&pool)
    .await
    .expect("mismatched response directive");
    assert!(matches!(
        session_permissions::resume_approval(
            &pool,
            &seed.claim,
            seed.transcript_id,
            mismatched_response_id,
            &approval.request_id,
            true,
        )
        .await,
        Err(StoreError::Validation(_))
    ));

    let outcome = session_permissions::resume_approval(
        &pool,
        &seed.claim,
        seed.transcript_id,
        approval.response_directive_id,
        &approval.request_id,
        true,
    )
    .await
    .expect("resume matching approval");
    assert_eq!(outcome.turn_id, approval.turn_id);
    assert_eq!(
        outcome.source_directive_id,
        Some(approval.source_directive_id)
    );
    assert!(!outcome.waiting_for_more);
    let durable: (String, String, String, String) = athena_core_control_service::query_as_checked!(
        "SELECT request.state, call.state, turn.phase, transcript.status \
         FROM session_pending_requests request \
         JOIN session_turn_calls call ON call.id = request.turn_call_id \
         JOIN session_turns turn ON turn.id = request.turn_id \
         JOIN session_transcripts transcript ON transcript.id = turn.transcript_id \
         WHERE request.id = $1",
        approval.pending_request_id
    )
    .fetch_one(&pool)
    .await
    .expect("resumed approval state");
    assert_eq!(
        durable,
        (
            "resolved".to_string(),
            "ready".to_string(),
            "scheduling".to_string(),
            "processing".to_string(),
        )
    );
    let calls =
        athena_core_control_service::store::session_turns::list_turn_calls(&pool, approval.turn_id)
            .await
            .unwrap();
    assert_eq!(
        calls[0].permission_decision.action,
        athena_core_control::tool_permission::PermissionAction::Allow
    );
    assert_eq!(
        calls[0].permission_decision.chain,
        ["approved:permission_request"]
    );
    assert!(session_permissions::resume_approval(
        &pool,
        &seed.claim,
        seed.transcript_id,
        approval.response_directive_id,
        &approval.request_id,
        true,
    )
    .await
    .is_err());
}

#[tokio::test]
async fn stale_approved_checkout_denies_without_retargeting() {
    let Some(pool) = connect().await else { return };
    for changed_branch in [false, true] {
        assert_stale_approval(pool.clone(), changed_branch).await;
    }
}

async fn assert_stale_approval(pool: PgPool, changed_branch: bool) {
    use athena_core_control::{SessionAttachmentRoute, ToolActorRoute, ToolRoutingFacts};
    use athena_core_control_service::store::session_turns;
    let seed = seed(&pool).await;
    let approval = seed_approval(&pool, &seed).await;
    let attachment_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let repo_id = format!("https://github.com/example/{workspace_id}.git");
    if changed_branch {
        let current = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO workspaces (id, lab_id, name, repo_url) \
             VALUES ($1, $2, 'repo', $3)",
            workspace_id,
            seed.lab_id,
            &repo_id
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!(
            "INSERT INTO authoring_contexts \
                 (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
             VALUES ($1, $2, $3, $4, $5, $6, $6)",
            current,
            seed.lab_id,
            workspace_id,
            &repo_id,
            &repo_id,
            "feature"
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!(
            "INSERT INTO session_attachments \
                 (id, session_id, user_id, workspace_id, position, seed_branch_name, selected_authoring_context_id) \
             VALUES ($1, $2, $3, $4, 0, 'main', $5)",
            attachment_id, seed.session_id, seed.user_id, workspace_id, current
        ).execute(&pool).await.unwrap();
    }
    let routing = ToolRoutingFacts {
        actor: ToolActorRoute {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            user_id: seed.user_id,
        },
        target_attachment_id: Some(attachment_id),
        attachment_snapshot: vec![SessionAttachmentRoute {
            attachment_id,
            workspace_id,
            selection_version: 1,
            authoring_context_id: Uuid::new_v4(),
            repo_id,
            branch_name: "main".into(),
            published_head_sha: None,
            materialization_binding_id: None,
            compute_endpoint_id: None,
            connection_generation: None,
            target_kind: None,
            worktree_path: None,
        }],
        routing_error: None,
        input_error: None,
        model_tool_format: "anthropic_messages".into(),
    };
    let pinned = routing.into_value();
    let call = session_turns::list_turn_calls(&pool, approval.turn_id)
        .await
        .unwrap()
        .remove(0);
    sqlx::query!(
        "UPDATE session_turn_calls SET permission_decision = $2, routing_facts = $3 WHERE id = $1",
        call.id,
        call.permission_decision as _,
        &pinned
    )
    .execute(&pool)
    .await
    .unwrap();
    session_permissions::resume_approval(
        &pool,
        &seed.claim,
        seed.transcript_id,
        approval.response_directive_id,
        &approval.request_id,
        true,
    )
    .await
    .unwrap();
    assert!(
        !session_turns::mark_calls_running(&pool, &seed.claim, &[call.id])
            .await
            .unwrap()
    );
    let denied = session_turns::list_turn_calls(&pool, approval.turn_id)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(denied.state, "denied");
    assert_eq!(denied.routing_facts, pinned);
    assert!(denied
        .result_block
        .unwrap()
        .to_string()
        .contains("Stale route"));
}
