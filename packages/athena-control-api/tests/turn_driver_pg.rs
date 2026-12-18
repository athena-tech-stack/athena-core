//! PG-backed proof of the driver's choreography: causal input delivery,
//! the machine's decisions applied to the stores, and outcome completion.
//! Skips without ATHENA_TEST_DATABASE_URL.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::turn_driver::{advance_step, claim_step, complete_step, DriverStep};
use athena_core_control::tool_permission::{PermissionAction, PermissionDecision};
use athena_core_control::turn_phase_machine::{DirectiveOutcome, PhaseDecision};
use athena_core_control_service::store::session_runtime_claims::TranscriptDriverClaim;
use athena_core_control_service::store::session_turns::{
    create_turn_with_calls, NewTurn, NewTurnCall,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use uuid::Uuid;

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

async fn seed_transcript(pool: &PgPool) -> (Uuid, Uuid, TranscriptDriverClaim) {
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("driver-pg-{user_id}@test.local"),
    )
    .await;
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'driver', $2, now())",
        team_id,
        format!("driver-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, \
             created_at) \
         VALUES ($1, $2, $3, 'driver lab', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("driver-lab-{lab_id}")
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
         VALUES ($1, $2, $3, 'driver', \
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
              model_route_id, approval_mode, created_at) \
         VALUES ($1, $2, $3, 1, 'driver', 'idle', 0, \
                 (SELECT id FROM model_routes ORDER BY sort_order, id LIMIT 1), 'skip', now())",
        transcript_id,
        session_id,
        user_id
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
    (session_id, transcript_id, claim)
}

async fn transcript_model_route_id(pool: &PgPool, transcript_id: Uuid) -> Uuid {
    sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        transcript_id,
    )
    .fetch_one(pool)
    .await
    .expect("transcript model route")
}

async fn seed_directive(pool: &PgPool, transcript_id: Uuid, kind: &str) -> Uuid {
    let id = Uuid::new_v4();
    let payload = if matches!(kind, "user_message" | "system_event") {
        let event_id = Uuid::new_v4();
        let event_seq: i32 = sqlx::query_scalar!(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS \"value!\" FROM session_events WHERE transcript_id = $1",
            transcript_id
        )
        .fetch_one(pool)
        .await
        .expect("event seq");
        let source_run_id = Uuid::new_v4();
        let (event_kind, content) = if kind == "user_message" {
            (
                "user_message",
                json!({"content": format!("queued message {id}")}),
            )
        } else {
            (
                "run_wake",
                json!({
                    "run_id": source_run_id,
                    "gate_id": Uuid::new_v4(),
                    "gate_firing_id": Uuid::new_v4(),
                    "action_index": 0,
                    "context": "Inspect the disconnected worker.",
                    "content": "Inspect the disconnected worker.",
                    "summary": "Inspect the disconnected worker.",
                    "trigger_event": {
                        "id": "41",
                        "run_sequence": "9",
                        "run_id": source_run_id,
                        "execution_attempt_id": null,
                        "event_type": "run_status",
                        "event_name": "failed",
                        "node_id": null,
                        "payload": {"status": "failed"},
                        "created_at": "2026-07-29T12:00:00Z",
                    },
                }),
            )
        };
        sqlx::query!(
            "INSERT INTO session_events (id, transcript_id, seq, kind, payload, created_at) \
             VALUES ($1, $2, $3, $4, $5, now())",
            event_id,
            transcript_id,
            event_seq,
            event_kind,
            &content
        )
        .execute(pool)
        .await
        .expect("user event");
        json!({"_routing": {"cause_event_ids": [event_id]}})
    } else {
        json!({})
    };
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, $3, 'pending', $4, now())",
        id,
        transcript_id,
        kind,
        payload
    )
    .execute(pool)
    .await
    .expect("directive");
    id
}

#[tokio::test]
async fn idle_when_nothing_pending() {
    let Some(pool) = connect().await else { return };
    let (_, transcript_id, claim) = seed_transcript(&pool).await;
    let step = claim_step(&pool, &claim, transcript_id)
        .await
        .expect("step");
    assert_eq!(step, DriverStep::Idle);
}

#[tokio::test]
async fn system_event_is_delivered_at_its_claimed_causal_boundary() {
    let Some(pool) = connect().await else { return };
    let (_, transcript_id, claim) = seed_transcript(&pool).await;
    let directive_id = seed_directive(&pool, transcript_id, "system_event").await;

    assert_eq!(
        claim_step(&pool, &claim, transcript_id)
            .await
            .expect("claim"),
        DriverStep::Claimed { directive_id }
    );
    let (kind, payload): (String, serde_json::Value) =
        athena_core_control_service::query_as_checked!(
            "SELECT kind, payload FROM session_transcript_items \
         WHERE transcript_id = $1 AND visible_to_model = true",
            transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("system event model delivery");
    assert_eq!(kind, "run_wake");
    assert_eq!(payload["context"], "Inspect the disconnected worker.");
}

#[tokio::test]
async fn claims_the_oldest_pending() {
    let Some(pool) = connect().await else { return };
    let (_, transcript_id, claim) = seed_transcript(&pool).await;
    let first = seed_directive(&pool, transcript_id, "user_message").await;
    let step = claim_step(&pool, &claim, transcript_id)
        .await
        .expect("step");
    match step {
        DriverStep::Claimed { directive_id, .. } => assert_eq!(directive_id, first),
        other => panic!("expected a claim, got {other:?}"),
    }
    let status: String =
        sqlx::query_scalar!("SELECT status FROM session_directives WHERE id = $1", first)
            .fetch_one(&pool)
            .await
            .expect("status");
    assert_eq!(status, "processing");
}

#[tokio::test]
async fn continues_the_manual_queue_after_a_terminal_error() {
    let Some(pool) = connect().await else { return };
    let (_, transcript_id, claim) = seed_transcript(&pool).await;
    let first = seed_directive(&pool, transcript_id, "user_message").await;
    let second = seed_directive(&pool, transcript_id, "user_message").await;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'error' WHERE id = $1",
        transcript_id
    )
    .execute(&pool)
    .await
    .expect("mark terminal error");

    let first_step = claim_step(&pool, &claim, transcript_id)
        .await
        .expect("first claim");
    assert_eq!(
        first_step,
        DriverStep::Claimed {
            directive_id: first,
        }
    );
    sqlx::query!(
        "UPDATE session_directives SET status = 'completed' WHERE id = $1",
        first
    )
    .execute(&pool)
    .await
    .expect("complete first directive");
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'error' WHERE id = $1",
        transcript_id
    )
    .execute(&pool)
    .await
    .expect("preserve terminal error before next claim");

    let second_step = claim_step(&pool, &claim, transcript_id)
        .await
        .expect("second claim");
    assert_eq!(
        second_step,
        DriverStep::Claimed {
            directive_id: second,
        }
    );
}

#[tokio::test]
async fn claim_uses_the_persisted_waiting_state() {
    let Some(pool) = connect().await else { return };
    let (_, transcript_id, claim) = seed_transcript(&pool).await;
    let user_message = seed_directive(&pool, transcript_id, "user_message").await;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'waiting' WHERE id = $1",
        transcript_id
    )
    .execute(&pool)
    .await
    .expect("mark waiting");

    assert_eq!(
        claim_step(&pool, &claim, transcript_id)
            .await
            .expect("waiting claim"),
        DriverStep::Idle
    );
    let pending: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        user_message
    )
    .fetch_one(&pool)
    .await
    .expect("pending user message");
    assert_eq!(pending, "pending");

    let response = seed_directive(&pool, transcript_id, "session_response").await;
    assert_eq!(
        claim_step(&pool, &claim, transcript_id)
            .await
            .expect("response claim"),
        DriverStep::Claimed {
            directive_id: response,
        }
    );
}

#[tokio::test]
async fn user_claim_delivers_input_once_at_the_causal_boundary() {
    let Some(pool) = connect().await else { return };
    let (session_id, transcript_id, claim) = seed_transcript(&pool).await;
    sqlx::query!(
        "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, role, kind, payload, \
              visible_to_ui, visible_to_model, created_at) \
         VALUES ($1, $2, $3, 1, 'assistant', 'assistant_text', $4, true, true, now())",
        Uuid::new_v4(),
        session_id,
        transcript_id,
        json!({"text": "response that was already in flight"})
    )
    .execute(&pool)
    .await
    .expect("prior assistant response");

    let user_event_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_events (id, transcript_id, seq, kind, payload, created_at) \
         VALUES ($1, $2, 1, 'user_message', $3, now())",
        user_event_id,
        transcript_id,
        json!({"content": "also inspect tests"})
    )
    .execute(&pool)
    .await
    .expect("user event");

    // Ingress is immediately visible to the UI, but deliberately absent from
    // provider history until its directive wins the next causal boundary.
    sqlx::query!(
        "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, role, kind, payload, \
              visible_to_ui, visible_to_model, source_event_id, created_at) \
         VALUES ($1, $2, $3, 2, 'user', 'user_message', $4, true, false, $5, now())",
        Uuid::new_v4(),
        session_id,
        transcript_id,
        json!({"content": "also inspect tests"}),
        user_event_id
    )
    .execute(&pool)
    .await
    .expect("ui-only user item");

    let user_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', $3, now())",
        user_id,
        transcript_id,
        json!({"_routing": {"cause_event_ids": [user_event_id]}})
    )
    .execute(&pool)
    .await
    .expect("directive");

    let step = claim_step(&pool, &claim, transcript_id)
        .await
        .expect("claim");
    assert_eq!(
        step,
        DriverStep::Claimed {
            directive_id: user_id,
        }
    );

    let rows: Vec<(i32, bool, bool, serde_json::Value)> =
        athena_core_control_service::query_as_checked!(
            "SELECT seq, visible_to_ui, visible_to_model, payload \
         FROM session_transcript_items \
         WHERE transcript_id = $1 AND source_event_id = $2 \
         ORDER BY seq",
            transcript_id,
            user_event_id
        )
        .fetch_all(&pool)
        .await
        .expect("causal deliveries");
    assert_eq!(rows.len(), 2);
    assert_eq!((rows[0].0, rows[0].1, rows[0].2), (2, true, false));
    assert_eq!((rows[1].0, rows[1].1, rows[1].2), (3, false, true));
    assert_eq!(rows[1].3["content"], "also inspect tests");

    let delivered_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items \
         WHERE transcript_id = $1 AND source_event_id = $2 \
           AND visible_to_model AND kind = 'user_message'",
        transcript_id,
        user_event_id
    )
    .fetch_one(&pool)
    .await
    .expect("delivery count");
    assert_eq!(delivered_count, 1);
}

#[tokio::test]
async fn advance_completes_an_empty_turn() {
    let Some(pool) = connect().await else { return };
    let (session_id, transcript_id, claim) = seed_transcript(&pool).await;
    let model_route_id = transcript_model_route_id(&pool, transcript_id).await;
    let turn_id = create_turn_with_calls(
        &pool,
        &claim,
        NewTurn {
            thinking: None,
            session_id,
            transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &[],
    )
    .await
    .expect("turn");
    let decision = advance_step(&pool, &claim, turn_id).await.expect("advance");
    assert_eq!(
        decision,
        PhaseDecision::Complete {
            outcome: DirectiveOutcome::Complete
        }
    );
    let phase: String =
        sqlx::query_scalar!("SELECT phase FROM session_turns WHERE id = $1", turn_id)
            .fetch_one(&pool)
            .await
            .expect("phase");
    assert_eq!(phase, "complete");
}

#[tokio::test]
async fn advance_marks_the_frontier_running() {
    let Some(pool) = connect().await else { return };
    let (session_id, transcript_id, claim) = seed_transcript(&pool).await;
    let model_route_id = transcript_model_route_id(&pool, transcript_id).await;
    let input = json!({"cmd": "pwd"});
    let meta = athena_core_control::validate_and_classify_session_tool("exec_command", &input)
        .unwrap()
        .into_value();
    let empty = json!({});
    let turn_id = create_turn_with_calls(
        &pool,
        &claim,
        NewTurn {
            thinking: None,
            session_id,
            transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &[NewTurnCall {
            tool_index: 0,
            tool_use_id: Some("tool_call:t:0"),
            tool_name: "exec_command",
            tool_input: &input,
            routing_facts: &empty,
            invocation_meta: &meta,
            permission_decision: &PermissionDecision {
                action: PermissionAction::Allow,
                mode: "skip".into(),
                reason: None,
                chain: vec![],
            },
        }],
    )
    .await
    .expect("turn");
    let decision = advance_step(&pool, &claim, turn_id).await.expect("advance");
    assert_eq!(decision, PhaseDecision::Execute { calls: vec![0] });
    let state: String = sqlx::query_scalar!(
        "SELECT state FROM session_turn_calls WHERE turn_id = $1",
        turn_id
    )
    .fetch_one(&pool)
    .await
    .expect("state");
    assert_eq!(state, "running");
}

#[tokio::test]
async fn malformed_permissions_and_unapproved_calls_cannot_become_running() {
    use athena_core_control_service::store::session_turns::{list_turn_calls, mark_calls_running};

    let Some(pool) = connect().await else { return };
    let (session_id, transcript_id, claim) = seed_transcript(&pool).await;
    let model_route_id = transcript_model_route_id(&pool, transcript_id).await;
    let empty = json!({});
    let input = json!({"action":"list"});
    let meta = athena_core_control::validate_and_classify_session_tool("athena_run_get", &input)
        .unwrap()
        .into_value();
    let allow = PermissionDecision {
        action: PermissionAction::Allow,
        mode: "skip".into(),
        reason: None,
        chain: vec![],
    };
    let turn_id = create_turn_with_calls(
        &pool,
        &claim,
        NewTurn {
            thinking: None,
            session_id,
            transcript_id,
            source_directive_id: None,
            turn_index: 0,
            model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &(0..2)
            .map(|tool_index| NewTurnCall {
                tool_index,
                tool_use_id: None,
                tool_name: "athena_run_get",
                tool_input: &input,
                routing_facts: &empty,
                invocation_meta: &meta,
                permission_decision: &allow,
            })
            .collect::<Vec<_>>(),
    )
    .await
    .unwrap();
    let calls = list_turn_calls(&pool, turn_id).await.unwrap();
    let ids: Vec<_> = calls.iter().map(|call| call.id).collect();
    for invalid in [
        json!({}),
        json!({"mode": "skip", "chain": []}),
        json!({"action": null, "mode": "skip", "chain": []}),
        json!({"action": "unknown", "mode": "skip", "chain": []}),
        json!({"action": "allow", "mode": "skip", "chain": "invalid"}),
        json!({"action": "deny", "mode": "skip", "chain": []}),
        json!({"action": "needs_confirmation", "mode": "ask", "chain": []}),
    ] {
        sqlx::query!(
            "UPDATE session_turn_calls SET permission_decision = $2 WHERE id = $1",
            ids[1],
            invalid
        )
        .execute(&pool)
        .await
        .unwrap();
        if serde_json::from_value::<PermissionDecision>(invalid.clone()).is_err() {
            assert!(
                advance_step(&pool, &claim, turn_id).await.is_err(),
                "{invalid}"
            );
        }
        assert!(
            mark_calls_running(&pool, &claim, &ids).await.is_err(),
            "{invalid}"
        );
        let states = sqlx::query_scalar!(
            "SELECT state FROM session_turn_calls WHERE turn_id = $1 ORDER BY tool_index",
            turn_id
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(states, ["planned", "planned"], "{invalid}");
    }
    sqlx::query!(
        "UPDATE session_turn_calls SET permission_decision = $2 WHERE id = $1",
        ids[1],
        serde_json::to_value(&allow).unwrap()
    )
    .execute(&pool)
    .await
    .unwrap();
    let stale_claim = TranscriptDriverClaim {
        claim_token: Uuid::new_v4(),
        ..claim.clone()
    };
    assert!(mark_calls_running(&pool, &stale_claim, &ids).await.is_err());
    mark_calls_running(&pool, &claim, &ids).await.unwrap();
}

#[tokio::test]
async fn completion_maps_outcomes() {
    let Some(pool) = connect().await else { return };
    for (outcome, directive_status, transcript_status) in [
        (DirectiveOutcome::Complete, "completed", "idle"),
        (DirectiveOutcome::Continue, "completed", "idle"),
        (DirectiveOutcome::Drop, "dropped", "idle"),
        (DirectiveOutcome::Fail, "failed", "idle"),
        (DirectiveOutcome::Interrupt, "interrupted", "idle"),
        (DirectiveOutcome::Wait, "processing", "processing"),
    ] {
        let (_, transcript_id, claim) = seed_transcript(&pool).await;
        let directive = seed_directive(&pool, transcript_id, "user_message").await;
        claim_step(&pool, &claim, transcript_id)
            .await
            .expect("claim");
        complete_step(&pool, &claim, directive, outcome)
            .await
            .expect("apply outcome");
        let status = sqlx::query_scalar!(
            "SELECT status FROM session_directives WHERE id = $1",
            directive
        )
        .fetch_one(&pool)
        .await
        .expect("status");
        assert_eq!(status, directive_status, "{outcome:?}");
        let status = sqlx::query_scalar!(
            "SELECT status FROM session_transcripts WHERE id = $1",
            transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("transcript status");
        assert_eq!(status, transcript_status, "{outcome:?}");
    }
}

#[tokio::test]
async fn requeued_directive_is_idle_but_remains_pending() {
    let Some(pool) = connect().await else { return };
    let (_, transcript_id, claim) = seed_transcript(&pool).await;
    let directive = seed_directive(&pool, transcript_id, "user_message").await;
    claim_step(&pool, &claim, transcript_id)
        .await
        .expect("claim");

    athena_core_control_service::store::session_directives::complete_directive(
        &pool, &claim, directive, "pending",
    )
    .await
    .expect("requeue");

    let directive_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive
    )
    .fetch_one(&pool)
    .await
    .expect("directive status");
    assert_eq!(directive_status, "pending");
    let transcript_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("transcript status");
    assert_eq!(transcript_status, "idle");
}

#[tokio::test]
async fn completing_response_preserves_an_active_source_turn() {
    let Some(pool) = connect().await else { return };
    let (session_id, transcript_id, claim) = seed_transcript(&pool).await;
    let model_route_id = transcript_model_route_id(&pool, transcript_id).await;
    let source_directive = seed_directive(&pool, transcript_id, "user_message").await;
    claim_step(&pool, &claim, transcript_id)
        .await
        .expect("claim source directive");
    create_turn_with_calls(
        &pool,
        &claim,
        NewTurn {
            thinking: None,
            session_id,
            transcript_id,
            source_directive_id: Some(source_directive),
            turn_index: 0,
            model_route_id,
            context_generation: 1,
            provider_state_before: None,
            provider_state_after: None,
            diagnostics: None,
            provider_disposition: "complete",
            truncation_reason: "none",
            active_context_tokens: 0,
            usage: None,
        },
        &[],
    )
    .await
    .expect("active source turn");
    let response_directive = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at, started_at) \
         VALUES ($1, $2, 'permission_response', 'processing', '{}'::jsonb, now(), now())",
        response_directive,
        transcript_id
    )
    .execute(&pool)
    .await
    .expect("response directive");

    athena_core_control_service::store::session_directives::complete_directive(
        &pool,
        &claim,
        response_directive,
        "processed",
    )
    .await
    .expect("complete response directive");

    let transcript_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("transcript status");
    assert_eq!(transcript_status, "processing");
}
