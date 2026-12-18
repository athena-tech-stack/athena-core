#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use std::{env, time::Duration};

use athena_core_control_service::store::session_directives::{
    claim_directive, interrupt_transcript,
};
use athena_core_control_service::store::session_lifecycle;
use athena_core_control_service::store::session_runtime_claims::{
    fair_runnable_candidates, release_transcript_claim, try_claim_transcript,
    validate_transcript_claim, TranscriptClaimOutcome, TranscriptDriverClaim,
    TranscriptRuntimeCandidate,
};
use athena_core_control_service::store::{session_runtime_claims, StoreError};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

async fn connect() -> Option<PgPool> {
    let Ok(url) = env::var("ATHENA_TEST_DATABASE_URL") else {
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

async fn seed_team(pool: &PgPool, transcript_count: usize) -> Vec<TranscriptRuntimeCandidate> {
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("runtime-claim-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Runtime claims', $2)",
        team_id,
        format!("runtime-claims-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Runtime claims', $4, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("runtime-claims-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    let model_id = Uuid::new_v4();
    let connection_id = Uuid::new_v4();
    let route_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, 'claude', 'Claude', 'test', \
                 100000, 90000, true, 0)",
        model_id,
        team_id,
        format!("claude-{team_id}"),
    )
    .execute(pool)
    .await
    .expect("seed model");
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, is_active) \
         VALUES ($1, 'team', $2, $3, 'https://inference.test/v1', 'none', 'none', true)",
        connection_id,
        team_id,
        format!("test-{connection_id}"),
    )
    .execute(pool)
    .await
    .expect("seed connection");
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, is_active, sort_order) \
         VALUES ($1, $2, $3, 'anthropic_messages', true, 0)",
        route_id,
        model_id,
        connection_id,
    )
    .execute(pool)
    .await
    .expect("seed route");

    let mut candidates = Vec::with_capacity(transcript_count);
    for ordinal in 1..=transcript_count {
        let session_id = Uuid::new_v4();
        let transcript_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO athena_sessions \
                 (id, lab_id, created_by_user_id, title, \
                  input_tokens, output_tokens, total_turns, total_cost_microusd) \
             VALUES ($1, $2, $3, 'Runtime claim', 0, 0, 0, 0)",
            session_id,
            lab_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed session");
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
        .expect("seed session user state");
        sqlx::query!("INSERT INTO session_transcripts \
                 (id, session_id, user_id, lifecycle_generation, context_generation, ordinal, starter_preview, status, \
                  pending_directive_count, model_route_id) \
             VALUES ($1, $2, $3, 1, 1, $4, 'Runtime claim', 'idle', 1, $5)", transcript_id, session_id, user_id, i32::try_from(ordinal).expect("test ordinal"), route_id)
        .execute(pool)
        .await
        .expect("seed transcript");
        sqlx::query!(
            "INSERT INTO session_directives (id, transcript_id, kind, status, payload) \
             VALUES ($1, $2, 'interrupt', 'pending', '{}'::jsonb)",
            Uuid::new_v4(),
            transcript_id
        )
        .execute(pool)
        .await
        .expect("seed pending directive");
        candidates.push(TranscriptRuntimeCandidate {
            transcript_id,
            team_id,
            lifecycle_generation: 1,
            adapter: "anthropic_messages".to_string(),
            requires_inference_worker: false,
        });
    }
    candidates
}

async fn claim(
    pool: &PgPool,
    candidate: &TranscriptRuntimeCandidate,
    process_id: Uuid,
    team_limit: i64,
) -> TranscriptClaimOutcome {
    try_claim_transcript(
        pool,
        candidate,
        process_id,
        team_limit,
        Duration::from_secs(90),
    )
    .await
    .expect("claim outcome")
}

fn expect_claimed(outcome: TranscriptClaimOutcome) -> TranscriptDriverClaim {
    match outcome {
        TranscriptClaimOutcome::Claimed(claim) => claim,
        outcome => panic!("expected claim, got {outcome:?}"),
    }
}

#[tokio::test]
async fn team_limit_is_shared_across_replica_owners() {
    let Some(pool) = connect().await else { return };
    let candidates = seed_team(&pool, 3).await;
    let other_team = seed_team(&pool, 1).await;
    let first = expect_claimed(claim(&pool, &candidates[0], Uuid::new_v4(), 2).await);
    let _second = expect_claimed(claim(&pool, &candidates[1], Uuid::new_v4(), 2).await);
    assert_eq!(
        claim(&pool, &candidates[2], Uuid::new_v4(), 2).await,
        TranscriptClaimOutcome::TeamAtCapacity
    );
    let _independent = expect_claimed(claim(&pool, &other_team[0], Uuid::new_v4(), 2).await);

    assert!(release_transcript_claim(&pool, &first)
        .await
        .expect("release first claim"));
    let _replacement = expect_claimed(claim(&pool, &candidates[2], Uuid::new_v4(), 2).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_replica_claims_cannot_overbook_a_team() {
    let Some(pool) = connect().await else { return };
    let candidates = seed_team(&pool, 2).await;
    let first_pool = pool.clone();
    let second_pool = pool.clone();
    let first_candidate = candidates[0].clone();
    let second_candidate = candidates[1].clone();
    let (first, second) = tokio::join!(
        async move { claim(&first_pool, &first_candidate, Uuid::new_v4(), 1).await },
        async move { claim(&second_pool, &second_candidate, Uuid::new_v4(), 1).await },
    );
    let outcomes = [first, second];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, TranscriptClaimOutcome::Claimed(_)))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, TranscriptClaimOutcome::TeamAtCapacity))
            .count(),
        1
    );
}

#[tokio::test]
async fn expired_claim_is_reclaimed_and_old_token_is_fenced() {
    let Some(pool) = connect().await else { return };
    let mut candidates = seed_team(&pool, 1).await;
    let candidate = candidates.remove(0);
    let old = expect_claimed(claim(&pool, &candidate, Uuid::new_v4(), 1).await);
    sqlx::query!(
        "UPDATE session_transcript_runtime_claims \
         SET lease_expires_at = now() - interval '1 second' WHERE transcript_id = $1",
        candidate.transcript_id
    )
    .execute(&pool)
    .await
    .expect("expire old claim");
    let replacement = expect_claimed(claim(&pool, &candidate, Uuid::new_v4(), 1).await);
    assert_ne!(old.claim_token, replacement.claim_token);
    assert!(!validate_transcript_claim(&pool, &old)
        .await
        .expect("validate old token"));
    assert!(validate_transcript_claim(&pool, &replacement)
        .await
        .expect("validate replacement token"));
    assert!(!release_transcript_claim(&pool, &old)
        .await
        .expect("old token cannot release replacement"));
}

#[tokio::test]
async fn stale_driver_mutation_is_rejected_after_reclaim() {
    let Some(pool) = connect().await else { return };
    let candidate = seed_team(&pool, 1).await.remove(0);
    let old = expect_claimed(claim(&pool, &candidate, Uuid::new_v4(), 1).await);
    let directive_id: Uuid = sqlx::query_scalar!(
        "SELECT id FROM session_directives WHERE transcript_id = $1",
        candidate.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("seeded directive");
    sqlx::query!(
        "UPDATE session_transcript_runtime_claims \
         SET lease_expires_at = now() - interval '1 second' WHERE transcript_id = $1",
        candidate.transcript_id
    )
    .execute(&pool)
    .await
    .expect("expire old claim");
    let replacement = expect_claimed(claim(&pool, &candidate, Uuid::new_v4(), 1).await);

    let stale = claim_directive(&pool, &old, directive_id)
        .await
        .expect_err("stale owner must not claim durable work");
    assert!(matches!(stale, StoreError::TranscriptRuntimeClaimLost));
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("directive remains pending");
    assert_eq!(status, "pending");

    assert!(claim_directive(&pool, &replacement, directive_id)
        .await
        .expect("replacement owner claims work"));
}

#[tokio::test]
async fn processed_interrupt_is_an_idempotent_no_op() {
    let Some(pool) = connect().await else { return };
    let candidate = seed_team(&pool, 1).await.remove(0);
    let old = expect_claimed(claim(&pool, &candidate, Uuid::new_v4(), 1).await);
    let interrupt_id: Uuid = sqlx::query_scalar!(
        "SELECT id FROM session_directives WHERE transcript_id = $1 AND kind = 'interrupt'",
        candidate.transcript_id
    )
    .fetch_one(&pool)
    .await
    .expect("seeded interrupt");
    assert!(claim_directive(&pool, &old, interrupt_id)
        .await
        .expect("claim Stop"));
    let later_user_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb, now())",
        later_user_id,
        candidate.transcript_id
    )
    .execute(&pool)
    .await
    .expect("later user work");

    sqlx::query!(
        "UPDATE session_transcript_runtime_claims \
         SET lease_expires_at = now() - interval '1 second' WHERE transcript_id = $1",
        candidate.transcript_id
    )
    .execute(&pool)
    .await
    .expect("expire Stop owner");
    let replacement = expect_claimed(claim(&pool, &candidate, Uuid::new_v4(), 1).await);
    let stale = interrupt_transcript(&pool, &old, candidate.transcript_id, interrupt_id)
        .await
        .expect_err("stale Stop owner must be fenced");
    assert!(matches!(stale, StoreError::TranscriptRuntimeClaimLost));
    let before_replacement: (i64, String, String) = athena_core_control_service::query_as_checked!(
        "SELECT transcript.context_generation, stop.status, later.status \
         FROM session_transcripts transcript \
         JOIN session_directives stop ON stop.id = $2 \
         JOIN session_directives later ON later.id = $3 \
         WHERE transcript.id = $1",
        candidate.transcript_id,
        interrupt_id,
        later_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("state after stale Stop attempt");
    assert_eq!(
        before_replacement,
        (1, "processing".to_string(), "pending".to_string())
    );

    interrupt_transcript(&pool, &replacement, candidate.transcript_id, interrupt_id)
        .await
        .expect("apply Stop");
    let after_first: (i64, String, String) = athena_core_control_service::query_as_checked!(
        "SELECT transcript.context_generation, stop.status, later.status \
         FROM session_transcripts transcript \
         JOIN session_directives stop ON stop.id = $2 \
         JOIN session_directives later ON later.id = $3 \
         WHERE transcript.id = $1",
        candidate.transcript_id,
        interrupt_id,
        later_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("state after first Stop");
    assert_eq!(
        after_first,
        (2, "processed".to_string(), "pending".to_string())
    );

    interrupt_transcript(&pool, &replacement, candidate.transcript_id, interrupt_id)
        .await
        .expect("duplicate Stop is accepted as a no-op");
    let after_duplicate: (i64, String, String) = athena_core_control_service::query_as_checked!(
        "SELECT transcript.context_generation, stop.status, later.status \
         FROM session_transcripts transcript \
         JOIN session_directives stop ON stop.id = $2 \
         JOIN session_directives later ON later.id = $3 \
         WHERE transcript.id = $1",
        candidate.transcript_id,
        interrupt_id,
        later_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("state after duplicate Stop");
    assert_eq!(after_duplicate, after_first);
}

#[tokio::test]
async fn candidate_reclaim_does_not_delete_a_sibling_claim_under_mutation() {
    let Some(pool) = connect().await else { return };
    let candidates = seed_team(&pool, 2).await;
    let first = expect_claimed(claim(&pool, &candidates[0], Uuid::new_v4(), 2).await);
    let sibling = expect_claimed(claim(&pool, &candidates[1], Uuid::new_v4(), 2).await);

    let mut sibling_tx = pool.begin().await.expect("begin sibling mutation");
    session_lifecycle::lock_active_transcript(&mut sibling_tx, sibling.transcript_id)
        .await
        .expect("lock sibling transcript");
    session_runtime_claims::require_transcript_claim_tx(
        &mut sibling_tx,
        &sibling,
        sibling.transcript_id,
    )
    .await
    .expect("validate sibling claim in its mutation transaction");

    sqlx::query!(
        "UPDATE session_transcript_runtime_claims \
         SET lease_expires_at = now() - interval '1 second' \
         WHERE transcript_id = ANY($1)",
        &[first.transcript_id, sibling.transcript_id]
    )
    .execute(&pool)
    .await
    .expect("expire both leases after sibling validation");
    let _replacement = expect_claimed(claim(&pool, &candidates[0], Uuid::new_v4(), 2).await);

    let sibling_row_remains: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_transcript_runtime_claims \
         WHERE transcript_id = $1 AND claim_token = $2) AS \"value!\"",
        sibling.transcript_id,
        sibling.claim_token
    )
    .fetch_one(&pool)
    .await
    .expect("inspect sibling claim");
    assert!(
        sibling_row_remains,
        "reclaiming one candidate must not delete another transcript's claim"
    );
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        sibling.transcript_id
    )
    .execute(&mut *sibling_tx)
    .await
    .expect("finish already-fenced sibling mutation");
    sibling_tx.commit().await.expect("commit sibling mutation");
}

#[tokio::test]
async fn fair_scan_returns_one_oldest_candidate_per_team_and_supports_rotation() {
    let Some(pool) = connect().await else { return };
    let first_team = seed_team(&pool, 2).await;
    let second_team = seed_team(&pool, 2).await;
    let third_team = seed_team(&pool, 2).await;
    let owned_team_ids = [
        first_team[0].team_id,
        second_team[0].team_id,
        third_team[0].team_id,
    ];
    let mut cursor = None;
    let mut selected = Vec::new();
    loop {
        let rows = fair_runnable_candidates(
            &pool,
            cursor,
            None,
            &["anthropic_messages".to_string()],
            &[],
            &[],
            256,
        )
        .await
        .expect("fair candidate scan");
        if rows.is_empty() {
            break;
        }
        cursor = rows.last().map(|row| row.team_id);
        selected.extend(
            rows.into_iter()
                .filter(|row| owned_team_ids.contains(&row.team_id)),
        );
    }
    assert_eq!(selected.len(), 3);
    assert!(selected
        .iter()
        .any(|row| row.transcript_id == first_team[0].transcript_id));
    assert!(selected
        .iter()
        .any(|row| row.transcript_id == second_team[0].transcript_id));
    assert!(selected
        .iter()
        .any(|row| row.transcript_id == third_team[0].transcript_id));

    let mut sorted_team_ids = owned_team_ids;
    sorted_team_ids.sort_unstable();
    let rotation_start = sorted_team_ids[1];
    let upper = fair_runnable_candidates(
        &pool,
        Some(rotation_start),
        None,
        &["anthropic_messages".to_string()],
        &[],
        &[],
        10_000,
    )
    .await
    .expect("scan teams above cursor");
    let wrapped = fair_runnable_candidates(
        &pool,
        None,
        Some(rotation_start),
        &["anthropic_messages".to_string()],
        &[],
        &[],
        10_000,
    )
    .await
    .expect("wrap scan through cursor");
    let rotated_owned_team_ids = upper
        .into_iter()
        .chain(wrapped)
        .map(|row| row.team_id)
        .filter(|team_id| owned_team_ids.contains(team_id))
        .collect::<Vec<_>>();
    assert_eq!(
        rotated_owned_team_ids,
        vec![sorted_team_ids[2], sorted_team_ids[0], sorted_team_ids[1]]
    );
}

async fn seed_processing_turn(
    pool: &PgPool,
    candidate: &TranscriptRuntimeCandidate,
    phase: Option<&str>,
    turn_index: i32,
) -> Uuid {
    let directive_id = sqlx::query_scalar!(
        "UPDATE session_directives SET kind = 'user_message', status = 'processing' \
         WHERE transcript_id = $1 RETURNING id",
        candidate.transcript_id
    )
    .fetch_one(pool)
    .await
    .expect("processing source directive");
    let status = if matches!(phase, Some("waiting_approval" | "waiting_session_question")) {
        "waiting"
    } else {
        "processing"
    };
    sqlx::query!(
        "UPDATE session_transcripts SET status = $2 WHERE id = $1",
        candidate.transcript_id,
        status
    )
    .execute(pool)
    .await
    .expect("transcript status");
    if let Some(phase) = phase {
        sqlx::query!(
            "INSERT INTO session_turns \
                 (id, session_id, transcript_id, source_directive_id, turn_index, \
                  model_id, model_route_id, inference_connection_id, phase) \
             SELECT $1, transcript.session_id, transcript.id, $2, $3, \
                    route.model_id, route.id, route.inference_connection_id, $4 \
             FROM session_transcripts transcript \
             JOIN model_routes route ON route.id = transcript.model_route_id \
             WHERE transcript.id = $5",
            Uuid::new_v4(),
            directive_id,
            turn_index,
            phase,
            candidate.transcript_id
        )
        .execute(pool)
        .await
        .expect("source turn");
    }
    directive_id
}

async fn scan_team(
    pool: &PgPool,
    team_id: Uuid,
    adapters: &[String],
) -> Vec<TranscriptRuntimeCandidate> {
    fair_runnable_candidates(
        pool,
        Some(Uuid::from_u128(team_id.as_u128() - 1)),
        Some(team_id),
        adapters,
        &[],
        &[],
        256,
    )
    .await
    .expect("scan exactly one team")
}

#[tokio::test]
async fn human_waits_do_not_churn_claims_or_hide_runnable_siblings() {
    let Some(pool) = connect().await else { return };
    for phase in ["waiting_approval", "waiting_session_question"] {
        let candidates = seed_team(&pool, 2).await;
        let waiting = &candidates[0];
        seed_processing_turn(&pool, waiting, Some(phase), 0).await;
        // Ordinary messages and monitor wakes cannot cross a human boundary.
        sqlx::query!(
            "INSERT INTO session_directives (id, transcript_id, kind, status, payload) \
             VALUES ($1, $3, 'user_message', 'pending', '{}'::jsonb), \
                    ($2, $3, 'system_event', 'pending', '{}'::jsonb)",
            Uuid::new_v4(),
            Uuid::new_v4(),
            waiting.transcript_id
        )
        .execute(&pool)
        .await
        .expect("queued work behind human wait");
        for _ in 0..5 {
            let rows = scan_team(&pool, waiting.team_id, &["anthropic_messages".into()]).await;
            assert_eq!(
                rows,
                vec![candidates[1].clone()],
                "{phase}: skip waiting oldest sibling"
            );
            assert_eq!(
                claim(&pool, waiting, Uuid::new_v4(), 1).await,
                TranscriptClaimOutcome::NotRunnable,
                "{phase}: even a stale candidate cannot produce a claim"
            );
        }
        let count = sqlx::query_scalar!(
            "SELECT count(*) AS \"count!\" FROM session_transcript_runtime_claims WHERE team_id = $1",
            waiting.team_id
        )
        .fetch_one(&pool)
        .await
        .expect("claim count");
        assert_eq!(count, 0);
    }
}

#[tokio::test]
async fn human_waits_admit_responses_and_interrupts() {
    let Some(pool) = connect().await else { return };
    for (phase, kind) in [
        ("waiting_approval", "permission_response"),
        ("waiting_session_question", "session_response"),
        ("waiting_approval", "interrupt"),
        ("waiting_session_question", "interrupt"),
    ] {
        let candidate = seed_team(&pool, 1).await.remove(0);
        seed_processing_turn(&pool, &candidate, Some(phase), 0).await;
        let directive_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO session_directives (id, transcript_id, kind, status, payload) \
             VALUES ($1, $2, $3, 'pending', '{}'::jsonb)",
            directive_id,
            candidate.transcript_id,
            kind
        )
        .execute(&pool)
        .await
        .expect("actionable directive");
        let adapters = if kind == "interrupt" {
            vec![]
        } else {
            vec!["anthropic_messages".into()]
        };
        let rows = scan_team(&pool, candidate.team_id, &adapters).await;
        assert_eq!(rows.len(), 1, "{phase} + {kind}");
        assert_eq!(rows[0].requires_inference_worker, kind != "interrupt");
        let owner = expect_claimed(claim(&pool, &rows[0], Uuid::new_v4(), 1).await);
        assert!(claim_directive(&pool, &owner, directive_id)
            .await
            .expect("claim response or Stop"));
        // A crash after claiming a response/interrupt must remain recoverable,
        // even though the source turn is still parked at the human boundary.
        release_transcript_claim(&pool, &owner)
            .await
            .expect("release crashed owner");
        let _recovered = expect_claimed(claim(&pool, &candidate, Uuid::new_v4(), 1).await);
    }
}

#[tokio::test]
async fn processing_work_without_a_turn_and_latest_nonwaiting_turns_remain_recoverable() {
    let Some(pool) = connect().await else { return };
    for phase in [None, Some("model_running"), Some("scheduling")] {
        let candidate = seed_team(&pool, 1).await.remove(0);
        if phase.is_some() {
            // An older waiting turn must not mask a later resumable turn.
            seed_processing_turn(&pool, &candidate, Some("waiting_session_question"), 0).await;
        }
        seed_processing_turn(&pool, &candidate, phase, 1).await;
        let rows = scan_team(&pool, candidate.team_id, &["anthropic_messages".into()]).await;
        assert_eq!(rows.len(), 1, "recover {phase:?}");
        let owner = expect_claimed(claim(&pool, &rows[0], Uuid::new_v4(), 1).await);
        sqlx::query!(
            "UPDATE session_transcript_runtime_claims SET lease_expires_at = now() - interval '1 second' \
             WHERE transcript_id = $1",
            candidate.transcript_id
        )
        .execute(&pool)
        .await
        .expect("expire crashed owner");
        let rows = scan_team(&pool, candidate.team_id, &["anthropic_messages".into()]).await;
        assert_eq!(rows.len(), 1);
        let replacement = expect_claimed(claim(&pool, &rows[0], Uuid::new_v4(), 1).await);
        assert_ne!(owner.claim_token, replacement.claim_token);
        assert!(!validate_transcript_claim(&pool, &owner)
            .await
            .expect("fenced old owner"));
    }
}

#[tokio::test]
async fn candidate_is_revalidated_when_it_enters_a_human_wait_before_claim() {
    let Some(pool) = connect().await else { return };
    for phase in ["waiting_approval", "waiting_session_question"] {
        let candidate = seed_team(&pool, 1).await.remove(0);
        seed_processing_turn(&pool, &candidate, Some("scheduling"), 0).await;
        let discovered = scan_team(&pool, candidate.team_id, &["anthropic_messages".into()])
            .await
            .remove(0);
        seed_processing_turn(&pool, &candidate, Some(phase), 1).await;
        assert_eq!(
            claim(&pool, &discovered, Uuid::new_v4(), 1).await,
            TranscriptClaimOutcome::NotRunnable
        );
    }
}

#[tokio::test]
async fn stale_candidates_cannot_cross_lifecycle_fences() {
    let Some(pool) = connect().await else { return };
    for fence in ["archived", "ended", "generation"] {
        let candidate = seed_team(&pool, 1).await.remove(0);
        let discovered = scan_team(&pool, candidate.team_id, &[]).await.remove(0);
        match fence {
            "archived" => {
                sqlx::query!(
                    "UPDATE athena_sessions SET archived_at = now() \
                     WHERE id = (SELECT session_id FROM session_transcripts WHERE id = $1)",
                    candidate.transcript_id
                )
                .execute(&pool)
                .await
                .expect("archive session");
            }
            "ended" => {
                sqlx::query!(
                    "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
                    candidate.transcript_id
                )
                .execute(&pool)
                .await
                .expect("end transcript");
            }
            "generation" => {
                sqlx::query!(
                    "UPDATE athena_sessions SET lifecycle_generation = lifecycle_generation + 1, \
                     archive_operation_id = $2 \
                     WHERE id = (SELECT session_id FROM session_transcripts WHERE id = $1)",
                    candidate.transcript_id,
                    Uuid::new_v4()
                )
                .execute(&pool)
                .await
                .expect("advance lifecycle fence");
            }
            _ => unreachable!(),
        }
        assert!(
            scan_team(&pool, candidate.team_id, &[]).await.is_empty(),
            "{fence}"
        );
        assert_eq!(
            claim(&pool, &discovered, Uuid::new_v4(), 1).await,
            TranscriptClaimOutcome::NotRunnable,
            "{fence}"
        );
    }
}

#[tokio::test]
async fn waiting_candidate_is_rejected_after_its_response_is_consumed() {
    let Some(pool) = connect().await else { return };
    let candidate = seed_team(&pool, 1).await.remove(0);
    seed_processing_turn(&pool, &candidate, Some("waiting_session_question"), 0).await;
    let response_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives (id, transcript_id, kind, status, payload) \
         VALUES ($1, $2, 'session_response', 'pending', '{}'::jsonb)",
        response_id,
        candidate.transcript_id
    )
    .execute(&pool)
    .await
    .expect("pending answer");
    let discovered = scan_team(&pool, candidate.team_id, &["anthropic_messages".into()])
        .await
        .remove(0);
    sqlx::query!(
        "UPDATE session_directives SET status = 'processed' WHERE id = $1",
        response_id
    )
    .execute(&pool)
    .await
    .expect("consume answer before admission");
    assert_eq!(
        claim(&pool, &discovered, Uuid::new_v4(), 1).await,
        TranscriptClaimOutcome::NotRunnable
    );
}
