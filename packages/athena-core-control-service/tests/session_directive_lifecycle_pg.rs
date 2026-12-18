//! PostgreSQL-backed coverage for directive claiming at the session archival
//! boundary. Skips when `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use std::time::Duration;

use athena_core_control_service::store::{
    session_api_authority::SessionApiPrincipal,
    session_directives,
    session_ingress::{ingest_user_message, IngestUserMessage},
    session_receipts,
    session_runtime_claims::TranscriptDriverClaim,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tokio::time::timeout;
use uuid::Uuid;

mod model_route_fixture;
use model_route_fixture::seed_model_route;

#[tokio::test]
async fn pending_candidates_bound_payload_reads_and_preserve_lifecycle_fences() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let kinds = [
        "interrupt",
        "user_message",
        "session_response",
        "permission_response",
        "system_event",
    ]
    .map(str::to_owned);
    sqlx::query!(
        "INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) \
         SELECT gen_random_uuid(), $1, kind, 'pending', jsonb_build_object('content', repeat('x', 8192)), \
                '2020-01-01'::timestamptz + (n % 4) * interval '1 second' \
         FROM unnest($2::text[]) kind CROSS JOIN generate_series(1, 64) n",
        seed.transcript_id,
        &kinds,
    ).execute(&pool).await.unwrap();
    let all = sqlx::query!(
        "SELECT id, kind FROM session_directives WHERE transcript_id = $1 AND status = 'pending' ORDER BY created_at, id",
        seed.transcript_id,
    ).fetch_all(&pool).await.unwrap();
    let mut seen = std::collections::BTreeSet::new();
    let expected = all
        .into_iter()
        .filter(|row| seen.insert(row.kind.clone()))
        .map(|row| (row.id, row.kind))
        .collect::<Vec<_>>();
    let actual = session_directives::pending_directive_candidates(&pool, seed.transcript_id)
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.id, row.kind))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 5);

    for fence in 0..4 {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query!(
            "UPDATE session_transcripts SET ended_at = CASE WHEN $2 = 0 THEN now() ELSE NULL END, \
             lifecycle_generation = CASE WHEN $2 IN (1, 3) THEN 2 ELSE 1 END WHERE id = $1",
            seed.transcript_id,
            fence,
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query!(
            "UPDATE athena_sessions SET archived_at = CASE WHEN $2 = 2 THEN now() ELSE NULL END, \
             archive_operation_id = CASE WHEN $2 = 3 THEN $3::uuid ELSE NULL END, \
             lifecycle_generation = CASE WHEN $2 = 3 THEN 2 ELSE 1 END WHERE id = $1",
            seed.session_id,
            fence,
            Uuid::new_v4(),
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert!(
            session_directives::pending_directive_candidates(&pool, seed.transcript_id)
                .await
                .unwrap()
                .is_empty(),
            "lifecycle fence {fence}"
        );
    }
}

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
    user_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    directive_id: Uuid,
    model_route_id: Uuid,
    claim: TranscriptDriverClaim,
}

async fn seed(pool: &PgPool) -> Seed {
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("directive-lifecycle-{user_id}@test.local"),
    )
    .await;
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'directive lifecycle', $2, now())",
        team_id,
        format!("directive-lifecycle-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    let model_route = seed_model_route(pool, team_id, "anthropic_messages", "claude").await;
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'directive lifecycle', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("directive-lifecycle-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id,
    )
    .execute(pool)
    .await
    .expect("lab membership");
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, \
              total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'directive lifecycle', \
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
         VALUES ($1, $2, $3, 1, 'claim', 'idle', 1, $4)",
        transcript_id,
        session_id,
        user_id,
        model_route.model_route_id,
    )
    .execute(pool)
    .await
    .expect("transcript");
    let directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb, now())",
        directive_id,
        transcript_id
    )
    .execute(pool)
    .await
    .expect("directive");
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
        user_id,
        session_id,
        transcript_id,
        directive_id,
        model_route_id: model_route.model_route_id,
        claim,
    }
}

#[tokio::test]
async fn message_receipts_follow_the_directive_that_owns_the_causal_turn() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "DELETE FROM session_directives WHERE id = $1",
        seed.directive_id,
    )
    .execute(&pool)
    .await
    .expect("remove unrelated seed directive");

    let source = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "start-the-turn".to_string(),
            content: "  start the turn\n".to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .expect("ingest source message");
    let persisted_content: String = sqlx::query_scalar!(
        "SELECT payload->>'content' AS \"content!\" FROM session_events WHERE id = $1",
        source.event_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read exact persisted message");
    assert_eq!(persisted_content, "  start the turn\n");
    let queued = session_receipts::message_receipt_turn(&pool, source.directive_id)
        .await
        .expect("read queued receipt");
    assert_eq!(queued.owner_directive_id, None);
    assert_eq!(queued.receipt_status, "pending");
    assert_eq!(queued.turn_id, None);

    assert!(
        session_directives::claim_directive(&pool, &seed.claim, source.directive_id)
            .await
            .expect("claim source directive")
    );
    let claimed = session_receipts::message_receipt_turn(&pool, source.directive_id)
        .await
        .expect("read claimed receipt");
    assert_eq!(claimed.owner_directive_id, Some(source.directive_id));
    assert_eq!(claimed.receipt_status, "processing");
    assert_eq!(claimed.turn_id, None);

    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, \
              model_id, model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, 0, route.model_id, route.id, \
                route.inference_connection_id, 'scheduling', now() \
         FROM model_routes route WHERE route.id = $5",
        turn_id,
        seed.session_id,
        seed.transcript_id,
        source.directive_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("persist causal turn");

    let mid_turn = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            session_id: seed.session_id,
            transcript_id: seed.transcript_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "mid-turn-message".to_string(),
            content: "include this after the tool".to_string(),
            attachments: Vec::new(),
        },
    )
    .await
    .expect("ingest mid-turn message");
    assert_eq!(
        session_directives::admit_pending_ingress_after_tool_frontier(
            &pool,
            &seed.claim,
            source.directive_id,
        )
        .await
        .expect("admit mid-turn message"),
        1
    );

    let admitted = session_receipts::message_receipt_turn(&pool, mid_turn.directive_id)
        .await
        .expect("read admitted receipt");
    assert_eq!(admitted.owner_directive_id, Some(source.directive_id));
    assert_eq!(admitted.receipt_status, "processed");
    assert_eq!(admitted.turn_id, Some(turn_id));
    let resolved_turn: Uuid = sqlx::query_scalar!(
        "SELECT turn.id \
         FROM session_directives receipt \
         JOIN session_turns turn \
           ON turn.transcript_id = receipt.transcript_id \
          AND turn.source_directive_id = receipt.turn_owner_directive_id \
         WHERE receipt.id = $1",
        mid_turn.directive_id,
    )
    .fetch_one(&pool)
    .await
    .expect("resolve receipt to causal turn");
    assert_eq!(resolved_turn, turn_id);
}

/// Archival owns the session lock before touching transcripts or directives.
/// A concurrent claim must wait at that same boundary, then recheck and lose
/// cleanly rather than forming a transcript/directive lock inversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directive_claim_waits_for_archive_and_rechecks_active_session() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;

    let mut archive_tx = pool.begin().await.expect("begin archive");
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        seed.session_id
    )
    .fetch_one(&mut *archive_tx)
    .await
    .expect("lock session for archive");

    let claim_pool = pool.clone();
    let directive_id = seed.directive_id;
    let driver_claim = seed.claim.clone();
    let mut claim = tokio::spawn(async move {
        session_directives::claim_directive(&claim_pool, &driver_claim, directive_id).await
    });
    assert!(
        timeout(Duration::from_millis(250), &mut claim)
            .await
            .is_err(),
        "directive claim must wait behind the session lifecycle lock"
    );

    sqlx::query_scalar!(
        "SELECT id FROM session_transcripts WHERE id = $1 FOR UPDATE",
        seed.transcript_id
    )
    .fetch_one(&mut *archive_tx)
    .await
    .expect("lock transcript after session");
    sqlx::query!(
        "UPDATE session_directives \
         SET status = 'dropped', completed_at = now() WHERE id = $1",
        seed.directive_id
    )
    .execute(&mut *archive_tx)
    .await
    .expect("drop directive");
    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'archived', pending_directive_count = 0, ended_at = now() WHERE id = $1",
        seed.transcript_id
    )
    .execute(&mut *archive_tx)
    .await
    .expect("archive transcript");
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        seed.session_id
    )
    .execute(&mut *archive_tx)
    .await
    .expect("archive session");
    archive_tx.commit().await.expect("commit archive");

    let claimed = timeout(Duration::from_secs(5), claim)
        .await
        .expect("claim completed after archive")
        .expect("claim task joined")
        .expect("claim result");
    assert!(!claimed, "archived session directive cannot be claimed");
    let durable_status: String = sqlx::query_scalar!(
        "SELECT status FROM session_directives WHERE id = $1",
        seed.directive_id
    )
    .fetch_one(&pool)
    .await
    .expect("inspect archived directive");
    assert_eq!(durable_status, "dropped");
}
