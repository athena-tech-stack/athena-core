//! Real Postgres coordination between independent API clients. No provider calls.
#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use std::time::Duration;

use athena_core_control_service::store::{
    inference_admission::{self as admission, Admission, AdmissionRequest},
    session_runtime_claims::{
        self as claims, TranscriptClaimOutcome, TranscriptDriverClaim, TranscriptRuntimeCandidate,
    },
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

mod model_route_fixture;

async fn connect() -> Option<PgPool> {
    let url = std::env::var("ATHENA_TEST_DATABASE_URL").ok()?;
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("test Postgres"),
    )
}

async fn seed_pool(pool: &PgPool) -> String {
    let key = format!("admission-test-{}", Uuid::new_v4());
    sqlx::query!("INSERT INTO inference_quota_pools (key, requests_per_minute, tokens_per_minute) VALUES ($1,60000,1000000)", &key)
        .execute(pool).await.unwrap();
    key
}

struct Turn {
    claim: TranscriptDriverClaim,
    directive_id: Uuid,
    route_id: Uuid,
}

impl Turn {
    fn request(&self, tokens: i64) -> AdmissionRequest<'_> {
        AdmissionRequest {
            id: Uuid::new_v4(),
            claim: &self.claim,
            directive_id: self.directive_id,
            route_id: self.route_id,
            estimated_tokens: tokens,
        }
    }
}

async fn seed_turn(pool: &PgPool, key: &str) -> Turn {
    let user = Uuid::new_v4();
    let team = Uuid::new_v4();
    let lab = Uuid::new_v4();
    let session = Uuid::new_v4();
    let transcript = Uuid::new_v4();
    let directive = Uuid::new_v4();
    test_support::seed_named_user_with_personal_team(
        pool,
        user,
        format!("admission-{user}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1,'Admission',$2)",
        team,
        format!("admission-{team}")
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1,$2,$3,'Admission',$4,'main')", lab, user, team, format!("admission-{lab}"))
        .execute(pool).await.unwrap();
    let route = model_route_fixture::seed_model_route(
        pool,
        team,
        "openai_responses",
        &format!("admission-{team}"),
    )
    .await;
    sqlx::query!(
        "UPDATE model_routes SET quota_pool_key = $2 WHERE id = $1",
        route.model_route_id,
        key
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd) VALUES ($1,$2,$3,'Admission',0,0,0,0)", session, lab, user)
        .execute(pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO session_user_states (id, session_id, user_id) VALUES ($1,$2,$3)",
        Uuid::new_v4(),
        session,
        user
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO session_transcripts (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, model_route_id) VALUES ($1,$2,$3,1,'Admission','processing',1,$4)", transcript, session, user, route.model_route_id)
        .execute(pool).await.unwrap();
    sqlx::query!("INSERT INTO session_directives (id, transcript_id, kind, status, payload, turn_owner_directive_id) VALUES ($1,$2,'user_message','processing','{}'::jsonb,$1)", directive, transcript)
        .execute(pool).await.unwrap();
    let candidate = TranscriptRuntimeCandidate {
        transcript_id: transcript,
        team_id: team,
        lifecycle_generation: 1,
        adapter: "openai_responses".into(),
        requires_inference_worker: true,
    };
    let TranscriptClaimOutcome::Claimed(claim) = claims::try_claim_transcript(
        pool,
        &candidate,
        Uuid::new_v4(),
        10,
        Duration::from_secs(90),
    )
    .await
    .unwrap() else {
        panic!("claim test turn")
    };
    Turn {
        claim,
        directive_id: directive,
        route_id: route.model_route_id,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_replicas_share_budget_and_never_reissue_a_receipt() {
    let Some(a) = connect().await else { return };
    let b = connect().await.unwrap();
    let key = seed_pool(&a).await;
    let first = seed_turn(&a, &key).await;
    let second = seed_turn(&b, &key).await;
    let requests = [first.request(600_000), second.request(600_000)];
    let (one, two) = tokio::join!(
        admission::try_admit(&a, &requests[0]),
        admission::try_admit(&b, &requests[1])
    );
    let outcomes = [one.unwrap(), two.unwrap()];
    assert_eq!(
        outcomes
            .iter()
            .filter(|r| matches!(r, Admission::Admitted { .. }))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|r| matches!(r, Admission::Waiting { .. }))
            .count(),
        1
    );
    let winner = usize::from(matches!(outcomes[1], Admission::Admitted { .. }));
    let loser = 1 - winner;
    let (repeat_a, repeat_b) = tokio::join!(
        admission::try_admit(&a, &requests[winner]),
        admission::try_admit(&b, &requests[winner])
    );
    assert_eq!(repeat_a.unwrap(), Admission::AlreadyAdmitted);
    assert_eq!(repeat_b.unwrap(), Admission::AlreadyAdmitted);
    admission::observe(&a, requests[winner].id, 1)
        .await
        .unwrap();
    admission::cancel_waiting(&a, requests[winner].id)
        .await
        .unwrap();
    claims::release_transcript_claim(&a, requests[winner].claim)
        .await
        .unwrap();
    // A lost owner and a smaller billed result do not refund a possibly sent call.
    assert!(matches!(
        admission::try_admit(&b, &requests[loser]).await.unwrap(),
        Admission::Waiting { .. }
    ));
    let receipt = sqlx::query!(
        "SELECT estimated_tokens, observed_tokens FROM inference_admission_requests WHERE id = $1",
        requests[winner].id
    )
    .fetch_one(&a)
    .await
    .unwrap();
    assert_eq!(receipt.estimated_tokens, 600_000);
    assert_eq!(receipt.observed_tokens, Some(1));
    // Simulate expiry with the database clock, without a minute-long test sleep.
    sqlx::query!("UPDATE inference_admission_requests SET admitted_at = clock_timestamp() - interval '61 seconds' WHERE id = $1", requests[winner].id)
        .execute(&a).await.unwrap();
    b.close().await;
    let restarted = connect().await.unwrap();
    assert!(matches!(
        admission::try_admit(&restarted, &requests[loser])
            .await
            .unwrap(),
        Admission::Admitted { .. }
    ));
    let recent = sqlx::query_scalar!("SELECT COALESCE(sum(estimated_tokens),0)::bigint AS \"tokens!\" FROM inference_admission_requests WHERE pool_key = $1 AND admitted_at > clock_timestamp() - interval '60 seconds'", key)
        .fetch_one(&a).await.unwrap();
    assert_eq!(recent, 600_000);
}

#[tokio::test]
async fn selected_large_request_survives_restart_and_cancellation_releases_its_place() {
    let Some(a) = connect().await else { return };
    let key = seed_pool(&a).await;
    let used = seed_turn(&a, &key).await;
    let large = seed_turn(&a, &key).await;
    let small = seed_turn(&a, &key).await;
    assert!(matches!(
        admission::try_admit(&a, &used.request(800_000))
            .await
            .unwrap(),
        Admission::Admitted { .. }
    ));
    let large = large.request(400_000);
    let small = small.request(50_000);
    assert!(matches!(
        admission::try_admit(&a, &large).await.unwrap(),
        Admission::Waiting { .. }
    ));
    let restarted = connect().await.unwrap();
    for _ in 0..3 {
        assert!(matches!(
            admission::try_admit(&restarted, &small).await.unwrap(),
            Admission::Waiting { .. }
        ));
    }
    admission::cancel_waiting(&a, large.id).await.unwrap();
    assert!(matches!(
        admission::try_admit(&restarted, &small).await.unwrap(),
        Admission::Admitted { .. }
    ));
}

#[tokio::test]
async fn stop_claim_loss_and_route_changes_fence_pending_work() {
    let Some(pool) = connect().await else { return };
    let key = seed_pool(&pool).await;
    let used = seed_turn(&pool, &key).await;
    assert!(matches!(
        admission::try_admit(&pool, &used.request(1_000_000))
            .await
            .unwrap(),
        Admission::Admitted { .. }
    ));

    let stopped = seed_turn(&pool, &key).await;
    let request = stopped.request(50_000);
    assert!(matches!(
        admission::try_admit(&pool, &request).await.unwrap(),
        Admission::Waiting { .. }
    ));
    sqlx::query!("INSERT INTO session_directives (id, transcript_id, kind, status, payload) VALUES ($1,$2,'interrupt','pending','{}'::jsonb)", Uuid::new_v4(), stopped.claim.transcript_id)
        .execute(&pool).await.unwrap();
    assert_eq!(
        admission::try_admit(&pool, &request).await.unwrap(),
        Admission::Interrupted
    );

    let moved = seed_turn(&pool, &key).await;
    let request = moved.request(50_000);
    assert!(matches!(
        admission::try_admit(&pool, &request).await.unwrap(),
        Admission::Waiting { .. }
    ));
    sqlx::query!(
        "UPDATE session_transcripts SET model_route_id = $2 WHERE id = $1",
        moved.claim.transcript_id,
        used.route_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        admission::try_admit(&pool, &request).await.unwrap(),
        Admission::RouteChanged
    );

    let lost = seed_turn(&pool, &key).await;
    let request = lost.request(50_000);
    assert!(matches!(
        admission::try_admit(&pool, &request).await.unwrap(),
        Admission::Waiting { .. }
    ));
    claims::release_transcript_claim(&pool, &lost.claim)
        .await
        .unwrap();
    assert!(admission::try_admit(&pool, &request).await.is_err());

    // The next live request removes all stale waiters, but keeps the spent budget.
    let live = seed_turn(&pool, &key).await;
    assert!(matches!(
        admission::try_admit(&pool, &live.request(50_000))
            .await
            .unwrap(),
        Admission::Waiting { .. }
    ));
    let counts = sqlx::query!("SELECT count(*) FILTER (WHERE admitted_at IS NULL) AS \"waiting!\", count(*) FILTER (WHERE admitted_at IS NOT NULL) AS \"spent!\" FROM inference_admission_requests WHERE pool_key = $1", key)
        .fetch_one(&pool).await.unwrap();
    assert_eq!((counts.waiting, counts.spent), (1, 1));
}

#[tokio::test]
async fn invalid_or_unconfigured_budget_is_explicit_without_queue_pollution() {
    let Some(pool) = connect().await else { return };
    let key = seed_pool(&pool).await;
    let turn = seed_turn(&pool, &key).await;
    assert!(admission::try_admit(&pool, &turn.request(1_000_001))
        .await
        .unwrap_err()
        .to_string()
        .contains("permits 1000000"));
    sqlx::query!("UPDATE inference_quota_pools SET requests_per_minute = NULL, tokens_per_minute = NULL WHERE key = $1", &key)
        .execute(&pool).await.unwrap();
    assert!(admission::try_admit(&pool, &turn.request(50_000))
        .await
        .unwrap_err()
        .to_string()
        .contains("requires verified"));
    let count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_admission_requests WHERE pool_key = $1",
        key
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn user_connection_without_a_pool_bypasses_managed_accounting() {
    let Some(pool) = connect().await else { return };
    let key = seed_pool(&pool).await;
    let turn = seed_turn(&pool, &key).await;
    sqlx::query!(
        "UPDATE model_routes SET quota_pool_key = NULL WHERE id = $1",
        turn.route_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        admission::try_admit(&pool, &turn.request(2_000_000))
            .await
            .unwrap(),
        Admission::UpstreamManaged
    );
    let count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM inference_admission_requests WHERE pool_key = $1",
        key,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
#[ignore = "requires the pre-cutover fixture from the isolated migration test"]
async fn upgraded_admission_state_uses_only_current_scheduler_shape() {
    use athena_core_control::inference_admission::{Decision, Limits, Request, Scheduler};
    let pool = connect().await.expect("migration fixture database");
    let state = sqlx::query_scalar!(
        "SELECT scheduler FROM inference_quota_pools WHERE key = 'admission-upgrade'"
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let mut scheduler: Scheduler = serde_json::from_value(state).unwrap();
    let waiting = sqlx::query!(
        "SELECT id, user_id, estimated_tokens FROM inference_admission_requests \
         WHERE pool_key = 'admission-upgrade' AND admitted_at IS NULL ORDER BY queued_at, id"
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut waiting: Vec<_> = waiting
        .into_iter()
        .map(|row| Request {
            id: row.id,
            user_id: row.user_id,
            tokens: row.estimated_tokens,
        })
        .collect();
    let limits = Limits {
        requests_per_minute: 1000,
        tokens_per_minute: 1_000_000,
    };
    // Preserve the selected large request even though B's migrated tag is lower.
    let selected = waiting[0];
    assert!(matches!(scheduler.select(0, limits, &waiting, &[]),
        Decision::Selected { request_id, .. } if request_id == selected.id));
    scheduler.admitted(selected);
    waiting.remove(0);
    assert!(matches!(scheduler.select(0, limits, &waiting, &[]),
        Decision::Selected { request_id, .. } if request_id == waiting[1].id));
}
