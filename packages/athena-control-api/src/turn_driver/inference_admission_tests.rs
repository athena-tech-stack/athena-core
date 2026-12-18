use super::*;
use std::time::Duration;

async fn connect() -> Option<PgPool> {
    let url = std::env::var("ATHENA_TEST_DATABASE_URL").ok()?;
    Some(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(6)
            .connect(&url)
            .await
            .unwrap(),
    )
}

async fn notified_gateway(
    pool: &PgPool,
) -> (
    RuntimeWorkerGateway,
    crate::session_fanout::SessionStreamFanout,
    tokio::task::JoinHandle<()>,
) {
    let fanout =
        crate::session_fanout::SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    let listener = fanout.start_listener().await.unwrap();
    let gateway = RuntimeWorkerGateway::with_options(crate::runtime::GatewayOptions {
        worker_token: None,
        heartbeat_timeout: Duration::from_secs(30),
        shutdown_grace: Duration::from_secs(5),
        echo_selftest: false,
        session_fanout: Some(fanout.clone()),
    });
    (gateway, fanout, listener)
}

pub(super) async fn assert_receipts(pool: &PgPool, transcript_id: Uuid, expected: i64) {
    let counts = sqlx::query!(
        "SELECT count(*) AS \"total!\", count(admitted_at) AS \"admitted!\" \
         FROM inference_admission_requests WHERE transcript_id = $1",
        transcript_id,
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        (counts.total, counts.admitted),
        (expected, expected),
        "every assignment has its own committed admission"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inference_admission_quota_expiry_wakes_waiter_without_notifications() {
    let Some(pool) = connect().await else { return };
    let (transcript, directive) = seed_tool_turn(&pool).await;
    let claim = test_transcript_claim(&pool, transcript).await;
    let route = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        transcript
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    // Keep the notification channel open without starting a listener. No pool
    // notification or reconnect signal can wake this request; its timer must.
    let fanout =
        crate::session_fanout::SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    let gateway = RuntimeWorkerGateway::with_options(crate::runtime::GatewayOptions {
        worker_token: None,
        heartbeat_timeout: Duration::from_secs(30),
        shutdown_grace: Duration::from_secs(5),
        echo_selftest: false,
        session_fanout: Some(fanout),
    });
    let spent = Uuid::new_v4();
    // Seed a nearly expired full reservation before the waiter starts. Leave
    // the database untouched while waiting for its remaining two seconds.
    let expires_at = sqlx::query_scalar!(
        "INSERT INTO inference_admission_requests \
         (id, pool_key, transcript_id, directive_id, claim_token, route_id, user_id, estimated_tokens, admitted_at) \
         SELECT $1, quota.key, transcript.id, $3, $4, route.id, transcript.user_id, quota.tokens_per_minute, clock_timestamp() - interval '58 seconds' \
         FROM session_transcripts transcript JOIN model_routes route ON route.id = transcript.model_route_id \
         JOIN inference_quota_pools quota ON quota.key = route.quota_pool_key WHERE transcript.id = $2 \
         RETURNING admitted_at + interval '60 seconds' AS \"expires_at!\"",
        spent, transcript, directive, claim.claim_token,
    ).fetch_one(&pool).await.unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let admission =
        inference_admission::admit(&pool, &gateway, &claim, directive, route, 50_000, &stop);
    tokio::pin!(admission);
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = &mut admission => panic!("request completed before its quota wait was observed"),
            () = async {
                loop {
                    let waiting = sqlx::query_scalar!("SELECT count(*) AS \"count!\" FROM inference_admission_requests WHERE transcript_id = $1 AND admitted_at IS NULL", transcript)
                        .fetch_one(&pool).await.unwrap();
                    if waiting == 1 { break; }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            } => {}
        }
        assert!(admission.await.unwrap().is_some());
    })
    .await
    .expect("quota expiry alone must wake and admit the waiting request");

    let admitted = sqlx::query!(
        "SELECT queued_at, admitted_at, estimated_tokens FROM inference_admission_requests \
         WHERE transcript_id = $1 AND id <> $2",
        transcript,
        spent,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(admitted.queued_at < expires_at);
    assert!(admitted.admitted_at.unwrap() >= expires_at);
    assert_eq!(admitted.estimated_tokens, 50_000);
    assert_receipts(&pool, transcript, 2).await;
}

#[derive(Clone, Copy, Debug)]
enum EndWait {
    Stop,
    Shutdown,
    OwnershipLost,
    RouteChanged,
    LeaseExpired,
    ReconnectStop,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inference_admission_wait_is_cancelled_by_existing_lifecycle_controls() {
    let Some(pool) = connect().await else { return };
    for ending in [
        EndWait::Stop,
        EndWait::Shutdown,
        EndWait::OwnershipLost,
        EndWait::RouteChanged,
        EndWait::LeaseExpired,
        EndWait::ReconnectStop,
    ] {
        let (transcript, directive) = seed_tool_turn(&pool).await;
        let claim = test_transcript_claim(&pool, transcript).await;
        let route = sqlx::query_scalar!(
            "SELECT model_route_id FROM session_transcripts WHERE id = $1",
            transcript
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let spent = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO inference_admission_requests \
             (id, pool_key, transcript_id, directive_id, claim_token, route_id, user_id, estimated_tokens, admitted_at) \
             SELECT $1, quota.key, transcript.id, $3, $4, route.id, transcript.user_id, quota.tokens_per_minute, clock_timestamp() \
             FROM session_transcripts transcript JOIN model_routes route ON route.id = transcript.model_route_id \
             JOIN inference_quota_pools quota ON quota.key = route.quota_pool_key WHERE transcript.id = $2",
            spent, transcript, directive, claim.claim_token,
        ).execute(&pool).await.unwrap();
        let (gateway, fanout, listener) = notified_gateway(&pool).await;
        let mut listener = Some(listener);
        let (_worker, mut control) = gateway.test_connect_worker("waiting-admission").await;
        let stop = tokio_util::sync::CancellationToken::new();
        let stimulus = async {
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let waiting = sqlx::query_scalar!("SELECT count(*) AS \"count!\" FROM inference_admission_requests WHERE transcript_id = $1 AND admitted_at IS NULL", transcript)
                        .fetch_one(&pool).await.unwrap();
                    if waiting == 1 { break; }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("request reached quota wait");
            match ending {
                EndWait::Stop | EndWait::ReconnectStop => {
                    if matches!(ending, EndWait::ReconnectStop) {
                        let task = listener.take().unwrap();
                        task.abort();
                        let _ = task.await;
                    }
                    sqlx::query!("INSERT INTO session_directives (id, transcript_id, kind, status, payload) VALUES ($1,$2,'interrupt','pending','{}'::jsonb)", Uuid::new_v4(), transcript)
                        .execute(&pool).await.unwrap();
                    if matches!(ending, EndWait::ReconnectStop) {
                        listener = Some(fanout.start_listener().await.unwrap());
                    }
                }
                EndWait::Shutdown => stop.cancel(),
                EndWait::OwnershipLost => {
                    runtime_claims::release_transcript_claim(&pool, &claim)
                        .await
                        .unwrap();
                }
                EndWait::LeaseExpired => {
                    assert!(runtime_claims::renew_transcript_claim(
                        &pool,
                        &claim,
                        Duration::from_secs(1)
                    )
                    .await
                    .unwrap());
                    // Expiration itself produces no notification. The calculated
                    // ownership deadline must wake and fence this request.
                }
                EndWait::RouteChanged => {
                    let replacement = seed_test_model_route(
                        &pool,
                        claim.team_id,
                        &format!("replacement-{transcript}"),
                        "openai_responses",
                        "team",
                        None,
                        None,
                    )
                    .await;
                    sqlx::query!(
                        "UPDATE session_transcripts SET model_route_id = $2 WHERE id = $1",
                        transcript,
                        replacement.route_id
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            }
        };
        let (result, ()) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(4),
                inference_admission::admit(
                    &pool, &gateway, &claim, directive, route, 50_000, &stop
                )
            ),
            stimulus,
        );
        let result = result.expect("lifecycle control promptly ends admission wait");
        match ending {
            EndWait::Stop | EndWait::ReconnectStop => assert!(matches!(result, Ok(None))),
            EndWait::Shutdown | EndWait::OwnershipLost | EndWait::LeaseExpired => {
                assert!(matches!(
                    result,
                    Err(StoreError::TranscriptRuntimeClaimLost)
                ));
            }
            EndWait::RouteChanged => {
                assert!(matches!(result, Err(StoreError::TurnModelSnapshotChanged)));
            }
        }
        assert_receipts(&pool, transcript, 1).await;
        assert!(
            control.try_recv().is_err(),
            "waiting must not assign a provider task"
        );
        listener.unwrap().abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inference_admission_listener_resyncs_after_a_real_database_disconnect() {
    use crate::session_fanout::{InferenceAdmissionChange, SessionStreamFanout};
    use std::str::FromStr;
    let Some(pool) = connect().await else { return };
    let application = format!("admission-listener-{}", Uuid::new_v4());
    let options = sqlx::postgres::PgConnectOptions::from_str(
        &std::env::var("ATHENA_TEST_DATABASE_URL").unwrap(),
    )
    .unwrap()
    .application_name(&application);
    let listener_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    let fanout = SessionStreamFanout::new(listener_pool.clone(), RuntimePlaneState::default());
    let mut changes = fanout.subscribe_inference_admission_changes();
    let task = fanout.start_listener().await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), changes.recv())
            .await
            .unwrap()
            .unwrap(),
        InferenceAdmissionChange::Resync
    );
    let terminated = sqlx::query_scalar!(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
        application,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(terminated, vec![Some(true)]);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), changes.recv())
            .await
            .unwrap()
            .unwrap(),
        InferenceAdmissionChange::Resync
    );
    task.abort();
    let _ = task.await;
    listener_pool.close().await;
}

#[tokio::test]
async fn inference_admission_records_estimation_error_without_refunding_the_reservation() {
    let Some(pool) = connect().await else { return };
    let (transcript, directive) = seed_tool_turn(&pool).await;
    let claim = test_transcript_claim(&pool, transcript).await;
    let route = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        transcript
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let gateway = RuntimeWorkerGateway::new(None, Duration::from_secs(30));
    let stop = tokio_util::sync::CancellationToken::new();
    let estimate = inference_admission::reserved_input_tokens(50_000);
    let receipt =
        inference_admission::admit(&pool, &gateway, &claim, directive, route, estimate, &stop)
            .await
            .unwrap()
            .unwrap();
    let mut result = text_turn();
    result.usage = Some(pb::TokenUsage {
        input_tokens: 29_000,
        cache_read_tokens: 10_000,
        cache_write_tokens: 1_000,
        output_tokens: 700,
        ..Default::default()
    });
    receipt
        .observe(
            &pool,
            &AwaitTaskOutcome::Finished(TaskOutcome::ModelTurn(result)),
        )
        .await;
    let recorded = sqlx::query!("SELECT estimated_tokens, observed_tokens, admitted_at - queued_at AS wait FROM inference_admission_requests WHERE transcript_id = $1", transcript)
        .fetch_one(&pool).await.unwrap();
    assert_eq!(
        (recorded.estimated_tokens, recorded.observed_tokens),
        (50_000, Some(40_000))
    );
    assert!(recorded.wait.as_ref().unwrap().microseconds >= 0);
    println!("Controlled usage fixture: reserved={}, observed_input={} (including cache), queue_wait={:?}; observed usage does not refund admission", recorded.estimated_tokens, recorded.observed_tokens.unwrap(), recorded.wait.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inference_admission_followers_wake_when_a_selected_owner_disappears() {
    use athena_core_control_service::store::inference_admission as admission_store;
    let Some(pool) = connect().await else { return };
    let (large_transcript, large_directive) = seed_tool_turn(&pool).await;
    let large_claim = test_transcript_claim(&pool, large_transcript).await;
    let large_route = sqlx::query!(
        "SELECT route.id, route.quota_pool_key FROM session_transcripts transcript \
         JOIN model_routes route ON route.id = transcript.model_route_id WHERE transcript.id = $1",
        large_transcript,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let key = large_route.quota_pool_key.unwrap();
    sqlx::query!(
        "INSERT INTO inference_admission_requests \
         (id, pool_key, transcript_id, directive_id, claim_token, route_id, user_id, estimated_tokens, admitted_at) \
         SELECT $1, quota.key, transcript.id, $3, $4, route.id, transcript.user_id, \
                quota.tokens_per_minute - 200000, clock_timestamp() \
         FROM session_transcripts transcript JOIN model_routes route ON route.id = transcript.model_route_id \
         JOIN inference_quota_pools quota ON quota.key = route.quota_pool_key WHERE transcript.id = $2",
        Uuid::new_v4(), large_transcript, large_directive, large_claim.claim_token,
    ).execute(&pool).await.unwrap();
    let large_waiting_id = Uuid::new_v4();
    assert!(matches!(
        admission_store::try_admit(
            &pool,
            &admission_store::AdmissionRequest {
                id: large_waiting_id,
                claim: &large_claim,
                directive_id: large_directive,
                route_id: large_route.id,
                estimated_tokens: 400_000,
            }
        )
        .await
        .unwrap(),
        admission_store::Admission::Waiting { .. }
    ));

    let (small_transcript, small_directive) = seed_tool_turn(&pool).await;
    let small_claim = test_transcript_claim(&pool, small_transcript).await;
    let small_route = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        small_transcript
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE model_routes SET quota_pool_key = $2 WHERE id = $1",
        small_route,
        key
    )
    .execute(&pool)
    .await
    .unwrap();
    let (gateway, _fanout, listener) = notified_gateway(&pool).await;
    let stop = tokio_util::sync::CancellationToken::new();
    let stimulus = async {
        loop {
            let waiting = sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM inference_admission_requests WHERE transcript_id = $1 AND admitted_at IS NULL) AS \"waiting!\"",
                small_transcript,
            ).fetch_one(&pool).await.unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // There is deliberately no running waiter for the large request. Its
        // lifecycle notification must reach the following request directly.
        runtime_claims::release_transcript_claim(&pool, &large_claim)
            .await
            .unwrap();
    };
    let (receipt, ()) = tokio::time::timeout(Duration::from_secs(4), async {
        tokio::join!(
            inference_admission::admit(
                &pool,
                &gateway,
                &small_claim,
                small_directive,
                small_route,
                50_000,
                &stop
            ),
            stimulus,
        )
    })
    .await
    .expect("follower wakes without waiting for the dead owner's lease or quota expiry");
    assert!(receipt.unwrap().is_some());
    // This test deliberately has no running waiter for the large request. If
    // ownership disappears between a follower's stale-row cleanup and its
    // live-waiter read, that ineligible row is left for the ordinary waiter or
    // next-admission cleanup. Remove the fixture-owned row explicitly before
    // asserting committed receipt counts.
    admission_store::cancel_waiting(&pool, large_waiting_id)
        .await
        .unwrap();
    assert_receipts(&pool, large_transcript, 1).await;
    assert_receipts(&pool, small_transcript, 1).await;
    listener.abort();
}
