//! PG-backed validation of the typed Agent presentation stream
//! (`session_stream`): Agent read gating plus a real subscribe → replay round-trip
//! over the in-process SessionStreamHub. Skips without ATHENA_TEST_DATABASE_URL.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::auth::AuthConfig;
use athena_control_api::runtime::{
    GatewayOptions, RuntimeWorkerGateway, DEFAULT_WORKER_DRAIN_GRACE,
};
use athena_control_api::session_api::SessionApplication;
use athena_control_api::session_fanout::{SessionStreamFanout, SessionStreamStart};
use athena_control_api::session_stream;
use athena_core_control_service::store::PgCoreControlStore;
use athena_proto::session::v1::{agent_item, AgentAssistantMessage, AgentItem};
use athena_runtime_plane_service::state::RuntimePlaneState;
use futures_util::StreamExt;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

static PENDING_DIRECTIVE_NOTIFICATION_TEST_LOCK: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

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
}

fn canonical_entry_payload(
    transcript_id: Uuid,
    seq: i64,
    text: &str,
) -> athena_runtime_plane::SessionStreamPayload {
    let item = AgentItem {
        id: Uuid::new_v4().to_string(),
        agent_id: transcript_id.to_string(),
        sequence: seq.try_into().unwrap(),
        created_at: Some(prost_types::Timestamp {
            seconds: 1_800_000_200,
            nanos: 111_222_000,
        }),
        content: Some(agent_item::Content::AssistantMessage(
            AgentAssistantMessage {
                text: text.to_string(),
                stream_id: None,
            },
        )),
        ..Default::default()
    };
    athena_runtime_plane::session_entry_stream_payload(item).unwrap()
}

fn entry_text(payload: &serde_json::Value) -> String {
    let item: AgentItem = athena_proto::json::from_value(payload["entry"].clone()).unwrap();
    let Some(agent_item::Content::AssistantMessage(message)) = item.content else {
        panic!("expected assistant item")
    };
    message.text
}

async fn seed(pool: &PgPool) -> Seed {
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("sstream-{user_id}@test.local"),
    )
    .await;
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'sstream', $2, now())",
        team_id,
        format!("sstream-{team_id}")
    )
    .execute(pool)
    .await
    .expect("team");
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'sstream lab', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("sstream-lab-{lab_id}")
    )
    .execute(pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES (gen_random_uuid(), $1, $2, 'editor', now())",
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("lab member");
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
        format!("sstream-{model_id}"),
    )
    .execute(pool)
    .await
    .expect("model");
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, is_active) \
         VALUES ($1, 'team', $2, $3, 'https://inference.test/v1', 'none', 'none', true)",
        inference_connection_id,
        team_id,
        format!("sstream-{inference_connection_id}"),
    )
    .execute(pool)
    .await
    .expect("inference connection");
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
    .expect("model route");
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, \
              total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'sstream', \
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
         VALUES ($1, $2, $3, 1, 'hello', 'idle', 0, $4)",
        transcript_id,
        session_id,
        user_id,
        model_route_id,
    )
    .execute(pool)
    .await
    .expect("transcript");
    Seed {
        lab_id,
        user_id,
        session_id,
        transcript_id,
    }
}

async fn expect_scheduler_wake(runtime_state: &RuntimePlaneState) {
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        runtime_state.transcript_scheduler_wake.notified(),
    )
    .await
    .expect("scheduler wake");
}

async fn expect_no_scheduler_wake(runtime_state: &RuntimePlaneState) {
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            runtime_state.transcript_scheduler_wake.notified(),
        )
        .await
        .is_err(),
        "scheduler should remain idle"
    );
}

async fn expect_receipt_change(
    changes: &mut tokio::sync::broadcast::Receiver<Uuid>,
    transcript_id: Uuid,
) {
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            match changes.recv().await {
                Ok(changed) if changed == transcript_id => return,
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    panic!("receipt-change fanout closed")
                }
            }
        }
    })
    .await
    .expect("receipt-change wake");
}

fn watch_request(
    agent_id: Uuid,
    token: &str,
    cursor: Option<&str>,
) -> tonic::Request<athena_proto::session::v1::WatchAgentRequest> {
    let mut request = tonic::Request::new(athena_proto::session::v1::WatchAgentRequest {
        agent_id: agent_id.to_string(),
        resume_token: cursor.map(str::to_owned),
    });
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

fn watch_json(frame: &athena_proto::session::v1::WatchAgentResponse) -> String {
    athena_proto::json::to_value(frame).unwrap().to_string()
}

async fn read_until(response: tonic::Response<session_stream::AgentWatch>, needle: &str) -> String {
    let mut stream = response.into_inner();
    let mut acc = String::new();
    for _ in 0..40 {
        match tokio::time::timeout(std::time::Duration::from_millis(200), stream.next()).await {
            Ok(Some(Ok(frame))) => {
                acc.push_str(&watch_json(&frame));
                if acc.contains(needle) {
                    break;
                }
            }
            Ok(Some(Err(_))) | Ok(None) => break,
            Err(_) => {}
        }
    }
    acc
}

async fn assert_session_lease_released(pool: &PgPool, user_id: Uuid, transcript_id: Uuid) {
    let resource_key = format!("session_transcript:{transcript_id}");
    for _ in 0..50 {
        let count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM interactive_connection_leases \
             WHERE user_id = $1 AND surface = 'agent_watch' AND resource_key = $2",
            user_id,
            &resource_key
        )
        .fetch_one(pool)
        .await
        .expect("count session stream leases");
        if count == 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("Agent watch lease remained after its stream was dropped");
}

#[tokio::test]
async fn fresh_stream_starts_at_durable_head_then_receives_live_events() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "session-stream-pg-secret");
    let seed = seed(&pool).await;
    let runtime_state = RuntimePlaneState::default();
    let fanout = SessionStreamFanout::new(pool.clone(), runtime_state.clone());
    fanout
        .publish(
            seed.transcript_id,
            athena_runtime_plane::session_assistant_text_delta_stream_payload(
                Uuid::new_v4(),
                "old-stream",
                "old-before-connect",
            )
            .expect("canonical old delta payload"),
        )
        .await
        .expect("publish old durable event");
    let (token, _r) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .expect("token");
    let router = session_stream::AgentStream::new(
        PgCoreControlStore::new(pool.clone()),
        runtime_state.clone(),
        AuthConfig::default(),
        10_000,
        Some(fanout.clone()),
    );
    let response = router
        .watch(watch_request(seed.transcript_id, &token, None))
        .await
        .unwrap();
    fanout
        .publish(
            seed.transcript_id,
            athena_runtime_plane::session_assistant_text_delta_stream_payload(
                Uuid::new_v4(),
                "live-stream",
                "live-after-connect",
            )
            .expect("canonical live delta payload"),
        )
        .await
        .expect("publish live durable event");
    let body = read_until(response, "live-after-connect").await;
    assert!(
        !body.contains("old-before-connect"),
        "fresh stream must not replay pre-snapshot history: {body}"
    );
    assert!(body.contains("live-after-connect"), "live delta: {body}");
    assert!(body.contains("assistantTextDelta"), "delta event: {body}");
    assert!(body.contains("connected"), "connected marker: {body}");
    assert!(body.contains("ssc1."), "opaque signed cursor: {body}");
}

#[tokio::test]
async fn dropping_unpolled_response_releases_session_subscription_and_lease() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "session-stream-pg-secret");
    let seed = seed(&pool).await;
    let runtime_state = RuntimePlaneState::default();
    let (token, _refresh) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .expect("token");
    let router = session_stream::AgentStream::new(
        PgCoreControlStore::new(pool.clone()),
        runtime_state.clone(),
        AuthConfig::default(),
        10_000,
        Some(SessionStreamFanout::new(
            pool.clone(),
            runtime_state.clone(),
        )),
    );
    let response = router
        .watch(watch_request(seed.transcript_id, &token, None))
        .await
        .expect("stream response");
    assert_eq!(
        runtime_state
            .session_streams
            .subscriber_count(seed.transcript_id),
        1
    );

    drop(response);

    let subscriber_count = runtime_state
        .session_streams
        .subscriber_count(seed.transcript_id);
    assert_eq!(subscriber_count, 0);
    assert_session_lease_released(&pool, seed.user_id, seed.transcript_id).await;
}

#[tokio::test]
async fn stream_keeps_ordinary_agents_private_and_admits_controller_agent_observers() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "session-stream-pg-secret");
    let seed = seed(&pool).await;
    let peer_user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        peer_user_id,
        format!("sstream-peer-{peer_user_id}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES (gen_random_uuid(), $1, $2, 'viewer', now())",
        seed.lab_id,
        peer_user_id,
    )
    .execute(&pool)
    .await
    .expect("peer lab membership");
    let (peer_token, _r) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        peer_user_id,
    )
    .await
    .expect("token");
    let runtime_state = RuntimePlaneState::default();
    let subscriber = SessionStreamFanout::new(pool.clone(), runtime_state.clone());
    let listener = subscriber
        .start_listener()
        .await
        .expect("replica A listener");
    let router = session_stream::AgentStream::new(
        PgCoreControlStore::new(pool.clone()),
        runtime_state.clone(),
        AuthConfig::default(),
        10_000,
        Some(subscriber),
    );
    let private_response = router
        .clone()
        .watch(watch_request(seed.transcript_id, &peer_token, None))
        .await
        .err()
        .expect("unauthorized watch");
    assert_eq!(private_response.code(), tonic::Code::NotFound);

    sqlx::query!(
        "UPDATE session_transcripts \
         SET controller_run_id = $2, controller_node_id = 'controller-node' \
         WHERE id = $1",
        seed.transcript_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("mark controller Agent");
    let controller_response = router
        .clone()
        .watch(watch_request(seed.transcript_id, &peer_token, None))
        .await
        .unwrap();
    let mut stream = controller_response.into_inner();
    let connected = stream.next().await.unwrap().unwrap();
    assert!(watch_json(&connected).contains("connected"));

    // Replica B changes durable membership and publishes while replica A owns
    // the already-admitted connection. Continued traffic must not postpone checks.
    let replica_b_pool = connect().await.expect("replica B database");
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        peer_user_id,
    )
    .execute(&replica_b_pool)
    .await
    .expect("revoke observer on replica B");
    let publisher = SessionStreamFanout::new(replica_b_pool, RuntimePlaneState::default());
    let mut delivered = 0;
    tokio::time::timeout(std::time::Duration::from_secs(18), async {
        loop {
            publisher
                .publish(
                    seed.transcript_id,
                    athena_runtime_plane::session_assistant_text_delta_stream_payload(
                        Uuid::new_v4(),
                        "active-revocation",
                        "owner continues working",
                    )
                    .unwrap(),
                )
                .await
                .expect("publish from replica B");
            match stream.next().await {
                None => break,
                Some(Err(error)) => {
                    assert_eq!(error.code(), tonic::Code::NotFound);
                    assert!(stream.next().await.is_none());
                    break;
                }
                Some(Ok(frame)) => {
                    assert!(watch_json(&frame).contains("owner continues working"));
                    delivered += 1;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("active stream must revoke on the 15-second cadence");
    assert!(delivered > 1, "exercise continuously active delivery");
    assert_session_lease_released(&pool, peer_user_id, seed.transcript_id).await;
    let denied = router
        .clone()
        .watch(watch_request(seed.transcript_id, &peer_token, None))
        .await
        .err()
        .expect("unauthorized watch");
    assert_eq!(denied.code(), tonic::Code::NotFound);

    let (owner_token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .unwrap();
    let owner_response = router
        .watch(watch_request(seed.transcript_id, &owner_token, None))
        .await
        .unwrap();
    drop(owner_response);
    listener.abort();
}

#[tokio::test]
async fn idle_stream_closes_when_membership_is_revoked() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .unwrap();
    let runtime = RuntimePlaneState::default();
    let response = session_stream::AgentStream::new(
        PgCoreControlStore::new(pool.clone()),
        runtime.clone(),
        auth,
        10_000,
        Some(SessionStreamFanout::new(pool.clone(), runtime)),
    )
    .watch(watch_request(seed.transcript_id, &token, None))
    .await
    .unwrap();
    let mut stream = response.into_inner();
    assert!(watch_json(&stream.next().await.unwrap().unwrap()).contains("connected"));
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let revoked = tokio::time::timeout(std::time::Duration::from_secs(18), stream.next())
        .await
        .expect("idle stream revocation")
        .unwrap()
        .unwrap_err();
    assert_eq!(revoked.code(), tonic::Code::NotFound);
    assert!(stream.next().await.is_none());
    assert_session_lease_released(&pool, seed.user_id, seed.transcript_id).await;
}

#[tokio::test]
async fn committed_message_replays_receipt_directive_and_canonical_stream_state() {
    let _notification_guard = PENDING_DIRECTIVE_NOTIFICATION_TEST_LOCK.lock().await;
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "session-stream-pg-secret");
    let seed = seed(&pool).await;
    let runtime_state = RuntimePlaneState::default();
    let fanout = SessionStreamFanout::new(pool.clone(), runtime_state.clone());
    let gateway = RuntimeWorkerGateway::with_options(GatewayOptions {
        worker_token: None,
        heartbeat_timeout: std::time::Duration::from_secs(5),
        shutdown_grace: DEFAULT_WORKER_DRAIN_GRACE,
        echo_selftest: false,
        session_fanout: Some(fanout.clone()),
    });
    let store = PgCoreControlStore::new(pool.clone());
    let auth = AuthConfig::default();
    let application = SessionApplication::new(
        store.clone(),
        runtime_state.clone(),
        gateway.clone(),
        None,
        Default::default(),
        athena_control_api::endpoint_transport::new_response_waiters(),
        auth.secret_key.clone(),
        1,
    );
    let agent_stream = session_stream::AgentStream::new(
        store.clone(),
        runtime_state.clone(),
        auth.clone(),
        10_000,
        Some(fanout),
    );
    let router = athena_control_api::session_attachments::intake_routes(store, auth, application);
    let (token, _r) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .expect("token");
    let invalid = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/labs/{}/sessions/{}/agents/{}/messages",
                    seed.lab_id, seed.session_id, seed.transcript_id
                ))
                .header("Authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::to_vec(&serde_json::json!({
                        "idempotency_key": Uuid::new_v4(),
                        "content": "invalid attachment",
                        "attachments": [{"workflow": {
                            "attachmentId": "11111111-1111-4111-8111-111111111111",
                            "workflowKey": "workflows/train.py:train", "uiOnly": true,
                        }}],
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        invalid.status(),
        axum::http::StatusCode::UNPROCESSABLE_ENTITY
    );
    let stream_response = agent_stream
        .clone()
        .watch(watch_request(seed.transcript_id, &token, None))
        .await
        .unwrap();
    let idempotency_key = Uuid::new_v4();
    let message_body = serde_json::to_vec(&serde_json::json!({
        "idempotency_key": idempotency_key,
        "content": "stream me",
        "attachments": [{"pastedContent": {"content": "Immutable context"}}],
    }))
    .unwrap();
    let response = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/labs/{}/sessions/{}/agents/{}/messages",
                    seed.lab_id, seed.session_id, seed.transcript_id
                ))
                .header("Authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(axum::body::Body::from(message_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::ACCEPTED);

    // Leave the first response body unread to model a committed request whose
    // acknowledgement disappeared before the caller could observe it.
    let replay = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/labs/{}/sessions/{}/agents/{}/messages",
                    seed.lab_id, seed.session_id, seed.transcript_id
                ))
                .header("Authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(axum::body::Body::from(message_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay.status(), axum::http::StatusCode::ACCEPTED);
    let response_body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read original response body");
    let replay_body = axum::body::to_bytes(replay.into_body(), usize::MAX)
        .await
        .expect("read replay body");
    let receipt: serde_json::Value =
        serde_json::from_slice(&response_body).expect("decode original response");
    let replay_receipt: serde_json::Value =
        serde_json::from_slice(&replay_body).expect("decode replay response");
    assert_eq!(replay_receipt, receipt);
    assert_eq!(
        receipt.as_object().expect("message receipt").len(),
        3,
        "the acknowledgement must contain only the committed receipt"
    );
    let receipt_id = receipt["id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok())
        .expect("durable message receipt id");
    assert_eq!(receipt["agent_id"], seed.transcript_id.to_string());
    assert!(receipt["accepted_at"].is_string());
    let directive_ids = sqlx::query_scalar!(
        "SELECT id FROM session_directives \
         WHERE transcript_id = $1 AND kind = 'user_message'",
        seed.transcript_id,
    )
    .fetch_all(&pool)
    .await
    .expect("load replayed directives");
    assert_eq!(directive_ids, vec![receipt_id]);

    let conflict = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/labs/{}/sessions/{}/agents/{}/messages",
                    seed.lab_id, seed.session_id, seed.transcript_id
                ))
                .header("Authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::to_vec(&serde_json::json!({
                        "idempotency_key": idempotency_key,
                        "content": "changed request",
                        "attachments": [],
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict.status(), axum::http::StatusCode::CONFLICT);

    let body = read_until(stream_response, "authoringPoolVersion").await;
    assert!(body.contains("entry"), "entry event: {body}");
    assert!(body.contains("directive"), "directive event: {body}");
    assert!(body.contains("session"), "session event: {body}");
    assert!(body.contains("stream me"), "message projection: {body}");
    assert!(
        body.contains("\"pendingDirectiveCount\":1"),
        "canonical pending state: {body}"
    );
    assert!(
        !body.contains("authoringComputePoolId"),
        "canonical authoring pool state: {body}"
    );
    assert!(
        body.contains("\"authoringPoolVersion\":1"),
        "canonical authoring pool version: {body}"
    );
}

async fn mounted_intake_router(pool: &PgPool) -> axum::Router {
    let runtime_state = RuntimePlaneState::default();
    let fanout = SessionStreamFanout::new(pool.clone(), runtime_state.clone());
    let gateway = RuntimeWorkerGateway::with_options(GatewayOptions {
        worker_token: None,
        heartbeat_timeout: std::time::Duration::from_secs(5),
        shutdown_grace: DEFAULT_WORKER_DRAIN_GRACE,
        echo_selftest: false,
        session_fanout: Some(fanout),
    });
    let store = PgCoreControlStore::new(pool.clone());
    let auth = AuthConfig::default();
    let application = SessionApplication::new(
        store.clone(),
        runtime_state,
        gateway,
        None,
        Default::default(),
        athena_control_api::endpoint_transport::new_response_waiters(),
        auth.secret_key.clone(),
        1,
    );
    athena_control_api::session_attachments::intake_routes(store, auth, application)
}

async fn post_agent_stop(
    router: &axum::Router,
    token: &str,
    lab_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    idempotency_key: Uuid,
    reason: Option<&str>,
) -> axum::response::Response {
    let mut body = serde_json::json!({"idempotency_key": idempotency_key});
    if let Some(reason) = reason {
        body["reason"] = serde_json::json!(reason);
    }
    router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri(format!(
                    "/api/labs/{lab_id}/sessions/{session_id}/agents/{transcript_id}/stop"
                ))
                .header("Authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::to_vec(&body).expect("serialize stop body"),
                ))
                .expect("build stop request"),
        )
        .await
        .expect("mounted stop response")
}

#[tokio::test]
async fn exact_agent_stop_adapter_conceals_paths_and_preserves_archive_replay() {
    let _notification_guard = PENDING_DIRECTIVE_NOTIFICATION_TEST_LOCK.lock().await;
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "session-stream-pg-secret");
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'processing' WHERE id = $1",
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("mark exact Agent processing");

    let peer_user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        peer_user_id,
        format!("stop-peer-{peer_user_id}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES (gen_random_uuid(), $1, $2, 'editor', now())",
        seed.lab_id,
        peer_user_id,
    )
    .execute(&pool)
    .await
    .expect("peer membership");

    let auth = AuthConfig::default();
    let (owner_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .expect("owner token");
    let (peer_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, peer_user_id)
            .await
            .expect("peer token");
    let router = mounted_intake_router(&pool).await;
    let idempotency_key = Uuid::new_v4();

    let wrong_lab = post_agent_stop(
        &router,
        &owner_token,
        Uuid::new_v4(),
        seed.session_id,
        seed.transcript_id,
        idempotency_key,
        Some("stop exact work"),
    )
    .await;
    assert_eq!(wrong_lab.status(), axum::http::StatusCode::NOT_FOUND);
    let wrong_session = post_agent_stop(
        &router,
        &owner_token,
        seed.lab_id,
        Uuid::new_v4(),
        seed.transcript_id,
        idempotency_key,
        Some("stop exact work"),
    )
    .await;
    assert_eq!(wrong_session.status(), axum::http::StatusCode::NOT_FOUND);
    let peer = post_agent_stop(
        &router,
        &peer_token,
        seed.lab_id,
        seed.session_id,
        seed.transcript_id,
        idempotency_key,
        Some("stop exact work"),
    )
    .await;
    assert_eq!(peer.status(), axum::http::StatusCode::NOT_FOUND);
    let denied_rows: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
                 (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count denied stop rows");
    assert_eq!(denied_rows, (0, 0, 0));

    let accepted = post_agent_stop(
        &router,
        &owner_token,
        seed.lab_id,
        seed.session_id,
        seed.transcript_id,
        idempotency_key,
        Some(" stop exact work "),
    )
    .await;
    let accepted_status = accepted.status();
    let accepted_body = axum::body::to_bytes(accepted.into_body(), usize::MAX)
        .await
        .expect("read accepted stop");
    assert_eq!(
        accepted_status,
        axum::http::StatusCode::ACCEPTED,
        "stop response: {}",
        String::from_utf8_lossy(&accepted_body),
    );
    let accepted: serde_json::Value =
        serde_json::from_slice(&accepted_body).expect("decode accepted stop");
    assert_eq!(accepted["had_active_work"], true);
    assert_eq!(accepted["agent_status"], "processing");
    let directive_id = accepted["directive_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok())
        .expect("accepted interrupt directive");
    let event_id = accepted["event_id"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok())
        .expect("accepted interrupt event");

    sqlx::query!(
        "UPDATE athena_sessions \
         SET archived_at = now(), archive_operation_id = $2, lifecycle_generation = 2 \
         WHERE id = $1",
        seed.session_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("archive Session after accepted stop");
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = $1",
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("end Agent after accepted stop");

    let replay = post_agent_stop(
        &router,
        &owner_token,
        seed.lab_id,
        seed.session_id,
        seed.transcript_id,
        idempotency_key,
        Some("stop exact work"),
    )
    .await;
    assert_eq!(replay.status(), axum::http::StatusCode::ACCEPTED);
    let replay: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(replay.into_body(), usize::MAX)
            .await
            .expect("read stop replay"),
    )
    .expect("decode stop replay");
    assert_eq!(replay["directive_id"], directive_id.to_string());
    assert_eq!(replay["event_id"], event_id.to_string());
    assert_eq!(replay["accepted_at"], accepted["accepted_at"]);

    let changed = post_agent_stop(
        &router,
        &owner_token,
        seed.lab_id,
        seed.session_id,
        seed.transcript_id,
        idempotency_key,
        Some("different stop"),
    )
    .await;
    assert_eq!(changed.status(), axum::http::StatusCode::CONFLICT);
    let new_key = post_agent_stop(
        &router,
        &owner_token,
        seed.lab_id,
        seed.session_id,
        seed.transcript_id,
        Uuid::new_v4(),
        Some("new request after archive"),
    )
    .await;
    assert_eq!(new_key.status(), axum::http::StatusCode::NOT_FOUND);

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .expect("remove owner membership");
    let removed_member = post_agent_stop(
        &router,
        &owner_token,
        seed.lab_id,
        seed.session_id,
        seed.transcript_id,
        idempotency_key,
        Some("stop exact work"),
    )
    .await;
    assert_eq!(removed_member.status(), axum::http::StatusCode::FORBIDDEN);

    let durable_rows: (i64, i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT \
                 (SELECT count(*) FROM session_events WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_transcript_items WHERE transcript_id = $1), \
                 (SELECT count(*) FROM session_directives WHERE transcript_id = $1)",
        seed.transcript_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count exact accepted stop rows");
    assert_eq!(
        durable_rows,
        (1, 1, 1),
        "denial, replay, conflict, and inactive new work must not duplicate rows",
    );
}

#[tokio::test]
async fn postgres_fanout_delivers_to_a_different_replica_in_sequence() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let publisher_state = RuntimePlaneState::default();
    let subscriber_state = RuntimePlaneState::default();
    let publisher = SessionStreamFanout::new(pool.clone(), publisher_state);
    let subscriber = SessionStreamFanout::new(pool.clone(), subscriber_state.clone());
    assert_ne!(publisher.instance_id(), subscriber.instance_id());
    let listener = subscriber.start_listener().await.expect("start listener");

    let subscriber_id = Uuid::new_v4();
    {
        subscriber_state
            .session_streams
            .ensure_hub(seed.transcript_id, 0)
            .unwrap();
        subscriber_state
            .session_streams
            .subscribe(seed.transcript_id, subscriber_id, None)
            .unwrap();
    }

    publisher
        .publish(
            seed.transcript_id,
            canonical_entry_payload(seed.transcript_id, 1, "cross-replica-entry"),
        )
        .await
        .expect("publish event");

    let mut delivered = None;
    for _ in 0..100 {
        delivered = subscriber_state
            .session_streams
            .next(seed.transcript_id, subscriber_id)
            .and_then(|next| next.envelope);
        if delivered.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let delivered = delivered.expect("remote replica receives event");
    assert_eq!(
        entry_text(&athena_runtime_plane::session_stream_payload_value(
            &delivered.payload
        )),
        "cross-replica-entry"
    );

    let rows: Vec<(i64, serde_json::Value)> = athena_core_control_service::query_as_checked!(
        "SELECT sequence, payload FROM session_stream_events \
         WHERE transcript_id = $1 ORDER BY sequence",
        seed.transcript_id
    )
    .fetch_all(&pool)
    .await
    .expect("persisted fanout rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 1);
    assert_eq!(entry_text(&rows[0].1), "cross-replica-entry");
    listener.abort();
}

#[tokio::test]
async fn pending_directives_wake_all_replicas_only_after_commit_and_coalesce() {
    let _notification_guard = PENDING_DIRECTIVE_NOTIFICATION_TEST_LOCK.lock().await;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let first_state = RuntimePlaneState::default();
    let second_state = RuntimePlaneState::default();
    let first_fanout = SessionStreamFanout::new(pool.clone(), first_state.clone());
    let second_fanout = SessionStreamFanout::new(pool.clone(), second_state.clone());
    let first_listener = first_fanout.start_listener().await.expect("first listener");
    let second_listener = second_fanout
        .start_listener()
        .await
        .expect("second listener");

    let mut rolled_back = pool.begin().await.expect("begin rolled-back insert");
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, $3, 'pending', $4, now())",
        Uuid::new_v4(),
        seed.transcript_id,
        "system_event",
        serde_json::json!({})
    )
    .execute(&mut *rolled_back)
    .await
    .expect("insert rolled-back directive");
    expect_no_scheduler_wake(&first_state).await;
    expect_no_scheduler_wake(&second_state).await;
    rolled_back.rollback().await.expect("rollback directive");
    expect_no_scheduler_wake(&first_state).await;
    expect_no_scheduler_wake(&second_state).await;

    let mut committed = pool.begin().await.expect("begin committed inserts");
    for _ in 0..2 {
        sqlx::query!(
            "INSERT INTO session_directives \
                 (id, transcript_id, kind, status, payload, created_at) \
             VALUES ($1, $2, $3, 'pending', $4, now())",
            Uuid::new_v4(),
            seed.transcript_id,
            "system_event",
            serde_json::json!({})
        )
        .execute(&mut *committed)
        .await
        .expect("insert committed directive");
    }
    expect_no_scheduler_wake(&first_state).await;
    expect_no_scheduler_wake(&second_state).await;
    committed.commit().await.expect("commit directives");
    expect_scheduler_wake(&first_state).await;
    expect_scheduler_wake(&second_state).await;
    expect_no_scheduler_wake(&first_state).await;
    expect_no_scheduler_wake(&second_state).await;

    let processing_id = Uuid::new_v4();
    sqlx::query!("INSERT INTO session_directives (id, transcript_id, kind, status, payload, created_at) VALUES ($1, $2, 'user_message', 'processing', '{}'::jsonb, now())",
        processing_id,
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("processing directive");
    expect_no_scheduler_wake(&first_state).await;
    expect_no_scheduler_wake(&second_state).await;
    let requeued = athena_core_control_service::store::session_directives::requeue_processing(
        &pool,
        seed.transcript_id,
    )
    .await
    .expect("requeue processing directive");
    assert_eq!(requeued, 1);
    expect_scheduler_wake(&first_state).await;
    expect_scheduler_wake(&second_state).await;

    first_listener.abort();
    second_listener.abort();
}

#[tokio::test]
async fn receipt_changes_wake_shared_fanout_only_after_durable_commit() {
    let _notification_guard = PENDING_DIRECTIVE_NOTIFICATION_TEST_LOCK.lock().await;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let runtime_state = RuntimePlaneState::default();
    let fanout = SessionStreamFanout::new(pool.clone(), runtime_state);
    let listener = fanout.start_listener().await.expect("receipt listener");
    let mut changes = fanout.subscribe_receipt_changes();

    let directive_id = Uuid::new_v4();
    let mut rolled_back = pool.begin().await.expect("begin receipt rollback");
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb, now())",
        directive_id,
        seed.transcript_id,
    )
    .execute(&mut *rolled_back)
    .await
    .expect("insert rolled-back receipt");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), changes.recv(),)
            .await
            .is_err(),
        "an uncommitted receipt transition must not wake a waiter"
    );
    rolled_back.rollback().await.expect("rollback receipt");

    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'user_message', 'pending', '{}'::jsonb, now())",
        directive_id,
        seed.transcript_id,
    )
    .execute(&pool)
    .await
    .expect("commit receipt");
    expect_receipt_change(&mut changes, seed.transcript_id).await;

    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, \
              model_id, model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, 0, route.model_id, route.id, \
                route.inference_connection_id, 'scheduling', now() \
         FROM model_routes route \
         WHERE route.id = (SELECT model_route_id FROM session_transcripts WHERE id = $3)",
        turn_id,
        seed.session_id,
        seed.transcript_id,
        directive_id,
    )
    .execute(&pool)
    .await
    .expect("commit causal turn");
    expect_receipt_change(&mut changes, seed.transcript_id).await;

    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, request_id, turn_id, kind, state, payload, created_at) \
         VALUES ($1, 'permission-1', $2, 'permission_request', 'pending', \
                 '{}'::jsonb, now())",
        Uuid::new_v4(),
        turn_id,
    )
    .execute(&pool)
    .await
    .expect("commit pending request");
    expect_receipt_change(&mut changes, seed.transcript_id).await;

    sqlx::query!(
        "UPDATE session_directives \
         SET status = 'completed', turn_owner_directive_id = id, completed_at = now() \
         WHERE id = $1",
        directive_id,
    )
    .execute(&pool)
    .await
    .expect("commit terminal receipt state");
    expect_receipt_change(&mut changes, seed.transcript_id).await;

    listener.abort();
}

#[tokio::test]
async fn first_subscriber_latest_starts_at_the_durable_head() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let publisher = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    publisher
        .publish(
            seed.transcript_id,
            canonical_entry_payload(seed.transcript_id, 1, "durable-before-connect"),
        )
        .await
        .expect("publish durable event");

    let subscriber_state = RuntimePlaneState::default();
    let subscriber = SessionStreamFanout::new(pool, subscriber_state);
    let subscription = subscriber
        .subscribe_durable(
            seed.transcript_id,
            Uuid::new_v4(),
            SessionStreamStart::Latest,
        )
        .await
        .expect("durable subscription");

    assert!(subscription.resync_required.is_none());
    assert!(subscription.replay.is_empty());
    assert_eq!(subscription.connected.event_id, 1);
}

#[tokio::test]
async fn resume_cursor_replays_the_exact_suffix_across_fanout_instances() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let publisher = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    for seq in 1..=3 {
        publisher
            .publish(
                seed.transcript_id,
                canonical_entry_payload(seed.transcript_id, seq, &format!("entry-{seq}")),
            )
            .await
            .expect("publish durable event");
    }

    let subscriber = SessionStreamFanout::new(pool, RuntimePlaneState::default());
    let subscription = subscriber
        .subscribe_durable(
            seed.transcript_id,
            Uuid::new_v4(),
            SessionStreamStart::Resume(1),
        )
        .await
        .expect("durable subscription");

    assert!(subscription.resync_required.is_none());
    assert_eq!(
        subscription
            .replay
            .iter()
            .map(
                |envelope| entry_text(&athena_runtime_plane::session_stream_payload_value(
                    &envelope.payload
                ))
            )
            .collect::<Vec<_>>(),
        vec!["entry-2", "entry-3"]
    );
    assert_eq!(subscription.connected.event_id, 3);
}

#[tokio::test]
async fn durable_history_larger_than_replay_window_requires_resync() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let publisher = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    for seq in 1..=3 {
        publisher
            .publish(
                seed.transcript_id,
                canonical_entry_payload(seed.transcript_id, seq, &format!("entry-{seq}")),
            )
            .await
            .expect("publish durable event");
    }

    let subscriber_state = RuntimePlaneState::with_session_stream_replay_limit(2);
    let subscriber = SessionStreamFanout::new(pool, subscriber_state);
    let subscription = subscriber
        .subscribe_durable(
            seed.transcript_id,
            Uuid::new_v4(),
            SessionStreamStart::Resume(0),
        )
        .await
        .expect("durable subscription");

    assert!(subscription.replay.is_empty());
    assert_eq!(
        athena_runtime_plane::session_stream_payload_event_type(
            &subscription
                .resync_required
                .expect("stale cursor requires resync")
                .payload
        ),
        "resync_required"
    );
}

#[tokio::test]
async fn stream_closes_after_connect_time_resync_without_partial_frames() {
    let Some(pool) = connect().await else { return };
    std::env::set_var("ATHENA_CONTROL_API_SECRET_KEY", "session-stream-pg-secret");
    let seed = seed(&pool).await;
    let publisher = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    for seq in 1..=3 {
        publisher
            .publish(
                seed.transcript_id,
                canonical_entry_payload(seed.transcript_id, seq, &format!("entry-{seq}")),
            )
            .await
            .expect("publish durable event");
    }
    let (token, _) = athena_control_api::auth_routes::issue_browser_session(
        &pool,
        &AuthConfig::default(),
        seed.user_id,
    )
    .await
    .expect("token");
    let subscriber_state = RuntimePlaneState::with_session_stream_replay_limit(2);
    let fanout = SessionStreamFanout::new(pool.clone(), subscriber_state.clone());
    let router = session_stream::AgentStream::new(
        PgCoreControlStore::new(pool),
        subscriber_state,
        AuthConfig::default(),
        10_000,
        Some(fanout),
    );
    let response = router
        .watch(watch_request(
            seed.transcript_id,
            &token,
            Some("not-a-valid-signed-cursor"),
        ))
        .await
        .unwrap();
    let frames = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        response.into_inner().collect::<Vec<_>>(),
    )
    .await
    .expect("resync stream terminates");
    let body = frames
        .into_iter()
        .map(|frame| watch_json(&frame.unwrap()))
        .collect::<String>();
    assert!(body.contains("resyncRequired"), "resync: {body}");
    assert!(!body.contains("entry"), "no partial entries: {body}");
    assert!(
        !body.contains("connected"),
        "terminal before connected: {body}"
    );
}

#[tokio::test]
async fn durable_retention_gap_requires_resync_without_partial_replay() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let publisher = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    for seq in 1..=3 {
        publisher
            .publish(
                seed.transcript_id,
                canonical_entry_payload(seed.transcript_id, seq, &format!("entry-{seq}")),
            )
            .await
            .expect("publish durable event");
    }
    sqlx::query!(
        "DELETE FROM session_stream_events WHERE transcript_id = $1 AND sequence = 1",
        seed.transcript_id
    )
    .execute(&pool)
    .await
    .expect("create retention gap");

    let subscriber_state = RuntimePlaneState::with_session_stream_replay_limit(10);
    let subscriber = SessionStreamFanout::new(pool, subscriber_state);
    let subscription = subscriber
        .subscribe_durable(
            seed.transcript_id,
            Uuid::new_v4(),
            SessionStreamStart::Resume(0),
        )
        .await
        .expect("durable subscription");

    assert!(subscription.replay.is_empty());
    assert_eq!(
        athena_runtime_plane::session_stream_payload_event_type(
            &subscription
                .resync_required
                .expect("retention gap requires resync")
                .payload
        ),
        "resync_required"
    );
}
