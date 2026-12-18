//! PostgreSQL-backed correctness oracles for the canonical typed Agent history.
//!
//! These tests exercise the neutral application owner directly. They skip
//! when `ATHENA_TEST_DATABASE_URL` is unset.

use std::time::Duration;

use athena_core_control_service::store::{
    session_agent_items,
    session_api_authority::SessionApiPrincipal,
    session_ingress::{ingest_manual_response, IngestManualResponse, SessionManualResponse},
    PgCoreControlStore,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use prost::Message;
use serde_json::Value;
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

use crate::{
    auth::AuthConfig,
    run_api::RunCaller,
    runtime::{GatewayOptions, RuntimeWorkerGateway, DEFAULT_WORKER_DRAIN_GRACE},
    session_fanout::{SessionStreamFanout, SessionStreamStart},
};

use super::{
    AgentItem, AgentItemContent, AgentItemPageAnchor, AnswerValue, ListAgentItemsCommand,
    SendMessageCommand, SessionApplication,
};

#[path = "approval_order_tests.rs"]
mod approval_order_tests;

#[path = "message_attachment_tests.rs"]
mod message_attachment_tests;

#[test]
fn external_agent_history_accepts_serialized_assistant_and_tool_items() {
    let agent_id = Uuid::new_v4();
    for populated in [false, true] {
        let item = |sequence, content| AgentItem {
            id: Uuid::new_v4(),
            agent_id,
            sequence,
            turn_id: None,
            created_at: chrono::Utc::now(),
            content,
        };
        let items = vec![
            item(
                1,
                AgentItemContent::AssistantMessage(super::AgentAssistantMessage {
                    text: "working".to_owned(),
                    stream_id: populated.then(|| "stream-1".to_owned()),
                }),
            ),
            item(
                2,
                AgentItemContent::ToolCall(super::AgentToolCall {
                    call_id: Uuid::new_v4(),
                    provider_call_id: None,
                    tool_name: "exec_command".to_owned(),
                    input: serde_json::json!({"cmd": "pwd"}),
                    state: populated.then(|| "running".to_owned()),
                }),
            ),
            item(
                3,
                AgentItemContent::ToolResult(super::AgentToolResult {
                    call_id: Uuid::new_v4(),
                    provider_call_id: None,
                    tool_name: "exec_command".to_owned(),
                    content: "done".to_owned(),
                    is_error: false,
                    output: serde_json::json!({"exit_code": 0}),
                    status: "completed".to_owned(),
                    run_target_id: populated.then(Uuid::new_v4),
                }),
            ),
        ];
        let page = super::ListAgentItemsPage {
            items,
            next_page_token: String::new(),
            stream_cursor: None,
        };
        let output = serde_json::to_value(page).expect("serialize Agent item page");
        athena_core_control::validate_session_tool_output("athena_agent_get", &output)
            .expect("serialized Agent history matches the external tool contract");
    }
}

#[test]
fn serialized_agent_matches_read_list_and_mutation_contracts() {
    for memory_namespaces in [None, Some(Vec::new()), Some(vec!["research".to_string()])] {
        let agent = super::AgentResource {
            activity: None,
            active_tools: vec![],
            parent_agent_id: None,
            status: "idle".into(),
            thinking: None,
            id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            model_route_id: Uuid::new_v4(),
            approval_mode: super::AgentApprovalMode::Ask,
            effective_approval_mode: super::AgentApprovalMode::Ask,
            authority: athena_core_control::AgentAuthority::Owner,
            memory_namespaces,
            created_at: chrono::Utc::now(),
            closed_at: None,
        };
        let agent = serde_json::to_value(agent).unwrap();
        for tool in ["athena_agent_get", "athena_agent_control"] {
            athena_core_control::validate_session_tool_output(tool, &agent).unwrap();
        }
        let page = serde_json::json!({"agents": [agent], "next_page_token": ""});
        athena_core_control::validate_session_tool_output("athena_agent_get", &page).unwrap();
    }
}

struct Seed {
    lab_id: Uuid,
    owner_user_id: Uuid,
    peer_user_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
}

struct NewItem<'a> {
    id: Uuid,
    sequence: i32,
    turn_id: Option<Uuid>,
    turn_call_id: Option<Uuid>,
    pending_request_id: Option<Uuid>,
    source_event_id: Option<Uuid>,
    role: &'a str,
    kind: &'a str,
    payload: Value,
    visible_to_ui: bool,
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
    let owner_user_id = Uuid::new_v4();
    let peer_user_id = Uuid::new_v4();
    for (user_id, label) in [(owner_user_id, "owner"), (peer_user_id, "peer")] {
        crate::test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("agent-items-{label}-{user_id}@test.local"),
        )
        .await;
    }

    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'Agent items', $2, now())",
        team_id,
        format!("agent-items-{team_id}"),
    )
    .execute(pool)
    .await
    .expect("team");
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
        .expect("team member");
    }

    let model_id = Uuid::new_v4();
    let connection_id = Uuid::new_v4();
    let route_id = Uuid::new_v4();
    let model_key = format!("agent-items-{model_id}");
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, $3, $3, 'test', 100000, 90000, true, 0)",
        model_id,
        team_id,
        model_key,
    )
    .execute(pool)
    .await
    .expect("test model");
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, auth_header_name, \
              secret_source, encrypted_credential, is_active, bootstrap_key) \
         VALUES ($1, $2, $3, $4, 'https://inference.test/v1', $5, $6, $7, $8, true, $9)",
        connection_id,
        "team",
        Some(team_id),
        format!("test-{connection_id}"),
        "none",
        None::<&str>,
        "none",
        None::<String>,
        None::<String>,
    )
    .execute(pool)
    .await
    .expect("test inference connection");
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, \
              is_active, sort_order) \
         VALUES ($1, $2, $3, $4, true, 0)",
        route_id,
        model_id,
        connection_id,
        "openai_responses",
    )
    .execute(pool)
    .await
    .expect("test model route");

    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'Agent items', $4, 'main', now())",
        lab_id,
        owner_user_id,
        team_id,
        format!("agent-items-{lab_id}"),
    )
    .execute(pool)
    .await
    .expect("lab");
    for user_id in [owner_user_id, peer_user_id] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, 'viewer')",
            Uuid::new_v4(),
            lab_id,
            user_id,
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
         VALUES ($1, $2, $3, 'Agent items', 0, 0, 0, 0, now(), now())",
        session_id,
        lab_id,
        owner_user_id,
    )
    .execute(pool)
    .await
    .expect("Session");

    let agent_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, model_route_id, approval_mode, \
              starter_preview, status, pending_directive_count, created_at) \
         SELECT $1, $2, $3, 1, route.id, 'ask', \
                'Agent items', 'idle', 0, now() \
         FROM model_routes route ORDER BY route.sort_order, route.id LIMIT 1",
        agent_id,
        session_id,
        owner_user_id,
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

fn application(pool: &PgPool) -> SessionApplication {
    let runtime = RuntimePlaneState::default();
    let fanout = SessionStreamFanout::new(pool.clone(), runtime.clone());
    let gateway = RuntimeWorkerGateway::with_options(GatewayOptions {
        worker_token: None,
        heartbeat_timeout: Duration::from_secs(5),
        shutdown_grace: DEFAULT_WORKER_DRAIN_GRACE,
        echo_selftest: false,
        session_fanout: Some(fanout),
    });
    let auth = AuthConfig::default();
    SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        runtime,
        gateway,
        None,
        Default::default(),
        crate::endpoint_transport::new_response_waiters(),
        auth.secret_key,
        0,
    )
}

fn command(
    agent_id: Uuid,
    turn_id: Option<Uuid>,
    page_size: usize,
    page_token: impl Into<String>,
) -> ListAgentItemsCommand {
    ListAgentItemsCommand {
        agent_id,
        turn_id,
        page_size,
        page_token: page_token.into(),
        page_anchor: AgentItemPageAnchor::Beginning,
    }
}

fn latest_command(
    agent_id: Uuid,
    page_size: usize,
    page_token: impl Into<String>,
) -> ListAgentItemsCommand {
    ListAgentItemsCommand {
        agent_id,
        turn_id: None,
        page_size,
        page_token: page_token.into(),
        page_anchor: AgentItemPageAnchor::Latest,
    }
}

#[tokio::test]
#[ignore = "requires the released hosted upgrade fixture from scripts/test-migrations-isolated.sh"]
async fn upgraded_user_message_identity_projects_through_current_agent_items() {
    let Some(pool) = connect().await else { return };
    let app = application(&pool);
    let owner_user_id = Uuid::from_u128(1);
    let agent_id = Uuid::parse_str("30000000-0000-0000-0000-000000000005").unwrap();

    let page = app
        .list_agent_items(&human(owner_user_id), command(agent_id, None, 100, ""))
        .await
        .expect("the migrated user message satisfies strict typed projection");
    assert_eq!(page.items.len(), 1);
    let AgentItemContent::UserMessage(message) = &page.items[0].content else {
        panic!("migrated item must remain a user message");
    };
    assert_eq!(message.text, "Accepted before acknowledgement");
    assert_eq!(
        message.receipt_id,
        Uuid::parse_str("50000000-0000-0000-0000-000000000001").unwrap()
    );
    assert_eq!(message.idempotency_key, "chat-upgrade-exact-operation-key");
}

async fn insert_turn(
    pool: &PgPool,
    seed: &Seed,
    source_directive_id: Option<Uuid>,
    turn_index: i32,
) -> Uuid {
    let turn_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, \
              model_id, model_route_id, inference_connection_id, phase, created_at) \
         SELECT $1, $2, $3, $4, $5, route.model_id, route.id, \
                route.inference_connection_id, 'complete', now() \
         FROM model_routes route \
         WHERE route.id = (SELECT model_route_id FROM session_transcripts WHERE id = $3)",
        turn_id,
        seed.session_id,
        seed.agent_id,
        source_directive_id,
        turn_index,
    )
    .execute(pool)
    .await
    .expect("turn");
    turn_id
}

async fn insert_turn_call(pool: &PgPool, turn_id: Uuid, tool_index: i32, state: &str) -> Uuid {
    let call_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_turn_calls \
             (id, turn_id, tool_index, tool_use_id, tool_name, tool_input, routing_facts, \
              invocation_meta, permission_decision, state, created_at) \
         VALUES ($1, $2, $3, 'provider-call', 'evaluate', \
                 '{\"candidate\": 1}'::jsonb, '{}'::jsonb, '{}'::jsonb, \
                 '{}'::jsonb, $4, now())",
        call_id,
        turn_id,
        tool_index,
        state,
    )
    .execute(pool)
    .await
    .expect("turn call");
    call_id
}

async fn insert_question(pool: &PgPool, turn_id: Uuid, request_id: &str, state: &str) -> Uuid {
    let pending_id = Uuid::new_v4();
    let payload = serde_json::json!({
        "request_id": request_id,
        "questions": [{
            "id": "public",
            "question": "Which candidate?",
            "header": "Candidate",
            "options": [],
            "multi_select": false,
            "allow_other": true,
            "secret": false
        }, {
            "id": "secret",
            "question": "Credential?",
            "header": "Credential",
            "options": [],
            "multi_select": false,
            "allow_other": true,
            "secret": true
        }]
    });
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, request_id, turn_id, kind, state, payload, created_at) \
         VALUES ($1, $2, $3, 'session_question', $4, $5, now())",
        pending_id,
        request_id,
        turn_id,
        state,
        &payload,
    )
    .execute(pool)
    .await
    .expect("question");
    pending_id
}

async fn insert_item(pool: &PgPool, seed: &Seed, item: NewItem<'_>) {
    sqlx::query!(
        "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, turn_id, turn_call_id, \
              pending_request_id, source_event_id, role, kind, payload, \
              visible_to_ui, visible_to_model, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, false, now())",
        item.id,
        seed.session_id,
        seed.agent_id,
        item.sequence,
        item.turn_id,
        item.turn_call_id,
        item.pending_request_id,
        item.source_event_id,
        item.role,
        item.kind,
        item.payload,
        item.visible_to_ui,
    )
    .execute(pool)
    .await
    .expect("transcript item");
}

fn assert_sequences(items: &[AgentItem], expected: &[u64]) {
    assert_eq!(
        items.iter().map(|item| item.sequence).collect::<Vec<_>>(),
        expected
    );
}

async fn assert_committed_stream_matches_history(
    pool: &PgPool,
    agent_id: Uuid,
    items: &[AgentItem],
) {
    for item in items {
        let live = super::projected_entry_by_id(pool, agent_id, item.id)
            .await
            .unwrap()
            .unwrap();
        let envelope = athena_runtime_plane::session_stream_payload_value(&live.payload);
        let entry = envelope
            .get("entry")
            .unwrap_or(&envelope["assistantTextCommit"]["entry"]);
        let decoded: athena_proto::session::v1::AgentItem =
            athena_proto::json::from_value(entry.clone()).unwrap();
        assert_eq!(
            decoded,
            super::grpc::projection::agent_item(item.clone()).unwrap()
        );
        assert!(!envelope.to_string().contains("must-not-leak"));
    }
}

#[tokio::test]
async fn oversized_user_message_is_rejected_before_transcript_ingress() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = application(&pool);

    let error = app
        .send_message(
            &human(seed.owner_user_id),
            SendMessageCommand {
                agent_id: seed.agent_id,
                text: "x".repeat(super::mutations::MAX_INLINE_AGENT_MESSAGE_BYTES + 1),
                attachments: Vec::new(),
                idempotency_key: format!("oversized-message:{}", seed.agent_id),
            },
        )
        .await
        .expect_err("oversized message must be rejected before ingress");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::InvalidArgument
    );
    assert_eq!(error.failure.code, "message_too_large");
    assert_eq!(error.field_violations[0].field, "text");

    let item_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items WHERE transcript_id = $1",
        seed.agent_id
    )
    .fetch_one(&pool)
    .await
    .expect("count transcript items after rejection");
    assert_eq!(item_count, 0);

    app.send_message(
        &human(seed.owner_user_id),
        SendMessageCommand {
            agent_id: seed.agent_id,
            text: "continue normally".to_string(),
            attachments: Vec::new(),
            idempotency_key: format!("message-after-rejection:{}", seed.agent_id),
        },
    )
    .await
    .expect("the same Agent remains usable after rejection");
    let accepted = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect("accepted message is durable");
    assert_sequences(&accepted.items, &[1]);
}

#[tokio::test]
async fn whole_agent_projection_is_stable_typed_chronological_and_redacted() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = application(&pool);
    let artifact_id = message_attachment_tests::artifact(&pool, seed.lab_id).await;
    let attachment = serde_json::json!({"type": "artifact", "artifactId": artifact_id});
    let idempotency_key = format!("agent-items:{}", seed.agent_id);
    let receipt = app
        .send_message(
            &human(seed.owner_user_id),
            SendMessageCommand {
                agent_id: seed.agent_id,
                text: "launch candidate".to_string(),
                attachments: vec![attachment],
                idempotency_key: idempotency_key.clone(),
            },
        )
        .await
        .expect("durably accepted message");
    let receipt_id = receipt.id;
    let turn_id = insert_turn(&pool, &seed, Some(receipt_id), 0).await;
    let assistant_id = Uuid::new_v4();
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: assistant_id,
            sequence: 2,
            turn_id: Some(turn_id),
            turn_call_id: None,
            pending_request_id: None,
            source_event_id: None,
            role: "assistant",
            kind: "assistant_text",
            payload: serde_json::json!({"text": "candidate accepted", "stream_id": "sample:text:0"}),
            visible_to_ui: true,
        },
    )
    .await;
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 3,
            turn_id: Some(turn_id),
            turn_call_id: None,
            pending_request_id: None,
            source_event_id: None,
            role: "assistant",
            kind: "model_reasoning",
            payload: serde_json::json!({"content": "hidden reasoning"}),
            visible_to_ui: false,
        },
    )
    .await;
    let call_id = insert_turn_call(&pool, turn_id, 0, "completed").await;
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 4,
            turn_id: Some(turn_id),
            turn_call_id: Some(call_id),
            pending_request_id: None,
            source_event_id: None,
            role: "assistant",
            kind: "tool_call",
            payload: serde_json::from_str(
                r#"{
                    "name": "evaluate",
                    "tool_use_id": "provider-call",
                    "input": {
                        "integer": 1234567890123456789012345678901234567890
                    }
                }"#,
            )
            .expect("exact tool input"),
            visible_to_ui: true,
        },
    )
    .await;
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 5,
            turn_id: Some(turn_id),
            turn_call_id: Some(call_id),
            pending_request_id: None,
            source_event_id: None,
            role: "tool",
            kind: "tool_result",
            payload: serde_json::json!({
                "name": "evaluate",
                "tool_use_id": "provider-call",
                "content": "done",
                "is_error": false,
                "response_payload": {"score": 10, "exact": 9007199254740993_u64},
                "status": "completed"
            }),
            visible_to_ui: true,
        },
    )
    .await;
    insert_question(&pool, turn_id, "question-1", "pending").await;
    ingest_manual_response(
        &pool,
        authorization(),
        IngestManualResponse {
            session_id: seed.session_id,
            transcript_id: seed.agent_id,
            principal: SessionApiPrincipal::Human {
                user_id: seed.owner_user_id,
            },
            idempotency_key: format!("agent-question-response:{}", seed.agent_id),
            request_digest: "a".repeat(64),
            response: SessionManualResponse::SessionQuestion {
                request_id: "question-1".to_string(),
                answers: serde_json::from_value(serde_json::json!({
                    "public": "candidate-a",
                    "secret": "must-not-leak"
                }))
                .expect("typed answers"),
            },
        },
    )
    .await
    .expect("ingest canonical question response");

    let page = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect("whole Agent");
    assert_sequences(&page.items, &[1, 2, 4, 5, 6]);
    assert!(page.next_page_token.is_empty());
    assert!(page.stream_cursor.is_some());
    assert_eq!(page.items[1].id, assistant_id);
    let repeated = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect("stable repeated read");
    assert_eq!(
        repeated
            .items
            .iter()
            .map(|item| item.id)
            .collect::<Vec<_>>(),
        page.items.iter().map(|item| item.id).collect::<Vec<_>>()
    );

    let AgentItemContent::UserMessage(user) = &page.items[0].content else {
        panic!("user item");
    };
    assert_eq!(user.receipt_id, receipt_id);
    assert_eq!(user.idempotency_key, idempotency_key);
    assert_eq!(user.text, "launch candidate");
    assert_eq!(user.attachments[0]["artifactId"], artifact_id.to_string());

    let AgentItemContent::AssistantMessage(assistant) = &page.items[1].content else {
        panic!("assistant item");
    };
    assert_eq!(assistant.text, "candidate accepted");
    let AgentItemContent::ToolCall(call) = &page.items[2].content else {
        panic!("tool-call item");
    };
    assert_eq!(call.call_id, call_id);
    assert_eq!(call.input["integer"].to_string().len(), 40);
    let AgentItemContent::ToolResult(result) = &page.items[3].content else {
        panic!("tool-result item");
    };
    assert_eq!(result.call_id, call_id);
    assert_eq!(
        result.output,
        serde_json::json!({"score": 10, "exact": 9007199254740993_u64})
    );
    assert_eq!(result.status, "completed");
    let AgentItemContent::InputResponse(input) = &page.items[4].content else {
        panic!("input-response item");
    };
    let response = &input.interaction;
    assert_eq!(
        response.answers,
        vec![(
            "public".to_string(),
            AnswerValue::Single("candidate-a".to_string())
        )]
    );
    assert_eq!(response.redacted_question_ids, vec!["secret"]);
    assert_eq!(
        response.public_text,
        "- Candidate: candidate-a\n- Credential: [redacted]"
    );
    assert!(!response.public_text.contains("must-not-leak"));
    let wire = super::grpc::projection::agent_item_page(page.clone()).expect("wire projection");
    let encoded = athena_proto::session::v1::ListAgentItemsResponse::encode_to_vec(&wire);
    assert!(
        !String::from_utf8_lossy(&encoded).contains("must-not-leak"),
        "canonical Agent wire leaked a secret answer"
    );
    assert_committed_stream_matches_history(&pool, seed.agent_id, &page.items).await;
    let head = athena_core_control_service::store::session_stream::head(&pool, seed.agent_id)
        .await
        .unwrap();
    let publisher = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    for item in &page.items {
        let live = super::projected_entry_by_id(&pool, seed.agent_id, item.id)
            .await
            .unwrap()
            .unwrap();
        publisher
            .publish(seed.agent_id, live.payload)
            .await
            .unwrap();
    }
    let subscriber = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    let replay = subscriber
        .subscribe_durable(
            seed.agent_id,
            Uuid::new_v4(),
            SessionStreamStart::Resume(head.try_into().unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(replay.replay.len(), page.items.len());
    for (event, expected) in replay.replay.iter().zip(&wire.items) {
        let envelope = athena_runtime_plane::session_stream_payload_value(&event.payload);
        let entry = envelope
            .get("entry")
            .unwrap_or(&envelope["assistantTextCommit"]["entry"]);
        assert_eq!(
            &athena_proto::json::from_value::<athena_proto::session::v1::AgentItem>(entry.clone())
                .unwrap(),
            expected
        );
        if expected.id == assistant_id.to_string() {
            assert_eq!(
                envelope["assistantTextCommit"]["directiveId"],
                receipt_id.to_string()
            );
            assert_eq!(envelope["assistantTextCommit"]["streamId"], "sample:text:0");
        }
    }
    let direct = super::projected_turn_entries_after(&pool, seed.agent_id, turn_id, 0)
        .await
        .unwrap();
    assert_eq!(
        direct
            .iter()
            .map(|entry| entry.seq as u64)
            .collect::<Vec<_>>(),
        page.items
            .iter()
            .filter(|item| item.turn_id == Some(turn_id))
            .map(|item| item.sequence)
            .collect::<Vec<_>>()
    );

    let exact_turn = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, Some(turn_id), 100, ""),
        )
        .await
        .expect("exact causal turn");
    assert_sequences(&exact_turn.items, &[1, 2, 4, 5, 6]);
    assert!(exact_turn.stream_cursor.is_none());
    let AgentItemContent::UserMessage(source) = &exact_turn.items[0].content else {
        panic!("turn source user message");
    };
    assert_eq!(source.receipt_id, receipt_id);
    assert_eq!(source.idempotency_key, idempotency_key);
}

#[tokio::test]
async fn latest_pages_are_chronological_move_older_and_hold_the_first_snapshot() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    for sequence in 1..=6 {
        insert_item(
            &pool,
            &seed,
            NewItem {
                id: Uuid::new_v4(),
                sequence,
                turn_id: None,
                turn_call_id: None,
                pending_request_id: None,
                source_event_id: None,
                role: "system",
                kind: "system_notice",
                payload: serde_json::json!({"content": format!("item {sequence}")}),
                visible_to_ui: true,
            },
        )
        .await;
    }
    let app = application(&pool);
    let first = app
        .list_agent_items(
            &human(seed.owner_user_id),
            latest_command(seed.agent_id, 2, ""),
        )
        .await
        .expect("latest page");
    assert_sequences(&first.items, &[5, 6]);
    assert!(!first.next_page_token.is_empty());
    let stream_cursor = first
        .stream_cursor
        .clone()
        .expect("whole-Agent snapshot has a stream cursor");
    let stream_position = crate::session_stream_cursor::decode(
        &stream_cursor,
        &AuthConfig::default().secret_key,
        seed.agent_id,
        seed.owner_user_id,
    )
    .expect("snapshot stream cursor is valid");

    let wrong_anchor = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 2, first.next_page_token.clone()),
        )
        .await
        .expect_err("a latest token must not cross into beginning pagination");
    assert_eq!(
        wrong_anchor.failure.kind,
        athena_core_control::FailureKind::InvalidArgument
    );
    assert_eq!(wrong_anchor.failure.code, "page_token_scope_mismatch");

    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 7,
            turn_id: None,
            turn_call_id: None,
            pending_request_id: None,
            source_event_id: None,
            role: "system",
            kind: "system_notice",
            payload: serde_json::json!({"content": "post-snapshot"}),
            visible_to_ui: true,
        },
    )
    .await;
    let publisher = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    publisher
        .publish(
            seed.agent_id,
            athena_runtime_plane::session_stream_payload_from_value(serde_json::json!({
                "compactionNotice": {}
            }))
            .expect("canonical stream event"),
        )
        .await
        .expect("publish event after Agent snapshot");

    let second = app
        .list_agent_items(
            &human(seed.owner_user_id),
            latest_command(seed.agent_id, 2, first.next_page_token),
        )
        .await
        .expect("second latest page");
    assert_sequences(&second.items, &[3, 4]);
    assert!(!second.next_page_token.is_empty());
    assert_eq!(
        second.stream_cursor.as_deref(),
        Some(stream_cursor.as_str())
    );
    let third = app
        .list_agent_items(
            &human(seed.owner_user_id),
            latest_command(seed.agent_id, 2, second.next_page_token),
        )
        .await
        .expect("oldest page");
    assert_sequences(&third.items, &[1, 2]);
    assert!(third.next_page_token.is_empty());
    assert_eq!(third.stream_cursor.as_deref(), Some(stream_cursor.as_str()));

    let subscriber = SessionStreamFanout::new(pool.clone(), RuntimePlaneState::default());
    let subscription = subscriber
        .subscribe_durable(
            seed.agent_id,
            Uuid::new_v4(),
            SessionStreamStart::Resume(stream_position),
        )
        .await
        .expect("resume snapshot stream cursor");
    assert_eq!(subscription.replay.len(), 1);
    assert_eq!(
        athena_runtime_plane::session_stream_payload_event_type(&subscription.replay[0].payload),
        "compaction_notice"
    );
}

#[tokio::test]
async fn turn_filter_uses_direct_links_and_page_token_holds_the_first_snapshot() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let turn_one = insert_turn(&pool, &seed, None, 0).await;
    let turn_two = insert_turn(&pool, &seed, None, 1).await;
    for (sequence, turn_id, text) in [
        (1, Some(turn_one), "turn one"),
        (2, Some(turn_two), "turn two"),
        (3, None, "payload-only turn claim"),
    ] {
        insert_item(
            &pool,
            &seed,
            NewItem {
                id: Uuid::new_v4(),
                sequence,
                turn_id,
                turn_call_id: None,
                pending_request_id: None,
                source_event_id: None,
                role: "system",
                kind: "system_notice",
                payload: serde_json::json!({
                    "content": text,
                    "_routing": {"turn_id": turn_one}
                }),
                visible_to_ui: true,
            },
        )
        .await;
    }
    let pending_id = insert_question(&pool, turn_one, "question-direct", "response_queued").await;
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 4,
            turn_id: None,
            turn_call_id: None,
            pending_request_id: Some(pending_id),
            source_event_id: None,
            role: "system",
            kind: "session_question",
            payload: serde_json::json!({
                "request_id": "question-direct",
                "questions": [{
                    "id": "answer",
                    "question": "Answer?",
                    "header": "Answer",
                    "options": [],
                    "multi_select": false,
                    "allow_other": true,
                    "secret": false
                }]
            }),
            visible_to_ui: true,
        },
    )
    .await;

    let app = application(&pool);
    let filtered = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, Some(turn_one), 100, ""),
        )
        .await
        .expect("turn items");
    assert_sequences(&filtered.items, &[1, 4]);
    assert!(matches!(
        filtered.items[1].content,
        AgentItemContent::InputRequest(_)
    ));

    let abandoned_call_id = insert_turn_call(&pool, turn_one, 0, "planned").await;
    let abandoned_item_id = Uuid::new_v4();
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: abandoned_item_id,
            sequence: 5,
            turn_id: Some(turn_one),
            turn_call_id: Some(abandoned_call_id),
            pending_request_id: None,
            source_event_id: None,
            role: "assistant",
            kind: "tool_call",
            payload: serde_json::json!({
                "name": "evaluate",
                "tool_use_id": "provider-call",
                "input": {"candidate": 1}
            }),
            visible_to_ui: true,
        },
    )
    .await;

    let first = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 4, ""),
        )
        .await
        .expect("first page");
    assert_sequences(&first.items, &[1, 2, 3, 4]);
    assert!(!first.next_page_token.is_empty());

    let mut tx = pool.begin().await.expect("begin visibility transition");
    sqlx::query!(
        "UPDATE session_turn_calls SET state = 'abandoned' WHERE id = $1",
        abandoned_call_id,
    )
    .execute(&mut *tx)
    .await
    .expect("abandon turn call");
    assert_eq!(
        session_agent_items::end_abandoned_tool_call_ui_visibility_tx(&mut tx, &[seed.agent_id],)
            .await
            .expect("end abandoned call visibility"),
        1
    );
    tx.commit().await.expect("commit visibility transition");

    let visibility = sqlx::query!(
        "SELECT transcript.ui_visibility_generation, \
                item.visible_to_ui, \
                item.ui_visibility_ended_generation \
         FROM session_transcripts transcript \
         JOIN session_transcript_items item ON item.transcript_id = transcript.id \
         WHERE transcript.id = $1 AND item.id = $2",
        seed.agent_id,
        abandoned_item_id,
    )
    .fetch_one(&pool)
    .await
    .expect("visibility fence state");
    assert_eq!(visibility.ui_visibility_generation, 2);
    assert!(!visibility.visible_to_ui);
    assert_eq!(visibility.ui_visibility_ended_generation, Some(2));

    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 6,
            turn_id: Some(turn_one),
            turn_call_id: None,
            pending_request_id: None,
            source_event_id: None,
            role: "assistant",
            kind: "assistant_text",
            payload: serde_json::json!({"text": "arrived after first page"}),
            visible_to_ui: true,
        },
    )
    .await;

    let second = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 4, first.next_page_token),
        )
        .await
        .expect("second page");
    assert_sequences(&second.items, &[5]);
    assert!(
        second.next_page_token.is_empty(),
        "a post-snapshot item must not create another page"
    );

    let fresh = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect("fresh Agent snapshot");
    assert_sequences(&fresh.items, &[1, 2, 3, 4, 6]);
}

#[tokio::test]
async fn owner_can_read_after_archive_while_a_lab_peer_cannot_discover_the_agent() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 1,
            turn_id: None,
            turn_call_id: None,
            pending_request_id: None,
            source_event_id: None,
            role: "system",
            kind: "system_notice",
            payload: serde_json::json!({"content": "durable history"}),
            visible_to_ui: true,
        },
    )
    .await;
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

    let app = application(&pool);
    let owner = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect("owner historical read");
    assert_sequences(&owner.items, &[1]);
    let historical_agent = app
        .get_agent(&human(seed.owner_user_id), seed.agent_id)
        .await
        .expect("owner reloads the exact ended Agent");
    assert_eq!(historical_agent.id, seed.agent_id);
    assert_eq!(historical_agent.session_id, seed.session_id);

    let hidden = app
        .list_agent_items(
            &human(seed.peer_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect_err("a lab peer must not discover the owner's Agent");
    assert_eq!(
        hidden.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
    assert_eq!(hidden.failure.code, "not_found");
    let hidden_agent = app
        .get_agent(&human(seed.peer_user_id), seed.agent_id)
        .await
        .expect_err("a lab peer must not load the owner's ended Agent");
    assert_eq!(
        hidden_agent.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
}

#[tokio::test]
async fn lab_peer_reads_controller_agent_history_but_cannot_send_to_it() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE session_transcripts \
         SET controller_run_id = $2, controller_node_id = 'controller-node' \
         WHERE id = $1",
        seed.agent_id,
        Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .expect("mark controller Agent");
    insert_item(
        &pool,
        &seed,
        NewItem {
            id: Uuid::new_v4(),
            sequence: 1,
            turn_id: None,
            turn_call_id: None,
            pending_request_id: None,
            source_event_id: None,
            role: "assistant",
            kind: "assistant_text",
            payload: serde_json::json!({"text": "controller-visible history"}),
            visible_to_ui: true,
        },
    )
    .await;

    let app = application(&pool);
    let page = app
        .list_agent_items(
            &human(seed.peer_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect("lab peer reads controller Agent items");
    assert_sequences(&page.items, &[1]);
    let agent = app
        .get_agent(&human(seed.peer_user_id), seed.agent_id)
        .await
        .expect("lab peer reads exact controller Agent");
    assert_eq!(agent.id, seed.agent_id);

    let denied = app
        .send_message(
            &human(seed.peer_user_id),
            SendMessageCommand {
                agent_id: seed.agent_id,
                text: "must remain read-only".to_string(),
                attachments: Vec::new(),
                idempotency_key: format!("peer-controller-agent:send:{}", seed.agent_id),
            },
        )
        .await
        .expect_err("lab peer cannot send to controller Agent");
    assert_eq!(
        denied.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
}
