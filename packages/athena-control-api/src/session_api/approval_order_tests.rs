//! Compare actual live, typed-wait, and historical approval projections.

use super::*;
use crate::session_api::TurnPendingRequest;

async fn live_pending(pool: &PgPool, seed: &Seed) -> Value {
    let payload = crate::sessions_read::session_state_payload_by_ids(
        &PgCoreControlStore::new(pool.clone()),
        seed.session_id,
        seed.agent_id,
    )
    .await
    .unwrap()
    .unwrap();
    let payload = athena_runtime_plane::session_stream_payload_value(&payload);
    payload["session"]["agent"]["activeRuntime"]["pendingRequest"]["approval"].clone()
}

async fn wait_pending(
    app: &SessionApplication,
    seed: &Seed,
    receipt_id: Uuid,
) -> super::super::AgentApprovalRequest {
    let turn = app
        .wait_for_turn(&human(seed.owner_user_id), receipt_id)
        .await
        .unwrap();
    let Some(TurnPendingRequest::Approval(approval)) = turn.pending_request else {
        panic!("typed wait must select the first pending approval");
    };
    approval
}

async fn history_positions(app: &SessionApplication, seed: &Seed) -> Vec<(Uuid, String, u32, u32)> {
    let page = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .unwrap();
    assert_committed_stream_matches_history(app.store.pool(), seed.agent_id, &page.items).await;
    page.items
        .into_iter()
        .filter_map(|item| {
            if let AgentItemContent::ApprovalRequest(approval) = item.content {
                let request = approval.interaction;
                assert_eq!(approval.call_state, "waiting_approval");
                Some((
                    approval.call_id,
                    request.request_id,
                    request.ordinal,
                    request.total,
                ))
            } else {
                None
            }
        })
        .collect()
}

#[tokio::test]
async fn approval_order_uses_tool_index_with_equal_timestamps_and_reversed_uuids() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = application(&pool);
    let receipt = app
        .send_message(
            &human(seed.owner_user_id),
            SendMessageCommand {
                agent_id: seed.agent_id,
                text: "approve calls".into(),
                attachments: vec![],
                idempotency_key: Uuid::new_v4().to_string(),
            },
        )
        .await
        .unwrap();
    sqlx::query!(
        "UPDATE session_directives SET status = 'processing', turn_owner_directive_id = id WHERE id = $1",
        receipt.id,
    ).execute(&pool).await.unwrap();
    let turn_id = insert_turn(&pool, &seed, Some(receipt.id), 0).await;
    sqlx::query!(
        "UPDATE session_turns SET phase = 'waiting_approval' WHERE id = $1",
        turn_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let base = Uuid::new_v4().as_u128() & !0xff;
    let mut ids = Vec::new();
    let mut request_ids = Vec::new();
    let mut calls = Vec::new();
    for index in 0..3 {
        let call_id = insert_turn_call(&pool, turn_id, index, "waiting_approval").await;
        calls.push(call_id);
        let id = Uuid::from_u128(base + (3 - index) as u128);
        let request_id = format!("approve-{index}-{id}");
        let phase = if index < 2 { 1 } else { 2 };
        let public = serde_json::json!({
            "request_id": request_id, "kind": "tool", "summary": "Approval",
            "reason": "Ask mode", "tool_name": "evaluate", "parameters": {"index": index}
        });
        sqlx::query!(
            "INSERT INTO session_pending_requests \
                 (id, request_id, turn_id, turn_call_id, approval_phase_index, kind, state, payload, created_at) \
             VALUES ($1, $2, $3, $4, $5, 'permission_request', 'pending', $6, '2026-09-23'::timestamptz)",
            id, request_id, turn_id, call_id, phase,
            serde_json::json!({"public_request": public}),
        ).execute(&pool).await.unwrap();
        insert_item(
            &pool,
            &seed,
            NewItem {
                id: Uuid::new_v4(),
                sequence: index + 2,
                turn_id: Some(turn_id),
                turn_call_id: Some(call_id),
                pending_request_id: Some(id),
                source_event_id: None,
                role: "system",
                kind: "permission_request",
                payload: public,
                visible_to_ui: true,
            },
        )
        .await;
        ids.push(id);
        request_ids.push(request_id);
    }
    assert!(ids[0] > ids[1] && ids[1] > ids[2]);
    let live = live_pending(&pool, &seed).await;
    assert_eq!(live["requestId"], request_ids[0]);
    assert_eq!(
        (live["ordinal"].as_u64(), live["total"].as_u64()),
        (Some(1), Some(2))
    );
    let wait = wait_pending(&app, &seed, receipt.id).await;
    assert_eq!(wait.request_id, request_ids[0]);
    assert_eq!((wait.ordinal, wait.total), (1, 3));
    let positions = vec![
        (calls[0], request_ids[0].clone(), 1, 2),
        (calls[1], request_ids[1].clone(), 2, 2),
        (calls[2], request_ids[2].clone(), 1, 1),
    ];
    assert_eq!(history_positions(&app, &seed).await, positions);

    for (id, state) in [(ids[0], "response_queued"), (ids[0], "resolved")] {
        sqlx::query!(
            "UPDATE session_pending_requests SET state = $2 WHERE id = $1",
            id,
            state
        )
        .execute(&pool)
        .await
        .unwrap();
        let live = live_pending(&pool, &seed).await;
        assert_eq!(live["requestId"], request_ids[1]);
        assert_eq!(
            live["total"],
            if state == "response_queued" { 2 } else { 1 }
        );
        assert_eq!(
            live["ordinal"],
            if state == "response_queued" { 2 } else { 1 }
        );
        let wait = wait_pending(&app, &seed, receipt.id).await;
        assert_eq!(wait.request_id, request_ids[1]);
        assert_eq!((wait.ordinal, wait.total), (1, 2));
        assert_eq!(history_positions(&app, &seed).await, positions);
    }
    sqlx::query!(
        "UPDATE session_pending_requests SET state = $2 WHERE id = $1",
        ids[1],
        "response_queued"
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        live_pending(&pool, &seed).await["requestId"],
        request_ids[1]
    );
    assert_eq!(
        wait_pending(&app, &seed, receipt.id).await.request_id,
        request_ids[2]
    );
    sqlx::query!(
        "UPDATE session_pending_requests SET state = $2 WHERE id = $1",
        ids[1],
        "resolved"
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        live_pending(&pool, &seed).await["requestId"],
        request_ids[2]
    );
    assert_eq!(history_positions(&app, &seed).await, positions);

    // Delegation has the owner's response rights only within its pinned Session.
    let scope = crate::session_api::test_support::mcp_grant(
        &pool,
        seed.owner_user_id,
        seed.lab_id,
        seed.session_id,
    )
    .await;
    let approve = crate::session_api::RespondToAgentRequestCommand {
        agent_id: seed.agent_id,
        request_id: request_ids[2].clone(),
        response: crate::session_api::AgentRequestResponse::Approve,
        idempotency_key: Uuid::new_v4().to_string(),
    };
    let mut other = scope.clone();
    other.session_id = Uuid::new_v4();
    assert!(app
        .respond_to_agent_request(&RunCaller::McpRepl(other), approve.clone())
        .await
        .is_err());
    let caller = RunCaller::McpRepl(scope);
    let receipt = app
        .respond_to_agent_request(&caller, approve.clone())
        .await
        .unwrap();
    assert_eq!(receipt.request_id, request_ids[2]);
    assert_eq!(
        app.respond_to_agent_request(&caller, approve)
            .await
            .unwrap()
            .id,
        receipt.id
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_agent_snapshot_keeps_metadata_and_runtime_in_one_committed_state() {
    use athena_core_control_service::store::session_live;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let turn_id = insert_turn(&pool, &seed, None, 0).await;
    let writer_pool = pool.clone();
    let agent_id = seed.agent_id;
    let writer = tokio::spawn(async move {
        for index in 0..100 {
            let active = index % 2 == 0;
            let mut tx = writer_pool.begin().await.unwrap();
            sqlx::query!(
                "UPDATE session_transcripts SET status = $2, pending_directive_count = $3 WHERE id = $1",
                agent_id, if active { "processing" } else { "idle" }, if active { 1 } else { 0 },
            ).execute(&mut *tx).await.unwrap();
            sqlx::query!(
                "UPDATE session_turns SET phase = $2 WHERE id = $1",
                turn_id,
                if active { "model_running" } else { "complete" },
            )
            .execute(&mut *tx)
            .await
            .unwrap();
            tx.commit().await.unwrap();
            tokio::task::yield_now().await;
        }
    });
    for _ in 0..100 {
        let snapshot = session_live::agent_snapshot(&pool, seed.session_id, seed.agent_id)
            .await
            .unwrap()
            .unwrap();
        let active = snapshot.runtime.is_some();
        assert_eq!(
            snapshot.transcript.status.as_deref() == Some("processing"),
            active
        );
        assert_eq!(
            snapshot.transcript.pending_directive_count,
            if active { 1 } else { 0 }
        );
        let private = session_live::session_snapshot(&pool, seed.session_id, seed.peer_user_id)
            .await
            .unwrap();
        assert!(private.transcripts.is_empty());
        assert!(private.runtime.is_none());
    }
    writer.await.unwrap();
}
