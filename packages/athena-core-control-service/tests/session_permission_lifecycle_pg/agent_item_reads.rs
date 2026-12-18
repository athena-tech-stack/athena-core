use super::*;
use athena_core_control_service::store::session_agent_items::{
    list_visible_agent_items_tx, VisibleAgentItemScope, VisibleAgentItemsPageQuery,
};
use std::str::FromStr;

#[tokio::test]
async fn agent_item_pages_preserve_whole_snapshot_groups_and_causal_scope() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let approval = seed_approval(&pool, &seed).await;
    let mut requests = vec![(approval.pending_request_id, approval.call_id)];
    for index in 1..8 {
        let call = Uuid::new_v4();
        let request = Uuid::new_v4();
        let phase = if index < 4 {
            Some(1)
        } else if index < 6 {
            Some(2)
        } else {
            None
        };
        let kind = if index < 6 {
            "permission_request"
        } else {
            "session_question"
        };
        sqlx::query!(
            "INSERT INTO session_turn_calls \
             (id, turn_id, tool_index, tool_name, tool_input, routing_facts, invocation_meta, \
              permission_decision, approval_phase_index, state) \
             SELECT $1, turn_id, $2, tool_name, tool_input, routing_facts, invocation_meta, \
                    permission_decision, $3, state FROM session_turn_calls WHERE id = $4",
            call,
            index,
            phase,
            approval.call_id,
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!(
            "INSERT INTO session_pending_requests \
             (id, request_id, turn_id, turn_call_id, approval_phase_index, kind, state, payload) \
             VALUES ($1, $2, $3, $4, $5, $6, 'open', '{}')",
            request,
            request.to_string(),
            approval.turn_id,
            call,
            phase,
            kind,
        )
        .execute(&pool)
        .await
        .unwrap();
        requests.push((request, call));
    }
    let source_event = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_events (id, transcript_id, seq, kind, directive_id, payload) \
         VALUES ($1, $2, 1, 'user_message', $3, '{}')",
        source_event,
        seed.transcript_id,
        approval.source_directive_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let source_item = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcript_items \
         (id, session_id, transcript_id, seq, source_event_id, role, kind, payload, visible_to_ui, visible_to_model) \
         VALUES ($1, $2, $3, 1, $4, 'user', 'user_message', '{}', true, true)",
        source_item, seed.session_id, seed.transcript_id, source_event,
    ).execute(&pool).await.unwrap();
    for (index, &(request, call)) in requests.iter().enumerate() {
        let sequence = index as i32 + 2;
        let kind = if index < 6 {
            "permission_request"
        } else {
            "session_question"
        };
        sqlx::query!(
            "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, turn_id, turn_call_id, pending_request_id, \
              role, kind, payload, visible_to_ui, visible_to_model, ui_visibility_ended_generation) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, 'assistant', $8, '{}', $9, false, $10)",
            Uuid::new_v4(), seed.session_id, seed.transcript_id, sequence, approval.turn_id,
            call, request, kind, index != 0, (index == 0).then_some(2_i64),
        ).execute(&pool).await.unwrap();
    }
    sqlx::query!(
        "INSERT INTO session_transcript_items \
         (id, session_id, transcript_id, seq, pending_request_id, role, kind, payload, visible_to_ui, visible_to_model) \
         VALUES ($1, $2, $3, 10, $4, 'user', 'permission_request_response', '{}', true, true)",
        Uuid::new_v4(), seed.session_id, seed.transcript_id, requests[1].0,
    ).execute(&pool).await.unwrap();
    let reads = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::postgres::PgConnectOptions::from_str(
                &std::env::var("ATHENA_TEST_DATABASE_URL").unwrap(),
            )
            .unwrap()
            .options([("plan_cache_mode", "force_generic_plan")]),
        )
        .await
        .unwrap();
    let mut tx = reads.begin().await.unwrap();
    let base = VisibleAgentItemsPageQuery {
        agent_id: seed.transcript_id,
        scope: VisibleAgentItemScope::Agent,
        cursor_sequence: 0,
        snapshot_sequence: 10,
        snapshot_ui_visibility_generation: 1,
        latest: false,
        limit: i64::MAX,
    };
    for (snapshot, generation, ordinal, total) in
        [(10, 1, 2, 4), (10, 2, 1, 3), (4, 1, 2, 3), (4, 2, 1, 2)]
    {
        for latest in [false, true] {
            let page = list_visible_agent_items_tx(
                &mut tx,
                VisibleAgentItemsPageQuery {
                    cursor_sequence: if latest { 3 } else { 2 },
                    snapshot_sequence: snapshot,
                    snapshot_ui_visibility_generation: generation,
                    latest,
                    limit: 1,
                    ..base
                },
            )
            .await
            .unwrap();
            assert_eq!(page.len(), 1);
            assert_eq!(page[0].sequence, 3);
            assert_eq!(page[0].pending_ordinal, Some(ordinal));
            assert_eq!(page[0].pending_total, Some(total));
        }
    }
    for (scope, sequences) in [
        (VisibleAgentItemScope::Agent, (1..=10).collect::<Vec<_>>()),
        (
            VisibleAgentItemScope::CausalTurn(approval.turn_id),
            (1..=10).collect(),
        ),
        (
            VisibleAgentItemScope::DirectTurn(approval.turn_id),
            (2..=9).collect(),
        ),
        (VisibleAgentItemScope::Item(source_item), vec![1]),
        (VisibleAgentItemScope::CausalTurn(Uuid::new_v4()), vec![]),
    ] {
        let page =
            list_visible_agent_items_tx(&mut tx, VisibleAgentItemsPageQuery { scope, ..base })
                .await
                .unwrap();
        assert_eq!(
            page.iter().map(|row| row.sequence).collect::<Vec<_>>(),
            sequences
        );
        for row in &page {
            if row.sequence == 1 {
                assert_eq!(row.receipt_id, Some(approval.source_directive_id));
                assert_eq!(row.directive_id, Some(approval.source_directive_id));
                assert_eq!(row.pending_total, None);
            } else if row.sequence <= 5 || row.sequence == 10 {
                assert_eq!(row.pending_total, Some(4));
            } else if row.sequence <= 7 {
                assert_eq!(row.pending_total, Some(2));
            } else {
                assert_eq!(row.pending_ordinal, Some(1));
                assert_eq!(row.pending_total, Some(1));
            }
        }
        let latest = list_visible_agent_items_tx(
            &mut tx,
            VisibleAgentItemsPageQuery {
                scope,
                cursor_sequence: 10,
                latest: true,
                ..base
            },
        )
        .await
        .unwrap();
        assert_eq!(latest.into_iter().rev().collect::<Vec<_>>(), page);
    }
    let mut paged = Vec::new();
    let mut cursor = 0;
    loop {
        let page = list_visible_agent_items_tx(
            &mut tx,
            VisibleAgentItemsPageQuery {
                cursor_sequence: cursor,
                limit: 3,
                ..base
            },
        )
        .await
        .unwrap();
        let Some(last) = page.last() else { break };
        cursor = last.sequence;
        paged.extend(page.into_iter().map(|row| row.sequence));
    }
    assert_eq!(paged, (1..=10).collect::<Vec<_>>());
    let foreign = list_visible_agent_items_tx(
        &mut tx,
        VisibleAgentItemsPageQuery {
            agent_id: Uuid::new_v4(),
            ..base
        },
    )
    .await
    .unwrap();
    assert!(foreign.is_empty());
    tx.commit().await.unwrap();
    reads.close().await;
}
