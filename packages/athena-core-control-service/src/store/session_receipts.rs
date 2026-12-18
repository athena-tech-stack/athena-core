//! Durable receipt-to-causal-turn projection.
//!
//! A submitted user-message directive may be folded into a turn already at a
//! tool frontier. `turn_owner_directive_id` is therefore the canonical causal
//! link; callers must never infer receipt completion from the Agent's current
//! idle status.

use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq)]
pub struct MessageReceiptTurnProjection {
    pub receipt_id: Uuid,
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub receipt_status: String,
    pub owner_directive_id: Option<Uuid>,
    pub owner_status: Option<String>,
    pub turn_id: Option<Uuid>,
    pub turn_phase: Option<String>,
    pub final_text: Option<String>,
    pub pending_request: Option<PendingTurnRequest>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingTurnRequest {
    pub request_id: String,
    pub kind: String,
    pub payload: Value,
    pub ordinal: i64,
    pub total: i64,
}

/// Live approval membership includes queued responses. Select the earliest
/// remaining phase, then its first actionable call in immutable tool order.
/// Typed waits and history use the same request projection and call ordering,
/// while retaining their own pending-only / snapshot membership.
pub(super) async fn active_approval_request_tx(
    tx: &mut Transaction<'_, Postgres>,
    turn_id: Uuid,
    states: &[String],
) -> Result<Option<(PendingTurnRequest, String)>, StoreError> {
    let row = sqlx::query!(
        r#"
        WITH positioned AS (
            SELECT request.request_id, request.kind, request.state, request.payload,
                   COALESCE(request.approval_phase_index, 0) AS phase_index,
                   row_number() OVER (
                       PARTITION BY COALESCE(request.approval_phase_index, 0)
                       ORDER BY call.tool_index
                   ) AS ordinal,
                   count(*) OVER (
                       PARTITION BY COALESCE(request.approval_phase_index, 0)
                   ) AS total
            FROM session_pending_requests request
            JOIN session_turn_calls call ON call.id = request.turn_call_id
                                       AND call.turn_id = request.turn_id
            WHERE request.turn_id = $1
              AND request.kind = 'permission_request' AND request.state = ANY($2)
        )
        SELECT request_id, kind, state, payload, ordinal AS "ordinal!", total AS "total!"
        FROM positioned
        WHERE phase_index = (SELECT MIN(phase_index) FROM positioned)
        ORDER BY (state = 'pending') DESC, ordinal
        LIMIT 1
        "#,
        turn_id,
        states,
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(|row| {
        (
            PendingTurnRequest {
                request_id: row.request_id,
                kind: row.kind,
                payload: row.payload,
                ordinal: row.ordinal,
                total: row.total,
            },
            row.state,
        )
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageReceiptGeometry {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
}

pub async fn message_receipt_geometry_tx(
    tx: &mut Transaction<'_, Postgres>,
    receipt_id: Uuid,
) -> Result<MessageReceiptGeometry, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT transcript.session_id,
               directive.transcript_id
        FROM session_directives directive
        JOIN session_transcripts transcript ON transcript.id = directive.transcript_id
        WHERE directive.id = $1
          AND directive.kind = 'user_message'
        "#,
        receipt_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "AgentMessageReceipt",
        id: receipt_id,
    })?;
    Ok(MessageReceiptGeometry {
        session_id: row.session_id,
        transcript_id: row.transcript_id,
    })
}

pub async fn message_receipt_turn(
    pool: &PgPool,
    receipt_id: Uuid,
) -> Result<MessageReceiptTurnProjection, StoreError> {
    let mut tx = pool.begin().await?;
    let projection = message_receipt_turn_tx(&mut tx, receipt_id).await?;
    tx.commit().await?;
    Ok(projection)
}

/// Return only wakes still owned by this parent. The daemon supplies receipt
/// identities, never the text or status used to consume a durable wake.
pub async fn pending_assignment_results(
    pool: &PgPool,
    parent: Uuid,
    receipts: &[Uuid],
) -> Result<Vec<Value>, StoreError> {
    Ok(sqlx::query_scalar!(
        r#"SELECT event.payload AS "payload!: Value"
           FROM session_directives wake
           JOIN session_events event ON event.directive_id = wake.id
               AND event.transcript_id = wake.transcript_id AND event.kind = 'agent_completion'
           WHERE wake.transcript_id = $1 AND wake.completion_receipt_id = ANY($2)
               AND wake.kind = 'system_event' AND wake.status = 'pending'
           ORDER BY event.seq"#,
        parent,
        receipts
    )
    .fetch_all(pool)
    .await?)
}

/// Project the receipt, causal owner, turn, and first pending request from one
/// PostgreSQL statement snapshot.
pub async fn message_receipt_turn_tx(
    tx: &mut Transaction<'_, Postgres>,
    receipt_id: Uuid,
) -> Result<MessageReceiptTurnProjection, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT transcript.session_id,
               directive.transcript_id,
               directive.status AS receipt_status,
               directive.turn_owner_directive_id AS "owner_directive_id?",
               CASE WHEN owner.status = 'processing' AND EXISTS (
                   SELECT 1 FROM session_directives fence
                   WHERE fence.transcript_id = directive.transcript_id
                     AND fence.kind = 'interrupt' AND fence.status IN ('pending', 'processing')
               ) THEN 'interrupted' ELSE owner.status END AS "owner_status?",
               turn.turn_id AS "turn_id?",
               turn.phase AS "turn_phase?",
               CASE WHEN COALESCE(owner.status, directive.status) IN ('completed', 'processed')
                    THEN (SELECT left(item.payload->>'text', 2048)
                          FROM session_transcript_items item
                          WHERE item.turn_id = turn.turn_id AND item.kind = 'assistant_text'
                            AND item.visible_to_ui
                          ORDER BY item.seq DESC LIMIT 1)
               END AS "final_text?",
               pending.request_id AS "pending_request_id?",
               pending.kind AS "pending_kind?",
               pending.payload AS "pending_payload?",
               pending.ordinal AS "pending_ordinal?",
               pending.total AS "pending_total?"
        FROM session_directives directive
        JOIN session_transcripts transcript ON transcript.id = directive.transcript_id
        LEFT JOIN session_directives owner
          ON owner.id = directive.turn_owner_directive_id
         AND owner.transcript_id = directive.transcript_id
        LEFT JOIN LATERAL (
            SELECT candidate.id AS turn_id,
                   candidate.phase
            FROM session_turns candidate
            WHERE candidate.transcript_id = directive.transcript_id
              AND candidate.source_directive_id = directive.turn_owner_directive_id
            ORDER BY candidate.turn_index DESC, candidate.id DESC
            LIMIT 1
        ) turn ON TRUE
        LEFT JOIN LATERAL (
            SELECT request.request_id,
                   request.kind,
                   request.payload,
                   row_number() OVER (
                       ORDER BY COALESCE(request.approval_phase_index, 2147483647),
                                call.tool_index,
                                CASE WHEN request.kind <> 'permission_request' THEN request.created_at END,
                                CASE WHEN request.kind <> 'permission_request' THEN request.id END
                   ) AS ordinal,
                   count(*) OVER () AS total
            FROM session_pending_requests request
            LEFT JOIN session_turn_calls call ON call.id = request.turn_call_id
                                             AND call.turn_id = request.turn_id
            WHERE request.turn_id = turn.turn_id
              AND request.state = 'pending'
            ORDER BY COALESCE(request.approval_phase_index, 2147483647),
                     call.tool_index,
                     CASE WHEN request.kind <> 'permission_request' THEN request.created_at END,
                     CASE WHEN request.kind <> 'permission_request' THEN request.id END
            LIMIT 1
        ) pending ON TRUE
        WHERE directive.id = $1
          AND directive.kind = 'user_message'
        "#,
        receipt_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "AgentMessageReceipt",
        id: receipt_id,
    })?;
    let pending_request = match (
        row.turn_phase.as_deref(),
        row.pending_request_id,
        row.pending_kind,
        row.pending_payload,
        row.pending_ordinal,
        row.pending_total,
    ) {
        (
            Some("waiting_approval" | "waiting_session_question"),
            Some(request_id),
            Some(kind),
            Some(payload),
            Some(ordinal),
            Some(total),
        ) => Some(PendingTurnRequest {
            request_id,
            kind,
            payload,
            ordinal,
            total,
        }),
        _ => None,
    };
    Ok(MessageReceiptTurnProjection {
        receipt_id,
        session_id: row.session_id,
        transcript_id: row.transcript_id,
        receipt_status: row.receipt_status,
        owner_directive_id: row.owner_directive_id,
        owner_status: row.owner_status,
        turn_id: row.turn_id,
        turn_phase: row.turn_phase,
        final_text: row.final_text,
        pending_request,
    })
}
