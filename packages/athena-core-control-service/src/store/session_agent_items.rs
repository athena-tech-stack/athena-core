//! Snapshot-consistent read projection over durable user-visible Agent items.
//!
//! `session_transcript_items` remains the single transcript store. This module
//! exposes only rows explicitly marked visible to the UI and retains their
//! immutable per-Agent sequence; it never reads raw session event history.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct VisibleAgentItemRow {
    pub id: Uuid,
    pub sequence: i32,
    pub turn_id: Option<Uuid>,
    pub turn_call_id: Option<Uuid>,
    pub pending_request_id: Option<Uuid>,
    pub receipt_id: Option<Uuid>,
    pub directive_id: Option<Uuid>,
    pub tool_call_state: Option<String>,
    pub request_state: Option<String>,
    pub sender_display_name: Option<String>,
    pub pending_ordinal: Option<i64>,
    pub pending_total: Option<i64>,
    pub kind: String,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentItemSnapshotFence {
    pub snapshot_sequence: i32,
    pub ui_visibility_generation: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VisibleAgentItemsPageQuery {
    pub agent_id: Uuid,
    pub scope: VisibleAgentItemScope,
    pub cursor_sequence: i32,
    pub snapshot_sequence: i32,
    pub snapshot_ui_visibility_generation: i64,
    pub latest: bool,
    pub limit: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VisibleAgentItemScope {
    Agent,
    /// Public history includes the turn's source message and interactions.
    CausalTurn(Uuid),
    /// Driver publication includes only newly committed rows of this turn.
    DirectTurn(Uuid),
    Item(Uuid),
}

pub async fn require_agent_turn_tx(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: Uuid,
    turn_id: Uuid,
) -> Result<(), StoreError> {
    let exists = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM session_turns \
             WHERE id = $1 AND transcript_id = $2 \
         ) AS \"value!\"",
        turn_id,
        agent_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if !exists {
        return Err(StoreError::NotFound {
            entity: "AgentTurn",
            id: turn_id,
        });
    }
    Ok(())
}

pub async fn agent_item_snapshot_fence_tx(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: Uuid,
) -> Result<AgentItemSnapshotFence, StoreError> {
    let row = sqlx::query!(
        "SELECT transcript.ui_visibility_generation, \
                (SELECT COALESCE(MAX(item.seq), 0) \
                 FROM session_transcript_items item \
                 WHERE item.transcript_id = transcript.id AND item.visible_to_ui) \
                    AS \"snapshot_sequence!\" \
         FROM session_transcripts transcript \
         WHERE transcript.id = $1",
        agent_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Agent",
        id: agent_id,
    })?;
    Ok(AgentItemSnapshotFence {
        snapshot_sequence: row.snapshot_sequence,
        ui_visibility_generation: row.ui_visibility_generation,
    })
}

/// Exclude unrealized terminal calls and their call-specific replay metadata
/// together. Other provider replay (such as reasoning) remains model-visible.
pub async fn hide_unrealized_tool_calls_from_model_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_ids: &[Uuid],
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        UPDATE session_transcript_items item SET visible_to_model = false
        FROM session_turn_calls call, session_turns turn
        WHERE call.turn_id = turn.id
          AND turn.transcript_id = ANY($1)
          AND item.turn_id = turn.id
          AND call.state IN ('abandoned', 'failed')
          AND NOT EXISTS (
              SELECT 1 FROM session_transcript_items result
              WHERE result.turn_call_id = call.id AND result.kind = 'tool_result'
          )
          AND (
              (item.kind = 'tool_call' AND item.turn_call_id = call.id)
              OR (
                  item.kind = 'model_provider_replay'
                  AND item.payload->>'adapter' = 'openai_chat_completions'
                  AND item.payload->'provider_payload'->>'type' = 'tool_call_extra_content'
                  AND item.payload->'provider_payload'->>'tool_call_id' = call.tool_use_id
              )
          )
        "#,
        transcript_ids,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// End UI visibility for unrealized abandoned tool calls.
///
/// Transcript rows are locked in deterministic order before selecting targets,
/// so every true-to-false transition receives exactly one later generation.
/// Rows born hidden retain a null end generation. Model visibility keeps its
/// existing terminalization behavior and is not otherwise coupled to the UI
/// snapshot fence.
pub async fn end_abandoned_tool_call_ui_visibility_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_ids: &[Uuid],
) -> Result<u64, StoreError> {
    if transcript_ids.is_empty() {
        return Ok(0);
    }
    sqlx::query_scalar!(
        "SELECT id FROM session_transcripts \
         WHERE id = ANY($1) ORDER BY id FOR UPDATE",
        transcript_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(sqlx::query!(
        r#"
        WITH targets AS MATERIALIZED (
            SELECT item.id, item.transcript_id
            FROM session_transcript_items item
            JOIN session_turn_calls call ON call.id = item.turn_call_id
            JOIN session_turns turn ON turn.id = call.turn_id
            WHERE turn.transcript_id = ANY($1)
              AND item.visible_to_ui
              AND call.state = 'abandoned'
              AND call.result_block IS NULL
              AND item.kind = 'tool_call'
        ),
        bumped AS (
            UPDATE session_transcripts transcript
            SET ui_visibility_generation = transcript.ui_visibility_generation + 1
            WHERE EXISTS (
                SELECT 1
                FROM targets target
                WHERE target.transcript_id = transcript.id
            )
            RETURNING transcript.id, transcript.ui_visibility_generation
        )
        UPDATE session_transcript_items item
        SET visible_to_ui = false,
            visible_to_model = false,
            ui_visibility_ended_generation = bumped.ui_visibility_generation
        FROM targets target
        JOIN bumped ON bumped.id = target.transcript_id
        WHERE item.id = target.id
        "#,
        transcript_ids,
    )
    .execute(&mut **tx)
    .await?
    .rows_affected())
}

/// Read one page through the first-page snapshot fence: its sequence high-water
/// and UI-visibility generation. Beginning pages move newer. Latest pages query
/// older rows but are reversed by the application owner before projection, so
/// every public page remains chronological.
///
/// A turn projection contains directly linked turn rows, interactions linked
/// through that turn's pending requests, and the one user-message occurrence
/// whose direct event receipt is the turn's durable source directive. It never
/// reconstructs causality from routing JSON or continuation ownership.
pub async fn list_visible_agent_items_tx(
    tx: &mut Transaction<'_, Postgres>,
    query: VisibleAgentItemsPageQuery,
) -> Result<Vec<VisibleAgentItemRow>, StoreError> {
    let turn_id = match query.scope {
        VisibleAgentItemScope::CausalTurn(id) | VisibleAgentItemScope::DirectTurn(id) => Some(id),
        _ => None,
    };
    let item_id = match query.scope {
        VisibleAgentItemScope::Item(id) => Some(id),
        _ => None,
    };
    let direct_turn = matches!(query.scope, VisibleAgentItemScope::DirectTurn(_));
    Ok(sqlx::query_as!(
        VisibleAgentItemRow,
        r#"
        WITH selected_turn AS (
            SELECT source_directive_id
            FROM session_turns
            WHERE id = $2 AND transcript_id = $1
        ),
        page AS MATERIALIZED (
            SELECT item.id, item.seq, item.pending_request_id
            FROM session_transcript_items item
            LEFT JOIN session_events source_event ON source_event.id = item.source_event_id
            LEFT JOIN session_pending_requests pending ON pending.id = item.pending_request_id
            WHERE item.transcript_id = $1
              AND ($8::uuid IS NULL OR item.id = $8)
              AND (NOT $9 OR item.turn_id = $2)
              AND (
                    (NOT $6 AND item.seq > $3)
                 OR ($6 AND item.seq <= $3)
              )
              AND item.seq <= $4
              AND (
                    item.visible_to_ui
                 OR item.ui_visibility_ended_generation > $5
              )
              AND (
                    $2::uuid IS NULL
                 OR item.turn_id = $2
                 OR pending.turn_id = $2
                 OR (
                        item.kind = 'user_message'
                    AND source_event.directive_id = (
                        SELECT source_directive_id FROM selected_turn
                    )
                 )
              )
            ORDER BY
              CASE WHEN $6 THEN item.seq END DESC,
              CASE WHEN NOT $6 THEN item.seq END ASC
            LIMIT $7
        ),
        page_request_groups AS (
            SELECT DISTINCT request.turn_id, request.kind,
                CASE WHEN request.kind = 'permission_request'
                     THEN COALESCE(request.approval_phase_index::text, 'missing')
                     ELSE request.id::text END AS group_key
            FROM page
            JOIN session_pending_requests request ON request.id = page.pending_request_id
        ),
        snapshot_pending_requests AS (
            SELECT request.id AS pending_request_id
            FROM session_pending_requests request
            JOIN page_request_groups selected ON selected.turn_id = request.turn_id
                AND selected.kind = request.kind
                AND selected.group_key = CASE WHEN request.kind = 'permission_request'
                    THEN COALESCE(request.approval_phase_index::text, 'missing') ELSE request.id::text END
            WHERE EXISTS (
                SELECT 1 FROM session_transcript_items item
                WHERE item.transcript_id = $1 AND item.pending_request_id = request.id
                  AND item.seq <= $4
                  AND (item.visible_to_ui OR item.ui_visibility_ended_generation > $5)
            )
        ),
        pending_positions AS (
            SELECT request.id, request.state,
                   row_number() OVER (
                       PARTITION BY request.turn_id,
                                    request.kind,
                                    CASE
                                      WHEN request.kind = 'permission_request'
                                        THEN COALESCE(
                                               request.approval_phase_index::text,
                                               'missing'
                                             )
                                      ELSE request.id::text
                                    END
                       ORDER BY call.tool_index
                   ) AS ordinal,
                   count(*) OVER (
                       PARTITION BY request.turn_id,
                                    request.kind,
                                    CASE
                                      WHEN request.kind = 'permission_request'
                                        THEN COALESCE(
                                               request.approval_phase_index::text,
                                               'missing'
                                             )
                                      ELSE request.id::text
                                    END
                   ) AS total
            FROM session_pending_requests request
            LEFT JOIN session_turn_calls call ON call.id = request.turn_call_id
                                             AND call.turn_id = request.turn_id
            JOIN snapshot_pending_requests snapshot_request
              ON snapshot_request.pending_request_id = request.id
        )
        SELECT item.id,
               item.seq AS "sequence!",
               item.turn_id,
               item.turn_call_id,
               item.pending_request_id,
               source_event.directive_id AS "receipt_id?",
               COALESCE(source_event.directive_id, turn.source_directive_id) AS "directive_id?",
               call.state AS "tool_call_state?",
               pending_position.state AS "request_state?",
               CASE
                 WHEN sender.id IS NULL THEN NULL
                 ELSE COALESCE(
                   NULLIF(sender.title, ''),
                   CASE
                     WHEN NULLIF(BTRIM(sender.starter_preview), '') IS NOT NULL
                      AND BTRIM(sender.starter_preview) <> 'Empty agent'
                     THEN sender.ordinal || '. ' || REGEXP_REPLACE(BTRIM(sender.starter_preview), '\s+', ' ', 'g')
                   END,
                   'Agent ' || sender.ordinal
                 )
               END AS "sender_display_name?",
               pending_position.ordinal AS "pending_ordinal?",
               pending_position.total AS "pending_total?",
               item.kind,
               item.payload,
               item.created_at
        FROM page
        JOIN session_transcript_items item ON item.id = page.id
        LEFT JOIN session_events source_event
          ON source_event.id = item.source_event_id
        LEFT JOIN session_turns turn ON turn.id = item.turn_id
        LEFT JOIN session_turn_calls call ON call.id = item.turn_call_id
        LEFT JOIN session_transcripts sender
          ON sender.id = (item.payload #>> '{sender,agent_id}')::uuid
         AND sender.session_id = (item.payload #>> '{sender,session_id}')::uuid
         AND item.kind = 'user_message'
        LEFT JOIN pending_positions pending_position
          ON pending_position.id = item.pending_request_id
        ORDER BY
          CASE WHEN $6 THEN item.seq END DESC,
          CASE WHEN NOT $6 THEN item.seq END ASC
        "#,
        query.agent_id,
        turn_id,
        query.cursor_sequence,
        query.snapshot_sequence,
        query.snapshot_ui_visibility_generation,
        query.latest,
        query.limit,
        item_id,
        direct_turn,
    )
    .fetch_all(&mut **tx)
    .await?)
}
