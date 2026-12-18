//! Shared append owner for durable tool results and system notices.
//! Callers hold the transcript lock and keep result admission/state changes in
//! the same transaction. The two ledgers retain independent sequence spaces.

use serde_json::Value;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

pub(super) enum ToolResultOrigin {
    Execution,
    PermissionDenial,
}

pub(super) struct ToolResult<'a> {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub directive_id: Option<Uuid>,
    pub turn_id: Uuid,
    pub call_id: Uuid,
    pub payload: &'a Value,
    pub origin: ToolResultOrigin,
}

pub(super) enum InteractionKind {
    PermissionRequest,
    SessionQuestion,
}

pub(super) struct Interaction<'a> {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub directive_id: Uuid,
    pub turn_id: Uuid,
    pub call_id: Uuid,
    pub request_id: Uuid,
    pub payload: &'a Value,
    pub kind: InteractionKind,
}

pub(super) struct AgentAppend {
    event_sequence: i32,
    item_sequence: i32,
}

impl AgentAppend {
    /// Requires the caller's session/transcript lifecycle lock. One cursor may
    /// append a batch without repeatedly scanning sequence indexes.
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        transcript_id: Uuid,
    ) -> Result<Self, StoreError> {
        let event_sequence = sqlx::query_scalar!(
            "SELECT COALESCE(MAX(seq), 0) AS \"value!\" FROM session_events WHERE transcript_id = $1",
            transcript_id
        ).fetch_one(&mut **tx).await?;
        let item_sequence = sqlx::query_scalar!(
            "SELECT COALESCE(MAX(seq), 0) AS \"value!\" FROM session_transcript_items WHERE transcript_id = $1",
            transcript_id
        ).fetch_one(&mut **tx).await?;
        Ok(Self {
            event_sequence,
            item_sequence,
        })
    }

    fn advance(&mut self) -> Result<(), StoreError> {
        self.event_sequence = self
            .event_sequence
            .checked_add(1)
            .ok_or_else(|| StoreError::Validation("Agent event sequence exhausted".to_string()))?;
        self.item_sequence = self
            .item_sequence
            .checked_add(1)
            .ok_or_else(|| StoreError::Validation("Agent item sequence exhausted".to_string()))?;
        Ok(())
    }

    pub async fn tool_result(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        result: ToolResult<'_>,
    ) -> Result<(), StoreError> {
        self.advance()?;
        let event_id = Uuid::new_v4();
        // Preserve the existing persisted roles. Provider projection owns their
        // interpretation; this consolidation does not change replay content.
        let role = match result.origin {
            ToolResultOrigin::Execution => "user",
            ToolResultOrigin::PermissionDenial => "tool",
        };
        sqlx::query!(
            "INSERT INTO session_events \
             (id, transcript_id, seq, kind, directive_id, turn_id, turn_call_id, payload, created_at) \
             VALUES ($1, $2, $3, 'tool_result', $4, $5, $6, $7, now())",
            event_id, result.transcript_id, self.event_sequence, result.directive_id,
            result.turn_id, result.call_id, result.payload
        ).execute(&mut **tx).await?;
        sqlx::query!(
            "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, turn_id, turn_call_id, source_event_id, \
              role, kind, payload, visible_to_ui, visible_to_model, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'tool_result', $9, true, true, now())",
            Uuid::new_v4(),
            result.session_id,
            result.transcript_id,
            self.item_sequence,
            result.turn_id,
            result.call_id,
            event_id,
            role,
            result.payload
        )
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
    pub async fn interaction(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        item: Interaction<'_>,
    ) -> Result<(), StoreError> {
        self.advance()?;
        let kind = match item.kind {
            InteractionKind::PermissionRequest => "permission_request",
            InteractionKind::SessionQuestion => "session_question",
        };
        let event_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO session_events \
             (id, transcript_id, seq, kind, directive_id, turn_id, turn_call_id, \
              pending_request_id, payload, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now())",
            event_id,
            item.transcript_id,
            self.event_sequence,
            kind,
            item.directive_id,
            item.turn_id,
            item.call_id,
            item.request_id,
            item.payload
        )
        .execute(&mut **tx)
        .await?;
        sqlx::query!(
            "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, turn_id, turn_call_id, pending_request_id, \
              source_event_id, role, kind, payload, visible_to_ui, visible_to_model, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'system', $9, $10, true, false, now())",
            Uuid::new_v4(),
            item.session_id,
            item.transcript_id,
            self.item_sequence,
            item.turn_id,
            item.call_id,
            item.request_id,
            event_id,
            kind,
            item.payload
        )
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
}

pub(super) async fn system_notice_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    directive_id: Option<Uuid>,
    message: &str,
) -> Result<Uuid, StoreError> {
    let mut cursor = AgentAppend::load(tx, transcript_id).await?;
    cursor.advance()?;
    let payload = serde_json::json!({"content": message});
    let event_id = Uuid::new_v4();
    let item_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_events \
         (id, transcript_id, seq, kind, directive_id, payload, created_at) \
         VALUES ($1, $2, $3, 'system_notice', $4, $5, now())",
        event_id,
        transcript_id,
        cursor.event_sequence,
        directive_id,
        &payload
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "INSERT INTO session_transcript_items \
         (id, session_id, transcript_id, seq, source_event_id, role, kind, payload, \
          visible_to_ui, visible_to_model, created_at) \
         VALUES ($1, $2, $3, $4, $5, 'system', 'system_notice', $6, true, true, now())",
        item_id,
        session_id,
        transcript_id,
        cursor.item_sequence,
        event_id,
        &payload
    )
    .execute(&mut **tx)
    .await?;
    Ok(item_id)
}
