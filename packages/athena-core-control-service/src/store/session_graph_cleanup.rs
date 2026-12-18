//! Transaction-local cleanup of an already locked Agent runtime graph.
//! Admission, lock ordering, directive disposition and lifecycle fences remain
//! with the owning command. Stop materializes uncertain mutations before retire.

use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::{session_agent_items, StoreError};

#[derive(Clone, Copy)]
pub(super) enum Boundary {
    Stop,
    Terminal,
}

pub(super) async fn cancel_requests_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_ids: &[Uuid],
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE session_pending_requests request \
         SET state = 'cancelled', resolved_at = COALESCE(request.resolved_at, now()) \
         FROM session_turns turn \
         WHERE request.turn_id = turn.id AND turn.transcript_id = ANY($1) \
           AND request.state IN ('pending', 'response_queued')",
        transcript_ids
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(super) async fn retire_turns_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_ids: &[Uuid],
    boundary: Boundary,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE session_turn_calls call \
         SET state = 'abandoned', completed_at = COALESCE(call.completed_at, now()) \
         FROM session_turns turn \
         WHERE call.turn_id = turn.id AND turn.transcript_id = ANY($1) \
           AND call.state IN ('planned', 'ready', 'running', 'waiting_approval')",
        transcript_ids
    )
    .execute(&mut **tx)
    .await?;
    session_agent_items::hide_unrealized_tool_calls_from_model_tx(tx, transcript_ids).await?;
    if matches!(boundary, Boundary::Terminal) {
        session_agent_items::end_abandoned_tool_call_ui_visibility_tx(tx, transcript_ids).await?;
    }
    // Stop invalidates only the active continuation. Hard terminal boundaries
    // also discard earlier provider continuations, exactly as before.
    sqlx::query!(
        "UPDATE session_turns \
         SET phase = 'complete', completed_at = COALESCE(completed_at, now()), \
             provider_state_after = CASE WHEN $2 THEN NULL ELSE provider_state_after END \
         WHERE transcript_id = ANY($1) \
           AND phase IN ('model_running', 'scheduling', 'waiting_approval', 'waiting_session_question')",
        transcript_ids,
        matches!(boundary, Boundary::Stop)
    )
    .execute(&mut **tx)
    .await?;
    if matches!(boundary, Boundary::Terminal) {
        sqlx::query!(
            "UPDATE session_turns SET provider_state_after = NULL WHERE transcript_id = ANY($1)",
            transcript_ids
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}
