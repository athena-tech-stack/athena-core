//! Canonical durable predicate for private transcript work within a session.
//!
//! Callers that mutate a session must acquire the active session row lock
//! before using the transactional helpers. That lock serializes this read with
//! directive ingress and turn persistence, so a successful guard remains true
//! for the rest of the mutation transaction.

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

/// Read-only projection used by delete preview. The archive command always
/// repeats this check transactionally under the session lifecycle lock.
pub async fn session_has_active_agent_work(
    pool: &PgPool,
    session_id: Uuid,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM session_transcripts transcript \
         WHERE transcript.session_id = $1 AND transcript.ended_at IS NULL AND ( \
         transcript.status IN ('processing', 'waiting') OR EXISTS (SELECT 1 FROM session_directives directive \
         WHERE directive.transcript_id = transcript.id AND directive.status IN ('pending', 'processing')) \
         OR EXISTS (SELECT 1 FROM session_turns turn \
         JOIN session_directives source ON source.id = turn.source_directive_id \
         WHERE turn.transcript_id = transcript.id AND source.status = 'processing' \
         AND turn.phase IN ('model_running', 'scheduling', 'waiting_approval', \
         'waiting_session_question')))) AS \"active!\"",
        session_id,
    )
        .fetch_one(pool)
        .await
        .map_err(StoreError::from)
}

pub(crate) async fn session_has_active_agent_work_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM session_transcripts transcript \
         WHERE transcript.session_id = $1 AND transcript.ended_at IS NULL AND ( \
         transcript.status IN ('processing', 'waiting') OR EXISTS (SELECT 1 FROM session_directives directive \
         WHERE directive.transcript_id = transcript.id AND directive.status IN ('pending', 'processing')) \
         OR EXISTS (SELECT 1 FROM session_turns turn \
         JOIN session_directives source ON source.id = turn.source_directive_id \
         WHERE turn.transcript_id = transcript.id AND source.status = 'processing' \
         AND turn.phase IN ('model_running', 'scheduling', 'waiting_approval', \
         'waiting_session_question')))) AS \"active!\"",
        session_id,
    )
        .fetch_one(&mut **tx)
        .await
        .map_err(StoreError::from)
}

pub(crate) async fn session_user_has_active_agent_work_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM session_transcripts transcript \
         WHERE transcript.session_id = $1 AND transcript.user_id = $2 \
           AND transcript.ended_at IS NULL AND ( \
         transcript.status IN ('processing', 'waiting') OR EXISTS (SELECT 1 FROM session_directives directive \
         WHERE directive.transcript_id = transcript.id AND directive.status IN ('pending', 'processing')) \
         OR EXISTS (SELECT 1 FROM session_turns turn \
         JOIN session_directives source ON source.id = turn.source_directive_id \
         WHERE turn.transcript_id = transcript.id AND source.status = 'processing' \
         AND turn.phase IN ('model_running', 'scheduling', 'waiting_approval', \
         'waiting_session_question')))) AS \"active!\"",
        session_id,
        user_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(StoreError::from)
}

pub(crate) async fn transcript_has_active_agent_work_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM session_transcripts transcript \
             WHERE transcript.id = $1 AND transcript.ended_at IS NULL \
               AND ( \
                 transcript.status IN ('processing', 'waiting') \
                 OR EXISTS ( \
                     SELECT 1 FROM session_directives directive \
                     WHERE directive.transcript_id = transcript.id \
                       AND directive.status IN ('pending', 'processing') \
                 ) \
                 OR EXISTS ( \
                     SELECT 1 FROM session_turns turn \
                     JOIN session_directives source ON source.id = turn.source_directive_id \
                     WHERE turn.transcript_id = transcript.id \
                       AND source.status = 'processing' \
                       AND turn.phase IN ( \
                           'model_running', 'scheduling', 'waiting_approval', \
                           'waiting_session_question' \
                       ) \
                 ) \
               ) \
         ) AS \"value!\"",
        transcript_id
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(StoreError::from)
}

/// Whether one transcript currently owns an interruptible runtime graph.
///
/// A pending user message is durable queue state for a future causal turn, not
/// active execution. Stop must leave that independent submission eligible for
/// its normal claim instead of inserting an interrupt that cannot cancel it.
pub(crate) async fn transcript_has_interruptible_work_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM session_transcripts transcript \
             WHERE transcript.id = $1 AND transcript.ended_at IS NULL \
               AND ( \
                 transcript.status IN ('processing', 'waiting') \
                 OR EXISTS ( \
                     SELECT 1 FROM session_directives directive \
                     WHERE directive.transcript_id = transcript.id \
                       AND directive.status = 'processing' \
                 ) \
                 OR EXISTS ( \
                     SELECT 1 FROM session_turns turn \
                     JOIN session_directives source ON source.id = turn.source_directive_id \
                     WHERE turn.transcript_id = transcript.id \
                       AND source.status = 'processing' \
                       AND turn.phase IN ( \
                           'model_running', 'scheduling', 'waiting_approval', \
                           'waiting_session_question' \
                       ) \
                 ) \
               ) \
         ) AS \"value!\"",
        transcript_id
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(StoreError::from)
}
