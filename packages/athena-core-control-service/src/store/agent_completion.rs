//! Deliver the outcome of an assignment on the parent's ordinary directive queue.
//! A folded message keeps its own receipt but follows its owning directive.

use athena_core_control::Failure;
use serde_json::json;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

/// Terminal writers may touch two Sessions. Acquire both before either
/// transcript, including when a sibling finishes concurrently with Stop.
pub(super) async fn lock_delivery_tx(
    tx: &mut Transaction<'_, Postgres>,
    child_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id IN (
            SELECT parent.session_id FROM session_transcripts child
            JOIN session_transcripts parent ON parent.id = child.parent_agent_id
            WHERE child.id = $1
            UNION ALL
            SELECT session_id FROM session_transcripts WHERE id = $1
        ) ORDER BY id FOR UPDATE",
        child_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    sqlx::query_scalar!(
        "SELECT parent.id FROM session_transcripts child
         JOIN session_transcripts parent ON parent.id = child.parent_agent_id
         WHERE child.id = $1 FOR UPDATE OF parent",
        child_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(())
}

pub(super) enum Settlement<'a> {
    Terminal {
        owner: Uuid,
        status: &'a str,
        failure: Option<&'a Failure>,
    },
    Stop,
}

/// Stop only delivers out of its selected subtree. The caller settles the
/// descendants' receipts without waking any of the stopped ancestors.
pub(super) async fn deliver_tx(
    tx: &mut Transaction<'_, Postgres>,
    child_id: Uuid,
    settlement: Settlement<'_>,
) -> Result<(), StoreError> {
    let (owner, status, failure) = match settlement {
        Settlement::Terminal {
            owner,
            status,
            failure,
        } => (
            Some(owner),
            match status {
                "completed" | "processed" => "completed",
                "failed" | "dropped" => "failed",
                "interrupted" => "interrupted",
                _ => return Err(StoreError::Internal("invalid assignment outcome".into())),
            },
            failure,
        ),
        Settlement::Stop => (None, "interrupted", None),
    };
    let assignments = sqlx::query!(
        r#"SELECT child.session_id, parent.id AS parent_id, receipt.id AS receipt_id
           FROM session_transcripts child
           JOIN session_transcripts parent ON parent.id = child.parent_agent_id
           JOIN session_directives receipt ON receipt.transcript_id = child.id
               AND receipt.submission_agent_id = parent.id
           LEFT JOIN session_directives cause ON cause.id = receipt.turn_owner_directive_id
           WHERE child.id = $1 AND parent.ended_at IS NULL
             AND receipt.kind = 'user_message'
             AND (COALESCE(receipt.turn_owner_directive_id, receipt.id) = $2
                  OR ($2 IS NULL AND COALESCE(cause.status, receipt.status) IN ('pending','processing')))
           ORDER BY receipt.created_at, receipt.id"#,
        child_id,
        owner
    ).fetch_all(&mut **tx).await?;
    for assignment in assignments {
        let result =
            super::session_receipts::message_receipt_turn_tx(tx, assignment.receipt_id).await?;
        let event_id = Uuid::new_v4();
        let directive_id = Uuid::new_v4();
        let mut event = json!({
            "agent_id": child_id, "session_id": assignment.session_id,
            "receipt_id": assignment.receipt_id, "outcome": status,
            "turn_id": result.turn_id,
            "final_text": result.final_text,
        });
        if let Some(failure) = failure {
            event["failure"] = json!(failure);
        }
        let payload = json!({
            "events": [{"event_id": event_id, "kind": "agent_completion", "payload": event}],
            "_routing": {"cause_event_ids": [event_id], "root_directive_id": directive_id},
        });
        let inserted = sqlx::query!(
            "INSERT INTO session_directives
                 (id, transcript_id, kind, status, completion_receipt_id, payload)
             VALUES ($1, $2, 'system_event', 'pending', $3, $4)
             ON CONFLICT (transcript_id, completion_receipt_id) WHERE completion_receipt_id IS NOT NULL
             DO NOTHING",
            directive_id, assignment.parent_id, assignment.receipt_id, payload
        ).execute(&mut **tx).await?;
        if inserted.rows_affected() == 0 {
            continue;
        }
        sqlx::query!(
            "INSERT INTO session_events (id, transcript_id, seq, kind, payload, directive_id)
             SELECT $1, $2, COALESCE(MAX(seq), 0) + 1, 'agent_completion', $3, $4
             FROM session_events WHERE transcript_id = $2",
            event_id,
            assignment.parent_id,
            event,
            directive_id
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Settle in-flight descendant assignments inside a stopped subtree as already
/// terminal (`status = 'interrupted'`) so delayed driver aborts hit the unique
/// completion index instead of waking stopped ancestors.
pub(super) async fn suppress_subtree_tx(
    tx: &mut Transaction<'_, Postgres>,
    descendant_ids: &[Uuid],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(), StoreError> {
    if descendant_ids.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        "INSERT INTO session_directives
             (id, transcript_id, kind, status, completion_receipt_id, payload, completed_at)
         SELECT gen_random_uuid(), parent.id, 'system_event', 'interrupted', receipt.id,
                '{\"suppressed_by_stop\":true}'::jsonb, $2
         FROM session_transcripts child
         JOIN session_transcripts parent ON parent.id = child.parent_agent_id
         JOIN session_directives receipt ON receipt.transcript_id = child.id
             AND receipt.submission_agent_id = parent.id
         LEFT JOIN session_directives cause ON cause.id = receipt.turn_owner_directive_id
         WHERE child.id = ANY($1)
           AND receipt.kind = 'user_message'
           AND COALESCE(cause.status, receipt.status) IN ('pending', 'processing')
         ON CONFLICT (transcript_id, completion_receipt_id) WHERE completion_receipt_id IS NOT NULL
         DO NOTHING",
        descendant_ids,
        now,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// A cell can acknowledge only this parent's own pending completions. The
/// durable wake remains the unique delivery record even after consumption.
pub(super) async fn acknowledge_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent: Uuid,
    receipts: &[Uuid],
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE session_directives SET status = 'processed', started_at = now(), completed_at = now()
         WHERE transcript_id = $1 AND completion_receipt_id = ANY($2)
           AND kind = 'system_event' AND status = 'pending'",
        parent, receipts,
    ).execute(&mut **tx).await?;
    Ok(())
}
