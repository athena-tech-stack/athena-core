//! Store-owned validation and locking for shared-session archival.

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    session_lifecycle::{
        ArchiveSessionError, SessionArchiveAttachmentOperation, SessionArchiveMaterializationIntent,
    },
    session_work, StoreError,
};

async fn has_open_external_child<'e>(
    executor: impl sqlx::Executor<'e, Database = Postgres>,
    session_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        r#"SELECT EXISTS(
           SELECT 1 FROM session_transcripts parent
           JOIN session_transcripts child ON child.parent_agent_id = parent.id
           WHERE parent.session_id = $1 AND child.session_id <> $1 AND child.ended_at IS NULL
        ) AS "dependent!""#,
        session_id
    )
    .fetch_one(executor)
    .await?)
}

/// Preview whether a shared session currently has any archival blocker.
/// Mirrors `lock_archive_plan` without mutating state so preview and execution
/// share one canonical blocker definition.
pub async fn session_can_archive_now(pool: &PgPool, session_id: Uuid) -> Result<bool, StoreError> {
    if has_open_external_child(pool, session_id).await?
        || session_work::session_has_active_agent_work(pool, session_id).await?
    {
        return Ok(false);
    }
    let has_other_blocker = sqlx::query_scalar!(
        "SELECT ( \
             EXISTS( \
                 SELECT 1 FROM session_process_sessions \
                 WHERE session_id = $1 \
                   AND state IN ('starting', 'running', 'outcome_unknown')) \
             OR EXISTS( \
                 SELECT 1 FROM session_attachment_mutation_claims \
                 WHERE session_id = $1 AND status = 'active' \
                   AND lease_expires_at > now()) \
             OR EXISTS( \
                 SELECT 1 FROM session_attachment_placement_intents intent \
                 JOIN session_attachments attachment ON attachment.id = intent.attachment_id \
                 WHERE attachment.session_id = $1 \
                   AND (intent.status = 'pending' OR \
                        (intent.status = 'dispatching' AND intent.lease_expires_at > now()))) \
         ) AS \"value!\"",
        session_id,
    )
    .fetch_one(pool)
    .await?;
    Ok(!has_other_blocker)
}

pub(super) struct LockedArchivePlan {
    pub(super) open_transcript_ids: Vec<Uuid>,
}

#[derive(sqlx::FromRow)]
struct LiveMutationRow {
    id: Uuid,
    operation_kind: String,
}

#[derive(sqlx::FromRow)]
struct MaterializationIntentRow {
    id: Uuid,
    status: String,
}

/// Lock and validate every attachment operation that can make archival
/// unsafe. Runs, canonical authoring contexts, and materialization bindings are
/// deliberately absent: session archival never owns or interrupts them.
pub(super) async fn lock_archive_plan(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
) -> Result<LockedArchivePlan, ArchiveSessionError> {
    if has_open_external_child(&mut **tx, session_id).await? {
        return Err(StoreError::Conflict(
            "Close child Agents in other Sessions before archiving".into(),
        )
        .into());
    }
    if session_work::session_has_active_agent_work_tx(tx, session_id).await? {
        return Err(ArchiveSessionError::ActiveAgentWork);
    }

    let attachment_ids = sqlx::query_scalar!(
        "SELECT id FROM session_attachments \
         WHERE session_id = $1 ORDER BY id FOR UPDATE",
        session_id
    )
    .fetch_all(&mut **tx)
    .await?;

    if super::session_process_sessions::session_has_active_process_tx(tx, session_id).await? {
        return Err(super::StoreError::Conflict(
            "terminate active process sessions before archiving the session".to_string(),
        )
        .into());
    }

    let live_mutations = sqlx::query_as!(
        LiveMutationRow,
        "SELECT id, operation_kind FROM session_attachment_mutation_claims \
         WHERE session_id = $1 AND status = 'active' AND lease_expires_at > now() \
         ORDER BY id FOR UPDATE",
        session_id
    )
    .fetch_all(&mut **tx)
    .await?;
    if !live_mutations.is_empty() {
        return Err(ArchiveSessionError::AttachmentOperations(
            live_mutations
                .into_iter()
                .map(|row| SessionArchiveAttachmentOperation {
                    claim_id: row.id,
                    operation_kind: row.operation_kind,
                })
                .collect(),
        ));
    }

    if !attachment_ids.is_empty() {
        // A dispatching intent is only live for its lease. Archive owns the
        // terminal recovery of an abandoned intent so a crashed API process
        // cannot leave the session permanently unarchivable.
        sqlx::query!(
            "UPDATE session_attachment_placement_intents \
             SET status = 'expired', lease_expires_at = NULL, \
                 completed_at = COALESCE(completed_at, now()), updated_at = now() \
             WHERE attachment_id = ANY($1) AND status = 'dispatching' \
               AND lease_expires_at <= now()",
            &attachment_ids
        )
        .execute(&mut **tx)
        .await?;

        let intents = sqlx::query_as!(
            MaterializationIntentRow,
            "SELECT id, status FROM session_attachment_placement_intents \
             WHERE attachment_id = ANY($1) \
               AND (status = 'pending' OR \
                    (status = 'dispatching' AND lease_expires_at > now())) \
             ORDER BY id FOR UPDATE",
            &attachment_ids
        )
        .fetch_all(&mut **tx)
        .await?;
        if !intents.is_empty() {
            return Err(ArchiveSessionError::MaterializationIntents(
                intents
                    .into_iter()
                    .map(|row| SessionArchiveMaterializationIntent {
                        intent_id: row.id,
                        status: row.status,
                    })
                    .collect(),
            ));
        }
    }

    let open_transcript_ids = sqlx::query_scalar!(
        "SELECT id FROM session_transcripts \
         WHERE session_id = $1 AND ended_at IS NULL \
         ORDER BY created_at ASC, id ASC FOR UPDATE",
        session_id
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(LockedArchivePlan {
        open_transcript_ids,
    })
}
