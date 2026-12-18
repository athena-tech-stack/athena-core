//! The directive read/claim store — the driver's queue half. Pending reads,
//! the causal claim transition, and completion.

use athena_core_control::{
    tool_result_projection, Failure, FailureKind, ToolResultProjectionInputs,
    SESSION_INTERRUPT_DIRECTIVE_KIND, SESSION_MANUAL_DIRECTIVE_KINDS,
    SESSION_SYSTEM_EVENT_DIRECTIVE_KIND,
};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    agent_completion::{self, Settlement},
    session_lifecycle, session_runtime_claims, StoreError,
};

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DirectiveRow {
    pub id: Uuid,
    pub transcript_id: Uuid,
    pub turn_owner_directive_id: Option<Uuid>,
    pub kind: String,
    pub status: String,
    pub coalescing_key: Option<String>,
    pub payload: Value,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, sqlx::FromRow)]
struct ClaimSourceEventRow {
    id: Uuid,
    kind: String,
    payload: Value,
}

/// Append the model-visible delivery for an ingress directive at the current
/// transcript boundary. The ingress item itself remains the immediate UI
/// projection; this second item is the exactly-once model delivery keyed by
/// its source event.
async fn materialize_directive_source_events(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    directive_kind: &str,
    directive_payload: &Value,
) -> Result<(), StoreError> {
    if !matches!(directive_kind, "user_message" | "system_event") {
        return Ok(());
    }

    let source_ids = cause_event_ids(directive_payload);
    if source_ids.is_empty() || (directive_kind == "user_message" && source_ids.len() != 1) {
        return Err(StoreError::Validation(
            if directive_kind == "user_message" {
                "user_message directive must reference exactly one source event".to_string()
            } else {
                "system_event directive must reference at least one source event".to_string()
            },
        ));
    }
    let source_events = sqlx::query_as!(
        ClaimSourceEventRow,
        "SELECT id, kind, payload FROM session_events \
         WHERE id = ANY($1) AND transcript_id = $2 ORDER BY seq ASC",
        &source_ids,
        transcript_id
    )
    .fetch_all(&mut **tx)
    .await?;
    if source_events.len() != source_ids.len()
        || (directive_kind == "user_message" && source_events[0].kind != "user_message")
    {
        return Err(StoreError::Validation(format!(
            "{directive_kind} directive source event is missing or invalid"
        )));
    }
    let first_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"value!\" FROM session_transcript_items \
         WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&mut **tx)
    .await?;
    for (offset, event) in source_events.into_iter().enumerate() {
        let item_seq = first_seq
            .checked_add(i32::try_from(offset).map_err(|_| {
                StoreError::Validation("system event delivery exceeds sequence range".to_string())
            })?)
            .ok_or_else(|| {
                StoreError::Validation("system event delivery exceeds sequence range".to_string())
            })?;
        sqlx::query!(
            "INSERT INTO session_transcript_items \
                 (id, session_id, transcript_id, seq, role, kind, payload, \
                  visible_to_ui, visible_to_model, source_event_id, created_at) \
             VALUES ($1, $2, $3, $4, 'user', $5, $6, false, true, $7, now()) \
             ON CONFLICT (transcript_id, source_event_id) \
                 WHERE visible_to_model AND source_event_id IS NOT NULL \
             DO NOTHING",
            Uuid::new_v4(),
            session_id,
            transcript_id,
            item_seq,
            event.kind,
            event.payload,
            event.id
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Stop commits through the same session/transcript lock as directive claims
/// and post-tool admission. Treat the fence as a typed lifecycle outcome, not
/// an ordinary conflict that a supervisor might terminalize as a failure.
async fn require_no_pending_interrupt(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<(), StoreError> {
    let interrupted: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_directives \
         WHERE transcript_id = $1 AND kind = 'interrupt' \
           AND status IN ('pending', 'processing')) AS \"value!\"",
        transcript_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if interrupted {
        return Err(StoreError::InterruptPending);
    }
    Ok(())
}

fn cause_event_ids(payload: &Value) -> Vec<Uuid> {
    payload
        .get("_routing")
        .and_then(|routing| routing.get("cause_event_ids"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter_map(|id| Uuid::parse_str(id).ok())
        .collect()
}

#[derive(Debug)]
pub(crate) struct LockedTranscriptDirective {
    pub turn_owner_directive_id: Option<Uuid>,
    pub kind: String,
    pub status: String,
    pub payload: Value,
}

/// Lock and revalidate a directive after its transcript lifecycle lock has
/// already been acquired. The schema's directive foreign key does not encode
/// transcript ownership for the other child references, so callers must not
/// treat an arbitrary directive UUID as belonging to their locked transcript.
pub(crate) async fn lock_directive_for_transcript(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
    directive_id: Uuid,
) -> Result<LockedTranscriptDirective, StoreError> {
    athena_core_control_service::query_as_checked!(
        (Option<Uuid>, String, String, Value),
        "SELECT turn_owner_directive_id, kind, status, payload FROM session_directives \
         WHERE id = $1 AND transcript_id = $2 FOR UPDATE",
        directive_id,
        transcript_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(
        |(turn_owner_directive_id, kind, status, payload)| LockedTranscriptDirective {
            turn_owner_directive_id,
            kind,
            status,
            payload,
        },
    )
    .ok_or(StoreError::NotFound {
        entity: "SessionDirective",
        id: directive_id,
    })
}

async fn resolve_directive_parent(
    tx: &mut Transaction<'_, Postgres>,
    directive_id: Uuid,
) -> Result<(Uuid, Uuid), StoreError> {
    athena_core_control_service::query_as_checked!(
        (Uuid, Uuid),
        "SELECT transcript.session_id, directive.transcript_id \
         FROM session_directives directive \
         JOIN session_transcripts transcript ON transcript.id = directive.transcript_id \
         WHERE directive.id = $1",
        directive_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionDirective",
        id: directive_id,
    })
}

/// Resolve the immutable directive parent without taking a child lock, then
/// acquire the canonical session -> transcript -> directive lock chain.
async fn lock_active_directive(
    tx: &mut Transaction<'_, Postgres>,
    directive_id: Uuid,
) -> Result<(Uuid, Uuid, LockedTranscriptDirective), StoreError> {
    let target = resolve_directive_parent(tx, directive_id).await?;
    agent_completion::lock_delivery_tx(tx, target.1).await?;
    session_lifecycle::lock_active_transcript_for_session(tx, target.0, target.1).await?;
    let directive = lock_directive_for_transcript(tx, target.1, directive_id).await?;
    Ok((target.0, target.1, directive))
}

/// Clear a stale active transcript status after changing directive state.
///
/// The caller already owns the active session -> transcript lifecycle lock.
/// A pending directive is queue state, not active execution: retain
/// `processing` or `waiting` only while a directive or turn still owns active
/// runtime work. Explicit terminal errors are written by `terminalize_with_notice`
/// and intentionally remain visible.
async fn reconcile_inactive_transcript_status(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<(), StoreError> {
    let has_active_work: bool = sqlx::query_scalar!(
        "SELECT (EXISTS ( \
             SELECT 1 FROM session_directives \
             WHERE transcript_id = $1 AND status = 'processing' \
         ) OR EXISTS ( \
             SELECT 1 FROM session_turns turn \
             JOIN session_directives source ON source.id = turn.source_directive_id \
             WHERE turn.transcript_id = $1 AND source.status = 'processing' \
               AND turn.phase IN ('model_running', 'scheduling', \
                                  'waiting_approval', 'waiting_session_question') \
         )) AS \"has_active_work!\"",
        transcript_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if has_active_work {
        return Ok(());
    }

    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'idle' \
         WHERE id = $1 AND status IN ('processing', 'waiting')",
        transcript_id
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[derive(Debug, sqlx::FromRow)]
pub struct PendingDirectiveCandidate {
    pub id: Uuid,
    pub kind: String,
}

/// The oldest pending item of each claimable kind, in global chronological order.
/// The pure planner needs only these candidates; payloads remain at claim admission.
pub async fn pending_directive_candidates(
    pool: &PgPool,
    transcript_id: Uuid,
) -> Result<Vec<PendingDirectiveCandidate>, StoreError> {
    let kinds = std::iter::once(SESSION_INTERRUPT_DIRECTIVE_KIND)
        .chain(SESSION_MANUAL_DIRECTIVE_KINDS.iter().copied())
        .chain(std::iter::once(SESSION_SYSTEM_EVENT_DIRECTIVE_KIND))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    Ok(sqlx::query_as!(
        PendingDirectiveCandidate,
        r#"
        SELECT candidate.id AS "id!", candidate.kind AS "kind!"
        FROM UNNEST($2::text[]) AS kinds(kind)
        CROSS JOIN LATERAL (
            SELECT id, kind, created_at, transcript_id
            FROM session_directives
            WHERE transcript_id = $1 AND status = 'pending' AND kind = kinds.kind
            ORDER BY created_at, id
            LIMIT 1
        ) candidate
        JOIN session_transcripts transcript ON transcript.id = candidate.transcript_id
        JOIN athena_sessions session ON session.id = transcript.session_id
        WHERE transcript.ended_at IS NULL AND session.archived_at IS NULL
          AND session.archive_operation_id IS NULL
          AND transcript.lifecycle_generation = session.lifecycle_generation
        ORDER BY candidate.created_at, candidate.id
        "#,
        transcript_id,
        &kinds,
    )
    .fetch_all(pool)
    .await?)
}

pub async fn directive_claim_context(
    pool: &PgPool,
    transcript_id: Uuid,
) -> Result<Option<String>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT transcript.status \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE transcript.id = $1 AND transcript.ended_at IS NULL \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL \
           AND transcript.lifecycle_generation = session.lifecycle_generation",
        transcript_id
    )
    .fetch_optional(pool)
    .await?)
}

/// Claim one directive and, for user input, append its model-visible delivery
/// at the current causal boundary in the same transaction. Returns false when
/// another claimer already won.
pub async fn claim_directive(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    primary_id: Uuid,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    let target = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid),
        "SELECT transcript.session_id, directive.transcript_id \
         FROM session_directives directive \
         JOIN session_transcripts transcript ON transcript.id = directive.transcript_id \
         WHERE directive.id = $1",
        primary_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((session_id, transcript_id)) = target else {
        return Ok(false);
    };

    // Canonical session mutation lock order: session, transcript, directives.
    // Recheck every predicate after the locks because the target lookup above
    // is deliberately non-locking.
    if let Err(error) =
        session_lifecycle::lock_active_transcript_for_session(&mut tx, session_id, transcript_id)
            .await
    {
        return match error {
            StoreError::NotFound { .. } => Ok(false),
            error => Err(error),
        };
    }
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;

    let primary = athena_core_control_service::query_as_checked!(
        (String, String, Value),
        "SELECT directive.kind, directive.status, directive.payload \
         FROM session_directives directive \
         WHERE directive.id = $1 AND directive.transcript_id = $2 \
         FOR UPDATE OF directive",
        primary_id,
        transcript_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((primary_kind, primary_status, primary_payload)) = primary else {
        return Ok(false);
    };
    if primary_status != "pending" {
        return Ok(false);
    }

    if primary_kind != "interrupt" {
        require_no_pending_interrupt(&mut tx, transcript_id).await?;
    }

    materialize_directive_source_events(
        &mut tx,
        session_id,
        transcript_id,
        &primary_kind,
        &primary_payload,
    )
    .await?;

    let claimed = sqlx::query!(
        "UPDATE session_directives \
         SET status = 'processing', started_at = now(), turn_owner_directive_id = id \
         WHERE id = $1 AND status = 'pending'",
        primary_id
    )
    .execute(&mut *tx)
    .await?;
    if claimed.rows_affected() != 1 {
        return Ok(false);
    }

    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'processing' \
         WHERE id = $1",
        transcript_id
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Admit eligible ingress that arrived while a tool frontier was running into
/// the next continuation sample. This is deliberately not a second directive
/// or provider-side continuation shape: the canonical transcript becomes the
/// tool results followed by exactly-once source-event deliveries, and the
/// current source directive continues to own the next model sample.
///
/// The session -> transcript -> source directive -> queued directives lock
/// chain makes the admission exact. A user message committed before this
/// transaction is included once; later ingress remains pending for the next
/// normal claim.
pub async fn admit_pending_ingress_after_tool_frontier(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    source_directive_id: Uuid,
) -> Result<usize, StoreError> {
    let mut tx = pool.begin().await?;
    let (session_id, transcript_id) =
        resolve_directive_parent(&mut tx, source_directive_id).await?;
    session_lifecycle::lock_active_transcript_for_session(&mut tx, session_id, transcript_id)
        .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    let source = lock_directive_for_transcript(&mut tx, transcript_id, source_directive_id).await?;
    if source.kind == "interrupt" || source.status != "processing" {
        return Err(StoreError::Conflict(
            "post-tool admission requires a processing non-interrupt directive".to_string(),
        ));
    }
    if source.turn_owner_directive_id != Some(source_directive_id) {
        return Err(StoreError::Internal(
            "processing source directive does not own its causal turn".to_string(),
        ));
    }
    require_no_pending_interrupt(&mut tx, transcript_id).await?;

    let pending = athena_core_control_service::query_as_checked!(
        (Uuid, String, Value),
        "SELECT directive.id, directive.kind, directive.payload FROM session_directives directive \
         LEFT JOIN session_events source \
           ON source.transcript_id = directive.transcript_id \
          AND source.id::text = directive.payload #>> '{_routing,cause_event_ids,0}' \
         WHERE directive.transcript_id = $1 \
           AND directive.kind IN ('user_message', 'system_event') \
           AND directive.status = 'pending' \
         ORDER BY source.seq ASC NULLS LAST, directive.created_at ASC, directive.id ASC \
         FOR UPDATE OF directive",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;

    for (directive_id, kind, payload) in &pending {
        materialize_directive_source_events(&mut tx, session_id, transcript_id, kind, payload)
            .await?;
        let completed = sqlx::query!(
            "UPDATE session_directives \
             SET status = 'processed', started_at = COALESCE(started_at, now()), \
                 completed_at = now(), turn_owner_directive_id = $3 \
             WHERE id = $1 AND transcript_id = $2 AND status = 'pending'",
            directive_id,
            transcript_id,
            source_directive_id,
        )
        .execute(&mut *tx)
        .await?;
        if completed.rows_affected() != 1 {
            return Err(StoreError::Conflict(
                "post-tool ingress changed while it was admitted".to_string(),
            ));
        }
    }

    tx.commit().await?;
    Ok(pending.len())
}

/// Complete the processing directive with its outcome.
pub async fn complete_directive(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    directive_id: Uuid,
    outcome: &str,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let (_, transcript_id, directive) = lock_active_directive(&mut tx, directive_id).await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    // A durable Stop owns every non-interrupt directive's terminal transition.
    // Check beneath the same lifecycle lock that serializes Stop, rather than
    // allowing a late success/failure write to make Stop unable to mark the
    // source directive interrupted.
    if !matches!(directive.status.as_str(), "pending" | "processing") {
        return Ok(());
    }
    if directive.kind != "interrupt" {
        require_no_pending_interrupt(&mut tx, transcript_id).await?;
    }
    let requeue = outcome == "pending";
    sqlx::query!(
        "UPDATE session_directives SET status = $2, \
             started_at = CASE WHEN $4 THEN NULL ELSE started_at END, \
             completed_at = CASE WHEN $4 THEN NULL ELSE now() END \
         WHERE id = $1 AND transcript_id = $3",
        directive_id,
        outcome,
        transcript_id,
        requeue
    )
    .execute(&mut *tx)
    .await?;
    if !requeue {
        agent_completion::deliver_tx(
            &mut tx,
            transcript_id,
            Settlement::Terminal {
                owner: directive_id,
                status: outcome,
                failure: None,
            },
        )
        .await?;
    }
    reconcile_inactive_transcript_status(&mut tx, transcript_id).await?;
    tx.commit().await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalNotice {
    pub transcript_id: Uuid,
    pub item_id: Uuid,
}

/// Append a durable model-visible system notice without changing directive or
/// turn state. Used when a terminal condition must remain visible in the agent.
pub async fn append_system_notice(
    pool: &PgPool,
    transcript_id: Uuid,
    directive_id: Option<Uuid>,
    message: &str,
) -> Result<TerminalNotice, StoreError> {
    let mut tx = pool.begin().await?;
    let session_id = session_lifecycle::lock_active_transcript(&mut tx, transcript_id).await?;
    if let Some(directive_id) = directive_id {
        lock_directive_for_transcript(&mut tx, transcript_id, directive_id).await?;
    }
    let item_id = super::session_agent_append::system_notice_tx(
        &mut tx,
        session_id,
        transcript_id,
        directive_id,
        message,
    )
    .await?;
    tx.commit().await?;
    Ok(TerminalNotice {
        transcript_id,
        item_id,
    })
}

/// Only a public failure can be shared with the assigning parent. Plain
/// notices remain local to the transcript.
pub enum DirectiveNotice<'a> {
    Message(&'a str),
    Failure(&'a Failure),
}

/// Atomically terminalize a claimed directive and materialize the user-facing
/// notice that explains why it was dropped. Active turn state is made
/// non-replayable in the same transaction so calls or requests are not left
/// stranded.
pub async fn terminalize_with_notice(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    directive_id: Uuid,
    directive_status: &str,
    transcript_status: &str,
    notice: DirectiveNotice<'_>,
) -> Result<Option<TerminalNotice>, StoreError> {
    let (message, failure) = match notice {
        DirectiveNotice::Message(text) => (text, None),
        DirectiveNotice::Failure(failure) => (failure.message.as_str(), Some(failure)),
    };
    let mut tx = pool.begin().await?;
    let (session_id, transcript_id) = resolve_directive_parent(&mut tx, directive_id).await?;
    agent_completion::lock_delivery_tx(&mut tx, transcript_id).await?;
    session_lifecycle::lock_active_transcript_for_session(&mut tx, session_id, transcript_id)
        .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    // Terminalization reaches across every active turn child. Lock the whole
    // parent chain before changing any of it so permission/call writers cannot
    // observe or persist a partially terminalized runtime graph.
    sqlx::query_scalar!(
        "SELECT id FROM session_turns WHERE transcript_id = $1 ORDER BY id FOR UPDATE",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;
    let directive = lock_directive_for_transcript(&mut tx, transcript_id, directive_id).await?;
    let current_status = directive.status;
    if !matches!(current_status.as_str(), "pending" | "processing") {
        tx.commit().await?;
        return Ok(None);
    }
    if directive.kind != "interrupt" {
        // This path writes both a terminal directive state and a visible error
        // notice. Stop must fence it before either can become durable.
        require_no_pending_interrupt(&mut tx, transcript_id).await?;
    }
    sqlx::query_scalar!(
        "SELECT call.id FROM session_turn_calls call \
         JOIN session_turns turn ON turn.id = call.turn_id \
         WHERE turn.transcript_id = $1 ORDER BY call.id FOR UPDATE OF call",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;
    sqlx::query_scalar!(
        "SELECT request.id FROM session_pending_requests request \
         JOIN session_turns turn ON turn.id = request.turn_id \
         WHERE turn.transcript_id = $1 ORDER BY request.id FOR UPDATE OF request",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;

    super::session_graph_cleanup::cancel_requests_tx(&mut tx, &[transcript_id]).await?;
    super::session_graph_cleanup::retire_turns_tx(
        &mut tx,
        &[transcript_id],
        super::session_graph_cleanup::Boundary::Terminal,
    )
    .await?;

    let item_id = super::session_agent_append::system_notice_tx(
        &mut tx,
        session_id,
        transcript_id,
        Some(directive_id),
        message,
    )
    .await?;
    sqlx::query!(
        "UPDATE session_directives \
         SET status = $2, completed_at = now() WHERE id = $1 AND transcript_id = $3",
        directive_id,
        directive_status,
        transcript_id
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = $2, context_generation = context_generation + 1 \
         WHERE id = $1",
        transcript_id,
        transcript_status
    )
    .execute(&mut *tx)
    .await?;
    agent_completion::deliver_tx(
        &mut tx,
        transcript_id,
        Settlement::Terminal {
            owner: directive_id,
            status: directive_status,
            failure,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(Some(TerminalNotice {
        transcript_id,
        item_id,
    }))
}

/// The kind of a directive — the driver handles interrupt directives rather than
/// dispatching them as model turns.
pub async fn directive_kind(
    pool: &PgPool,
    directive_id: Uuid,
) -> Result<Option<String>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT kind FROM session_directives WHERE id = $1",
        directive_id
    )
    .fetch_optional(pool)
    .await?)
}

/// Oldest committed Stop that still owns cancellation for this transcript.
pub async fn pending_interrupt_id(
    pool: &PgPool,
    transcript_id: Uuid,
) -> Result<Option<Uuid>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT id FROM session_directives \
         WHERE transcript_id = $1 AND kind = 'interrupt' \
           AND status IN ('pending', 'processing') \
         ORDER BY created_at ASC, id ASC LIMIT 1",
        transcript_id
    )
    .fetch_optional(pool)
    .await?)
}

/// Serialize external runtime assignment with Stop and source terminalization.
///
/// The transcript lifecycle lock is the admission boundary shared with
/// `interrupt_transcript`: an assignment may start only while its source still
/// owns processing and no committed interrupt is pending or being processed.
/// Callers release the lock before network dispatch; an interrupt committed
/// afterward is handled by the assigned-task cancellation path.
pub async fn runtime_assignment_allowed(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    source_directive_id: Uuid,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    session_lifecycle::lock_active_transcript(&mut tx, transcript_id).await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    let allowed: bool = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM session_directives source \
             WHERE source.id = $2 AND source.transcript_id = $1 \
               AND source.kind != 'interrupt' AND source.status = 'processing' \
               AND NOT EXISTS ( \
                   SELECT 1 FROM session_directives interrupt \
                   WHERE interrupt.transcript_id = source.transcript_id \
                     AND interrupt.kind = 'interrupt' \
                     AND interrupt.status IN ('pending', 'processing') \
               ) \
         ) AS \"value!\"",
        transcript_id,
        source_directive_id
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(allowed)
}

/// Materialize the externally ambiguous outcome of every running mutation as
/// the same durable result pair used by ordinary tool completion. Stop owns
/// this transition, so the call row, event, and transcript item commit in the
/// interrupt transaction and can never disagree.
async fn materialize_interrupted_mutation_results(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<(), StoreError> {
    let calls = sqlx::query!(
        "SELECT call.id, call.turn_id, turn.session_id, turn.source_directive_id, \
                call.tool_index, call.tool_use_id, call.tool_name, call.tool_input, \
                call.routing_facts, call.invocation_meta \
         FROM session_turn_calls call \
         JOIN session_turns turn ON turn.id = call.turn_id \
         WHERE turn.transcript_id = $1 AND call.state = 'running' \
           AND call.invocation_meta->>'mutation_tier' IN ('mutating', 'destructive') \
         ORDER BY turn.turn_index, call.tool_index, call.id",
        transcript_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    if calls.is_empty() {
        return Ok(());
    }

    let mut append = super::session_agent_append::AgentAppend::load(tx, transcript_id).await?;

    for call in calls {
        let output = json!({
            "failure": Failure::outcome_unknown(
                FailureKind::Unavailable,
                "tool_execution_outcome_unknown",
                "Tool execution was interrupted; the external side-effect outcome is unknown and Athena will not replay it automatically.",
            ),
            "tool_name": &call.tool_name,
        });
        let projection = tool_result_projection(ToolResultProjectionInputs {
            tool_index: call.tool_index,
            tool_use_id: call.tool_use_id.as_deref(),
            tool_name: &call.tool_name,
            tool_input: &call.tool_input,
            invocation_meta: &call.invocation_meta,
            routing_facts: &call.routing_facts,
            output: &output,
            is_error: true,
            status: "outcome_unknown",
        });
        let updated = sqlx::query!(
            "UPDATE session_turn_calls \
             SET state = 'failed', completed_at = COALESCE(completed_at, now()), result_block = $2 \
             WHERE id = $1 AND state = 'running'",
            call.id,
            &projection.result_block,
        )
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(StoreError::Conflict(
                "interrupted mutation lost its running call claim".to_string(),
            ));
        }

        append
            .tool_result(
                tx,
                super::session_agent_append::ToolResult {
                    session_id: call.session_id,
                    transcript_id,
                    directive_id: call.source_directive_id,
                    turn_id: call.turn_id,
                    call_id: call.id,
                    payload: &projection.item_payload,
                    origin: super::session_agent_append::ToolResultOrigin::Execution,
                },
            )
            .await?;
    }
    Ok(())
}

/// Handle a claimed interrupt directive by terminalizing the complete active
/// runtime graph under the canonical session -> transcript -> children lock.
/// Work queued after the interrupt remains eligible for a fresh causal turn.
pub async fn interrupt_transcript(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    interrupt_directive_id: Uuid,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let (_, locked_transcript_id, interrupt) =
        lock_active_directive(&mut tx, interrupt_directive_id).await?;
    if locked_transcript_id != transcript_id {
        return Err(StoreError::Validation(
            "interrupt directive does not belong to the requested transcript".to_string(),
        ));
    }
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    if interrupt.kind != "interrupt" {
        return Err(StoreError::Validation(
            "interrupt transition requires an interrupt directive".to_string(),
        ));
    }
    if interrupt.status == "processed" {
        tx.commit().await?;
        return Ok(());
    }
    if interrupt.status != "processing" {
        return Err(StoreError::Conflict(format!(
            "interrupt directive is {}, not processing",
            interrupt.status
        )));
    }
    let interrupt_created_at: chrono::DateTime<chrono::Utc> = sqlx::query_scalar!(
        "SELECT created_at FROM session_directives WHERE id = $1 AND transcript_id = $2",
        interrupt_directive_id,
        transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query_scalar!(
        "SELECT id FROM session_turns WHERE transcript_id = $1 ORDER BY id FOR UPDATE",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;
    sqlx::query_scalar!(
        "SELECT call.id FROM session_turn_calls call \
         JOIN session_turns turn ON turn.id = call.turn_id \
         WHERE turn.transcript_id = $1 ORDER BY call.id FOR UPDATE OF call",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;
    sqlx::query_scalar!(
        "SELECT request.id FROM session_pending_requests request \
         JOIN session_turns turn ON turn.id = request.turn_id \
         WHERE turn.transcript_id = $1 ORDER BY request.id FOR UPDATE OF request",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;

    super::session_graph_cleanup::cancel_requests_tx(&mut tx, &[transcript_id]).await?;
    materialize_interrupted_mutation_results(&mut tx, transcript_id).await?;
    super::session_graph_cleanup::retire_turns_tx(
        &mut tx,
        &[transcript_id],
        super::session_graph_cleanup::Boundary::Stop,
    )
    .await?;
    // Stop owns the active graph, not independent user work already waiting in
    // the queue. A pending user message remains a fresh causal turn after the
    // interrupted source settles; other pending control directives that
    // predate Stop still belong to the interrupted graph.
    sqlx::query!(
        "UPDATE session_directives SET status = 'interrupted', completed_at = now() \
         WHERE transcript_id = $1 AND id != $2 \
           AND status IN ('pending', 'processing') AND kind != 'interrupt' \
           AND (status = 'processing' \
                OR (kind != 'user_message' AND (created_at, id) <= ($3, $2)))",
        transcript_id,
        interrupt_directive_id,
        interrupt_created_at
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_directives SET status = 'processed', completed_at = now() \
         WHERE id = $1 AND transcript_id = $2",
        interrupt_directive_id,
        transcript_id
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = 'idle', context_generation = context_generation + 1 WHERE id = $1",
        transcript_id
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Requeue a processing directive (crash recovery: the driver restarts).
pub async fn requeue_processing(pool: &PgPool, transcript_id: Uuid) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    session_lifecycle::lock_active_transcript(&mut tx, transcript_id).await?;
    let result = sqlx::query!(
        "UPDATE session_directives SET status = 'pending', started_at = NULL \
         WHERE transcript_id = $1 AND status = 'processing'",
        transcript_id,
    )
    .execute(&mut *tx)
    .await?;
    reconcile_inactive_transcript_status(&mut tx, transcript_id).await?;
    tx.commit().await?;
    Ok(result.rows_affected())
}

/// Recover directives claimed by a process that exited before creating a
/// durable turn. A committed Stop wins under the transcript lifecycle lock and
/// is returned as `InterruptPending`; otherwise already-applied permission
/// responses are terminalized and other unstarted directives return to pending
/// for the claim owner.
pub async fn recover_unstarted_processing(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
) -> Result<Vec<Uuid>, StoreError> {
    let mut tx = pool.begin().await?;
    session_lifecycle::lock_active_transcript(&mut tx, transcript_id).await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    let interrupt_pending: bool = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM session_directives \
             WHERE transcript_id = $1 AND kind = 'interrupt' \
               AND status IN ('pending', 'processing') \
         ) AS \"value!\"",
        transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if interrupt_pending {
        return Err(StoreError::InterruptPending);
    }
    sqlx::query!(
        "UPDATE session_directives directive \
         SET status = 'processed', completed_at = COALESCE(directive.completed_at, now()) \
         WHERE directive.transcript_id = $1 AND directive.status = 'processing' \
           AND directive.kind = 'permission_response' \
           AND EXISTS ( \
               SELECT 1 FROM session_pending_requests request \
               JOIN session_turns turn ON turn.id = request.turn_id \
               WHERE turn.transcript_id = directive.transcript_id \
                 AND request.kind = 'permission_request' \
                 AND request.request_id = directive.payload->>'request_id' \
                 AND request.state = 'resolved' \
           )",
        transcript_id
    )
    .execute(&mut *tx)
    .await?;
    let requeued = sqlx::query_scalar!(
        "UPDATE session_directives directive \
         SET status = 'pending', started_at = NULL \
         WHERE directive.transcript_id = $1 AND directive.status = 'processing' \
         AND NOT EXISTS ( \
               SELECT 1 FROM session_turns turn \
               WHERE turn.source_directive_id = directive.id \
           ) \
         RETURNING directive.id",
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;
    reconcile_inactive_transcript_status(&mut tx, transcript_id).await?;
    tx.commit().await?;
    Ok(requeued)
}
