//! Session directive ingress. A user message becomes its event row,
//! transcript item, and pending directive in one transaction. This module owns
//! sequencing, the routing envelope, starter-preview policy, and ingress
//! status decisions.

use chrono::{Duration, DurationRound, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use athena_core_control::{
    validate_and_project_session_question_response, validate_stored_session_question,
    SessionQuestionAnswers, StoredSessionQuestionPayload,
};

use super::{
    authorization::AuthorizationService,
    session_api_authority::{self, SessionApiPrincipal},
    session_idempotency::{self, LedgerIdentity},
    session_work, StoreError,
};

pub const EMPTY_SESSION_TRANSCRIPT_PREVIEW: &str = "Empty agent";
const PREVIEW_MAX_CHARS: usize = 96;

/// Collapse whitespace, return `None` for empty text, and truncate with an
/// ellipsis past 96 characters.
pub(super) fn compact_starter_preview(value: &str) -> Option<String> {
    let compacted = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if compacted.is_empty() {
        return None;
    }
    if compacted.chars().count() <= PREVIEW_MAX_CHARS {
        return Some(compacted);
    }
    let truncated: String = compacted.chars().take(PREVIEW_MAX_CHARS - 3).collect();
    Some(format!("{}...", truncated.trim_end()))
}

#[derive(Debug, Clone)]
pub struct IngestUserMessage {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub principal: SessionApiPrincipal,
    pub idempotency_key: String,
    pub request_digest: String,
    pub content: String,
    /// Resource selectors or explicit content; admission owns display metadata.
    pub attachments: Vec<athena_proto::session::v1::MessageAttachmentInput>,
}

/// Durable audit origin for one externally submitted Agent message.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MessageSubmissionOrigin {
    Human {
        principal_user_id: Uuid,
    },
    ManagedAgent {
        principal_user_id: Uuid,
        agent_id: Uuid,
        session_id: Uuid,
    },
    Action {
        principal_user_id: Uuid,
        run_id: Uuid,
        node_id: String,
        execution_attempt_id: Uuid,
    },
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct IngestUserMessageOutcome {
    pub event_id: Uuid,
    pub event_seq: i32,
    pub transcript_item_id: Uuid,
    pub transcript_item_seq: i32,
    pub directive_id: Uuid,
    pub accepted_at: chrono::DateTime<Utc>,
    pub idempotent_replay: bool,
    pub next_transcript_status: Option<String>,
    pub starter_preview_set: Option<String>,
    pub submission_origin: Option<MessageSubmissionOrigin>,
}

pub async fn ingest_user_message(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: IngestUserMessage,
) -> Result<IngestUserMessageOutcome, StoreError> {
    let now = Utc::now()
        .duration_trunc(Duration::microseconds(1))
        .map_err(|error| StoreError::Internal(format!("timestamp truncation failed: {error}")))?;
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_agent_send_tx(
        &mut tx,
        authorization,
        &command.principal,
        command.transcript_id,
    )
    .await?;
    if authorized.session_id != command.session_id {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: command.transcript_id,
        });
    }
    let submission_origin = message_submission_origin(&command.principal, &authorized)?;
    let command_scope = message_command_scope(command.transcript_id, &submission_origin);
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: "send_agent_message",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(mut replay) =
        session_idempotency::lock_and_replay_tx::<IngestUserMessageOutcome>(&mut tx, &ledger)
            .await?
    {
        replay.idempotent_replay = true;
        tx.commit().await?;
        return Ok(replay);
    }
    session_api_authority::require_active_agent_tx(&mut tx, &authorized).await?;
    let transcript = sqlx::query!(
        "SELECT status, starter_preview, ended_at FROM session_transcripts \
         WHERE id = $1 AND session_id = $2 FOR UPDATE",
        command.transcript_id,
        command.session_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(transcript) = transcript else {
        return Err(StoreError::NotFound {
            entity: "SessionTranscript",
            id: command.transcript_id,
        });
    };
    let current_status = transcript.status;
    let starter_preview = transcript.starter_preview;
    if command.content.trim().is_empty() && command.attachments.is_empty() {
        return Err(StoreError::Validation(
            "message content cannot be empty".to_string(),
        ));
    }
    let content = command.content;
    let attachments = super::message_attachments::project_message_attachments_tx(
        &mut tx,
        &authorized,
        &command.attachments,
    )
    .await?;
    super::message_attachments::validate_message_size(&content, &attachments)?;

    // Preserve the caller's exact operation identity on the durable message
    // occurrence. A client that loses the acceptance response can then
    // reconcile its optimistic message from history or live delivery without
    // comparing user-authored content.
    let mut payload = serde_json::json!({
        "content": content,
        "idempotency_key": command.idempotency_key,
    });
    if !attachments.is_empty() {
        payload["attachments"] = serde_json::Value::Array(attachments);
    }

    if let MessageSubmissionOrigin::ManagedAgent {
        agent_id,
        session_id,
        ..
    } = &submission_origin
    {
        payload["sender"] = serde_json::json!({"agent_id": agent_id, "session_id": session_id});
    }

    // Event row: per-transcript seq = max+1.
    let event_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"seq!\" FROM session_events WHERE transcript_id = $1",
        command.transcript_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    let directive_id = Uuid::new_v4();
    let event_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_events (id, transcript_id, seq, kind, payload, created_at) \
         VALUES ($1, $2, $3, 'user_message', $4, $5)",
        event_id,
        command.transcript_id,
        event_seq,
        &payload,
        now,
    )
    .execute(&mut *tx)
    .await?;

    // The ingress item is an immediate UI projection only. The matching
    // model-visible item is appended atomically when this directive is
    // claimed, after any older in-flight response/tool boundary has committed.
    let item_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"seq!\" FROM session_transcript_items \
         WHERE transcript_id = $1",
        command.transcript_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    let item_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, role, kind, payload, \
              visible_to_ui, visible_to_model, source_event_id, created_at) \
         VALUES ($1, $2, $3, $4, 'user', 'user_message', $5, true, false, $6, $7)",
        item_id,
        command.session_id,
        command.transcript_id,
        item_seq,
        &payload,
        event_id,
        now
    )
    .execute(&mut *tx)
    .await?;

    // Directive: pending user_message with the routing envelope
    // (_payload_with_routing over an empty payload).
    let directive_payload = serde_json::json!({
        "_routing": {
            "cause_event_ids": [event_id.to_string()],
            "parent_directive_id": serde_json::Value::Null,
            "root_directive_id": serde_json::Value::Null,
        }
    });
    let (
        submission_origin_kind,
        effective_principal_user_id,
        submission_run_id,
        submission_node_id,
        submission_execution_attempt_id,
        submission_agent_id,
        submission_session_id,
    ) = match &submission_origin {
        MessageSubmissionOrigin::Human { principal_user_id } => {
            ("human", *principal_user_id, None, None, None, None, None)
        }
        MessageSubmissionOrigin::Action {
            principal_user_id,
            run_id,
            node_id,
            execution_attempt_id,
        } => (
            "action",
            *principal_user_id,
            Some(*run_id),
            Some(node_id.as_str()),
            Some(*execution_attempt_id),
            None,
            None,
        ),
        MessageSubmissionOrigin::ManagedAgent {
            principal_user_id,
            agent_id,
            session_id,
        } => (
            "managed_agent",
            *principal_user_id,
            None,
            None,
            None,
            Some(*agent_id),
            Some(*session_id),
        ),
    };
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, effective_principal_user_id, submission_origin_kind, \
              submission_run_id, submission_node_id, submission_execution_attempt_id, \
              kind, status, payload, created_at, submission_agent_id, submission_session_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'user_message', 'pending', $8, $9, $10, $11)",
        directive_id,
        command.transcript_id,
        effective_principal_user_id,
        submission_origin_kind,
        submission_run_id,
        submission_node_id,
        submission_execution_attempt_id,
        &directive_payload,
        now,
        submission_agent_id,
        submission_session_id,
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_events SET directive_id = $2 \
         WHERE id = $1 AND transcript_id = $3",
        event_id,
        directive_id,
        command.transcript_id,
    )
    .execute(&mut *tx)
    .await?;

    // Session activity touch (append_event's side effect).
    sqlx::query!(
        "UPDATE athena_sessions SET last_activity = $2 WHERE id = $1",
        command.session_id,
        now,
    )
    .execute(&mut *tx)
    .await?;

    // Starter preview only replaces the empty sentinel.
    let mut starter_preview_set = None;
    if starter_preview == EMPTY_SESSION_TRANSCRIPT_PREVIEW {
        if let Some(preview) = compact_starter_preview(&content) {
            sqlx::query!(
                "UPDATE session_transcripts SET starter_preview = $2 WHERE id = $1",
                command.transcript_id,
                &preview,
            )
            .execute(&mut *tx)
            .await?;
            starter_preview_set = Some(preview);
        }
    }

    // Ingress status decision (the runtime-plane rule, inlined durable-side):
    // processing/waiting preserve; anything else resets to idle.
    let next_transcript_status = if matches!(current_status.as_str(), "processing" | "waiting") {
        None
    } else {
        Some("idle".to_string())
    };
    // Directive inserts project the pending count through the database-owned
    // transcript projection trigger. This command owns only the explicit
    // lifecycle status decision.
    sqlx::query!(
        "UPDATE session_transcripts SET status = COALESCE($2, status) WHERE id = $1",
        command.transcript_id,
        next_transcript_status.as_deref()
    )
    .execute(&mut *tx)
    .await?;

    let outcome = IngestUserMessageOutcome {
        event_id,
        event_seq,
        transcript_item_id: item_id,
        transcript_item_seq: item_seq,
        directive_id,
        accepted_at: now,
        idempotent_replay: false,
        next_transcript_status,
        starter_preview_set,
        submission_origin: Some(submission_origin),
    };
    session_idempotency::record_tx(&mut tx, &ledger, &outcome).await?;
    tx.commit().await?;
    Ok(outcome)
}

// ---------------------------------------------------------------------------
// Manual responses (question answers / approvals) and interrupts.
// ---------------------------------------------------------------------------

pub const MANUAL_RESPONSE_REQUEST_NOT_FOUND: &str = "pending request not found";
pub const MANUAL_RESPONSE_ALREADY_ANSWERED: &str = "pending request has already been answered";

/// The only manual-response variants admitted by the durable session engine.
/// Callers provide intent; this module derives every event, transcript, and
/// directive payload while holding the pending-request lock.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields, tag = "kind", rename_all = "snake_case")]
pub enum SessionManualResponse {
    SessionQuestion {
        request_id: String,
        answers: SessionQuestionAnswers,
    },
    PermissionRequest {
        request_id: String,
        approved: bool,
    },
}

impl SessionManualResponse {
    fn request_id(&self) -> &str {
        match self {
            Self::SessionQuestion { request_id, .. }
            | Self::PermissionRequest { request_id, .. } => request_id,
        }
    }

    fn pending_request_kind(&self) -> &'static str {
        match self {
            Self::SessionQuestion { .. } => "session_question",
            Self::PermissionRequest { .. } => "permission_request",
        }
    }
}

#[derive(Debug, Clone)]
pub struct IngestManualResponse {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub principal: SessionApiPrincipal,
    pub idempotency_key: String,
    pub request_digest: String,
    pub response: SessionManualResponse,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct IngestManualResponseOutcome {
    pub pending_request_id: Uuid,
    pub event_id: Uuid,
    pub transcript_item_id: Uuid,
    pub directive_id: Uuid,
    pub accepted_at: chrono::DateTime<Utc>,
    pub idempotent_replay: bool,
    pub next_transcript_status: Option<String>,
}

struct ManualResponseProjection {
    pending_response_payload: serde_json::Value,
    event_payload: serde_json::Value,
    transcript_payload: serde_json::Value,
    directive_kind: &'static str,
    directive_payload: serde_json::Value,
    item_visible_to_model: bool,
    resolves_question: bool,
}

pub async fn ingest_manual_response(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: IngestManualResponse,
) -> Result<IngestManualResponseOutcome, StoreError> {
    if !matches!(
        command.principal,
        SessionApiPrincipal::Human { .. } | SessionApiPrincipal::McpRepl(_)
    ) {
        return Err(StoreError::Forbidden(
            "Only the human owner can respond to Agent requests".to_string(),
        ));
    };
    let now = Utc::now()
        .duration_trunc(Duration::microseconds(1))
        .map_err(|error| StoreError::Internal(format!("timestamp truncation failed: {error}")))?;
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_agent_mutation_tx(
        &mut tx,
        authorization,
        &command.principal,
        command.transcript_id,
    )
    .await?;
    if authorized.session_id != command.session_id {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: command.transcript_id,
        });
    }
    let command_scope = format!(
        "{}:{}:human",
        command.transcript_id, authorized.authority.principal_user_id
    );
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: "respond_to_agent_request",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(mut replay) =
        session_idempotency::lock_and_replay_tx::<IngestManualResponseOutcome>(&mut tx, &ledger)
            .await?
    {
        replay.idempotent_replay = true;
        tx.commit().await?;
        return Ok(replay);
    }
    session_api_authority::require_active_agent_tx(&mut tx, &authorized).await?;
    let transcript = sqlx::query!(
        "SELECT status, ended_at FROM session_transcripts \
         WHERE id = $1 AND session_id = $2 FOR UPDATE",
        command.transcript_id,
        command.session_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(transcript) = transcript else {
        return Err(StoreError::NotFound {
            entity: "SessionTranscript",
            id: command.transcript_id,
        });
    };
    let current_status = transcript.status;
    let request_id = command.response.request_id().trim().to_string();
    if request_id.is_empty() {
        return Err(StoreError::Validation(
            "pending request id is required".to_string(),
        ));
    }
    let pending_request_kind = command.response.pending_request_kind();

    // The pending-request transition (state machine mirrors the runtime-plane
    // decision: only 'pending' may enqueue, becoming 'response_queued').
    let pending = sqlx::query!(
        r#"SELECT p.id, p.state, p.payload, p.turn_id, p.turn_call_id,
                  t.source_directive_id AS "source_directive_id?: Uuid"
         FROM session_pending_requests p
         JOIN session_turns t ON t.id = p.turn_id
         WHERE t.transcript_id = $1 AND p.kind = $2 AND p.request_id = $3
         LIMIT 1 FOR UPDATE OF p"#,
        command.transcript_id,
        pending_request_kind,
        &request_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(pending) = pending else {
        return Err(StoreError::Validation(
            MANUAL_RESPONSE_REQUEST_NOT_FOUND.to_string(),
        ));
    };
    let pending_request_id = pending.id;
    let state = pending.state;
    if state != "pending" {
        return Err(StoreError::Validation(
            MANUAL_RESPONSE_ALREADY_ANSWERED.to_string(),
        ));
    }

    let projection = match command.response {
        SessionManualResponse::SessionQuestion { answers, .. } => {
            let question: StoredSessionQuestionPayload = serde_json::from_value(pending.payload)
                .map_err(|error| {
                    StoreError::Internal(format!(
                        "stored session question is not canonical: {error}"
                    ))
                })?;
            validate_stored_session_question(&question).map_err(|error| {
                StoreError::Internal(format!("stored session question is invalid: {error}"))
            })?;
            if question.request_id != request_id {
                return Err(StoreError::Internal(
                    "stored session question request id does not match its pending row".to_string(),
                ));
            }
            let response = validate_and_project_session_question_response(&question, answers)
                .map_err(|error| StoreError::Validation(error.to_string()))?;
            let mut public_answers = response.raw_answers.clone();
            for secret_id in &response.secret_answer_ids {
                public_answers.remove(secret_id);
            }
            let public_payload = serde_json::json!({
                "action": "session_question_response",
                "content": response.public_content,
                "summary": format!("Answered session question {request_id}"),
                "request_id": request_id,
                "answers": public_answers,
                "secret_answer_ids": response.secret_answer_ids,
            });
            let mut transcript_payload = public_payload.clone();
            transcript_payload["content"] = serde_json::Value::String(response.model_content);
            transcript_payload["public_content"] = public_payload["content"].clone();
            ManualResponseProjection {
                pending_response_payload: public_payload.clone(),
                event_payload: public_payload,
                transcript_payload,
                directive_kind: "session_response",
                directive_payload: serde_json::json!({ "request_id": request_id }),
                item_visible_to_model: true,
                resolves_question: true,
            }
        }
        SessionManualResponse::PermissionRequest { approved, .. } => {
            let verb = if approved { "Approved" } else { "Rejected" };
            let payload = serde_json::json!({
                "action": "permission_request_response",
                "content": format!("{verb} session permission request."),
                "summary": format!("{verb} permission request {request_id}"),
                "request_id": request_id,
                "approved": approved,
            });
            ManualResponseProjection {
                pending_response_payload: payload.clone(),
                event_payload: payload.clone(),
                transcript_payload: payload,
                directive_kind: "permission_response",
                directive_payload: serde_json::json!({
                    "request_id": request_id,
                    "approved": approved,
                }),
                item_visible_to_model: false,
                resolves_question: false,
            }
        }
    };

    sqlx::query!(
        "UPDATE session_pending_requests \
         SET state = 'response_queued', response_payload = $2 WHERE id = $1",
        pending_request_id,
        &projection.pending_response_payload,
    )
    .execute(&mut *tx)
    .await?;

    // Event + item (manual_response).
    let event_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"seq!\" FROM session_events WHERE transcript_id = $1",
        command.transcript_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    let event_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_events \
             (id, transcript_id, seq, kind, directive_id, turn_id, turn_call_id, \
              pending_request_id, payload, created_at) \
         VALUES ($1, $2, $3, 'manual_response', $4, $5, $6, $7, $8, $9)",
        event_id,
        command.transcript_id,
        event_seq,
        pending.source_directive_id,
        pending.turn_id,
        pending.turn_call_id,
        pending_request_id,
        &projection.event_payload,
        now,
    )
    .execute(&mut *tx)
    .await?;
    let item_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"seq!\" FROM session_transcript_items \
         WHERE transcript_id = $1",
        command.transcript_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    let item_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, turn_id, turn_call_id, role, kind, payload, \
              visible_to_ui, visible_to_model, source_event_id, \
              pending_request_id, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, 'user', 'manual_response', $7, \
                 true, $8, $9, $10, $11)",
        item_id,
        command.session_id,
        command.transcript_id,
        item_seq,
        pending.turn_id,
        pending.turn_call_id,
        &projection.transcript_payload,
        projection.item_visible_to_model,
        event_id,
        pending_request_id,
        now,
    )
    .execute(&mut *tx)
    .await?;

    // The routed directive with lineage from the causal directive.
    let (parent_id, root_id) = match pending.source_directive_id {
        Some(cause_id) => {
            let cause = sqlx::query_scalar!(
                "SELECT payload FROM session_directives WHERE id = $1",
                cause_id,
            )
            .fetch_optional(&mut *tx)
            .await?;
            match cause {
                Some(payload) => {
                    let root = payload
                        .get("_routing")
                        .and_then(|routing| routing.get("root_directive_id"))
                        .and_then(|value| value.as_str())
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| cause_id.to_string());
                    (Some(cause_id.to_string()), Some(root))
                }
                None => (None, None),
            }
        }
        None => (None, None),
    };
    let mut directive_payload = projection.directive_payload;
    directive_payload["_routing"] = serde_json::json!({
        "cause_event_ids": [event_id.to_string()],
        "parent_directive_id": parent_id,
        "root_directive_id": root_id,
    });
    let directive_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, $3, 'pending', $4, $5)",
        directive_id,
        command.transcript_id,
        projection.directive_kind,
        &directive_payload,
        now,
    )
    .execute(&mut *tx)
    .await?;

    if projection.resolves_question {
        sqlx::query!(
            "UPDATE session_pending_requests \
             SET state = 'resolved', resolved_at = now() WHERE id = $1",
            pending_request_id
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query!(
            "UPDATE session_turns SET phase = 'complete', completed_at = now() \
             WHERE id = (SELECT turn_id FROM session_pending_requests WHERE id = $1)",
            pending_request_id
        )
        .execute(&mut *tx)
        .await?;
        // A question answer starts the next engine directive. Keep every
        // original assignment attached to the continuation, including folded input.
        sqlx::query!(
            "UPDATE session_directives receipt SET turn_owner_directive_id = $2
             FROM session_pending_requests request
             JOIN session_turns turn ON turn.id = request.turn_id
             JOIN session_transcripts child ON child.id = turn.transcript_id
             WHERE request.id = $1 AND receipt.turn_owner_directive_id = turn.source_directive_id
               AND receipt.transcript_id = child.id AND receipt.submission_agent_id = child.parent_agent_id",
            pending_request_id, directive_id
        ).execute(&mut *tx).await?;
        sqlx::query!(
            "UPDATE session_directives SET status = 'completed', completed_at = now() \
             WHERE id = ( \
                 SELECT turn.source_directive_id FROM session_pending_requests request \
                 JOIN session_turns turn ON turn.id = request.turn_id \
                 WHERE request.id = $1 \
             ) AND status = 'processing'",
            pending_request_id
        )
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query!(
        "UPDATE athena_sessions SET last_activity = $2 WHERE id = $1",
        command.session_id,
        now,
    )
    .execute(&mut *tx)
    .await?;
    let next_transcript_status = if projection.resolves_question {
        Some("idle".to_string())
    } else if matches!(current_status.as_str(), "processing" | "waiting") {
        None
    } else {
        Some("idle".to_string())
    };
    sqlx::query!(
        "UPDATE session_transcripts \
         SET status = COALESCE($2, status) \
         WHERE id = $1",
        command.transcript_id,
        next_transcript_status.as_deref()
    )
    .execute(&mut *tx)
    .await?;

    let outcome = IngestManualResponseOutcome {
        pending_request_id,
        event_id,
        transcript_item_id: item_id,
        directive_id,
        accepted_at: now,
        idempotent_replay: false,
        next_transcript_status,
    };
    session_idempotency::record_tx(&mut tx, &ledger, &outcome).await?;
    tx.commit().await?;
    Ok(outcome)
}

#[derive(Debug, Clone)]
pub struct IngestInterrupt {
    pub transcript_id: Uuid,
    pub principal: SessionApiPrincipal,
    pub idempotency_key: String,
    pub request_digest: String,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct IngestInterruptOutcome {
    pub session_id: Uuid,
    pub event_id: Option<Uuid>,
    pub event_seq: Option<i32>,
    pub transcript_item_id: Option<Uuid>,
    pub transcript_item_seq: Option<i32>,
    pub directive_id: Option<Uuid>,
    pub accepted_at: chrono::DateTime<Utc>,
    pub idempotent_replay: bool,
    pub had_active_work: bool,
    pub transcript_status: String,
}

#[derive(Debug)]
pub(crate) struct PersistedInterrupt {
    event_id: Uuid,
    event_seq: i32,
    transcript_item_id: Uuid,
    transcript_item_seq: i32,
    directive_id: Uuid,
}

/// Persist the canonical durable Stop shape for one already-locked open Agent.
/// Authorization, lifecycle admission, and the decision to interrupt remain
/// with the caller.
pub(crate) async fn persist_interrupt_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    reason: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> Result<PersistedInterrupt, StoreError> {
    let payload = serde_json::json!({ "reason": reason });
    let event_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"seq!\" FROM session_events WHERE transcript_id = $1",
        transcript_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let event_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_events (id, transcript_id, seq, kind, payload, created_at) \
         VALUES ($1, $2, $3, 'interrupt_requested', $4, $5)",
        event_id,
        transcript_id,
        event_seq,
        &payload,
        now,
    )
    .execute(&mut **tx)
    .await?;
    let item_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"seq!\" FROM session_transcript_items \
         WHERE transcript_id = $1",
        transcript_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let item_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, role, kind, payload, \
              visible_to_ui, visible_to_model, source_event_id, created_at) \
         VALUES ($1, $2, $3, $4, 'user', 'interrupt_requested', $5, true, true, $6, $7)",
        item_id,
        session_id,
        transcript_id,
        item_seq,
        &payload,
        event_id,
        now
    )
    .execute(&mut **tx)
    .await?;
    let directive_id = Uuid::new_v4();
    let directive_payload = serde_json::json!({
        "reason": reason,
        "_routing": {
            "cause_event_ids": [event_id.to_string()],
            "parent_directive_id": serde_json::Value::Null,
            "root_directive_id": serde_json::Value::Null,
        }
    });
    sqlx::query!(
        "INSERT INTO session_directives \
             (id, transcript_id, kind, status, payload, created_at) \
         VALUES ($1, $2, 'interrupt', 'pending', $3, $4)",
        directive_id,
        transcript_id,
        &directive_payload,
        now,
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "UPDATE athena_sessions SET last_activity = $2 WHERE id = $1",
        session_id,
        now,
    )
    .execute(&mut **tx)
    .await?;
    Ok(PersistedInterrupt {
        event_id,
        event_seq,
        transcript_item_id: item_id,
        transcript_item_seq: item_seq,
        directive_id,
    })
}

/// Interrupt ingress: event {interrupt_requested, {reason}} → item →
/// directive kind 'interrupt' → idempotency result in one authorized
/// transaction.
pub async fn ingest_interrupt(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: IngestInterrupt,
) -> Result<IngestInterruptOutcome, StoreError> {
    let now = Utc::now()
        .duration_trunc(Duration::microseconds(1))
        .map_err(|error| StoreError::Internal(format!("timestamp truncation failed: {error}")))?;
    let (mut tx, authorized, members) = super::agent_tree::begin_supervision(
        pool,
        authorization,
        &command.principal,
        command.transcript_id,
    )
    .await?;
    let mutation_origin = message_submission_origin(&command.principal, &authorized)?;
    let command_scope = message_command_scope(command.transcript_id, &mutation_origin);
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: "interrupt_agent",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(mut replay) =
        session_idempotency::lock_and_replay_tx::<IngestInterruptOutcome>(&mut tx, &ledger).await?
    {
        replay.idempotent_replay = true;
        tx.commit().await?;
        return Ok(replay);
    }
    session_api_authority::require_active_agent_tx(&mut tx, &authorized).await?;
    let transcript = sqlx::query!(
        "SELECT status, ended_at FROM session_transcripts \
         WHERE id = $1 AND session_id = $2 FOR UPDATE",
        command.transcript_id,
        authorized.session_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(transcript) = transcript else {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: command.transcript_id,
        });
    };
    let current_status = transcript.status;
    // The locked rows are the admission boundary. Settle unclaimed Agent
    // messages here so neither delayed driver cleanup nor a retry can consume
    // messages accepted after this Stop. Independent human inputs keep their
    // existing next-turn semantics.
    let ids: Vec<_> = members.iter().map(|member| member.id).collect();
    let descendant_ids: Vec<_> = ids
        .iter()
        .copied()
        .filter(|id| *id != command.transcript_id)
        .collect();
    super::agent_completion::deliver_tx(
        &mut tx,
        command.transcript_id,
        super::agent_completion::Settlement::Stop,
    )
    .await?;
    super::agent_completion::suppress_subtree_tx(&mut tx, &descendant_ids, now).await?;
    let queued = sqlx::query_scalar!(
        "UPDATE session_directives SET status = 'interrupted', completed_at = $2
         WHERE transcript_id = ANY($1) AND status = 'pending'
           AND (
               submission_origin_kind = 'managed_agent'
               OR completion_receipt_id IS NOT NULL
               OR id IN (
                   SELECT turn_owner_directive_id
                   FROM session_directives
                   WHERE transcript_id = ANY($1)
                     AND submission_origin_kind = 'managed_agent'
                     AND turn_owner_directive_id IS NOT NULL
               )
           )
         RETURNING transcript_id",
        &ids,
        now
    )
    .fetch_all(&mut *tx)
    .await?;
    super::session_graph_cleanup::cancel_requests_tx(&mut tx, &ids).await?;
    let mut had_active_work = !queued.is_empty();
    for member in &members {
        if !session_work::transcript_has_interruptible_work_tx(&mut tx, member.id).await? {
            continue;
        }
        had_active_work = true;
        if member.id != command.transcript_id {
            persist_interrupt_tx(
                &mut tx,
                member.session_id,
                member.id,
                command.reason.as_deref(),
                now,
            )
            .await?;
        }
    }
    if !had_active_work {
        let outcome = IngestInterruptOutcome {
            session_id: authorized.session_id,
            event_id: None,
            event_seq: None,
            transcript_item_id: None,
            transcript_item_seq: None,
            directive_id: None,
            accepted_at: now,
            idempotent_replay: false,
            had_active_work: false,
            transcript_status: current_status,
        };
        session_idempotency::record_tx(&mut tx, &ledger, &outcome).await?;
        tx.commit().await?;
        return Ok(outcome);
    }
    let persisted = persist_interrupt_tx(
        &mut tx,
        authorized.session_id,
        command.transcript_id,
        command.reason.as_deref(),
        now,
    )
    .await?;
    let outcome = IngestInterruptOutcome {
        session_id: authorized.session_id,
        event_id: Some(persisted.event_id),
        event_seq: Some(persisted.event_seq),
        transcript_item_id: Some(persisted.transcript_item_id),
        transcript_item_seq: Some(persisted.transcript_item_seq),
        directive_id: Some(persisted.directive_id),
        accepted_at: now,
        idempotent_replay: false,
        had_active_work: true,
        transcript_status: current_status,
    };
    session_idempotency::record_tx(&mut tx, &ledger, &outcome).await?;
    tx.commit().await?;
    Ok(outcome)
}

fn message_submission_origin(
    principal: &SessionApiPrincipal,
    authorized: &session_api_authority::AuthorizedAgent,
) -> Result<MessageSubmissionOrigin, StoreError> {
    match (principal, authorized.authority.controller.as_ref()) {
        (
            SessionApiPrincipal::Human { user_id }
            | SessionApiPrincipal::McpRepl(session_api_authority::McpReplScope { user_id, .. }),
            None,
        ) if *user_id == authorized.authority.principal_user_id => {
            Ok(MessageSubmissionOrigin::Human {
                principal_user_id: *user_id,
            })
        }
        (SessionApiPrincipal::ApiCredential(cred), None)
            if cred.created_by_user_id == authorized.authority.principal_user_id =>
        {
            Ok(MessageSubmissionOrigin::Human {
                principal_user_id: cred.created_by_user_id,
            })
        }
        (
            SessionApiPrincipal::ManagedAgent {
                agent_id,
                session_id,
                owner_user_id,
                ..
            },
            None,
        ) if *owner_user_id == authorized.authority.principal_user_id
            && Some(*agent_id) == authorized.authority.managed_agent_id =>
        {
            Ok(MessageSubmissionOrigin::ManagedAgent {
                agent_id: *agent_id,
                session_id: *session_id,
                principal_user_id: *owner_user_id,
            })
        }
        (SessionApiPrincipal::Action { action_match }, Some(controller)) => {
            Ok(MessageSubmissionOrigin::Action {
                principal_user_id: authorized.authority.principal_user_id,
                run_id: controller.run_id(),
                node_id: controller.node_id().to_string(),
                execution_attempt_id: action_match.identity.execution_attempt_id,
            })
        }
        _ => Err(StoreError::Internal(
            "Agent submission authority has inconsistent origin".to_string(),
        )),
    }
}

fn message_command_scope(agent_id: Uuid, origin: &MessageSubmissionOrigin) -> String {
    match origin {
        MessageSubmissionOrigin::ManagedAgent {
            agent_id: sender, ..
        } => {
            format!("{agent_id}:managed_agent:{sender}")
        }
        MessageSubmissionOrigin::Human { principal_user_id } => {
            format!("{agent_id}:{principal_user_id}:human")
        }
        MessageSubmissionOrigin::Action {
            principal_user_id,
            run_id,
            node_id,
            ..
        } => format!("{agent_id}:{principal_user_id}:action:{run_id}:{node_id}"),
    }
}
