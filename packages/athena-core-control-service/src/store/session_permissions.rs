//! Durable session-tool permission phases.
//!
//! Authorization is decided by `athena-core-control`; this module applies that
//! decision atomically to calls, pending requests, events, and transcript rows.

use athena_core_control::{
    tool_dispatch_kind,
    tool_permission::{PermissionAction, PermissionDecision},
    tool_result_projection, Failure, FailureKind, ToolResultProjectionInputs, ToolRoutingFacts,
};
use serde_json::{json, Value};
use sqlx::types::Json;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{session_lifecycle, session_runtime_claims, StoreError};

#[derive(Debug, Clone, sqlx::FromRow)]
struct PermissionCallRow {
    id: Uuid,
    tool_index: i32,
    tool_use_id: Option<String>,
    tool_name: String,
    tool_input: Value,
    invocation_meta: Value,
    routing_facts: Value,
    permission_decision: Json<PermissionDecision>,
    state: String,
}

pub struct CreateApprovalPhase<'a> {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub directive_id: Uuid,
    pub turn_id: Uuid,
    pub call_ids: &'a [Uuid],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeApprovalOutcome {
    pub turn_id: Uuid,
    pub source_directive_id: Option<Uuid>,
    pub waiting_for_more: bool,
}

fn denial_output(call: &PermissionCallRow) -> (&'static str, Value) {
    let decision = &call.permission_decision;
    if decision.action == PermissionAction::NeedsConfirmation {
        let reason = format!("User rejected approval request for \"{}\".", call.tool_name);
        return (
            "denied",
            json!({
                "failure": Failure::known(FailureKind::PermissionDenied, "approval_denied", reason),
                "approval_denied": true,
                "approval_mode": decision.mode,
                "tool_name": call.tool_name,
            }),
        );
    }
    let reason = decision
        .reason
        .as_deref()
        .unwrap_or("Tool call denied by policy.");
    if call.routing_facts["input_error"].is_string() {
        return (
            "input_error",
            json!({
                "failure": Failure::known(FailureKind::InvalidArgument, "invalid_tool_input", reason),
                "tool_input_error": true,
                "tool_name": call.tool_name,
            }),
        );
    }
    (
        "denied",
        json!({
            "failure": Failure::known(FailureKind::PermissionDenied, "permission_denied", reason),
            "tool_name": call.tool_name,
        }),
    )
}

fn tool_result_values(call: &PermissionCallRow, output: &Value, status: &str) -> (Value, Value) {
    let projection = tool_result_projection(ToolResultProjectionInputs {
        tool_index: call.tool_index,
        tool_use_id: call.tool_use_id.as_deref(),
        tool_name: &call.tool_name,
        tool_input: &call.tool_input,
        invocation_meta: &call.invocation_meta,
        routing_facts: &call.routing_facts,
        output,
        is_error: true,
        status,
    });
    (projection.result_block, projection.item_payload)
}

async fn persist_denial(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    directive_id: Uuid,
    turn_id: Uuid,
    call: &PermissionCallRow,
) -> Result<(), StoreError> {
    let (status, output) = denial_output(call);
    let (result_block, item_payload) = tool_result_values(call, &output, status);
    sqlx::query!(
        "UPDATE session_turn_calls SET state = 'denied', result_block = $2, \
         completed_at = now() WHERE id = $1",
        call.id,
        &result_block
    )
    .execute(&mut **tx)
    .await?;

    let mut append = super::session_agent_append::AgentAppend::load(tx, transcript_id).await?;
    append
        .tool_result(
            tx,
            super::session_agent_append::ToolResult {
                session_id,
                transcript_id,
                directive_id: Some(directive_id),
                turn_id,
                call_id: call.id,
                payload: &item_payload,
                origin: super::session_agent_append::ToolResultOrigin::PermissionDenial,
            },
        )
        .await?;
    Ok(())
}

/// Materialize every planned policy denial as an error tool result. This must
/// run before frontier selection so denied tool calls never disappear from the
/// provider continuation.
pub async fn terminalize_policy_denials(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    session_id: Uuid,
    transcript_id: Uuid,
    directive_id: Uuid,
    turn_id: Uuid,
) -> Result<usize, StoreError> {
    let mut tx = pool.begin().await?;
    let turn = super::session_turns::lock_active_turn_for_transcript(
        &mut tx,
        session_id,
        transcript_id,
        turn_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    if turn.source_directive_id != Some(directive_id) {
        return Err(StoreError::Validation(
            "permission denial directive does not match the turn source".to_string(),
        ));
    }
    super::session_directives::lock_directive_for_transcript(&mut tx, transcript_id, directive_id)
        .await?;
    let count =
        terminalize_denials_tx(&mut tx, session_id, transcript_id, directive_id, turn_id).await?;
    tx.commit().await?;
    Ok(count)
}

pub(super) async fn terminalize_denials_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    directive_id: Uuid,
    turn_id: Uuid,
) -> Result<usize, StoreError> {
    let calls = sqlx::query_as!(PermissionCallRow, "SELECT id, tool_index, tool_use_id, tool_name, tool_input, invocation_meta, routing_facts, \
                permission_decision AS \"permission_decision: _\", state \
         FROM session_turn_calls \
         WHERE turn_id = $1 AND state IN ('planned', 'ready') \
           AND permission_decision->>'action' = 'deny' \
         ORDER BY tool_index ASC FOR UPDATE", turn_id)
    .fetch_all(&mut **tx)
    .await?;
    for call in &calls {
        persist_denial(tx, session_id, transcript_id, directive_id, turn_id, call).await?;
    }
    Ok(calls.len())
}

/// Create one consecutive approval batch with its public events and hidden
/// model transcript entries in a single transaction.
pub async fn create_approval_phase(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    command: CreateApprovalPhase<'_>,
) -> Result<usize, StoreError> {
    if command.call_ids.is_empty() {
        return Ok(0);
    }
    let mut tx = pool.begin().await?;
    let turn = super::session_turns::lock_active_turn_for_transcript(
        &mut tx,
        command.session_id,
        command.transcript_id,
        command.turn_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, command.transcript_id)
        .await?;
    super::session_turns::require_no_pending_interrupt(&mut tx, command.transcript_id).await?;
    if turn.source_directive_id != Some(command.directive_id) {
        return Err(StoreError::Validation(
            "approval directive does not match the turn source".to_string(),
        ));
    }
    super::session_directives::lock_directive_for_transcript(
        &mut tx,
        command.transcript_id,
        command.directive_id,
    )
    .await?;
    let mut expected_call_ids = command.call_ids.to_vec();
    expected_call_ids.sort_unstable();
    expected_call_ids.dedup();
    if expected_call_ids.len() != command.call_ids.len() {
        return Err(StoreError::Validation(
            "approval call ids must be unique".to_string(),
        ));
    }
    let calls = sqlx::query_as!(PermissionCallRow, "SELECT id, tool_index, tool_use_id, tool_name, tool_input, invocation_meta, routing_facts, \
                permission_decision AS \"permission_decision: _\", state \
         FROM session_turn_calls WHERE turn_id = $1 AND id = ANY($2) \
         ORDER BY tool_index ASC FOR UPDATE", command.turn_id, &expected_call_ids)
    .fetch_all(&mut *tx)
    .await?;
    if calls.len() != expected_call_ids.len() {
        let found: std::collections::HashSet<Uuid> = calls.iter().map(|call| call.id).collect();
        let missing_id = expected_call_ids
            .iter()
            .find(|id| !found.contains(id))
            .copied()
            .unwrap_or(expected_call_ids[0]);
        return Err(StoreError::NotFound {
            entity: "SessionTurnCall",
            id: missing_id,
        });
    }
    let phase_index: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(approval_phase_index), 0) + 1 AS \"value!\" \
         FROM session_turn_calls WHERE turn_id = $1",
        command.turn_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let mut created = 0usize;
    for call in calls.iter().filter(|call| {
        matches!(call.state.as_str(), "planned" | "ready")
            && call.permission_decision.action == PermissionAction::NeedsConfirmation
    }) {
        let routing_facts =
            ToolRoutingFacts::from_value(&call.routing_facts).map_err(StoreError::Conflict)?;
        let compute_endpoint_id = routing_facts
            .compute_endpoint_id()
            .map_err(StoreError::Conflict)?;
        let request_id = Uuid::new_v4().to_string();
        let summary = format!("Session wants to use {}.", call.tool_name);
        let reason = &call.permission_decision.reason;
        let mode = &call.permission_decision.mode;
        let chain = &call.permission_decision.chain;
        let public_request = json!({
            "request_id": request_id,
            "kind": "tool",
            "summary": summary,
            "reason": reason,
            "tool_name": call.tool_name,
            "parameters": call.tool_input,
        });
        let stored_request = json!({
            "request_id": request_id,
            "mode": mode,
            "summary": summary,
            "reason": reason,
            "chain": chain,
            "tool_call": {
                "session_id": command.session_id,
                "transcript_id": command.transcript_id,
                "directive_id": command.directive_id,
                "tool_index": call.tool_index,
                "tool_use_id": call.tool_use_id,
                "tool_name": call.tool_name,
                "tool_input": call.tool_input,
                "dispatch_kind": tool_dispatch_kind(&call.invocation_meta),
                "compute_endpoint_id": compute_endpoint_id,
                "request_payload": {"input": call.tool_input},
                "routing_error": call.routing_facts.get("routing_error").cloned().unwrap_or(Value::Null),
            },
            "public_request": public_request,
        });
        let pending_request_id = Uuid::new_v4();
        sqlx::query!("INSERT INTO session_pending_requests \
                 (id, request_id, turn_id, turn_call_id, approval_phase_index, kind, state, payload, created_at) \
             VALUES ($1, $2, $3, $4, $5, 'permission_request', 'pending', $6, now())", pending_request_id, &request_id, command.turn_id, call.id, phase_index, &stored_request)
        .execute(&mut *tx)
        .await?;
        sqlx::query!(
            "UPDATE session_turn_calls SET state = 'waiting_approval', approval_phase_index = $2 \
             WHERE id = $1",
            call.id,
            phase_index
        )
        .execute(&mut *tx)
        .await?;

        let mut append =
            super::session_agent_append::AgentAppend::load(&mut tx, command.transcript_id).await?;
        append
            .interaction(
                &mut tx,
                super::session_agent_append::Interaction {
                    session_id: command.session_id,
                    transcript_id: command.transcript_id,
                    directive_id: command.directive_id,
                    turn_id: command.turn_id,
                    call_id: call.id,
                    request_id: pending_request_id,
                    payload: &public_request,
                    kind: super::session_agent_append::InteractionKind::PermissionRequest,
                },
            )
            .await?;
        created += 1;
    }
    if created > 0 {
        sqlx::query!(
            "UPDATE session_turns SET phase = 'waiting_approval' WHERE id = $1",
            command.turn_id
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query!(
            "UPDATE session_transcripts SET status = 'waiting' WHERE id = $1",
            command.transcript_id
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(created)
}

/// Apply one queued approval response. Once every request in the batch has a
/// response, the caller may resume the same turn's frontier.
pub async fn resume_approval(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    response_directive_id: Uuid,
    request_id: &str,
    approved: bool,
) -> Result<ResumeApprovalOutcome, StoreError> {
    let request_id = request_id.trim();
    if request_id.is_empty() {
        return Err(StoreError::Validation(
            "permission request id is required".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let active_session_id =
        session_lifecycle::lock_active_transcript(&mut tx, transcript_id).await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    // Resolve immutable IDs without child locks, then acquire the canonical
    // session -> transcript -> turn -> directive -> call/request chain and
    // revalidate every relationship under those locks.
    let target = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Option<Uuid>),
        "SELECT request.id, request.turn_id, request.turn_call_id \
         FROM session_pending_requests request \
         JOIN session_turns turn ON turn.id = request.turn_id \
         WHERE turn.transcript_id = $1 AND request.kind = 'permission_request' \
           AND request.request_id = $2",
        transcript_id,
        request_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Validation("pending permission request not found".to_string()))?;
    let (pending_request_id, turn_id, turn_call_id) = target;
    let turn_call_id = turn_call_id.ok_or_else(|| {
        StoreError::Validation("permission request has no associated turn call".to_string())
    })?;
    let turn = super::session_turns::lock_active_turn_for_transcript(
        &mut tx,
        active_session_id,
        transcript_id,
        turn_id,
    )
    .await?;
    let source_directive_id = turn.source_directive_id.ok_or_else(|| {
        StoreError::Validation("permission request turn has no source directive".to_string())
    })?;
    let source_directive = super::session_directives::lock_directive_for_transcript(
        &mut tx,
        transcript_id,
        source_directive_id,
    )
    .await?;
    if source_directive.status != "processing" {
        return Err(StoreError::Conflict(format!(
            "permission source directive is {}, not processing",
            source_directive.status
        )));
    }
    let response_directive = super::session_directives::lock_directive_for_transcript(
        &mut tx,
        transcript_id,
        response_directive_id,
    )
    .await?;
    if response_directive.kind != "permission_response" {
        return Err(StoreError::Validation(
            "approval response directive must be a permission_response".to_string(),
        ));
    }
    if response_directive.status != "processing" {
        return Err(StoreError::Conflict(format!(
            "permission response directive is {}, not processing",
            response_directive.status
        )));
    }
    let directive_request_id = response_directive
        .payload
        .get("request_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            StoreError::Validation(
                "permission response directive request_id is required".to_string(),
            )
        })?;
    if directive_request_id != request_id {
        return Err(StoreError::Validation(
            "permission response directive does not target the requested approval".to_string(),
        ));
    }
    let directive_approved = response_directive
        .payload
        .get("approved")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            StoreError::Validation(
                "permission response directive approved flag is required".to_string(),
            )
        })?;
    if directive_approved != approved {
        return Err(StoreError::Validation(
            "permission response directive decision does not match the requested approval"
                .to_string(),
        ));
    }
    let call = sqlx::query_as!(PermissionCallRow, "SELECT id, tool_index, tool_use_id, tool_name, tool_input, invocation_meta, routing_facts, \
                permission_decision AS \"permission_decision: _\", state \
         FROM session_turn_calls WHERE id = $1 AND turn_id = $2 FOR UPDATE", turn_call_id, turn_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTurnCall",
        id: turn_call_id,
    })?;
    let pending = athena_core_control_service::query_as_checked!(
        (String, i32),
        "SELECT state, COALESCE(approval_phase_index, 0) \
         FROM session_pending_requests \
         WHERE id = $1 AND turn_id = $2 AND turn_call_id = $3 \
           AND kind = 'permission_request' AND request_id = $4 \
         FOR UPDATE",
        pending_request_id,
        turn_id,
        turn_call_id,
        request_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Validation("pending permission request not found".to_string()))?;
    if !matches!(pending.0.as_str(), "pending" | "response_queued") {
        return Err(StoreError::Validation(
            "permission request has already been resolved".to_string(),
        ));
    }
    if call.state != "waiting_approval" {
        return Err(StoreError::Conflict(format!(
            "permission call is {}, not waiting_approval",
            call.state
        )));
    }
    if call.permission_decision.action != PermissionAction::NeedsConfirmation {
        return Err(StoreError::Conflict(
            "permission call does not require confirmation".to_string(),
        ));
    }
    sqlx::query!(
        "UPDATE session_pending_requests SET state = 'resolved', resolved_at = now() WHERE id = $1",
        pending_request_id
    )
    .execute(&mut *tx)
    .await?;

    super::session_turns::require_no_pending_interrupt(&mut tx, transcript_id).await?;
    if approved {
        let mut decision = call.permission_decision.0.clone();
        decision.action = PermissionAction::Allow;
        decision.reason = None;
        decision
            .chain
            .push("approved:permission_request".to_string());
        sqlx::query!(
            "UPDATE session_turn_calls SET state = 'ready', permission_decision = $2 WHERE id = $1",
            call.id,
            Json(decision) as _
        )
        .execute(&mut *tx)
        .await?;
    } else {
        persist_denial(
            &mut tx,
            active_session_id,
            transcript_id,
            response_directive_id,
            turn_id,
            &call,
        )
        .await?;
    }

    let remaining: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_pending_requests \
         WHERE turn_id = $1 AND kind = 'permission_request' AND approval_phase_index = $2 \
           AND state IN ('pending', 'response_queued')",
        turn_id,
        pending.1
    )
    .fetch_one(&mut *tx)
    .await?;
    let waiting_for_more = remaining > 0;
    let phase = if waiting_for_more {
        "waiting_approval"
    } else {
        "scheduling"
    };
    sqlx::query!(
        "UPDATE session_turns SET phase = $2 WHERE id = $1",
        turn_id,
        phase
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_transcripts SET status = $2 WHERE id = $1",
        transcript_id,
        if waiting_for_more {
            "waiting"
        } else {
            "processing"
        }
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(ResumeApprovalOutcome {
        turn_id,
        source_directive_id: Some(source_directive_id),
        waiting_for_more,
    })
}

#[cfg(test)]
mod denial_tests {
    use super::*;

    #[test]
    fn only_a_rejected_confirmation_is_an_approval_denial() {
        let mut call = PermissionCallRow {
            id: Uuid::new_v4(),
            tool_index: 0,
            tool_use_id: None,
            tool_name: "athena_python".into(),
            tool_input: json!({}),
            invocation_meta: json!({}),
            routing_facts: json!({}),
            permission_decision: Json(PermissionDecision {
                action: PermissionAction::Deny,
                mode: "skip".into(),
                reason: Some("Missing lab.code.exec".into()),
                chain: vec![],
            }),
            state: "planned".into(),
        };
        let (status, policy) = denial_output(&call);
        assert_eq!(status, "denied");
        assert_eq!(policy["failure"]["code"], "permission_denied");
        assert_eq!(policy["failure"]["message"], "Missing lab.code.exec");
        assert!(policy.get("approval_denied").is_none());
        assert!(policy.get("approval_mode").is_none());

        call.routing_facts = json!({"input_error":"invalid input"});
        assert_eq!(denial_output(&call).0, "input_error");
        call.routing_facts = json!({});
        call.permission_decision.action = PermissionAction::NeedsConfirmation;
        call.permission_decision.mode = "ask".into();
        let (_, human) = denial_output(&call);
        assert_eq!(human["approval_denied"], true);
        assert_eq!(human["approval_mode"], "ask");
        assert_eq!(human["failure"]["code"], "approval_denied");
    }
}
