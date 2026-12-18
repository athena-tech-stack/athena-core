//! The turn/call write store — the driver's durable half. Turn rows are
//! created only after the provider responds (the plan's crash-recovery
//! ordering); call drafts use the deterministic tool_call:{turn}:{index}
//! identity through tool_use_id.

use athena_core_control::tool_permission::{PermissionAction, PermissionDecision};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::types::Json;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

pub use super::session_turn_diagnostics::NewTurnDiagnostics;
use super::{session_runtime_claims, StoreError};

pub use super::session_turn_context::{
    model_context_policy, next_turn_context, next_turn_index, turn_context_inputs,
    ModelContextPolicy, TurnAuthoringComputeEndpoint, TurnContextActor, TurnContextInputs,
    TurnContextTranscriptItem,
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct LockedSessionTurn {
    pub source_directive_id: Option<Uuid>,
}

async fn lock_turn_for_transcript(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    turn_id: Uuid,
) -> Result<LockedSessionTurn, StoreError> {
    sqlx::query_scalar!(
        "SELECT source_directive_id FROM session_turns \
         WHERE id = $1 AND session_id = $2 AND transcript_id = $3 FOR UPDATE",
        turn_id,
        session_id,
        transcript_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(|source_directive_id| LockedSessionTurn {
        source_directive_id,
    })
    .ok_or(StoreError::NotFound {
        entity: "SessionTurn",
        id: turn_id,
    })
}

pub(crate) async fn lock_active_turn_for_transcript(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    turn_id: Uuid,
) -> Result<LockedSessionTurn, StoreError> {
    super::session_lifecycle::lock_active_transcript_for_session(tx, session_id, transcript_id)
        .await?;
    lock_turn_for_transcript(tx, session_id, transcript_id, turn_id).await
}

async fn require_source_directive(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
    directive_id: Uuid,
) -> Result<(), StoreError> {
    super::session_directives::lock_directive_for_transcript(tx, transcript_id, directive_id)
        .await?;
    Ok(())
}

pub struct NewTurn<'a> {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub source_directive_id: Option<Uuid>,
    pub turn_index: i32,
    pub model_route_id: Uuid,
    pub thinking: Option<&'a athena_core_control::inference::ThinkingChoice>,
    /// Context generation of the immutable request that produced this turn.
    /// A concurrent model switch may advance the transcript generation before
    /// this already-sampled response is committed.
    pub context_generation: i64,
    pub provider_state_before: Option<&'a Value>,
    pub provider_state_after: Option<&'a Value>,
    pub diagnostics: Option<&'a NewTurnDiagnostics>,
    pub provider_disposition: &'a str,
    pub truncation_reason: &'a str,
    pub active_context_tokens: i64,
    pub usage: Option<NewTurnUsage<'a>>,
}

pub struct NewTurnUsage<'a> {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_write_tokens: i64,
    pub reasoning_output_tokens: i64,
    pub kind: &'a str,
    pub pricing_status: &'a str,
    pub raw_cost_usd: Option<Decimal>,
    pub cost_multiplier: Decimal,
    pub effective_cost_usd: Option<Decimal>,
}

pub struct NewTurnCall<'a> {
    pub tool_index: i32,
    pub tool_use_id: Option<&'a str>,
    pub tool_name: &'a str,
    pub tool_input: &'a Value,
    pub routing_facts: &'a Value,
    pub invocation_meta: &'a Value,
    pub permission_decision: &'a PermissionDecision,
}

pub struct NewTurnCallOutput<'a> {
    pub call: NewTurnCall<'a>,
    pub item_payload: &'a Value,
}

pub struct NewAssistantTextOutput<'a> {
    pub item_payload: &'a Value,
}

pub struct NewProviderReplayOutput {
    pub item_payload: Value,
}

pub enum NewTurnOutput<'a> {
    AssistantText(NewAssistantTextOutput<'a>),
    ProviderReplay(NewProviderReplayOutput),
    ToolCall(NewTurnCallOutput<'a>),
}

fn validate_new_turn_contract(turn: &NewTurn<'_>) -> Result<(), StoreError> {
    if let Some(diagnostics) = turn.diagnostics {
        diagnostics.validate()?;
        if let Some(usage) = &turn.usage {
            if (!diagnostics.cache_read_tokens_reported && usage.cache_read_tokens > 0)
                || (!diagnostics.cache_write_tokens_reported && usage.cache_write_tokens > 0)
            {
                return Err(StoreError::Validation(
                    "cache accounting contradicts field-presence diagnostics".to_string(),
                ));
            }
        }
    }
    let valid_disposition = matches!(
        (turn.provider_disposition, turn.truncation_reason),
        ("complete" | "continue", "none") | ("truncated", "output_limit" | "context_limit")
    );
    if !valid_disposition {
        return Err(StoreError::Validation(
            "provider disposition and truncation reason disagree".to_string(),
        ));
    }
    if turn.active_context_tokens < 0 {
        return Err(StoreError::Validation(
            "active context token count must be nonnegative".to_string(),
        ));
    }
    if turn.context_generation < 1 {
        return Err(StoreError::Validation(
            "turn context generation must be positive".to_string(),
        ));
    }
    if let Some(usage) = turn.usage.as_ref() {
        if [
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens,
            usage.cache_write_tokens,
            usage.reasoning_output_tokens,
        ]
        .into_iter()
        .any(|value| value < 0)
        {
            return Err(StoreError::Validation(
                "turn usage token counts must be nonnegative".to_string(),
            ));
        }
        let pricing_is_valid = match usage.pricing_status {
            "priced" => usage.raw_cost_usd.is_some() && usage.effective_cost_usd.is_some(),
            "unpriced" | "pending" | "external" => {
                usage.raw_cost_usd.is_none() && usage.effective_cost_usd.is_none()
            }
            _ => false,
        };
        if !pricing_is_valid {
            return Err(StoreError::Validation(
                "turn usage pricing status and cost disagree".to_string(),
            ));
        }
    }
    for state in [turn.provider_state_before, turn.provider_state_after]
        .into_iter()
        .flatten()
    {
        let generation_matches = state.get("context_generation").is_some_and(|value| {
            value.as_i64() == Some(turn.context_generation)
                || value.as_u64() == u64::try_from(turn.context_generation).ok()
                || value.as_f64() == Some(turn.context_generation as f64)
        });
        if !generation_matches {
            return Err(StoreError::Validation(
                "provider continuation state has the wrong context generation".to_string(),
            ));
        }
    }
    Ok(())
}

pub(super) async fn require_no_pending_interrupt(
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

async fn require_current_turn_model(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    expected_model_route_id: Uuid,
) -> Result<(), StoreError> {
    let current = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts \
         WHERE id = $1 AND session_id = $2 AND ended_at IS NULL",
        transcript_id,
        session_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })?;
    if current != expected_model_route_id {
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    Ok(())
}

/// Persist the turn with its planned calls in one transaction — the write
/// that happens after the provider's response arrives.
pub async fn create_turn_with_calls(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    turn: NewTurn<'_>,
    calls: &[NewTurnCall<'_>],
) -> Result<Uuid, StoreError> {
    let mut tx = pool.begin().await?;
    super::session_lifecycle::lock_active_transcript_for_session(
        &mut tx,
        turn.session_id,
        turn.transcript_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, turn.transcript_id).await?;
    if let Some(directive_id) = turn.source_directive_id {
        require_source_directive(&mut tx, turn.transcript_id, directive_id).await?;
    }
    require_no_pending_interrupt(&mut tx, turn.transcript_id).await?;
    validate_new_turn_contract(&turn)?;
    let turn_id = Uuid::new_v4();
    let usage = turn.usage.as_ref();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, model_id, \
              model_route_id, inference_connection_id, thinking, phase, \
              provider_state_before, provider_state_after, context_generation, \
              provider_disposition, truncation_reason, active_context_tokens, input_tokens, \
              output_tokens, cache_read_tokens, cache_write_tokens, reasoning_output_tokens, \
              usage_kind, usage_pricing_status, raw_cost_usd, \
              usage_cost_multiplier, effective_cost_usd, created_at) \
         SELECT $1, $2, $3, $4, $5, route.model_id, route.id, \
                route.inference_connection_id, $23, 'scheduling', \
                $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, \
                $20, $21, $22, now() \
         FROM model_routes route WHERE route.id = $6",
        turn_id,
        turn.session_id,
        turn.transcript_id,
        turn.source_directive_id,
        turn.turn_index,
        turn.model_route_id,
        turn.provider_state_before,
        turn.provider_state_after,
        turn.context_generation,
        turn.provider_disposition,
        turn.truncation_reason,
        turn.active_context_tokens,
        usage.map_or(0, |value| value.input_tokens),
        usage.map_or(0, |value| value.output_tokens),
        usage.map_or(0, |value| value.cache_read_tokens),
        usage.map_or(0, |value| value.cache_write_tokens),
        usage.map_or(0, |value| value.reasoning_output_tokens),
        usage.map_or("session", |value| value.kind),
        usage.map_or("unpriced", |value| value.pricing_status),
        usage.and_then(|value| value.raw_cost_usd),
        usage.map_or(Decimal::ONE, |value| value.cost_multiplier),
        usage.and_then(|value| value.effective_cost_usd),
        turn.thinking
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| StoreError::Internal(error.to_string()))?,
    )
    .execute(&mut *tx)
    .await?;
    super::session_turn_diagnostics::insert(&mut tx, turn_id, turn.diagnostics).await?;
    for call in calls {
        sqlx::query!(
            "INSERT INTO session_turn_calls \
                 (id, turn_id, tool_index, tool_use_id, tool_name, tool_input, \
                  routing_facts, invocation_meta, permission_decision, state, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'planned', now())",
            Uuid::new_v4(),
            turn_id,
            call.tool_index,
            call.tool_use_id,
            call.tool_name,
            call.tool_input,
            call.routing_facts,
            call.invocation_meta,
            Json(call.permission_decision) as _,
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(turn_id)
}

/// Persist a provider response as one indivisible checkpoint. A recovered
/// driver therefore sees either no turn or the complete turn/call/transcript
/// projection, never a turn whose model-visible outputs were only half written.
pub async fn create_turn_with_outputs(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    turn: NewTurn<'_>,
    outputs: &[NewTurnOutput<'_>],
) -> Result<Uuid, StoreError> {
    let mut tx = pool.begin().await?;
    super::session_lifecycle::lock_active_transcript_for_session(
        &mut tx,
        turn.session_id,
        turn.transcript_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, turn.transcript_id).await?;
    if let Some(directive_id) = turn.source_directive_id {
        require_source_directive(&mut tx, turn.transcript_id, directive_id).await?;
    }
    require_no_pending_interrupt(&mut tx, turn.transcript_id).await?;
    validate_new_turn_contract(&turn)?;

    let turn_id = Uuid::new_v4();
    let usage = turn.usage.as_ref();
    sqlx::query!(
        "INSERT INTO session_turns \
             (id, session_id, transcript_id, source_directive_id, turn_index, model_id, \
              model_route_id, inference_connection_id, thinking, phase, \
              provider_state_before, provider_state_after, context_generation, \
              provider_disposition, truncation_reason, active_context_tokens, input_tokens, \
              output_tokens, cache_read_tokens, cache_write_tokens, reasoning_output_tokens, \
              usage_kind, usage_pricing_status, raw_cost_usd, \
              usage_cost_multiplier, effective_cost_usd, created_at) \
         SELECT $1, $2, $3, $4, $5, route.model_id, route.id, \
                route.inference_connection_id, $23, 'scheduling', \
                $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, \
                $20, $21, $22, now() \
         FROM model_routes route WHERE route.id = $6",
        turn_id,
        turn.session_id,
        turn.transcript_id,
        turn.source_directive_id,
        turn.turn_index,
        turn.model_route_id,
        turn.provider_state_before,
        turn.provider_state_after,
        turn.context_generation,
        turn.provider_disposition,
        turn.truncation_reason,
        turn.active_context_tokens,
        usage.map_or(0, |value| value.input_tokens),
        usage.map_or(0, |value| value.output_tokens),
        usage.map_or(0, |value| value.cache_read_tokens),
        usage.map_or(0, |value| value.cache_write_tokens),
        usage.map_or(0, |value| value.reasoning_output_tokens),
        usage.map_or("session", |value| value.kind),
        usage.map_or("unpriced", |value| value.pricing_status),
        usage.and_then(|value| value.raw_cost_usd),
        usage.map_or(Decimal::ONE, |value| value.cost_multiplier),
        usage.and_then(|value| value.effective_cost_usd),
        turn.thinking
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| StoreError::Internal(error.to_string()))?,
    )
    .execute(&mut *tx)
    .await?;
    super::session_turn_diagnostics::insert(&mut tx, turn_id, turn.diagnostics).await?;

    let mut event_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) AS \"value!\" FROM session_events WHERE transcript_id = $1",
        turn.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let mut item_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) AS \"value!\" FROM session_transcript_items WHERE transcript_id = $1",
        turn.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;

    event_seq += 1;
    sqlx::query!(
        "INSERT INTO session_events \
             (id, transcript_id, seq, kind, directive_id, turn_id, payload, created_at) \
         VALUES ($1, $2, $3, 'turn_started', $4, $5, $6, now())",
        Uuid::new_v4(),
        turn.transcript_id,
        event_seq,
        turn.source_directive_id,
        turn_id,
        serde_json::json!({
            "turn_id": turn_id,
            "turn_index": turn.turn_index,
            "model_route_id": turn.model_route_id,
        })
    )
    .execute(&mut *tx)
    .await?;

    for output in outputs {
        match output {
            NewTurnOutput::AssistantText(output) => {
                event_seq += 1;
                let event_id = Uuid::new_v4();
                sqlx::query!("INSERT INTO session_events \
                         (id, transcript_id, seq, kind, directive_id, turn_id, payload, created_at) \
                     VALUES ($1, $2, $3, 'assistant_text', $4, $5, $6, now())", event_id, turn.transcript_id, event_seq, turn.source_directive_id, turn_id, output.item_payload)
                .execute(&mut *tx)
                .await?;
                item_seq += 1;
                sqlx::query!("INSERT INTO session_transcript_items \
                         (id, session_id, transcript_id, seq, turn_id, source_event_id, role, kind, \
                          payload, visible_to_ui, visible_to_model, created_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, 'assistant', 'assistant_text', $7, \
                             true, true, now())", Uuid::new_v4(), turn.session_id, turn.transcript_id, item_seq, turn_id, event_id, output.item_payload)
                .execute(&mut *tx)
                .await?;
            }
            NewTurnOutput::ProviderReplay(output) => {
                item_seq += 1;
                sqlx::query!(
                    "INSERT INTO session_transcript_items \
                         (id, session_id, transcript_id, seq, turn_id, role, kind, payload, \
                          visible_to_ui, visible_to_model, created_at) \
                     VALUES ($1, $2, $3, $4, $5, 'assistant', 'model_provider_replay', $6, \
                             false, true, now())",
                    Uuid::new_v4(),
                    turn.session_id,
                    turn.transcript_id,
                    item_seq,
                    turn_id,
                    &output.item_payload,
                )
                .execute(&mut *tx)
                .await?;
            }
            NewTurnOutput::ToolCall(output) => {
                let call_id = Uuid::new_v4();
                let call = &output.call;
                sqlx::query!("INSERT INTO session_turn_calls \
                         (id, turn_id, tool_index, tool_use_id, tool_name, tool_input, routing_facts, \
                          invocation_meta, permission_decision, state, created_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'planned', now())", call_id, turn_id, call.tool_index, call.tool_use_id, call.tool_name, call.tool_input, call.routing_facts, call.invocation_meta, Json(call.permission_decision) as _)
                .execute(&mut *tx)
                .await?;

                event_seq += 1;
                let event_id = Uuid::new_v4();
                sqlx::query!("INSERT INTO session_events \
                         (id, transcript_id, seq, kind, directive_id, turn_id, turn_call_id, payload, \
                          created_at) \
                     VALUES ($1, $2, $3, 'tool_call', $4, $5, $6, $7, now())", event_id, turn.transcript_id, event_seq, turn.source_directive_id, turn_id, call_id, output.item_payload)
                .execute(&mut *tx)
                .await?;
                item_seq += 1;
                sqlx::query!("INSERT INTO session_transcript_items \
                         (id, session_id, transcript_id, seq, turn_id, turn_call_id, source_event_id, \
                          role, kind, payload, visible_to_ui, visible_to_model, created_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, 'assistant', 'tool_call', $8, \
                             true, true, now())", Uuid::new_v4(), turn.session_id, turn.transcript_id, item_seq, turn_id, call_id, event_id, output.item_payload)
                .execute(&mut *tx)
                .await?;
            }
        }
    }
    tx.commit().await?;
    Ok(turn_id)
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TurnCallRow {
    pub id: Uuid,
    pub tool_index: i32,
    pub tool_use_id: Option<String>,
    pub tool_name: String,
    pub tool_input: Value,
    pub routing_facts: Value,
    pub invocation_meta: Value,
    pub permission_decision: Json<PermissionDecision>,
    pub state: String,
    pub result_block: Option<Value>,
    pub execution_attempt_count: i32,
}

pub async fn list_turn_calls(pool: &PgPool, turn_id: Uuid) -> Result<Vec<TurnCallRow>, StoreError> {
    Ok(sqlx::query_as!(
        TurnCallRow,
        "SELECT id, tool_index, tool_use_id, tool_name, tool_input, routing_facts, \
                invocation_meta, permission_decision AS \"permission_decision: _\", state, result_block, execution_attempt_count \
         FROM session_turn_calls WHERE turn_id = $1 ORDER BY tool_index ASC",
        turn_id
    )
    .fetch_all(pool)
    .await?)
}

/// Mark the chosen frontier's calls running (planned→ready→running).
pub async fn mark_calls_running(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    call_ids: &[Uuid],
) -> Result<bool, StoreError> {
    if call_ids.is_empty() {
        return Ok(true);
    }
    let mut expected_ids = call_ids.to_vec();
    expected_ids.sort_unstable();
    expected_ids.dedup();

    let mut tx = pool.begin().await?;
    let targets = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Uuid, Option<Uuid>),
        "SELECT DISTINCT turn.session_id, turn.transcript_id, turn.id, turn.source_directive_id \
         FROM session_turn_calls call \
         JOIN session_turns turn ON turn.id = call.turn_id \
         WHERE call.id = ANY($1)",
        &expected_ids
    )
    .fetch_all(&mut *tx)
    .await?;
    let [(session_id, transcript_id, turn_id, directive_id)] = targets.as_slice() else {
        return Err(StoreError::Validation(
            "session turn calls must belong to one transcript".to_string(),
        ));
    };
    super::session_lifecycle::lock_active_transcript_for_session(
        &mut tx,
        *session_id,
        *transcript_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, *transcript_id).await?;
    require_no_pending_interrupt(&mut tx, *transcript_id).await?;
    let mode = super::agent_tree::lineage_tx(&mut tx, *transcript_id)
        .await?
        .approval_mode()?;
    let locked_calls = sqlx::query!(
        "SELECT call.id, call.tool_name, call.invocation_meta, call.routing_facts, call.permission_decision AS \"permission_decision: Json<PermissionDecision>\" \
         FROM session_turn_calls call \
         JOIN session_turns turn ON turn.id = call.turn_id \
         WHERE call.id = ANY($1) AND turn.session_id = $2 AND turn.transcript_id = $3 \
         ORDER BY call.id FOR UPDATE OF call",
        &expected_ids,
        session_id,
        transcript_id
    )
    .fetch_all(&mut *tx)
    .await?;
    let locked_ids: Vec<_> = locked_calls.iter().map(|call| call.id).collect();
    if locked_ids != expected_ids {
        let missing_id = expected_ids
            .iter()
            .find(|id| locked_ids.binary_search(id).is_err())
            .copied()
            .unwrap_or(expected_ids[0]);
        return Err(StoreError::NotFound {
            entity: "SessionTurnCall",
            id: missing_id,
        });
    }
    if locked_calls
        .iter()
        .any(|call| call.permission_decision.action != PermissionAction::Allow)
    {
        return Err(StoreError::Conflict(
            "only explicitly allowed calls may run".to_string(),
        ));
    }
    let mut replan = false;
    for call in &locked_calls {
        use athena_core_control::{
            tool_permission::{authorize_tool_call, DaemonToolTarget, ToolPermissionInputs},
            ToolInvocationMeta, ToolRoutingFacts,
        };
        let prior = &call.permission_decision;
        if prior
            .chain
            .iter()
            .any(|entry| entry == "approved:permission_request")
        {
            let facts =
                ToolRoutingFacts::from_value(&call.routing_facts).map_err(StoreError::Conflict)?;
            if let Some(route) = facts.attachment_route().map_err(StoreError::Conflict)? {
                let current = super::session_attachments::attachment_context_snapshot_tx(
                    &mut tx,
                    route.attachment_id,
                    facts.actor.user_id,
                )
                .await?
                .map(|snapshot| snapshot.pin.tool_route());
                if current.as_ref() != Some(&route) {
                    let mut decision = prior.0.clone();
                    decision
                        .chain
                        .retain(|entry| entry != "approved:permission_request");
                    decision.action = PermissionAction::Deny;
                    decision.reason = Some(
                        "Stale route: the approved checkout changed or is unavailable. Inspect the current checkout and issue a new tool call.".into()
                    );
                    sqlx::query!(
                        "UPDATE session_turn_calls SET permission_decision = $2 WHERE id = $1",
                        call.id,
                        Json(decision) as _
                    )
                    .execute(&mut *tx)
                    .await?;
                    replan = true;
                }
            }
            continue;
        }
        if prior
            .mode
            .parse()
            .is_ok_and(|old: athena_core_control::AgentApprovalMode| old <= mode)
        {
            continue;
        }
        let meta =
            ToolInvocationMeta::from_value(&call.invocation_meta).map_err(StoreError::Conflict)?;
        let facts =
            ToolRoutingFacts::from_value(&call.routing_facts).map_err(StoreError::Conflict)?;
        let target = facts.attachment_route().map_err(StoreError::Conflict)?;
        let decision = authorize_tool_call(&ToolPermissionInputs {
            tool_name: &call.tool_name,
            approval_mode: mode.as_str(),
            routing_error: facts.routing_error.as_deref(),
            daemon_target: match (target, meta.requires_daemon()) {
                (None, true) => DaemonToolTarget::Missing,
                (Some(route), true) if route.materialization_binding_id.is_none() => {
                    DaemonToolTarget::RequiresPreparation
                }
                _ => DaemonToolTarget::Ready,
            },
            invocation_meta: Some(&meta),
        });
        replan |= decision.action != PermissionAction::Allow;
        sqlx::query!(
            "UPDATE session_turn_calls SET permission_decision = $2 WHERE id = $1",
            call.id,
            Json(decision) as _
        )
        .execute(&mut *tx)
        .await?;
    }
    if replan {
        let directive_id = directive_id
            .ok_or_else(|| StoreError::Conflict("Tool turn missing source directive".into()))?;
        super::session_permissions::terminalize_denials_tx(
            &mut tx,
            *session_id,
            *transcript_id,
            directive_id,
            *turn_id,
        )
        .await?;
        tx.commit().await?;
        return Ok(false);
    }
    sqlx::query!(
        "UPDATE session_turn_calls SET state = 'running', started_at = now(), \
             execution_attempt_count = execution_attempt_count + 1 \
         WHERE id = ANY($1) AND state IN ('planned', 'ready')",
        &expected_ids
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Recovery may replay only calls whose durable invocation metadata marks them
/// read-only. Requeue under the same session -> transcript -> turn -> call
/// lifecycle lock chain used by every other turn mutation.
pub async fn requeue_interrupted_read_only_call(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    session_id: Uuid,
    transcript_id: Uuid,
    turn_id: Uuid,
    turn_call_id: Uuid,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    lock_active_turn_for_transcript(&mut tx, session_id, transcript_id, turn_id).await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    let (state, invocation_meta): (String, Value) = athena_core_control_service::query_as_checked!(
        "SELECT state, invocation_meta FROM session_turn_calls \
         WHERE id = $1 AND turn_id = $2 FOR UPDATE",
        turn_call_id,
        turn_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTurnCall",
        id: turn_call_id,
    })?;
    let safely_retryable =
        invocation_meta.get("mutation_tier").and_then(Value::as_str) == Some("read_only");
    if !safely_retryable {
        return Err(StoreError::Validation(
            "only interrupted read-only calls may be requeued".to_string(),
        ));
    }
    if state != "running" {
        tx.commit().await?;
        return Ok(false);
    }
    let updated = sqlx::query!(
        "UPDATE session_turn_calls SET state = 'ready', started_at = NULL \
         WHERE id = $1 AND turn_id = $2 AND state = 'running'",
        turn_call_id,
        turn_id
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(updated.rows_affected() == 1)
}

pub struct DeferredSessionQuestion<'a> {
    pub request_id: &'a str,
    pub payload: &'a Value,
}

pub struct CompleteCallResult<'a> {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub directive_id: Uuid,
    pub turn_id: Uuid,
    pub turn_call_id: Uuid,
    pub tool_index: i32,
    pub state: &'a str,
    pub result_block: &'a Value,
    pub item_payload: &'a Value,
    pub deferred_question: Option<DeferredSessionQuestion<'a>>,
}

/// Persist the durable tool outcome and optional user-interaction barrier in one
/// transaction. A crash can therefore expose neither a partial tool result nor
/// a result whose required question was silently lost.
pub async fn complete_call_result(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    command: CompleteCallResult<'_>,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    let turn = lock_active_turn_for_transcript(
        &mut tx,
        command.session_id,
        command.transcript_id,
        command.turn_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, command.transcript_id)
        .await?;
    if turn.source_directive_id != Some(command.directive_id) {
        return Err(StoreError::Validation(
            "session turn source directive does not match the call result directive".to_string(),
        ));
    }
    require_source_directive(&mut tx, command.transcript_id, command.directive_id).await?;
    require_no_pending_interrupt(&mut tx, command.transcript_id).await?;
    let existing: Option<(String, Option<Value>, i32)> =
        athena_core_control_service::query_as_checked!(
            "SELECT state, result_block, tool_index FROM session_turn_calls \
         WHERE id = $1 AND turn_id = $2 FOR UPDATE",
            command.turn_call_id,
            command.turn_id
        )
        .fetch_optional(&mut *tx)
        .await?;
    let Some((existing_state, existing_result, stored_tool_index)) = existing else {
        return Err(StoreError::NotFound {
            entity: "SessionTurnCall",
            id: command.turn_call_id,
        });
    };
    if stored_tool_index != command.tool_index {
        return Err(StoreError::Validation(
            "session turn call tool index does not match the persisted call".to_string(),
        ));
    }
    if let Some(existing_result) = existing_result {
        if existing_state != command.state || &existing_result != command.result_block {
            return Err(StoreError::Conflict(
                "session turn call already has a different terminal result".to_string(),
            ));
        }
        let has_pending_question: bool = sqlx::query_scalar!(
            "SELECT EXISTS(SELECT 1 FROM session_pending_requests \
             WHERE turn_call_id = $1 AND kind = 'session_question') AS \"value!\"",
            command.turn_call_id
        )
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(has_pending_question);
    }
    if existing_state != "running" {
        return Err(StoreError::Conflict(format!(
            "session turn call is {existing_state}, not running"
        )));
    }
    let updated = sqlx::query!(
        "UPDATE session_turn_calls SET state = $2, result_block = $3, completed_at = now() \
         WHERE id = $1 AND state = 'running' AND result_block IS NULL",
        command.turn_call_id,
        command.state,
        command.result_block
    )
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "session turn call completion claim was lost".to_string(),
        ));
    }

    let mut append =
        super::session_agent_append::AgentAppend::load(&mut tx, command.transcript_id).await?;
    append
        .tool_result(
            &mut tx,
            super::session_agent_append::ToolResult {
                session_id: command.session_id,
                transcript_id: command.transcript_id,
                directive_id: Some(command.directive_id),
                turn_id: command.turn_id,
                call_id: command.turn_call_id,
                payload: command.item_payload,
                origin: super::session_agent_append::ToolResultOrigin::Execution,
            },
        )
        .await?;

    // Only consume an automatic wake when the waiting cell's result is
    // durable. Losing the response, a timeout or rollback leaves it queued.
    if command.item_payload["name"] == "athena_python" && command.item_payload["is_error"] == false
    {
        if let Some(results) = command.item_payload["response_payload"]["waited_turns"].as_array() {
            let receipts = results
                .iter()
                .filter_map(|turn| turn["receipt_id"].as_str())
                .filter_map(|s| Uuid::parse_str(s).ok())
                .collect::<Vec<_>>();
            super::agent_completion::acknowledge_tx(&mut tx, command.transcript_id, &receipts)
                .await?;
        }
    }
    let Some(question) = command.deferred_question else {
        tx.commit().await?;
        return Ok(false);
    };
    let request_id = question.request_id.trim();
    if request_id.is_empty() {
        return Err(StoreError::Validation(
            "session question request_id is required".to_string(),
        ));
    }
    let pending_request_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_pending_requests \
             (id, request_id, turn_id, turn_call_id, kind, state, payload, created_at) \
         VALUES ($1, $2, $3, $4, 'session_question', 'pending', $5, now())",
        pending_request_id,
        request_id,
        command.turn_id,
        command.turn_call_id,
        question.payload
    )
    .execute(&mut *tx)
    .await?;

    append
        .interaction(
            &mut tx,
            super::session_agent_append::Interaction {
                session_id: command.session_id,
                transcript_id: command.transcript_id,
                directive_id: command.directive_id,
                turn_id: command.turn_id,
                call_id: command.turn_call_id,
                request_id: pending_request_id,
                payload: question.payload,
                kind: super::session_agent_append::InteractionKind::SessionQuestion,
            },
        )
        .await?;
    let abandoned = sqlx::query!(
        "UPDATE session_turn_calls SET state = 'abandoned', completed_at = now() \
         WHERE turn_id = $1 AND tool_index > $2 AND state IN ('planned', 'ready', 'running')",
        command.turn_id,
        stored_tool_index
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if abandoned > 0 {
        super::session_agent_items::hide_unrealized_tool_calls_from_model_tx(
            &mut tx,
            &[command.transcript_id],
        )
        .await?;
        sqlx::query!(
            "UPDATE session_transcripts \
             SET context_generation = context_generation + 1 WHERE id = $1",
            command.transcript_id
        )
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query!(
        "UPDATE session_turns SET phase = 'waiting_session_question' WHERE id = $1",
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
    tx.commit().await?;
    Ok(true)
}

pub struct PersistCompactionCheckpoint<'a> {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub model_route_id: Uuid,
    pub directive_id: Option<Uuid>,
    pub summary_text: &'a str,
    pub loaded_skills: &'a Value,
    pub active_tools: &'a Value,
    pub covers_through_seq: i32,
    pub source_message_count: i32,
    pub tail_message_count: i32,
    pub preserved_recent_message_count: i32,
    pub strategy: &'a str,
    pub usage: Option<CompactionUsage>,
}

pub(super) fn compaction_summary_cutoff(item_seq: i32, payload: &Value) -> Result<i32, StoreError> {
    let cutoff = payload
        .get("covers_through_seq")
        .and_then(Value::as_i64)
        .and_then(|value| i32::try_from(value).ok())
        .filter(|value| *value > 0 && *value < item_seq)
        .ok_or_else(|| {
            StoreError::Conflict("compaction summary has an invalid durable cutoff".to_string())
        })?;
    Ok(cutoff)
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct CompactionUsage {
    pub model_id: Uuid,
    pub model_route_id: Uuid,
    pub inference_connection_id: Uuid,
    #[serde(rename = "usage_pricing_status")]
    pub pricing_status: CompactionPricing,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_write_tokens: i64,
    pub reasoning_output_tokens: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactionPricing {
    Pending,
    External,
}

pub struct CompactionUsageOutbox {
    pub item_id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub lab_id: Uuid,
    pub usage: CompactionUsage,
}

impl CompactionUsage {
    fn validate(&self) -> Result<(), StoreError> {
        if [
            self.input_tokens,
            self.output_tokens,
            self.cache_read_tokens,
            self.cache_write_tokens,
            self.reasoning_output_tokens,
        ]
        .iter()
        .any(|count| *count < 0)
        {
            return Err(StoreError::Validation(
                "compaction usage token counts must be nonnegative".to_string(),
            ));
        }
        Ok(())
    }
}

pub async fn load_compaction_usage(
    pool: &PgPool,
    transcript_id: Uuid,
    covers_through_seq: i32,
) -> Result<Option<CompactionUsageOutbox>, StoreError> {
    let row = sqlx::query!(
        "SELECT item.id AS item_id, item.session_id, transcript.user_id, session.lab_id, item.payload
         FROM session_transcript_items item
         JOIN athena_sessions session ON session.id = item.session_id
         JOIN session_transcripts transcript ON transcript.id = item.transcript_id AND transcript.session_id = item.session_id
         WHERE item.transcript_id = $1 AND item.kind = 'compaction_summary'
           AND (item.payload->>'covers_through_seq')::integer = $2
         ORDER BY item.seq DESC LIMIT 1", transcript_id, covers_through_seq)
        .fetch_one(pool).await?;
    if row.payload.get("usage_metered_at").is_some() {
        return Ok(None);
    }
    let Some(usage) = row.payload.get("usage").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let usage: CompactionUsage = serde_json::from_value(usage.clone()).map_err(|error| {
        StoreError::Validation(format!("invalid compaction usage outbox: {error}"))
    })?;
    usage.validate()?;
    Ok(Some(CompactionUsageOutbox {
        item_id: row.item_id,
        session_id: row.session_id,
        user_id: row.user_id,
        lab_id: row.lab_id,
        usage,
    }))
}

pub async fn pending_compaction_usage(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<(Uuid, i32)>, sqlx::Error> {
    athena_core_control_service::query_as_checked!(
        "SELECT transcript_id, (payload->>'covers_through_seq')::integer \
         FROM session_transcript_items \
         WHERE kind = 'compaction_summary' \
           AND jsonb_typeof(payload->'usage') = 'object' \
           AND NOT (payload ? 'usage_metered_at') \
         ORDER BY created_at ASC LIMIT $1",
        limit.clamp(1, 1000)
    )
    .fetch_all(pool)
    .await
}

pub async fn acknowledge_compaction_usage(pool: &PgPool, item_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query!(
        "UPDATE session_transcript_items \
         SET payload = jsonb_set(payload, '{usage_metered_at}', to_jsonb(now()), true) \
         WHERE id = $1 AND kind = 'compaction_summary'",
        item_id
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// Persist an idempotent compaction checkpoint. The transcript row is the
/// serialization lock; stale or duplicate proposals are ignored. Returns
/// whether the checkpoint was installed.
pub async fn persist_compaction_checkpoint(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    command: PersistCompactionCheckpoint<'_>,
) -> Result<bool, StoreError> {
    let summary_text = command.summary_text.trim();
    if summary_text.is_empty() {
        return Err(StoreError::Validation(
            "compaction summary must not be empty".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    super::session_lifecycle::lock_active_transcript_for_session(
        &mut tx,
        command.session_id,
        command.transcript_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, command.transcript_id)
        .await?;
    require_current_turn_model(
        &mut tx,
        command.session_id,
        command.transcript_id,
        command.model_route_id,
    )
    .await?;
    if let Some(directive_id) = command.directive_id {
        require_source_directive(&mut tx, command.transcript_id, directive_id).await?;
    }
    require_no_pending_interrupt(&mut tx, command.transcript_id).await?;
    let max_item_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) AS \"value!\" FROM session_transcript_items WHERE transcript_id = $1",
        command.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if command.covers_through_seq <= 0 || command.covers_through_seq > max_item_seq {
        return Err(StoreError::Validation(format!(
            "compaction cutoff {} is outside transcript range 1..={max_item_seq}",
            command.covers_through_seq
        )));
    }
    let latest: Option<(i32, Value)> = athena_core_control_service::query_as_checked!(
        "SELECT seq, payload FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'compaction_summary' \
         ORDER BY seq DESC LIMIT 1",
        command.transcript_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let latest_cutoff = latest
        .as_ref()
        .map(|(seq, payload)| compaction_summary_cutoff(*seq, payload))
        .transpose()?
        .unwrap_or(0);
    if command.covers_through_seq <= latest_cutoff {
        tx.commit().await?;
        return Ok(false);
    }
    let usage = command
        .usage
        .map(|usage| {
            usage.validate()?;
            serde_json::to_value(usage).map_err(|error| StoreError::Validation(error.to_string()))
        })
        .transpose()?;
    let event_payload = serde_json::json!({
        "mode": "pre_turn",
        "summary_kind": "compaction_summary",
        "covers_through_seq": command.covers_through_seq,
        "source_message_count": command.source_message_count,
        "tail_message_count": command.tail_message_count,
        "preserved_recent_message_count": command.preserved_recent_message_count,
        "loaded_skill_count": command.loaded_skills.as_array().map(Vec::len).unwrap_or(0),
        "active_tool_count": command.active_tools.as_array().map(Vec::len).unwrap_or(0),
        "strategy": command.strategy,
        "usage": &usage,
    });
    let event_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"value!\" FROM session_events WHERE transcript_id = $1",
        command.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let event_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_events \
             (id, transcript_id, seq, kind, directive_id, payload, created_at) \
         VALUES ($1, $2, $3, 'transcript_compacted', $4, $5, now())",
        event_id,
        command.transcript_id,
        event_seq,
        command.directive_id,
        &event_payload
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_transcripts SET context_generation = context_generation + 1 \
         WHERE id = $1",
        command.transcript_id
    )
    .execute(&mut *tx)
    .await?;
    let item_seq: i32 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) + 1 AS \"value!\" FROM session_transcript_items WHERE transcript_id = $1",
        command.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let context_baseline = sqlx::query_scalar!(
        "SELECT payload->'facts' FROM session_transcript_items WHERE transcript_id = $1 AND kind = 'session_context' AND visible_to_model AND seq <= $2 ORDER BY seq DESC LIMIT 1",
        command.transcript_id,
        command.covers_through_seq
    ).fetch_optional(&mut *tx).await?.flatten();
    let item_payload = serde_json::json!({
        "summary": summary_text,
        "session_context": context_baseline,
        "loaded_skills": command.loaded_skills,
        "active_tools": command.active_tools,
        "covers_through_seq": command.covers_through_seq,
        "source_message_count": command.source_message_count,
        "tail_message_count": command.tail_message_count,
        "preserved_recent_message_count": command.preserved_recent_message_count,
        "strategy": command.strategy,
        "usage": &usage,
    });
    sqlx::query!(
        "INSERT INTO session_transcript_items \
             (id, session_id, transcript_id, seq, source_event_id, role, kind, payload, \
              visible_to_ui, visible_to_model, created_at) \
         VALUES ($1, $2, $3, $4, $5, 'system', 'compaction_summary', $6, false, true, now())",
        Uuid::new_v4(),
        command.session_id,
        command.transcript_id,
        item_seq,
        event_id,
        &item_payload
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Park the turn in an approval or question phase, or complete it.
pub async fn set_turn_phase(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    turn_id: Uuid,
    phase: &str,
    completed: bool,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let target = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid),
        "SELECT session_id, transcript_id FROM session_turns WHERE id = $1",
        turn_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTurn",
        id: turn_id,
    })?;
    super::session_lifecycle::lock_active_transcript_for_session(&mut tx, target.0, target.1)
        .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, target.1).await?;
    let locked_turn = sqlx::query_scalar!(
        "SELECT id FROM session_turns \
         WHERE id = $1 AND session_id = $2 AND transcript_id = $3 \
         FOR UPDATE",
        turn_id,
        target.0,
        target.1
    )
    .fetch_optional(&mut *tx)
    .await?;
    if locked_turn.is_none() {
        return Err(StoreError::NotFound {
            entity: "SessionTurn",
            id: turn_id,
        });
    }
    if completed {
        sqlx::query!(
            "UPDATE session_turns SET phase = $2, completed_at = now() WHERE id = $1",
            turn_id,
            phase,
        )
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query!(
            "UPDATE session_turns SET phase = $2 WHERE id = $1",
            turn_id,
            phase,
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}
