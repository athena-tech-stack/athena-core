//! The turn driver — the per-transcript lease loop that joins the landed
//! pieces: the queue store, the pure claim plan, the phase machine, the worker
//! gateway, and the turn store. This module is the loop's choreography.

use crate::edition::EditionExtension;
use crate::runtime::{json_object_to_value, json_to_object};
use crate::session_tool_executor::SessionToolExecutor;
use athena_core_control::turn_call_planning::{
    plan_turn_call, CallPlanInputs, PlannedCall, SessionAttachmentRoute, ToolActorRoute,
};
use athena_core_control::turn_phase_machine::{DirectiveOutcome, PhaseDecision};
use athena_core_control::{
    estimated_session_context_tokens, session_context_static_bytes, session_tool_catalog_records,
    session_tool_record, tool_dispatch_kind, validate_and_classify_session_tool,
    visible_session_tool_revisions, SessionToolInputError, ToolInvocationMeta, ToolRoutingFacts,
};
use athena_core_control_service::store::{
    session_directives as queue, session_permissions as permissions,
    session_runtime_claims as runtime_claims, session_turns as turns, PgCoreControlStore,
    StoreError,
};
use athena_runtime_plane::{
    assistant_text_stream_id, session_assistant_text_reset_stream_payload,
    session_compaction_notice_stream_payload,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use futures_util::future::join_all;
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

pub mod model_access;
use crate::accounting as usage;

pub const MODULE_OWNER: &str = "turn driver";

mod compaction;
mod diagnostics;
mod inference_admission;
mod session_context;
mod transcript_queue;
use compaction::{context_pressure_tokens, maybe_compact_before_turn, CompactionAdmission};
use transcript_queue::{
    admit_pending_ingress_after_tool_frontier, apply_pending_interrupt, is_interrupt_pending,
    publish_transcript_state,
};
pub use transcript_queue::{
    advance_step, claim_step, complete_step, notify_transcript_scheduler, DriverStep,
};

#[derive(Debug, Clone, Copy)]
pub struct TurnDriverConfig {
    pub transcript_capacity_per_replica: usize,
    pub scheduler_interval: std::time::Duration,
    pub claim_lease_ttl: std::time::Duration,
    pub claim_heartbeat: std::time::Duration,
}

impl From<&crate::config::RuntimeConfig> for TurnDriverConfig {
    fn from(runtime: &crate::config::RuntimeConfig) -> Self {
        Self {
            transcript_capacity_per_replica: runtime.transcript_capacity_per_replica,
            scheduler_interval: runtime.transcript_scheduler_interval,
            claim_lease_ttl: runtime.transcript_claim_lease_ttl,
            claim_heartbeat: runtime.transcript_claim_heartbeat,
        }
    }
}

// ---------------------------------------------------------------------------
// The Rust dispatch arm: durable context is selected once and embedded in the
// assignment before the worker receives the task.
// ---------------------------------------------------------------------------

use crate::runtime::{RuntimeWorkerGateway, SessionDeltaTarget};
use athena_proto::runtime::worker::v1 as worker_pb;

pub(crate) const MODEL_TOOL_RESULT_BYTE_LIMIT: usize = 12_000;

/// The dispatch inputs the driver resolves before sending the spec.
pub struct ModelTurnDispatch<'a> {
    pub transcript_id: Uuid,
    pub directive_id: Uuid,
    pub stream_occurrence_id: Uuid,
    pub model_access: &'a model_access::ResolvedModelAccess,
    pub thinking: Option<&'a athena_core_control::inference::ThinkingChoice>,
    pub directive_kind: &'a str,
    pub context_inputs: worker_pb::TurnContextInputs,
    pub sample_index: u64,
    pub context_limit_recovery_attempt: u32,
    pub provider_attempt: u32,
}

fn model_turn_task_id(
    transcript_id: Uuid,
    directive_id: Uuid,
    sample_index: u64,
    context_limit_recovery_attempt: u32,
    provider_attempt: u32,
) -> String {
    format!(
        "turn:{}:{}:{}:{}:{}",
        transcript_id, directive_id, sample_index, context_limit_recovery_attempt, provider_attempt,
    )
}

/// Dispatch a self-contained model turn. Its outcome carries the
/// ModelTurnResult that Rust validates and persists.
#[derive(Debug, thiserror::Error)]
pub enum ModelTurnDispatchError {
    #[error(transparent)]
    Contract(#[from] StoreError),
    #[error(transparent)]
    Receipt(StoreError),
    #[error(transparent)]
    Assignment(#[from] crate::runtime::AssignmentError),
}

async fn dispatch_model_turn(
    gateway: &RuntimeWorkerGateway,
    dispatch: ModelTurnDispatch<'_>,
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    receipt: Option<athena_core_control_service::store::session_context_updates::SampleReceipt>,
) -> Result<crate::runtime::AssignedTask, ModelTurnDispatchError> {
    let spec = model_turn_spec(&dispatch)?;
    let task_id = model_turn_task_id(
        dispatch.transcript_id,
        dispatch.directive_id,
        dispatch.sample_index,
        dispatch.context_limit_recovery_attempt,
        dispatch.provider_attempt,
    );
    let slot = gateway.reserve_model_turn(&spec).await?;
    slot.check_ready(&task_id)?;
    if let Some(receipt) = receipt {
        receipt
            .commit(pool, claim)
            .await
            .map_err(ModelTurnDispatchError::Receipt)?;
    }
    let assignment = slot.ready(task_id).await?;
    Ok(assignment.send(
        worker_pb::assign_task::Spec::ModelTurn(spec),
        Some(SessionDeltaTarget {
            transcript_id: dispatch.transcript_id,
            directive_id: dispatch.directive_id,
            stream_occurrence_id: dispatch.stream_occurrence_id,
        }),
    ))
}

fn model_turn_spec(
    dispatch: &ModelTurnDispatch<'_>,
) -> Result<worker_pb::ModelTurnSpec, StoreError> {
    if dispatch.context_inputs.context_generation < 1 {
        return Err(StoreError::Validation(
            "model turn has no context generation".to_string(),
        ));
    }
    Ok(worker_pb::ModelTurnSpec {
        inference_target: Some(inference_target_from_access(
            dispatch.model_access,
            dispatch.thinking,
        )?),
        directive_kind: dispatch.directive_kind.to_string(),
        context_inputs: Some(dispatch.context_inputs.clone()),
        prompt_cache_key: format!(
            "athena:{}:{}",
            dispatch.transcript_id, dispatch.context_inputs.context_generation
        ),
    })
}

fn inference_target_from_access(
    access: &model_access::ResolvedModelAccess,
    thinking: Option<&athena_core_control::inference::ThinkingChoice>,
) -> Result<worker_pb::InferenceTarget, StoreError> {
    let adapter = crate::runtime::inference_adapter_from_storage(&access.adapter)
        .map_err(StoreError::Validation)?;
    let auth_scheme = crate::runtime::inference_auth_scheme_from_storage(&access.auth_mode)
        .map_err(StoreError::Validation)?;
    Ok(worker_pb::InferenceTarget {
        thinking: thinking.cloned().map(crate::inference_thinking::to_wire),
        route_id: access.model_route_id.to_string(),
        adapter: adapter as i32,
        endpoint_url: access.endpoint_url.clone(),
        model_key: access.model_key.clone(),
        auth_scheme: auth_scheme as i32,
        ephemeral_credential: access.credential.clone().unwrap_or_default(),
        auth_header_name: access.auth_header_name.clone().unwrap_or_default(),
    })
}

fn required_context_object(
    value: Value,
    field: &'static str,
) -> Result<worker_pb::JsonObject, StoreError> {
    json_to_object(value).map_err(|error| StoreError::Conflict(format!("{field} {error}")))
}

fn canonical_message_attachments(
    payload: &mut serde_json::Map<String, Value>,
) -> Result<(), StoreError> {
    if let Some(attachments) = payload.get_mut("attachments") {
        let messages =
            athena_core_control_service::store::message_attachments::snapshots_from_native(
                attachments,
            )
            .map_err(StoreError::Internal)?;
        *attachments = Value::Array(
            messages
                .iter()
                .map(athena_proto::json::to_value)
                .collect::<Result<_, _>>()
                .map_err(|error| StoreError::Internal(error.to_string()))?,
        );
    }
    Ok(())
}

/// Project durable tool results once for model context: ordinary content is
/// bounded, while canonical skill bodies and tool-search activation JSON remain whole.
fn worker_transcript_payload(kind: &str, payload: Value) -> Value {
    if kind != "tool_result" {
        return payload;
    }
    let Value::Object(mut durable) = payload else {
        return payload;
    };
    let exact_content = matches!(
        durable.get("name").and_then(Value::as_str),
        Some("athena_skill" | "tool_search")
    );
    if !exact_content {
        if let Some(Value::String(content)) = durable.get_mut("content") {
            bound_model_tool_result_content(content);
        }
    }
    let mut model_context = serde_json::Map::new();
    for field in [
        "tool_use_id",
        "name",
        "content",
        "is_error",
        "model_tool_format",
    ] {
        if let Some(value) = durable.remove(field) {
            model_context.insert(field.to_string(), value);
        }
    }
    Value::Object(model_context)
}

fn bound_model_tool_result_content(content: &mut String) {
    let original_bytes = content.len();
    if original_bytes <= MODEL_TOOL_RESULT_BYTE_LIMIT {
        return;
    }
    let marker = format!(
        "\n\n[Tool result truncated for model context; original size: {original_bytes} bytes.]\n\n"
    );
    let available = MODEL_TOOL_RESULT_BYTE_LIMIT.saturating_sub(marker.len());
    let head_budget = available * 2 / 3;
    let tail_budget = available - head_budget;
    let mut head_end = head_budget;
    while !content.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let mut tail_start = original_bytes - tail_budget;
    while !content.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    *content = format!("{}{marker}{}", &content[..head_end], &content[tail_start..]);
}

fn worker_context_transcript_item(
    item: turns::TurnContextTranscriptItem,
) -> Result<worker_pb::TurnContextTranscriptItem, StoreError> {
    let mut payload = worker_transcript_payload(&item.kind, item.payload);
    if item.kind == "session_context" {
        let fields = payload.as_object_mut().ok_or_else(|| {
            StoreError::Internal("session context payload is not an object".into())
        })?;
        let session_context_change = if let Some(initial) = fields.remove("initial") {
            worker_pb::SessionContextChange {
                initial: Some(required_context_object(initial, "session context initial")?),
                updated: None,
                removed: Vec::new(),
            }
        } else {
            let updated = fields.remove("updated").ok_or_else(|| {
                StoreError::Internal("session context delta is missing updated object".into())
            })?;
            let removed = fields
                .remove("removed")
                .map(|value| {
                    serde_json::from_value::<Vec<String>>(value).map_err(|error| {
                        StoreError::Internal(format!(
                            "session context delta removed list is invalid: {error}"
                        ))
                    })
                })
                .transpose()?
                .unwrap_or_default();
            worker_pb::SessionContextChange {
                initial: None,
                updated: Some(required_context_object(updated, "session context updated")?),
                removed,
            }
        };
        return Ok(worker_pb::TurnContextTranscriptItem {
            seq: item.seq,
            kind: item.kind,
            payload: None,
            role: item.role,
            turn_id: item.turn_id,
            session_context_change: Some(session_context_change),
        });
    }
    if item.kind == "user_message" {
        let fields = payload
            .as_object_mut()
            .ok_or_else(|| StoreError::Internal("user message payload is not an object".into()))?;
        canonical_message_attachments(fields)?;
    }
    Ok(worker_pb::TurnContextTranscriptItem {
        seq: item.seq,
        kind: item.kind,
        payload: Some(required_context_object(payload, "transcript payload")?),
        role: item.role,
        turn_id: item.turn_id,
        session_context_change: None,
    })
}

fn worker_context_inputs(
    inputs: turns::TurnContextInputs,
    visible_tool_revisions: &std::collections::BTreeMap<String, String>,
) -> Result<worker_pb::TurnContextInputs, StoreError> {
    Ok(worker_pb::TurnContextInputs {
        transcript_items: inputs
            .transcript_items
            .into_iter()
            .map(worker_context_transcript_item)
            .collect::<Result<_, StoreError>>()?,
        latest_summary: inputs
            .latest_summary
            .map(|summary| required_context_object(summary, "compaction summary"))
            .transpose()?,
        provider_state: inputs
            .provider_state
            .map(|state| required_context_object(state, "provider state"))
            .transpose()?,
        context_generation: inputs.context_generation,
        selected_tools: selected_tool_records(visible_tool_revisions)
            .map(|record| worker_pb::SelectedTool {
                tool_id: record.tool_id,
                revision: record.revision,
            })
            .collect(),
    })
}

#[derive(Clone)]
struct ResolvedAgentStep {
    thinking: Option<athena_core_control::inference::ThinkingChoice>,
    approval_mode: String,
    /// Ordered history and the tool selection sent to the provider worker.
    context_inputs: worker_pb::TurnContextInputs,
    actor: ToolActorRoute,
    /// Exact ordered attachment snapshot from the same repeatable-read
    /// transaction as `context_inputs`.
    attachments: Vec<SessionAttachmentRoute>,
    /// Exact name/revision set projected into this provider request.
    visible_tool_revisions: std::collections::BTreeMap<String, String>,
}

fn resolved_agent_step(inputs: turns::TurnContextInputs) -> Result<ResolvedAgentStep, StoreError> {
    let visible_tool_revisions = sampled_visible_tool_revisions(&inputs);
    let actor = ToolActorRoute {
        session_id: inputs.actor.session_id,
        transcript_id: inputs.actor.transcript_id,
        user_id: inputs.actor.user_id,
    };
    let attachments = inputs
        .attachment_pins
        .iter()
        .map(|pin| pin.tool_route())
        .collect();
    Ok(ResolvedAgentStep {
        thinking: inputs.thinking.clone(),
        approval_mode: inputs.approval_mode.clone(),
        context_inputs: worker_context_inputs(inputs, &visible_tool_revisions)?,
        actor,
        attachments,
        visible_tool_revisions,
    })
}

fn selected_tool_records(
    visible_tool_revisions: &std::collections::BTreeMap<String, String>,
) -> impl Iterator<Item = athena_core_control::SessionToolRecord> + '_ {
    session_tool_catalog_records()
        .into_iter()
        .filter(|record| visible_tool_revisions.get(&record.name) == Some(&record.revision))
}

fn sampled_visible_tool_revisions(
    inputs: &turns::TurnContextInputs,
) -> std::collections::BTreeMap<String, String> {
    let mut activation_payloads = Vec::new();
    if let Some(summary) = inputs.latest_summary.as_ref() {
        activation_payloads.push(summary.clone());
    }
    for item in &inputs.transcript_items {
        if item.kind != "tool_result"
            || item.payload.get("name").and_then(Value::as_str) != Some("tool_search")
            || item
                .payload
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        {
            continue;
        }
        if let Some(payload) = item
            .payload
            .get("response_payload")
            .filter(|value| value.is_object())
        {
            activation_payloads.push(payload.clone());
        }
    }
    visible_session_tool_revisions(activation_payloads.iter())
}

async fn read_resolved_agent_step(
    pool: &PgPool,
    session_id: Uuid,
    transcript_id: Uuid,
    model_route_id: Uuid,
) -> Result<ResolvedAgentStep, StoreError> {
    let inputs = turns::turn_context_inputs(pool, session_id, transcript_id).await?;
    if inputs.model_route_id != model_route_id {
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    resolved_agent_step(inputs)
}

// ---------------------------------------------------------------------------
// The loop: one directive driven end to end — claim, dispatch the ref,
// persist the worker's result as the turn, advance the machine, complete.
// The per-transcript lease loop runs this until the queue is dry.
// ---------------------------------------------------------------------------

use crate::runtime::TaskOutcome;

mod directive_context;
use directive_context::*;

mod model_loop;
use model_loop::*;

#[derive(Debug)]
pub(super) enum AwaitTaskOutcome {
    Finished(TaskOutcome),
    Interrupted { interrupt_directive_id: Uuid },
    DriverStopped,
}

async fn cancel_assigned_task<F>(
    gateway: &RuntimeWorkerGateway,
    transcript_id: Uuid,
    worker_session_id: &str,
    task_id: &str,
    mut outcome: std::pin::Pin<&mut F>,
    reason: &str,
) where
    F: std::future::Future<Output = TaskOutcome>,
{
    if let Err(error) = gateway
        .cancel_task(worker_session_id, task_id.to_string(), reason)
        .await
    {
        tracing::warn!(%error, %transcript_id, task_id,
            "could not signal worker task cancellation");
    }
    if tokio::time::timeout(std::time::Duration::from_secs(2), &mut outcome)
        .await
        .is_err()
    {
        tracing::warn!(%transcript_id, task_id, worker_session_id,
            "worker ignored cancellation grace; fencing worker session");
        gateway.retire_worker_session(worker_session_id).await;
    }
}

async fn observe_provider_task(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    claim: &runtime_claims::TranscriptDriverClaim,
    activity: runtime_claims::ProviderActivity,
    assigned: crate::runtime::AssignedTask,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<AwaitTaskOutcome, StoreError> {
    let task_id = assigned.task_id().to_string();
    let worker_session_id = assigned.worker_session_id().to_string();
    if let Err(error) = runtime_claims::set_provider_activity(pool, claim, Some(activity)).await {
        let outcome = assigned.outcome();
        tokio::pin!(outcome);
        cancel_assigned_task(
            gateway,
            claim.transcript_id,
            &worker_session_id,
            &task_id,
            outcome.as_mut(),
            "transcript driver could not record provider activity",
        )
        .await;
        return Err(error);
    }
    let result = await_task_outcome_or_interrupt(
        pool,
        gateway,
        claim.transcript_id,
        &worker_session_id,
        &task_id,
        assigned,
        driver_stop,
    )
    .await;
    runtime_claims::set_provider_activity(pool, claim, None).await?;
    result
}

async fn await_task_outcome_or_interrupt(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    transcript_id: Uuid,
    worker_session_id: &str,
    task_id: &str,
    assigned: crate::runtime::AssignedTask,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<AwaitTaskOutcome, StoreError> {
    let outcome = assigned.outcome();
    tokio::pin!(outcome);
    let mut ticker = tokio::time::interval(std::time::Duration::from_millis(100));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Do not issue a query on the interval's immediate first tick; the task has
    // just been assigned and no interrupt can predate its primary directive.
    ticker.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = driver_stop.cancelled() => {
                cancel_assigned_task(
                    gateway,
                    transcript_id,
                    worker_session_id,
                    task_id,
                    outcome.as_mut(),
                    "transcript driver ownership ended",
                ).await;
                return Ok(AwaitTaskOutcome::DriverStopped);
            }
            result = &mut outcome => return Ok(AwaitTaskOutcome::Finished(result)),
            _ = ticker.tick() => {
                if let Some(interrupt_directive_id) = queue::pending_interrupt_id(pool, transcript_id).await? {
                    cancel_assigned_task(
                        gateway,
                        transcript_id,
                        worker_session_id,
                        task_id,
                        outcome.as_mut(),
                        "session interrupt committed",
                    ).await;
                    return Ok(AwaitTaskOutcome::Interrupted { interrupt_directive_id });
                }
            }
        }
    }
}

fn usage_i64(value: u64, field: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| {
        StoreError::Validation(format!("provider {field} exceeds the durable token range"))
    })
}

fn canonical_turn_disposition(
    result: &worker_pb::ModelTurnResult,
) -> Result<(&'static str, &'static str), StoreError> {
    let disposition = worker_pb::ModelTurnDisposition::try_from(result.disposition)
        .map_err(|_| StoreError::Validation("unknown model turn disposition".to_string()))?;
    let truncation = worker_pb::TruncationReason::try_from(result.truncation_reason)
        .map_err(|_| StoreError::Validation("unknown model truncation reason".to_string()))?;
    match (disposition, truncation) {
        (worker_pb::ModelTurnDisposition::Complete, worker_pb::TruncationReason::None) => {
            Ok(("complete", "none"))
        }
        (worker_pb::ModelTurnDisposition::Continue, worker_pb::TruncationReason::None) => {
            Ok(("continue", "none"))
        }
        (worker_pb::ModelTurnDisposition::Truncated, worker_pb::TruncationReason::OutputLimit) => {
            Ok(("truncated", "output_limit"))
        }
        (worker_pb::ModelTurnDisposition::Truncated, worker_pb::TruncationReason::ContextLimit) => {
            Ok(("truncated", "context_limit"))
        }
        (worker_pb::ModelTurnDisposition::Unspecified, _) => Err(StoreError::Validation(
            "worker omitted the model turn disposition".to_string(),
        )),
        _ => Err(StoreError::Validation(
            "model turn disposition and truncation reason disagree".to_string(),
        )),
    }
}

/// One provider-observed tool call. The runtime worker transports model output;
/// it does not classify or authorize it. Rust validates and classifies these
/// calls against the release-owned catalog before any route is resolved.
#[derive(Clone, Debug, PartialEq)]
struct ObservedToolCall {
    tool_index: i32,
    tool_use_id: Option<String>,
    tool_name: String,
    tool_input: Value,
    model_tool_format: String,
    input_error: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
struct ClassifiedToolCall {
    observed: ObservedToolCall,
    invocation_meta: Result<ToolInvocationMeta, SessionToolInputError>,
}

fn validate_model_content_blocks(
    content_blocks: &[worker_pb::ModelContentBlock],
) -> Result<(), StoreError> {
    let mut terminal_tool: Option<&str> = None;
    for (ordinal, block) in content_blocks.iter().enumerate() {
        match block.kind.as_ref() {
            Some(worker_pb::model_content_block::Kind::Text(text)) => {
                if text.text.is_empty() {
                    return Err(StoreError::Validation(format!(
                        "provider text block {ordinal} has no text"
                    )));
                }
                if !text.stream_key.is_empty() && text.stream_key.trim().is_empty() {
                    return Err(StoreError::Validation(format!(
                        "provider text block {ordinal} has an invalid stream key"
                    )));
                }
            }
            Some(worker_pb::model_content_block::Kind::ToolCall(call)) => {
                if let Some(terminal_tool) = terminal_tool {
                    return Err(StoreError::Validation(format!(
                        "provider emitted tool call '{}' after terminal-barrier tool '{terminal_tool}'",
                        call.tool_name
                    )));
                }
                if call.tool_name == "request_user_input" {
                    terminal_tool = Some(call.tool_name.as_str());
                }
            }
            Some(worker_pb::model_content_block::Kind::ProviderReplay(replay)) => {
                let adapter =
                    worker_pb::InferenceAdapter::try_from(replay.adapter).map_err(|_| {
                        StoreError::Validation(format!(
                            "provider replay block {ordinal} has an unknown inference adapter"
                        ))
                    })?;
                if adapter == worker_pb::InferenceAdapter::Unspecified {
                    return Err(StoreError::Validation(format!(
                        "provider replay block {ordinal} omitted its inference adapter"
                    )));
                }
                let payload: Value = serde_json::from_slice(&replay.provider_payload_json_utf8)
                    .map_err(|_| {
                        StoreError::Validation(format!(
                            "provider replay block {ordinal} is not valid JSON"
                        ))
                    })?;
                let Some(payload) = payload.as_object() else {
                    return Err(StoreError::Validation(format!(
                        "provider replay block {ordinal} is not a JSON object"
                    )));
                };
                let payload_type = payload
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let valid_type = match adapter {
                    worker_pb::InferenceAdapter::AnthropicMessages => {
                        matches!(payload_type, "thinking" | "redacted_thinking")
                    }
                    worker_pb::InferenceAdapter::OpenaiResponses => {
                        matches!(payload_type, "reasoning" | "phase")
                    }
                    worker_pb::InferenceAdapter::OpenaiChatCompletions => {
                        matches!(
                            payload_type,
                            "tool_call_extra_content" | "reasoning_details"
                        )
                    }
                    worker_pb::InferenceAdapter::Unspecified => false,
                };
                if !valid_type {
                    return Err(StoreError::Validation(format!(
                        "provider replay block {ordinal} has an unsupported payload type"
                    )));
                }
            }
            None => {
                return Err(StoreError::Validation(format!(
                    "provider content block {ordinal} omitted its kind"
                )))
            }
        }
    }
    Ok(())
}

fn observed_tool_calls(
    content_blocks: &[worker_pb::ModelContentBlock],
) -> Result<Vec<ObservedToolCall>, StoreError> {
    let mut calls = Vec::new();
    for block in content_blocks {
        let Some(worker_pb::model_content_block::Kind::ToolCall(call)) = block.kind.as_ref() else {
            continue;
        };

        let tool_use_id = (!call.tool_use_id.trim().is_empty()).then(|| call.tool_use_id.clone());
        let tool_name = call.tool_name.clone();
        let (tool_input, wire_input_error) =
            match serde_json::from_slice::<Value>(&call.input_json_utf8) {
                Ok(Value::Object(map)) => (Value::Object(map), None),
                Ok(_) => (
                    json!({}),
                    Some("tool input must be a JSON object".to_string()),
                ),
                Err(_) => (json!({}), Some("tool input must be valid JSON".to_string())),
            };
        let input_error = if tool_name.trim().is_empty() {
            Some("tool name is required".to_string())
        } else if tool_use_id.is_none() {
            Some("tool use id is required".to_string())
        } else {
            wire_input_error
        };
        calls.push(ObservedToolCall {
            tool_index: i32::try_from(calls.len()).map_err(|_| {
                StoreError::Validation("provider emitted too many tool calls".to_string())
            })?,
            tool_use_id,
            tool_name,
            tool_input,
            model_tool_format: (!call.model_tool_format.trim().is_empty())
                .then(|| call.model_tool_format.clone())
                .unwrap_or_else(|| "function".to_string()),
            input_error,
        });
    }
    Ok(calls)
}

fn classify_tool_calls(
    calls: Vec<ObservedToolCall>,
    visible_tool_revisions: &std::collections::BTreeMap<String, String>,
) -> Vec<ClassifiedToolCall> {
    calls
        .into_iter()
        .map(|mut observed| {
            if observed.input_error.is_none() {
                if let Some(record) = session_tool_record(&observed.tool_name) {
                    if visible_tool_revisions.get(&record.name) != Some(&record.revision) {
                        observed.input_error = Some(format!(
                            "Tool '{}' was not available in the sampled tool schema.",
                            observed.tool_name
                        ));
                    }
                }
            }
            ClassifiedToolCall {
                invocation_meta: validate_and_classify_session_tool(
                    &observed.tool_name,
                    &observed.tool_input,
                ),
                observed,
            }
        })
        .collect()
}

#[derive(Clone, Default)]
struct ResolvedCallRoute {
    attachment: Option<SessionAttachmentRoute>,
    routing_error: Option<String>,
}

fn resolve_call_routes(
    step: &ResolvedAgentStep,
    calls: &[ClassifiedToolCall],
) -> Vec<ResolvedCallRoute> {
    let mut routes = Vec::with_capacity(calls.len());
    for call in calls {
        if call.observed.input_error.is_some() {
            routes.push(ResolvedCallRoute::default());
            continue;
        }
        let Ok(meta) = &call.invocation_meta else {
            routes.push(ResolvedCallRoute::default());
            continue;
        };
        match athena_core_control::resolve_tool_attachment_route(
            meta,
            &call.observed.tool_input,
            &step.attachments,
        ) {
            Ok(attachment) => routes.push(ResolvedCallRoute {
                attachment,
                routing_error: None,
            }),
            Err(message) => routes.push(ResolvedCallRoute {
                attachment: None,
                routing_error: Some(message),
            }),
        }
    }
    routes
}

fn build_planned_calls(
    calls: &[ClassifiedToolCall],
    approval_mode: &str,
    actor: ToolActorRoute,
    attachment_snapshot: &[SessionAttachmentRoute],
    routes: &[ResolvedCallRoute],
) -> Vec<PlannedCall> {
    calls
        .iter()
        .enumerate()
        .map(|(index, call)| {
            let observed = &call.observed;
            plan_turn_call(CallPlanInputs {
                tool_index: observed.tool_index,
                tool_use_id: observed.tool_use_id.as_deref(),
                tool_name: &observed.tool_name,
                tool_input: observed.tool_input.clone(),
                invocation_meta: call.invocation_meta.clone(),
                model_tool_format: &observed.model_tool_format,
                input_error: observed.input_error.clone(),
                routing_error: routes
                    .get(index)
                    .and_then(|route| route.routing_error.clone()),
                approval_mode,
                actor,
                attachment: routes.get(index).and_then(|route| route.attachment.clone()),
                attachment_snapshot,
            })
        })
        .collect()
}

/// A confirmation may only narrow a live grant. Denials join the normal
/// terminal-result path before the frontier can create any approval requests.
async fn authorize_planned_calls(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    actor: ToolActorRoute,
    calls: &mut [PlannedCall],
) -> Result<(), StoreError> {
    use crate::tool_application::{execution::ToolScope, ToolPrincipal};
    use athena_core_control::tool_permission::PermissionAction;

    let principal = ToolPrincipal::Agent {
        user_id: actor.user_id,
        agent_id: actor.transcript_id,
    };
    let scope = ToolScope::Session {
        lab_id,
        session_id: actor.session_id,
    };
    for call in calls {
        let decision = &mut call.permission_decision;
        if decision.action == PermissionAction::Deny {
            continue;
        }
        if let Err(error) = principal
            .authorize_tool(store, scope, &call.tool_name, &call.tool_input)
            .await
        {
            if matches!(
                error.failure.kind,
                athena_core_control::FailureKind::Internal
                    | athena_core_control::FailureKind::Unavailable
            ) {
                return Err(StoreError::Internal(error.failure.message));
            }
            decision.action = PermissionAction::Deny;
            decision.reason = Some(error.failure.message);
            decision.chain.push("deny:authorization".into());
        }
    }
    Ok(())
}

fn build_step_planned_calls(
    step: &ResolvedAgentStep,
    calls: &[ClassifiedToolCall],
    attachment_snapshot: &[SessionAttachmentRoute],
    routes: &[ResolvedCallRoute],
) -> Vec<PlannedCall> {
    // Permission policy is part of the same immutable step snapshot sent to the
    // provider. A concurrent session patch may change later steps, but must not
    // change how calls from this provider response are admitted.
    build_planned_calls(
        calls,
        &step.approval_mode,
        step.actor,
        attachment_snapshot,
        routes,
    )
}

/// Persist a model turn's durable state (assistant text + tool_call items +
/// calls + provider_state), then drive the frontier and RETURN its outcome. The
/// caller (drive_directive) loops on `continue` and completes the directive.
#[allow(clippy::too_many_arguments)]
async fn persist_and_run_frontier(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    edition: &EditionExtension,
    tool_executor: &SessionToolExecutor,
    driver_stop: &tokio_util::sync::CancellationToken,
    claim: &runtime_claims::TranscriptDriverClaim,
    facts: &SessionFacts,
    transcript_id: Uuid,
    directive_id: Uuid,
    stream_occurrence_id: Uuid,
    step: &ResolvedAgentStep,
    model_access: &model_access::ResolvedModelAccess,
    result: worker_pb::ModelTurnResult,
) -> Result<DirectiveOutcome, StoreError> {
    let (provider_disposition, truncation_reason) = canonical_turn_disposition(&result)?;
    let diagnostics = diagnostics::from_proto(result.diagnostics.as_ref())?;
    // The turn's usage, recorded once the turn row is persisted below.
    let usage = result
        .usage
        .as_ref()
        .ok_or_else(|| StoreError::Validation("model result omitted provider usage".to_string()))?;
    let (
        input_tokens,
        output_tokens,
        cache_read_tokens,
        cache_write_tokens,
        reasoning_output_tokens,
    ) = (
        usage_i64(usage.input_tokens, "input tokens")?,
        usage_i64(usage.output_tokens, "output tokens")?,
        usage_i64(usage.cache_read_tokens, "cache-read tokens")?,
        usage_i64(usage.cache_write_tokens, "cache-write tokens")?,
        usage_i64(usage.reasoning_output_tokens, "reasoning-output tokens")?,
    );
    let (usage_pricing_status, raw_cost_usd, cost_multiplier, effective_cost_usd) =
        if matches!(model_access.connection_scope.as_str(), "team" | "lab") {
            ("external", None, rust_decimal::Decimal::ONE, None)
        } else if model_access.connection_scope != "installation" {
            return Err(StoreError::Validation(format!(
                "model route has invalid connection scope {:?}",
                model_access.connection_scope
            )));
        } else if input_tokens == 0
            && output_tokens == 0
            && cache_read_tokens == 0
            && cache_write_tokens == 0
        {
            ("unpriced", None, rust_decimal::Decimal::ONE, None)
        } else {
            match usage::resolve_model_usage_cost(
                pool,
                edition,
                model_access.model_route_id,
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
            )
            .await
            {
                Ok(Some(cost)) => (
                    "priced",
                    Some(cost.raw_cost_usd),
                    cost.multiplier,
                    Some(cost.effective_cost_usd),
                ),
                Ok(None) => ("pending", None, rust_decimal::Decimal::ONE, None),
                Err(error) => {
                    tracing::warn!(error = %error, "turn pricing lookup deferred to recovery");
                    ("pending", None, rust_decimal::Decimal::ONE, None)
                }
            }
        };
    validate_model_content_blocks(&result.content_blocks)?;
    let calls = classify_tool_calls(
        observed_tool_calls(&result.content_blocks)?,
        &step.visible_tool_revisions,
    );
    let routes = resolve_call_routes(step, &calls);
    if facts.approval_mode != step.approval_mode {
        tracing::debug!(
            current_approval_mode = %facts.approval_mode,
            step_approval_mode = %step.approval_mode,
            "approval mode changed after model-step resolution; applying the immutable step snapshot"
        );
    }
    let mut planned = build_step_planned_calls(step, &calls, &step.attachments, &routes);
    authorize_planned_calls(
        tool_executor.store(),
        facts.lab_id,
        step.actor,
        &mut planned,
    )
    .await?;
    let provider_state = result
        .provider_state
        .as_ref()
        .map(json_object_to_value)
        .transpose()
        .map_err(|error| StoreError::Validation(format!("provider state {error}")))?;
    let provider_state_before = step
        .context_inputs
        .provider_state
        .as_ref()
        .map(json_object_to_value)
        .transpose()
        .map_err(|error| StoreError::Validation(format!("provider before-state {error}")))?;
    let turn_index = turns::next_turn_index(pool, transcript_id).await?;
    let assistant_payloads =
        assistant_text_payloads(directive_id, stream_occurrence_id, &result.content_blocks)?;
    let tool_payloads: Vec<Value> = planned.iter().map(tool_call_payload).collect();
    let mut ordered_outputs =
        Vec::with_capacity(assistant_payloads.len() + planned.len() + result.content_blocks.len());
    let mut text_index = 0_usize;
    let mut tool_index = 0_usize;
    for block in &result.content_blocks {
        match block.kind.as_ref() {
            Some(worker_pb::model_content_block::Kind::Text(_)) => {
                let payload = assistant_payloads.get(text_index).ok_or_else(|| {
                    StoreError::Conflict(
                        "assistant output ordering projection diverged".to_string(),
                    )
                })?;
                ordered_outputs.push(turns::NewTurnOutput::AssistantText(
                    turns::NewAssistantTextOutput {
                        item_payload: payload,
                    },
                ));
                text_index += 1;
            }
            Some(worker_pb::model_content_block::Kind::ToolCall(_)) => {
                let call = planned.get(tool_index).ok_or_else(|| {
                    StoreError::Conflict("tool output ordering projection diverged".to_string())
                })?;
                let payload = tool_payloads.get(tool_index).ok_or_else(|| {
                    StoreError::Conflict("tool output payload projection diverged".to_string())
                })?;
                ordered_outputs.push(turns::NewTurnOutput::ToolCall(turns::NewTurnCallOutput {
                    call: turns::NewTurnCall {
                        tool_index: call.tool_index,
                        tool_use_id: call.tool_use_id.as_deref(),
                        tool_name: &call.tool_name,
                        tool_input: &call.tool_input,
                        routing_facts: &call.routing_facts,
                        invocation_meta: &call.invocation_meta,
                        permission_decision: &call.permission_decision,
                    },
                    item_payload: payload,
                }));
                tool_index += 1;
            }
            Some(worker_pb::model_content_block::Kind::ProviderReplay(replay)) => {
                let replay_adapter = worker_pb::InferenceAdapter::try_from(replay.adapter)
                    .map_err(|_| {
                        StoreError::Validation(
                            "provider replay block has an unknown inference adapter".to_string(),
                        )
                    })?;
                let expected_adapter =
                    crate::runtime::inference_adapter_from_storage(&model_access.adapter)
                        .map_err(StoreError::Validation)?;
                if replay_adapter != expected_adapter {
                    return Err(StoreError::Validation(
                        "provider replay block does not match the sampled inference adapter"
                            .to_string(),
                    ));
                }
                let provider_payload: Value =
                    serde_json::from_slice(&replay.provider_payload_json_utf8).map_err(|_| {
                        StoreError::Validation(
                            "provider replay block is not valid JSON".to_string(),
                        )
                    })?;
                let payload = json!({
                    "model_route_id": model_access.model_route_id,
                    "adapter": crate::runtime::inference_adapter_storage_name(expected_adapter)
                        .map_err(StoreError::Validation)?,
                    "provider_payload": provider_payload,
                });
                ordered_outputs.push(turns::NewTurnOutput::ProviderReplay(
                    turns::NewProviderReplayOutput {
                        item_payload: payload,
                    },
                ));
            }
            None => {}
        }
    }
    let turn_id = turns::create_turn_with_outputs(
        pool,
        claim,
        turns::NewTurn {
            session_id: facts.session_id,
            transcript_id,
            source_directive_id: Some(directive_id),
            turn_index,
            model_route_id: model_access.model_route_id,
            thinking: step.thinking.as_ref(),
            context_generation: step.context_inputs.context_generation,
            provider_state_before: provider_state_before.as_ref(),
            provider_state_after: provider_state.as_ref(),
            diagnostics: diagnostics.as_ref(),
            provider_disposition,
            truncation_reason,
            active_context_tokens: usage_i64(
                result.active_context_tokens,
                "active-context tokens",
            )?,
            usage: Some(turns::NewTurnUsage {
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
                reasoning_output_tokens,
                kind: "session",
                pricing_status: usage_pricing_status,
                raw_cost_usd,
                cost_multiplier,
                effective_cost_usd,
            }),
        },
        &ordered_outputs,
    )
    .await?;
    // Metering is a durable turn outbox: failure never discards the provider
    // checkpoint or strands tool scheduling, and the recovery clock retries it.
    if let Err(error) = usage::record_turn_usage(pool, edition, turn_id).await {
        tracing::warn!(%turn_id, error = %error, "turn usage deferred to recovery");
    }
    let published_through_seq =
        publish_turn_entries(pool, gateway, transcript_id, turn_id, 0).await;
    run_frontier(
        pool,
        gateway,
        tool_executor,
        driver_stop,
        claim,
        facts,
        transcript_id,
        directive_id,
        turn_id,
        published_through_seq,
    )
    .await
}

async fn publish_turn_entries(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    transcript_id: Uuid,
    turn_id: Uuid,
    after_seq: i32,
) -> i32 {
    let Ok(entries) =
        crate::session_api::projected_turn_entries_after(pool, transcript_id, turn_id, after_seq)
            .await
    else {
        return after_seq;
    };
    let mut published_through = after_seq;
    for entry in entries {
        gateway
            .publish_active_session_payload(transcript_id, entry.payload)
            .await;
        published_through = published_through.max(entry.seq);
    }
    published_through
}

async fn latest_turn_item_seq(pool: &PgPool, turn_id: Uuid) -> Result<i32, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT COALESCE(MAX(seq), 0) AS \"value!\" FROM session_transcript_items WHERE turn_id = $1",
        turn_id
    )
    .fetch_one(pool)
    .await?)
}

fn tool_call_payload(call: &PlannedCall) -> Value {
    let routing_facts = ToolRoutingFacts::from_value(&call.routing_facts)
        .expect("Rust-authored planned tool routing facts must be canonical");
    let compute_endpoint_id = routing_facts
        .compute_endpoint_id()
        .expect("Rust-authored planned tool target must be unambiguous");
    json!({
        "name": call.tool_name,
        "tool_index": call.tool_index,
        "tool_use_id": call.tool_use_id,
        "input": call.tool_input,
        "dispatch_kind": tool_dispatch_kind(&call.invocation_meta),
        "compute_endpoint_id": compute_endpoint_id,
        "model_tool_format": call.routing_facts.get("model_tool_format").cloned().unwrap_or_else(|| json!("function")),
    })
}

/// Advance the phase machine and execute the chosen frontier until the turn
/// completes or parks for approval. Each Execute round dispatches its calls,
/// persists their results, and re-advances.
async fn run_frontier(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    tool_executor: &SessionToolExecutor,
    driver_stop: &tokio_util::sync::CancellationToken,
    claim: &runtime_claims::TranscriptDriverClaim,
    facts: &SessionFacts,
    transcript_id: Uuid,
    directive_id: Uuid,
    turn_id: Uuid,
    mut published_through_seq: i32,
) -> Result<DirectiveOutcome, StoreError> {
    permissions::terminalize_policy_denials(
        pool,
        claim,
        facts.session_id,
        transcript_id,
        directive_id,
        turn_id,
    )
    .await?;
    published_through_seq =
        publish_turn_entries(pool, gateway, transcript_id, turn_id, published_through_seq).await;
    loop {
        let decision = advance_step(pool, claim, turn_id).await?;
        match decision {
            PhaseDecision::Complete { outcome } => {
                publish_turn_entries(pool, gateway, transcript_id, turn_id, published_through_seq)
                    .await;
                return Ok(outcome);
            }
            PhaseDecision::WaitApproval { calls: indices } => {
                let call_rows = turns::list_turn_calls(pool, turn_id).await?;
                let call_ids: Vec<Uuid> = indices
                    .into_iter()
                    .filter_map(|index| call_rows.get(index).map(|call| call.id))
                    .collect();
                let created = permissions::create_approval_phase(
                    pool,
                    claim,
                    permissions::CreateApprovalPhase {
                        session_id: facts.session_id,
                        transcript_id,
                        directive_id,
                        turn_id,
                        call_ids: &call_ids,
                    },
                )
                .await?;
                published_through_seq = publish_turn_entries(
                    pool,
                    gateway,
                    transcript_id,
                    turn_id,
                    published_through_seq,
                )
                .await;
                publish_transcript_state(tool_executor.store(), gateway, transcript_id).await;
                if created == 0 {
                    continue;
                }
                return Ok(DirectiveOutcome::Wait);
            }
            PhaseDecision::Execute { calls: indices } => {
                publish_transcript_state(tool_executor.store(), gateway, transcript_id).await;
                let call_rows = turns::list_turn_calls(pool, turn_id).await?;
                let mut selected: Vec<&turns::TurnCallRow> = indices
                    .iter()
                    .filter_map(|index| call_rows.get(*index))
                    .collect();
                selected.sort_by_key(|call| call.tool_index);
                let executed = join_all(selected.iter().map(|call| {
                    dispatch_one_call(
                        pool,
                        tool_executor,
                        driver_stop,
                        claim,
                        facts,
                        transcript_id,
                        directive_id,
                        call,
                    )
                }))
                .await;
                let mut waiting_for_user = false;
                for (call, executed) in selected.into_iter().zip(executed) {
                    let executed = executed?;
                    let executed = match executed {
                        ExecutedToolCall::Interrupted => {
                            return Ok(DirectiveOutcome::Interrupt);
                        }
                        completed @ ExecutedToolCall::Completed { .. } => completed,
                    };
                    let deferred_allowed = !waiting_for_user;
                    let persisted = persist_executed_call(
                        pool,
                        claim,
                        facts,
                        transcript_id,
                        directive_id,
                        turn_id,
                        call,
                        executed,
                        deferred_allowed,
                    )
                    .await;
                    match cleanup_late_interrupted_result(
                        persisted,
                        cleanup_interrupted_call(tool_executor, facts, transcript_id, call),
                    )
                    .await?
                    {
                        Some(waiting) => waiting_for_user |= waiting,
                        None => {
                            return Ok(DirectiveOutcome::Interrupt);
                        }
                    }
                }
                published_through_seq = publish_turn_entries(
                    pool,
                    gateway,
                    transcript_id,
                    turn_id,
                    published_through_seq,
                )
                .await;
                publish_transcript_state(tool_executor.store(), gateway, transcript_id).await;
                if waiting_for_user {
                    return Ok(DirectiveOutcome::Wait);
                }
            }
        }
    }
}

mod tool_execution;
use tool_execution::{
    cleanup_interrupted_call, cleanup_late_interrupted_result, dispatch_one_call,
    durable_tool_result, persist_executed_call, tool_call_is_read_only, uncertain_tool_call_result,
    ExecutedToolCall,
};

#[cfg(test)]
mod tests;

mod supervisor;
#[cfg(test)]
use supervisor::{
    is_turn_model_snapshot_change, recover_active_turn, resolve_turn_credentials,
    revalidate_turn_model_snapshot, TurnCredentialResolution, TurnModelSnapshot,
};
pub use supervisor::{run_transcript_loop, spawn_pending_transcript_scheduler};

#[cfg(test)]
mod context_projection_tests;
