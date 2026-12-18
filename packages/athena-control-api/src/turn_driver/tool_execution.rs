//! Tool-call dispatch and durable result persistence for the turn frontier.

use super::directive_context::SessionFacts;
use crate::session_tool_executor::{SessionToolExecutor, SessionToolRequest};
use athena_core_control::{
    tool_result_projection, StoredSessionQuestionPayload, ToolInvocationMeta,
    ToolResultProjectionInputs, ToolRoutingFacts,
};
use athena_core_control_service::store::{
    session_directives as queue, session_runtime_claims as runtime_claims, session_turns as turns,
    StoreError,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(super) fn durable_tool_result(
    call: &turns::TurnCallRow,
    output: &Value,
    is_error: bool,
    status: &str,
) -> (Value, Value) {
    let projection = tool_result_projection(ToolResultProjectionInputs {
        tool_index: call.tool_index,
        tool_use_id: call.tool_use_id.as_deref(),
        tool_name: &call.tool_name,
        tool_input: &call.tool_input,
        invocation_meta: &call.invocation_meta,
        routing_facts: &call.routing_facts,
        output,
        is_error,
        status,
    });
    (projection.result_block, projection.item_payload)
}

pub(super) enum ExecutedToolCall {
    Completed {
        output: Value,
        is_error: bool,
        call_state: &'static str,
        status: &'static str,
        deferred_question: Option<StoredSessionQuestionPayload>,
    },
    /// A matching durable Stop cancelled the call.
    Interrupted,
}

pub(super) fn tool_call_is_read_only(call: &turns::TurnCallRow) -> bool {
    call.invocation_meta
        .get("mutation_tier")
        .and_then(Value::as_str)
        == Some("read_only")
}

pub(super) async fn cleanup_interrupted_call(
    executor: &SessionToolExecutor,
    facts: &SessionFacts,
    transcript_id: Uuid,
    call: &turns::TurnCallRow,
) {
    if let Err(error) = executor
        .terminate_interrupted_call(
            call.id,
            facts.session_id,
            transcript_id,
            facts.user_id,
            &call.tool_name,
            &call.tool_input,
        )
        .await
    {
        tracing::warn!(
            turn_call_id = %call.id,
            tool_name = %call.tool_name,
            %error,
            "failed to clean up interrupted process session"
        );
    }
}

pub(super) async fn cleanup_late_interrupted_result<T>(
    persisted: Result<T, StoreError>,
    cleanup: impl std::future::Future<Output = ()>,
) -> Result<Option<T>, StoreError> {
    match persisted {
        Ok(value) => Ok(Some(value)),
        Err(StoreError::InterruptPending) => {
            cleanup.await;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// One canonical result for a process-owned call interrupted by replica loss.
/// Read-only work gets one recovery replay; mutations remain outcome-unknown.
pub(super) fn uncertain_tool_call_result(call: &turns::TurnCallRow) -> ExecutedToolCall {
    use athena_core_control::{Failure, FailureKind};

    let read_only = tool_call_is_read_only(call);
    let output = if read_only {
        json!({
            "failure": Failure::known(
                FailureKind::Unavailable,
                "read_only_tool_execution_lost",
                "Read-only tool execution was lost twice and was not retried again.",
            ),
            "tool_name": call.tool_name,
        })
    } else {
        json!({
            "failure": Failure::outcome_unknown(
                FailureKind::Unavailable,
                "tool_execution_outcome_unknown",
                "Tool execution was lost; the external side-effect outcome is unknown and Athena will not replay it automatically.",
            ),
            "tool_name": call.tool_name,
        })
    };
    ExecutedToolCall::Completed {
        output,
        is_error: true,
        call_state: "failed",
        status: if read_only {
            "error"
        } else {
            "outcome_unknown"
        },
        deferred_question: None,
    }
}

/// Dispatch one frontier call without writing durable state. The caller runs
/// these futures concurrently and then persists their results in tool-index
/// order.
#[allow(clippy::too_many_arguments)]
pub(super) async fn dispatch_one_call(
    pool: &PgPool,
    executor: &SessionToolExecutor,
    driver_stop: &tokio_util::sync::CancellationToken,
    claim: &runtime_claims::TranscriptDriverClaim,
    facts: &SessionFacts,
    transcript_id: Uuid,
    directive_id: Uuid,
    call: &turns::TurnCallRow,
) -> Result<ExecutedToolCall, StoreError> {
    let routing_facts =
        ToolRoutingFacts::from_value(&call.routing_facts).map_err(StoreError::Conflict)?;
    if routing_facts.actor.session_id != facts.session_id
        || routing_facts.actor.transcript_id != transcript_id
        || routing_facts.actor.user_id != facts.user_id
    {
        return Err(StoreError::Conflict(
            "durable tool actor route does not match the active transcript".to_string(),
        ));
    }
    let invocation_meta =
        ToolInvocationMeta::from_value(&call.invocation_meta).map_err(StoreError::Conflict)?;
    let cancellation = CancellationToken::new();
    let request = SessionToolRequest {
        command_id: call.id,
        lab_id: facts.lab_id,
        session_id: facts.session_id,
        transcript_id,
        user_id: facts.user_id,
        tool_name: call.tool_name.clone(),
        tool_input: call.tool_input.clone(),
        routing_facts,
        invocation_meta,
        cancellation: cancellation.clone(),
    };
    let execution = async {
        let permit = tokio::select! {
            biased;
            _ = driver_stop.cancelled() => return Err(super::supervisor::driver_stopped_error()),
            result = executor.reserve() => match result {
                Ok(permit) => permit,
                Err(output) => return Ok(Some(output)),
            },
        };
        // This transaction admits the call under the current driver claim after
        // capacity is available. Once admitted the executor owns its settlement.
        let allowed = tokio::select! {
            biased;
            _ = driver_stop.cancelled() => return Err(super::supervisor::driver_stopped_error()),
            result = queue::runtime_assignment_allowed(pool, claim, transcript_id, directive_id) => result?,
        };
        if !allowed {
            return Ok(None);
        }
        Ok(Some(executor.execute_reserved(request, permit).await))
    };
    tokio::pin!(execution);
    let mut interrupt_poll = tokio::time::interval(Duration::from_millis(100));
    interrupt_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interrupt_poll.tick().await;
    loop {
        tokio::select! {
            output = &mut execution => {
                let Some(output) = output? else { return Ok(ExecutedToolCall::Interrupted); };
                if queue::pending_interrupt_id(pool, transcript_id).await?.is_some() {
                    cancellation.cancel();
                    cleanup_interrupted_call(executor, facts, transcript_id, call).await;
                    return Ok(ExecutedToolCall::Interrupted);
                }
                let is_error = output.is_error;
                return Ok(ExecutedToolCall::Completed {
                    output: output.value,
                    is_error,
                    call_state: if is_error { "error" } else { "succeeded" },
                    status: if is_error { "error" } else { "completed" },
                    deferred_question: output.deferred_question,
                });
            }
            _ = interrupt_poll.tick() => {
                if queue::pending_interrupt_id(pool, transcript_id).await?.is_some() {
                    cancellation.cancel();
                    cleanup_interrupted_call(executor, facts, transcript_id, call).await;
                    // Dropping `execution` removes a queued semaphore waiter.
                    // Admitted execution is owned by the executor and observes
                    // `cancellation`; process-backed calls additionally receive
                    // the typed endpoint termination above.
                    return Ok(ExecutedToolCall::Interrupted);
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn persist_executed_call(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    facts: &SessionFacts,
    transcript_id: Uuid,
    directive_id: Uuid,
    turn_id: Uuid,
    call: &turns::TurnCallRow,
    executed: ExecutedToolCall,
    deferred_allowed: bool,
) -> Result<bool, StoreError> {
    let ExecutedToolCall::Completed {
        output,
        is_error,
        call_state,
        status,
        deferred_question,
    } = executed
    else {
        return Err(StoreError::Conflict(
            "nonterminal tool outcome cannot be persisted as an ordinary result".to_string(),
        ));
    };
    let (result_block, item_payload) = durable_tool_result(call, &output, is_error, status);
    let deferred_payload = if deferred_allowed {
        deferred_question
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| {
                StoreError::Internal(format!(
                    "failed to serialize canonical session question: {error}"
                ))
            })?
    } else {
        None
    };
    let deferred_question = deferred_question
        .as_ref()
        .zip(deferred_payload.as_ref())
        .map(|(question, payload)| turns::DeferredSessionQuestion {
            request_id: &question.request_id,
            payload,
        });
    turns::complete_call_result(
        pool,
        claim,
        turns::CompleteCallResult {
            session_id: facts.session_id,
            transcript_id,
            directive_id,
            turn_id,
            turn_call_id: call.id,
            tool_index: call.tool_index,
            state: call_state,
            result_block: &result_block,
            item_payload: &item_payload,
            deferred_question,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    use super::*;

    #[tokio::test]
    async fn late_interrupt_runs_cleanup_before_returning_interrupted() {
        let cleaned = Arc::new(AtomicBool::new(false));
        let cleanup_flag = Arc::clone(&cleaned);

        let result = cleanup_late_interrupted_result::<bool>(
            Err(StoreError::InterruptPending),
            async move { cleanup_flag.store(true, Ordering::Release) },
        )
        .await
        .expect("interrupt is a handled persistence fence");

        assert_eq!(result, None);
        assert!(cleaned.load(Ordering::Acquire));
    }
}
