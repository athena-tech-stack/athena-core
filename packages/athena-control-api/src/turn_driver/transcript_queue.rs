//! Durable transcript queue transitions owned by the turn driver.

use super::supervisor;
use crate::runtime::RuntimeWorkerGateway;
use athena_core_control::turn_frontier::FrontierCall;
use athena_core_control::turn_phase_machine::{
    advance, CompletionCall, DirectiveOutcome, PhaseDecision,
};
use athena_core_control_service::store::{
    session_directives as queue, session_runtime_claims as runtime_claims, session_turns as turns,
    PgCoreControlStore, StoreError,
};
use athena_runtime_plane::{session_directive_claim_plan, SessionDirectiveClaimCandidate};
use athena_runtime_plane_service::state::RuntimePlaneState;
use sqlx::PgPool;
use uuid::Uuid;

pub(super) async fn publish_transcript_state(
    store: &PgCoreControlStore,
    gateway: &RuntimeWorkerGateway,
    transcript_id: Uuid,
) {
    crate::sessions_read::publish_transcript_state(store, gateway, transcript_id).await;
}

/// The post-tool continuation boundary is transcript-backed. Durable user
/// input and system events are admitted before the next model
/// sample, then the state projection publishes the queue drain. Later or
/// ineligible ingress remains pending for the normal claim path.
pub(super) async fn admit_pending_ingress_after_tool_frontier(
    pool: &PgPool,
    store: &PgCoreControlStore,
    gateway: &RuntimeWorkerGateway,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    source_directive_id: Uuid,
) -> Result<(), StoreError> {
    let admitted =
        queue::admit_pending_ingress_after_tool_frontier(pool, claim, source_directive_id).await?;
    if admitted > 0 {
        publish_transcript_state(store, gateway, transcript_id).await;
    }
    Ok(())
}

/// Mark the durable transcript scheduler dirty. PostgreSQL pending-directive
/// notifications and post-commit eligibility changes share this process-local
/// hint. `Notify` retains at most one permit, so repeated nudges coalesce; the
/// 250ms-default database poll remains the lossless fallback. Callers must not
/// spawn transcript loops directly because those tasks would escape
/// graceful-shutdown accounting.
pub fn notify_transcript_scheduler(runtime: &RuntimePlaneState) {
    if runtime.shutdown.is_cancelled() {
        return;
    }
    runtime.transcript_scheduler_wake.notify_one();
}

/// One driver step's result — what the loop did this iteration.
#[derive(Debug, Clone, PartialEq)]
pub enum DriverStep {
    /// Nothing pending: the driver releases its claim until a later wake/poll.
    Idle,
    /// A directive was claimed; the model turn must be dispatched for it.
    Claimed { directive_id: Uuid },
    /// The claim raced and lost; re-read and retry.
    ClaimLost,
}

/// The claim half of the loop: read durable session state and pending work,
/// then plan and claim. The persisted state is the source of truth for queue
/// semantics; callers must not guess it from their own loop state.
pub async fn claim_step(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
) -> Result<DriverStep, StoreError> {
    supervisor::ensure_active_transcript_driver_claim(pool, claim, transcript_id).await?;
    let Some(transcript_status) = queue::directive_claim_context(pool, transcript_id).await? else {
        return Ok(DriverStep::Idle);
    };
    let pending = queue::pending_directive_candidates(pool, transcript_id).await?;
    if pending.is_empty() {
        return Ok(DriverStep::Idle);
    }
    let candidates: Vec<SessionDirectiveClaimCandidate> = pending
        .iter()
        .map(|directive| SessionDirectiveClaimCandidate {
            directive_id: directive.id.to_string(),
            kind: directive.kind.clone(),
        })
        .collect();
    let plan = session_directive_claim_plan(&transcript_status, &candidates);
    let Some(primary) = plan
        .primary_directive_id
        .as_deref()
        .and_then(|id| Uuid::parse_str(id).ok())
    else {
        return Ok(DriverStep::Idle);
    };
    if queue::claim_directive(pool, claim, primary).await? {
        Ok(DriverStep::Claimed {
            directive_id: primary,
        })
    } else {
        Ok(DriverStep::ClaimLost)
    }
}

/// The advance half: after a model turn's calls persist, drive the machine
/// and apply its decision to the stores. Returns the decision for the
/// dispatch arm (Execute → the gateway fan-out).
pub async fn advance_step(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    turn_id: Uuid,
) -> Result<PhaseDecision, StoreError> {
    loop {
        let calls = turns::list_turn_calls(pool, turn_id).await?;
        let frontier_calls: Vec<FrontierCall> = calls
            .iter()
            .map(|call| FrontierCall {
                state: call.state.clone(),
                permission_decision: call.permission_decision.0.clone(),
                invocation_meta: call.invocation_meta.clone(),
                routing_facts: call.routing_facts.clone(),
            })
            .collect();
        let completion: Vec<CompletionCall> = calls
            .iter()
            .map(|call| CompletionCall {
                has_result_block: call.result_block.is_some(),
                is_terminal_delegation: false,
            })
            .collect();
        let decision = advance(&frontier_calls, &completion);
        match &decision {
            PhaseDecision::Complete { .. } => {
                turns::set_turn_phase(pool, claim, turn_id, "complete", true).await?;
            }
            PhaseDecision::WaitApproval { .. } => {
                // The driver creates the pending-request batch with the phase
                // transition atomically once it has the session/transcript facts.
            }
            PhaseDecision::Execute { calls: chosen } => {
                let ids: Vec<Uuid> = chosen.iter().map(|&index| calls[index].id).collect();
                if !turns::mark_calls_running(pool, claim, &ids).await? {
                    continue;
                }
            }
        }
        return Ok(decision);
    }
}

/// Directive completion by machine outcome.
pub async fn complete_step(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    directive_id: Uuid,
    outcome: DirectiveOutcome,
) -> Result<(), StoreError> {
    let status = match outcome {
        DirectiveOutcome::Complete | DirectiveOutcome::Continue => "completed",
        DirectiveOutcome::Drop => "dropped",
        DirectiveOutcome::Interrupt => "interrupted",
        DirectiveOutcome::Fail => "failed",
        DirectiveOutcome::Wait => return Ok(()),
    };
    queue::complete_directive(pool, claim, directive_id, status).await
}

pub(super) fn is_interrupt_pending(error: &StoreError) -> bool {
    matches!(error, StoreError::InterruptPending)
}

/// Stop is the only owner of an interrupted graph's terminal transition. A
/// worker checkpoint can discover its fence, but it must not turn that normal
/// race into a generic directive failure.
pub(super) async fn apply_pending_interrupt(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
) -> Result<(), StoreError> {
    if let Some(interrupt_directive_id) = queue::pending_interrupt_id(pool, transcript_id).await? {
        let _ = queue::claim_directive(pool, claim, interrupt_directive_id).await?;
        queue::interrupt_transcript(pool, claim, transcript_id, interrupt_directive_id).await?;
    }
    Ok(())
}
