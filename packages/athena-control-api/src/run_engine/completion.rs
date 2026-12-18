//! Terminal payload-run completion (`execution_run_completion_service` parity).
//!
//! Ports the two-phase finalize: phase 1 classifies terminal readiness through
//! the store's `finalize_terminal_payload_run` with `complete_success=false`;
//! when the store reports `SucceededReady` the engine publishes any missing
//! `__workflow__` outputs (the workflow IR's declared output expressions) and
//! re-calls with `complete_success=true`. The store owns the durable decision
//! and the run-status flip; this module owns only the between-phases output
//! publication, mirroring `finalize_terminal_payload_run`.
//!
//! Publication uses the shared typed metadata path for exact output references,
//! nested structures, and literals. The store owns reference locking and reuse.

use super::RunEngineError;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control_service::store::{
    ExecutionOutputOwner, PgCoreControlStore, TerminalPayloadCompletionDecision, RUN_OUTPUT_NODE_ID,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use uuid::Uuid;

use super::publication::{publish_expr_output, PublishError};

/// Finalize a terminal payload run. Returns `true` when the run reached a
/// terminal status (loop should stop), `false` when the run is not yet terminal
/// (loop should keep waiting). Store and transient storage-read errors propagate
/// to the Run loop; other publication failures terminalize the run.
pub(super) async fn finalize_terminal_payload_run(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    run_id: Uuid,
    lab_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    max_control_value_bytes: usize,
    scan: &mut athena_core_control_service::store::TerminalPayloadScan,
) -> Result<bool, RunEngineError> {
    let terminal_phase = store
        .get_run_event_high_waters(&[run_id])
        .await?
        .first()
        .expect("one requested run has one journal head")
        .available_sequence
        .to_string();
    let phase = format!(
        "{}:{}",
        terminal_phase,
        serde_json::to_string(scan).expect("scan serializes")
    );
    let request_id = super::engine_request_id("finalize", run_id, &phase);
    let phase_one = store
        .finalize_terminal_payload_run(&request_id, run_id, false, scan)
        .await?;
    crate::run_notifications::publish_run_notification(runtime, phase_one.notification.as_ref());
    *scan = phase_one.scan.clone();
    if phase_one.completed {
        return Ok(true);
    }
    if phase_one.decision != TerminalPayloadCompletionDecision::SucceededReady {
        return Ok(false);
    }

    for output in &compiled_plan.workflow_spec.ir.outputs {
        if store
            .get_latest_execution_output(run_id, RUN_OUTPUT_NODE_ID, &output.name)
            .await?
            .is_some()
        {
            continue;
        }
        if let Err(error) = publish_expr_output(
            publication,
            store,
            ExecutionOutputOwner::Run,
            lab_id,
            run_id,
            RUN_OUTPUT_NODE_ID,
            &output.name,
            &output.value,
            &compiled_plan.input_values,
            None,
            None,
            max_control_value_bytes,
        )
        .await
        {
            return finalize_publication_failure(store, runtime, run_id, &output.name, error).await;
        }
    }

    let request_id = super::engine_request_id("finalize-complete", run_id, terminal_phase);
    let phase_two = store
        .finalize_terminal_payload_run(&request_id, run_id, true, scan)
        .await?;
    crate::run_notifications::publish_run_notification(runtime, phase_two.notification.as_ref());
    *scan = phase_two.scan;
    Ok(phase_two.completed)
}

/// Publication failures terminalize the run with their recorded certainty;
/// store and transient storage-read errors propagate to the Run loop.
async fn finalize_publication_failure(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    run_id: Uuid,
    output_name: &str,
    error: PublishError,
) -> Result<bool, RunEngineError> {
    match error {
        PublishError::Infrastructure(error) => Err(error),
        PublishError::Failure { message, certainty } => {
            let request_id = format!("run-engine:finalize-fail:{run_id}");
            let failure = match certainty {
                athena_core_control::FailureCertainty::Known => {
                    athena_core_control::Failure::known(
                        athena_core_control::FailureKind::Internal,
                        "run_failed",
                        format!("Failed to publish workflow output '{output_name}': {message}"),
                    )
                }
                athena_core_control::FailureCertainty::Unknown => {
                    athena_core_control::Failure::outcome_unknown(
                        athena_core_control::FailureKind::Internal,
                        "run_failed",
                        format!("Failed to publish workflow output '{output_name}': {message}"),
                    )
                }
            };
            let outcome = store
                .complete_terminal_run(&request_id, run_id, false, Some(failure))
                .await?;
            crate::run_notifications::publish_run_notification(
                runtime,
                outcome.notification.as_ref(),
            );
            Ok(true)
        }
    }
}
