//! Same-process reconnect ownership reconciliation.

use athena_proto::runtime::endpoint::v1::ActiveAttempt;

use super::{ApplicationResult, EndpointApplicationError, RustEndpointApplication};

pub(super) async fn continue_live(
    application: &RustEndpointApplication,
    attempt: ActiveAttempt,
) -> ApplicationResult<()> {
    let dispatch_id = attempt.dispatch_id.clone();
    let active = application.active.lock().await;
    let Some(execution) = active.get(&dispatch_id) else {
        drop(active);
        let recovery = application.journal.recover().await.map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "live_attempt_continue_failed",
                format!("could not inspect the endpoint journal: {error}"),
            )
        })?;
        let attempt_is_still_durable = recovery
            .resources
            .iter()
            .map(|resource| &resource.owner)
            .chain(
                recovery
                    .pending_launches
                    .iter()
                    .map(|pending| &pending.intent.owner),
            )
            .filter_map(|owner| owner.attempt())
            .any(|owner| {
                owner.attempt_id == attempt.execution_attempt_id
                    && owner.dispatch_id == dispatch_id
                    && owner.compute_endpoint_backend_id == attempt.compute_endpoint_backend_id
            });
        if attempt_is_still_durable {
            return Err(EndpointApplicationError::known_unavailable(
                "live_attempt_continue_failed",
                format!("durable dispatch {dispatch_id} has no live application owner"),
            ));
        }
        // The attempt completed while the reconnect handshake was in flight.
        // Its durable terminal event, rather than the stale recovery snapshot,
        // is now authoritative.
        return Ok(());
    };
    let current = execution
        .assignment
        .attempt
        .as_ref()
        .expect("validated assignment");
    if current.execution_attempt_id != attempt.execution_attempt_id
        || current.compute_endpoint_backend_id != attempt.compute_endpoint_backend_id
    {
        return Err(EndpointApplicationError::known_failed_precondition(
            "live_attempt_continue_failed",
            format!("dispatch {dispatch_id} resolved to another active attempt"),
        ));
    }
    // Same-process transport recovery does not rotate execution authority.
    // Keep the launch assignment and its dispatch capability intact; the
    // public BlockWorker service still authorizes against that capability.
    Ok(())
}

pub(super) async fn discard_live(
    application: &RustEndpointApplication,
    dispatch_id: String,
) -> ApplicationResult<()> {
    let execution = { application.active.lock().await.get(&dispatch_id).cloned() };
    if let Some(execution) = execution {
        execution.cancellation.cancel();
        application.teardown_dispatch(&dispatch_id).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
