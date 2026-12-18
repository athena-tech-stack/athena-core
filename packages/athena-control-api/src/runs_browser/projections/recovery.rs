use super::*;

pub(super) fn attempt_placement_failure_summary(
    attempt: &AttemptProjectionRow,
) -> Result<(usize, Option<Value>), ProjectionError> {
    match attempt.placement_failures.as_ref() {
        None | Some(Value::Null) => Ok((0, None)),
        Some(Value::Array(failures)) => {
            let mut count = 0usize;
            let mut last = None;
            for failure in failures {
                if !failure.is_object() {
                    return Err(ProjectionError::conflict(format!(
                        "run projection attempt {} has invalid placement_failures",
                        attempt.execution_attempt_id
                    )));
                }
                if failure.get("retry").is_some_and(|retry| !retry.is_null()) {
                    continue;
                }
                count += 1;
                last = Some(failure.clone());
            }
            Ok((count, last))
        }
        Some(_) => Err(ProjectionError::conflict(format!(
            "run projection attempt {} has invalid placement_failures",
            attempt.execution_attempt_id
        ))),
    }
}
pub(in crate::runs_browser) fn browser_run_node_states_response(
    projection: &RunBrowserProjectionRow,
) -> Result<Vec<BrowserRunNodeStateResponse>, ProjectionError> {
    projection
        .attempts
        .iter()
        .map(|attempt| {
            browser_run_node_state(
                attempt,
                &projection.outputs,
                attempt
                    .compute_pool_id
                    .and_then(|id| projection.compute_pool_names_by_id.get(&id)),
                attempt
                    .compute_endpoint_id
                    .and_then(|id| projection.compute_endpoint_names_by_id.get(&id)),
            )
        })
        .collect()
}

pub(in crate::runs_browser) fn browser_run_node_state(
    attempt: &AttemptProjectionRow,
    outputs: &[ExecutionOutputProjectionRow],
    compute_pool_name: Option<&String>,
    compute_endpoint_name: Option<&String>,
) -> Result<BrowserRunNodeStateResponse, ProjectionError> {
    let resolution = attempt
        .resolution
        .clone()
        .ok_or_else(|| ProjectionError::conflict("run projection attempt is missing resolution"))?;
    let created_at = attempt
        .created_at
        .ok_or_else(|| ProjectionError::conflict("run projection attempt is missing created_at"))?;
    let (placement_failure_count, last_placement_failure) =
        attempt_placement_failure_summary(attempt)?;
    let deleted_outputs =
        browser_deleted_outputs_for_attempt(attempt.execution_attempt_id, outputs);
    Ok(BrowserRunNodeStateResponse {
        id: attempt.execution_attempt_id.to_string(),
        node_id: attempt.node_id.clone(),
        parent_node_id: attempt.parent_node_id.clone(),
        attempt_number: attempt.attempt_number,
        recovery: project_attempt_recovery(
            attempt.system_retry_count,
            attempt.block_retry_count,
            attempt.placement_failures.as_ref(),
        )
        .map_err(|error| ProjectionError::conflict(error.to_string()))?,
        status: attempt_status_wire(attempt.status).to_string(),
        execution_node: browser_execution_node(attempt)?,
        workspace_id: attempt.workspace_id.map(|id| id.to_string()),
        compute_pool_id: attempt.compute_pool_id.map(|id| id.to_string()),
        started_at: attempt.started_at,
        completed_at: attempt.completed_at,
        error_message: attempt.error_message.clone(),
        created_at,
        resolution,
        source_run_id: attempt.source_run_id.map(|id| id.to_string()),
        deleted_outputs: if deleted_outputs.is_empty() {
            None
        } else {
            Some(deleted_outputs)
        },
        placement_failure_count,
        last_placement_failure,
        execution_backend: attempt
            .execution_backend
            .map(|backend| backend.as_str().to_owned()),
        compute_endpoint_id: attempt.compute_endpoint_id.map(|id| id.to_string()),
        compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.map(|id| id.to_string()),
        claimed_connection_generation: attempt.claimed_connection_generation,
        compute_pool_name: compute_pool_name.cloned(),
        compute_endpoint_name: compute_endpoint_name.cloned(),
    })
}
