use athena_core_control::{attempt_status_wire, run_status_wire};
use athena_core_control_service::store::{AttemptDiagnosticsRow, RunDiagnosticsRow};
#[cfg(test)]
use athena_core_control_service::store::{ExecutionOutputOwner, RunBrowserProjectionRow};
#[cfg(test)]
use std::collections::BTreeMap;

use super::types::{
    BrowserRunDebugAttemptResponse, BrowserRunDebugResponse, BrowserRunNodeArtifactsResponse,
};

#[cfg(test)]
pub(super) fn browser_run_node_artifacts_response(
    projection: RunBrowserProjectionRow,
    node_id: &str,
) -> BrowserRunNodeArtifactsResponse {
    let Some(latest_attempt_id) = projection
        .latest_attempts
        .iter()
        .find(|attempt| attempt.node_id == node_id)
        .map(|attempt| attempt.execution_attempt_id)
    else {
        return BrowserRunNodeArtifactsResponse {
            artifacts: BTreeMap::new(),
        };
    };
    let mut artifacts = BTreeMap::new();
    for output in projection.outputs {
        if output.owner != ExecutionOutputOwner::Attempt(latest_attempt_id)
            || output.deleted_at.is_some()
        {
            continue;
        }
        let output_path = output.output_name.replace('~', "~0").replace('/', "~1");
        for reference in &output.references {
            if let Some(artifact_id) = reference.artifact_id {
                artifacts.insert(
                    format!("{output_path}{}", reference.path),
                    artifact_id.to_string(),
                );
            }
        }
    }
    BrowserRunNodeArtifactsResponse { artifacts }
}

pub(super) fn browser_run_debug_response(projection: RunDiagnosticsRow) -> BrowserRunDebugResponse {
    BrowserRunDebugResponse {
        run_id: projection.run_id.to_string(),
        status: run_status_wire(projection.status).to_string(),
        attempts: projection
            .attempts
            .into_iter()
            .map(browser_run_debug_attempt_response)
            .collect(),
    }
}

pub(super) fn browser_run_debug_attempt_response(
    attempt: AttemptDiagnosticsRow,
) -> BrowserRunDebugAttemptResponse {
    BrowserRunDebugAttemptResponse {
        id: attempt.execution_attempt_id.to_string(),
        node_id: attempt.node_id,
        attempt_number: attempt.attempt_number,
        status: attempt_status_wire(attempt.status).to_string(),
        resolution: attempt.resolution,
        execution_backend: attempt.execution_backend.as_str().to_owned(),
        workspace_id: attempt.workspace_id.map(|id| id.to_string()),
        compute_pool_id: attempt.compute_pool_id.map(|id| id.to_string()),
        compute_endpoint_id: attempt.compute_endpoint_id.map(|id| id.to_string()),
        compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.map(|id| id.to_string()),
        claimed_connection_generation: attempt.claimed_connection_generation,
        dispatch_id: attempt.dispatch_id,
        enqueued_at: attempt.enqueued_at,
        queue_expires_at: attempt.queue_expires_at,
        queue_timeout_s: attempt.queue_timeout_seconds,
        priority: attempt.priority,
        claimed_at: attempt.claimed_at,
        lease_expires_at: attempt.lease_expires_at,
        system_retry_count: attempt.system_retry_count,
        block_retry_count: attempt.block_retry_count,
        system_retry_limit: attempt.system_retry_limit,
        block_retry_limit: attempt.block_retry_limit,
        placement_failures: attempt.placement_failures,
        backend_handle: attempt.backend_handle,
        error_message: attempt.error_message,
        started_at: attempt.started_at,
        completed_at: attempt.completed_at,
        last_observed_at: attempt.last_observed_at,
        created_at: attempt.created_at,
    }
}

pub(super) fn browser_run_node_artifact_rows_response(
    rows: Vec<athena_core_control_service::store::RunNodeArtifactRow>,
) -> BrowserRunNodeArtifactsResponse {
    let artifacts = rows
        .into_iter()
        .map(|row| {
            let output_path = row.output_name.replace('~', "~0").replace('/', "~1");
            (
                format!("{output_path}{}", row.reference_path),
                row.artifact_id.to_string(),
            )
        })
        .collect();
    BrowserRunNodeArtifactsResponse { artifacts }
}
