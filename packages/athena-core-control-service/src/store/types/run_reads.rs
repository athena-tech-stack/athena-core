//! Typed Run inspection, overview, and execution reads.

use super::*;

#[derive(Debug, Clone, PartialEq)]
pub struct RunInspectionPlan {
    pub execution_plan_id: Option<Uuid>,
    pub compiled_plan: Option<ExecutableWorkflow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunAttemptInspection {
    pub attempt: AttemptProjectionRow,
    pub compute_pool_name: Option<String>,
    pub compute_endpoint_name: Option<String>,
    pub outputs: Vec<ExecutionOutputProjectionRow>,
    pub child_count: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunChildGraphInspection {
    pub parent: AttemptProjectionRow,
    pub children: Vec<AttemptProjectionRow>,
    pub child_counts: BTreeMap<Uuid, usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptDiagnosticsRow {
    pub resolution: String,
    pub execution_backend: ExecutionBackend,
    pub queue_timeout_seconds: i32,
    pub priority: i32,
    pub system_retry_count: i32,
    pub block_retry_count: i32,
    pub system_retry_limit: i32,
    pub block_retry_limit: i32,
    pub created_at: DateTime<Utc>,
    pub execution_attempt_id: Uuid,
    pub node_id: String,
    pub attempt_number: u32,
    pub status: AttemptStatus,
    pub workspace_id: Option<Uuid>,
    pub compute_pool_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub compute_endpoint_backend_id: Option<Uuid>,
    pub claimed_connection_generation: Option<i64>,
    pub dispatch_id: Option<String>,
    pub enqueued_at: Option<DateTime<Utc>>,
    pub queue_expires_at: Option<DateTime<Utc>>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub placement_failures: Vec<serde_json::Value>,
    pub backend_handle: Option<serde_json::Value>,
    pub error_message: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub last_observed_at: Option<DateTime<Utc>>,
}

impl TryFrom<AttemptProjectionRow> for AttemptDiagnosticsRow {
    type Error = StoreError;
    fn try_from(attempt: AttemptProjectionRow) -> Result<Self, StoreError> {
        Ok(Self {
            resolution: attempt.resolution.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing resolution".into())
            })?,
            execution_backend: attempt.execution_backend.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing execution_backend".into())
            })?,
            queue_timeout_seconds: attempt.queue_timeout_seconds.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing queue_timeout_seconds".into())
            })?,
            priority: attempt.priority.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing priority".into())
            })?,
            system_retry_count: attempt.system_retry_count.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing system_retry_count".into())
            })?,
            block_retry_count: attempt.block_retry_count.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing block_retry_count".into())
            })?,
            system_retry_limit: attempt.system_retry_limit.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing system_retry_limit".into())
            })?,
            block_retry_limit: attempt.block_retry_limit.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing block_retry_limit".into())
            })?,
            created_at: attempt.created_at.ok_or_else(|| {
                StoreError::Conflict("attempt diagnostics missing created_at".into())
            })?,
            execution_attempt_id: attempt.execution_attempt_id,
            node_id: attempt.node_id,
            attempt_number: attempt.attempt_number,
            status: attempt.status,
            workspace_id: attempt.workspace_id,
            compute_pool_id: attempt.compute_pool_id,
            compute_endpoint_id: attempt.compute_endpoint_id,
            compute_endpoint_backend_id: attempt.compute_endpoint_backend_id,
            claimed_connection_generation: attempt.claimed_connection_generation,
            dispatch_id: attempt.dispatch_id,
            enqueued_at: attempt.enqueued_at,
            queue_expires_at: attempt.queue_expires_at,
            claimed_at: attempt.claimed_at,
            lease_expires_at: attempt.lease_expires_at,
            placement_failures: attempt
                .placement_failures
                .and_then(|v| v.as_array().cloned())
                .ok_or_else(|| {
                    StoreError::Conflict(
                        "attempt diagnostics require placement failure array".into(),
                    )
                })?,
            backend_handle: attempt.backend_handle,
            error_message: attempt.error_message,
            started_at: attempt.started_at,
            completed_at: attempt.completed_at,
            last_observed_at: attempt.last_observed_at,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunDiagnosticsRow {
    pub run_id: Uuid,
    pub status: RunStatus,
    pub attempts: Vec<AttemptDiagnosticsRow>,
}

impl TryFrom<RunBrowserProjectionRow> for RunDiagnosticsRow {
    type Error = StoreError;
    fn try_from(run: RunBrowserProjectionRow) -> Result<Self, StoreError> {
        Ok(Self {
            run_id: run.overview.summary.run_id,
            status: run.overview.summary.status,
            attempts: run
                .attempts
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunOverviewAttemptRow {
    pub execution_attempt_id: Uuid,
    pub node_id: String,
    pub parent_node_id: Option<String>,
    pub parent_attempt_id: Option<Uuid>,
    pub attempt_number: u32,
    pub status: AttemptStatus,
    pub placement: AttemptPlacementFacts,
}

impl From<&AttemptProjectionRow> for RunOverviewAttemptRow {
    fn from(attempt: &AttemptProjectionRow) -> Self {
        Self {
            execution_attempt_id: attempt.execution_attempt_id,
            node_id: attempt.node_id.clone(),
            parent_node_id: attempt.parent_node_id.clone(),
            parent_attempt_id: attempt.parent_attempt_id,
            attempt_number: attempt.attempt_number,
            status: attempt.status,
            placement: attempt.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptPlacementFacts {
    pub compute_pool_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub execution_backend: Option<ExecutionBackend>,
}

impl From<&AttemptProjectionRow> for AttemptPlacementFacts {
    fn from(attempt: &AttemptProjectionRow) -> Self {
        Self {
            compute_pool_id: attempt.compute_pool_id,
            compute_endpoint_id: attempt.compute_endpoint_id,
            execution_backend: attempt.execution_backend,
        }
    }
}

/// Facts needed to acknowledge a browser control mutation. No placement or plan payload.
#[derive(Debug, Clone, PartialEq)]
pub struct RunControlStateRead {
    pub run_id: Uuid,
    pub status: RunStatus,
    pub held_nodes: Option<serde_json::Value>,
    pub pause_gate: Option<serde_json::Value>,
    pub pause_review_id: Option<Uuid>,
    pub pause_input_schema: Option<serde_json::Value>,
    pub has_held_nodes: bool,
    pub has_pause_gate: bool,
    pub latest_attempt_statuses: Vec<AttemptStatus>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub failure: Option<Failure>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunOverviewProjectionRow {
    pub summary: RunSummaryProjectionRow,
    pub held_nodes: Option<serde_json::Value>,
    pub pause_gate: Option<serde_json::Value>,
    pub pause_review_id: Option<Uuid>,
    pub pause_input_schema: Option<serde_json::Value>,
    pub placement: Option<RunPlacementSummaryRow>,
    pub attempts: Vec<RunOverviewAttemptRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptStepRow {
    pub resolution: String,
    pub created_at: DateTime<Utc>,
    pub execution_attempt_id: Uuid,
    pub node_id: String,
    pub parent_node_id: Option<String>,
    pub attempt_number: u32,
    pub recovery: attempt_recovery::AttemptRecoveryProjection,
    pub status: AttemptStatus,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub error_message: Option<String>,
    pub source_run_id: Option<Uuid>,
}

impl TryFrom<&AttemptProjectionRow> for AttemptStepRow {
    type Error = StoreError;
    fn try_from(attempt: &AttemptProjectionRow) -> Result<Self, StoreError> {
        run_inspection::AttemptStepDbRow {
            resolution: attempt.resolution.clone(),
            created_at: attempt.created_at,
            execution_attempt_id: attempt.execution_attempt_id,
            node_id: attempt.node_id.clone(),
            parent_node_id: attempt.parent_node_id.clone(),
            attempt_number: i32::try_from(attempt.attempt_number).map_err(|_| {
                StoreError::Conflict("step attempt number exceeds storage range".into())
            })?,
            system_retry_count: attempt.system_retry_count,
            block_retry_count: attempt.block_retry_count,
            placement_failures: attempt.placement_failures.clone(),
            status: attempt_status_wire(attempt.status).to_owned(),
            started_at: attempt.started_at,
            completed_at: attempt.completed_at,
            error_message: attempt.error_message.clone(),
            source_run_id: attempt.source_run_id,
        }
        .try_into()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunAttemptsProjectionRow {
    pub attempts: Vec<AttemptStepRow>,
    pub outputs: Vec<ExecutionOutputProjectionRow>,
}

impl TryFrom<RunBrowserProjectionRow> for RunAttemptsProjectionRow {
    type Error = StoreError;
    fn try_from(run: RunBrowserProjectionRow) -> Result<Self, StoreError> {
        Ok(Self {
            attempts: run
                .latest_attempts
                .iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            outputs: run.outputs,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunNodeArtifactRow {
    pub output_name: String,
    pub reference_path: String,
    pub artifact_id: Uuid,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunAttemptIoRead {
    pub run_id: Uuid,
    pub lab_id: Uuid,
    pub attempt: AttemptProjectionRow,
    pub required_output_names: Vec<String>,
    pub outputs: Vec<ExecutionOutputProjectionRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunBrowserDetailRead {
    pub overview: RunOverviewProjectionRow,
    pub plan: RunInspectionPlan,
    pub attempts: RunAttemptsProjectionRow,
}

/// Fresh execution authority and state, independent of the immutable compiled plan.
#[derive(Debug, Clone, PartialEq)]
pub struct RunExecutionState {
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub status: RunStatus,
}

/// Validated immutable execution inputs and current run status for readiness
/// and engine admission. Tick attempts are read separately after policy catch-up.
#[derive(Debug, Clone, PartialEq)]
pub struct RunExecutionRead {
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub status: RunStatus,
    pub compiled_plan: ExecutableWorkflow,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunTickAttemptPage {
    pub attempts: Vec<AttemptProjectionRow>,
    pub next_cursor: Option<Uuid>,
}

/// Facts consumed by a successful mutation acknowledgment.
#[derive(Debug, Clone, PartialEq)]
pub struct RunReceiptRow {
    pub run_id: Uuid,
    pub run_number: i32,
    pub status: RunStatus,
    pub launch_source: RunLaunchSource,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunDetailBaseRead {
    pub overview: RunOverviewProjectionRow,
    pub run_profile: Option<serde_json::Value>,
}

impl From<RunBrowserProjectionRow> for RunOverviewProjectionRow {
    fn from(run: RunBrowserProjectionRow) -> Self {
        run.overview
    }
}

impl From<RunBrowserProjectionRow> for RunDetailBaseRead {
    fn from(run: RunBrowserProjectionRow) -> Self {
        Self::from_plan(run.overview, run.plan.compiled_plan.as_ref())
    }
}

impl RunDetailBaseRead {
    pub fn from_plan(
        overview: RunOverviewProjectionRow,
        plan: Option<&ExecutableWorkflow>,
    ) -> Self {
        Self {
            overview,
            run_profile: Self::profile_from_plan(plan),
        }
    }
    fn profile_from_plan(plan: Option<&ExecutableWorkflow>) -> Option<serde_json::Value> {
        plan.and_then(|plan| plan.launch_snapshot.get("run_profile").cloned())
    }
}

/// Immutable source facts for historical output reuse; no live execution authority.
#[derive(Debug, Clone, PartialEq)]
pub struct RunProvenanceRead {
    pub lab_id: Uuid,
    pub compiled_plan: ExecutableWorkflow,
}
