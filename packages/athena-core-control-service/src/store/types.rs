mod run_reads;
pub use run_reads::*;

use super::*;
use athena_core_control::workflow_model::executable::{ExecutableNode, ExecutableWorkflow};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunTransitionOutcome {
    pub status: RunStatus,
    pub idempotent_replay: bool,
    pub notification: Option<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRunOutcome {
    pub deleted_runs: u32,
    pub deleted_events: u32,
    pub deleted_artifacts: u32,
    pub deleted_execution_attempts: u32,
    pub deleted_gates: u32,
    pub idempotent_replay: bool,
    pub notifications: Vec<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunKillOutcome {
    pub status: RunStatus,
    pub live_routes: Vec<AttemptRouteRow>,
    pub local_attempt_count: u32,
    pub unstarted_attempt_count: u32,
    pub backend_attempt_count: u32,
    pub idempotent_replay: bool,
    pub notification: Option<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeKillOutcome {
    pub status: RunStatus,
    pub live_routes: Vec<AttemptRouteRow>,
    pub local_attempt_count: u32,
    pub unstarted_attempt_count: u32,
    pub backend_attempt_count: u32,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalPayloadCompletionDecision {
    PendingAttempts,
    ScanningHistory,
    Failed,
    SucceededReady,
    Succeeded,
    NotRunning,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalPayloadCompletionOutcome {
    pub status: RunStatus,
    pub scan: TerminalPayloadScan,
    pub decision: TerminalPayloadCompletionDecision,
    pub completed: bool,
    pub error_message: Option<String>,
    pub idempotent_replay: bool,
    pub notification: Option<RunLiveNotification>,
}

/// Disposable read position, fenced by the existing Run event sequence. It
/// carries no execution progress; a coordinator restart begins the scan again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalPayloadScan {
    pub(super) sequence: Option<i64>,
    pub(super) after: Option<TerminalPayloadFailureCursor>,
    pub(super) complete: bool,
}
impl TerminalPayloadScan {
    pub fn has_more(&self) -> bool {
        self.after.is_some() && !self.complete
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TerminalPayloadFailureCursor {
    pub(super) priority: i32,
    pub(super) created_at: Option<DateTime<Utc>>,
    pub(super) node_id: String,
    pub(super) attempt_number: i32,
    pub(super) id: Uuid,
}

/// Minimal provenance needed to admit a human gate mutation. Durable commands
/// still fence and revalidate authorization in their own transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunGateIdentity {
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub launch_session_id: Option<Uuid>,
}

/// Full inspection composes the canonical overview and plan with attempt details.
///
/// A run may be durably visible before compilation finishes, and a terminal
/// run may outlive deletion of its runtime principal. Execution paths must use
/// `RunExecutionRead`; this shape deliberately keeps those read-only
/// lifecycle states representable.
#[derive(Debug, Clone, PartialEq)]
pub struct RunBrowserProjectionRow {
    pub overview: RunOverviewProjectionRow,
    pub plan: RunInspectionPlan,
    pub experiment_id: Uuid,
    pub attempts: Vec<AttemptProjectionRow>,
    pub latest_attempts: Vec<AttemptProjectionRow>,
    pub compute_pool_names_by_id: BTreeMap<Uuid, String>,
    pub compute_endpoint_names_by_id: BTreeMap<Uuid, String>,
    pub outputs: Vec<ExecutionOutputProjectionRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunPlacementSummaryRow {
    pub compute_pool_name: Option<String>,
    pub compute_endpoint_name: Option<String>,
    pub execution_backend: Option<ExecutionBackend>,
    pub mixed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunCountByLabRow {
    pub lab_id: Uuid,
    pub count: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventCountByLabRow {
    pub lab_id: Uuid,
    pub count: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventCountFilter {
    pub run_ids: Vec<Uuid>,
    pub event_types: Vec<String>,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub node_id_exact: bool,
    pub metric_step: Option<f64>,
    pub snapshot_upper: BTreeMap<Uuid, i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventQueryDirection {
    Forward,
    Backward,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunEventCursorPosition {
    pub run_id: Uuid,
    /// Forward queries scan `run_sequence > position`; backward queries scan
    /// `run_sequence < position`.
    pub position: i64,
    /// The immutable upper boundary captured when a history snapshot starts.
    pub snapshot_upper: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct MetricStepRange {
    pub min: Option<f64>,
    pub max: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventQueryFilter {
    pub run_ids: Vec<Uuid>,
    pub event_types: Vec<String>,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub node_id_exact: bool,
    pub metric_steps: MetricStepRange,
    pub direction: EventQueryDirection,
    pub positions: Vec<RunEventCursorPosition>,
    pub limit: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventAppend {
    pub run_id: Uuid,
    pub execution_attempt_id: Option<Uuid>,
    pub event_type: String,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewRunEvent {
    pub execution_attempt_id: Option<Uuid>,
    pub event_type: String,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventProjectionRow {
    pub id: i64,
    pub run_id: Uuid,
    pub run_sequence: i64,
    pub execution_attempt_id: Option<Uuid>,
    pub event_type: String,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub payload: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeliveredEventProjectionRow {
    /// Stable cross-poll ordering metadata for durable multi-Run watches.
    /// Resume authority remains the signed vector of per-run sequences.
    pub delivery_sequence: i64,
    pub event: EventProjectionRow,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LatestProgressProjectionRow {
    pub node_id: String,
    pub event_id: i64,
    pub current: serde_json::Value,
    pub total: serde_json::Value,
    pub message: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricSeriesKey {
    pub run_id: Uuid,
    pub node_id: Option<String>,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricSeriesListFilter {
    pub node_targets: Option<Vec<(Uuid, String)>>,
    pub run_ids: Vec<Uuid>,
    pub metric_names: Vec<String>,
    pub node_id: Option<String>,
    pub after: Option<MetricSeriesKey>,
    pub limit: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricPointProjectionRow {
    pub event_id: i64,
    pub run_id: Uuid,
    pub run_sequence: i64,
    pub execution_attempt_id: Option<Uuid>,
    pub node_id: Option<String>,
    pub metric_name: String,
    pub value: serde_json::Value,
    pub step: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricSeriesProjectionRow {
    pub key: MetricSeriesKey,
    pub point_count: i64,
    pub first: MetricPointProjectionRow,
    pub latest: MetricPointProjectionRow,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SampledMetricPointsProjection {
    pub source_point_count: i64,
    pub points: Vec<MetricPointProjectionRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventAppendOutcome {
    pub event: EventProjectionRow,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActionEventAppend {
    pub request_id: String,
    pub action_match: ActionAttemptMatch,
    pub event_type: String,
    pub event_name: Option<String>,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunEventHighWater {
    pub run_id: Uuid,
    pub available_sequence: i64,
    pub retained_from_sequence: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunEventDeliverySealOutcome {
    pub high_waters: Vec<RunEventHighWater>,
    pub assigned_count: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActionEventAppendOutcome {
    pub request_id: String,
    pub run_id: Uuid,
    pub node_id: String,
    pub event: EventProjectionRow,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunNumberResolutionRow {
    pub run_number: i32,
    pub run_id: Uuid,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EngineSessionProjectionRow {
    pub session_id: Uuid,
    pub transcripts: Vec<EngineSessionTranscriptProjectionRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EngineSessionTranscriptProjectionRow {
    pub transcript_id: Uuid,
    pub pending_directive_count: i32,
    pub pending_engine_directive_count: i32,
    pub pending_engine_groups: Vec<EngineWakeQueueGroupRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EngineWakeQueueGroupRow {
    pub source_run_id: Option<Uuid>,
    pub coalescing_key: Option<String>,
    pub count: i32,
    pub latest_summary: String,
    pub oldest_created_at: DateTime<Utc>,
    pub newest_created_at: DateTime<Utc>,
    pub directives: Vec<EngineWakeDirectivePreviewRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EngineWakeDirectivePreviewRow {
    pub directive_id: Uuid,
    pub source_event_id: Option<Uuid>,
    pub source_run_id: Option<Uuid>,
    pub coalescing_key: Option<String>,
    pub created_at: DateTime<Utc>,
    pub preview_text: String,
}

/// Effective admission limits resolved by the trusted control-plane edition.
/// The durable store applies both checks atomically with run creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedRunAdmission {
    pub max_concurrent_runs_for_team: i64,
    pub storage_policy: super::storage_usage::StorageAdmissionPolicy,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedRunCreate {
    pub lab_id: Uuid,
    pub experiment_id: Option<Uuid>,
    pub principal_user_id: Uuid,
    pub principal_credential_id: Option<Uuid>,
    pub authority: athena_core_control::AgentAuthority,
    pub launch_source: RunLaunchSource,
    /// Admission-only root selection fence for attachment sources. This is
    /// checked atomically and is not persisted in `runs.launch_source`.
    pub root_selection_fence: Option<RunAttachmentSelectionFence>,
    pub name: Option<String>,
    pub workflow_key: String,
    pub launch_session_id: Option<Uuid>,
    /// Exact private transcript that initiated this launch. This is wake
    /// routing state and is never part of the shared run projection.
    pub launch_transcript_id: Option<Uuid>,
    /// Private construction state required only when a session-backed
    /// admission installs a `new_once` or `new_each` wake target. Product
    /// admission selects it through the access-aware model boundary. For an
    /// exact launch transcript, a supplied seed is the complete preflight
    /// assertion and final admission compares it with the transactionally
    /// locked transcript before persisting the locked values. Sessionless runs
    /// and runs without lazy wakes persist no seed.
    pub wake_transcript_seed: Option<RunWakeTranscriptSeed>,
    /// Effective concurrent-run and managed-storage limits. These are required
    /// command inputs, never inferred from persistence or defaulted by the
    /// store's private loopback adapter.
    pub admission: PreparedRunAdmission,
    pub compiled_plan: ExecutableWorkflow,
    pub gates: Vec<PreparedRunGate>,
    /// Initial static-plan attempts inserted in the same transaction as the
    /// run, execution plan, and launch gates.
    pub initial_attempts: Vec<InitialAttemptSpec>,
    /// Optional customer-facing launch identity and marked durable input
    /// lineage. When present, this command—not the transport request ID—owns
    /// replay identity for the whole prepared-Run transaction.
    pub launch_command: Option<PreparedRunLaunchCommand>,
}

/// Durable run identity reserved before Publish-and-Run mutates an authored
/// source. A preparing run intentionally has no compiled plan or attempts yet;
/// those are attached only after the source has been published and resolved
/// back to an immutable snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct PreparingRunCreate {
    pub lab_id: Uuid,
    pub experiment_id: Option<Uuid>,
    pub principal_user_id: Uuid,
    pub principal_credential_id: Option<Uuid>,
    pub authority: athena_core_control::AgentAuthority,
    pub launch_source: RunLaunchSource,
    /// Captured before publication and checked again at reservation.
    pub root_selection_fence: Option<RunAttachmentSelectionFence>,
    pub name: Option<String>,
    pub workflow_key: String,
    pub launch_session_id: Option<Uuid>,
    /// Exact private transcript that initiated this launch. This is wake
    /// routing state and is never part of the shared run projection.
    pub launch_transcript_id: Option<Uuid>,
    /// Private lazy-transcript construction provenance. See
    /// [`PreparedRunCreate::wake_transcript_seed`].
    pub wake_transcript_seed: Option<RunWakeTranscriptSeed>,
    pub admission: PreparedRunAdmission,
    /// Effective profile gates are installed with the reservation so they can
    /// observe preparation failures. No compiled plan or attempt is created
    /// until finalization.
    pub gates: Vec<PreparedRunGate>,
    /// Versioned effective admission inputs. Retries and lease takeovers
    /// resume from this immutable document instead of resolving mutable
    /// profiles, discovery, or defaults again.
    pub preparation_snapshot: serde_json::Value,
    /// Optional customer-facing launch identity. Browser Publish-and-Run uses
    /// the same durable launch ledger as ordinary public Run creation so an
    /// ambiguous reservation response cannot create a second Run.
    pub launch_command: Option<PreparedRunLaunchCommand>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreatePreparingRunOutcome {
    pub run_id: Uuid,
    pub run_number: i32,
    pub idempotent_replay: bool,
    pub notification: Option<RunLiveNotification>,
}

/// Immutable execution data attached to an existing preparing reservation.
/// The store verifies that the final source is still the reservation's exact
/// logical surface before atomically inserting the plan, attempts, gates, and
/// `preparing -> running` transition.
#[derive(Debug, Clone, PartialEq)]
pub struct PreparingRunFinalization {
    pub launch_source: RunLaunchSource,
    /// The same pre-publication fence checked at final admission.
    pub root_selection_fence: Option<RunAttachmentSelectionFence>,
    pub workflow_key: String,
    pub compiled_plan: ExecutableWorkflow,
    pub initial_attempts: Vec<InitialAttemptSpec>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedRunGate {
    pub name: String,
    pub description: Option<String>,
    pub predicate: GatePredicate,
    pub actions: Vec<GateActionDefinition>,
    /// `None` is unlimited; finite values are remaining firing count.
    pub budget: Option<i64>,
    /// Optional JSON Schema validating HITL input on pause/hold resolution.
    pub input_schema: Option<serde_json::Value>,
    /// Exact private targets extracted before the effective profile document
    /// is persisted. Wake actions absent from this list use lazy routing.
    pub wake_targets: Vec<PreparedRunWakeTarget>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateWakeTargetMode {
    Exact,
    NewOnce,
    NewEach,
}

impl GateWakeTargetMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::NewOnce => "new_once",
            Self::NewEach => "new_each",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid gate wake target mode")]
pub struct InvalidGateWakeTargetMode;

impl std::str::FromStr for GateWakeTargetMode {
    type Err = InvalidGateWakeTargetMode;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "exact" => Ok(Self::Exact),
            "new_once" => Ok(Self::NewOnce),
            "new_each" => Ok(Self::NewEach),
            _ => Err(InvalidGateWakeTargetMode),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedRunWakeTarget {
    pub action_index: usize,
    pub mode: GateWakeTargetMode,
    pub transcript_id: Option<Uuid>,
    /// Exact model route pinned at admission for a lazy target. It is absent
    /// for exact targets and sessionless Runs.
    pub model_route_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreatePreparedRunOutcome {
    pub run_id: Uuid,
    pub execution_plan_id: Uuid,
    pub run_number: i32,
    pub idempotent_replay: bool,
    pub notification: Option<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptTransitionOutcome {
    pub execution_attempt_id: Uuid,
    pub run_id: Uuid,
    pub node_id: String,
    pub attempt_number: u32,
    pub status: AttemptStatus,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AttemptDispatchOutcome {
    Claimed {
        attempt: AttemptTransitionOutcome,
        resource_allocation: Option<ResourceAllocation>,
    },
    Deferred(AttemptDispatchDeferral),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptDispatchDeferral {
    EndpointChanged,
    CapacityUnavailable,
    RunCapacityUnavailable,
    RuntimeCallInactive,
    PolicyPending,
    RunNotRunning,
    NodeHeld,
    AttemptNotPending,
    ResourceIneligible { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptContextPendingOutcome {
    pub attempt: AttemptTransitionOutcome,
    pub changed: bool,
}

#[derive(Debug, Clone)]
pub struct RunAttemptSummaryFilter {
    pub run_id: Uuid,
    pub latest_per_node: bool,
    pub node_id: Option<String>,
    pub parent_attempt_id: Option<Uuid>,
    pub status: Option<String>,
    pub offset: i64,
    pub limit: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunAttemptSummaryRow {
    pub attempt_id: Uuid,
    pub node_id: String,
    pub parent_node_id: Option<String>,
    pub parent_attempt_id: Option<Uuid>,
    pub attempt_number: u32,
    pub recovery: attempt_recovery::AttemptRecoveryProjection,
    pub status: AttemptStatus,
    pub resolution: String,
    pub child_count: usize,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub has_error: bool,
}

#[derive(Debug, Clone)]
pub struct RunAttemptSummaryPage {
    pub rows: Vec<RunAttemptSummaryRow>,
    pub total: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ComputeSummaryAttemptRow {
    pub execution_attempt_id: Uuid,
    pub run_id: Uuid,
    pub node_id: String,
    pub compute_pool_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub compute_endpoint_backend_id: Option<Uuid>,
    pub started_at: Option<DateTime<Utc>>,
    pub enqueued_at: Option<DateTime<Utc>>,
    pub created_at: Option<DateTime<Utc>>,
    pub priority: i32,
    pub node_environment: Option<serde_json::Value>,
    pub placement_backends: Vec<ExecutionBackend>,
    pub pending: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptProjectionRow {
    pub execution_attempt_id: Uuid,
    pub run_id: Uuid,
    pub node_id: String,
    pub parent_node_id: Option<String>,
    pub parent_attempt_id: Option<Uuid>,
    pub runtime_call_id: Option<Uuid>,
    pub attempt_number: u32,
    pub status: AttemptStatus,
    pub resolution: Option<String>,
    pub materialized_node: Option<ExecutableNode>,
    pub error_message: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub created_at: Option<DateTime<Utc>>,
    pub dispatch_id: Option<String>,
    pub claimed_connection_generation: Option<i64>,
    pub execution_backend: Option<ExecutionBackend>,
    pub workspace_id: Option<Uuid>,
    pub compute_pool_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub compute_endpoint_backend_id: Option<Uuid>,
    pub effective_cache_key: Option<String>,
    pub pending_expansion: Option<serde_json::Value>,
    pub expansion_state: Option<AttemptExpansionState>,
    pub source_run_id: Option<Uuid>,
    pub node_inputs: Option<serde_json::Value>,
    pub placement_failures: Option<serde_json::Value>,
    pub enqueued_at: Option<DateTime<Utc>>,
    pub queue_expires_at: Option<DateTime<Utc>>,
    pub queue_timeout_seconds: Option<i32>,
    pub priority: Option<i32>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub system_retry_count: Option<i32>,
    pub block_retry_count: Option<i32>,
    pub system_retry_limit: Option<i32>,
    pub block_retry_limit: Option<i32>,
    pub backend_handle: Option<serde_json::Value>,
    /// Allocation selected atomically with dispatch. Retained as terminal
    /// placement history; a requeue clears it before the next claim.
    pub resource_allocation: Option<ResourceAllocation>,
    pub last_observed_at: Option<DateTime<Utc>>,
    pub node_config: Option<serde_json::Value>,
    pub node_environment: Option<serde_json::Value>,
    pub input_artifact_ids: Vec<String>,
    pub placement_backends: Vec<ExecutionBackend>,
    pub max_execution_seconds: Option<i32>,
    pub runner_reconnect_grace_seconds: Option<i32>,
    pub unschedulable_timeout_seconds: Option<i32>,
}

impl AttemptProjectionRow {
    pub(crate) fn minimal(
        execution_attempt_id: Uuid,
        run_id: Uuid,
        node_id: String,
        attempt_number: u32,
        status: AttemptStatus,
        error_message: Option<String>,
    ) -> Self {
        Self {
            execution_attempt_id,
            run_id,
            node_id,
            parent_node_id: None,
            parent_attempt_id: None,
            runtime_call_id: None,
            attempt_number,
            status,
            resolution: None,
            materialized_node: None,
            error_message,
            started_at: None,
            completed_at: None,
            created_at: None,
            dispatch_id: None,
            claimed_connection_generation: None,
            execution_backend: None,
            workspace_id: None,
            compute_pool_id: None,
            compute_endpoint_id: None,
            compute_endpoint_backend_id: None,
            effective_cache_key: None,
            pending_expansion: None,
            expansion_state: None,
            source_run_id: None,
            node_inputs: None,
            placement_failures: None,
            enqueued_at: None,
            queue_expires_at: None,
            queue_timeout_seconds: None,
            priority: None,
            claimed_at: None,
            lease_expires_at: None,
            system_retry_count: None,
            block_retry_count: None,
            system_retry_limit: None,
            block_retry_limit: None,
            backend_handle: None,
            resource_allocation: None,
            last_observed_at: None,
            node_config: None,
            node_environment: None,
            input_artifact_ids: Vec::new(),
            placement_backends: Vec::new(),
            max_execution_seconds: None,
            runner_reconnect_grace_seconds: None,
            unschedulable_timeout_seconds: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptDeadlineSweepOutcome {
    pub lab_id: Uuid,
    pub checked_count: u32,
    pub progress_count: u32,
    pub failed_count: u32,
    pub requeued_count: u32,
    pub unconfirmed_cancellation_count: u32,
    pub killing_count: u32,
    pub affected_run_ids: Vec<Uuid>,
    pub notifications: Vec<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptStatusUpdate {
    /// Message for the destination status. `None` clears the prior status's
    /// message rather than preserving stale queue or execution text.
    pub error_message: Option<String>,
    pub resolution: Option<String>,
    pub effective_cache_key: Option<String>,
    pub outputs: Vec<athena_core_control::run_events::AttemptOutputEventPayload>,
    pub workspace_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub compute_pool_id: Option<Uuid>,
    /// Release the runner lease while retaining an engine-owned live status.
    pub clear_dispatch_claim: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptPlacementUpdate {
    pub input_uploads: BTreeMap<String, Uuid>,
    pub input_sources: BTreeMap<String, Uuid>,
    pub effective_cache_key: Option<String>,
    pub node_config: Option<serde_json::Value>,
    pub node_inputs: Option<serde_json::Value>,
    pub node_environment: Option<serde_json::Value>,
    pub placement_backends: Vec<ExecutionBackend>,
    pub queue_timeout_seconds: Option<i32>,
    pub priority: Option<i32>,
    /// Message for `pending_placement`; `None` clears the prior status message.
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedAttemptQueueUpdate {
    pub input_uploads: BTreeMap<String, Uuid>,
    pub input_sources: BTreeMap<String, Uuid>,
    pub effective_cache_key: Option<String>,
    pub node_config: Option<serde_json::Value>,
    pub node_inputs: Option<serde_json::Value>,
    pub executable_environment: Option<serde_json::Value>,
    pub node_environment: Option<serde_json::Value>,
    pub placement_backends: Vec<ExecutionBackend>,
    pub queue_timeout_seconds: Option<i32>,
    pub priority: Option<i32>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptDispatchClaim {
    /// Resolved team policy; enforced under the run lock against live claims.
    pub max_concurrent_attempts_per_run: i64,
    pub dispatch_id: String,
    pub dispatch_token: String,
    pub claimed_connection_generation: i64,
    pub connection_owner_id: Option<Uuid>,
    pub workspace_id: Option<Uuid>,
    pub compute_pool_id: Uuid,
    pub effective_cache_key: Option<String>,
    pub execution_backend: ExecutionBackend,
    pub compute_endpoint_id: Option<Uuid>,
    pub compute_endpoint_backend_id: Uuid,
    pub node_config: Option<serde_json::Value>,
    pub node_inputs: Option<serde_json::Value>,
    pub node_environment: Option<serde_json::Value>,
    pub code_bundle_ref: Option<serde_json::Value>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Message for `dispatched`; `None` clears the placement message.
    pub dispatch_message: Option<String>,
    pub runner_capabilities: athena_core_control::RunnerCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRouteRow {
    pub compute_endpoint_id: Uuid,
    pub workspace_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KillingAttemptDispatchFilter {
    pub compute_endpoint_id: Option<Uuid>,
    pub connection_generation: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveAttemptCountFilter {
    pub compute_endpoint_id: Option<Uuid>,
    pub compute_pool_id: Option<Uuid>,
    pub connection_generation: Option<i64>,
    pub compute_endpoint_backend_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunListFilter {
    pub principal_user_id: Option<Uuid>,
    pub lab_id: Uuid,
    pub experiment_id: Option<Uuid>,
    /// Optional collaborative-session launch provenance filter.
    pub launch_session_id: Option<Uuid>,
    pub statuses: Vec<RunStatus>,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunSummaryListOutcome {
    pub runs: Vec<RunSummaryProjectionRow>,
    pub total: i64,
}

/// Minimal facts for a list row. Detailed inspection retains RunBrowserProjectionRow.
#[derive(Debug, Clone, PartialEq)]
pub struct RunSummaryProjectionRow {
    pub run_id: Uuid,
    pub lab_id: Uuid,
    pub principal_user_id: Option<Uuid>,
    pub principal_display_name: Option<String>,
    pub launch_source: RunLaunchSource,
    pub launch_session_id: Option<Uuid>,
    pub name: Option<String>,
    pub run_number: i32,
    pub workflow_key: String,
    pub node_count: Option<usize>,
    pub status: RunStatus,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub failure: Option<Failure>,
    pub created_at: DateTime<Utc>,
    pub has_held_nodes: bool,
    pub has_pause_gate: bool,
    pub latest_attempt_statuses: Vec<AttemptStatus>,
}

impl From<RunBrowserProjectionRow> for RunSummaryProjectionRow {
    fn from(run: RunBrowserProjectionRow) -> Self {
        run.overview.summary
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct InitialAttemptSpec {
    pub node_id: String,
    pub parent_node_id: Option<String>,
    pub parent_attempt_id: Option<Uuid>,
    pub status: AttemptStatus,
    pub resolution: String,
    pub materialized_node: ExecutableNode,
    pub placement_backends: Vec<ExecutionBackend>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptExpansionApply {
    pub run_id: Uuid,
    pub execution_attempt_id: Uuid,
    pub child_attempts: Vec<InitialAttemptSpec>,
    pub expansion_state: AttemptExpansionState,
    pub effective_cache_key: Option<String>,
    pub running_message: String,
    /// Trusted, process-owned admission limits supplied by the run engine.
    pub admission: ExpansionAdmission,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MapExpansionBatch {
    pub expected_next_index: u64,
    pub expected_source_byte_offset: u64,
    pub collection_input: athena_core_control::runtime_input::RuntimeInput,
    pub items: Vec<athena_core_control::AttemptMapExpansionItem>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpansionAdmission {
    pub max_state_bytes: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptExpansionOutcome {
    pub attempt: AttemptProjectionRow,
    pub child_attempts: Vec<AttemptProjectionRow>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchedAttemptMatch {
    pub run_id: Uuid,
    pub node_id: String,
    pub dispatch_id: String,
    pub dispatch_token: String,
    pub compute_endpoint_id: Option<Uuid>,
    pub connection_generation: i64,
    pub accepted_statuses: Vec<AttemptStatus>,
}

/// Opaque, high-entropy authority minted for one dispatch claim.
///
/// The value deliberately has a redacted `Debug` representation. It is never
/// an endpoint credential. Initial assignment may carry it to a newly launched
/// action, but recovery never re-exposes it: the server uses it only as the
/// key for a fresh generation-bound recovery capability.
#[derive(Clone, PartialEq, Eq)]
pub struct ActionAttemptCapability(String);

impl ActionAttemptCapability {
    pub fn new(value: impl Into<String>) -> Result<Self, StoreError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(StoreError::Validation(
                "action attempt capability cannot be empty".to_string(),
            ));
        }
        Ok(Self(value))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

/// Supervisor authority is separate from worker execution authority.
#[derive(Debug, Clone, Copy)]
pub struct SupervisorFence {
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub connection_owner_id: Uuid,
}

/// Stable action-process identity. The attempt id selects one durable attempt,
/// while the endpoint/backend and dispatch capability prove the execution.
/// Supervisor replacement never changes this identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionAttemptIdentity {
    pub execution_attempt_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub compute_endpoint_backend_id: Uuid,

    pub dispatch_id: String,
    pub capability: ActionAttemptCapability,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionAttemptMatch {
    pub identity: ActionAttemptIdentity,
    pub accepted_statuses: Vec<AttemptStatus>,
}

/// Durable facts sufficient to recover the authority of an endpoint-local
/// process after its transport reconnects.
///
/// The persisted dispatch capability is deliberately absent from this
/// request. The store returns it only after every stable identity and current
/// generation fence matches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionAttemptRecoveryMatch {
    pub execution_attempt_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub compute_endpoint_backend_id: Uuid,
    pub connection_generation: i64,
    pub dispatch_id: String,
    pub accepted_statuses: Vec<AttemptStatus>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallInputCreate {
    pub input_name: String,
    pub value: athena_core_control::runtime_input::RuntimeInput,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallCreate {
    pub action_match: ActionAttemptMatch,
    pub call_key: String,
    pub request_hash: String,
    pub source: serde_json::Value,
    pub exact_code_ref: serde_json::Value,
    pub expected_output_names: Vec<String>,
    pub inputs: Vec<RuntimeCallInputCreate>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallInputProjectionRow {
    pub input_name: String,
    pub value: athena_core_control::runtime_input::RuntimeInput,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeCallOutputProjectionRow {
    pub output_name: String,
    pub execution_output_id: Uuid,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallProjectionRow {
    pub runtime_call_id: Uuid,
    pub parent_execution_attempt_id: Uuid,
    pub run_id: Uuid,
    pub call_key: String,
    pub request_hash: String,
    pub state: RuntimeCallState,
    pub source: serde_json::Value,
    pub exact_code_ref: serde_json::Value,
    pub expected_output_names: Vec<String>,
    pub child_root_node_id: Option<String>,
    pub error_kind: Option<String>,
    pub error_message: Option<String>,
    pub result_consumed_at: Option<DateTime<Utc>>,
    pub cancel_requested_at: Option<DateTime<Utc>>,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub inputs: Vec<RuntimeCallInputProjectionRow>,
    pub outputs: Vec<RuntimeCallOutputProjectionRow>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeCallReconcileCursor {
    pub updated_at: DateTime<Utc>,
    pub runtime_call_id: Uuid,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallReconcilePage {
    pub calls: Vec<RuntimeCallProjectionRow>,
    pub next_cursor: Option<RuntimeCallReconcileCursor>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallCreateOutcome {
    pub call: RuntimeCallProjectionRow,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeCallActionRequest {
    pub action_match: ActionAttemptMatch,
    pub call_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeCallReconcile {
    pub runtime_call_id: Uuid,
    pub expected_version: i64,
    pub new_state: RuntimeCallState,
    pub child_root_node_id: Option<String>,
    pub outputs: BTreeMap<String, Uuid>,
    pub error_kind: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallChildrenMaterialize {
    pub runtime_call_id: Uuid,
    pub expected_version: i64,
    pub child_root_node_id: String,
    pub child_attempts: Vec<InitialAttemptSpec>,
    pub admission: ExpansionAdmission,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallChildrenMaterializeOutcome {
    pub call: RuntimeCallProjectionRow,
    pub child_attempts: Vec<AttemptProjectionRow>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallMutationOutcome {
    pub call: Option<RuntimeCallProjectionRow>,
    pub changed: bool,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallParentCompletionOutcome {
    pub decision: RuntimeCallParentCompletionDecision,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeCallParentCancelOutcome {
    pub changed_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptCallbackOwner {
    Action {
        execution_attempt_id: Uuid,
        compute_endpoint_id: Uuid,
        compute_endpoint_backend_id: Uuid,
    },
    ComputeEndpoint {
        execution_attempt_id: Uuid,
        run_id: Uuid,
        node_id: String,
        compute_endpoint_id: Uuid,
        compute_endpoint_backend_id: Uuid,
        connection_generation: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptCallbackIdentity {
    pub dispatch_id: String,
    pub capability: ActionAttemptCapability,
    pub owner: AttemptCallbackOwner,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AttemptCallbackFailure {
    pub failure: athena_core_control::Failure,
    pub traceback: String,
}

impl AttemptCallbackFailure {
    pub fn diagnostic(&self) -> String {
        let detail = format!("{}: {}", self.failure.code, self.failure.message);
        if self.traceback.trim().is_empty() {
            detail
        } else {
            format!("{detail}\n{}", self.traceback)
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptCallbackCommit {
    pub identity: AttemptCallbackIdentity,
    pub kind: RuntimeCallbackKind,
    pub completion: Option<BlockCompletion>,
    pub failure: Option<AttemptCallbackFailure>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptCallbackCommitOutcome {
    pub attempt: Option<AttemptProjectionRow>,
    pub outputs: Vec<ExecutionOutputProjectionRow>,
    pub changed: bool,
    pub idempotent_replay: bool,
    pub notification: Option<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DispatchedAttemptMatchOutcome {
    pub attempt: Option<AttemptProjectionRow>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchedAttemptCallbackInspectionOutcome {
    pub identity_matched: bool,
    pub status_accepted: bool,
    pub current_status: Option<AttemptStatus>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptClaimRelease {
    pub identity: ActionAttemptIdentity,
    pub reason: String,
    pub retryable: bool,
    pub details: Option<serde_json::Value>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActionTaskClaim {
    pub identity: ActionAttemptIdentity,
    pub lease_ttl_seconds: i32,
}

#[derive(Clone, PartialEq)]
pub struct ActionTaskClaimOutcome {
    pub attempt: Option<AttemptProjectionRow>,
    pub inputs: BTreeMap<String, athena_core_control::logical_value::LogicalValue>,
    pub secrets: BTreeMap<String, String>,
    pub secret_environment: BTreeMap<String, String>,
    pub secret_files: BTreeMap<String, String>,
    pub started: bool,
    pub idempotent_replay: bool,
}

impl std::fmt::Debug for ActionTaskClaimOutcome {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ActionTaskClaimOutcome")
            .field("attempt", &self.attempt)
            .field("input_names", &self.inputs.keys().collect::<Vec<_>>())
            .field("secret_names", &self.secrets.keys().collect::<Vec<_>>())
            .field("started", &self.started)
            .field("idempotent_replay", &self.idempotent_replay)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptClaimReleaseOutcome {
    pub attempt: AttemptProjectionRow,
    pub action: String,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptLeaseRenewal {
    pub execution_attempt_ids: Vec<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub connection_generation: i64,
    pub connection_owner_id: Option<Uuid>,
    pub accepted_statuses: Vec<AttemptStatus>,
    pub lease_ttl_seconds: i32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptPlacementFailureUpdate {
    pub reason: String,
    pub at: DateTime<Utc>,
    pub backend: Option<String>,
    pub details: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptContactLostUpdate {
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub accepted_statuses: Vec<AttemptStatus>,
    pub contact_lost_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionGenerationAttemptReconciliationOutcome {
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub checked_count: u32,
    pub contact_lost_count: u32,
    pub requeued_count: u32,
    pub failed_count: u32,
    pub unconfirmed_cancellation_count: u32,
    pub affected_run_ids: Vec<Uuid>,
    pub notifications: Vec<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttemptRuntimeStateUpdate {
    pub accepted_statuses: Vec<AttemptStatus>,
    pub effective_cache_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveAttemptRestore {
    pub execution_attempt_id: Uuid,
    pub dispatch_id: String,
    pub dispatch_token: String,
    pub expected_connection_generation: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ActiveAttemptRestoreOutcome {
    pub attempt: AttemptProjectionRow,
    pub needs_cancellation: bool,
    pub idempotent_replay: bool,
}

/// Durable owner of an execution-output row.
///
/// Node execution results belong to the exact attempt that produced them.
/// Terminal workflow results are run-owned projections: their source lineage
/// lives in `source_execution_output_id`, while literals and aggregate values
/// have no synthetic producing attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionOutputOwner {
    Attempt(Uuid),
    Run,
}

pub const RUN_OUTPUT_NODE_ID: &str = "__workflow__";

/// How one blob leaf proves its managed-content ownership.
/// These admission sources are consumed transactionally; the output persists
/// one canonical LogicalValue and relational content/artifact ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManagedExecutionOutputSource {
    Upload { upload_id: Uuid },
    Artifact { artifact_id: Uuid },
    ExistingManagedContent,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionOutputCreate {
    pub owner: ExecutionOutputOwner,
    pub lab_id: Uuid,
    pub run_id: Uuid,
    pub node_id: String,
    pub output_name: String,
    pub resolution_origin: String,
    pub effective_cache_key: Option<String>,
    /// Stable identity of one genuine output production. Fresh execution
    /// mints it; cache/seed/projection clones preserve it.
    pub output_generation_id: Uuid,
    pub value: athena_core_control::logical_value::LogicalValue,
    pub name: Option<String>,
    pub tags: Vec<String>,
    pub metadata: serde_json::Value,
    pub source_execution_output_id: Option<Uuid>,
    pub code_sha: Option<String>,
    /// JSON Pointer paths relative to this output; the root leaf uses "".
    pub blob_sources: BTreeMap<String, ManagedExecutionOutputSource>,
}

/// Resolved source metadata for one application-planned output publication.
/// Only the value representation and its upload ownership can change during planning.
#[derive(Debug, Clone)]
pub struct ExecutionOutputPublication {
    pub value: athena_core_control::logical_value::LogicalValue,
    pub blob_sources: BTreeMap<String, ManagedExecutionOutputSource>,
    pub(crate) source_outputs: Vec<ExecutionOutputProjectionRow>,
    pub(crate) source_execution_output_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionOutputTarget {
    pub owner: ExecutionOutputOwner,
    pub lab_id: Uuid,
    pub run_id: Uuid,
    pub node_id: String,
    pub output_name: String,
    pub resolution_origin: String,
    pub effective_cache_key: Option<String>,
    pub code_sha: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionOutputProjectionRow {
    pub execution_output_id: Uuid,
    pub owner: ExecutionOutputOwner,
    pub lab_id: Uuid,
    pub run_id: Uuid,
    pub node_id: String,
    pub output_name: String,
    pub resolution_origin: String,
    pub effective_cache_key: Option<String>,
    pub output_generation_id: Uuid,
    pub value: athena_core_control::logical_value::LogicalValue,
    pub name: Option<String>,
    pub tags: serde_json::Value,
    pub metadata: serde_json::Value,
    pub source_execution_output_id: Option<Uuid>,
    pub code_sha: Option<String>,
    pub deleted_at: Option<DateTime<Utc>>,
    pub deleted_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub references: Vec<ExecutionOutputReferenceRow>,
}

/// One committed page of a retained ordered list. The output owns its typed leaves.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionOutputListPage {
    pub start_index: u64,
    pub item_count: u32,
    pub output: ExecutionOutputProjectionRow,
}

/// Pure delivery admission supplied by the application. Called on the final
/// canonical output inside its ownership transaction, before commit.
pub type ExecutionOutputValidator = fn(&ExecutionOutputProjectionRow) -> Result<(), String>;

/// Relational pins and content ownership for typed output leaves. Payload
/// metadata and container structure live exclusively in the output Value.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, sqlx::FromRow)]
pub struct ExecutionOutputReferenceRow {
    pub path: String,
    pub artifact_id: Option<Uuid>,
    pub content_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionOutputCountByLabRow {
    pub lab_id: Uuid,
    pub count: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CachedOutputReusePlan {
    pub execution_attempt_id: Uuid,
    pub lab_id: Uuid,
    pub run_id: Uuid,
    pub node_id: String,
    pub effective_cache_key: Option<String>,
    pub is_reusable: bool,
    pub missing_required_output_names: Vec<String>,
    pub source_outputs: Vec<ExecutionOutputProjectionRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CachedOutputReuseApplyOutcome {
    pub plan: CachedOutputReusePlan,
    pub attempt: Option<AttemptTransitionOutcome>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeededOutputReuseSource {
    ExecutionOutput {
        output_name: String,
        execution_output_id: Uuid,
    },
    Artifact {
        output_name: String,
        artifact_id: Uuid,
    },
}

impl SeededOutputReuseSource {
    pub fn output_name(&self) -> &str {
        match self {
            Self::ExecutionOutput { output_name, .. } | Self::Artifact { output_name, .. } => {
                output_name
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SeededOutputReuseApplyOutcome {
    Applied(AttemptTransitionOutcome),
    SourceUnavailable,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionOutputCommandOutcome {
    pub output: ExecutionOutputProjectionRow,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TombstoneExecutionOutputsOutcome {
    pub outputs: Vec<ExecutionOutputProjectionRow>,
    pub tombstoned_count: u32,
}

/// Outcome of an immutable, current-dispatch resource report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptResourceReportOutcome {
    Applied,
    AlreadyApplied,
    Stale,
}
