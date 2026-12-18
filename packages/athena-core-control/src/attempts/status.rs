use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    Pending,
    PendingPlacement,
    ContextPending,
    Dispatched,
    Running,
    Killing,
    Succeeded,
    Failed,
    Skipped,
    Killed,
}

impl AttemptStatus {
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Skipped | Self::Killed
        )
    }

    pub const fn is_live_route(self) -> bool {
        matches!(self, Self::Dispatched | Self::Running | Self::Killing)
    }

    pub const fn is_cancelable(self) -> bool {
        matches!(
            self,
            Self::Pending
                | Self::ContextPending
                | Self::PendingPlacement
                | Self::Dispatched
                | Self::Running
                | Self::Killing
        )
    }

    pub const fn is_killable(self) -> bool {
        matches!(self, Self::Dispatched | Self::Running | Self::Killing)
    }

    pub const fn is_pre_execution(self) -> bool {
        matches!(
            self,
            Self::Pending | Self::ContextPending | Self::PendingPlacement
        )
    }
}

/// Whether one terminal attempt permits the enclosing payload Run to complete
/// successfully. Seed-pruned attempts are intentional successful control
/// outcomes; dependency failures, cancellation, and execution failures are not.
pub fn attempt_allows_successful_run_completion(
    status: AttemptStatus,
    resolution: Option<&str>,
) -> bool {
    status == AttemptStatus::Succeeded
        || (status == AttemptStatus::Skipped
            && resolution.map(str::trim) == Some(SKIPPED_RESOLUTION))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveAttemptRestoreDecision {
    Ignore,
    Restore {
        next_status: AttemptStatus,
        needs_cancellation: bool,
    },
}

/// Decide how durable attempt state changes when a daemon proves that the
/// physical resource is still active after reconnect. Resource existence does
/// not prove task handoff: restore preserves the durable execution phase.
pub const fn active_attempt_restore_decision(
    current_status: AttemptStatus,
) -> ActiveAttemptRestoreDecision {
    match current_status {
        AttemptStatus::Dispatched | AttemptStatus::Running => {
            ActiveAttemptRestoreDecision::Restore {
                next_status: current_status,
                needs_cancellation: false,
            }
        }
        AttemptStatus::Killing => ActiveAttemptRestoreDecision::Restore {
            next_status: AttemptStatus::Killing,
            needs_cancellation: true,
        },
        AttemptStatus::Pending
        | AttemptStatus::PendingPlacement
        | AttemptStatus::ContextPending
        | AttemptStatus::Succeeded
        | AttemptStatus::Failed
        | AttemptStatus::Skipped
        | AttemptStatus::Killed => ActiveAttemptRestoreDecision::Ignore,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeCallbackKind {
    BlockComplete,
    BlockFailed,
    BlockKilled,
}

impl RuntimeCallbackKind {
    pub const fn wire(self) -> &'static str {
        match self {
            Self::BlockComplete => "block_complete",
            Self::BlockFailed => "block_failed",
            Self::BlockKilled => "block_killed",
        }
    }

    pub fn accepted_statuses(self) -> Vec<AttemptStatus> {
        match self {
            Self::BlockComplete | Self::BlockFailed | Self::BlockKilled => {
                vec![
                    AttemptStatus::Dispatched,
                    AttemptStatus::Running,
                    AttemptStatus::Killing,
                ]
            }
        }
    }
}

pub fn parse_runtime_callback_kind(value: &str) -> Option<RuntimeCallbackKind> {
    match value.trim() {
        "block_complete" => Some(RuntimeCallbackKind::BlockComplete),
        "block_failed" => Some(RuntimeCallbackKind::BlockFailed),
        "block_killed" => Some(RuntimeCallbackKind::BlockKilled),
        _ => None,
    }
}

pub const DEP_FAILED_RESOLUTION: &str = "dep_failed";
pub const EXECUTED_RESOLUTION: &str = "executed";
pub const CACHED_RESOLUTION: &str = "cached";
pub const SEEDED_RESOLUTION: &str = "seeded";
pub const SKIPPED_RESOLUTION: &str = "skipped";

pub fn normalize_attempt_resolution(value: &str) -> Option<&'static str> {
    match value.trim() {
        EXECUTED_RESOLUTION => Some(EXECUTED_RESOLUTION),
        CACHED_RESOLUTION => Some(CACHED_RESOLUTION),
        SEEDED_RESOLUTION => Some(SEEDED_RESOLUTION),
        SKIPPED_RESOLUTION => Some(SKIPPED_RESOLUTION),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptRetryDecision {
    Retry { next_retry_count: i32 },
    NoComputePool,
    Exhausted,
}

pub fn attempt_retry_decision(
    has_compute_pool: bool,
    retry_count: i32,
    retry_limit: i32,
) -> AttemptRetryDecision {
    if !has_compute_pool {
        return AttemptRetryDecision::NoComputePool;
    }

    if retry_count >= retry_limit {
        return AttemptRetryDecision::Exhausted;
    }

    AttemptRetryDecision::Retry {
        next_retry_count: retry_count + 1,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptClaimReleaseAction {
    Requeued,
    Failed,
}

impl AttemptClaimReleaseAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Requeued => "requeued",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AttemptClaimReleaseError {
    #[error("release replay status {status:?} is not a release outcome")]
    InvalidReplayStatus { status: AttemptStatus },
}

pub fn attempt_claim_release_action_for_status(
    status: AttemptStatus,
) -> Result<AttemptClaimReleaseAction, AttemptClaimReleaseError> {
    match status {
        AttemptStatus::PendingPlacement => Ok(AttemptClaimReleaseAction::Requeued),
        AttemptStatus::Failed => Ok(AttemptClaimReleaseAction::Failed),
        _ => Err(AttemptClaimReleaseError::InvalidReplayStatus { status }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptTransition {
    pub from: AttemptStatus,
    pub to: AttemptStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptTransitionOutput {
    pub transition: AttemptTransition,
    pub starts_timer: bool,
    pub completes_timer: bool,
    pub clears_dispatch_claim: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AttemptTransitionError {
    #[error("attempt status transition from {from:?} to {to:?} is not allowed")]
    InvalidTransition {
        from: AttemptStatus,
        to: AttemptStatus,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AttemptDispatchClaimError {
    #[error("attempt is already dispatched; a dispatch claim cannot reassign it")]
    AlreadyDispatched,
    #[error("attempt status {from:?} is not claimable for dispatch")]
    NotClaimable { from: AttemptStatus },
}

/// Strict dispatch-claim transition. Unlike `transition_attempt_status`, a
/// claim is NOT idempotent across callers: the `from == to` short-circuit
/// there exists for repeated status reports, but re-claiming an attempt that
/// is already `Dispatched` must fail so two dispatch loops can never assign
/// the same attempt to different runners. Same-request retries are absorbed
/// by the request-id idempotency layer before this is consulted.
pub fn claim_attempt_dispatch_transition(
    from: AttemptStatus,
) -> Result<AttemptTransitionOutput, AttemptDispatchClaimError> {
    match from {
        AttemptStatus::PendingPlacement => Ok(output(from, AttemptStatus::Dispatched)),
        AttemptStatus::Dispatched => Err(AttemptDispatchClaimError::AlreadyDispatched),
        _ => Err(AttemptDispatchClaimError::NotClaimable { from }),
    }
}

pub fn transition_attempt_status(
    from: AttemptStatus,
    to: AttemptStatus,
) -> Result<AttemptTransitionOutput, AttemptTransitionError> {
    if from == to {
        return Ok(output(from, to));
    }
    if from == AttemptStatus::Killing {
        return Err(AttemptTransitionError::InvalidTransition { from, to });
    }

    let allowed = match to {
        AttemptStatus::Pending => false,
        AttemptStatus::ContextPending => matches!(from, AttemptStatus::Pending),
        AttemptStatus::PendingPlacement => from.is_cancelable(),
        AttemptStatus::Dispatched => matches!(from, AttemptStatus::PendingPlacement),
        // Pending runs directly when an EXPANDER expands its fragment into
        // child attempts. Context-pending expansion resumes here once its
        // authoring context becomes available.
        AttemptStatus::Running => {
            matches!(
                from,
                AttemptStatus::Pending | AttemptStatus::ContextPending | AttemptStatus::Dispatched
            )
        }
        AttemptStatus::Killing => from.is_killable(),
        // Pending succeeds directly through cached/seeded output reuse
        // (AttemptResolution cached/seeded): reuse applies at leaf-tick time,
        // before any dispatch exists.
        AttemptStatus::Succeeded => matches!(
            from,
            AttemptStatus::Pending | AttemptStatus::Dispatched | AttemptStatus::Running
        ),
        AttemptStatus::Failed => matches!(
            from,
            AttemptStatus::Pending
                | AttemptStatus::ContextPending
                | AttemptStatus::PendingPlacement
                | AttemptStatus::Dispatched
                | AttemptStatus::Running
        ),
        AttemptStatus::Skipped => from.is_cancelable(),
        AttemptStatus::Killed => from.is_cancelable(),
    };

    if !allowed {
        return Err(AttemptTransitionError::InvalidTransition { from, to });
    }

    Ok(output(from, to))
}

/// A fenced worker's terminal report confirms that its work has stopped after
/// a durable cancellation request. Keeping this edge out of the
/// ordinary transition API prevents store commands from terminalizing the
/// attempt without atomically closing its run-level cancellation.
pub fn finalize_confirmed_attempt_cancellation(
    from: AttemptStatus,
) -> Result<AttemptTransitionOutput, AttemptTransitionError> {
    if from != AttemptStatus::Killing {
        return Err(AttemptTransitionError::InvalidTransition {
            from,
            to: AttemptStatus::Killed,
        });
    }
    Ok(output(from, AttemptStatus::Killed))
}

/// The cancellation reconciler's sole terminal when physical completion can
/// no longer be observed. Keeping this edge out of
/// [`transition_attempt_status`] prevents ordinary attempt commands from
/// reporting an execution failure while a kill is merely in flight.
pub fn finalize_unconfirmed_attempt_cancellation(
    from: AttemptStatus,
) -> Result<AttemptTransitionOutput, AttemptTransitionError> {
    if from != AttemptStatus::Killing {
        return Err(AttemptTransitionError::InvalidTransition {
            from,
            to: AttemptStatus::Failed,
        });
    }
    Ok(output(from, AttemptStatus::Failed))
}

pub fn attempt_status_wire(status: AttemptStatus) -> &'static str {
    match status {
        AttemptStatus::Pending => "pending",
        AttemptStatus::PendingPlacement => "pending_placement",
        AttemptStatus::ContextPending => "context_pending",
        AttemptStatus::Dispatched => "dispatched",
        AttemptStatus::Running => "running",
        AttemptStatus::Killing => "killing",
        AttemptStatus::Succeeded => "succeeded",
        AttemptStatus::Failed => "failed",
        AttemptStatus::Skipped => "skipped",
        AttemptStatus::Killed => "killed",
    }
}

pub fn parse_attempt_status(status: &str) -> Option<AttemptStatus> {
    match status.trim() {
        "pending" => Some(AttemptStatus::Pending),
        "pending_placement" => Some(AttemptStatus::PendingPlacement),
        "context_pending" => Some(AttemptStatus::ContextPending),
        "dispatched" => Some(AttemptStatus::Dispatched),
        "running" => Some(AttemptStatus::Running),
        "killing" => Some(AttemptStatus::Killing),
        "succeeded" => Some(AttemptStatus::Succeeded),
        "failed" => Some(AttemptStatus::Failed),
        "skipped" => Some(AttemptStatus::Skipped),
        "killed" => Some(AttemptStatus::Killed),
        _ => None,
    }
}

pub fn attempt_runtime_state_update_accepted_statuses() -> Vec<AttemptStatus> {
    vec![
        AttemptStatus::Pending,
        AttemptStatus::ContextPending,
        AttemptStatus::PendingPlacement,
        AttemptStatus::Dispatched,
        AttemptStatus::Running,
        AttemptStatus::Killing,
    ]
}

pub fn compute_endpoint_action_attempt_match_accepted_statuses(
    kind: ComputeEndpointActionAttemptMatchKind,
) -> Vec<AttemptStatus> {
    match kind {
        ComputeEndpointActionAttemptMatchKind::Live => vec![
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            AttemptStatus::Killing,
        ],
        ComputeEndpointActionAttemptMatchKind::Startable => {
            vec![AttemptStatus::Dispatched, AttemptStatus::Running]
        }
    }
}

/// Endpoint supervision owns startup only. Once running, worker control owns liveness.
pub fn attempt_lease_renewal_accepted_statuses() -> Vec<AttemptStatus> {
    vec![AttemptStatus::Dispatched]
}

fn output(from: AttemptStatus, to: AttemptStatus) -> AttemptTransitionOutput {
    AttemptTransitionOutput {
        transition: AttemptTransition { from, to },
        starts_timer: to == AttemptStatus::Running && from != AttemptStatus::Running,
        completes_timer: to.is_terminal(),
        clears_dispatch_claim: to.is_terminal(),
    }
}
