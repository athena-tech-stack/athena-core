use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Preparing,
    Created,
    Running,
    Paused,
    Killing,
    Succeeded,
    Failed,
    Killed,
}

impl RunStatus {
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Killed)
    }
}

pub const ACTIVE_RUN_QUOTA_STATUSES: &[RunStatus] = &[
    RunStatus::Preparing,
    RunStatus::Created,
    RunStatus::Running,
    RunStatus::Paused,
    RunStatus::Killing,
];

pub const fn active_run_quota_statuses() -> &'static [RunStatus] {
    ACTIVE_RUN_QUOTA_STATUSES
}

pub const fn run_status_transition_summary(
    expected_status: RunStatus,
    new_status: RunStatus,
) -> &'static str {
    match (expected_status, new_status) {
        (RunStatus::Paused, RunStatus::Running) => "Run resumed",
        (_, RunStatus::Running) => "Run started",
        (_, RunStatus::Paused) => "Run paused",
        (_, RunStatus::Killing) => "Run kill requested",
        (_, RunStatus::Succeeded) => "Run completed",
        (_, RunStatus::Failed) => "Run failed",
        (_, RunStatus::Killed) => "Run killed",
        (_, RunStatus::Preparing) => "Run preparing",
        (_, RunStatus::Created) => "Run created",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepDisplayStatus {
    Preparing,
    Created,
    Running,
    Paused,
    Killing,
    Held,
    Waiting,
    Succeeded,
    Failed,
    Killed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunDisplayTone {
    Active,
    Attention,
    Error,
    Muted,
    Success,
    Waiting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunLoopAction {
    Stop,
    Wait,
    TickPayloadRun,
    TickCancellation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunCapabilities {
    pub can_start: bool,
    pub can_pause: bool,
    pub can_resume: bool,
    pub can_kill: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLifecycleProjection {
    pub display_status: StepDisplayStatus,
    pub display_label: String,
    pub display_tone: RunDisplayTone,
    pub capabilities: RunCapabilities,
    pub blocked_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunStatusProjection {
    pub is_terminal: bool,
    pub has_held_nodes: bool,
    pub has_pause_gate: bool,
    pub lifecycle: RunLifecycleProjection,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLifecycleTransition {
    pub from: RunStatus,
    pub to: RunStatus,
    pub event_message: String,
    pub clears_hold_state: bool,
    pub terminal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RunStatusError {
    #[error("run status transition from {from:?} to {to:?} is not allowed")]
    InvalidTransition { from: RunStatus, to: RunStatus },
}

pub fn transition_run_status(
    from: RunStatus,
    to: RunStatus,
) -> Result<RunLifecycleTransition, RunStatusError> {
    if from == to {
        return Ok(RunLifecycleTransition {
            from,
            to,
            event_message: run_status_transition_summary(from, to).to_string(),
            clears_hold_state: to.is_terminal(),
            terminal: to.is_terminal(),
        });
    }

    let allowed = match to {
        RunStatus::Running => matches!(from, RunStatus::Created | RunStatus::Paused),
        RunStatus::Paused => matches!(from, RunStatus::Running),
        RunStatus::Killing => matches!(
            from,
            RunStatus::Created | RunStatus::Running | RunStatus::Paused
        ),
        RunStatus::Succeeded => matches!(from, RunStatus::Running),
        RunStatus::Failed => matches!(
            from,
            RunStatus::Preparing | RunStatus::Created | RunStatus::Running | RunStatus::Paused
        ),
        RunStatus::Killed => matches!(
            from,
            RunStatus::Created | RunStatus::Running | RunStatus::Paused
        ),
        RunStatus::Preparing | RunStatus::Created => false,
    };

    if !allowed {
        return Err(RunStatusError::InvalidTransition { from, to });
    }

    Ok(RunLifecycleTransition {
        from,
        to,
        event_message: run_status_transition_summary(from, to).to_string(),
        clears_hold_state: to.is_terminal(),
        terminal: to.is_terminal(),
    })
}

/// Finalize a run after every in-flight cancellation has been confirmed by
/// its runtime. Keeping this edge out of [`transition_run_status`] prevents a
/// generic status command from closing the run without inspecting its attempt
/// ledger in the same transaction.
pub fn finalize_confirmed_run_cancellation(
    from: RunStatus,
) -> Result<RunLifecycleTransition, RunStatusError> {
    if from != RunStatus::Killing {
        return Err(RunStatusError::InvalidTransition {
            from,
            to: RunStatus::Killed,
        });
    }
    Ok(RunLifecycleTransition {
        from,
        to: RunStatus::Killed,
        event_message: run_status_transition_summary(from, RunStatus::Killed).to_string(),
        clears_hold_state: true,
        terminal: true,
    })
}

/// The internal Publish-and-Run finalizer is the sole transition allowed to
/// start a provisional run. Keeping this separate from
/// [`transition_run_status`] prevents ordinary start commands from running a
/// reservation before its immutable plan and initial attempts exist.
pub fn finalize_preparing_run_transition(
    from: RunStatus,
) -> Result<RunLifecycleTransition, RunStatusError> {
    if from != RunStatus::Preparing {
        return Err(RunStatusError::InvalidTransition {
            from,
            to: RunStatus::Running,
        });
    }
    Ok(RunLifecycleTransition {
        from,
        to: RunStatus::Running,
        event_message: run_status_transition_summary(from, RunStatus::Running).to_string(),
        clears_hold_state: false,
        terminal: false,
    })
}

/// Finalize a kill whose physical result is no longer observable. This is a
/// specialized reconciliation edge rather than an ordinary status command:
/// callers may confirm `Killed`, but only the bounded cancellation reconciler
/// may honestly classify an unconfirmed kill as `Failed`.
pub fn finalize_unconfirmed_run_cancellation(
    from: RunStatus,
) -> Result<RunLifecycleTransition, RunStatusError> {
    if from != RunStatus::Killing {
        return Err(RunStatusError::InvalidTransition {
            from,
            to: RunStatus::Failed,
        });
    }
    Ok(RunLifecycleTransition {
        from,
        to: RunStatus::Failed,
        event_message: run_status_transition_summary(from, RunStatus::Failed).to_string(),
        clears_hold_state: true,
        terminal: true,
    })
}

pub fn run_status_wire(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Preparing => "preparing",
        RunStatus::Created => "created",
        RunStatus::Running => "running",
        RunStatus::Paused => "paused",
        RunStatus::Killing => "killing",
        RunStatus::Succeeded => "succeeded",
        RunStatus::Failed => "failed",
        RunStatus::Killed => "killed",
    }
}

pub fn parse_run_status(status: &str) -> Option<RunStatus> {
    match status.trim() {
        "preparing" => Some(RunStatus::Preparing),
        "created" => Some(RunStatus::Created),
        "running" => Some(RunStatus::Running),
        "paused" => Some(RunStatus::Paused),
        "killing" => Some(RunStatus::Killing),
        "succeeded" => Some(RunStatus::Succeeded),
        "failed" => Some(RunStatus::Failed),
        "killed" => Some(RunStatus::Killed),
        _ => None,
    }
}

pub fn display_status_wire(status: StepDisplayStatus) -> &'static str {
    match status {
        StepDisplayStatus::Preparing => "preparing",
        StepDisplayStatus::Created => "created",
        StepDisplayStatus::Running => "running",
        StepDisplayStatus::Paused => "paused",
        StepDisplayStatus::Killing => "killing",
        StepDisplayStatus::Held => "held",
        StepDisplayStatus::Waiting => "waiting",
        StepDisplayStatus::Succeeded => "succeeded",
        StepDisplayStatus::Failed => "failed",
        StepDisplayStatus::Killed => "killed",
    }
}

pub fn display_tone_wire(tone: RunDisplayTone) -> &'static str {
    match tone {
        RunDisplayTone::Active => "active",
        RunDisplayTone::Attention => "attention",
        RunDisplayTone::Error => "error",
        RunDisplayTone::Muted => "muted",
        RunDisplayTone::Success => "success",
        RunDisplayTone::Waiting => "waiting",
    }
}

pub fn project_run_status(
    status: RunStatus,
    has_held_nodes: bool,
    has_pause_gate: bool,
    attempt_statuses: &[crate::attempts::AttemptStatus],
) -> RunStatusProjection {
    let is_terminal = status.is_terminal();
    RunStatusProjection {
        is_terminal,
        has_held_nodes: !is_terminal && has_held_nodes,
        has_pause_gate: !is_terminal && has_pause_gate,
        lifecycle: project_run_lifecycle(status, !is_terminal && has_held_nodes, attempt_statuses),
    }
}

pub fn project_run_lifecycle(
    status: RunStatus,
    has_held_nodes: bool,
    attempt_statuses: &[crate::attempts::AttemptStatus],
) -> RunLifecycleProjection {
    let display_status = display_status(status, has_held_nodes, attempt_statuses);
    RunLifecycleProjection {
        display_status,
        display_label: display_label(display_status).to_string(),
        display_tone: display_tone(display_status),
        capabilities: RunCapabilities {
            can_start: status == RunStatus::Created,
            can_pause: status == RunStatus::Running,
            can_resume: status == RunStatus::Paused,
            can_kill: matches!(status, RunStatus::Running | RunStatus::Paused),
        },
        blocked_reason: blocked_reason(status, display_status),
    }
}

pub fn classify_run_loop(status: RunStatus, projection_is_terminal: bool) -> RunLoopAction {
    if projection_is_terminal || status.is_terminal() {
        return RunLoopAction::Stop;
    }
    match status {
        RunStatus::Running => RunLoopAction::TickPayloadRun,
        RunStatus::Killing => RunLoopAction::TickCancellation,
        RunStatus::Preparing | RunStatus::Created | RunStatus::Paused => RunLoopAction::Wait,
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::Killed => RunLoopAction::Stop,
    }
}

fn display_status(
    status: RunStatus,
    has_held_nodes: bool,
    attempt_statuses: &[crate::attempts::AttemptStatus],
) -> StepDisplayStatus {
    match status {
        RunStatus::Running if has_held_nodes => StepDisplayStatus::Held,
        RunStatus::Running if is_waiting_for_context(attempt_statuses) => {
            StepDisplayStatus::Waiting
        }
        RunStatus::Preparing => StepDisplayStatus::Preparing,
        RunStatus::Created => StepDisplayStatus::Created,
        RunStatus::Running => StepDisplayStatus::Running,
        RunStatus::Paused => StepDisplayStatus::Paused,
        RunStatus::Killing => StepDisplayStatus::Killing,
        RunStatus::Succeeded => StepDisplayStatus::Succeeded,
        RunStatus::Failed => StepDisplayStatus::Failed,
        RunStatus::Killed => StepDisplayStatus::Killed,
    }
}

fn is_waiting_for_context(attempt_statuses: &[crate::attempts::AttemptStatus]) -> bool {
    if attempt_statuses.is_empty() {
        return false;
    }
    let has_pending_wait = attempt_statuses.iter().any(|status| {
        matches!(
            status,
            crate::attempts::AttemptStatus::ContextPending
                | crate::attempts::AttemptStatus::PendingPlacement
        )
    });
    has_pending_wait
        && attempt_statuses
            .iter()
            .all(|status| status.is_pre_execution())
}

fn display_label(status: StepDisplayStatus) -> &'static str {
    match status {
        StepDisplayStatus::Preparing => "Preparing",
        StepDisplayStatus::Created => "Created",
        StepDisplayStatus::Running => "Running",
        StepDisplayStatus::Paused => "Paused",
        StepDisplayStatus::Killing => "Killing",
        StepDisplayStatus::Held => "Held",
        StepDisplayStatus::Waiting => "Waiting",
        StepDisplayStatus::Succeeded => "Succeeded",
        StepDisplayStatus::Failed => "Failed",
        StepDisplayStatus::Killed => "Killed",
    }
}

fn display_tone(status: StepDisplayStatus) -> RunDisplayTone {
    match status {
        StepDisplayStatus::Running => RunDisplayTone::Active,
        StepDisplayStatus::Preparing
        | StepDisplayStatus::Paused
        | StepDisplayStatus::Killing
        | StepDisplayStatus::Held => RunDisplayTone::Attention,
        StepDisplayStatus::Waiting => RunDisplayTone::Waiting,
        StepDisplayStatus::Succeeded => RunDisplayTone::Success,
        StepDisplayStatus::Failed => RunDisplayTone::Error,
        StepDisplayStatus::Created | StepDisplayStatus::Killed => RunDisplayTone::Muted,
    }
}

fn blocked_reason(status: RunStatus, display_status: StepDisplayStatus) -> Option<String> {
    match status {
        RunStatus::Preparing => Some("Run is being prepared.".to_string()),
        RunStatus::Created | RunStatus::Running | RunStatus::Paused | RunStatus::Killing => None,
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::Killed => Some(format!(
            "Run is {}.",
            display_label(display_status).to_lowercase()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attempts::AttemptStatus;

    #[test]
    fn allows_current_python_run_transitions() {
        assert!(transition_run_status(RunStatus::Created, RunStatus::Running).is_ok());
        assert!(transition_run_status(RunStatus::Running, RunStatus::Paused).is_ok());
        assert!(transition_run_status(RunStatus::Paused, RunStatus::Running).is_ok());
        assert!(transition_run_status(RunStatus::Running, RunStatus::Killing).is_ok());
        assert!(transition_run_status(RunStatus::Killing, RunStatus::Killed).is_err());
        assert_eq!(
            finalize_confirmed_run_cancellation(RunStatus::Killing)
                .expect("confirmed cancellation transition")
                .to,
            RunStatus::Killed
        );
        assert!(finalize_confirmed_run_cancellation(RunStatus::Running).is_err());
        assert!(transition_run_status(RunStatus::Killing, RunStatus::Failed).is_err());
        assert_eq!(
            finalize_unconfirmed_run_cancellation(RunStatus::Killing)
                .expect("bounded reconciliation transition")
                .to,
            RunStatus::Failed
        );
        assert!(finalize_unconfirmed_run_cancellation(RunStatus::Running).is_err());
        assert!(transition_run_status(RunStatus::Running, RunStatus::Succeeded).is_ok());
        assert!(transition_run_status(RunStatus::Paused, RunStatus::Failed).is_ok());
        assert!(transition_run_status(RunStatus::Preparing, RunStatus::Failed).is_ok());
        assert!(transition_run_status(RunStatus::Created, RunStatus::Failed).is_ok());
    }

    #[test]
    fn only_the_preparing_finalizer_can_start_a_provisional_run() {
        assert_eq!(
            transition_run_status(RunStatus::Preparing, RunStatus::Running),
            Err(RunStatusError::InvalidTransition {
                from: RunStatus::Preparing,
                to: RunStatus::Running,
            })
        );
        assert_eq!(
            finalize_preparing_run_transition(RunStatus::Preparing)
                .expect("internal finalizer transition")
                .to,
            RunStatus::Running
        );
        assert!(finalize_preparing_run_transition(RunStatus::Created).is_err());
    }

    #[test]
    fn rejects_terminal_reopen() {
        assert_eq!(
            transition_run_status(RunStatus::Succeeded, RunStatus::Running),
            Err(RunStatusError::InvalidTransition {
                from: RunStatus::Succeeded,
                to: RunStatus::Running,
            })
        );
    }

    #[test]
    fn projects_held_and_waiting_statuses() {
        let held = project_run_status(RunStatus::Running, true, true, &[]);
        assert_eq!(held.lifecycle.display_status, StepDisplayStatus::Held);
        assert!(held.has_held_nodes);
        assert!(held.has_pause_gate);

        let waiting = project_run_status(
            RunStatus::Running,
            false,
            false,
            &[AttemptStatus::ContextPending, AttemptStatus::Pending],
        );
        assert_eq!(waiting.lifecycle.display_status, StepDisplayStatus::Waiting);
    }

    #[test]
    fn terminal_projection_clears_gate_state() {
        let projected = project_run_status(RunStatus::Failed, true, true, &[]);
        assert!(projected.is_terminal);
        assert!(!projected.has_held_nodes);
        assert!(!projected.has_pause_gate);
    }

    #[test]
    fn classifies_run_loop_from_core_lifecycle_truth() {
        assert_eq!(
            classify_run_loop(RunStatus::Failed, true),
            RunLoopAction::Stop
        );
        assert_eq!(
            classify_run_loop(RunStatus::Failed, false),
            RunLoopAction::Stop
        );
        assert_eq!(
            classify_run_loop(RunStatus::Paused, false),
            RunLoopAction::Wait
        );
        assert_eq!(
            classify_run_loop(RunStatus::Created, false),
            RunLoopAction::Wait
        );
        assert_eq!(
            classify_run_loop(RunStatus::Running, false),
            RunLoopAction::TickPayloadRun
        );
    }

    #[test]
    fn parses_run_status_wire_values() {
        assert_eq!(parse_run_status("running"), Some(RunStatus::Running));
        assert_eq!(parse_run_status(" killed "), Some(RunStatus::Killed));
        assert_eq!(parse_run_status("cancelled"), None);
    }

    #[test]
    fn maps_projection_display_wire_values() {
        assert_eq!(display_status_wire(StepDisplayStatus::Held), "held");
        assert_eq!(display_status_wire(StepDisplayStatus::Running), "running");
        assert_eq!(display_tone_wire(RunDisplayTone::Waiting), "waiting");
        assert_eq!(display_tone_wire(RunDisplayTone::Attention), "attention");
    }

    #[test]
    fn active_run_quota_statuses_match_lifecycle_policy() {
        assert_eq!(
            active_run_quota_statuses(),
            &[
                RunStatus::Preparing,
                RunStatus::Created,
                RunStatus::Running,
                RunStatus::Paused,
                RunStatus::Killing,
            ]
        );
    }

    #[test]
    fn names_run_status_summaries_from_transition_context() {
        assert_eq!(
            run_status_transition_summary(RunStatus::Created, RunStatus::Running),
            "Run started"
        );
        assert_eq!(
            run_status_transition_summary(RunStatus::Paused, RunStatus::Running),
            "Run resumed"
        );
        assert_eq!(
            run_status_transition_summary(RunStatus::Running, RunStatus::Succeeded),
            "Run completed"
        );
        assert_eq!(
            transition_run_status(RunStatus::Paused, RunStatus::Running)
                .unwrap()
                .event_message,
            "Run resumed"
        );
    }
}
