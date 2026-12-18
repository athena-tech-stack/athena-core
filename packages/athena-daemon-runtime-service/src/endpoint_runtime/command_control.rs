//! Command classification, crash replay policy, and durable synthetic outcomes.

use std::time::Duration;

use athena_core_control::FailureKind;
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, CancelCommand, CommandResult, DurableAckDisposition,
    EndpointCommand,
};

use super::EndpointRuntimeError;
use crate::failure_projection::{encode_failure, known_failure};

pub(super) const AMBIGUOUS_COMMAND_CODE: &str =
    athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CrashReplayPolicy {
    Reexecute,
    CompleteAmbiguous,
}

pub(super) fn cancelled_command_result(cancel: &CancelCommand) -> CommandResult {
    let reason = cancel.reason.trim();
    let message = if reason.is_empty() {
        "endpoint command was cancelled before execution".to_owned()
    } else {
        format!("endpoint command was cancelled before execution: {reason}")
    };
    CommandResult {
        fence: None,
        command_id: cancel.target_command_id.clone(),
        // The target command UUID is a stable idempotency key for this exact
        // synthetic terminal result across cancel-command replay.
        result_id: cancel.target_command_id.clone(),
        outcome: Some(command_result::Outcome::Failure(known_failure(
            FailureKind::FailedPrecondition,
            "command_cancelled",
            message,
            false,
        ))),
    }
}

pub(super) fn command_is_control(command: &EndpointCommand) -> bool {
    matches!(
        command.payload.as_ref(),
        Some(endpoint_command::Payload::Cancel(_) | endpoint_command::Payload::Drain(_))
    )
}

pub(super) fn command_drain_grace(command: &EndpointCommand) -> Option<Duration> {
    match command.payload.as_ref() {
        Some(endpoint_command::Payload::Drain(command)) => {
            Some(Duration::from_secs(u64::from(command.grace_seconds)))
        }
        _ => None,
    }
}

/// Classify the exact crash boundary for a command whose durable phase is
/// RUNNING. Reexecution is reserved for read-only work or mutations with a
/// command-keyed receipt / exact desired-state check.
pub(super) fn command_crash_replay_policy(command: &EndpointCommand) -> CrashReplayPolicy {
    use endpoint_command::Payload;

    match command.payload.as_ref() {
        Some(
            Payload::EnsureMaterialization(_)
            | Payload::FindManagedWorktree(_)
            | Payload::AdoptManagedWorktree(_)
            | Payload::DeleteMaterialization(_)
            | Payload::GetMaterializationStatus(_)
            | Payload::GetWorkspaceRegistry(_)
            | Payload::ListConfigs(_)
            | Payload::ReadConfig(_)
            | Payload::DiscoverWorkspace(_)
            | Payload::PrepareExactPublication(_)
            | Payload::UploadCodeBundle(_)
            | Payload::InspectImage(_)
            | Payload::InspectDiscovery(_)
            | Payload::GitStatus(_)
            | Payload::GitCommit(_)
            | Payload::ListRemoteBranches(_)
            | Payload::GetRemoteHead(_)
            | Payload::ReadWorkspaceFile(_)
            | Payload::WriteWorkspaceFile(_)
            | Payload::SearchWorkspaceFiles(_)
            | Payload::RefreshInspectors(_)
            | Payload::Cancel(_)
            | Payload::Drain(_),
        ) => CrashReplayPolicy::Reexecute,
        Some(Payload::ExecuteRepositoryTool(command))
            if matches!(command.tool_name.as_str(), "apply_patch" | "git_status") =>
        {
            CrashReplayPolicy::Reexecute
        }
        Some(
            Payload::BuildImage(_)
            | Payload::GitPush(_)
            | Payload::ReconcileMaterialization(_)
            | Payload::StartProcessSession(_)
            | Payload::InteractProcessSession(_)
            | Payload::TerminateProcessSession(_)
            | Payload::RunPythonCell(_)
            | Payload::ExecuteRepositoryTool(_),
        )
        | None => CrashReplayPolicy::CompleteAmbiguous,
    }
}

pub(super) fn ambiguous_command_outcome() -> command_result::Outcome {
    command_result::Outcome::Failure(encode_failure(
        athena_core_control::Failure::outcome_unknown(
            FailureKind::FailedPrecondition,
            AMBIGUOUS_COMMAND_CODE,
            "the endpoint restarted after this command began; its external outcome must be \
             inspected before another mutation is issued",
        ),
    ))
}

pub(super) fn validate_durable_ack(disposition: i32) -> Result<(), EndpointRuntimeError> {
    match DurableAckDisposition::try_from(disposition) {
        Ok(
            DurableAckDisposition::Applied
            | DurableAckDisposition::AlreadyApplied
            | DurableAckDisposition::StaleRejected,
        ) => Ok(()),
        _ => Err(EndpointRuntimeError::Protocol(
            "durable acknowledgement disposition is invalid".to_owned(),
        )),
    }
}
