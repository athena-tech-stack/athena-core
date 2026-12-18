//! Closed command/result correspondence for durable endpoint recovery.

#[cfg(test)]
use athena_proto::common::v1::Failure as CommandFailure;
use athena_proto::runtime::endpoint::v1::{
    command_result::Outcome, endpoint_command::Payload, CommandResult, EndpointCommand,
};

pub(super) fn command_result_matches(command: &EndpointCommand, result: &CommandResult) -> bool {
    let Some(payload) = command.payload.as_ref() else {
        return false;
    };
    let Some(outcome) = result.outcome.as_ref() else {
        return false;
    };
    if matches!(outcome, Outcome::Failure(_)) {
        return true;
    }
    matches!(
        (payload, outcome),
        (
            Payload::EnsureMaterialization(_)
                | Payload::GetMaterializationStatus(_)
                | Payload::AdoptManagedWorktree(_),
            Outcome::Materialization(_)
        ) | (
            Payload::DeleteMaterialization(_) | Payload::Cancel(_) | Payload::Drain(_),
            Outcome::Completed(_)
        ) | (
            Payload::GetWorkspaceRegistry(_),
            Outcome::WorkspaceRegistry(_)
        ) | (
            Payload::FindManagedWorktree(_),
            Outcome::ManagedWorktreeFound(_)
        ) | (Payload::ListConfigs(_), Outcome::ConfigList(_))
            | (Payload::ReadConfig(_), Outcome::ConfigDocument(_))
            | (
                Payload::DiscoverWorkspace(_) | Payload::PrepareExactPublication(_),
                Outcome::Discovery(_)
            )
            | (Payload::GitStatus(_), Outcome::GitStatus(_))
            | (Payload::InspectImage(_), Outcome::ImageInspection(_))
            | (
                Payload::InspectDiscovery(_),
                Outcome::DiscoveryInspection(_)
            )
            | (Payload::BuildImage(_), Outcome::ImageBuild(_))
            | (Payload::UploadCodeBundle(_), Outcome::CodeBundleUpload(_))
            | (Payload::GitCommit(_), Outcome::GitCommit(_))
            | (Payload::GitPush(_), Outcome::GitPush(_))
            | (Payload::ListRemoteBranches(_), Outcome::RemoteBranches(_))
            | (Payload::GetRemoteHead(_), Outcome::RemoteHead(_))
            | (Payload::ReadWorkspaceFile(_), Outcome::WorkspaceFile(_))
            | (
                Payload::WriteWorkspaceFile(_),
                Outcome::WorkspaceFileWritten(_)
            )
            | (
                Payload::SearchWorkspaceFiles(_),
                Outcome::WorkspaceFileSearch(_)
            )
            | (Payload::RefreshInspectors(_), Outcome::InspectorCatalog(_))
            | (
                Payload::ReconcileMaterialization(_),
                Outcome::MaterializationReconciled(_)
            )
            | (
                Payload::ExecuteRepositoryTool(_),
                Outcome::RepositoryTool(_)
            )
            | (
                Payload::StartProcessSession(_)
                    | Payload::InteractProcessSession(_)
                    | Payload::TerminateProcessSession(_),
                Outcome::ProcessSession(_)
            )
            | (Payload::RunPythonCell(_), Outcome::PythonCell(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_payload_or_outcome_never_matches() {
        assert!(!command_result_matches(
            &EndpointCommand::default(),
            &CommandResult::default()
        ));
    }

    #[test]
    fn governed_failure_can_close_every_command_kind() {
        let command = EndpointCommand {
            payload: Some(Payload::Drain(Default::default())),
            ..EndpointCommand::default()
        };
        let result = CommandResult {
            outcome: Some(Outcome::Failure(CommandFailure::default())),
            ..CommandResult::default()
        };
        assert!(command_result_matches(&command, &result));
    }

    #[test]
    fn process_session_commands_require_process_session_results() {
        for payload in [
            Payload::StartProcessSession(Default::default()),
            Payload::InteractProcessSession(Default::default()),
            Payload::TerminateProcessSession(Default::default()),
        ] {
            let command = EndpointCommand {
                payload: Some(payload),
                ..EndpointCommand::default()
            };
            let result = CommandResult {
                outcome: Some(Outcome::ProcessSession(Default::default())),
                ..CommandResult::default()
            };
            assert!(command_result_matches(&command, &result));
        }
    }

    #[test]
    fn exact_publication_requires_a_discovery_result() {
        let command = EndpointCommand {
            payload: Some(Payload::PrepareExactPublication(Default::default())),
            ..EndpointCommand::default()
        };
        let discovery = CommandResult {
            outcome: Some(Outcome::Discovery(Default::default())),
            ..CommandResult::default()
        };
        assert!(command_result_matches(&command, &discovery));

        let completed = CommandResult {
            outcome: Some(Outcome::Completed(Default::default())),
            ..CommandResult::default()
        };
        assert!(!command_result_matches(&command, &completed));
    }

    #[test]
    fn image_inspection_and_build_results_cannot_be_interchanged() {
        let inspection = EndpointCommand {
            payload: Some(Payload::InspectImage(Default::default())),
            ..Default::default()
        };
        let build = EndpointCommand {
            payload: Some(Payload::BuildImage(Default::default())),
            ..Default::default()
        };
        let inspected = CommandResult {
            outcome: Some(Outcome::ImageInspection(Default::default())),
            ..Default::default()
        };
        let built = CommandResult {
            outcome: Some(Outcome::ImageBuild(Default::default())),
            ..Default::default()
        };
        assert!(command_result_matches(&inspection, &inspected));
        assert!(command_result_matches(&build, &built));
        assert!(!command_result_matches(&inspection, &built));
        assert!(!command_result_matches(&build, &inspected));
    }
}
