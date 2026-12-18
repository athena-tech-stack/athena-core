use athena_core_control::RunLaunchSource;

#[derive(Debug, Clone, Copy)]
pub struct LaunchBoundary<'a> {
    pub lab_id: &'a str,
    pub launch_source: &'a RunLaunchSource,
    pub launch_session_id: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvariantViolation {
    MissingLabId,
    InvalidLaunchSource,
    AttachmentWithoutLaunchSession,
}

pub fn validate_launch_boundary(boundary: LaunchBoundary<'_>) -> Result<(), InvariantViolation> {
    if boundary.lab_id.trim().is_empty() {
        return Err(InvariantViolation::MissingLabId);
    }
    boundary
        .launch_source
        .validate()
        .map_err(|_| InvariantViolation::InvalidLaunchSource)?;
    if matches!(boundary.launch_source, RunLaunchSource::Attachment { .. })
        && boundary.launch_session_id.is_none()
    {
        return Err(InvariantViolation::AttachmentWithoutLaunchSession);
    }
    Ok(())
}

pub const SESSION_SURFACE_INVARIANTS: &[&str] = &[
    "attachment_id is the only interactive repo identity",
    "SessionAttachment is a caller-owned ordered repo handle",
    "AuthoringContext is canonical per workspace and branch",
    "actor branch selection is stored on the caller-owned session attachment",
    "daemon/worktree placement belongs to materialization binding",
    "every run is lab-owned",
    "launch_source is typed immutable source provenance",
    "launch provenance is launch_session_id",
];

pub const WORKFLOW_PAYLOAD_INVARIANTS: &[&str] = &[
    "workflow = code/workflow bytes",
    "inputs = root workflow values",
    "config_overrides = pure value/config material",
    "launch_policy = execution/runtime knobs only",
    "gates = run control-flow conditions only",
];

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::{PublishedRefSelector, RunLaunchSource};

    fn source() -> RunLaunchSource {
        RunLaunchSource::PublishedRef {
            repo_id: "example.com/repo".to_string(),
            repo_url: "https://example.com/repo.git".to_string(),
            requested_ref: PublishedRefSelector::Commit {
                commit_sha: "abc123".to_string(),
            },
            commit_sha: "abc123".to_string(),
        }
    }

    #[test]
    fn typed_launch_source_is_independent_of_lab_ownership() {
        let source = source();
        assert_eq!(
            validate_launch_boundary(LaunchBoundary {
                lab_id: "lab-1",
                launch_source: &source,
                launch_session_id: None,
            }),
            Ok(())
        );
    }
}
