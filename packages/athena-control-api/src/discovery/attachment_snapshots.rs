//! Presentation-only issues for unavailable attachment hosts.

use super::SourcePresentationIssue;

// ---------------------------------------------------------------------------
// Attachment error/host-unavailable snapshots and availability overrides used
// when neither the durable live projection nor a published snapshot is usable.
// ---------------------------------------------------------------------------

const HOST_UNAVAILABLE_MESSAGE: &str = "Session attachment host is unavailable. The user needs to \
    run 'athena sync' in their terminal to connect an endpoint.";

pub(crate) fn attachment_error_issue(message: impl Into<String>) -> SourcePresentationIssue {
    SourcePresentationIssue {
        stage: "session_attachment",
        message: message.into(),
    }
}

pub(crate) fn attachment_host_unavailable_issue() -> SourcePresentationIssue {
    attachment_error_issue(HOST_UNAVAILABLE_MESSAGE)
}

#[cfg(test)]
mod attachment_state_tests {
    use super::*;

    #[test]
    fn error_issue_carries_the_stage() {
        let issue = attachment_error_issue("boom");
        assert_eq!(issue.stage, "session_attachment");
        assert_eq!(issue.message, "boom");
    }

    #[test]
    fn host_unavailable_uses_the_terminal_message() {
        let issue = attachment_host_unavailable_issue();
        assert!(issue.message.contains("unavailable"));
    }
}
