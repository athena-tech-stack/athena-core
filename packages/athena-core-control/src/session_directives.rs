//! Canonical session-directive admission vocabulary shared by the pure claim
//! planner and durable scheduler projections.

pub const SESSION_INTERRUPT_DIRECTIVE_KIND: &str = "interrupt";
pub const SESSION_RESPONSE_DIRECTIVE_KINDS: &[&str] = &["session_response", "permission_response"];
pub const SESSION_MANUAL_DIRECTIVE_KINDS: &[&str] =
    &["user_message", "session_response", "permission_response"];
pub const SESSION_SYSTEM_EVENT_DIRECTIVE_KIND: &str = "system_event";

/// Whether one pending directive is admissible at the current transcript
/// boundary. Processing-work eligibility belongs to the runtime-claim
/// projection, which distinguishes recoverable turns from human waits.
pub fn pending_session_directive_is_admissible(
    transcript_status: &str,
    directive_kind: &str,
) -> bool {
    if directive_kind == SESSION_INTERRUPT_DIRECTIVE_KIND {
        return true;
    }
    if transcript_status == "waiting" {
        return SESSION_RESPONSE_DIRECTIVE_KINDS.contains(&directive_kind);
    }
    SESSION_MANUAL_DIRECTIVE_KINDS.contains(&directive_kind)
        || directive_kind == SESSION_SYSTEM_EVENT_DIRECTIVE_KIND
}

/// Summarize the caller's open Agents for Session and attachment lists.
pub fn session_activity_status<'a>(statuses: impl IntoIterator<Item = &'a str>) -> &'static str {
    let mut summary = "idle";
    for status in statuses {
        match status {
            "processing" => return "processing",
            "waiting" => summary = "waiting",
            "error" if summary == "idle" => summary = "error",
            _ => {}
        }
    }
    summary
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SessionActiveRuntimeProjectionPolicy {
    pub active_turn_phases: Vec<String>,
    pub active_tool_call_states: Vec<String>,
    pub active_pending_request_states: Vec<String>,
    pub waiting_session_question_phase: String,
    pub waiting_approval_phase: String,
}

pub fn session_active_runtime_projection_policy() -> SessionActiveRuntimeProjectionPolicy {
    SessionActiveRuntimeProjectionPolicy {
        active_turn_phases: vec![
            "model_running".to_owned(),
            "scheduling".to_owned(),
            "waiting_approval".to_owned(),
            "waiting_session_question".to_owned(),
        ],
        active_tool_call_states: vec![
            "planned".to_owned(),
            "ready".to_owned(),
            "running".to_owned(),
        ],
        active_pending_request_states: vec!["pending".to_owned(), "response_queued".to_owned()],
        waiting_session_question_phase: "waiting_session_question".to_owned(),
        waiting_approval_phase: "waiting_approval".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_activity_reports_waits_until_an_agent_is_processing() {
        assert_eq!(session_activity_status([]), "idle");
        assert_eq!(session_activity_status(["idle", "error"]), "error");
        assert_eq!(session_activity_status(["waiting", "error"]), "waiting");
        assert_eq!(session_activity_status(["error", "waiting"]), "waiting");
        assert_eq!(
            session_activity_status(["waiting", "processing"]),
            "processing"
        );
        assert_eq!(
            session_activity_status(["processing", "waiting"]),
            "processing"
        );
    }

    #[test]
    fn session_active_runtime_projection_policy_owns_active_filters() {
        let policy = session_active_runtime_projection_policy();

        assert_eq!(
            policy.active_turn_phases,
            vec![
                "model_running",
                "scheduling",
                "waiting_approval",
                "waiting_session_question",
            ]
        );
        assert_eq!(
            policy.active_tool_call_states,
            vec!["planned", "ready", "running"]
        );
        assert_eq!(
            policy.active_pending_request_states,
            vec!["pending", "response_queued"]
        );
        assert_eq!(
            policy.waiting_session_question_phase,
            "waiting_session_question"
        );
        assert_eq!(policy.waiting_approval_phase, "waiting_approval");
    }

    #[test]
    fn idle_transcripts_admit_manual_work_and_system_events() {
        for kind in [
            SESSION_INTERRUPT_DIRECTIVE_KIND,
            "user_message",
            "session_response",
            "permission_response",
        ] {
            assert!(pending_session_directive_is_admissible("idle", kind));
        }
        assert!(pending_session_directive_is_admissible(
            "idle",
            SESSION_SYSTEM_EVENT_DIRECTIVE_KIND,
        ));
    }

    #[test]
    fn waiting_transcripts_only_admit_interrupts_and_responses() {
        assert!(pending_session_directive_is_admissible(
            "waiting",
            SESSION_INTERRUPT_DIRECTIVE_KIND,
        ));
        for kind in SESSION_RESPONSE_DIRECTIVE_KINDS {
            assert!(pending_session_directive_is_admissible("waiting", kind,));
        }
        assert!(!pending_session_directive_is_admissible(
            "waiting",
            "user_message",
        ));
        assert!(!pending_session_directive_is_admissible(
            "waiting",
            SESSION_SYSTEM_EVENT_DIRECTIVE_KIND,
        ));
    }
}
