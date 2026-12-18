use athena_core_control::{
    pending_session_directive_is_admissible, SESSION_INTERRUPT_DIRECTIVE_KIND,
    SESSION_MANUAL_DIRECTIVE_KINDS, SESSION_RESPONSE_DIRECTIVE_KINDS,
    SESSION_SYSTEM_EVENT_DIRECTIVE_KIND,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDirectiveClaimCandidate {
    pub directive_id: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDirectiveClaimPlan {
    pub primary_directive_id: Option<String>,
}

pub fn session_directive_claim_plan(
    transcript_status: &str,
    pending_directives: &[SessionDirectiveClaimCandidate],
) -> SessionDirectiveClaimPlan {
    if transcript_status == "waiting" {
        return plan_primary(
            oldest_pending_directive(
                pending_directives,
                &[SESSION_INTERRUPT_DIRECTIVE_KIND],
                transcript_status,
            )
            .or_else(|| {
                oldest_pending_directive(
                    pending_directives,
                    SESSION_RESPONSE_DIRECTIVE_KINDS,
                    transcript_status,
                )
            })
            .map(|candidate| candidate.directive_id.clone()),
        );
    }

    if let Some(interrupt) = oldest_pending_directive(
        pending_directives,
        &[SESSION_INTERRUPT_DIRECTIVE_KIND],
        transcript_status,
    ) {
        return plan_primary(Some(interrupt.directive_id.clone()));
    }

    if let Some(manual) = oldest_pending_directive(
        pending_directives,
        SESSION_MANUAL_DIRECTIVE_KINDS,
        transcript_status,
    ) {
        return plan_primary(Some(manual.directive_id.clone()));
    }

    if let Some(system_event) = oldest_pending_directive(
        pending_directives,
        &[SESSION_SYSTEM_EVENT_DIRECTIVE_KIND],
        transcript_status,
    ) {
        return plan_primary(Some(system_event.directive_id.clone()));
    }

    plan_primary(None)
}

fn plan_primary(primary_directive_id: Option<String>) -> SessionDirectiveClaimPlan {
    SessionDirectiveClaimPlan {
        primary_directive_id,
    }
}

fn oldest_pending_directive<'a>(
    pending_directives: &'a [SessionDirectiveClaimCandidate],
    kinds: &[&str],
    transcript_status: &str,
) -> Option<&'a SessionDirectiveClaimCandidate> {
    pending_directives.iter().find(|candidate| {
        kinds.contains(&candidate.kind.as_str())
            && pending_session_directive_is_admissible(transcript_status, &candidate.kind)
    })
}
