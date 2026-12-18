//! The turn phase machine — the loop around the frontier builder. Pure
//! decision logic: given the turn's calls after a model turn (or after a
//! frontier execution), decide the next phase and the directive outcome.
//! The driver applies the decisions; the stores persist them.

use crate::turn_frontier::{build_next_frontier, Frontier, FrontierCall};

/// One scheduling decision from the machine.
#[derive(Debug, Clone, PartialEq)]
pub enum PhaseDecision {
    /// The turn is complete. `outcome` is `continue` when tool results must
    /// feed a continuation turn, `complete` otherwise.
    Complete { outcome: DirectiveOutcome },
    /// Present these call indices for user confirmation and park the turn.
    WaitApproval { calls: Vec<usize> },
    /// Execute these call indices now, then re-advance the machine.
    Execute { calls: Vec<usize> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectiveOutcome {
    Complete,
    Continue,
    Wait,
    Drop,
    Fail,
    Interrupt,
}

/// The call facts the completion arm needs beyond the frontier's inputs.
#[derive(Debug, Clone)]
pub struct CompletionCall {
    pub has_result_block: bool,
    pub is_terminal_delegation: bool,
}

/// Advance the machine one step over the reloaded calls.
/// `completion` carries the per-call completion facts aligned by index.
pub fn advance(calls: &[FrontierCall], completion: &[CompletionCall]) -> PhaseDecision {
    match build_next_frontier(calls) {
        Frontier::Done => {
            let with_results: Vec<&CompletionCall> = completion
                .iter()
                .filter(|call| call.has_result_block)
                .collect();
            let outcome = if with_results.iter().all(|call| call.is_terminal_delegation) {
                DirectiveOutcome::Complete
            } else {
                DirectiveOutcome::Continue
            };
            PhaseDecision::Complete { outcome }
        }
        Frontier::Approval(calls) => PhaseDecision::WaitApproval { calls },
        Frontier::Executable(calls) => PhaseDecision::Execute { calls },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_permission::{PermissionAction, PermissionDecision};
    use serde_json::json;

    fn call(state: &str) -> FrontierCall {
        FrontierCall {
            state: state.to_string(),
            permission_decision: PermissionDecision {
                action: PermissionAction::Allow,
                mode: "skip".into(),
                reason: None,
                chain: vec![],
            },
            invocation_meta: json!({}),
            routing_facts: json!({}),
        }
    }

    #[test]
    fn no_results_completes() {
        let calls = [call("succeeded")];
        let completion = [CompletionCall {
            has_result_block: false,
            is_terminal_delegation: false,
        }];
        assert_eq!(
            advance(&calls, &completion),
            PhaseDecision::Complete {
                outcome: DirectiveOutcome::Complete
            }
        );
    }

    #[test]
    fn results_continue() {
        let calls = [call("succeeded")];
        let completion = [CompletionCall {
            has_result_block: true,
            is_terminal_delegation: false,
        }];
        assert_eq!(
            advance(&calls, &completion),
            PhaseDecision::Complete {
                outcome: DirectiveOutcome::Continue
            }
        );
    }

    #[test]
    fn all_terminal_delegations_complete() {
        let calls = [call("succeeded"), call("succeeded")];
        let completion = [
            CompletionCall {
                has_result_block: true,
                is_terminal_delegation: true,
            },
            CompletionCall {
                has_result_block: true,
                is_terminal_delegation: true,
            },
        ];
        assert_eq!(
            advance(&calls, &completion),
            PhaseDecision::Complete {
                outcome: DirectiveOutcome::Complete
            }
        );
    }

    #[test]
    fn pending_calls_execute() {
        let calls = [FrontierCall {
            state: "planned".to_string(),
            permission_decision: PermissionDecision {
                action: PermissionAction::Allow,
                mode: "skip".into(),
                reason: None,
                chain: vec![],
            },
            invocation_meta: json!({"mutation_tier": "mutating"}),
            routing_facts: json!({}),
        }];
        let completion = [CompletionCall {
            has_result_block: false,
            is_terminal_delegation: false,
        }];
        assert_eq!(
            advance(&calls, &completion),
            PhaseDecision::Execute { calls: vec![0] }
        );
    }

    #[test]
    fn confirmations_wait() {
        let calls = [FrontierCall {
            state: "planned".to_string(),
            permission_decision: PermissionDecision {
                action: PermissionAction::NeedsConfirmation,
                mode: "ask".into(),
                reason: None,
                chain: vec![],
            },
            invocation_meta: json!({}),
            routing_facts: json!({}),
        }];
        let completion = [CompletionCall {
            has_result_block: false,
            is_terminal_delegation: false,
        }];
        assert_eq!(
            advance(&calls, &completion),
            PhaseDecision::WaitApproval { calls: vec![0] }
        );
    }
}
