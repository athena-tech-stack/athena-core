//! The turn scheduler's frontier builder — the engine port's pure core.
//! Verbatim semantics from turn_engine._build_next_frontier: the ordered
//! walk over unresolved calls, deny skipping, consecutive-confirmation
//! approval batching, and catalog-declared parallel batches.

use crate::tool_permission::{PermissionAction, PermissionDecision};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum Frontier {
    /// No unresolved calls remain.
    Done,
    /// Execute these calls now (a parallel batch or a serial singleton).
    Executable(Vec<usize>),
    /// These consecutive calls need user confirmation first.
    Approval(Vec<usize>),
}

#[derive(Debug, Clone)]
pub struct FrontierCall {
    pub state: String,
    pub permission_decision: PermissionDecision,
    pub invocation_meta: Value,
    pub routing_facts: Value,
}

fn is_parallel_candidate(meta: &Value) -> bool {
    meta.get("mutation_tier").and_then(Value::as_str) == Some("read_only")
        && meta.get("concurrency").and_then(Value::as_str) == Some("parallel_safe")
}

/// The ordered frontier walk. Returns call indices into the input slice;
/// callers mark planned→ready on the chosen executables.
pub fn build_next_frontier(calls: &[FrontierCall]) -> Frontier {
    let unresolved: Vec<usize> = calls
        .iter()
        .enumerate()
        .filter(|(_, call)| call.state == "planned" || call.state == "ready")
        .map(|(index, _)| index)
        .collect();
    if unresolved.is_empty() {
        return Frontier::Done;
    }
    let mut chosen: Vec<usize> = Vec::new();
    let mut position = 0usize;
    while position < unresolved.len() {
        let index = unresolved[position];
        let call = &calls[index];
        match call.permission_decision.action {
            PermissionAction::Deny => {
                position += 1;
                continue;
            }
            PermissionAction::NeedsConfirmation => {
                if !chosen.is_empty() {
                    return Frontier::Executable(chosen);
                }
                // Batch the consecutive confirmations (deny-skipped).
                let mut phase: Vec<usize> = Vec::new();
                for &candidate_index in &unresolved[position..] {
                    let candidate = &calls[candidate_index];
                    match candidate.permission_decision.action {
                        PermissionAction::Deny => continue,
                        PermissionAction::NeedsConfirmation => phase.push(candidate_index),
                        PermissionAction::Allow => break,
                    }
                }
                return Frontier::Approval(phase);
            }
            PermissionAction::Allow => {}
        }
        if !is_parallel_candidate(&call.invocation_meta) {
            if !chosen.is_empty() {
                return Frontier::Executable(chosen);
            }
            return Frontier::Executable(vec![index]);
        }
        chosen.push(index);
        position += 1;
    }
    if chosen.is_empty() {
        Frontier::Done
    } else {
        Frontier::Executable(chosen)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn call(state: &str, action: PermissionAction, meta: Value, routing: Value) -> FrontierCall {
        FrontierCall {
            state: state.to_string(),
            permission_decision: PermissionDecision {
                action,
                mode: "skip".into(),
                reason: None,
                chain: vec![],
            },
            invocation_meta: meta,
            routing_facts: routing,
        }
    }

    fn parallel_meta() -> Value {
        json!({
            "mutation_tier": "read_only",
            "concurrency": "parallel_safe",
        })
    }

    #[test]
    fn empty_is_done() {
        assert_eq!(build_next_frontier(&[]), Frontier::Done);
        let resolved = [call(
            "succeeded",
            PermissionAction::Allow,
            json!({}),
            json!({}),
        )];
        assert_eq!(build_next_frontier(&resolved), Frontier::Done);
    }

    #[test]
    fn catalog_declared_parallel_reads_batch_without_inferred_locks() {
        let calls = [
            call(
                "planned",
                PermissionAction::Allow,
                json!({
                    "mutation_tier": "read_only",
                    "concurrency": "parallel_safe",
                }),
                json!({}),
            ),
            call(
                "planned",
                PermissionAction::Allow,
                json!({
                    "mutation_tier": "read_only",
                    "concurrency": "parallel_safe",
                }),
                json!({}),
            ),
            call(
                "planned",
                PermissionAction::Allow,
                parallel_meta(),
                json!({}),
            ),
        ];
        assert_eq!(
            build_next_frontier(&calls),
            Frontier::Executable(vec![0, 1, 2])
        );
    }

    #[test]
    fn serial_call_flushes_the_batch() {
        let calls = [
            call(
                "planned",
                PermissionAction::Allow,
                parallel_meta(),
                json!({}),
            ),
            call(
                "planned",
                PermissionAction::Allow,
                json!({"mutation_tier": "mutating"}),
                json!({}),
            ),
        ];
        assert_eq!(build_next_frontier(&calls), Frontier::Executable(vec![0]));
    }

    #[test]
    fn leading_serial_is_a_singleton() {
        let calls = [
            call(
                "planned",
                PermissionAction::Allow,
                json!({"mutation_tier": "mutating"}),
                json!({}),
            ),
            call(
                "planned",
                PermissionAction::Allow,
                parallel_meta(),
                json!({}),
            ),
        ];
        assert_eq!(build_next_frontier(&calls), Frontier::Executable(vec![0]));
    }

    #[test]
    fn consecutive_confirmations_batch_with_deny_skipped() {
        let calls = [
            call(
                "planned",
                PermissionAction::NeedsConfirmation,
                json!({}),
                json!({}),
            ),
            call("planned", PermissionAction::Deny, json!({}), json!({})),
            call(
                "planned",
                PermissionAction::NeedsConfirmation,
                json!({}),
                json!({}),
            ),
            call(
                "planned",
                PermissionAction::Allow,
                parallel_meta(),
                json!({}),
            ),
        ];
        assert_eq!(build_next_frontier(&calls), Frontier::Approval(vec![0, 2]));
    }

    #[test]
    fn chosen_wins_before_confirmation() {
        let calls = [
            call(
                "planned",
                PermissionAction::Allow,
                parallel_meta(),
                json!({}),
            ),
            call(
                "planned",
                PermissionAction::NeedsConfirmation,
                json!({}),
                json!({}),
            ),
        ];
        assert_eq!(build_next_frontier(&calls), Frontier::Executable(vec![0]));
    }

    #[test]
    fn deny_only_is_done() {
        let calls = [call(
            "planned",
            PermissionAction::Deny,
            json!({}),
            json!({}),
        )];
        assert_eq!(build_next_frontier(&calls), Frontier::Done);
    }

    #[test]
    fn routing_facts_are_not_execution_locks() {
        let meta = parallel_meta();
        let calls = [
            call(
                "planned",
                PermissionAction::Allow,
                meta.clone(),
                json!({"compute_endpoint_id": "e1"}),
            ),
            call(
                "planned",
                PermissionAction::Allow,
                parallel_meta(),
                json!({"compute_endpoint_id": "e2"}),
            ),
        ];
        assert_eq!(
            build_next_frontier(&calls),
            Frontier::Executable(vec![0, 1])
        );
    }

    #[test]
    fn parallel_safe_read_requires_no_inferred_resource_scope() {
        let bare = json!({"mutation_tier": "read_only", "concurrency": "parallel_safe"});
        let calls = [
            call("planned", PermissionAction::Allow, bare.clone(), json!({})),
            call("planned", PermissionAction::Allow, bare, json!({})),
        ];
        assert_eq!(
            build_next_frontier(&calls),
            Frontier::Executable(vec![0, 1])
        );
    }
}
