use serde_json::{Map, Value};
use thiserror::Error;

use crate::{
    gate_predicate_has_gate_refs, normalize_gate_actions, normalize_gate_budget, GatePredicate,
};

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LaunchGateError {
    #[error("{context} must be an object")]
    ExpectedGateObject { context: String },
    #[error("{context} has an invalid predicate: {message}")]
    InvalidPredicate { context: String, message: String },
    #[error("{context} has invalid actions: {message}")]
    InvalidActions { context: String, message: String },
    #[error("{context} has an invalid budget")]
    InvalidBudget { context: String },
}

pub fn normalize_launch_gates(
    gates: &[Value],
    context_prefix: &str,
) -> Result<Vec<Value>, LaunchGateError> {
    gates
        .iter()
        .enumerate()
        .map(|(index, gate)| {
            let gate_object =
                gate.as_object()
                    .ok_or_else(|| LaunchGateError::ExpectedGateObject {
                        context: format!("{context_prefix} #{}", index + 1),
                    })?;
            let context = gate_context(gate_object, context_prefix, index + 1);
            normalize_gate_definition(gate_object, &context).map(Value::Object)
        })
        .collect()
}

fn gate_context(gate: &Map<String, Value>, context_prefix: &str, index: usize) -> String {
    let gate_name = gate
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match gate_name {
        Some(name) => format!("{context_prefix} '{name}'"),
        None => format!("{context_prefix} #{index}"),
    }
}

fn normalize_gate_definition(
    gate: &Map<String, Value>,
    context: &str,
) -> Result<Map<String, Value>, LaunchGateError> {
    let mut normalized = gate.clone();
    let predicate =
        normalized
            .get("predicate")
            .cloned()
            .ok_or_else(|| LaunchGateError::InvalidPredicate {
                context: context.to_string(),
                message: "predicate is required".to_string(),
            })?;
    let predicate = GatePredicate::from_value(predicate).map_err(|message| {
        LaunchGateError::InvalidPredicate {
            context: context.to_string(),
            message,
        }
    })?;
    if gate_predicate_has_gate_refs(&predicate) {
        return Err(LaunchGateError::InvalidPredicate {
            context: context.to_string(),
            message: "gate_ref is supported only by runtime gates".to_string(),
        });
    }
    normalized.insert("predicate".to_string(), predicate.into_value());

    let action_values = normalized
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| LaunchGateError::InvalidActions {
            context: context.to_string(),
            message: "actions must be a non-empty array".to_string(),
        })?;
    let actions =
        normalize_gate_actions(action_values).map_err(|error| LaunchGateError::InvalidActions {
            context: context.to_string(),
            message: error.to_string(),
        })?;
    normalized.insert(
        "actions".to_string(),
        serde_json::to_value(actions).expect("validated gate actions always serialize"),
    );

    if let Some(raw_budget) = normalized.get("budget") {
        let budget = if raw_budget.is_null() {
            None
        } else {
            Some(
                raw_budget
                    .as_i64()
                    .ok_or_else(|| LaunchGateError::InvalidBudget {
                        context: context.to_string(),
                    })?,
            )
        };
        normalize_gate_budget(budget).map_err(|_| LaunchGateError::InvalidBudget {
            context: context.to_string(),
        })?;
    }
    Ok(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn launch_gates_accept_future_patterns_and_canonical_blocks() {
        let gates = vec![json!({
            "name": "future training",
            "predicate": {"type": "attempt_status", "status": "failed", "node": r"sweep\[[0-9]+\]/train"},
            "actions": [{"action": "hold", "action_params": {"block": {
                "repo_url": "https://github.com/acme/repo.git", "block_key": "eval.py:evaluate"
            }}}]
        })];
        let normalized = normalize_launch_gates(&gates, "Launch gate").unwrap();
        assert_eq!(normalized[0]["predicate"]["node"], r"sweep\[[0-9]+\]/train");
        assert_eq!(
            normalized[0]["actions"][0]["action_params"]["block"]["repo_url"],
            "github.com/acme/repo"
        );
    }

    #[test]
    fn launch_gates_reject_retired_targets_invalid_patterns_and_gate_refs() {
        for predicate in [
            json!({"type": "attempt_status", "status": "failed", "node_id": "train"}),
            json!({"type": "attempt_status", "status": "failed", "node": "["}),
            json!({"type": "gate_ref", "gate_id": "gate-1"}),
        ] {
            let gate = json!({"name": "invalid", "predicate": predicate,
                "actions": [{"action": "pause", "action_params": {}}]});
            assert!(normalize_launch_gates(&[gate], "Launch gate").is_err());
        }
    }
}
