use std::collections::{HashMap, HashSet};

use crate::node_target::{BlockRef, NodeTarget};
use serde_json::Value;

use crate::gate_predicate::{
    AttemptStatusPredicate, ComparisonOperator, CompoundOperator, GatePredicate, GatePredicateView,
    MetricReducer, RunStatusPredicate,
};
use crate::gates::{gate_budget_is_active, GateActionDefinition};

#[derive(Debug, Clone, PartialEq)]
pub struct GateEvaluationEvent {
    pub id: i64,
    pub run_id: String,
    pub node_id: Option<String>,
    pub block: Option<BlockRef>,
    pub event_type: String,
    pub event_name: Option<String>,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateEvaluationCandidate {
    pub gate_id: String,
    pub name: String,
    pub predicate: GatePredicate,
    pub budget: Option<i64>,
    pub actions: Vec<GateActionDefinition>,
    pub created_order: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateEvaluationError {
    /// IDs of gates whose evaluation is blocked by a dependency cycle.
    Cycle(Vec<String>),
}

pub fn event_can_evaluate_gates(event_type: &str) -> bool {
    matches!(event_type, "metric" | "attempt_status" | "run_status")
}

pub fn gates_to_fire_for_event(
    gates: &[GateEvaluationCandidate],
    event: &GateEvaluationEvent,
    metric_history_by_name: &HashMap<String, Vec<f64>>,
) -> Result<Vec<GateEvaluationCandidate>, GateEvaluationError> {
    let sorted_gates = topological_sort_gates(gates)?;
    let mut match_results: HashMap<String, bool> = HashMap::new();
    let mut matched_gates = Vec::new();

    for gate in sorted_gates {
        let metric_history = event
            .event_name
            .as_ref()
            .and_then(|name| metric_history_by_name.get(name))
            .map(Vec::as_slice);
        let matched = evaluate_predicate(&gate.predicate, event, metric_history, &match_results);
        match_results.insert(gate.gate_id.to_string(), matched);
        if matched && gate_budget_is_active(gate.budget) && !gate.actions.is_empty() {
            matched_gates.push(gate);
        }
    }
    Ok(matched_gates)
}

fn topological_sort_gates(
    gates: &[GateEvaluationCandidate],
) -> Result<Vec<GateEvaluationCandidate>, GateEvaluationError> {
    if gates.is_empty() {
        return Ok(Vec::new());
    }

    let gate_ids: HashSet<String> = gates.iter().map(|gate| gate.gate_id.clone()).collect();
    let mut dependencies: HashMap<String, HashSet<String>> = HashMap::new();
    let mut dependents: HashMap<String, HashSet<String>> = gates
        .iter()
        .map(|gate| (gate.gate_id.clone(), HashSet::new()))
        .collect();
    for gate in gates {
        let gate_id = gate.gate_id.clone();
        let deps = gate
            .predicate
            .gate_refs()
            .into_iter()
            .filter(|gate_ref| gate_ids.contains(gate_ref))
            .collect::<HashSet<_>>();
        for dep in &deps {
            dependents
                .entry(dep.clone())
                .or_default()
                .insert(gate_id.clone());
        }
        dependencies.insert(gate_id, deps);
    }

    let mut in_degree = gates
        .iter()
        .map(|gate| {
            let gate_id = gate.gate_id.clone();
            let count = dependencies
                .get(&gate_id)
                .map(HashSet::len)
                .unwrap_or_default();
            (gate_id, count)
        })
        .collect::<HashMap<_, _>>();
    let gate_by_id = gates
        .iter()
        .cloned()
        .map(|gate| (gate.gate_id.clone(), gate))
        .collect::<HashMap<_, _>>();
    let mut queue = gates
        .iter()
        .filter(|gate| in_degree.get(&gate.gate_id).copied().unwrap_or_default() == 0)
        .cloned()
        .collect::<Vec<_>>();
    let mut result = Vec::with_capacity(gates.len());

    while let Some(gate) = pop_next_gate(&mut queue) {
        let gate_id = gate.gate_id.clone();
        result.push(gate);
        let mut dependent_ids = dependents
            .get(&gate_id)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect::<Vec<_>>();
        dependent_ids.sort();
        for dependent_id in dependent_ids {
            let Some(count) = in_degree.get_mut(&dependent_id) else {
                continue;
            };
            *count = count.saturating_sub(1);
            if *count == 0 {
                if let Some(dependent_gate) = gate_by_id.get(&dependent_id) {
                    queue.push(dependent_gate.clone());
                }
            }
        }
    }

    if result.len() != gates.len() {
        let sorted_ids = result
            .iter()
            .map(|gate| gate.gate_id.clone())
            .collect::<HashSet<_>>();
        let implicated_gate_ids = gates
            .iter()
            .filter(|gate| !sorted_ids.contains(&gate.gate_id))
            .map(|gate| gate.gate_id.clone())
            .collect::<Vec<_>>();
        return Err(GateEvaluationError::Cycle(implicated_gate_ids));
    }
    Ok(result)
}

fn pop_next_gate(queue: &mut Vec<GateEvaluationCandidate>) -> Option<GateEvaluationCandidate> {
    let index = queue
        .iter()
        .enumerate()
        .min_by_key(|(_, gate)| (gate.created_order, gate.gate_id.clone()))
        .map(|(index, _)| index)?;
    Some(queue.remove(index))
}

fn evaluate_predicate(
    predicate: &GatePredicate,
    event: &GateEvaluationEvent,
    metric_history: Option<&[f64]>,
    match_results: &HashMap<String, bool>,
) -> bool {
    matches!(
        evaluate_predicate_state(predicate, event, metric_history, match_results),
        Some(true)
    )
}

fn event_matches_target(event: &GateEvaluationEvent, target: &NodeTarget) -> bool {
    let block = event
        .block
        .as_ref()
        .map(|block| (block.repo_url.as_str(), block.block_key.as_str()));
    event
        .node_id
        .as_deref()
        .is_some_and(|node_id| target.matches(node_id, block))
}

fn evaluate_predicate_state(
    predicate: &GatePredicate,
    event: &GateEvaluationEvent,
    metric_history: Option<&[f64]>,
    match_results: &HashMap<String, bool>,
) -> Option<bool> {
    match predicate.view() {
        GatePredicateView::AttemptStatus { status, target } => {
            evaluate_attempt_status(status, target, event)
        }
        GatePredicateView::RunStatus { status } => evaluate_run_status(status, event),
        GatePredicateView::MetricThreshold {
            metric,
            op,
            value,
            target,
        } => evaluate_metric_threshold(metric, op, value, target, event),
        GatePredicateView::MetricWindow {
            metric,
            window,
            reducer,
            op,
            value,
            target,
        } => evaluate_metric_window(
            metric,
            window,
            reducer,
            op,
            value,
            target,
            event,
            metric_history,
        ),
        GatePredicateView::GateRef { gate_id } => evaluate_gate_ref(gate_id, match_results),
        GatePredicateView::Compound {
            operator,
            predicates,
        } => evaluate_compound(operator, predicates, event, metric_history, match_results),
        GatePredicateView::Not { when } => {
            evaluate_predicate_state(when, event, metric_history, match_results)
                .map(|result| !result)
        }
    }
}

fn evaluate_attempt_status(
    required_status: AttemptStatusPredicate,
    target: &NodeTarget,
    event: &GateEvaluationEvent,
) -> Option<bool> {
    if event.event_type != "attempt_status" {
        return None;
    }
    if !event_matches_target(event, target) {
        return None;
    }
    let event_status = string_field(&event.payload, "status")?;
    if required_status == AttemptStatusPredicate::Any {
        return Some(true);
    }
    Some(event_status == required_status.as_str())
}

fn evaluate_run_status(
    required_status: RunStatusPredicate,
    event: &GateEvaluationEvent,
) -> Option<bool> {
    if event.event_type != "run_status" {
        return None;
    }
    let event_status = string_field(&event.payload, "status")?;
    if required_status == RunStatusPredicate::Any {
        return Some(true);
    }
    Some(event_status == required_status.as_str())
}

fn evaluate_metric_threshold(
    metric_name: &str,
    op: ComparisonOperator,
    threshold: f64,
    target: &NodeTarget,
    event: &GateEvaluationEvent,
) -> Option<bool> {
    if event.event_type != "metric" {
        return None;
    }
    if event.event_name.as_deref() != Some(metric_name) {
        return None;
    }
    if !event_matches_target(event, target) {
        return None;
    }
    let value = numeric_field(&event.payload, "value")?;
    Some(compare(value, op, threshold))
}

fn evaluate_metric_window(
    metric_name: &str,
    window_size: u64,
    reducer: MetricReducer,
    op: ComparisonOperator,
    threshold: f64,
    target: &NodeTarget,
    event: &GateEvaluationEvent,
    metric_history: Option<&[f64]>,
) -> Option<bool> {
    if event.event_type != "metric" {
        return None;
    }
    if event.event_name.as_deref() != Some(metric_name) {
        return None;
    }
    if !event_matches_target(event, target) {
        return None;
    }
    let window_size = usize::try_from(window_size).ok()?;
    let history = metric_history?;
    if history.len() < window_size {
        return None;
    }
    let values = &history[history.len() - window_size..];
    let reduced = reduce(values, reducer)?;
    Some(compare(reduced, op, threshold))
}

fn evaluate_gate_ref(gate_id: &str, match_results: &HashMap<String, bool>) -> Option<bool> {
    match_results.get(gate_id).copied()
}

fn evaluate_compound(
    operator: CompoundOperator,
    child_predicates: &[GatePredicate],
    event: &GateEvaluationEvent,
    metric_history: Option<&[f64]>,
    match_results: &HashMap<String, bool>,
) -> Option<bool> {
    let results = child_predicates
        .iter()
        .map(|child| evaluate_predicate_state(child, event, metric_history, match_results))
        .collect::<Vec<_>>();
    let relevant = results
        .iter()
        .filter_map(|result| *result)
        .collect::<Vec<_>>();
    if relevant.is_empty() {
        return None;
    }
    match operator {
        CompoundOperator::And => {
            Some(relevant.len() == results.len() && relevant.iter().all(|result| *result))
        }
        CompoundOperator::Or => Some(relevant.iter().any(|result| *result)),
    }
}

fn string_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key)?.as_str()
}

fn numeric_field(value: &Value, key: &str) -> Option<f64> {
    value.get(key)?.as_f64()
}

fn compare(value: f64, op: ComparisonOperator, threshold: f64) -> bool {
    match op {
        ComparisonOperator::LessThan => value < threshold,
        ComparisonOperator::LessThanOrEqual => value <= threshold,
        ComparisonOperator::GreaterThan => value > threshold,
        ComparisonOperator::GreaterThanOrEqual => value >= threshold,
        ComparisonOperator::Equal => (value - threshold).abs() < 1e-9,
        ComparisonOperator::NotEqual => (value - threshold).abs() >= 1e-9,
    }
}

fn reduce(values: &[f64], reducer: MetricReducer) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    match reducer {
        MetricReducer::Mean => Some(values.iter().sum::<f64>() / values.len() as f64),
        MetricReducer::Min => values.iter().copied().reduce(f64::min),
        MetricReducer::Max => values.iter().copied().reduce(f64::max),
        MetricReducer::Std => {
            let mean = values.iter().sum::<f64>() / values.len() as f64;
            let variance = values
                .iter()
                .map(|value| (value - mean).powi(2))
                .sum::<f64>()
                / values.len() as f64;
            Some(variance.sqrt())
        }
        MetricReducer::Slope => {
            let n = values.len();
            if n < 2 {
                return Some(0.0);
            }
            let x_mean = (n - 1) as f64 / 2.0;
            let y_mean = values.iter().sum::<f64>() / n as f64;
            let numerator = values
                .iter()
                .enumerate()
                .map(|(index, value)| (index as f64 - x_mean) * (value - y_mean))
                .sum::<f64>();
            let denominator = (0..n)
                .map(|index| (index as f64 - x_mean).powi(2))
                .sum::<f64>();
            Some(if denominator == 0.0 {
                0.0
            } else {
                numerator / denominator
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wake_action() -> GateActionDefinition {
        GateActionDefinition::from_value(serde_json::json!({
            "action": "wake",
            "action_params": {"context": "Inspect the event."}
        }))
        .unwrap()
    }

    fn gate(gate_id: &str, name: &str, predicate: Value) -> GateEvaluationCandidate {
        GateEvaluationCandidate {
            gate_id: gate_id.to_string(),
            name: name.to_string(),
            predicate: GatePredicate::from_value(predicate).unwrap(),
            budget: Some(1),
            actions: vec![wake_action()],
            created_order: 100,
        }
    }

    fn metric_event(value: f64) -> GateEvaluationEvent {
        GateEvaluationEvent {
            id: 42,
            run_id: "11111111-2222-3333-4444-555555555555".to_string(),
            node_id: Some("train".into()),
            block: None,
            event_type: "metric".to_string(),
            event_name: Some("loss".to_string()),
            payload: serde_json::json!({"value": value}),
        }
    }

    #[test]
    fn evaluates_metric_threshold_and_not_predicates() {
        let event = metric_event(0.8);
        let threshold = GatePredicate::from_value(serde_json::json!({
            "type": "metric_threshold", "node": ".*",
            "metric": "loss",
            "op": ">",
            "value": 0.5
        }))
        .unwrap();
        assert!(evaluate_predicate(
            &threshold,
            &event,
            None,
            &HashMap::new()
        ));

        let not = GatePredicate::from_value(serde_json::json!({
            "type": "not",
            "when": threshold.to_value()
        }))
        .unwrap();
        assert!(!evaluate_predicate(&not, &event, None, &HashMap::new()));
    }

    #[test]
    fn evaluates_step_and_run_status_predicates() {
        let step_event = GateEvaluationEvent {
            id: 42,
            run_id: "11111111-2222-3333-4444-555555555555".to_string(),
            node_id: Some("train".to_string()),
            block: None,
            event_type: "attempt_status".to_string(),
            event_name: None,
            payload: serde_json::json!({"status": "failed"}),
        };
        let step_predicate = GatePredicate::from_value(serde_json::json!({
            "type": "attempt_status", "node": ".*",
            "status": "any"
        }))
        .unwrap();

        assert!(evaluate_predicate(
            &step_predicate,
            &step_event,
            None,
            &HashMap::new()
        ));

        let run_event = GateEvaluationEvent {
            id: 43,
            run_id: step_event.run_id,
            node_id: None,
            block: None,
            event_type: "run_status".to_string(),
            event_name: Some("run_status".to_string()),
            payload: serde_json::json!({"status": "failed"}),
        };
        let run_predicate = GatePredicate::from_value(serde_json::json!({
            "type": "run_status",
            "status": "failed"
        }))
        .unwrap();
        assert!(evaluate_predicate(
            &run_predicate,
            &run_event,
            None,
            &HashMap::new()
        ));
    }

    #[test]
    fn evaluates_metric_window_slope() {
        let event = metric_event(0.14);
        let predicate = GatePredicate::from_value(serde_json::json!({
            "type": "metric_window", "node": ".*",
            "metric": "loss",
            "window": 3,
            "reducer": "slope",
            "op": ">",
            "value": -0.001
        }))
        .unwrap();
        let history = vec![0.14, 0.14, 0.14];

        assert!(evaluate_predicate(
            &predicate,
            &event,
            Some(&history),
            &HashMap::new()
        ));
    }

    #[test]
    fn detects_gate_ref_cycles_and_sorts_dependencies_first() {
        let gate_a_id = "aaaaaaaa-2222-3333-4444-555555555555";
        let gate_b_id = "bbbbbbbb-2222-3333-4444-555555555555";
        let gate_c_id = "cccccccc-2222-3333-4444-555555555555";
        let gate_a = gate(
            gate_a_id,
            "gate_a",
            serde_json::json!({"type": "metric_threshold", "node": ".*", "metric": "loss", "op": "<", "value": 0.5}),
        );
        let mut gate_b = gate(
            gate_b_id,
            "gate_b",
            serde_json::json!({"type": "gate_ref", "gate_id": gate_a_id}),
        );
        gate_b.created_order = 101;
        let mut gate_c = gate(
            gate_c_id,
            "gate_c",
            serde_json::json!({"type": "gate_ref", "gate_id": gate_b_id}),
        );
        gate_c.created_order = 102;

        let sorted =
            topological_sort_gates(&[gate_c.clone(), gate_b.clone(), gate_a.clone()]).unwrap();
        assert_eq!(
            sorted.into_iter().map(|gate| gate.name).collect::<Vec<_>>(),
            vec!["gate_a", "gate_b", "gate_c"]
        );

        let cycle_a = gate(
            gate_a_id,
            "cycle_a",
            serde_json::json!({"type": "gate_ref", "gate_id": gate_b_id}),
        );
        let cycle_b = gate(
            gate_b_id,
            "cycle_b",
            serde_json::json!({"type": "gate_ref", "gate_id": gate_a_id}),
        );
        assert!(matches!(
            topological_sort_gates(&[cycle_a, cycle_b]),
            Err(GateEvaluationError::Cycle(_))
        ));
    }

    #[test]
    fn returns_every_matching_active_gate_without_run_level_selection() {
        let mut first = gate(
            "aaaaaaaa-2222-3333-4444-555555555555",
            "first",
            serde_json::json!({"type": "metric_threshold", "node": ".*", "metric": "loss", "op": ">", "value": 0.1}),
        );
        first.created_order = 1;
        first.actions = vec![
            GateActionDefinition::from_value(serde_json::json!({
                "action": "hold",
                "action_params": {"node": "train"}
            }))
            .unwrap(),
            wake_action(),
        ];
        let mut second = gate(
            "bbbbbbbb-2222-3333-4444-555555555555",
            "second",
            serde_json::json!({"type": "metric_threshold", "node": ".*", "metric": "loss", "op": ">", "value": 0.2}),
        );
        second.created_order = 2;
        let mut exhausted = gate(
            "cccccccc-2222-3333-4444-555555555555",
            "exhausted",
            serde_json::json!({"type": "metric_threshold", "node": ".*", "metric": "loss", "op": ">", "value": 0.3}),
        );
        exhausted.created_order = 3;
        exhausted.budget = Some(0);

        let selected = gates_to_fire_for_event(
            &[exhausted, second, first],
            &metric_event(0.9),
            &HashMap::new(),
        )
        .unwrap();

        assert_eq!(
            selected
                .iter()
                .map(|gate| gate.name.as_str())
                .collect::<Vec<_>>(),
            vec!["first", "second"]
        );
        assert_eq!(selected[0].actions.len(), 2);
    }

    #[test]
    fn evaluates_every_canonical_trigger_event_type() {
        for event_type in ["metric", "attempt_status", "run_status"] {
            assert!(event_can_evaluate_gates(event_type));
        }
        for event_type in ["log", "progress", "artifact_written"] {
            assert!(!event_can_evaluate_gates(event_type));
        }
    }
}
