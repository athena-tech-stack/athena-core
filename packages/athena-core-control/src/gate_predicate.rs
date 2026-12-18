use crate::node_target::{BlockRef, NodeTarget};
use std::collections::HashSet;

use serde::{de::Error as _, Deserialize, Deserializer, Serialize};
use serde_json::Value;

/// Canonical recursive gate predicate. Transport adapters deserialize into
/// this type and persistence adapters serialize it at the database boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GatePredicate(GatePredicateNode);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum GatePredicateNode {
    AttemptStatus {
        status: AttemptStatusPredicate,
        #[serde(flatten)]
        target: NodeTarget,
    },
    RunStatus {
        status: RunStatusPredicate,
    },
    MetricThreshold {
        #[serde(deserialize_with = "deserialize_metric_name")]
        metric: String,
        op: ComparisonOperator,
        #[serde(deserialize_with = "deserialize_finite_number")]
        value: f64,
        #[serde(flatten)]
        target: NodeTarget,
    },
    MetricWindow {
        #[serde(deserialize_with = "deserialize_metric_name")]
        metric: String,
        #[serde(deserialize_with = "deserialize_window")]
        window: u64,
        reducer: MetricReducer,
        op: ComparisonOperator,
        #[serde(deserialize_with = "deserialize_finite_number")]
        value: f64,
        #[serde(flatten)]
        target: NodeTarget,
    },
    GateRef {
        #[serde(deserialize_with = "deserialize_non_empty_string")]
        gate_id: String,
    },
    Compound {
        operator: CompoundOperator,
        #[serde(deserialize_with = "deserialize_non_empty_predicates")]
        predicates: Vec<GatePredicate>,
    },
    Not {
        when: Box<GatePredicate>,
    },
}

pub(crate) enum GatePredicateView<'a> {
    AttemptStatus {
        status: AttemptStatusPredicate,
        target: &'a NodeTarget,
    },
    RunStatus {
        status: RunStatusPredicate,
    },
    MetricThreshold {
        metric: &'a str,
        op: ComparisonOperator,
        value: f64,
        target: &'a NodeTarget,
    },
    MetricWindow {
        metric: &'a str,
        window: u64,
        reducer: MetricReducer,
        op: ComparisonOperator,
        value: f64,
        target: &'a NodeTarget,
    },
    GateRef {
        gate_id: &'a str,
    },
    Compound {
        operator: CompoundOperator,
        predicates: &'a [GatePredicate],
    },
    Not {
        when: &'a GatePredicate,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatusPredicate {
    Pending,
    PendingPlacement,
    ContextPending,
    Dispatched,
    Running,
    Killing,
    Succeeded,
    Failed,
    Skipped,
    Killed,
    Any,
}

impl AttemptStatusPredicate {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::PendingPlacement => "pending_placement",
            Self::ContextPending => "context_pending",
            Self::Dispatched => "dispatched",
            Self::Running => "running",
            Self::Killing => "killing",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Killed => "killed",
            Self::Any => "any",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatusPredicate {
    Created,
    Running,
    Paused,
    Killing,
    Succeeded,
    Failed,
    Killed,
    Any,
}

impl RunStatusPredicate {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Killing => "killing",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Killed => "killed",
            Self::Any => "any",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ComparisonOperator {
    #[serde(rename = "<")]
    LessThan,
    #[serde(rename = "<=")]
    LessThanOrEqual,
    #[serde(rename = ">")]
    GreaterThan,
    #[serde(rename = ">=")]
    GreaterThanOrEqual,
    #[serde(rename = "==")]
    Equal,
    #[serde(rename = "!=")]
    NotEqual,
}

impl ComparisonOperator {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LessThan => "<",
            Self::LessThanOrEqual => "<=",
            Self::GreaterThan => ">",
            Self::GreaterThanOrEqual => ">=",
            Self::Equal => "==",
            Self::NotEqual => "!=",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricReducer {
    Slope,
    Mean,
    Min,
    Max,
    Std,
}

impl MetricReducer {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Slope => "slope",
            Self::Mean => "mean",
            Self::Min => "min",
            Self::Max => "max",
            Self::Std => "std",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompoundOperator {
    And,
    Or,
}

impl CompoundOperator {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::And => "and",
            Self::Or => "or",
        }
    }
}

/// Presentation tree derived by the semantic owner. A leaf labels its target
/// and describes its condition in `detail`; a group labels its logical operator.
/// Browser clients render this recursively without interpreting predicate variants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GatePredicateDisplayNode {
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Typed identity for reference presentation; never inferred from the label.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference: Option<GatePredicateDisplayReference>,
    pub children: Vec<GatePredicateDisplayNode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GatePredicateDisplayReference {
    Block(BlockRef),
    GateId(String),
}

pub fn gate_predicate_kind(predicate: &GatePredicate) -> &'static str {
    match predicate.view() {
        GatePredicateView::AttemptStatus { .. } => "attempt_status",
        GatePredicateView::RunStatus { .. } => "run_status",
        GatePredicateView::MetricThreshold { .. } => "metric_threshold",
        GatePredicateView::MetricWindow { .. } => "metric_window",
        GatePredicateView::GateRef { .. } => "gate_ref",
        GatePredicateView::Compound { .. } => "compound",
        GatePredicateView::Not { .. } => "not",
    }
}

pub fn gate_predicate_summary(predicate: &GatePredicate) -> String {
    match predicate.view() {
        GatePredicateView::AttemptStatus { status, target } => {
            format!("{} attempt {}", target.summary(), status.as_str())
        }
        GatePredicateView::RunStatus { status } => format!("run {}", status.as_str()),
        GatePredicateView::MetricThreshold {
            metric, op, value, ..
        } => format!("{} {} {}", metric, op.as_str(), display_number(value)),
        GatePredicateView::MetricWindow {
            metric,
            window,
            reducer,
            op,
            value,
            ..
        } => format!(
            "{} {}({}) {} {}",
            metric,
            reducer.as_str(),
            window,
            op.as_str(),
            display_number(value)
        ),
        GatePredicateView::GateRef { gate_id } => format!("@{gate_id}"),
        GatePredicateView::Compound {
            operator,
            predicates,
        } => predicates
            .iter()
            .map(gate_predicate_summary)
            .collect::<Vec<_>>()
            .join(&format!(" {} ", operator.as_str().to_ascii_uppercase())),
        GatePredicateView::Not { when } => format!("NOT {}", gate_predicate_summary(when)),
    }
}

pub fn gate_predicate_display(predicate: &GatePredicate) -> GatePredicateDisplayNode {
    match predicate.view() {
        GatePredicateView::AttemptStatus { status, target } => GatePredicateDisplayNode {
            label: target_display_label(target),
            detail: Some(status.as_str().to_string()),
            reference: target_display_reference(target),
            children: Vec::new(),
        },
        GatePredicateView::RunStatus { status } => GatePredicateDisplayNode {
            label: "run".to_string(),
            detail: Some(status.as_str().to_string()),
            reference: None,
            children: Vec::new(),
        },
        GatePredicateView::MetricThreshold {
            target,
            metric,
            op,
            value,
        } => GatePredicateDisplayNode {
            label: target_display_label(target),
            reference: target_display_reference(target),
            detail: Some(format!(
                "{} {} {}",
                metric,
                op.as_str(),
                display_number(value)
            )),
            children: Vec::new(),
        },
        GatePredicateView::MetricWindow {
            target,
            metric,
            window,
            reducer,
            op,
            value,
        } => GatePredicateDisplayNode {
            label: target_display_label(target),
            reference: target_display_reference(target),
            detail: Some(format!(
                "{}({}, {}) {} {}",
                reducer.as_str(),
                metric,
                window,
                op.as_str(),
                display_number(value),
            )),
            children: Vec::new(),
        },
        GatePredicateView::GateRef { gate_id } => GatePredicateDisplayNode {
            label: gate_id.to_string(),
            detail: Some("gate_ref".to_string()),
            reference: Some(GatePredicateDisplayReference::GateId(gate_id.to_string())),
            children: Vec::new(),
        },
        GatePredicateView::Compound {
            operator,
            predicates,
        } => GatePredicateDisplayNode {
            label: operator.as_str().to_ascii_uppercase(),
            detail: None,
            reference: None,
            children: predicates.iter().map(gate_predicate_display).collect(),
        },
        GatePredicateView::Not { when } => GatePredicateDisplayNode {
            label: "NOT".to_string(),
            detail: None,
            reference: None,
            children: vec![gate_predicate_display(when)],
        },
    }
}

fn target_display_label(target: &NodeTarget) -> String {
    match target {
        NodeTarget::Node(pattern) => pattern.as_str().to_string(),
        NodeTarget::Block(block) => format!("{}:{}", block.repo_url, block.block_key),
    }
}

fn target_display_reference(target: &NodeTarget) -> Option<GatePredicateDisplayReference> {
    match target {
        NodeTarget::Node(_) => None,
        NodeTarget::Block(block) => Some(GatePredicateDisplayReference::Block(block.clone())),
    }
}

pub fn gate_predicate_has_gate_refs(predicate: &GatePredicate) -> bool {
    !predicate.gate_refs().is_empty()
}

/// Whether evaluating this predicate for one metric event needs bounded
/// metric history. Threshold-only and unrelated metric events stay on the
/// allocation-free path.
pub fn gate_predicate_requires_metric_history(
    predicate: &GatePredicate,
    metric_name: &str,
    node_id: Option<&str>,
    block: Option<(&str, &str)>,
) -> bool {
    match predicate.view() {
        GatePredicateView::MetricWindow { metric, target, .. } => {
            metric == metric_name && node_id.is_some_and(|id| target.matches(id, block))
        }
        GatePredicateView::Compound { predicates, .. } => predicates.iter().any(|child| {
            gate_predicate_requires_metric_history(child, metric_name, node_id, block)
        }),
        GatePredicateView::Not { when } => {
            gate_predicate_requires_metric_history(when, metric_name, node_id, block)
        }
        _ => false,
    }
}

impl GatePredicate {
    pub fn from_value(value: Value) -> Result<Self, String> {
        serde_json::from_value(value).map_err(|error| format!("invalid gate predicate: {error}"))
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("validated gate predicates always serialize")
    }

    pub fn into_value(self) -> Value {
        serde_json::to_value(self).expect("validated gate predicates always serialize")
    }

    pub(crate) fn view(&self) -> GatePredicateView<'_> {
        match &self.0 {
            GatePredicateNode::AttemptStatus { status, target } => {
                GatePredicateView::AttemptStatus {
                    status: *status,
                    target,
                }
            }
            GatePredicateNode::RunStatus { status } => {
                GatePredicateView::RunStatus { status: *status }
            }
            GatePredicateNode::MetricThreshold {
                metric,
                op,
                value,
                target,
            } => GatePredicateView::MetricThreshold {
                metric,
                op: *op,
                value: *value,
                target,
            },
            GatePredicateNode::MetricWindow {
                metric,
                window,
                reducer,
                op,
                value,
                target,
            } => GatePredicateView::MetricWindow {
                metric,
                window: *window,
                reducer: *reducer,
                op: *op,
                value: *value,
                target,
            },
            GatePredicateNode::GateRef { gate_id } => GatePredicateView::GateRef { gate_id },
            GatePredicateNode::Compound {
                operator,
                predicates,
            } => GatePredicateView::Compound {
                operator: *operator,
                predicates,
            },
            GatePredicateNode::Not { when } => GatePredicateView::Not { when },
        }
    }

    pub(crate) fn gate_refs(&self) -> HashSet<String> {
        let mut refs = HashSet::new();
        collect_gate_refs(self, &mut refs);
        refs
    }
}

fn collect_gate_refs(predicate: &GatePredicate, refs: &mut HashSet<String>) {
    match predicate.view() {
        GatePredicateView::GateRef { gate_id } => {
            refs.insert(gate_id.to_string());
        }
        GatePredicateView::Compound { predicates, .. } => {
            for child in predicates {
                collect_gate_refs(child, refs);
            }
        }
        GatePredicateView::Not { when } => collect_gate_refs(when, refs),
        _ => {}
    }
}

fn display_number(value: f64) -> String {
    serde_json::Number::from_f64(value)
        .map(|number| number.to_string())
        .unwrap_or_else(|| value.to_string())
}

fn deserialize_metric_name<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    crate::run_events::validate_metric_name(&value).map_err(D::Error::custom)?;
    Ok(value)
}

fn deserialize_non_empty_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    if value.trim().is_empty() {
        return Err(D::Error::custom("must be a non-empty string"));
    }
    Ok(value)
}

fn deserialize_finite_number<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: Deserializer<'de>,
{
    // `serde_json` preserves arbitrary-precision numbers while buffering an
    // internally tagged enum. Deserialize through its native Number owner so
    // an ordinary raw-JSON decimal is not exposed as the private number map.
    let number = serde_json::Number::deserialize(deserializer)?;
    let value = number
        .as_f64()
        .ok_or_else(|| D::Error::custom("must be representable as a finite number"))?;
    if !value.is_finite() {
        return Err(D::Error::custom("must be a finite number"));
    }
    Ok(value)
}

fn deserialize_window<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let window = u64::deserialize(deserializer)?;
    if window < 2 {
        return Err(D::Error::custom("must be at least 2"));
    }
    if window > 1_000 {
        return Err(D::Error::custom("must be at most 1000"));
    }
    Ok(window)
}

fn deserialize_non_empty_predicates<'de, D>(deserializer: D) -> Result<Vec<GatePredicate>, D::Error>
where
    D: Deserializer<'de>,
{
    let predicates = Vec::<GatePredicate>::deserialize(deserializer)?;
    if predicates.is_empty() {
        return Err(D::Error::custom("must contain at least one predicate"));
    }
    Ok(predicates)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn metric_references_use_exact_metric_name_admission() {
        for kind in ["metric_threshold", "metric_window"] {
            let mut input = json!({"type": kind, "node": ".*", "metric": "Train/Loss_v2.0-avg", "op": "<=", "value": 0.1});
            if kind == "metric_window" {
                input["window"] = json!(2);
                input["reducer"] = json!("mean");
            }
            let predicate: super::GatePredicate = serde_json::from_value(input.clone()).unwrap();
            assert_eq!(
                serde_json::to_value(predicate).unwrap()["metric"],
                input["metric"]
            );
            for name in ["train loss", " loss", "loss ", "", "é", &"a".repeat(256)] {
                input["metric"] = json!(name);
                assert!(
                    serde_json::from_value::<super::GatePredicate>(input.clone()).is_err(),
                    "{kind}: {name:?}"
                );
            }
        }
    }

    use super::*;

    #[test]
    fn parses_and_serializes_the_canonical_recursive_shape() {
        let predicate = GatePredicate::from_value(json!({
            "type": "compound",
            "operator": "or",
            "predicates": [
                {"type": "attempt_status", "node": "prep", "status": "succeeded"},
                {"type": "not", "when": {
                    "type": "metric_threshold", "node": ".*",
                    "metric": "loss",
                    "op": ">",
                    "value": 1.0
                }}
            ]
        }))
        .unwrap();

        assert_eq!(gate_predicate_kind(&predicate), "compound");
        assert_eq!(
            gate_predicate_summary(&predicate),
            "nodes matching prep attempt succeeded OR NOT loss > 1.0"
        );
        assert_eq!(
            serde_json::to_value(&predicate).unwrap(),
            json!({
                "type": "compound",
                "operator": "or",
                "predicates": [
                    {"type": "attempt_status", "node": "prep", "status": "succeeded"},
                    {"type": "not", "when": {
                        "type": "metric_threshold",
                        "metric": "loss",
                        "op": ">",
                        "value": 1.0,
                        "node": ".*"
                    }}
                ]
            })
        );
    }

    #[test]
    fn parses_metric_numbers_from_raw_json() {
        let predicate = serde_json::from_str::<GatePredicate>(
            r#"{
                "type": "metric_threshold",
                "metric": "quality",
                "op": ">=",
                "value": 0.9,
                "node": "train"
            }"#,
        )
        .unwrap();

        assert_eq!(gate_predicate_kind(&predicate), "metric_threshold");
    }

    #[test]
    fn rejects_unknown_fields_and_string_numbers_recursively() {
        for value in [
            json!({"type": "attempt_status", "node": "train", "status": "failed", "extra": true}),
            json!({"type": "after_step", "node": "train"}),
            json!({"type": "not", "when": {
                "type": "metric_threshold", "node": ".*",
                "metric": "loss",
                "op": ">",
                "value": "1.0"
            }}),
            json!({"type": "compound", "operator": "and", "predicates": [{
                "type": "metric_window", "node": ".*",
                "metric": "loss",
                "window": "3",
                "reducer": "mean",
                "op": ">",
                "value": 1.0
            }]}),
        ] {
            assert!(GatePredicate::from_value(value).is_err());
        }
    }

    #[test]
    fn validates_status_window_and_compound_domain_values() {
        for value in [
            json!({"type": "attempt_status", "node": "train", "status": "complete"}),
            json!({"type": "attempt_status", "node": "train"}),
            json!({"type": "run_status", "status": "preparing"}),
            json!({
                "type": "metric_window", "node": ".*",
                "metric": "loss",
                "window": 1,
                "reducer": "mean",
                "op": ">",
                "value": 1.0
            }),
            json!({"type": "compound", "operator": "and", "predicates": []}),
        ] {
            assert!(GatePredicate::from_value(value).is_err());
        }
    }

    #[test]
    fn parses_run_status_and_node_filtered_metric_window() {
        let predicate = GatePredicate::from_value(json!({
            "type": "compound",
            "operator": "or",
            "predicates": [
                {"type": "run_status", "status": "any"},
                {
                    "type": "metric_window",
                    "metric": "loss",
                    "window": 3,
                    "reducer": "mean",
                    "op": ">",
                    "value": 1.0,
                    "node": "train"
                }
            ]
        }))
        .unwrap();

        assert_eq!(
            gate_predicate_summary(&predicate),
            "run any OR loss mean(3) > 1.0"
        );
        assert!(gate_predicate_requires_metric_history(
            &predicate,
            "loss",
            Some("train"),
            None
        ));
        assert!(!gate_predicate_requires_metric_history(
            &predicate,
            "loss",
            Some("eval"),
            None
        ));
        assert!(!gate_predicate_requires_metric_history(
            &predicate,
            "accuracy",
            Some("train"),
            None
        ));
    }

    #[test]
    fn leaf_display_separates_targets_from_conditions() {
        for (value, target, condition) in [
            (
                json!({"type": "attempt_status", "node": r"sweep\[[0-9]+\]/train", "status": "pending_placement"}),
                r"sweep\[[0-9]+\]/train",
                "pending_placement",
            ),
            (json!({"type": "run_status", "status": "any"}), "run", "any"),
            (
                json!({
                    "type": "metric_threshold",
                    "block": {"repo_url": "https://github.com/acme/model.git", "block_key": "src/train.py:train"},
                    "metric": "loss", "op": "<=", "value": 0.1
                }),
                "github.com/acme/model:src/train.py:train",
                "loss <= 0.1",
            ),
            (
                json!({
                    "type": "metric_window", "node": "train", "metric": "loss",
                    "window": 3, "reducer": "mean", "op": ">", "value": 1.0
                }),
                "train",
                "mean(loss, 3) > 1.0",
            ),
            (
                json!({"type": "gate_ref", "gate_id": "gate-1"}),
                "gate-1",
                "gate_ref",
            ),
        ] {
            let predicate = GatePredicate::from_value(value).unwrap();
            let display = gate_predicate_display(&predicate);
            assert_eq!(display.label, target);
            assert_eq!(display.detail.as_deref(), Some(condition));
            assert!(display.children.is_empty());
        }
    }

    #[test]
    fn derives_the_shared_browser_presentation_fixture() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/gate_predicate_display.json"
        ))
        .unwrap();
        let predicate = GatePredicate::from_value(fixture["predicate"].clone()).unwrap();
        assert_eq!(
            gate_predicate_summary(&predicate),
            fixture["summary"].as_str().unwrap()
        );
        assert_eq!(
            serde_json::to_value(gate_predicate_display(&predicate)).unwrap(),
            fixture["display"]
        );
    }
}
