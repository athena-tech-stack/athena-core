//! Canonical native ownership for durable Run-event payloads.
//!
//! The store validates every payload through this module before append. Wire
//! projectors parse through the same owner, so accepted durable JSON cannot
//! acquire a second, incompatible interpretation at a client boundary.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{de::Error as _, Deserialize, Deserializer, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{discovery_model::ExecutionBackend, AttemptStatus, GateActionKind, WakeModelSelector};

const MAX_BROWSER_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub fn normalize_telemetry_text<'a>(value: &'a str, field: &str) -> Result<&'a str, String> {
    let value = value.trim();
    if value.is_empty() {
        return Err(format!("{field} must be nonempty"));
    }
    Ok(value)
}

pub fn validate_metric_name(value: &str) -> Result<&str, String> {
    if value.is_empty() {
        return Err("metric name must be nonempty".to_string());
    }
    if value.len() > 255 {
        return Err("metric name must be at most 255 ASCII characters".to_string());
    }
    if !value.bytes().all(|character| {
        character.is_ascii_alphanumeric() || matches!(character, b'/' | b'_' | b'.' | b'-')
    }) {
        return Err(
            "metric name must contain only ASCII letters, digits, '/', '_', '.', or '-'"
                .to_string(),
        );
    }
    Ok(value)
}

#[derive(Debug, Clone, PartialEq)]
pub enum ValidatedRunEventPayload {
    Metric(MetricEventPayload),
    Progress(ProgressEventPayload),
    ArtifactWritten(ArtifactWrittenEventPayload),
    AttemptStatus(AttemptStatusEventPayload),
    RunStatus(RunStatusEventPayload),
    Log(LogEventPayload),
    Gate(GateEventPayload),
    PlacementQueueDepth(PlacementQueueDepthEventPayload),
    NodesHeld(NodesHeldEventPayload),
    NodesReleased(NodesReleasedEventPayload),
}

impl ValidatedRunEventPayload {
    pub fn parse(event_type: &str, payload: &Value) -> Result<Self, String> {
        let parsed = match event_type {
            "metric" => {
                let metric: MetricEventPayload = parse_payload(event_type, payload)?;
                if !metric.value.is_finite()
                    || metric.step.is_some_and(|value| !value.is_finite())
                {
                    return Err(event_error(
                        event_type,
                        "requires finite IEEE-754 value and step numbers",
                    ));
                }
                Self::Metric(metric)
            }
            "progress" => {
                let progress: ProgressEventPayload = parse_payload(event_type, payload)?;
                if progress.current > progress.total {
                    return Err(event_error(
                        event_type,
                        "requires current to be less than or equal to total",
                    ));
                }
                if progress.current > MAX_BROWSER_SAFE_INTEGER
                    || progress.total > MAX_BROWSER_SAFE_INTEGER
                {
                    return Err(event_error(
                        event_type,
                        "requires current and total within the browser's exact integer range",
                    ));
                }
                Self::Progress(progress)
            }
            "artifact_written" => Self::ArtifactWritten(parse_payload(event_type, payload)?),
            "attempt_status" => {
                let status: AttemptStatusEventPayload = parse_payload(event_type, payload)?;
                status.validate(event_type)?;
                Self::AttemptStatus(status)
            }
            "run_status" => Self::RunStatus(parse_payload(event_type, payload)?),
            "log" => Self::Log(parse_payload(event_type, payload)?),
            "gate" => {
                let gate: GateEventPayload = parse_payload(event_type, payload)?;
                match &gate {
                    GateEventPayload::Created(created) => {
                        require_fields(payload, event_type, &["budget"])?;
                        created.validate(event_type)?;
                    }
                    GateEventPayload::Fired(fired) => {
                        require_fields(payload, event_type, &["budget_before", "budget_after"])?;
                        require_nonempty(&fired.actions, event_type, "actions")?;
                    }
                    GateEventPayload::BudgetSet(_) => {
                        require_fields(payload, event_type, &["budget_before", "budget_after"])?;
                    }
                    GateEventPayload::Error(error) => {
                        error.failure.validate().map_err(|error| event_error(event_type, error))?;
                    }
                    GateEventPayload::Retired(_) | GateEventPayload::Resolved(_) => {}
                }
                Self::Gate(gate)
            }
            "placement_queue_depth" => {
                let placement: PlacementQueueDepthEventPayload =
                    parse_payload(event_type, payload)?;
                Self::PlacementQueueDepth(placement)
            }
            "nodes_held" => {
                let held: NodesHeldEventPayload = parse_payload(event_type, payload)?;
                require_nonempty(&held.node_ids, event_type, "node_ids")?;
                Self::NodesHeld(held)
            }
            "nodes_released" => {
                let released: NodesReleasedEventPayload = parse_payload(event_type, payload)?;
                require_nonempty(&released.node_ids, event_type, "node_ids")?;
                Self::NodesReleased(released)
            }
            other => {
                return Err(format!(
                    "unsupported durable run event type {other:?}; add a governed Proto event payload before persisting it"
                ))
            }
        };
        Ok(parsed)
    }
}

fn parse_payload<T>(event_type: &str, payload: &Value) -> Result<T, String>
where
    T: for<'de> Deserialize<'de>,
{
    serde_json::from_value(payload.clone())
        .map_err(|error| event_error(event_type, error.to_string()))
}

fn event_error(event_type: &str, message: impl AsRef<str>) -> String {
    format!("{event_type} event payload {}", message.as_ref())
}

fn require_fields(payload: &Value, event_type: &str, fields: &[&str]) -> Result<(), String> {
    let object = payload
        .as_object()
        .ok_or_else(|| event_error(event_type, "must be a JSON object"))?;
    for field in fields {
        if !object.contains_key(*field) {
            return Err(event_error(event_type, format!("requires field {field}")));
        }
    }
    Ok(())
}

fn require_nonempty<T>(values: &[T], event_type: &str, field: &str) -> Result<(), String> {
    if values.is_empty() {
        Err(event_error(
            event_type,
            format!("requires at least one item in {field}"),
        ))
    } else {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricEventPayload {
    pub value: f64,
    #[serde(default)]
    pub step: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProgressEventPayload {
    pub current: u64,
    pub total: u64,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactWrittenEventPayload {
    pub artifact_id: String,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputResolutionOrigin {
    Executed,
    Cached,
    Seeded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DurableOutputKind {
    Data,
    ArtifactRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptOutputEventPayload {
    pub output_name: String,
    pub execution_output_id: Uuid,
    pub value_kind: DurableOutputKind,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptStatusEventPayload {
    pub status: AttemptStatus,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub resolution: Option<OutputResolutionOrigin>,
    #[serde(default)]
    pub effective_cache_key: Option<String>,
    #[serde(default)]
    pub outputs: Vec<AttemptOutputEventPayload>,
}

impl AttemptStatusEventPayload {
    fn validate(&self, event_type: &str) -> Result<(), String> {
        let mut names = std::collections::BTreeSet::new();
        for output in &self.outputs {
            if output.output_name.trim().is_empty()
                || output.output_name.trim() != output.output_name
            {
                return Err(event_error(
                    event_type,
                    "requires every output_name to be non-empty and trimmed",
                ));
            }
            if !names.insert(output.output_name.as_str()) {
                return Err(event_error(
                    event_type,
                    "requires unique output_name values",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunEventStatus {
    Created,
    Running,
    Paused,
    Killing,
    Succeeded,
    Failed,
    Killed,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunStatusEventPayload {
    pub status: RunEventStatus,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub is_terminal: Option<bool>,
    #[serde(default)]
    pub held_nodes: Option<BTreeMap<String, Value>>,
    #[serde(default)]
    pub pause_gate: Option<PauseGatePayload>,
    #[serde(default)]
    pub pause_input_schema: Option<Value>,
    #[serde(default)]
    pub pause_review_id: Option<String>,
    pub lifecycle: RunLifecyclePayload,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PauseGatePayload {
    pub gate_id: String,
    #[serde(default)]
    pub gate_firing_id: Option<String>,
    #[serde(default)]
    pub gate_name: Option<String>,
    #[serde(default)]
    pub paused_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunLifecyclePayload {
    pub display_status: String,
    pub display_label: String,
    pub display_tone: String,
    pub capabilities: RunCapabilitiesPayload,
    #[serde(default)]
    pub blocked_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunCapabilitiesPayload {
    pub can_start: bool,
    pub can_pause: bool,
    pub can_resume: bool,
    pub can_kill: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunEventLogLevel {
    Debug,
    Info,
    Warning,
    Error,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogEventPayload {
    pub message: String,
    #[serde(default)]
    pub level: Option<RunEventLogLevel>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub traceback: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalEventSequence(pub u64);

impl<'de> Deserialize<'de> for CanonicalEventSequence {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        let value = raw
            .parse::<u64>()
            .map_err(|_| D::Error::custom("requires an unsigned decimal string"))?;
        if value.to_string() != raw {
            return Err(D::Error::custom("requires a canonical decimal string"));
        }
        Ok(Self(value))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateActionOutcomeStatus {
    Pending,
    Succeeded,
    Skipped,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateActionResultPayload {
    pub action: GateActionKind,
    pub status: GateActionOutcomeStatus,
    pub result: GateActionResultBody,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateActionResultBody {
    pub target_count: Option<u32>,
    pub agent_id: Option<Uuid>,
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default)]
    pub delivery: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub node_ids: Option<Vec<String>>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub secret_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateFiredEventPayload {
    pub gate_id: String,
    pub gate_firing_id: String,
    pub gate_name: String,
    pub trigger_event_id: CanonicalEventSequence,
    pub trigger_run_sequence: CanonicalEventSequence,
    pub budget_before: Option<u64>,
    pub budget_after: Option<u64>,
    pub actions: Vec<GateActionResultPayload>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateResolvedEventPayload {
    pub gate_id: String,
    pub gate_name: String,
    pub gate_firing_id: String,
    #[serde(default)]
    pub resolution_payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "change", rename_all = "snake_case", deny_unknown_fields)]
pub enum GateEventPayload {
    Created(GateCreatedEventPayload),
    BudgetSet(GateBudgetSetEventPayload),
    Fired(GateFiredEventPayload),
    Retired(GateRetiredEventPayload),
    Error(GateErrorEventPayload),
    Resolved(GateResolvedEventPayload),
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateErrorEventPayload {
    pub gate_ids: Vec<Uuid>,
    pub trigger_event_id: CanonicalEventSequence,
    pub failure: crate::Failure,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementQueueDepthEventPayload {
    pub compute_pool_id: String,
    #[serde(default)]
    pub attempt_id: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
    pub resource_class: String,
    pub backends: Vec<ExecutionBackend>,
    pub queue_depth: u32,
    pub pool_depth: u32,
    pub depth_by_backend: BTreeMap<ExecutionBackend, u32>,
    #[serde(default)]
    pub enqueued_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub queue_expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunEventGateSource {
    Profile,
    Runtime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicWakeAgentMode {
    Exact,
    NewOnce,
    NewEach,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicWakeGateActionParams {
    pub context: String,
    pub agent_mode: PublicWakeAgentMode,
    pub agent_id: Option<Uuid>,
    #[serde(default)]
    pub model_selector: Option<WakeModelSelector>,
    #[serde(default)]
    pub approval_mode: Option<crate::AgentApprovalMode>,
    #[serde(default)]
    pub authority: Option<crate::AgentAuthority>,
    #[serde(default)]
    pub memory_namespaces: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum PublicRunEventGateAction {
    Start {
        action_params: crate::RunGateActionParams,
    },
    Resume {
        action_params: crate::RunGateActionParams,
    },
    Pause {
        action_params: crate::RunGateActionParams,
    },
    Hold {
        action_params: crate::gates::HoldGateActionParams,
    },
    Kill {
        action_params: crate::gates::KillGateActionParams,
    },
    Wake {
        action_params: PublicWakeGateActionParams,
    },
    Webhook {
        action_params: crate::gates::WebhookGateActionParams,
    },
}

impl PublicRunEventGateAction {
    fn validate(&self, event_type: &str) -> Result<(), String> {
        match self {
            Self::Wake { action_params } if action_params.context.trim().is_empty() => Err(
                event_error(event_type, "requires non-empty wake context in actions"),
            ),
            Self::Webhook { action_params } if action_params.url.trim().is_empty() => Err(
                event_error(event_type, "requires non-empty webhook url in actions"),
            ),
            Self::Start { .. }
            | Self::Resume { .. }
            | Self::Pause { .. }
            | Self::Wake { .. }
            | Self::Hold { .. }
            | Self::Kill { .. }
            | Self::Webhook { .. } => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateCreatedEventPayload {
    pub gate_id: String,
    pub gate_name: String,
    pub source: RunEventGateSource,
    pub budget: Option<u64>,
    pub actions: Vec<PublicRunEventGateAction>,
}

impl GateCreatedEventPayload {
    fn validate(&self, event_type: &str) -> Result<(), String> {
        if self.actions.is_empty() {
            return Err(event_error(event_type, "requires at least one action"));
        }
        for action in &self.actions {
            action.validate(event_type)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateBudgetSetEventPayload {
    pub gate_id: String,
    pub gate_name: String,
    pub budget_before: Option<u64>,
    pub budget_after: Option<u64>,
    pub active_from_sequence: CanonicalEventSequence,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateRetiredEventPayload {
    pub gate_id: String,
    pub gate_name: String,
    pub effective_through_sequence: CanonicalEventSequence,
    pub retired_from_sequence: CanonicalEventSequence,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodesHeldEventPayload {
    pub node_ids: Vec<String>,
    pub gate_id: String,
    pub gate_firing_id: String,
    pub gate_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeReleaseSource {
    Ui,
    Agent,
}

impl NodeReleaseSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ui => "ui",
            Self::Agent => "agent",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodesReleasedEventPayload {
    pub node_ids: Vec<String>,
    #[serde(default)]
    pub released_by: Option<String>,
    pub source: NodeReleaseSource,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_names_are_exact_bounded_identifiers() {
        for name in [
            "Train/Loss_v2.0-avg",
            "train/loss",
            "train_loss",
            "Loss",
            "loss",
        ] {
            assert_eq!(validate_metric_name(name).unwrap(), name);
        }
        assert!(validate_metric_name(&"a".repeat(255)).is_ok());
        for name in [
            "",
            " ",
            " loss",
            "loss ",
            "train loss",
            "train+loss",
            "train:loss",
            "loss\n",
            "é",
            "损失",
        ] {
            assert!(
                validate_metric_name(name).is_err(),
                "{name:?} must not be rewritten"
            );
        }
        assert!(validate_metric_name(&"a".repeat(256)).is_err());
    }

    fn run_lifecycle() -> Value {
        serde_json::json!({
            "display_status": "running",
            "display_label": "Running",
            "display_tone": "active",
            "capabilities": {
                "can_start": false,
                "can_pause": true,
                "can_resume": false,
                "can_kill": true
            },
            "blocked_reason": null
        })
    }

    #[test]
    fn gate_changes_require_their_own_fields_and_reject_retired_event_types() {
        let error = serde_json::json!({
            "change": "error", "gate_ids": [], "trigger_event_id": "42",
            "failure": {"kind":"internal", "code":"gate_evaluation_failed", "message":"Broken graph", "retryable":false, "certainty":"known"},
        });
        assert!(ValidatedRunEventPayload::parse("gate", &error).is_ok());
        for field in ["change", "gate_ids", "trigger_event_id", "failure"] {
            let mut missing = error.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                ValidatedRunEventPayload::parse("gate", &missing).is_err(),
                "missing {field}"
            );
        }
        let mut mixed = error.clone();
        mixed["gate_id"] = serde_json::json!("another-variant");
        assert!(ValidatedRunEventPayload::parse("gate", &mixed).is_err());
        for old in [
            "gate_created",
            "gate_budget_set",
            "gate_fired",
            "gate_retired",
            "gate_error",
        ] {
            assert!(ValidatedRunEventPayload::parse(old, &error).is_err());
        }
    }

    #[test]
    fn every_governed_event_family_has_one_strict_native_payload() {
        let cases = [
            (
                "metric",
                serde_json::json!({
                    "value": 0.5,
                    "step": 1
                }),
            ),
            (
                "progress",
                serde_json::json!({"current": 1, "total": 4, "message": null}),
            ),
            (
                "artifact_written",
                serde_json::json!({"artifact_id": "artifact-1", "tags": ["checkpoint"]}),
            ),
            (
                "attempt_status",
                serde_json::json!({
                    "status": "succeeded",
                    "message": null,
                    "resolution": "executed",
                    "outputs": [{
                        "output_name": "result",
                        "execution_output_id": "11111111-2222-3333-8444-555555555555",
                        "value_kind": "data"
                    }]
                }),
            ),
            (
                "run_status",
                serde_json::json!({
                    "status": "running",
                    "message": "started",
                    "is_terminal": false,
                    "held_nodes": null,
                    "pause_gate": null,
                    "lifecycle": run_lifecycle()
                }),
            ),
            (
                "log",
                serde_json::json!({"message": "started", "level": "info", "source": "trainer"}),
            ),
            (
                "gate",
                serde_json::json!({"change": "fired",
                    "gate_id": "gate-1",
                    "gate_firing_id": "firing-1",
                    "gate_name": "review",
                    "trigger_event_id": "41",
                    "trigger_run_sequence": "9",
                    "budget_before": 1,
                    "budget_after": 0,
                    "actions": [{"action": "pause", "status": "succeeded", "result": {"outcome": "paused"}}]
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "error", "gate_ids": [], "trigger_event_id": "41",
                "failure": {"kind": "internal", "code": "gate_evaluation_failed", "message": "Invalid gate graph", "retryable": false, "certainty": "known"}}),
            ),
            (
                "placement_queue_depth",
                serde_json::json!({
                    "compute_pool_id": "pool-1",
                    "attempt_id": "attempt-1",
                    "node_id": "train",
                    "resource_class": "gpu",
                    "backends": ["docker", "kubernetes"],
                    "queue_depth": 2,
                    "pool_depth": 5,
                    "depth_by_backend": {"docker": 1, "kubernetes": 2},
                    "enqueued_at": "2026-07-30T12:00:00Z",
                    "queue_expires_at": "2026-07-30T12:01:00Z"
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "created",
                    "gate_id": "gate-1",
                    "gate_name": "review",
                    "source": "runtime",
                    "budget": 1,
                    "actions": [{"action": "wake", "action_params": {"context": "Inspect", "agent_mode": "exact"}}]
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "budget_set",
                    "gate_id": "gate-1", "gate_name": "review", "budget_before": null,
                    "budget_after": 1, "active_from_sequence": "42"
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "retired",
                    "gate_id": "gate-1", "gate_name": "review",
                    "effective_through_sequence": "42", "retired_from_sequence": "43"
                }),
            ),
            (
                "nodes_held",
                serde_json::json!({
                    "node_ids": ["node-1"], "gate_id": "gate-1",
                    "gate_firing_id": "firing-1", "gate_name": "review"
                }),
            ),
            (
                "nodes_released",
                serde_json::json!({"node_ids": ["node-1"], "released_by": null, "source": "agent"}),
            ),
        ];

        for (event_type, payload) in cases {
            ValidatedRunEventPayload::parse(event_type, &payload)
                .unwrap_or_else(|error| panic!("{event_type} must parse: {error}"));
        }
    }

    #[test]
    fn rejects_shapes_that_cannot_have_a_canonical_projection() {
        let invalid = [
            ("metric", serde_json::json!({"value": 1, "labels": {}})),
            ("progress", serde_json::json!({"current": 5, "total": 4})),
            ("progress", serde_json::json!({"completed": 1, "total": 4})),
            (
                "progress",
                serde_json::json!({"current": 1, "total": 9_007_199_254_740_992_u64}),
            ),
            (
                "attempt_status",
                serde_json::json!({"status": "running", "resolution": "dep_failed"}),
            ),
            (
                "attempt_status",
                serde_json::json!({
                    "status": "succeeded",
                    "outputs": [
                        {
                            "output_name": "x",
                            "execution_output_id": "11111111-2222-3333-8444-555555555555",
                            "value_kind": "data"
                        },
                        {
                            "output_name": "x",
                            "execution_output_id": "66666666-7777-4888-8999-aaaaaaaaaaaa",
                            "value_kind": "artifact_ref"
                        }
                    ]
                }),
            ),
            ("run_status", serde_json::json!({"status": "running"})),
            (
                "placement_queue_depth",
                serde_json::json!({
                    "compute_pool_id": "pool-1", "resource_class": "cpu",
                    "backends": ["compute_endpoint"], "queue_depth": 1,
                    "pool_depth": 1, "depth_by_backend": {"compute_endpoint": 1}
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "fired",
                    "gate_id": "gate-1", "gate_firing_id": "firing-1", "gate_name": "review",
                    "trigger_event_id": "01", "trigger_run_sequence": "9",
                    "budget_before": 1, "budget_after": 0,
                    "actions": [{"action": "pause", "status": "succeeded", "result": {"unexpected": true}}]
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "fired",
                    "gate_id": "gate-1", "gate_firing_id": "firing-1", "gate_name": "review",
                    "trigger_event_id": "1", "trigger_run_sequence": "1", "budget_after": 0,
                    "actions": [{"action": "pause", "status": "succeeded", "result": {}}]
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "created",
                    "gate_id": "gate-1", "gate_name": "review", "source": "runtime",
                    "actions": [{"action": "pause", "action_params": {}}]
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "budget_set",
                    "gate_id": "gate-1", "gate_name": "review",
                    "budget_after": 1, "active_from_sequence": "2"
                }),
            ),
            (
                "nodes_held",
                serde_json::json!({
                    "node_ids": [], "gate_id": "gate-1", "gate_firing_id": "firing-1", "gate_name": "review"
                }),
            ),
            (
                "log",
                serde_json::json!({"message": "hello", "target": "old-alias"}),
            ),
        ];

        for (event_type, payload) in invalid {
            assert!(
                ValidatedRunEventPayload::parse(event_type, &payload).is_err(),
                "{event_type} unexpectedly admitted {payload}"
            );
        }
    }
}
