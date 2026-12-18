use crate::node_target::NodeTarget;

use serde::{de::Error as _, Deserialize, Deserializer, Serialize};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

pub const GATE_ACTION_PAUSE: &str = "pause";
pub const GATE_ACTION_HOLD: &str = "hold";
pub const GATE_ACTION_KILL: &str = "kill";
pub const GATE_ACTION_WAKE: &str = "wake";
pub const GATE_ACTION_START: &str = "start";
pub const GATE_ACTION_RESUME: &str = "resume";
pub const GATE_ACTION_WEBHOOK: &str = "webhook";
pub const GATE_SOURCE_PROFILE: &str = "profile";
pub const GATE_SOURCE_RUNTIME: &str = "runtime";
pub const GATE_RELEASE_SOURCE_UI: &str = "ui";
pub const GATE_RELEASE_SOURCE_AGENT: &str = "agent";
const MAX_MODEL_SELECTOR_BYTES: usize = 255;
pub const MAX_GATE_BUDGET: i64 = 9_007_199_254_740_991;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateActionKind {
    Start,
    Resume,
    Pause,
    Hold,
    Kill,
    Wake,
    Webhook,
}

impl GateActionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => GATE_ACTION_START,
            Self::Resume => GATE_ACTION_RESUME,
            Self::Pause => GATE_ACTION_PAUSE,
            Self::Hold => GATE_ACTION_HOLD,
            Self::Kill => GATE_ACTION_KILL,
            Self::Wake => GATE_ACTION_WAKE,
            Self::Webhook => GATE_ACTION_WEBHOOK,
        }
    }

    pub fn is_control(self) -> bool {
        matches!(
            self,
            Self::Start | Self::Resume | Self::Pause | Self::Hold | Self::Kill
        )
    }
}

/// Explicit destinations for a Run control; omission selects the source Run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RunGateActionParams {
    #[serde(
        default,
        deserialize_with = "deserialize_run_ids",
        skip_serializing_if = "Option::is_none"
    )]
    pub run_ids: Option<Vec<Uuid>>,
}

fn deserialize_run_ids<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<Uuid>>, D::Error> {
    let mut ids = Vec::<Uuid>::deserialize(deserializer)?;
    normalize_run_ids(&mut ids).map_err(D::Error::custom)?;
    Ok(Some(ids))
}

fn normalize_run_ids(ids: &mut [Uuid]) -> Result<(), &'static str> {
    if ids.is_empty() || ids.len() > 100 {
        return Err("run_ids must contain between 1 and 100 distinct run IDs");
    }
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("run_ids must contain distinct run IDs");
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldGateActionParams {
    #[serde(
        default,
        deserialize_with = "deserialize_run_ids",
        skip_serializing_if = "Option::is_none"
    )]
    pub run_ids: Option<Vec<Uuid>>,
    #[serde(flatten)]
    pub target: NodeTarget,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct KillGateActionParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_ids: Option<Vec<Uuid>>,
    #[serde(flatten)]
    pub target: Option<NodeTarget>,
}

impl<'de> Deserialize<'de> for KillGateActionParams {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut fields = serde_json::Map::<String, Value>::deserialize(deserializer)?;
        let run_ids = fields
            .remove("run_ids")
            .map(deserialize_run_ids)
            .transpose()
            .map_err(D::Error::custom)?
            .flatten();
        let target = if fields.is_empty() {
            None
        } else {
            Some(serde_json::from_value(Value::Object(fields)).map_err(D::Error::custom)?)
        };
        Ok(Self { run_ids, target })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeAgentMode {
    NewOnce,
    NewEach,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WakeModelSelector {
    #[serde(deserialize_with = "deserialize_model_selector_text")]
    pub model_key: String,
    #[serde(
        default,
        deserialize_with = "deserialize_optional_model_selector_text",
        skip_serializing_if = "Option::is_none"
    )]
    pub connection: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WakeGateActionParams {
    #[serde(deserialize_with = "deserialize_non_empty_string")]
    pub context: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_mode: Option<WakeAgentMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_selector: Option<WakeModelSelector>,
    /// Creation policy for a lazy target, resolved during admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_mode: Option<crate::AgentApprovalMode>,
    /// Role ceiling for a lazy target, bounded by the Run's authority ceiling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority: Option<crate::AgentAuthority>,
    /// Optional lab memory namespaces for a lazy target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_namespaces: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookGateActionParams {
    #[serde(deserialize_with = "deserialize_non_empty_string")]
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_ref: Option<String>,
}

/// Canonical gate action. Its serde representation is exactly
/// `{ "action": "...", "action_params": { ... } }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum GateActionDefinition {
    Start {
        action_params: RunGateActionParams,
    },
    Resume {
        action_params: RunGateActionParams,
    },
    Pause {
        action_params: RunGateActionParams,
    },
    Hold {
        action_params: HoldGateActionParams,
    },
    Kill {
        action_params: KillGateActionParams,
    },
    Wake {
        action_params: WakeGateActionParams,
    },
    Webhook {
        action_params: WebhookGateActionParams,
    },
}

impl GateActionDefinition {
    pub fn from_value(value: Value) -> Result<Self, GateInputError> {
        serde_json::from_value(value)
            .map_err(|error| GateInputError::InvalidActionDefinition(error.to_string()))
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("validated gate actions always serialize")
    }

    /// Frozen request-fingerprint encoding. Public and persisted gate documents
    /// use Agent fields; retries must retain the bytes originally admitted.
    pub fn replay_identity_value(&self) -> Value {
        let mut value = self.to_value();
        if matches!(self, Self::Wake { .. }) {
            let params = value["action_params"].as_object_mut().unwrap();
            // Keep the established fingerprint for the default creation policy.
            if params.get("approval_mode").and_then(Value::as_str)
                == Some(crate::AgentApprovalMode::Edits.as_str())
            {
                params.remove("approval_mode");
            }
            for (field, fingerprint_field) in [
                ("agent_id", "transcript_id"),
                ("agent_mode", "transcript_mode"),
            ] {
                if let Some(value) = params.remove(field) {
                    params.insert(fingerprint_field.to_string(), value);
                }
            }
        }
        value
    }

    pub fn kind(&self) -> GateActionKind {
        match self {
            Self::Start { .. } => GateActionKind::Start,
            Self::Resume { .. } => GateActionKind::Resume,
            Self::Pause { .. } => GateActionKind::Pause,
            Self::Hold { .. } => GateActionKind::Hold,
            Self::Kill { .. } => GateActionKind::Kill,
            Self::Wake { .. } => GateActionKind::Wake,
            Self::Webhook { .. } => GateActionKind::Webhook,
        }
    }

    pub fn target(&self) -> Option<&NodeTarget> {
        match self {
            Self::Hold { action_params } => Some(&action_params.target),
            Self::Kill { action_params } => action_params.target.as_ref(),
            Self::Start { .. }
            | Self::Resume { .. }
            | Self::Pause { .. }
            | Self::Wake { .. }
            | Self::Webhook { .. } => None,
        }
    }

    /// Omission targets the source Run. An explicit set is resolved at admission
    /// and frozen as per-Run deliveries when this action fires.
    pub fn run_ids(&self) -> Option<&[Uuid]> {
        match self {
            Self::Start { action_params }
            | Self::Resume { action_params }
            | Self::Pause { action_params } => action_params.run_ids.as_deref(),
            Self::Hold { action_params } => action_params.run_ids.as_deref(),
            Self::Kill { action_params } => action_params.run_ids.as_deref(),
            Self::Wake { .. } | Self::Webhook { .. } => None,
        }
    }

    pub fn wake_context(&self) -> Option<&str> {
        match self {
            Self::Wake { action_params } => Some(&action_params.context),
            _ => None,
        }
    }

    pub fn wake_agent_id(&self) -> Option<Uuid> {
        match self {
            Self::Wake { action_params } => action_params.agent_id,
            _ => None,
        }
    }

    pub fn wake_agent_mode(&self) -> Option<WakeAgentMode> {
        match self {
            Self::Wake { action_params } => action_params.agent_mode,
            _ => None,
        }
    }

    pub fn wake_model_selector(&self) -> Option<&WakeModelSelector> {
        match self {
            Self::Wake { action_params } => action_params.model_selector.as_ref(),
            _ => None,
        }
    }

    pub fn wake_authority(&self) -> Option<crate::AgentAuthority> {
        match self {
            Self::Wake { action_params } => action_params.authority,
            _ => None,
        }
    }

    pub fn webhook(&self) -> Option<&WebhookGateActionParams> {
        match self {
            Self::Webhook { action_params } => Some(action_params),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum GateInputError {
    #[error("gate action must be start, resume, pause, hold, kill, wake, or webhook")]
    InvalidAction,
    #[error("invalid gate action definition: {0}")]
    InvalidActionDefinition(String),
    #[error("gate actions must contain at least one action")]
    EmptyActions,
    #[error("gate actions may contain at most one control action")]
    MultipleControlActions,
    #[error("gate actions may contain at most one wake action")]
    MultipleWakeActions,
    #[error("gate budget must be null or an integer between 0 and {MAX_GATE_BUDGET}")]
    InvalidBudget,
    #[error("gate source must be profile or runtime")]
    InvalidSource,
    #[error("release source must be ui or agent")]
    InvalidReleaseSource,
}

pub fn normalize_gate_action(value: &str) -> Result<&'static str, GateInputError> {
    match value.trim() {
        GATE_ACTION_START => Ok(GATE_ACTION_START),
        GATE_ACTION_RESUME => Ok(GATE_ACTION_RESUME),
        GATE_ACTION_PAUSE => Ok(GATE_ACTION_PAUSE),
        GATE_ACTION_HOLD => Ok(GATE_ACTION_HOLD),
        GATE_ACTION_KILL => Ok(GATE_ACTION_KILL),
        GATE_ACTION_WAKE => Ok(GATE_ACTION_WAKE),
        GATE_ACTION_WEBHOOK => Ok(GATE_ACTION_WEBHOOK),
        _ => Err(GateInputError::InvalidAction),
    }
}

pub fn parse_webhook_url(raw: &str) -> Result<url::Url, String> {
    let url =
        url::Url::parse(raw.trim()).map_err(|error| format!("invalid webhook URL: {error}"))?;
    if url.scheme() != "https" {
        return Err("webhook URL must be an absolute HTTPS URL".into());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("webhook URL must not contain credentials".into());
    }
    if !url
        .host()
        .is_some_and(crate::public_endpoint::is_public_host)
    {
        return Err("webhook URL must target a public host".into());
    }
    Ok(url)
}

pub fn normalize_gate_actions(
    values: &[Value],
) -> Result<Vec<GateActionDefinition>, GateInputError> {
    let actions = values
        .iter()
        .cloned()
        .map(GateActionDefinition::from_value)
        .collect::<Result<Vec<_>, _>>()?;
    canonicalize_gate_actions(actions)
}

pub fn canonicalize_gate_actions(
    mut actions: Vec<GateActionDefinition>,
) -> Result<Vec<GateActionDefinition>, GateInputError> {
    for action in &mut actions {
        if let GateActionDefinition::Webhook { action_params } = action {
            let trimmed_url = action_params.url.trim();
            parse_webhook_url(trimmed_url).map_err(GateInputError::InvalidActionDefinition)?;
            action_params.url = trimmed_url.to_string();
            if let Some(secret_ref) = &mut action_params.secret_ref {
                *secret_ref = secret_ref.trim().to_owned();
                if secret_ref.is_empty() {
                    return Err(GateInputError::InvalidActionDefinition(
                        "webhook secret_ref must be non-empty when supplied".into(),
                    ));
                }
            }
        }
    }
    canonicalize_gate_structure(actions)
}

/// Read a persisted definition with its original delivery address. The dispatcher
/// applies the current network policy when it claims the delivery.
pub fn decode_stored_gate_actions(
    value: Value,
) -> Result<Vec<GateActionDefinition>, GateInputError> {
    let actions = serde_json::from_value(value)
        .map_err(|error| GateInputError::InvalidActionDefinition(error.to_string()))?;
    canonicalize_gate_structure(actions)
}

fn canonicalize_gate_structure(
    mut actions: Vec<GateActionDefinition>,
) -> Result<Vec<GateActionDefinition>, GateInputError> {
    if actions.is_empty() {
        return Err(GateInputError::EmptyActions);
    }
    let control_count = actions
        .iter()
        .filter(|action| action.kind().is_control())
        .count();
    if control_count > 1 {
        return Err(GateInputError::MultipleControlActions);
    }
    let wake_count = actions
        .iter()
        .filter(|action| action.kind() == GateActionKind::Wake)
        .count();
    if wake_count > 1 {
        return Err(GateInputError::MultipleWakeActions);
    }
    for action in &mut actions {
        let ids = match action {
            GateActionDefinition::Start { action_params }
            | GateActionDefinition::Resume { action_params }
            | GateActionDefinition::Pause { action_params } => action_params.run_ids.as_mut(),
            GateActionDefinition::Hold { action_params } => action_params.run_ids.as_mut(),
            GateActionDefinition::Kill { action_params } => action_params.run_ids.as_mut(),
            GateActionDefinition::Wake { .. } | GateActionDefinition::Webhook { .. } => None,
        };
        if let Some(ids) = ids {
            normalize_run_ids(ids)
                .map_err(|message| GateInputError::InvalidActionDefinition(message.into()))?;
        }
        let GateActionDefinition::Wake { action_params } = action else {
            continue;
        };
        action_params.memory_namespaces = action_params
            .memory_namespaces
            .take()
            .map(crate::notes::normalize_memory_namespaces)
            .transpose()
            .map_err(GateInputError::InvalidActionDefinition)?;
        match (action_params.agent_id, action_params.agent_mode) {
            (Some(_), None)
                if action_params.model_selector.is_none()
                    && action_params.approval_mode.is_none()
                    && action_params.authority.is_none()
                    && action_params.memory_namespaces.is_none() => {}
            (None, Some(_)) => {
                action_params.approval_mode.get_or_insert_default();
            }
            (Some(_), None) => {
                return Err(GateInputError::InvalidActionDefinition(
                    "an exact wake target cannot declare model_selector, approval_mode, authority, or memory_namespaces"
                        .to_string(),
                ));
            }
            (Some(_), Some(_)) => {
                return Err(GateInputError::InvalidActionDefinition(
                    "wake agent_id and agent_mode are mutually exclusive".to_string(),
                ));
            }
            // Persisted actions keep selector metadata while target routing
            // lives in gate_wake_targets and is projected separately. Authored
            // boundaries require an exact target or lazy mode before extraction.
            (None, None) => {}
        }
    }
    actions.sort_by_key(|action| if action.kind().is_control() { 0 } else { 1 });
    Ok(actions)
}

pub fn normalize_gate_budget(budget: Option<i64>) -> Result<Option<i64>, GateInputError> {
    if budget.is_some_and(|budget| !(0..=MAX_GATE_BUDGET).contains(&budget)) {
        return Err(GateInputError::InvalidBudget);
    }
    Ok(budget)
}

pub fn gate_budget_is_active(budget: Option<i64>) -> bool {
    budget.is_none_or(|remaining| remaining > 0)
}

/// Reserves one firing from a validated budget. Unlimited budgets remain
/// unlimited, finite budgets decrement once, and exhausted budgets do nothing.
pub fn consume_gate_budget(budget: &mut Option<i64>) -> Result<bool, GateInputError> {
    normalize_gate_budget(*budget)?;
    match budget {
        None => Ok(true),
        Some(0) => Ok(false),
        Some(remaining) => {
            *remaining -= 1;
            Ok(true)
        }
    }
}

pub fn normalize_gate_source(value: &str) -> Result<&'static str, GateInputError> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(GATE_SOURCE_RUNTIME);
    }
    match value {
        GATE_SOURCE_PROFILE => Ok(GATE_SOURCE_PROFILE),
        GATE_SOURCE_RUNTIME => Ok(GATE_SOURCE_RUNTIME),
        _ => Err(GateInputError::InvalidSource),
    }
}

pub fn normalize_gate_release_source(value: &str) -> Result<&'static str, GateInputError> {
    match value.trim() {
        GATE_RELEASE_SOURCE_UI => Ok(GATE_RELEASE_SOURCE_UI),
        GATE_RELEASE_SOURCE_AGENT => Ok(GATE_RELEASE_SOURCE_AGENT),
        _ => Err(GateInputError::InvalidReleaseSource),
    }
}

pub fn gate_action_result_wire(action: GateActionKind) -> &'static str {
    match action {
        GateActionKind::Start => "started",
        GateActionKind::Resume => "resumed",
        GateActionKind::Pause => "paused",
        GateActionKind::Hold => "nodes_held",
        GateActionKind::Kill => "kill_requested",
        GateActionKind::Wake => "wake_requested",
        GateActionKind::Webhook => "webhook_dispatched",
    }
}

pub use crate::resolution_schema::{
    validate_input_schema_definition, validate_payload_against_input_schema,
};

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

fn normalize_model_selector_text(value: String) -> Result<String, &'static str> {
    let value = value.trim();
    if value.is_empty() || value.len() > MAX_MODEL_SELECTOR_BYTES || value.as_bytes().contains(&0) {
        return Err("must be non-empty, NUL-free, and at most 255 bytes");
    }
    Ok(value.to_string())
}

fn deserialize_model_selector_text<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    normalize_model_selector_text(String::deserialize(deserializer)?).map_err(D::Error::custom)
}

fn deserialize_optional_model_selector_text<'de, D>(
    deserializer: D,
) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer)?
        .map(normalize_model_selector_text)
        .transpose()
        .map_err(D::Error::custom)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn run_controls_normalize_explicit_sets_and_reject_ambiguous_targets() {
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        for kind in ["start", "resume", "pause", "hold", "kill"] {
            let mut params = json!({"run_ids": [second, first]});
            if kind == "hold" {
                params["node"] = json!("node-a");
            }
            let actions =
                normalize_gate_actions(&[json!({"action":kind,"action_params":params})]).unwrap();
            assert_eq!(actions[0].run_ids().unwrap(), [first, second]);
            for invalid in [json!([]), json!([first, first]), Value::Null] {
                let mut params = json!({"run_ids": invalid});
                if kind == "hold" {
                    params["node"] = json!("node-a");
                }
                assert!(
                    normalize_gate_actions(&[json!({"action":kind,"action_params":params})])
                        .is_err()
                );
            }
        }
    }

    #[test]
    fn wake_agent_fields_are_canonical_but_retry_fingerprint_bytes_are_stable() {
        let action = GateActionDefinition::from_value(json!({
            "action": "wake",
            "action_params": {"context": "Keep agent_mode in user text", "agent_mode": "new_once"}
        }))
        .unwrap();
        assert_eq!(
            action.replay_identity_value(),
            json!({
                "action": "wake",
                "action_params": {"context": "Keep agent_mode in user text", "transcript_mode": "new_once"}
            })
        );
        assert!(action.to_value()["action_params"]
            .get("agent_mode")
            .is_some());
        assert!(GateActionDefinition::from_value(action.replay_identity_value()).is_err());
        assert!(GateActionDefinition::from_value(json!({
            "action": "wake",
            "action_params": {"context": "Inspect", "transcript_id": Uuid::new_v4()}
        }))
        .is_err());
    }

    #[test]
    fn action_definitions_use_the_canonical_wire_shape() {
        let agent_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        let actions = normalize_gate_actions(&[
            json!({
                "action": "wake",
                "action_params": {
                    "context": "Inspect the triggering event.",
                    "agent_id": agent_id
                }
            }),
            json!({
                "action": "hold",
                "action_params": {"node": "train|eval"}
            }),
        ])
        .unwrap();

        assert_eq!(
            actions
                .iter()
                .map(|action| action.kind())
                .collect::<Vec<_>>(),
            vec![GateActionKind::Hold, GateActionKind::Wake]
        );
        assert!(actions[0].target().unwrap().matches("train", None));
        assert!(actions[0].target().unwrap().matches("eval", None));
        assert!(!actions[0].target().unwrap().matches("train_2", None));
        assert_eq!(
            actions[1].wake_context(),
            Some("Inspect the triggering event.")
        );
        assert_eq!(actions[1].wake_agent_id(), Some(agent_id));
        assert_eq!(actions[1].wake_agent_mode(), None);
        assert_eq!(
            serde_json::to_value(&actions).unwrap(),
            json!([
                {
                    "action": "hold",
                    "action_params": {"node": "train|eval"}
                },
                {
                    "action": "wake",
                    "action_params": {
                        "context": "Inspect the triggering event.",
                        "agent_id": agent_id
                    }
                }
            ])
        );
    }

    #[test]
    fn validates_action_composition_and_params() {
        let agent_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        assert_eq!(
            normalize_gate_actions(&[]),
            Err(GateInputError::EmptyActions)
        );
        assert_eq!(
            normalize_gate_actions(&[
                json!({"action": "pause", "action_params": {}}),
                json!({"action": "kill", "action_params": {}})
            ]),
            Err(GateInputError::MultipleControlActions)
        );
        assert_eq!(
            normalize_gate_actions(&[
                json!({"action": "wake", "action_params": {"context": "one"}}),
                json!({"action": "wake", "action_params": {"context": "two"}})
            ]),
            Err(GateInputError::MultipleWakeActions)
        );
        for invalid in [
            json!({"action": "notify", "action_params": {}}),
            json!({"action": "pause"}),
            json!({"action": "pause", "action_params": {"node_ids": ["train"]}}),
            json!({"action": "hold", "action_params": {"node_ids": []}}),
            json!({"action": "kill", "action_params": {"node_ids": null}}),
            json!({"action": "wake", "action_params": {"context": " "}}),
            json!({"action": "wake", "action_params": {
                "context": "wake",
                "agent_id": "not-a-uuid"
            }}),
        ] {
            assert!(
                GateActionDefinition::from_value(invalid).is_err(),
                "invalid action was accepted"
            );
        }
        assert!(matches!(
            normalize_gate_actions(&[json!({
                "action": "wake",
                "action_params": {
                    "context": "wake",
                    "agent_id": agent_id,
                    "agent_mode": "new_once"
                }
            })]),
            Err(GateInputError::InvalidActionDefinition(_))
        ));

        let new_once = normalize_gate_actions(&[json!({
            "action": "wake",
            "action_params": {
                "context": "wake",
                "agent_mode": "new_once",
                "model_selector": {
                    "model_key": "gemini-3.6-flash",
                    "connection": null
                }
            }
        })])
        .unwrap();
        assert_eq!(new_once[0].wake_agent_mode(), Some(WakeAgentMode::NewOnce));
        assert_eq!(
            new_once[0].wake_model_selector(),
            Some(&WakeModelSelector {
                model_key: "gemini-3.6-flash".to_string(),
                connection: None,
            })
        );
    }

    #[test]
    fn lazy_wakes_own_approval_policy_and_exact_wakes_cannot_override_it() {
        for mode in ["ask", "edits", "skip"] {
            let actions = normalize_gate_actions(&[json!({
                "action": "wake", "action_params": {
                    "context": "Inspect", "agent_mode": "new_each", "approval_mode": mode
                }
            })])
            .unwrap();
            assert_eq!(
                actions[0].to_value()["action_params"]["approval_mode"],
                mode
            );
            assert!(normalize_gate_actions(&[json!({
                "action": "wake", "action_params": {
                    "context": "Inspect", "agent_id": Uuid::new_v4(), "approval_mode": mode
                }
            })])
            .is_err());
        }
        let omitted = normalize_gate_actions(&[json!({
            "action": "wake", "action_params": {"context": "Inspect", "agent_mode": "new_once"}
        })])
        .unwrap();
        assert_eq!(
            omitted[0].to_value()["action_params"]["approval_mode"],
            "edits"
        );
        assert!(omitted[0].replay_identity_value()["action_params"]
            .get("approval_mode")
            .is_none());
        assert!(normalize_gate_actions(&[json!({
            "action": "wake", "action_params": {
                "context": "Inspect", "agent_mode": "new_once", "approval_mode": "invalid"
            }
        })])
        .is_err());
    }

    #[test]
    fn lazy_wakes_own_authority_and_exact_wakes_cannot_override_it() {
        let custom_role_id = Uuid::new_v4();
        let cases = [
            (json!({"kind": "owner"}), crate::AgentAuthority::Owner),
            (
                json!({"kind": "lab_role", "role": {"kind": "built_in", "role": "viewer"}}),
                crate::AgentAuthority::LabRole {
                    role: crate::LabRoleRef::BuiltIn {
                        role: crate::LabRole::Viewer,
                    },
                },
            ),
            (
                json!({"kind": "lab_role", "role": {"kind": "custom", "role_id": custom_role_id}}),
                crate::AgentAuthority::LabRole {
                    role: crate::LabRoleRef::Custom {
                        role_id: custom_role_id,
                    },
                },
            ),
        ];
        for (wire, expected) in cases {
            let actions = normalize_gate_actions(&[json!({
                "action": "wake",
                "action_params": {
                    "context": "Inspect",
                    "agent_mode": "new_each",
                    "authority": wire
                }
            })])
            .unwrap();
            assert_eq!(actions[0].wake_authority(), Some(expected));
            assert!(normalize_gate_actions(&[json!({
                "action": "wake",
                "action_params": {
                    "context": "Inspect",
                    "agent_id": Uuid::new_v4(),
                    "authority": wire
                }
            })])
            .is_err());
        }
    }

    #[test]
    fn budgets_are_finite_or_unlimited() {
        let mut unlimited = None;
        assert!(gate_budget_is_active(unlimited));
        assert!(consume_gate_budget(&mut unlimited).unwrap());
        assert_eq!(unlimited, None);

        let mut finite = Some(2);
        assert!(consume_gate_budget(&mut finite).unwrap());
        assert_eq!(finite, Some(1));
        assert!(consume_gate_budget(&mut finite).unwrap());
        assert_eq!(finite, Some(0));
        assert!(!consume_gate_budget(&mut finite).unwrap());
        assert!(!gate_budget_is_active(finite));

        assert_eq!(
            normalize_gate_budget(Some(-1)),
            Err(GateInputError::InvalidBudget)
        );
        assert_eq!(
            normalize_gate_budget(Some(MAX_GATE_BUDGET)),
            Ok(Some(MAX_GATE_BUDGET))
        );
        assert_eq!(
            normalize_gate_budget(Some(MAX_GATE_BUDGET + 1)),
            Err(GateInputError::InvalidBudget)
        );
    }

    #[test]
    fn normalizes_gate_inputs_and_results() {
        assert_eq!(normalize_gate_action(" hold ").unwrap(), GATE_ACTION_HOLD);
        assert_eq!(normalize_gate_source("").unwrap(), GATE_SOURCE_RUNTIME);
        assert_eq!(
            normalize_gate_source("profile").unwrap(),
            GATE_SOURCE_PROFILE
        );
        assert_eq!(
            normalize_gate_action("notify"),
            Err(GateInputError::InvalidAction)
        );
        assert_eq!(
            normalize_gate_source("launch"),
            Err(GateInputError::InvalidSource)
        );
        assert_eq!(
            normalize_gate_release_source(" agent ").unwrap(),
            GATE_RELEASE_SOURCE_AGENT
        );
        assert_eq!(
            gate_action_result_wire(GateActionKind::Wake),
            "wake_requested"
        );
        assert_eq!(
            gate_action_result_wire(GateActionKind::Webhook),
            "webhook_dispatched"
        );
    }

    #[test]
    fn webhook_admission_requires_https_and_a_nonempty_supplied_secret() {
        for params in [
            json!({"url": "http://hooks.example.com"}),
            json!({"url": "https://user@hooks.example.com"}),
            json!({"url": "https://user:password@hooks.example.com"}),
            json!({"url": "https://hooks.example.com", "secret_ref": "  "}),
        ] {
            assert!(normalize_gate_actions(&[
                json!({"action": "webhook", "action_params": params})
            ])
            .is_err());
        }
        assert!(normalize_gate_actions(&[
            json!({"action": "webhook", "action_params": {"url": "https://hooks.example.com"}})
        ])
        .is_ok());
    }

    #[test]
    fn validates_hitl_input_schema_and_payloads() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "approved": { "type": "boolean" },
                "feedback": { "type": "string", "minLength": 1 }
            },
            "required": ["approved"],
            "additionalProperties": false
        });
        validate_input_schema_definition(&schema).unwrap();
        validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"approved": true, "feedback": "looks good"}),
        )
        .unwrap();
        assert!(validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"feedback": "missing approved"}),
        )
        .is_err());
        assert!(validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"approved": "yes"}),
        )
        .is_err());
        assert!(validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"approved": true, "extra": 1}),
        )
        .is_err());
    }

    #[test]
    fn enforces_exclusive_bounds_and_rejects_unsupported_schema_keywords() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "lr": { "type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 1 },
                "tags": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 2 },
                "version": { "const": "v1" }
            },
            "required": ["lr", "tags", "version"]
        });
        validate_input_schema_definition(&schema).unwrap();
        validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"lr": 0.01, "tags": ["a"], "version": "v1"}),
        )
        .unwrap();
        assert!(validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"lr": 0, "tags": ["a"], "version": "v1"}),
        )
        .is_err());
        assert!(validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"lr": 1, "tags": ["a"], "version": "v1"}),
        )
        .is_err());
        assert!(validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"lr": 0.5, "tags": [], "version": "v1"}),
        )
        .is_err());
        assert!(validate_payload_against_input_schema(
            &schema,
            &serde_json::json!({"lr": 0.5, "tags": ["a"], "version": "v2"}),
        )
        .is_err());

        let unsupported = serde_json::json!({
            "type": "object",
            "properties": {
                "code": { "type": "string", "pattern": "^[A-Z]+$" }
            }
        });
        assert!(validate_input_schema_definition(&unsupported).is_err());

        // Sibling keywords alongside $ref (JSON Schema 2020-12 / Pydantic v2) must also be enforced.
        let ref_with_sibling = serde_json::json!({
            "$defs": {
                "Rate": { "type": "number" }
            },
            "type": "object",
            "properties": {
                "lr": { "$ref": "#/$defs/Rate", "exclusiveMinimum": 0 }
            },
            "required": ["lr"]
        });
        validate_input_schema_definition(&ref_with_sibling).unwrap();
        validate_payload_against_input_schema(&ref_with_sibling, &serde_json::json!({"lr": 0.1}))
            .unwrap();
        assert!(validate_payload_against_input_schema(
            &ref_with_sibling,
            &serde_json::json!({"lr": 0})
        )
        .is_err());
    }
}
