//! Native admission of durable Run gates.
//!
//! Protobuf adapters enter this domain boundary before persistence. Validation
//! and default resolution remain shared by profile and runtime gate creation.

use athena_core_control::{
    normalize_gate_actions, normalize_gate_budget, validate_input_schema_definition,
    GateActionDefinition, GateActionKind, GatePredicate,
};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use uuid::Uuid;

use crate::store::{GateCreate, PreparedRunGate};

/// A request field whose three states are all meaningful.
///
/// Serde's nested `Option<Option<T>>` representation cannot distinguish a
/// missing field from an explicit JSON null. Native gate creation uses omission
/// for the server-owned default and null for an unlimited budget.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum GateNullableField<T> {
    #[default]
    Missing,
    Null,
    Value(T),
}

impl<'de, T> Deserialize<'de> for GateNullableField<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<T>::deserialize(deserializer)
            .map(|value| value.map(Self::Value).unwrap_or(Self::Null))
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateCreateInput {
    pub name: String,
    pub description: Option<String>,
    pub predicate: GatePredicate,
    pub actions: Vec<Value>,
    #[serde(default)]
    pub budget: GateNullableField<i64>,
    #[serde(default)]
    pub input_schema: Option<Value>,
}

pub fn gate_create_from_input(
    run_id: Uuid,
    created_by: Option<Uuid>,
    input: GateCreateInput,
) -> Result<GateCreate, String> {
    let NormalizedGateDefinition {
        name,
        description,
        predicate,
        actions,
        budget,
        input_schema,
    } = normalized_gate_definition(input)?;
    Ok(GateCreate {
        run_id,
        created_by,
        name,
        description,
        predicate,
        actions,
        budget,
        input_schema,
        lazy_wake_model_route_id: None,
        wake_transcript_seed: None,
    })
}

pub fn prepared_run_gate_from_input(input: GateCreateInput) -> Result<PreparedRunGate, String> {
    let NormalizedGateDefinition {
        name,
        description,
        predicate,
        actions,
        budget,
        input_schema,
    } = normalized_gate_definition(input)?;
    let (actions, wake_targets) =
        crate::store::sanitize_gate_actions(actions).map_err(|error| error.to_string())?;
    Ok(PreparedRunGate {
        name,
        description,
        predicate,
        actions,
        budget,
        input_schema,
        wake_targets,
    })
}

fn clean_required_string(value: String, field: &str, max: usize) -> Result<String, String> {
    let value = value.trim();
    if value.is_empty() {
        return Err(format!("{field} is required"));
    }
    if value.chars().count() > max {
        return Err(format!("{field} must be at most {max} characters"));
    }
    Ok(value.to_string())
}

struct NormalizedGateDefinition {
    name: String,
    description: Option<String>,
    predicate: GatePredicate,
    actions: Vec<GateActionDefinition>,
    budget: Option<i64>,
    input_schema: Option<Value>,
}

fn normalized_gate_definition(input: GateCreateInput) -> Result<NormalizedGateDefinition, String> {
    let name = clean_required_string(input.name, "name", 255)?;
    let description = clean_description(input.description)?;
    let actions = normalize_gate_actions(&input.actions).map_err(|error| error.to_string())?;
    for action in &actions {
        let GateActionDefinition::Wake { action_params } = action else {
            continue;
        };
        match (
            action_params.agent_id.is_some(),
            action_params.agent_mode.is_some(),
        ) {
            (true, false) | (false, true) => {}
            (true, true) => {
                return Err("wake agent_id and agent_mode are mutually exclusive".to_string())
            }
            (false, false) => return Err("wake requires agent_id or agent_mode".to_string()),
        }
    }
    let budget = match input.budget {
        GateNullableField::Missing => Some(1),
        GateNullableField::Null => None,
        GateNullableField::Value(value) => Some(value),
    };
    let budget = normalize_gate_budget(budget).map_err(|error| error.to_string())?;
    let input_schema = match input.input_schema {
        Some(schema) => {
            let has_hitl_action = actions.iter().any(|action| {
                matches!(action.kind(), GateActionKind::Pause | GateActionKind::Hold)
            });
            if !has_hitl_action {
                return Err(
                    "input_schema is only supported on gates with a pause or hold action"
                        .to_string(),
                );
            }
            validate_input_schema_definition(&schema).map_err(|error| error.to_string())?;
            Some(schema)
        }
        None => None,
    };
    Ok(NormalizedGateDefinition {
        name,
        description,
        predicate: input.predicate,
        actions,
        budget,
        input_schema,
    })
}

fn clean_description(value: Option<String>) -> Result<Option<String>, String> {
    let value = value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    if value
        .as_ref()
        .is_some_and(|value| value.chars().count() > 1000)
    {
        return Err("description must be at most 1000 characters".to_string());
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use crate::store::GateWakeTargetMode;
    use athena_core_control::GatePredicate;
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    #[test]
    fn create_budget_distinguishes_omitted_null_and_zero() {
        let run_id = Uuid::new_v4();
        let base = json!({
            "name": "review",
            "predicate": {"type": "run_status", "status": "failed"},
            "actions": [{"action": "pause", "action_params": {}}]
        });

        let omitted: GateCreateInput = serde_json::from_value(base.clone()).unwrap();
        assert_eq!(
            gate_create_from_input(run_id, None, omitted)
                .unwrap()
                .budget,
            Some(1)
        );

        let mut unlimited = base.clone();
        unlimited["budget"] = Value::Null;
        let unlimited: GateCreateInput = serde_json::from_value(unlimited).unwrap();
        assert_eq!(
            gate_create_from_input(run_id, None, unlimited)
                .unwrap()
                .budget,
            None
        );

        let mut off = base;
        off["budget"] = json!(0);
        let off: GateCreateInput = serde_json::from_value(off).unwrap();
        assert_eq!(
            gate_create_from_input(run_id, None, off).unwrap().budget,
            Some(0)
        );
    }

    #[test]
    fn gate_inputs_reject_invalid_lengths_actions_and_retired_fields() {
        let base = |name: String, description: Option<String>, actions: Value| GateCreateInput {
            name,
            description,
            predicate: GatePredicate::from_value(json!({
                "type": "run_status",
                "status": "failed"
            }))
            .unwrap(),
            actions: actions.as_array().unwrap().clone(),
            budget: GateNullableField::Missing,
            input_schema: None,
        };
        let run_id = Uuid::new_v4();

        let long_name = gate_create_from_input(
            run_id,
            None,
            base(
                "x".repeat(256),
                None,
                json!([{"action": "pause", "action_params": {}}]),
            ),
        )
        .unwrap_err();
        assert!(long_name.contains("name must be at most 255"));

        let long_description = gate_create_from_input(
            run_id,
            None,
            base(
                "gate".to_string(),
                Some("x".repeat(1001)),
                json!([{"action": "pause", "action_params": {}}]),
            ),
        )
        .unwrap_err();
        assert!(long_description.contains("description must be at most 1000"));

        let invalid_action = gate_create_from_input(
            run_id,
            None,
            base(
                "gate".to_string(),
                None,
                json!([{"action": "notify", "action_params": {}}]),
            ),
        )
        .unwrap_err();
        assert!(invalid_action.contains("invalid gate action definition"));

        let retired = serde_json::from_value::<GateCreateInput>(json!({
            "name": "gate",
            "predicate": {"type": "run_status", "status": "failed"},
            "actions": [{"action": "pause", "action_params": {}}],
            "is_enabled": true
        }))
        .unwrap_err();
        assert!(retired.to_string().contains("unknown field `is_enabled`"));
    }

    #[test]
    fn prepared_gate_extracts_exact_wake_target_before_persistence() {
        let transcript_id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        let input: GateCreateInput = serde_json::from_value(json!({
            "name": "wake",
            "predicate": {"type": "run_status", "status": "failed"},
            "actions": [{
                "action": "wake",
                "action_params": {
                    "context": "inspect",
                    "agent_id": transcript_id
                }
            }]
        }))
        .unwrap();

        let gate = prepared_run_gate_from_input(input).unwrap();
        assert_eq!(gate.wake_targets[0].action_index, 0);
        assert_eq!(gate.wake_targets[0].mode, GateWakeTargetMode::Exact);
        assert_eq!(gate.wake_targets[0].transcript_id, Some(transcript_id));
        assert_eq!(gate.actions[0].wake_agent_id(), None);
    }

    #[test]
    fn authored_wakes_require_one_explicit_target_shape() {
        for invalid_action_params in [
            json!({"context": "inspect"}),
            json!({
                "context": "inspect",
                "agent_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                "agent_mode": "new_once"
            }),
        ] {
            let input: GateCreateInput = serde_json::from_value(json!({
                "name": "wake",
                "predicate": {"type": "run_status", "status": "failed"},
                "actions": [{
                    "action": "wake",
                    "action_params": invalid_action_params
                }]
            }))
            .unwrap();
            assert!(gate_create_from_input(Uuid::new_v4(), None, input).is_err());
        }
    }

    #[test]
    fn prepared_gate_extracts_each_lazy_mode_before_persistence() {
        for (mode, expected) in [
            ("new_once", GateWakeTargetMode::NewOnce),
            ("new_each", GateWakeTargetMode::NewEach),
        ] {
            let input: GateCreateInput = serde_json::from_value(json!({
                "name": "wake",
                "predicate": {"type": "run_status", "status": "failed"},
                "actions": [{
                    "action": "wake",
                    "action_params": {
                        "context": "inspect",
                        "agent_mode": mode
                    }
                }]
            }))
            .unwrap();
            let gate = prepared_run_gate_from_input(input).unwrap();
            assert_eq!(gate.wake_targets[0].mode, expected);
            assert_eq!(gate.wake_targets[0].transcript_id, None);
        }
    }
}
