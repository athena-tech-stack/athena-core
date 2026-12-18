//! Canonical Protobuf boundary conversions for the Run services.
//!
//! Generated messages end here. The application and domain layers continue to
//! use native Rust and validated JSON values until those native owners are
//! replaced directly; this module never turns generated messages into domain
//! or persistence models.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use athena_core_control::discovery_model::ExecutionBackend;
use athena_proto::{
    execution::v1 as execution_pb, run::v1 as run_pb, value::v1 as value_pb,
    workflow::v1 as workflow_pb,
};
use chrono::{DateTime, Utc};
use serde_json::{Map, Number, Value};
use uuid::Uuid;

use super::{ApplicationError, RuntimeInput};

pub(crate) fn encode_agent_approval_mode(mode: athena_core_control::AgentApprovalMode) -> i32 {
    use athena_core_control::AgentApprovalMode as Native;
    use athena_proto::common::v1::AgentApprovalMode as Wire;
    (match mode {
        Native::Ask => Wire::Ask,
        Native::Edits => Wire::Edits,
        Native::Skip => Wire::Skip,
    }) as i32
}

fn decode_agent_approval_mode(value: i32, field: &str) -> Result<&'static str, ApplicationError> {
    use athena_proto::common::v1::AgentApprovalMode;
    match AgentApprovalMode::try_from(value) {
        Ok(AgentApprovalMode::Ask) => Ok("ask"),
        Ok(AgentApprovalMode::Edits) => Ok("edits"),
        Ok(AgentApprovalMode::Skip) => Ok("skip"),
        _ => Err(invalid_enum(field)),
    }
}

pub(super) fn encode_agent_authority(
    authority: athena_core_control::AgentAuthority,
) -> athena_proto::common::v1::AgentAuthority {
    use athena_core_control::{AgentAuthority as Native, LabRole, LabRoleRef};
    use athena_proto::common::v1 as common_pb;
    let value = match authority {
        Native::Owner => {
            common_pb::agent_authority::Authority::Owner(common_pb::AgentOwnerAuthority {})
        }
        Native::LabRole { role } => match role {
            LabRoleRef::BuiltIn { role: built_in } => {
                common_pb::agent_authority::Authority::BuiltInRole(match built_in {
                    LabRole::Admin => common_pb::BuiltInLabRole::Admin as i32,
                    LabRole::Editor => common_pb::BuiltInLabRole::Editor as i32,
                    LabRole::Viewer => common_pb::BuiltInLabRole::Viewer as i32,
                })
            }
            LabRoleRef::Custom { role_id } => {
                common_pb::agent_authority::Authority::CustomRoleId(role_id.to_string())
            }
        },
    };
    common_pb::AgentAuthority {
        authority: Some(value),
    }
}

fn decode_agent_authority(
    value: athena_proto::common::v1::AgentAuthority,
    field: &str,
) -> Result<athena_core_control::AgentAuthority, ApplicationError> {
    use athena_core_control::{AgentAuthority as Native, LabRole, LabRoleRef};
    use athena_proto::common::v1 as common_pb;
    match value.authority {
        Some(common_pb::agent_authority::Authority::Owner(_)) => Ok(Native::Owner),
        Some(common_pb::agent_authority::Authority::BuiltInRole(code)) => {
            let role = match common_pb::BuiltInLabRole::try_from(code) {
                Ok(common_pb::BuiltInLabRole::Admin) => LabRole::Admin,
                Ok(common_pb::BuiltInLabRole::Editor) => LabRole::Editor,
                Ok(common_pb::BuiltInLabRole::Viewer) => LabRole::Viewer,
                _ => return Err(invalid_enum(field)),
            };
            Ok(Native::LabRole {
                role: LabRoleRef::BuiltIn { role },
            })
        }
        Some(common_pb::agent_authority::Authority::CustomRoleId(raw_id)) => {
            let role_id = parse_uuid(&raw_id, field)?;
            Ok(Native::LabRole {
                role: LabRoleRef::Custom { role_id },
            })
        }
        None => Err(ApplicationError::known_invalid(
            "required",
            field,
            "agent authority must select owner, built_in_role, or custom_role_id",
        )),
    }
}

pub(super) fn decode_named_runtime_inputs(
    inputs: Vec<execution_pb::NamedRuntimeInput>,
) -> Result<BTreeMap<String, RuntimeInput>, ApplicationError> {
    let mut decoded = BTreeMap::new();
    for (index, input) in inputs.into_iter().enumerate() {
        let field = format!("inputs[{index}]");
        let name = required_name(input.name, &format!("{field}.name"))?;
        let value = input.value.ok_or_else(|| {
            ApplicationError::known_invalid(
                "required",
                format!("{field}.value"),
                format!("{field}.value is required"),
            )
        })?;
        let value = decode_runtime_input(value, &format!("inputs.{name}"))?;
        if decoded.insert(name.clone(), value).is_some() {
            return Err(ApplicationError::known_invalid(
                "duplicate_name",
                format!("{field}.name"),
                format!("inputs contains duplicate name {name:?}"),
            ));
        }
    }
    Ok(decoded)
}

fn decode_runtime_input(
    input: execution_pb::RuntimeInput,
    field: &str,
) -> Result<RuntimeInput, ApplicationError> {
    let input = crate::workflow_contract::runtime_input(input, field).map_err(|message| {
        ApplicationError::known_invalid("invalid_run_input_value", field, message)
    })?;
    normalize_run_input(input, field)
}

fn normalize_run_input(input: RuntimeInput, field: &str) -> Result<RuntimeInput, ApplicationError> {
    match input {
        RuntimeInput::NewValue(value) => crate::run_api::new_run_input_value(value, field),
        RuntimeInput::ExistingExecutionOutput(_) => Ok(input),
        RuntimeInput::List(items) => items
            .into_iter()
            .enumerate()
            .map(|(index, item)| normalize_run_input(item, &format!("{field}[{index}]")))
            .collect::<Result<_, _>>()
            .map(RuntimeInput::List),
        RuntimeInput::Object(fields) => fields
            .into_iter()
            .map(|(name, value)| {
                let value = normalize_run_input(value, &format!("{field}.{name}"))?;
                Ok((name, value))
            })
            .collect::<Result<_, ApplicationError>>()
            .map(RuntimeInput::Object),
    }
}

pub fn decode_value(value: value_pb::Value, field: &str) -> Result<Value, ApplicationError> {
    use value_pb::value::Kind;

    match value.kind.ok_or_else(|| {
        ApplicationError::known_invalid(
            "required",
            field,
            format!("{field} must select a value kind"),
        )
    })? {
        Kind::NullValue(_) => Ok(Value::Null),
        Kind::BoolValue(value) => Ok(Value::Bool(value)),
        Kind::StringValue(value) => Ok(Value::String(value)),
        Kind::IntegerDecimal(value) => decode_integer_decimal(&value, field).map(Value::Number),
        Kind::FloatValue(value) => Number::from_f64(value).map(Value::Number).ok_or_else(|| {
            ApplicationError::known_invalid(
                "non_finite_number",
                field,
                format!("{field} must contain a finite float"),
            )
        }),
        Kind::ArtifactRef(_) => Err(ApplicationError::known_invalid(
            "unsupported_json_value",
            field,
            format!(
                "{field} must contain JSON values; supply artifact references through Run inputs"
            ),
        )),
        Kind::ListValue(list) => list
            .items
            .into_iter()
            .enumerate()
            .map(|(index, value)| decode_value(value, &format!("{field}[{index}]")))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Kind::ObjectValue(object) => {
            let mut fields = Map::new();
            for (index, item) in object.fields.into_iter().enumerate() {
                let item_field = format!("{field}.fields[{index}]");
                let name = required_name(item.name, &format!("{item_field}.name"))?;
                let value = item.value.ok_or_else(|| {
                    ApplicationError::known_invalid(
                        "required",
                        format!("{item_field}.value"),
                        format!("{item_field}.value is required"),
                    )
                })?;
                let value = decode_value(value, &format!("{field}.{name}"))?;
                if fields.insert(name.clone(), value).is_some() {
                    return Err(ApplicationError::known_invalid(
                        "duplicate_name",
                        format!("{item_field}.name"),
                        format!("{field} contains duplicate field {name:?}"),
                    ));
                }
            }
            Ok(Value::Object(fields))
        }
        Kind::InlineBytes(_) | Kind::BlobRef(_) | Kind::EncodedValue(_) | Kind::ListRef(_) => {
            Err(ApplicationError::known_invalid(
                "unsupported_run_input_value",
                field,
                format!(
                    "{field} uses a byte-backed value; upload it first and submit its \
                     execution_output_id"
                ),
            ))
        }
    }
}

pub(super) fn encode_json_number(
    value: &Number,
) -> Result<value_pb::value::Kind, ApplicationError> {
    let decimal = value.to_string();
    if !decimal
        .as_bytes()
        .iter()
        .any(|byte| matches!(byte, b'.' | b'e' | b'E'))
    {
        if !canonical_integer_decimal(&decimal) {
            return Err(ApplicationError::known_internal(
                "native JSON integer has a noncanonical decimal representation",
            ));
        }
        return Ok(value_pb::value::Kind::IntegerDecimal(decimal));
    }

    value
        .as_f64()
        .filter(|value| value.is_finite())
        .map(value_pb::value::Kind::FloatValue)
        .ok_or_else(|| {
            ApplicationError::known_internal(
                "native JSON float cannot be represented as a finite double",
            )
        })
}

fn decode_integer_decimal(value: &str, field: &str) -> Result<Number, ApplicationError> {
    if !canonical_integer_decimal(value) {
        return Err(ApplicationError::known_invalid(
            "noncanonical_integer",
            field,
            format!("{field} must contain one canonical decimal integer"),
        ));
    }
    Number::from_str(value).map_err(|_| {
        ApplicationError::known_invalid(
            "invalid_integer",
            field,
            format!("{field} contains an invalid decimal integer"),
        )
    })
}

fn canonical_integer_decimal(value: &str) -> bool {
    if value == "0" {
        return true;
    }
    let digits = value.strip_prefix('-').unwrap_or(value);
    !digits.is_empty()
        && digits.as_bytes()[0].is_ascii_digit()
        && digits.as_bytes()[0] != b'0'
        && digits.as_bytes().iter().all(u8::is_ascii_digit)
}

pub(crate) fn timestamp(value: DateTime<Utc>) -> prost_types::Timestamp {
    let nanos = value.timestamp_subsec_nanos() / 1_000 * 1_000;
    prost_types::Timestamp {
        seconds: value.timestamp(),
        nanos: i32::try_from(nanos).expect("timestamp nanoseconds fit in i32"),
    }
}

// The wire oneofs share the domain's inline target shape; admission owns matching.
macro_rules! decode_target {
    ($value:expr, $kind:path, $field:expr) => {{
        use $kind as Target;
        match $value {
            Some(Target::Node(node)) => serde_json::json!({"node": node}),
            Some(Target::Block(block)) => serde_json::json!({"block": {"repo_url": block.repo_url, "block_key": block.block_key}}),
            None => return Err(ApplicationError::known_invalid("required", $field, "Supply one node pattern or block reference")),
        }
    }};
}

fn with_target(mut value: Value, target: Value) -> Value {
    value
        .as_object_mut()
        .expect("object projection")
        .extend(target.as_object().expect("target projection").clone());
    value
}

pub(crate) fn deserialize_node_target<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<athena_core_control::node_target::NodeTarget>, D::Error> {
    use serde::{de::Error as _, Deserialize};
    let value = Option::<athena_proto::json::ProtoJson<workflow_pb::NodeTarget>>::deserialize(
        deserializer,
    )?;
    value
        .map(|value| {
            let native = (|| -> Result<Value, ApplicationError> {
                Ok(decode_target!(
                    value.0.target,
                    workflow_pb::node_target::Target,
                    "target"
                ))
            })()
            .map_err(D::Error::custom)?;
            serde_json::from_value(native).map_err(D::Error::custom)
        })
        .transpose()
}

pub(crate) fn decode_profile_spec(
    spec: run_pb::RunProfileSpec,
    field: &str,
) -> Result<Map<String, Value>, ApplicationError> {
    let config_overrides = spec
        .config_overrides
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            let field = format!("{field}.config.overrides[{index}]");
            let target = decode_target!(entry.target, run_pb::config_override::Target, &field);
            let values = entry.values.ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    &field,
                    "Config override values are required",
                )
            })?;
            Ok(with_target(
                serde_json::json!({"values": decode_value(values, &field)?}),
                target,
            ))
        })
        .collect::<Result<Vec<_>, ApplicationError>>()?;
    let (execution_defaults, execution_overrides) = match spec.execution {
        Some(execution) => decode_workflow_launch_policy(execution, field)?,
        None => (Map::new(), vec![]),
    };
    let gates = match spec.gate_policy {
        Some(policy) => policy
            .gates
            .into_iter()
            .enumerate()
            .map(|(index, gate)| decode_gate(gate, &format!("{field}.gate_policy.gates[{index}]")))
            .collect::<Result<Vec<_>, _>>()?,
        None => Vec::new(),
    };
    Ok(serde_json::json!({
        "config": {"overrides": config_overrides},
        "execution": {"defaults": execution_defaults, "overrides": execution_overrides},
        "gate_policy": {"gates": gates},
    })
    .as_object()
    .unwrap()
    .clone())
}

pub(crate) fn decode_profile_json(value: &Value) -> Result<Map<String, Value>, ApplicationError> {
    let spec = athena_proto::json::from_value(value.clone()).map_err(|error| {
        ApplicationError::known_invalid("invalid_profile", "profile", error.to_string())
    })?;
    decode_profile_spec(spec, "profile")
}

fn decode_workflow_launch_policy(
    policy: execution_pb::WorkflowLaunchPolicy,
    field: &str,
) -> Result<(Map<String, Value>, Vec<Value>), ApplicationError> {
    let defaults = policy
        .defaults
        .map(|policy| decode_node_launch_policy(policy, &format!("{field}.execution.defaults")))
        .transpose()?
        .unwrap_or_default();
    let overrides = policy
        .overrides
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            let field = format!("{field}.execution.overrides[{index}]");
            let target = decode_target!(
                entry.target,
                execution_pb::execution_override::Target,
                &field
            );
            let policy = decode_node_launch_policy(
                execution_pb::NodeLaunchPolicy {
                    pool: entry.pool,
                    resolution: entry.resolution,
                    code_transport: entry.code_transport,
                    placement: entry.placement,
                },
                &field,
            )?;
            Ok(with_target(Value::Object(policy), target))
        })
        .collect::<Result<Vec<_>, ApplicationError>>()?;
    Ok((defaults, overrides))
}

fn decode_node_launch_policy(
    policy: execution_pb::NodeLaunchPolicy,
    field: &str,
) -> Result<Map<String, Value>, ApplicationError> {
    let mut decoded = Map::new();
    if let Some(pool) = policy.pool {
        let scope = match execution_pb::ComputePoolScope::try_from(pool.scope) {
            Ok(execution_pb::ComputePoolScope::Personal) => "personal",
            Ok(execution_pb::ComputePoolScope::Lab) => "lab",
            _ => return Err(invalid_enum(&format!("{field}.pool.scope"))),
        };
        decoded.insert(
            "pool_ref".to_string(),
            serde_json::json!({"scope": scope, "name": pool.name}),
        );
    }
    if let Some(resolution) = policy.resolution {
        let mut value = Map::new();
        if let Some(mode) = resolution.mode {
            let mode = match execution_pb::ResolutionMode::try_from(mode) {
                Ok(execution_pb::ResolutionMode::Cache) => "cache",
                Ok(execution_pb::ResolutionMode::Execute) => "execute",
                Ok(execution_pb::ResolutionMode::Seed) => "seed",
                _ => return Err(invalid_enum(&format!("{field}.resolution.mode"))),
            };
            value.insert("mode".into(), mode.into());
        }
        if let Some(source) = resolution.source_run {
            use execution_pb::resolution_policy::SourceRun;
            let from_run = match source {
                SourceRun::SourceRunId(run_id) => Value::String(
                    parse_uuid(&run_id, &format!("{field}.resolution.source_run_id"))?.to_string(),
                ),
                SourceRun::ClearSourceRun(_) => Value::Null,
            };
            value.insert("from_run".into(), from_run);
        }
        if let Some(seeds) = resolution.artifacts {
            let mut artifacts = Map::new();
            for (index, seed) in seeds.entries.into_iter().enumerate() {
                let seed_field = format!("{field}.resolution.artifacts[{index}]");
                let output_name =
                    required_name(seed.output_name, &format!("{seed_field}.output_name"))?;
                let artifact_id =
                    parse_uuid(&seed.artifact_id, &format!("{seed_field}.artifact_id"))?;
                if artifacts
                    .insert(output_name.clone(), Value::String(artifact_id.to_string()))
                    .is_some()
                {
                    return Err(ApplicationError::known_invalid(
                        "duplicate_output_name",
                        format!("{seed_field}.output_name"),
                        format!("resolution artifacts contains duplicate output {output_name:?}"),
                    ));
                }
            }
            value.insert("artifacts".into(), Value::Object(artifacts));
        }
        decoded.insert("resolution_policy".into(), Value::Object(value));
    }
    if let Some(code) = policy.code_transport {
        let mut value = Map::new();
        if let Some(mode) = code.mode {
            let mode = execution_pb::CodeTransportMode::try_from(mode).map_err(|_| {
                ApplicationError::known_invalid(
                    "invalid_code_transport",
                    format!("{field}.code_transport.mode"),
                    "code_transport.mode is not a valid CodeTransportMode",
                )
            })?;
            match mode {
                execution_pb::CodeTransportMode::CodeBundle => {
                    value.insert("mode".into(), "code_bundle".into());
                }
                execution_pb::CodeTransportMode::Unspecified => {
                    return Err(ApplicationError::known_invalid(
                        "invalid_code_transport",
                        format!("{field}.code_transport.mode"),
                        "code_transport.mode must not be unspecified",
                    ));
                }
            }
        }
        decoded.insert("code_transport".into(), Value::Object(value));
    }
    if let Some(placement) = policy.placement {
        decoded.insert(
            "placement".to_string(),
            Value::Object(decode_placement(placement, field)?),
        );
    }
    athena_core_control::validate_policy_overlay(&Value::Object(decoded.clone()), field).map_err(
        |error| ApplicationError::known_invalid("invalid_launch_policy", field, error.to_string()),
    )?;
    Ok(decoded)
}

fn decode_placement(
    placement: execution_pb::PlacementPolicy,
    field: &str,
) -> Result<Map<String, Value>, ApplicationError> {
    let mut decoded = Map::new();
    for (name, value) in [
        ("priority", placement.priority),
        ("queue_timeout_s", placement.queue_timeout_seconds),
        ("system_retry_limit", placement.system_retry_limit),
        ("block_retry_limit", placement.block_retry_limit),
        (
            "runner_reconnect_grace_s",
            placement.runner_reconnect_grace_seconds,
        ),
    ] {
        if let Some(value) = value {
            decoded.insert(name.to_string(), Value::Number(Number::from(value)));
        }
    }
    use execution_pb::placement_policy::{
        BackendSelection, MaxExecutionSetting, UnschedulableSetting,
    };
    if let Some(setting) = placement.max_execution_setting {
        decoded.insert(
            "max_execution_s".into(),
            match setting {
                MaxExecutionSetting::MaxExecutionSeconds(value) => value.into(),
                MaxExecutionSetting::ClearMaxExecution(_) => Value::Null,
            },
        );
    }
    if let Some(setting) = placement.unschedulable_setting {
        decoded.insert(
            "unschedulable_timeout_s".into(),
            match setting {
                UnschedulableSetting::UnschedulableTimeoutSeconds(value) => value.into(),
                UnschedulableSetting::ClearUnschedulableTimeout(_) => Value::Null,
            },
        );
    }
    if let Some(BackendSelection::ClearBackends(_)) = &placement.backend_selection {
        decoded.insert("backends".into(), Value::Null);
    }
    if let Some(BackendSelection::Backends(backends)) = placement.backend_selection {
        if backends.backends.is_empty() {
            return Err(ApplicationError::known_invalid(
                "empty_backends",
                format!("{field}.placement.backends"),
                "placement.backends must contain at least one backend",
            ));
        }
        let mut seen = BTreeSet::new();
        let mut values = Vec::new();
        for (index, backend) in backends.backends.into_iter().enumerate() {
            let backend = match execution_pb::ExecutionBackend::try_from(backend) {
                Ok(execution_pb::ExecutionBackend::Process) => ExecutionBackend::Process,
                Ok(execution_pb::ExecutionBackend::Docker) => ExecutionBackend::Docker,
                Ok(execution_pb::ExecutionBackend::Kubernetes) => ExecutionBackend::Kubernetes,
                _ => {
                    return Err(invalid_enum(&format!(
                        "{field}.placement.backends[{index}]"
                    )))
                }
            };
            if seen.insert(backend) {
                values.push(Value::String(backend.as_str().to_owned()));
            }
        }
        decoded.insert("backends".to_string(), Value::Array(values));
    }
    Ok(decoded)
}

pub(crate) fn decode_gate(
    gate: run_pb::GateDefinition,
    field: &str,
) -> Result<Value, ApplicationError> {
    let name = gate.name;
    let predicate = gate.predicate.ok_or_else(|| {
        ApplicationError::known_invalid(
            "required",
            format!("{field}.predicate"),
            format!("{field}.predicate is required"),
        )
    })?;
    let predicate = decode_gate_predicate(predicate, &format!("{field}.predicate"))?;
    let actions = gate
        .actions
        .into_iter()
        .enumerate()
        .map(|(index, action)| decode_gate_action(action, &format!("{field}.actions[{index}]")))
        .collect::<Result<Vec<_>, _>>()?;
    let budget = match gate.budget {
        None => Value::Number(Number::from(1)),
        Some(budget) => match budget.budget.ok_or_else(|| {
            ApplicationError::known_invalid(
                "required",
                format!("{field}.budget"),
                format!("{field}.budget must select unlimited or remaining"),
            )
        })? {
            run_pb::gate_budget::Budget::Unlimited(_) => Value::Null,
            run_pb::gate_budget::Budget::Remaining(value) => Value::Number(Number::from(value)),
        },
    };
    let input_schema = match gate.input_schema_json {
        Some(raw) => {
            let parsed: Value = serde_json::from_str(&raw).map_err(|error| {
                ApplicationError::known_invalid(
                    "invalid_json",
                    format!("{field}.input_schema_json"),
                    format!("{field}.input_schema_json must be valid JSON: {error}"),
                )
            })?;
            Some(parsed)
        }
        None => None,
    };
    let mut encoded = serde_json::json!({
        "name": name,
        "description": gate.description,
        "predicate": predicate,
        "budget": budget,
        "actions": actions,
    });
    if let Some(schema) = input_schema {
        encoded["input_schema"] = schema;
    }
    Ok(encoded)
}

fn decode_gate_predicate(
    predicate: run_pb::GatePredicate,
    field: &str,
) -> Result<Value, ApplicationError> {
    use run_pb::gate_predicate::Predicate;

    match predicate.predicate.ok_or_else(|| {
        ApplicationError::known_invalid(
            "required",
            field,
            format!("{field} must select a predicate"),
        )
    })? {
        Predicate::AttemptStatus(predicate) => {
            let status = match predicate.status_match.ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    format!("{field}.attempt_status"),
                    "attempt_status must select status or any",
                )
            })? {
                run_pb::attempt_status_predicate::StatusMatch::Any(_) => "any",
                run_pb::attempt_status_predicate::StatusMatch::Status(status) => {
                    attempt_status_name(status)
                        .ok_or_else(|| invalid_enum(&format!("{field}.attempt_status.status")))?
                }
            };
            Ok(with_target(
                serde_json::json!({"type": "attempt_status", "status": status}),
                decode_target!(
                    predicate.target,
                    run_pb::attempt_status_predicate::Target,
                    field
                ),
            ))
        }
        Predicate::RunStatus(predicate) => {
            let status = match predicate.status_match.ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    format!("{field}.run_status"),
                    "run_status must select status or any",
                )
            })? {
                run_pb::run_status_predicate::StatusMatch::Any(_) => "any",
                run_pb::run_status_predicate::StatusMatch::Status(status) => {
                    run_status_name(status)
                        .ok_or_else(|| invalid_enum(&format!("{field}.run_status.status")))?
                }
            };
            Ok(serde_json::json!({"type": "run_status", "status": status}))
        }
        Predicate::MetricThreshold(predicate) => Ok(with_target(
            serde_json::json!({
                "type": "metric_threshold",
                "metric": predicate.metric_name,
                "op": comparison_name(predicate.operator)
                    .ok_or_else(|| invalid_enum(&format!("{field}.metric_threshold.operator")))?,
                "value": finite(predicate.threshold, field)?,
            }),
            decode_target!(
                predicate.target,
                run_pb::metric_threshold_predicate::Target,
                field
            ),
        )),
        Predicate::MetricWindow(predicate) => Ok(with_target(
            serde_json::json!({
                "type": "metric_window",
                "metric": predicate.metric_name,
                "window": predicate.window,
                "reducer": reducer_name(predicate.reducer)
                    .ok_or_else(|| invalid_enum(&format!("{field}.metric_window.reducer")))?,
                "op": comparison_name(predicate.operator)
                    .ok_or_else(|| invalid_enum(&format!("{field}.metric_window.operator")))?,
                "value": finite(predicate.threshold, field)?,
            }),
            decode_target!(
                predicate.target,
                run_pb::metric_window_predicate::Target,
                field
            ),
        )),
        Predicate::GateReference(predicate) => Ok(serde_json::json!({
            "type": "gate_ref",
            "gate_id": predicate.gate_id,
        })),
        Predicate::Compound(predicate) => {
            let operator = match run_pb::CompoundOperator::try_from(predicate.operator) {
                Ok(run_pb::CompoundOperator::And) => "and",
                Ok(run_pb::CompoundOperator::Or) => "or",
                _ => return Err(invalid_enum(&format!("{field}.compound.operator"))),
            };
            let predicates = predicate
                .predicates
                .into_iter()
                .enumerate()
                .map(|(index, predicate)| {
                    decode_gate_predicate(predicate, &format!("{field}.compound[{index}]"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(serde_json::json!({
                "type": "compound",
                "operator": operator,
                "predicates": predicates,
            }))
        }
        Predicate::Not(predicate) => {
            let predicate = predicate.predicate.ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    format!("{field}.not.predicate"),
                    "not predicate requires one child",
                )
            })?;
            Ok(serde_json::json!({
                "type": "not",
                "when": decode_gate_predicate(*predicate, &format!("{field}.not.predicate"))?,
            }))
        }
    }
}

fn with_run_targets(mut params: Value, runs: Option<run_pb::GateRunTargets>) -> Value {
    if let Some(runs) = runs {
        params
            .as_object_mut()
            .expect("gate params object")
            .insert("run_ids".into(), serde_json::json!(runs.run_ids));
    }
    params
}

fn decode_gate_action(action: run_pb::GateAction, field: &str) -> Result<Value, ApplicationError> {
    use run_pb::gate_action::Action;

    match action.action.ok_or_else(|| {
        ApplicationError::known_invalid("required", field, format!("{field} must select an action"))
    })? {
        Action::Start(action) => Ok(
            serde_json::json!({"action": "start", "action_params": with_run_targets(serde_json::json!({}), action.runs)}),
        ),
        Action::Resume(action) => Ok(
            serde_json::json!({"action": "resume", "action_params": with_run_targets(serde_json::json!({}), action.runs)}),
        ),
        Action::Pause(action) => Ok(
            serde_json::json!({"action": "pause", "action_params": with_run_targets(serde_json::json!({}), action.runs)}),
        ),
        Action::Hold(action) => Ok(serde_json::json!({
            "action": "hold",
            "action_params": with_run_targets(decode_target!(action.target, run_pb::hold_gate_action::Target, field), action.runs),
        })),
        Action::Kill(action) => {
            use run_pb::kill_gate_action::Target;
            let params = match action.target {
                Some(Target::Run(_)) => serde_json::json!({}),
                Some(Target::Node(node)) => serde_json::json!({"node": node}),
                Some(Target::Block(block)) => {
                    serde_json::json!({"block": {"repo_url": block.repo_url, "block_key": block.block_key}})
                }
                None => {
                    return Err(ApplicationError::known_invalid(
                        "required",
                        field,
                        "Kill must select the Run or a node target",
                    ))
                }
            };
            Ok(
                serde_json::json!({"action": "kill", "action_params": with_run_targets(params, action.runs)}),
            )
        }
        Action::Wake(action) => {
            let mut params = Map::new();
            params.insert("context".to_string(), Value::String(action.context));
            if let Some(mode) = action.approval_mode {
                params.insert(
                    "approval_mode".into(),
                    Value::String(
                        decode_agent_approval_mode(mode, &format!("{field}.wake.approval_mode"))?
                            .into(),
                    ),
                );
            }
            if let Some(authority) = action.authority {
                let decoded =
                    decode_agent_authority(authority, &format!("{field}.wake.authority"))?;
                params.insert(
                    "authority".to_string(),
                    serde_json::to_value(decoded).expect("AgentAuthority always serializes"),
                );
            }
            if let Some(selector) = action.model_selector {
                params.insert(
                    "model_selector".to_string(),
                    serde_json::json!({
                        "model_key": selector.model_key,
                        "connection": selector.connection_name,
                    }),
                );
            }
            if let Some(scope) = action.memory_namespaces {
                params.insert(
                    "memory_namespaces".to_string(),
                    serde_json::json!(scope.names),
                );
            }
            match action.target.ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    format!("{field}.wake.target"),
                    "wake action must select an agent target",
                )
            })? {
                run_pb::wake_gate_action::Target::AgentId(agent_id) => {
                    let agent_id = parse_uuid(&agent_id, &format!("{field}.wake.agent_id"))?;
                    params.insert("agent_id".to_string(), Value::String(agent_id.to_string()));
                }
                run_pb::wake_gate_action::Target::AgentMode(mode) => {
                    let mode = match run_pb::WakeAgentMode::try_from(mode) {
                        Ok(run_pb::WakeAgentMode::NewOnce) => "new_once",
                        Ok(run_pb::WakeAgentMode::NewEach) => "new_each",
                        _ => return Err(invalid_enum(&format!("{field}.wake.agent_mode"))),
                    };
                    params.insert("agent_mode".to_string(), Value::String(mode.to_string()));
                }
            }
            Ok(serde_json::json!({
                "action": "wake",
                "action_params": params,
            }))
        }
        Action::Webhook(action) => {
            let mut params = Map::new();
            params.insert("url".to_string(), Value::String(action.url));
            if let Some(secret_ref) = action.secret_ref {
                params.insert("secret_ref".to_string(), Value::String(secret_ref));
            }
            Ok(serde_json::json!({
                "action": "webhook",
                "action_params": params,
            }))
        }
    }
}

fn attempt_status_name(value: i32) -> Option<&'static str> {
    match execution_pb::AttemptStatus::try_from(value).ok()? {
        execution_pb::AttemptStatus::Pending => Some("pending"),
        execution_pb::AttemptStatus::PendingPlacement => Some("pending_placement"),
        execution_pb::AttemptStatus::ContextPending => Some("context_pending"),
        execution_pb::AttemptStatus::Dispatched => Some("dispatched"),
        execution_pb::AttemptStatus::Running => Some("running"),
        execution_pb::AttemptStatus::Killing => Some("killing"),
        execution_pb::AttemptStatus::Succeeded => Some("succeeded"),
        execution_pb::AttemptStatus::Failed => Some("failed"),
        execution_pb::AttemptStatus::Skipped => Some("skipped"),
        execution_pb::AttemptStatus::Killed => Some("killed"),
        execution_pb::AttemptStatus::Unspecified => None,
    }
}

fn run_status_name(value: i32) -> Option<&'static str> {
    match run_pb::RunStatus::try_from(value).ok()? {
        run_pb::RunStatus::Created => Some("created"),
        run_pb::RunStatus::Running => Some("running"),
        run_pb::RunStatus::Paused => Some("paused"),
        run_pb::RunStatus::Killing => Some("killing"),
        run_pb::RunStatus::Succeeded => Some("succeeded"),
        run_pb::RunStatus::Failed => Some("failed"),
        run_pb::RunStatus::Killed => Some("killed"),
        run_pb::RunStatus::Unspecified | run_pb::RunStatus::Preparing => None,
    }
}

fn comparison_name(value: i32) -> Option<&'static str> {
    match run_pb::MetricComparisonOperator::try_from(value).ok()? {
        run_pb::MetricComparisonOperator::LessThan => Some("<"),
        run_pb::MetricComparisonOperator::LessThanOrEqual => Some("<="),
        run_pb::MetricComparisonOperator::GreaterThan => Some(">"),
        run_pb::MetricComparisonOperator::GreaterThanOrEqual => Some(">="),
        run_pb::MetricComparisonOperator::Equal => Some("=="),
        run_pb::MetricComparisonOperator::NotEqual => Some("!="),
        run_pb::MetricComparisonOperator::Unspecified => None,
    }
}

fn reducer_name(value: i32) -> Option<&'static str> {
    match run_pb::MetricReducer::try_from(value).ok()? {
        run_pb::MetricReducer::Slope => Some("slope"),
        run_pb::MetricReducer::Mean => Some("mean"),
        run_pb::MetricReducer::Min => Some("min"),
        run_pb::MetricReducer::Max => Some("max"),
        run_pb::MetricReducer::StandardDeviation => Some("std"),
        run_pb::MetricReducer::Unspecified => None,
    }
}

fn finite(value: f64, field: &str) -> Result<f64, ApplicationError> {
    value.is_finite().then_some(value).ok_or_else(|| {
        ApplicationError::known_invalid(
            "non_finite_number",
            field,
            format!("{field} must contain a finite number"),
        )
    })
}

fn required_name(value: String, field: &str) -> Result<String, ApplicationError> {
    if value.is_empty() || value.trim() != value {
        return Err(ApplicationError::known_invalid(
            "invalid_name",
            field,
            format!("{field} must be non-empty and trimmed"),
        ));
    }
    Ok(value)
}

fn parse_uuid(value: &str, field: &str) -> Result<Uuid, ApplicationError> {
    let value = Uuid::parse_str(value).map_err(|_| {
        ApplicationError::known_invalid("invalid_uuid", field, format!("{field} must be a UUID"))
    })?;
    if value.is_nil() {
        return Err(ApplicationError::known_invalid(
            "invalid_uuid",
            field,
            format!("{field} must not be the nil UUID"),
        ));
    }
    Ok(value)
}

fn invalid_enum(field: &str) -> ApplicationError {
    ApplicationError::known_invalid(
        "invalid_enum",
        field,
        format!("{field} contains an unspecified or unknown enum value"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grpc_launch_accepts_typed_inline_inputs() {
        use athena_core_control::logical_value::{
            EncodedValue, EncodedValueBody, InlineBytes, LogicalValue,
        };

        let inputs = [
            LogicalValue::InlineBytes(InlineBytes {
                data: vec![0, 1, 2],
                media_type: None,
            }),
            LogicalValue::Encoded(EncodedValue {
                codec: "bytes".into(),
                body: EncodedValueBody::InlineBytes(vec![3, 4]),
                media_type: None,
                schema_uri: None,
            }),
        ];
        for (index, value) in inputs.into_iter().enumerate() {
            let decoded = decode_named_runtime_inputs(vec![execution_pb::NamedRuntimeInput {
                name: format!("input_{index}"),
                value: Some(execution_pb::RuntimeInput {
                    source: Some(execution_pb::runtime_input::Source::NewValue(
                        crate::workflow_contract::encode_logical_value(&value),
                    )),
                }),
            }])
            .unwrap();
            assert_eq!(
                decoded[&format!("input_{index}")],
                RuntimeInput::NewValue(value)
            );
        }
    }

    #[test]
    fn wake_approval_modes_cross_the_proto_boundary_without_losing_policy() {
        use athena_core_control::AgentApprovalMode;
        for mode in [
            AgentApprovalMode::Ask,
            AgentApprovalMode::Edits,
            AgentApprovalMode::Skip,
        ] {
            let action = run_pb::GateAction {
                action: Some(run_pb::gate_action::Action::Wake(run_pb::WakeGateAction {
                    context: "Inspect".into(),
                    target: Some(run_pb::wake_gate_action::Target::AgentMode(
                        run_pb::WakeAgentMode::NewEach as i32,
                    )),
                    approval_mode: Some(encode_agent_approval_mode(mode)),
                    authority: None,
                    model_selector: None,
                    memory_namespaces: None,
                })),
            };
            let value = decode_gate_action(action, "gate.actions[0]").unwrap();
            let actions = athena_core_control::normalize_gate_actions(&[value]).unwrap();
            assert_eq!(
                actions[0].to_value()["action_params"]["approval_mode"],
                mode.as_str()
            );
        }
        for value in [0, 99] {
            assert!(decode_agent_approval_mode(value, "approval_mode").is_err());
        }
    }

    #[test]
    fn wake_authority_crosses_the_proto_boundary() {
        use athena_core_control::{AgentAuthority, LabRole, LabRoleRef};
        let custom_role_id = Uuid::new_v4();
        for authority in [
            AgentAuthority::Owner,
            AgentAuthority::LabRole {
                role: LabRoleRef::BuiltIn {
                    role: LabRole::Viewer,
                },
            },
            AgentAuthority::LabRole {
                role: LabRoleRef::Custom {
                    role_id: custom_role_id,
                },
            },
        ] {
            let action = run_pb::GateAction {
                action: Some(run_pb::gate_action::Action::Wake(run_pb::WakeGateAction {
                    context: "Inspect".into(),
                    target: Some(run_pb::wake_gate_action::Target::AgentMode(
                        run_pb::WakeAgentMode::NewEach as i32,
                    )),
                    approval_mode: None,
                    authority: Some(encode_agent_authority(authority)),
                    model_selector: None,
                    memory_namespaces: None,
                })),
            };
            let value = decode_gate_action(action, "gate.actions[0]").unwrap();
            let actions = athena_core_control::normalize_gate_actions(&[value]).unwrap();
            assert_eq!(actions[0].wake_authority(), Some(authority));
        }
    }

    #[test]
    fn direct_proto_policy_inputs_obey_native_ranges() {
        for policy in [
            execution_pb::PlacementPolicy { priority: Some(101), ..Default::default() },
            execution_pb::PlacementPolicy { queue_timeout_seconds: Some(0), ..Default::default() },
            execution_pb::PlacementPolicy { queue_timeout_seconds: Some(u32::MAX), ..Default::default() },
            execution_pb::PlacementPolicy { system_retry_limit: Some(101), ..Default::default() },
            execution_pb::PlacementPolicy { runner_reconnect_grace_seconds: Some(86401), ..Default::default() },
            execution_pb::PlacementPolicy {
                max_execution_setting: Some(execution_pb::placement_policy::MaxExecutionSetting::MaxExecutionSeconds(u32::MAX)),
                ..Default::default()
            },
            execution_pb::PlacementPolicy {
                unschedulable_setting: Some(execution_pb::placement_policy::UnschedulableSetting::UnschedulableTimeoutSeconds(u32::MAX)),
                ..Default::default()
            },
        ] {
            assert!(decode_node_launch_policy(execution_pb::NodeLaunchPolicy {
                placement: Some(policy), ..Default::default()
            }, "policy").is_err());
        }
    }

    #[test]
    fn profile_projection_round_trip_keeps_sparse_fields_and_null_clears() {
        let document = serde_json::json!({
            "config": {"overrides": []}, "gate_policy": {"gates": []},
            "execution": {
                "defaults": {"placement": {"queue_timeout_s": 120}},
                "overrides": [
                    {"block":{"repo_url":"example.test/repo", "block_key":"eval.py:run"}, "pool_ref":{"scope":"lab", "name":"eval"}},
                    {"node": "train",
                    "placement": {"priority": 7, "backends": null, "max_execution_s": null, "unschedulable_timeout_s": null},
                    "resolution_policy": {"from_run": null, "artifacts": {}},
                    "code_transport": {}
                }]
            }
        });
        let wire = super::super::wire_profile::encode_profile_spec(&document).unwrap();
        let decoded = decode_profile_spec(wire, "profile").unwrap();
        assert_eq!(Value::Object(decoded), document);
    }

    #[test]
    fn retired_policy_fields_are_rejected() {
        for document in [
            serde_json::json!({"execution":{"defaults":{"worker_reuse_policy":{"mode":"single_use"}}}}),
            serde_json::json!({"execution":{"overrides":[{"node":"train","worker_reuse_policy":{"mode":"reuse_if_supported"}}]}}),
            serde_json::json!({"config":{"nodes":{"train":{"epochs":2}}}}),
            serde_json::json!({"execution":{"blocks":[{"node":"train","placement":{"priority":7}}]}}),
        ] {
            assert!(super::super::wire_profile::encode_profile_spec(&document).is_err());
        }
        for json_profile in [
            serde_json::json!({"revision": 2}),
            serde_json::json!({"execution": {"revision": 3}}),
            serde_json::json!({"nodeConfig": {"train": {"epochs": 2}}}),
        ] {
            let err = decode_profile_json(&json_profile)
                .expect_err("retired JSON profile field must fail decoding");
            assert_eq!(err.failure.code, "invalid_profile");
        }
        let decoded = decode_profile_json(&serde_json::json!({
            "execution": {
                "defaults": {"placement": {"priority": 3}}
            }
        }))
        .expect("canonical profile without revision decodes");
        assert_eq!(
            decoded["execution"]["defaults"]["placement"]["priority"],
            serde_json::json!(3)
        );
    }

    #[test]
    fn arbitrary_size_integer_round_trips_without_numeric_coercion() {
        for decimal in [
            "100000000000000000000000000000000000000000000000000000000000000000123",
            "-100000000000000000000000000000000000000000000000000000000000000000456",
        ] {
            let decoded = decode_value(
                value_pb::Value {
                    kind: Some(value_pb::value::Kind::IntegerDecimal(decimal.to_string())),
                },
                "value",
            )
            .expect("integer decodes");
            assert_eq!(decoded.to_string(), decimal);
            let number = decoded.as_number().expect("decoded number");
            assert_eq!(
                encode_json_number(number).expect("integer encodes"),
                value_pb::value::Kind::IntegerDecimal(decimal.to_string())
            );
        }
    }

    #[test]
    fn noncanonical_integer_decimal_is_rejected() {
        for decimal in ["", "+1", "-0", "00", "01", "-01", "1.0", "1e3"] {
            let error = decode_value(
                value_pb::Value {
                    kind: Some(value_pb::value::Kind::IntegerDecimal(decimal.to_string())),
                },
                "value",
            )
            .expect_err("noncanonical integer must fail");
            assert_eq!(error.failure.code, "noncanonical_integer");
        }
    }

    #[test]
    fn protobuf_timestamps_are_truncated_to_microseconds() {
        let value = DateTime::parse_from_rfc3339("2026-07-29T12:34:56.123456789Z")
            .expect("timestamp")
            .to_utc();
        let encoded = timestamp(value);
        assert_eq!(encoded.nanos, 123_456_000);
    }
}
