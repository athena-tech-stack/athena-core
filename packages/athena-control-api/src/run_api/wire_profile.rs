//! Projection of validated native Run Profile documents into canonical Proto.

use athena_proto::{
    execution::v1 as execution_pb, run::v1 as run_pb, value::v1 as value_pb,
    workflow::v1 as workflow_pb,
};
use serde_json::{Map, Value};

use super::wire::encode_json_number;
use super::ApplicationError;

macro_rules! encode_target {
    ($value:expr, $kind:path, $field:expr) => {{
        use $kind as Target;
        let mut fields = $value.clone();
        let target = athena_core_control::node_target::NodeTarget::take_from(&mut fields)
            .map_err(|message| projection_error(format!("{}: {message}", $field)))?;
        Some(match target {
            athena_core_control::node_target::NodeTarget::Node(pattern) => {
                Target::Node(pattern.as_str().to_string())
            }
            athena_core_control::node_target::NodeTarget::Block(block) => {
                Target::Block(workflow_pb::BlockRef {
                    repo_url: block.repo_url,
                    block_key: block.block_key,
                })
            }
        })
    }};
}

pub(crate) fn encode_profile_spec(
    document: &Value,
) -> Result<run_pb::RunProfileSpec, ApplicationError> {
    let document = super::application::launch::profiles::normalize_document(document)
        .map_err(projection_error)?;
    let document = object(&document, "RunProfile.document")?;
    let config_overrides = document
        .get("config")
        .and_then(|v| v.get("overrides"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|entry| {
            let entry = object(entry, "RunProfile.config.overrides")?;
            Ok(run_pb::ConfigOverride {
                target: encode_target!(
                    entry,
                    run_pb::config_override::Target,
                    "RunProfile.config.overrides"
                ),
                values: Some(encode_value(
                    entry
                        .get("values")
                        .ok_or_else(|| projection_error("config override has no values"))?,
                )?),
            })
        })
        .collect::<Result<Vec<_>, ApplicationError>>()?;
    let execution = document
        .get("execution")
        .and_then(Value::as_object)
        .map(encode_workflow_launch_policy)
        .transpose()?;
    let gates = document
        .get("gate_policy")
        .and_then(|v| v.get("gates"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, gate)| encode_gate(gate, &format!("RunProfile.gates[{index}]")))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(run_pb::RunProfileSpec {
        config_overrides,
        execution,
        gate_policy: Some(run_pb::GatePolicy { gates }),
    })
}

pub fn encode_value(value: &Value) -> Result<value_pb::Value, ApplicationError> {
    use value_pb::value::Kind;

    let kind = match value {
        Value::Null => Kind::NullValue(value_pb::NullValue {}),
        Value::Bool(value) => Kind::BoolValue(*value),
        Value::String(value) => Kind::StringValue(value.clone()),
        Value::Number(value) => encode_json_number(value)?,
        Value::Array(values) => Kind::ListValue(value_pb::ListValue {
            items: values
                .iter()
                .map(encode_value)
                .collect::<Result<Vec<_>, _>>()?,
        }),
        Value::Object(object) => Kind::ObjectValue(value_pb::ObjectValue {
            fields: object
                .iter()
                .map(|(name, value)| {
                    Ok(value_pb::ObjectField {
                        name: name.clone(),
                        value: Some(encode_value(value)?),
                    })
                })
                .collect::<Result<Vec<_>, ApplicationError>>()?,
        }),
    };
    Ok(value_pb::Value { kind: Some(kind) })
}

pub(crate) fn encode_workflow_launch_policy(
    execution: &Map<String, Value>,
) -> Result<execution_pb::WorkflowLaunchPolicy, ApplicationError> {
    let defaults = execution
        .get("defaults")
        .and_then(Value::as_object)
        .map(encode_node_launch_policy)
        .transpose()?;
    let overrides = execution
        .get("overrides")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|entry| {
            let entry = object(entry, "RunProfile.execution.overrides")?;
            let policy = encode_node_launch_policy(entry)?;
            Ok(execution_pb::ExecutionOverride {
                target: encode_target!(
                    entry,
                    execution_pb::execution_override::Target,
                    "RunProfile.execution.overrides"
                ),
                pool: policy.pool,
                resolution: policy.resolution,
                code_transport: policy.code_transport,
                placement: policy.placement,
            })
        })
        .collect::<Result<Vec<_>, ApplicationError>>()?;
    Ok(execution_pb::WorkflowLaunchPolicy {
        defaults,
        overrides,
    })
}

pub(crate) fn encode_node_launch_policy(
    policy: &Map<String, Value>,
) -> Result<execution_pb::NodeLaunchPolicy, ApplicationError> {
    let component = |name: &str| policy.get(name).filter(|value| !value.is_null());
    let pool = component("pool_ref")
        .map(|value| {
            let pool = object(value, "RunProfile.execution.pool_ref")?;
            let scope = match string(pool, "scope", "RunProfile.execution.pool_ref")? {
                "personal" => execution_pb::ComputePoolScope::Personal,
                "lab" => execution_pb::ComputePoolScope::Lab,
                value => {
                    return Err(projection_error(format!(
                        "stored Run Profile has invalid pool scope {value:?}"
                    )))
                }
            };
            Ok(execution_pb::ComputePoolRef {
                scope: scope as i32,
                name: string(pool, "name", "RunProfile.execution.pool_ref")?.to_string(),
            })
        })
        .transpose()?;
    let resolution = component("resolution_policy")
        .map(|value| encode_resolution(object(value, "RunProfile.execution.resolution_policy")?))
        .transpose()?;
    let code_transport = component("code_transport")
        .map(|value| {
            let policy = object(value, "RunProfile.execution.code_transport")?;
            let mode = policy
                .get("mode")
                .map(|value| match value.as_str() {
                    Some("code_bundle") => Ok(execution_pb::CodeTransportMode::CodeBundle as i32),
                    _ => Err(projection_error(
                        "stored Run Profile has invalid code transport",
                    )),
                })
                .transpose()?;
            Ok::<_, ApplicationError>(execution_pb::CodeTransportPolicy { mode })
        })
        .transpose()?;
    let placement = component("placement")
        .map(|value| encode_placement(object(value, "RunProfile.execution.placement")?))
        .transpose()?;
    Ok(execution_pb::NodeLaunchPolicy {
        pool,
        resolution,
        code_transport,
        placement,
    })
}

fn encode_resolution(
    resolution: &Map<String, Value>,
) -> Result<execution_pb::ResolutionPolicy, ApplicationError> {
    use execution_pb::resolution_policy::SourceRun;
    let mode = resolution
        .get("mode")
        .map(|value| match value.as_str() {
            Some("cache") => Ok(execution_pb::ResolutionMode::Cache as i32),
            Some("execute") => Ok(execution_pb::ResolutionMode::Execute as i32),
            Some("seed") => Ok(execution_pb::ResolutionMode::Seed as i32),
            _ => Err(projection_error(
                "stored Run Profile has invalid resolution mode",
            )),
        })
        .transpose()?;
    let source_run = resolution
        .get("from_run")
        .map(|value| match value {
            Value::Null => Ok(SourceRun::ClearSourceRun(value_pb::NullValue {})),
            Value::String(value) => Ok(SourceRun::SourceRunId(value.clone())),
            _ => Err(projection_error("stored Run Profile has invalid from_run")),
        })
        .transpose()?;
    let artifacts = resolution
        .get("artifacts")
        .map(|value| {
            let entries = object(value, "RunProfile.resolution.artifacts")?
                .iter()
                .map(|(name, id)| {
                    Ok(execution_pb::NamedArtifactSeed {
                        output_name: name.clone(),
                        artifact_id: id
                            .as_str()
                            .ok_or_else(|| {
                                projection_error("stored Run Profile artifact seed is not a string")
                            })?
                            .to_string(),
                    })
                })
                .collect::<Result<Vec<_>, ApplicationError>>()?;
            Ok::<_, ApplicationError>(execution_pb::ArtifactSeeds { entries })
        })
        .transpose()?;
    Ok(execution_pb::ResolutionPolicy {
        mode,
        source_run,
        artifacts,
    })
}

fn encode_placement(
    placement: &Map<String, Value>,
) -> Result<execution_pb::PlacementPolicy, ApplicationError> {
    use execution_pb::placement_policy::{
        BackendSelection, MaxExecutionSetting, UnschedulableSetting,
    };
    let backend_selection = placement
        .get("backends")
        .map(|value| -> Result<_, ApplicationError> {
            if value.is_null() {
                return Ok(BackendSelection::ClearBackends(value_pb::NullValue {}));
            }
            let values = value.as_array().ok_or_else(|| {
                projection_error("stored Run Profile placement backends is not a list")
            })?;
            let backends = values
                .iter()
                .map(|value| match value.as_str() {
                    Some("process") => Ok(execution_pb::ExecutionBackend::Process as i32),
                    Some("docker") => Ok(execution_pb::ExecutionBackend::Docker as i32),
                    Some("kubernetes") => Ok(execution_pb::ExecutionBackend::Kubernetes as i32),
                    _ => Err(projection_error("stored Run Profile has invalid backend")),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(BackendSelection::Backends(
                execution_pb::BackendPreference { backends },
            ))
        })
        .transpose()?;
    let max_execution_setting = match placement.get("max_execution_s") {
        Some(Value::Null) => Some(MaxExecutionSetting::ClearMaxExecution(
            value_pb::NullValue {},
        )),
        _ => optional_u32(placement, "max_execution_s")?
            .map(MaxExecutionSetting::MaxExecutionSeconds),
    };
    let unschedulable_setting = match placement.get("unschedulable_timeout_s") {
        Some(Value::Null) => Some(UnschedulableSetting::ClearUnschedulableTimeout(
            value_pb::NullValue {},
        )),
        _ => optional_u32(placement, "unschedulable_timeout_s")?
            .map(UnschedulableSetting::UnschedulableTimeoutSeconds),
    };
    Ok(execution_pb::PlacementPolicy {
        priority: optional_u32(placement, "priority")?,
        queue_timeout_seconds: optional_u32(placement, "queue_timeout_s")?,
        system_retry_limit: optional_u32(placement, "system_retry_limit")?,
        block_retry_limit: optional_u32(placement, "block_retry_limit")?,
        runner_reconnect_grace_seconds: optional_u32(placement, "runner_reconnect_grace_s")?,
        backend_selection,
        max_execution_setting,
        unschedulable_setting,
    })
}

fn encode_gate(gate: &Value, field: &str) -> Result<run_pb::GateDefinition, ApplicationError> {
    let gate = object(gate, field)?;
    let budget = match gate.get("budget") {
        None => None,
        Some(Value::Null) => Some(run_pb::GateBudget {
            budget: Some(run_pb::gate_budget::Budget::Unlimited(
                run_pb::UnlimitedGateBudget {},
            )),
        }),
        Some(value) => Some(run_pb::GateBudget {
            budget: Some(run_pb::gate_budget::Budget::Remaining(
                value
                    .as_u64()
                    .ok_or_else(|| projection_error("stored gate has invalid budget"))?,
            )),
        }),
    };
    let predicate = gate
        .get("predicate")
        .ok_or_else(|| projection_error("stored gate has no predicate"))?;
    let actions = gate
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| projection_error("stored gate has no action list"))?
        .iter()
        .enumerate()
        .map(|(index, action)| encode_gate_action(action, &format!("{field}.actions[{index}]")))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(run_pb::GateDefinition {
        name: string(gate, "name", field)?.to_string(),
        description: optional_string(gate, "description"),
        predicate: Some(encode_gate_predicate(
            predicate,
            &format!("{field}.predicate"),
        )?),
        actions,
        budget,
        input_schema_json: gate
            .get("input_schema")
            .filter(|value| !value.is_null())
            .map(|schema| serde_json::to_string(schema))
            .transpose()
            .map_err(|error| projection_error(format!("{field}.input_schema: {error}")))?,
    })
}

pub(super) fn encode_gate_run_targets(ids: Option<Vec<String>>) -> Option<run_pb::GateRunTargets> {
    ids.map(|run_ids| run_pb::GateRunTargets { run_ids })
}

pub(crate) fn encode_gate_action(
    action: &Value,
    field: &str,
) -> Result<run_pb::GateAction, ApplicationError> {
    let action = object(action, field)?;
    let params = action
        .get("action_params")
        .and_then(Value::as_object)
        .ok_or_else(|| projection_error(format!("{field} has no action_params")))?;
    let run_ids = params
        .get("run_ids")
        .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
        .transpose()
        .map_err(|error| projection_error(format!("{field}.run_ids: {error}")))?;
    let runs = encode_gate_run_targets(run_ids);
    let action = match string(action, "action", field)? {
        "start" => run_pb::gate_action::Action::Start(run_pb::StartGateAction { runs }),
        "resume" => run_pb::gate_action::Action::Resume(run_pb::ResumeGateAction { runs }),
        "pause" => run_pb::gate_action::Action::Pause(run_pb::PauseGateAction { runs }),
        "hold" => run_pb::gate_action::Action::Hold(run_pb::HoldGateAction {
            runs,
            target: encode_target!(params, run_pb::hold_gate_action::Target, field),
        }),
        "kill" => run_pb::gate_action::Action::Kill(run_pb::KillGateAction {
            runs,
            target: if !params.contains_key("node") && !params.contains_key("block") {
                Some(run_pb::kill_gate_action::Target::Run(run_pb::KillRun {}))
            } else {
                encode_target!(params, run_pb::kill_gate_action::Target, field)
            },
        }),
        "wake" => {
            let target = if let Some(agent_id) = optional_string(params, "agent_id") {
                run_pb::wake_gate_action::Target::AgentId(agent_id)
            } else {
                let mode = match string(params, "agent_mode", field)? {
                    "new_once" => run_pb::WakeAgentMode::NewOnce,
                    "new_each" => run_pb::WakeAgentMode::NewEach,
                    "exact" => run_pb::WakeAgentMode::Exact,
                    value => {
                        return Err(projection_error(format!(
                            "stored wake action has invalid mode {value:?}"
                        )))
                    }
                };
                run_pb::wake_gate_action::Target::AgentMode(mode as i32)
            };
            run_pb::gate_action::Action::Wake(run_pb::WakeGateAction {
                context: string(params, "context", field)?.to_string(),
                target: Some(target),
                approval_mode: params
                    .get("approval_mode")
                    .map(|value| {
                        serde_json::from_value::<athena_core_control::AgentApprovalMode>(
                            value.clone(),
                        )
                        .map(super::wire::encode_agent_approval_mode)
                        .map_err(|error| {
                            projection_error(format!("{field}.approval_mode: {error}"))
                        })
                    })
                    .transpose()?,
                authority: params
                    .get("authority")
                    .map(|value| {
                        serde_json::from_value::<athena_core_control::AgentAuthority>(value.clone())
                            .map(super::wire::encode_agent_authority)
                            .map_err(|error| {
                                projection_error(format!("{field}.authority: {error}"))
                            })
                    })
                    .transpose()?,
                model_selector: params
                    .get("model_selector")
                    .map(|selector| {
                        let selector = object(selector, &format!("{field}.model_selector"))?;
                        Ok::<_, ApplicationError>(run_pb::WakeModelSelector {
                            model_key: string(selector, "model_key", field)?.to_string(),
                            connection_name: optional_string(selector, "connection"),
                        })
                    })
                    .transpose()?,
                memory_namespaces: params
                    .get("memory_namespaces")
                    .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
                    .transpose()
                    .map_err(|error| {
                        projection_error(format!("{field}.memory_namespaces: {error}"))
                    })?
                    .map(|names| athena_proto::common::v1::MemoryNamespaces { names }),
            })
        }
        "webhook" => run_pb::gate_action::Action::Webhook(run_pb::WebhookGateAction {
            url: string(params, "url", field)?.to_string(),
            secret_ref: optional_string(params, "secret_ref"),
        }),
        value => {
            return Err(projection_error(format!(
                "stored gate has invalid action {value:?}"
            )))
        }
    };
    Ok(run_pb::GateAction {
        action: Some(action),
    })
}

pub(crate) fn encode_gate_predicate(
    predicate: &Value,
    field: &str,
) -> Result<run_pb::GatePredicate, ApplicationError> {
    let predicate = object(predicate, field)?;
    let predicate = match string(predicate, "type", field)? {
        "attempt_status" => {
            let status_match = match string(predicate, "status", field)? {
                "any" => run_pb::attempt_status_predicate::StatusMatch::Any(run_pb::AnyStatus {}),
                status => run_pb::attempt_status_predicate::StatusMatch::Status(attempt_status(
                    status,
                )?
                    as i32),
            };
            run_pb::gate_predicate::Predicate::AttemptStatus(run_pb::AttemptStatusPredicate {
                status_match: Some(status_match),
                target: encode_target!(predicate, run_pb::attempt_status_predicate::Target, field),
            })
        }
        "run_status" => {
            let status_match = match string(predicate, "status", field)? {
                "any" => run_pb::run_status_predicate::StatusMatch::Any(run_pb::AnyStatus {}),
                status => {
                    run_pb::run_status_predicate::StatusMatch::Status(run_status(status)? as i32)
                }
            };
            run_pb::gate_predicate::Predicate::RunStatus(run_pb::RunStatusPredicate {
                status_match: Some(status_match),
            })
        }
        "metric_threshold" => {
            run_pb::gate_predicate::Predicate::MetricThreshold(run_pb::MetricThresholdPredicate {
                metric_name: string(predicate, "metric", field)?.to_string(),
                operator: comparison_operator(string(predicate, "op", field)?)? as i32,
                threshold: finite_number(predicate, "value", field)?,
                target: encode_target!(
                    predicate,
                    run_pb::metric_threshold_predicate::Target,
                    field
                ),
            })
        }
        "metric_window" => {
            run_pb::gate_predicate::Predicate::MetricWindow(run_pb::MetricWindowPredicate {
                metric_name: string(predicate, "metric", field)?.to_string(),
                window: u32::try_from(
                    predicate
                        .get("window")
                        .and_then(Value::as_u64)
                        .ok_or_else(|| projection_error("stored metric window is invalid"))?,
                )
                .map_err(|_| projection_error("stored metric window exceeds u32"))?,
                reducer: metric_reducer(string(predicate, "reducer", field)?)? as i32,
                operator: comparison_operator(string(predicate, "op", field)?)? as i32,
                threshold: finite_number(predicate, "value", field)?,
                target: encode_target!(predicate, run_pb::metric_window_predicate::Target, field),
            })
        }
        "gate_ref" => {
            run_pb::gate_predicate::Predicate::GateReference(run_pb::GateReferencePredicate {
                gate_id: string(predicate, "gate_id", field)?.to_string(),
            })
        }
        "compound" => {
            let operator = match string(predicate, "operator", field)? {
                "and" => run_pb::CompoundOperator::And,
                "or" => run_pb::CompoundOperator::Or,
                value => {
                    return Err(projection_error(format!(
                        "stored compound predicate has invalid operator {value:?}"
                    )))
                }
            };
            let predicates = predicate
                .get("predicates")
                .and_then(Value::as_array)
                .ok_or_else(|| projection_error("stored compound predicate has no children"))?
                .iter()
                .enumerate()
                .map(|(index, child)| {
                    encode_gate_predicate(child, &format!("{field}.predicates[{index}]"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            run_pb::gate_predicate::Predicate::Compound(run_pb::CompoundPredicate {
                operator: operator as i32,
                predicates,
            })
        }
        "not" => {
            let child = predicate
                .get("when")
                .ok_or_else(|| projection_error("stored not predicate has no child"))?;
            run_pb::gate_predicate::Predicate::Not(Box::new(run_pb::NotPredicate {
                predicate: Some(Box::new(encode_gate_predicate(
                    child,
                    &format!("{field}.when"),
                )?)),
            }))
        }
        value => {
            return Err(projection_error(format!(
                "stored gate has invalid predicate {value:?}"
            )))
        }
    };
    Ok(run_pb::GatePredicate {
        predicate: Some(predicate),
    })
}

fn attempt_status(value: &str) -> Result<execution_pb::AttemptStatus, ApplicationError> {
    match value {
        "pending" => Ok(execution_pb::AttemptStatus::Pending),
        "pending_placement" => Ok(execution_pb::AttemptStatus::PendingPlacement),
        "context_pending" => Ok(execution_pb::AttemptStatus::ContextPending),
        "dispatched" => Ok(execution_pb::AttemptStatus::Dispatched),
        "running" => Ok(execution_pb::AttemptStatus::Running),
        "killing" => Ok(execution_pb::AttemptStatus::Killing),
        "succeeded" => Ok(execution_pb::AttemptStatus::Succeeded),
        "failed" => Ok(execution_pb::AttemptStatus::Failed),
        "skipped" => Ok(execution_pb::AttemptStatus::Skipped),
        "killed" => Ok(execution_pb::AttemptStatus::Killed),
        value => Err(projection_error(format!(
            "stored gate has invalid attempt status {value:?}"
        ))),
    }
}

fn run_status(value: &str) -> Result<run_pb::RunStatus, ApplicationError> {
    match value {
        "created" => Ok(run_pb::RunStatus::Created),
        "running" => Ok(run_pb::RunStatus::Running),
        "paused" => Ok(run_pb::RunStatus::Paused),
        "killing" => Ok(run_pb::RunStatus::Killing),
        "succeeded" => Ok(run_pb::RunStatus::Succeeded),
        "failed" => Ok(run_pb::RunStatus::Failed),
        "killed" => Ok(run_pb::RunStatus::Killed),
        value => Err(projection_error(format!(
            "stored gate has invalid Run status {value:?}"
        ))),
    }
}

fn comparison_operator(value: &str) -> Result<run_pb::MetricComparisonOperator, ApplicationError> {
    match value {
        "<" => Ok(run_pb::MetricComparisonOperator::LessThan),
        "<=" => Ok(run_pb::MetricComparisonOperator::LessThanOrEqual),
        ">" => Ok(run_pb::MetricComparisonOperator::GreaterThan),
        ">=" => Ok(run_pb::MetricComparisonOperator::GreaterThanOrEqual),
        "==" => Ok(run_pb::MetricComparisonOperator::Equal),
        "!=" => Ok(run_pb::MetricComparisonOperator::NotEqual),
        value => Err(projection_error(format!(
            "stored gate has invalid comparison {value:?}"
        ))),
    }
}

fn metric_reducer(value: &str) -> Result<run_pb::MetricReducer, ApplicationError> {
    match value {
        "slope" => Ok(run_pb::MetricReducer::Slope),
        "mean" => Ok(run_pb::MetricReducer::Mean),
        "min" => Ok(run_pb::MetricReducer::Min),
        "max" => Ok(run_pb::MetricReducer::Max),
        "std" => Ok(run_pb::MetricReducer::StandardDeviation),
        value => Err(projection_error(format!(
            "stored gate has invalid reducer {value:?}"
        ))),
    }
}

fn object<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, ApplicationError> {
    value
        .as_object()
        .ok_or_else(|| projection_error(format!("{field} is not an object")))
}

fn string<'a>(
    object: &'a Map<String, Value>,
    name: &str,
    field: &str,
) -> Result<&'a str, ApplicationError> {
    object
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| projection_error(format!("{field}.{name} is not a string")))
}

fn optional_string(object: &Map<String, Value>, name: &str) -> Option<String> {
    object.get(name).and_then(Value::as_str).map(str::to_string)
}

fn optional_u32(object: &Map<String, Value>, name: &str) -> Result<Option<u32>, ApplicationError> {
    object
        .get(name)
        .filter(|value| !value.is_null())
        .map(|value| {
            value
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| projection_error(format!("stored {name} does not fit u32")))
        })
        .transpose()
}

fn finite_number(
    object: &Map<String, Value>,
    name: &str,
    field: &str,
) -> Result<f64, ApplicationError> {
    object
        .get(name)
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .ok_or_else(|| projection_error(format!("{field}.{name} is not a finite number")))
}

fn projection_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_internal(format!("Run Profile projection failed: {}", message.into()))
}
