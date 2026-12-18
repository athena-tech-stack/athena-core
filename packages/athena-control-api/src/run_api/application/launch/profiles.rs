//! Lab-owned reusable launch configuration. Profiles are intentionally
//! independent from workflows and runs; a launch resolves one document into
//! the immutable compiled-plan snapshot.

use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use athena_core_control_service::store::run_profiles::get_run_profile;
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResolvedRunProfile {
    /// Sanitized document safe for lab-visible launch snapshots.
    pub document: Value,
    /// The admission selection that produced `document`.
    pub selection_mode: RunProfileSelectionMode,
    /// Private routing facts removed from `document` before compilation.
    pub wake_targets: Vec<RunProfileWakeTarget>,
    pub config_overrides: Option<Value>,
    pub launch_policy: Option<Value>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunProfileSelectionMode {
    Default,
    None,
    Saved,
    Inline,
}

impl RunProfileSelectionMode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::None => "none",
            Self::Saved => "saved",
            Self::Inline => "inline",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunProfileWakeTarget {
    pub gate_index: usize,
    pub action_index: usize,
    pub mode: RunProfileWakeTargetMode,
    pub transcript_id: Option<Uuid>,
    pub model_selector: Option<athena_core_control::WakeModelSelector>,
    /// Optional explicit authority ceiling for lazy wakes, validated at admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority: Option<athena_core_control::AgentAuthority>,
    /// Exact route resolved only at session-backed Run admission.
    pub model_route_id: Option<Uuid>,
}

pub(crate) fn lazy_wake_authorities(
    wake_targets: &[RunProfileWakeTarget],
) -> Vec<athena_core_control::AgentAuthority> {
    wake_targets
        .iter()
        .filter(|target| {
            matches!(
                target.mode,
                RunProfileWakeTargetMode::NewOnce | RunProfileWakeTargetMode::NewEach
            )
        })
        .filter_map(|target| target.authority)
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunProfileWakeTargetMode {
    Exact,
    NewOnce,
    NewEach,
}

impl RunProfileWakeTargetMode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::NewOnce => "new_once",
            Self::NewEach => "new_each",
        }
    }
}

pub(crate) fn project_run_profile_wake_modes(
    document: &mut Value,
    wake_targets: &[RunProfileWakeTarget],
) -> Result<(), String> {
    for target in wake_targets {
        let params = document
            .pointer_mut(&format!(
                "/gate_policy/gates/{}/actions/{}/action_params",
                target.gate_index, target.action_index
            ))
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                format!(
                    "wake target references missing gate {} action {}",
                    target.gate_index, target.action_index
                )
            })?;
        params.insert(
            "agent_mode".to_string(),
            Value::String(target.mode.as_str().to_string()),
        );
    }
    Ok(())
}

use super::RunProfileSelection;

pub(crate) fn request_selection(value: Option<&Value>) -> Result<RunProfileSelection, String> {
    match value {
        None => Ok(RunProfileSelection::Default),
        Some(Value::Null) => Ok(RunProfileSelection::None),
        Some(value @ Value::Object(_)) => selection_document(value),
        Some(_) => Err("run_profile must be an object or null".to_string()),
    }
}

pub(crate) fn normalized_name(raw: &str) -> Result<String, String> {
    let name = raw.trim();
    if name.is_empty() {
        return Err("run profile name is required".to_string());
    }
    if name.chars().count() > 255 {
        return Err("run profile name must be at most 255 characters".to_string());
    }
    Ok(name.to_string())
}

fn object<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, String> {
    value
        .as_object()
        .ok_or_else(|| format!("{field} must be an object"))
}

fn only_fields(object: &Map<String, Value>, field: &str, allowed: &[&str]) -> Result<(), String> {
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(format!("{field} contains unknown field '{key}'"));
    }
    Ok(())
}

fn normalized_gate_policy(value: Option<&Value>) -> Result<Value, String> {
    let Some(value) = value else {
        return Ok(json!({ "gates": [] }));
    };
    let policy = object(value, "run_profile.document.gate_policy")?;
    only_fields(policy, "run_profile.document.gate_policy", &["gates"])?;
    let gates = match policy.get("gates") {
        None => Vec::new(),
        Some(Value::Array(gates)) => gates.clone(),
        Some(_) => {
            return Err("run_profile.document.gate_policy.gates must be an array".to_string())
        }
    };
    let mut names = BTreeSet::new();
    let normalized = gates
        .into_iter()
        .enumerate()
        .map(|(gate_index, gate)| {
            let context = format!("run_profile.document.gate_policy.gates[{gate_index}]");
            let gate = object(&gate, &context)?;
            only_fields(
                gate,
                &context,
                &[
                    "name",
                    "description",
                    "predicate",
                    "budget",
                    "actions",
                    "input_schema",
                ],
            )?;
            let name = gate
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .ok_or_else(|| format!("{context}.name is required"))?
                .to_string();
            if !names.insert(name.clone()) {
                return Err(format!(
                    "run_profile.document.gate_policy contains duplicate gate name '{name}'"
                ));
            }
            let description = match gate.get("description") {
                None | Some(Value::Null) => Value::Null,
                Some(Value::String(value)) => {
                    let value = value.trim();
                    if value.is_empty() {
                        Value::Null
                    } else {
                        Value::String(value.to_string())
                    }
                }
                Some(_) => return Err(format!("{context}.description must be a string or null")),
            };
            let predicate = gate
                .get("predicate")
                .cloned()
                .ok_or_else(|| format!("{context}.predicate is required"))?;
            let predicate = athena_core_control::GatePredicate::from_value(predicate)
                .map_err(|error| format!("{context}: {error}"))?;
            if athena_core_control::gate_predicate_has_gate_refs(&predicate) {
                return Err(format!(
                    "{context}.predicate must not contain gate_ref in a Run Profile"
                ));
            }
            let predicate = predicate.into_value();
            let budget = match gate.get("budget") {
                None => Some(1),
                Some(Value::Null) => None,
                Some(value) => Some(value.as_i64().ok_or_else(|| {
                    format!("{context}.budget must be null or a non-negative integer")
                })?),
            };
            let budget = athena_core_control::normalize_gate_budget(budget)
                .map_err(|error| format!("{context}: {error}"))?;
            let actions = gate
                .get("actions")
                .and_then(Value::as_array)
                .ok_or_else(|| format!("{context}.actions must be an array"))?;
            let actions = athena_core_control::normalize_gate_actions(actions)
                .map_err(|error| format!("{context}: {error}"))?;
            for (action_index, action) in actions.iter().enumerate() {
                let athena_core_control::GateActionDefinition::Wake { action_params } = action
                else {
                    continue;
                };
                match (action_params.agent_id, action_params.agent_mode) {
                    (Some(_), None) | (None, Some(_)) => {}
                    (Some(_), Some(_)) => {
                        return Err(format!(
                            "{context}.actions[{action_index}].action_params must not contain both \
                             agent_id and agent_mode"
                        ));
                    }
                    (None, None) => {
                        return Err(format!(
                            "{context}.actions[{action_index}].action_params must contain either \
                             agent_id or agent_mode"
                        ));
                    }
                }
            }
            let input_schema = match gate.get("input_schema") {
                None | Some(Value::Null) => None,
                Some(schema) => {
                    let has_hitl_action = actions.iter().any(|action| {
                        matches!(
                            action.kind(),
                            athena_core_control::GateActionKind::Pause
                                | athena_core_control::GateActionKind::Hold
                        )
                    });
                    if !has_hitl_action {
                        return Err(format!(
                            "{context}.input_schema is only supported on gates with a pause or hold action"
                        ));
                    }
                    athena_core_control::validate_input_schema_definition(schema)
                        .map_err(|error| format!("{context}.input_schema: {error}"))?;
                    Some(schema.clone())
                }
            };
            let mut normalized_gate = json!({
                "name": name,
                "description": description,
                "predicate": predicate,
                "budget": budget.map_or(Value::Null, |budget| json!(budget)),
                "actions": actions,
            });
            if let Some(schema) = input_schema {
                normalized_gate["input_schema"] = schema;
            }
            Ok(normalized_gate)
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(json!({ "gates": normalized }))
}

/// Validate and normalize the generic profile document. It is deliberately
/// workflow-agnostic; node applicability is resolved only at launch time.
pub(crate) fn normalize_document(value: &Value) -> Result<Value, String> {
    let document = object(value, "run_profile.document")?;
    only_fields(
        document,
        "run_profile.document",
        &["config", "execution", "gate_policy"],
    )?;

    let config = athena_core_control::ConfigOverrides::compile(document.get("config"))?;
    let config = serde_json::to_value(config).expect("config overrides serialize");

    let execution = athena_core_control::launch_policy::normalize_execution_policy(
        document.get("execution").unwrap_or(&json!({})),
        "run_profile.document.execution",
    )
    .map_err(|error| error.to_string())?;
    let gate_policy = normalized_gate_policy(document.get("gate_policy"))?;

    Ok(json!({
        "config": config,
        "execution": execution,
        "gate_policy": gate_policy,
    }))
}

pub(crate) fn empty_document() -> Value {
    normalize_document(&json!({})).expect("empty run profile is valid")
}

fn default_document(has_launch_session: bool, launch_transcript_id: Option<Uuid>) -> Value {
    if !has_launch_session {
        return empty_document();
    }
    let mut action_params = json!({
        "context": "Inspect the triggering run event and continue with the run."
    });
    if let Some(transcript_id) = launch_transcript_id {
        action_params["agent_id"] = json!(transcript_id);
    } else {
        action_params["agent_mode"] = json!("new_once");
    }
    normalize_document(&json!({
        "gate_policy": {
            "gates": [{
                "name": "wake_launch_context",
                "predicate": {
                    "type": "compound",
                    "operator": "or",
                    "predicates": [
                        {"type": "run_status", "status": "any"},
                        {"type": "attempt_status", "node": ".*", "status": "failed"}
                    ]
                },
                "budget": null,
                "actions": [{
                    "action": "wake",
                    "action_params": action_params
                }]
            }]
        }
    }))
    .expect("the server-owned default Run Profile is valid")
}

fn extract_wake_targets(document: &mut Value) -> Result<Vec<RunProfileWakeTarget>, String> {
    let gates = document
        .pointer_mut("/gate_policy/gates")
        .and_then(Value::as_array_mut)
        .expect("normalized Run Profile always has gate_policy.gates");
    let mut targets = Vec::new();
    for (gate_index, gate) in gates.iter_mut().enumerate() {
        let actions = gate
            .get_mut("actions")
            .and_then(Value::as_array_mut)
            .expect("normalized gate actions are an array");
        for (action_index, action) in actions.iter_mut().enumerate() {
            if action.get("action").and_then(Value::as_str) != Some("wake") {
                continue;
            }
            let params = action
                .get_mut("action_params")
                .and_then(Value::as_object_mut)
                .expect("normalized gate action_params is an object");
            let transcript_id = params
                .remove("agent_id")
                .map(|target| {
                    target
                        .as_str()
                        .and_then(|value| Uuid::parse_str(value).ok())
                        .ok_or_else(|| {
                            format!(
                                "run_profile.document.gate_policy.gates[{gate_index}].actions\
                                 [{action_index}].action_params.agent_id must be a UUID"
                            )
                        })
                })
                .transpose()?;
            let agent_mode = params
                .remove("agent_mode")
                .map(|mode| {
                    mode.as_str()
                        .and_then(|mode| match mode {
                            "new_once" => Some(RunProfileWakeTargetMode::NewOnce),
                            "new_each" => Some(RunProfileWakeTargetMode::NewEach),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            format!(
                                "run_profile.document.gate_policy.gates[{gate_index}].actions\
                                 [{action_index}].action_params.agent_mode must be new_once \
                                 or new_each"
                            )
                        })
                })
                .transpose()?;
            let model_selector = params
                .get("model_selector")
                .cloned()
                .map(serde_json::from_value::<athena_core_control::WakeModelSelector>)
                .transpose()
                .map_err(|error| {
                    format!(
                        "run_profile.document.gate_policy.gates[{gate_index}].actions\
                         [{action_index}].action_params.model_selector is invalid: {error}"
                    )
                })?;
            let authority = params
                .get("authority")
                .cloned()
                .map(serde_json::from_value::<athena_core_control::AgentAuthority>)
                .transpose()
                .map_err(|error| {
                    format!(
                        "run_profile.document.gate_policy.gates[{gate_index}].actions\
                         [{action_index}].action_params.authority is invalid: {error}"
                    )
                })?;
            let mode = match (transcript_id, agent_mode) {
                (Some(_), None) => RunProfileWakeTargetMode::Exact,
                (None, Some(mode)) => mode,
                (Some(_), Some(_)) => {
                    return Err(format!(
                        "run_profile.document.gate_policy.gates[{gate_index}].actions\
                         [{action_index}].action_params must not contain both agent_id and \
                         agent_mode"
                    ));
                }
                (None, None) => {
                    return Err(format!(
                        "run_profile.document.gate_policy.gates[{gate_index}].actions\
                         [{action_index}].action_params must contain either agent_id or \
                         agent_mode"
                    ));
                }
            };
            targets.push(RunProfileWakeTarget {
                gate_index,
                action_index,
                mode,
                transcript_id,
                model_selector,
                authority,
                model_route_id: None,
            });
        }
    }
    Ok(targets)
}

pub(crate) fn normalize_saved_document(value: &Value) -> Result<Value, String> {
    let document = normalize_document(value)?;
    let mut inspection = document.clone();
    let targets = extract_wake_targets(&mut inspection)?;
    if let Some(target) = targets
        .iter()
        .find(|target| target.mode == RunProfileWakeTargetMode::Exact)
    {
        return Err(format!(
            "saved Run Profiles must not contain agent_id \
             (gate {}, action {})",
            target.gate_index, target.action_index
        ));
    }
    Ok(document)
}

fn selection_document(selection: &Value) -> Result<RunProfileSelection, String> {
    let selection = object(selection, "run_profile")?;
    only_fields(
        selection,
        "run_profile",
        &["source", "profile_id", "document", "overrides"],
    )?;
    let source = selection
        .get("source")
        .and_then(Value::as_str)
        .ok_or_else(|| "run_profile.source is required".to_string())?;
    match source {
        "saved" => {
            if selection.contains_key("document") {
                return Err("saved run_profile must not contain document".to_string());
            }
            let profile_id = selection
                .get("profile_id")
                .and_then(Value::as_str)
                .ok_or_else(|| "saved run_profile.profile_id is required".to_string())
                .and_then(|value| {
                    Uuid::parse_str(value)
                        .map_err(|_| "saved run_profile.profile_id must be a UUID".to_string())
                })?;
            let overrides = match selection.get("overrides") {
                None | Some(Value::Null) => None,
                Some(value) => Some(
                    crate::run_api::decode_profile_json(value)
                        .map_err(|error| error.to_string())?,
                ),
            };
            Ok(RunProfileSelection::Saved {
                profile_id,
                overrides,
            })
        }
        "inline" => {
            if selection.contains_key("profile_id") {
                return Err("inline run_profile must not contain profile_id".to_string());
            }
            if selection.contains_key("overrides") {
                return Err("inline run_profile must not contain overrides".to_string());
            }
            let document = selection
                .get("document")
                .ok_or_else(|| "inline run_profile.document is required".to_string())?;
            Ok(RunProfileSelection::Inline {
                spec: crate::run_api::decode_profile_json(document)
                    .map_err(|error| error.to_string())?,
            })
        }
        _ => Err("run_profile.source must be 'saved' or 'inline'".to_string()),
    }
}

fn normalized_identity_document(spec: &Map<String, Value>) -> Result<Value, String> {
    let mut document = normalize_document(&Value::Object(spec.clone()))?;
    // Only the fingerprint retains the original wake field labels.
    // Stored profiles and wire documents always use Agent fields.
    if let Some(gates) = document
        .pointer_mut("/gate_policy/gates")
        .and_then(Value::as_array_mut)
    {
        for gate in gates {
            if let Some(actions) = gate.get_mut("actions").and_then(Value::as_array_mut) {
                for action in actions {
                    *action = athena_core_control::GateActionDefinition::from_value(action.clone())
                        .map_err(|error| error.to_string())?
                        .replay_identity_value();
                }
            }
        }
    }
    Ok(document)
}

/// Canonical identity uses the native selection; transport syntax is decoded once.
pub(crate) fn launch_profile_identity(selection: &RunProfileSelection) -> Result<Value, String> {
    Ok(match selection {
        RunProfileSelection::Default => json!({"kind": "default"}),
        RunProfileSelection::None => json!({"kind": "none"}),
        RunProfileSelection::Saved {
            profile_id,
            overrides: None,
        } => {
            json!({"kind": "saved", "profile_id": profile_id})
        }
        RunProfileSelection::Saved {
            profile_id,
            overrides: Some(overrides),
        } => {
            let overrides_document = normalized_identity_document(overrides)?;
            json!({"kind": "saved", "profile_id": profile_id, "overrides": overrides_document})
        }
        RunProfileSelection::Inline { spec } => {
            let document = normalized_identity_document(spec)?;
            json!({"kind": "inline", "document": document})
        }
    })
}

fn deep_merge_objects(base: &mut Map<String, Value>, overlay: Map<String, Value>) {
    for (key, value) in overlay {
        match (base.get_mut(&key), value) {
            (Some(Value::Object(base_map)), Value::Object(overlay_map)) => {
                deep_merge_objects(base_map, overlay_map);
            }
            (_, value) => {
                base.insert(key, value);
            }
        }
    }
}

/// Merge an inline overlay document on top of a normalized base Run Profile
/// document. Inline overrides always take priority:
/// - `config.overrides`: base entries followed by overlay entries (ordered deep-merge).
/// - `execution.defaults`: deep-merged with overlay keys winning.
/// - `execution.overrides`: base entries followed by overlay entries.
/// - `gate_policy.gates`: merged by unique gate `name` (overlay replaces matching name, appends new).
pub(crate) fn merge_run_profile_documents(base: Value, overlay: Value) -> Result<Value, String> {
    let mut config_overrides = base
        .pointer("/config/overrides")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(overlay_config) = overlay
        .pointer("/config/overrides")
        .and_then(Value::as_array)
    {
        config_overrides.extend(overlay_config.iter().cloned());
    }

    let mut exec_defaults = base
        .pointer("/execution/defaults")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(overlay_defaults) = overlay
        .pointer("/execution/defaults")
        .and_then(Value::as_object)
    {
        deep_merge_objects(&mut exec_defaults, overlay_defaults.clone());
    }

    let mut exec_overrides = base
        .pointer("/execution/overrides")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(overlay_exec) = overlay
        .pointer("/execution/overrides")
        .and_then(Value::as_array)
    {
        exec_overrides.extend(overlay_exec.iter().cloned());
    }

    let mut gates = base
        .pointer("/gate_policy/gates")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(overlay_gates) = overlay
        .pointer("/gate_policy/gates")
        .and_then(Value::as_array)
    {
        for overlay_gate in overlay_gates {
            let overlay_name = overlay_gate.get("name").and_then(Value::as_str);
            if let Some(pos) = overlay_name.and_then(|name| {
                gates
                    .iter()
                    .position(|existing| existing.get("name").and_then(Value::as_str) == Some(name))
            }) {
                gates[pos] = overlay_gate.clone();
            } else {
                gates.push(overlay_gate.clone());
            }
        }
    }

    normalize_document(&json!({
        "config": { "overrides": config_overrides },
        "execution": {
            "defaults": exec_defaults,
            "overrides": exec_overrides,
        },
        "gate_policy": { "gates": gates },
    }))
}

fn root_node_ids(
    discovery: &NativeDiscoverySnapshot,
    workflow_key: &str,
) -> Result<BTreeSet<String>, String> {
    let workflow = discovery
        .workflow(workflow_key)
        .ok_or_else(|| format!("Discovery payload does not contain workflow '{workflow_key}'"))?;
    Ok(workflow
        .spec
        .ir
        .nodes
        .iter()
        .map(|node| node.id.clone())
        .collect())
}

pub(crate) fn lower_run_profile_document(
    document: Value,
    selection_mode: RunProfileSelectionMode,
    wake_targets: Vec<RunProfileWakeTarget>,
    discovery: &NativeDiscoverySnapshot,
    workflow_key: &str,
) -> Result<ResolvedRunProfile, String> {
    root_node_ids(discovery, workflow_key)?;
    let config_overrides = Some(document.get("config").cloned().expect("normalized config"));
    let execution = document
        .get("execution")
        .cloned()
        .expect("normalized execution");
    let warnings = Vec::new();
    let launch_policy = Some(execution);
    Ok(ResolvedRunProfile {
        document,
        selection_mode,
        wake_targets,
        config_overrides,
        launch_policy,
        warnings,
    })
}

/// Resolve the request selection once, with the selected profile loaded under
/// the caller's already-authorized lab.
pub(crate) async fn resolve_run_profile(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    selection: &RunProfileSelection,
    launch_session_id: Option<Uuid>,
    launch_transcript_id: Option<Uuid>,
    discovery: &NativeDiscoverySnapshot,
    workflow_key: &str,
) -> Result<ResolvedRunProfile, String> {
    if launch_transcript_id.is_some() && launch_session_id.is_none() {
        return Err("launch transcript requires a launch session".to_string());
    }
    let (document, selection_mode, wake_targets) = match selection {
        RunProfileSelection::Default => {
            let mut document = default_document(launch_session_id.is_some(), launch_transcript_id);
            let targets = extract_wake_targets(&mut document)?;
            (document, RunProfileSelectionMode::Default, targets)
        }
        RunProfileSelection::None => (empty_document(), RunProfileSelectionMode::None, Vec::new()),
        RunProfileSelection::Inline { spec } => {
            let mut document = normalize_document(&Value::Object(spec.clone()))?;
            let targets = extract_wake_targets(&mut document)?;
            (document, RunProfileSelectionMode::Inline, targets)
        }
        RunProfileSelection::Saved {
            profile_id,
            overrides,
        } => {
            let stored_document = get_run_profile(store.pool(), lab_id, *profile_id)
                .await
                .map_err(|error| match error {
                    StoreError::NotFound { .. } => {
                        format!("RunProfile {profile_id} not found")
                    }
                    other => other.to_string(),
                })?
                .document;
            let base = normalize_saved_document(&stored_document)?;
            let mut document = match overrides {
                Some(spec) => {
                    let overlay = normalize_document(&Value::Object(spec.clone()))?;
                    merge_run_profile_documents(base, overlay)?
                }
                None => base,
            };
            let targets = extract_wake_targets(&mut document)?;
            (document, RunProfileSelectionMode::Saved, targets)
        }
    };
    lower_run_profile_document(
        document,
        selection_mode,
        wake_targets,
        discovery,
        workflow_key,
    )
}

pub(crate) fn canonical_document_from_compiled_plan(plan: &Value) -> Result<Value, String> {
    let mut profile = plan
        .pointer("/launch_snapshot/run_profile")
        .ok_or_else(|| "compiled run is missing canonical launch_snapshot.run_profile".to_string())?
        .clone();
    if let Some(gates) = profile
        .pointer_mut("/gate_policy/gates")
        .and_then(Value::as_array_mut)
    {
        for gate in gates {
            let Some(actions) = gate.get_mut("actions").and_then(Value::as_array_mut) else {
                continue;
            };
            for action in actions {
                if action.get("action").and_then(Value::as_str) != Some("wake") {
                    continue;
                }
                let Some(params) = action
                    .get_mut("action_params")
                    .and_then(Value::as_object_mut)
                else {
                    continue;
                };
                if params.get("agent_mode").and_then(Value::as_str) == Some("exact") {
                    params.insert(
                        "agent_mode".to_string(),
                        Value::String("new_once".to_string()),
                    );
                }
            }
        }
    }
    normalize_saved_document(&profile).map_err(|error| {
        format!("compiled run contains invalid launch_snapshot.run_profile: {error}")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn discovery_fixture() -> NativeDiscoverySnapshot {
        use athena_core_control::discovery_model::{
            BlockRegistry, DiscoveredWorkflow, REGISTRY_REVISION_V2,
        };
        use athena_core_control::logical_value::LogicalValue;
        use athena_core_control::workflow_model::{
            BranchNode, ValueExpression, WorkflowInterface, WorkflowIr, WorkflowNode,
            WorkflowNodeKind, WorkflowSpec, WorkflowValidationMode,
        };

        let spec = WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: Vec::new(),
                outputs: Vec::new(),
            },
            WorkflowIr {
                nodes: vec![WorkflowNode {
                    id: "train".to_string(),
                    label: "train".to_string(),
                    kind: WorkflowNodeKind::Branch(BranchNode {
                        condition: ValueExpression::Literal(LogicalValue::Bool(true)),
                        then_ir: WorkflowIr {
                            nodes: Vec::new(),
                            outputs: Vec::new(),
                        },
                        else_ir: Some(WorkflowIr {
                            nodes: Vec::new(),
                            outputs: Vec::new(),
                        }),
                    }),
                    inputs: Vec::new(),
                }],
                outputs: Vec::new(),
            },
            WorkflowValidationMode::Complete,
        )
        .expect("profile fixture workflow");
        let registry = BlockRegistry::try_new(
            REGISTRY_REVISION_V2,
            Vec::new(),
            vec![DiscoveredWorkflow {
                workflow_key: "workflows/train.py:run".to_string(),
                name: "run".to_string(),
                spec,
                description: None,
                language: "python".to_string(),
            }],
        )
        .expect("profile fixture registry");
        NativeDiscoverySnapshot::try_new(
            registry,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            std::collections::BTreeMap::from([("python".to_string(), "test".to_string())]),
        )
        .expect("profile fixture discovery")
    }

    #[test]
    fn normalizes_empty_inline_profile() {
        assert_eq!(
            normalize_document(&json!({})).unwrap(),
            json!({
                "config": { "overrides": [] },
                "execution": { "defaults": {}, "overrides": [] },
                "gate_policy": { "gates": [] },
            })
        );
    }

    #[test]
    fn profile_document_is_a_closed_canonical_shape() {
        assert!(normalize_document(&json!({"unexpected": {}})).is_err());
    }

    #[test]
    fn saved_and_inline_overlays_keep_inherited_timeouts_until_native_resolution() {
        let document = json!({"execution": {
            "defaults": {"placement": {"queue_timeout_s": 120, "max_execution_s": 900}},
            "overrides": [{"node": "train", "placement": {"priority": 7, "max_execution_s": null}}]
        }});
        for (mode, normalized) in [
            (
                RunProfileSelectionMode::Saved,
                normalize_saved_document(&document).unwrap(),
            ),
            (
                RunProfileSelectionMode::Inline,
                normalize_document(&document).unwrap(),
            ),
        ] {
            assert!(normalized["execution"]["overrides"][0]["placement"]
                .get("queue_timeout_s")
                .is_none());
            let lowered = lower_run_profile_document(
                normalized,
                mode,
                vec![],
                &discovery_fixture(),
                "workflows/train.py:run",
            )
            .unwrap();
            let policies = athena_core_control::launch_policy::ExecutionPolicies::compile(
                lowered.launch_policy.as_ref(),
            )
            .unwrap();
            let policy = policies.resolve("train", None).unwrap();
            assert_eq!(policy.placement.priority, 7);
            assert_eq!(policy.placement.queue_timeout_s, 120);
            assert_eq!(policy.placement.max_execution_s, None);
        }
    }

    #[test]
    fn rejects_pool_scopes_outside_the_canonical_union() {
        let error = normalize_document(&json!({
            "execution": {
                "overrides": [{"node": "train", "pool_ref": {"scope": "unsupported", "name": "shared"}}]
            }
        }))
        .unwrap_err();

        assert!(error.contains("execution.overrides[0]"), "{error}");
        assert!(error.contains("pool_ref"), "{error}");
    }

    #[test]
    fn preserves_config_and_execution_overrides_for_future_children() {
        let document = normalize_document(&json!({
            "config": {"overrides": [{"node": "train", "values": {"epochs": 10}}, {"node": "nested/.+", "values": {"epochs": 20}}]},
            "execution": {"overrides": [
                {"node": "train", "resolution_policy": {"mode": "execute"}},
                {"node": "nested/.+", "placement": {"priority": 8}}
            ]}
        }))
        .unwrap();
        let discovery = discovery_fixture();

        let lowered = lower_run_profile_document(
            document,
            RunProfileSelectionMode::Inline,
            Vec::new(),
            &discovery,
            "workflows/train.py:run",
        )
        .unwrap();

        assert_eq!(
            lowered.config_overrides,
            Some(
                json!({"overrides": [{"node": "train", "values": {"epochs": 10}}, {"node": "nested/.+", "values": {"epochs": 20}}]})
            )
        );
        assert_eq!(
            lowered.launch_policy,
            Some(json!({
                "defaults": {},
                "overrides": [
                    {"node": "train", "resolution_policy": {"mode": "execute"}},
                    {"node": "nested/.+", "placement": {"priority": 8}}
                ]
            }))
        );
        assert!(lowered.warnings.is_empty());
    }

    #[test]
    fn saved_profile_selection_cannot_compose_an_inline_document() {
        assert!(selection_document(&json!({
            "source": "saved",
            "profile_id": Uuid::new_v4(),
            "document": {}
        }))
        .is_err());
    }

    #[test]
    fn request_selection_preserves_omitted_null_and_explicit() {
        assert_eq!(
            request_selection(None).unwrap(),
            RunProfileSelection::Default
        );
        assert_eq!(
            request_selection(Some(&Value::Null)).unwrap(),
            RunProfileSelection::None
        );
        let explicit = json!({"source": "inline", "document": {}});
        assert_eq!(
            request_selection(Some(&explicit)).unwrap(),
            RunProfileSelection::Inline { spec: json!({"config":{"overrides":[]},"execution":{"defaults":{},"overrides":[]},"gate_policy":{"gates":[]}}).as_object().unwrap().clone() }
        );
        assert!(request_selection(Some(&json!(false))).is_err());
    }

    #[test]
    fn default_profile_is_session_aware_and_extracts_private_targets() {
        assert_eq!(default_document(false, None), empty_document());

        let transcript_id = Uuid::new_v4();
        let mut document = default_document(true, Some(transcript_id));
        let targets = extract_wake_targets(&mut document).unwrap();

        assert_eq!(
            targets,
            vec![RunProfileWakeTarget {
                gate_index: 0,
                action_index: 0,
                mode: RunProfileWakeTargetMode::Exact,
                transcript_id: Some(transcript_id),
                model_selector: None,
                authority: None,
                model_route_id: None,
            }]
        );
        assert_eq!(
            document["gate_policy"]["gates"][0]["actions"][0]["action_params"],
            json!({
                "context": "Inspect the triggering run event and continue with the run."
            })
        );
        assert_eq!(document["gate_policy"]["gates"][0]["budget"], Value::Null);
        assert_eq!(
            document["gate_policy"]["gates"][0]["predicate"],
            json!({
                "type": "compound",
                "operator": "or",
                "predicates": [
                    {"type": "run_status", "status": "any"},
                    {"type": "attempt_status", "node": ".*", "status": "failed"}
                ]
            })
        );
    }

    #[tokio::test]
    async fn central_resolution_owns_default_none_and_explicit_wake_routing() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://unused:unused@127.0.0.1/unused")
            .expect("lazy pool");
        let store = PgCoreControlStore::new(pool);
        let lab_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        let transcript_id = Uuid::new_v4();
        let discovery = discovery_fixture();

        let exact_default = resolve_run_profile(
            &store,
            lab_id,
            &RunProfileSelection::Default,
            Some(session_id),
            Some(transcript_id),
            &discovery,
            "workflows/train.py:run",
        )
        .await
        .unwrap();
        assert_eq!(
            exact_default.selection_mode,
            RunProfileSelectionMode::Default
        );
        assert_eq!(
            exact_default.wake_targets,
            vec![RunProfileWakeTarget {
                gate_index: 0,
                action_index: 0,
                mode: RunProfileWakeTargetMode::Exact,
                transcript_id: Some(transcript_id),
                model_selector: None,
                authority: None,
                model_route_id: None,
            }]
        );
        assert_eq!(
            exact_default.document["gate_policy"]["gates"][0]["budget"],
            Value::Null
        );
        assert_eq!(
            exact_default.document["gate_policy"]["gates"][0]["actions"][0]["action_params"],
            json!({"context": "Inspect the triggering run event and continue with the run."})
        );

        let lazy_new_default = resolve_run_profile(
            &store,
            lab_id,
            &RunProfileSelection::Default,
            Some(session_id),
            None,
            &discovery,
            "workflows/train.py:run",
        )
        .await
        .unwrap();
        assert_eq!(
            lazy_new_default.document["gate_policy"]["gates"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(
            lazy_new_default.wake_targets,
            vec![RunProfileWakeTarget {
                gate_index: 0,
                action_index: 0,
                mode: RunProfileWakeTargetMode::NewOnce,
                transcript_id: None,
                model_selector: None,
                authority: None,
                model_route_id: None,
            }]
        );
        assert_eq!(
            lazy_new_default.document["gate_policy"]["gates"][0]["actions"][0]["action_params"]
                ["approval_mode"],
            "edits"
        );

        let sessionless_default = resolve_run_profile(
            &store,
            lab_id,
            &RunProfileSelection::Default,
            None,
            None,
            &discovery,
            "workflows/train.py:run",
        )
        .await
        .unwrap();
        assert_eq!(
            sessionless_default.document["gate_policy"]["gates"],
            json!([])
        );
        assert!(sessionless_default.wake_targets.is_empty());

        let explicit_none = resolve_run_profile(
            &store,
            lab_id,
            &RunProfileSelection::None,
            None,
            None,
            &discovery,
            "workflows/train.py:run",
        )
        .await
        .unwrap();
        assert_eq!(explicit_none.selection_mode, RunProfileSelectionMode::None);
        assert_eq!(explicit_none.document["gate_policy"]["gates"], json!([]));
        assert!(explicit_none.wake_targets.is_empty());

        let mut lazy_wake = json!({
            "source": "inline",
            "document": {
                "gate_policy": {"gates": [{
                    "name": "wake_failure",
                    "predicate": {"type": "run_status", "status": "failed"},
                    "actions": [{
                        "action": "wake",
                        "action_params": {
                            "context": "Inspect the failure.",
                            "agent_mode": "new_each",
                            "model_selector": null
                        }
                    }]
                }]}
            }
        });
        lazy_wake["document"] = athena_proto::json::to_value(
            &crate::run_api::encode_profile_spec(&lazy_wake["document"]).unwrap(),
        )
        .unwrap();
        let explicit_sessionless = resolve_run_profile(
            &store,
            lab_id,
            &request_selection(Some(&lazy_wake)).unwrap(),
            None,
            None,
            &discovery,
            "workflows/train.py:run",
        )
        .await
        .unwrap();
        assert_eq!(
            explicit_sessionless.selection_mode,
            RunProfileSelectionMode::Inline
        );
        assert_eq!(
            explicit_sessionless.document["gate_policy"]["gates"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        assert_eq!(
            explicit_sessionless.wake_targets,
            vec![RunProfileWakeTarget {
                gate_index: 0,
                action_index: 0,
                mode: RunProfileWakeTargetMode::NewEach,
                transcript_id: None,
                model_selector: None,
                authority: None,
                model_route_id: None,
            }]
        );
        assert!(
            explicit_sessionless.document["gate_policy"]["gates"][0]["actions"][0]["action_params"]
                .get("model_selector")
                .is_none()
        );
    }

    #[test]
    fn saved_profiles_reject_private_wake_targets() {
        let transcript_id = Uuid::new_v4();
        let error = normalize_saved_document(&json!({
            "gate_policy": {"gates": [{
                "name": "wake",
                "predicate": {"type": "run_status", "status": "failed"},
                "actions": [{
                    "action": "wake",
                    "action_params": {
                        "context": "Inspect the failure.",
                        "agent_id": transcript_id
                    }
                }]
            }]}
        }))
        .unwrap_err();

        assert!(error.contains("saved Run Profiles must not contain agent_id"));
    }

    #[test]
    fn reads_and_normalizes_the_canonical_compiled_run_profile() {
        assert_eq!(
            canonical_document_from_compiled_plan(&json!({
                "launch_snapshot": {
                    "run_profile": {
                        "config": {"overrides": [{"node": "train", "values": {"batch_size": 4}}]},
                        "execution": {
                            "defaults": {"pool_ref": {"scope": "lab", "name": "gpu"}},
                            "overrides": [
                                {"node": r"sweep\[[0-9]+\]/train", "placement": {"priority": 7}},
                                {"node": r"sweep\[0\]/train", "placement": {"max_execution_s": null}}
                            ]
                        }
                    }
                }
            }))
            .unwrap(),
            json!({
                "config": {"overrides": [{"node": "train", "values": {"batch_size": 4}}]},
                "execution": {"defaults": {"pool_ref": {"scope": "lab", "name": "gpu"}}, "overrides": [
                    {"node": r"sweep\[[0-9]+\]/train", "placement": {"priority": 7}},
                    {"node": r"sweep\[0\]/train", "placement": {"max_execution_s": null}}
                ]},
                "gate_policy": {"gates": []}
            })
        );
    }

    #[test]
    fn profile_from_run_preserves_lazy_mode_and_rehomes_exact_as_new_once() {
        let document = canonical_document_from_compiled_plan(&json!({
            "launch_snapshot": {
                "run_profile": {
                    "gate_policy": {"gates": [
                        {
                            "name": "exact_at_launch",
                            "predicate": {"type": "run_status", "status": "failed"},
                            "actions": [{"action": "wake", "action_params": {
                                "context": "Inspect.",
                                "agent_mode": "exact"
                            }}]
                        },
                        {
                            "name": "fresh_each_time",
                            "predicate": {"type": "run_status", "status": "succeeded"},
                            "actions": [{"action": "wake", "action_params": {
                                "context": "Compare.",
                                "agent_mode": "new_each"
                            }}]
                        }
                    ]}
                }
            }
        }))
        .unwrap();

        assert_eq!(
            document["gate_policy"]["gates"][0]["actions"][0]["action_params"]["agent_mode"],
            "new_once"
        );
        assert_eq!(
            document["gate_policy"]["gates"][1]["actions"][0]["action_params"]["agent_mode"],
            "new_each"
        );
    }

    #[test]
    fn rejects_a_compiled_plan_without_the_canonical_run_profile() {
        let error = canonical_document_from_compiled_plan(&json!({
            "launch_snapshot": {}
        }))
        .unwrap_err();

        assert_eq!(
            error,
            "compiled run is missing canonical launch_snapshot.run_profile"
        );
    }

    #[test]
    fn rejects_a_malformed_canonical_compiled_run_profile() {
        let error = canonical_document_from_compiled_plan(&json!({
            "launch_snapshot": {
                "run_profile": []
            }
        }))
        .unwrap_err();

        assert_eq!(
            error,
            "compiled run contains invalid launch_snapshot.run_profile: \
             run_profile.document must be an object"
        );
    }

    #[test]
    fn merges_saved_profile_with_inline_overrides_giving_inline_priority() {
        let base = normalize_document(&json!({
            "config": {
                "overrides": [
                    {"node": "train", "values": {"lr": 0.001, "epochs": 10}}
                ]
            },
            "execution": {
                "defaults": {"placement": {"priority": 2}},
                "overrides": [
                    {"node": "train", "placement": {"priority": 1}}
                ]
            },
            "gate_policy": {
                "gates": [
                    {
                        "name": "abort_nan",
                        "predicate": {"type": "metric_threshold", "node": "train", "metric": "loss", "op": ">", "value": 100.0},
                        "budget": 1,
                        "actions": [{"action": "kill", "action_params": {}}]
                    },
                    {
                        "name": "wake_done",
                        "predicate": {"type": "run_status", "status": "succeeded"},
                        "budget": 1,
                        "actions": [{"action": "wake", "action_params": {"agent_mode": "new_once", "context": "Review the completed run"}}]
                    }
                ]
            }
        }))
        .unwrap();

        let overlay = normalize_document(&json!({
            "config": {
                "overrides": [
                    {"node": "train", "values": {"lr": 0.0003}}
                ]
            },
            "execution": {
                "defaults": {"placement": {"priority": 5}},
                "overrides": [
                    {"node": "eval", "placement": {"priority": 0}}
                ]
            },
            "gate_policy": {
                "gates": [
                    {
                        "name": "abort_nan",
                        "predicate": {"type": "metric_threshold", "node": "train", "metric": "loss", "op": ">", "value": 50.0},
                        "budget": 0,
                        "actions": [{"action": "kill", "action_params": {}}]
                    },
                    {
                        "name": "pause_mid",
                        "predicate": {"type": "attempt_status", "node": "train", "status": "succeeded"},
                        "budget": 1,
                        "actions": [{"action": "pause", "action_params": {}}]
                    }
                ]
            }
        }))
        .unwrap();

        let merged = merge_run_profile_documents(base, overlay).unwrap();

        // Config overrides preserve order: base then inline (so inline wins during compilation).
        let config_overrides = merged
            .pointer("/config/overrides")
            .unwrap()
            .as_array()
            .unwrap();
        assert_eq!(config_overrides.len(), 2);
        assert_eq!(config_overrides[0]["values"]["lr"], json!(0.001));
        assert_eq!(config_overrides[1]["values"]["lr"], json!(0.0003));

        // Execution defaults deep-merge with inline winning; execution overrides append in order.
        assert_eq!(
            merged.pointer("/execution/defaults/placement/priority"),
            Some(&json!(5))
        );
        let exec_overrides = merged
            .pointer("/execution/overrides")
            .unwrap()
            .as_array()
            .unwrap();
        assert_eq!(exec_overrides.len(), 2);
        assert_eq!(exec_overrides[0]["node"], json!("train"));
        assert_eq!(exec_overrides[1]["node"], json!("eval"));

        // Gates merge by unique name: abort_nan replaced in place, wake_done preserved, pause_mid appended.
        let gates = merged
            .pointer("/gate_policy/gates")
            .unwrap()
            .as_array()
            .unwrap();
        assert_eq!(gates.len(), 3);
        assert_eq!(gates[0]["name"], json!("abort_nan"));
        assert_eq!(gates[0]["budget"], json!(0));
        assert_eq!(gates[0]["predicate"]["value"], json!(50.0));
        assert_eq!(gates[1]["name"], json!("wake_done"));
        assert_eq!(gates[2]["name"], json!("pause_mid"));
    }

    #[test]
    fn saved_selection_accepts_optional_overrides_and_includes_them_in_identity() {
        let profile_id = Uuid::new_v4();
        let plain = selection_document(&json!({
            "source": "saved",
            "profile_id": profile_id,
        }))
        .unwrap();
        let with_overrides = selection_document(&json!({
            "source": "saved",
            "profile_id": profile_id,
            "overrides": {
                "execution": {"defaults": {"placement": {"priority": 3}}},
            },
        }))
        .unwrap();

        assert_ne!(
            launch_profile_identity(&plain).unwrap(),
            launch_profile_identity(&with_overrides).unwrap()
        );
        assert_eq!(
            launch_profile_identity(&plain).unwrap(),
            json!({"kind": "saved", "profile_id": profile_id})
        );
        assert!(launch_profile_identity(&with_overrides)
            .unwrap()
            .get("overrides")
            .is_some());
    }
}
