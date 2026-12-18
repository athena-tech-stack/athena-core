use crate::discovery_model::ExecutionBackend;
use crate::node_target::NodeTarget;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use thiserror::Error;

/// Fully resolved policy. Sparse authored overlays are merged before this form
/// is constructed; executable consumers never supply structural defaults.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeLaunchPolicy {
    pub pool_ref: ComputePoolRef,
    pub resolution_policy: RunResolutionPolicy,
    pub code_transport: CodeTransportPolicy,
    pub placement: PlacementPolicy,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComputePoolRef {
    pub scope: ComputePoolScope,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputePoolScope {
    Personal,
    Lab,
}
impl ComputePoolScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Personal => "personal",
            Self::Lab => "lab",
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunResolutionPolicy {
    pub mode: crate::ResolutionPolicy,
    #[serde(deserialize_with = "required_nullable")]
    pub from_run: Option<uuid::Uuid>,
    pub artifacts: BTreeMap<String, uuid::Uuid>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodeTransportPolicy {
    pub mode: CodeTransportMode,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CodeTransportMode {
    CodeBundle,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementPolicy {
    pub priority: i32,
    pub queue_timeout_s: i32,
    #[serde(deserialize_with = "required_nullable")]
    pub backends: Option<Vec<ExecutionBackend>>,
    pub system_retry_limit: i32,
    pub block_retry_limit: i32,
    #[serde(deserialize_with = "required_nullable")]
    pub max_execution_s: Option<i32>,
    pub runner_reconnect_grace_s: i32,
    #[serde(deserialize_with = "required_nullable")]
    pub unschedulable_timeout_s: Option<i32>,
}

fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    serde::Deserialize::deserialize(deserializer)
}

impl Default for NodeLaunchPolicy {
    fn default() -> Self {
        Self {
            pool_ref: ComputePoolRef {
                scope: ComputePoolScope::Personal,
                name: "default".into(),
            },
            resolution_policy: RunResolutionPolicy {
                mode: crate::ResolutionPolicy::Cache,
                from_run: None,
                artifacts: BTreeMap::new(),
            },
            code_transport: CodeTransportPolicy {
                mode: CodeTransportMode::CodeBundle,
            },
            placement: PlacementPolicy {
                priority: 5,
                queue_timeout_s: 86400,
                backends: None,
                system_retry_limit: 2,
                block_retry_limit: 0,
                max_execution_s: None,
                runner_reconnect_grace_s: 3600,
                unschedulable_timeout_s: None,
            },
        }
    }
}

impl NodeLaunchPolicy {
    pub fn effective_backends(
        &self,
        node_id: &str,
        supported: &[ExecutionBackend],
    ) -> Result<Vec<ExecutionBackend>, LaunchPolicyError> {
        select_backend_preferences(node_id, supported, self.placement.backends.as_deref())
    }

    pub fn from_value(value: Value) -> Result<Self, LaunchPolicyError> {
        let policy: Self =
            serde_json::from_value(value).map_err(|error| LaunchPolicyError::InvalidPolicy {
                field: "policy".into(),
                message: error.to_string(),
            })?;
        policy.validate()?;
        Ok(policy)
    }

    fn validate(&self) -> Result<(), LaunchPolicyError> {
        if self.pool_ref.name.trim().is_empty() {
            return Err(LaunchPolicyError::InvalidPoolName {
                field: "policy.pool_ref".into(),
            });
        }
        let placement = &self.placement;
        for (field, value, low, high) in [
            ("priority", Some(placement.priority), 0, 100),
            (
                "queue_timeout_s",
                Some(placement.queue_timeout_s),
                1,
                i32::MAX,
            ),
            (
                "system_retry_limit",
                Some(placement.system_retry_limit),
                0,
                100,
            ),
            (
                "block_retry_limit",
                Some(placement.block_retry_limit),
                0,
                100,
            ),
            ("max_execution_s", placement.max_execution_s, 1, i32::MAX),
            (
                "runner_reconnect_grace_s",
                Some(placement.runner_reconnect_grace_s),
                0,
                86400,
            ),
            (
                "unschedulable_timeout_s",
                placement.unschedulable_timeout_s,
                0,
                i32::MAX,
            ),
        ] {
            if value.is_some_and(|value| !(low..=high).contains(&value)) {
                return Err(LaunchPolicyError::InvalidPolicy {
                    field: format!("policy.placement.{field}"),
                    message: format!("must be between {low} and {high}"),
                });
            }
        }
        if placement.backends.as_ref().is_some_and(Vec::is_empty) {
            return Err(LaunchPolicyError::InvalidPlacementBackends {
                node_id: "policy".into(),
            });
        }
        Ok(())
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("resolved launch policy serializes")
    }
}

fn policy_defaults() -> Map<String, Value> {
    NodeLaunchPolicy::default()
        .to_value()
        .as_object()
        .expect("policy object")
        .clone()
}

const POLICY_FIELDS: [&str; 4] = [
    "pool_ref",
    "resolution_policy",
    "code_transport",
    "placement",
];

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LaunchPolicyError {
    #[error("{field}: {message}")]
    InvalidPolicy { field: String, message: String },
    #[error("{field} must be a JSON object")]
    ExpectedObject { field: String },
    #[error("{field} contains unknown field '{key}'")]
    UnknownField { field: String, key: String },
    #[error("{field}.scope must be personal or lab")]
    InvalidPoolScope { field: String },
    #[error("{field}.name must be a non-empty string")]
    InvalidPoolName { field: String },
    #[error("Node '{node_id}' environment.backends must be a non-empty backend list")]
    InvalidEnvironmentBackends { node_id: String },
    #[error("Node '{node_id}' placement.backends must be a non-empty backend list")]
    InvalidPlacementBackends { node_id: String },
    #[error("Node '{node_id}' {field} contains unsupported backend(s): {backends}")]
    UnsupportedExecutionBackends {
        node_id: String,
        field: String,
        backends: String,
    },
    #[error(
        "Node '{node_id}' placement.backends must be a subset of environment.backends; unsupported backend(s): {backends}"
    )]
    PlacementBackendsNotSubset { node_id: String, backends: String },
}

/// Immutable Run defaults and ordered sparse overlays. Every node, including
/// a dynamically materialized child, resolves through this same policy list.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionPolicies {
    pub defaults: NodeLaunchPolicy,
    pub overrides: Vec<ExecutionOverride>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExecutionOverride {
    #[serde(flatten)]
    pub target: NodeTarget,
    #[serde(flatten)]
    pub overlay: Map<String, Value>,
}

impl ExecutionPolicies {
    pub fn compile(input: Option<&Value>) -> Result<Self, LaunchPolicyError> {
        let input =
            normalize_execution_policy(input.unwrap_or(&serde_json::json!({})), "execution")?;
        let mut defaults = policy_defaults();
        deep_merge_object(
            &mut defaults,
            input["defaults"].as_object().expect("normalized defaults"),
        );
        Ok(Self {
            defaults: NodeLaunchPolicy::from_value(Value::Object(defaults))?,
            overrides: serde_json::from_value(input["overrides"].clone())
                .expect("normalized execution overrides"),
        })
    }

    /// Match the full materialized ID and, for leaves, the exact callee identity.
    /// Sparse overlays compose in document order; a parent is never an input.
    pub fn resolve(
        &self,
        node_id: &str,
        block: Option<(&str, &str)>,
    ) -> Result<NodeLaunchPolicy, LaunchPolicyError> {
        let mut policy = self
            .defaults
            .to_value()
            .as_object()
            .expect("policy object")
            .clone();
        for entry in &self.overrides {
            let matches = entry.target.matches(node_id, block);
            if matches {
                deep_merge_object(&mut policy, &entry.overlay);
            }
        }
        NodeLaunchPolicy::from_value(Value::Object(policy))
    }

    pub fn validate(&self) -> Result<(), String> {
        NodeLaunchPolicy::from_value(self.defaults.to_value())
            .map_err(|error| error.to_string())?;
        let overrides =
            serde_json::to_value(&self.overrides).expect("execution overrides serialize");
        let normalized = normalize_execution_overrides(Some(&overrides), "execution.overrides")
            .map_err(|error| error.to_string())?;
        if Value::Array(normalized) != overrides {
            return Err(
                "persisted execution policies must contain canonical sparse overlays".into(),
            );
        }
        Ok(())
    }
}

/// Canonical authoring shape, shared by profile admission and compilation.
pub fn normalize_execution_policy(value: &Value, field: &str) -> Result<Value, LaunchPolicyError> {
    let object = object_or_error(value, field)?;
    for key in object.keys() {
        if key != "defaults" && key != "overrides" {
            return Err(LaunchPolicyError::UnknownField {
                field: field.into(),
                key: key.clone(),
            });
        }
    }
    let defaults = match object.get("defaults") {
        None | Some(Value::Null) => Map::new(),
        Some(value) => normalize_policy_overlay(value, &format!("{field}.defaults"))?,
    };
    let overrides =
        normalize_execution_overrides(object.get("overrides"), &format!("{field}.overrides"))?;
    Ok(serde_json::json!({"defaults": defaults, "overrides": overrides}))
}

pub fn normalize_execution_overrides(
    value: Option<&Value>,
    field: &str,
) -> Result<Vec<Value>, LaunchPolicyError> {
    let Some(value) = value else {
        return Ok(vec![]);
    };
    let values = value
        .as_array()
        .ok_or_else(|| LaunchPolicyError::InvalidPolicy {
            field: field.into(),
            message: "must be a list".into(),
        })?;
    values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let field = format!("{field}[{index}]");
            let mut entry = object_or_error(value, &field)?.clone();
            let target = NodeTarget::take_from(&mut entry).map_err(|message| {
                LaunchPolicyError::InvalidPolicy {
                    field: field.clone(),
                    message,
                }
            })?;
            let mut selectors = serde_json::to_value(target)
                .expect("target serializes")
                .as_object()
                .unwrap()
                .clone();
            selectors.extend(normalize_policy_overlay(&Value::Object(entry), &field)?);
            Ok(Value::Object(selectors))
        })
        .collect()
}

pub fn validate_policy_overlay(value: &Value, field: &str) -> Result<(), LaunchPolicyError> {
    normalize_policy_overlay(value, field).map(|_| ())
}

/// Return the canonical ordered backend preference for one executable node.
///
/// The authored environment owns the available capabilities. Placement may
/// preserve that order or select an ordered subset, but it cannot add a
/// capability. Both lists are normalized, deduplicated, and validated here so
/// compile, dispatch, and read projections share exactly one interpretation.
pub fn effective_backend_preferences(
    node_id: &str,
    environment_backends: Option<&Value>,
    placement_backends: Option<&Value>,
) -> Result<Vec<ExecutionBackend>, LaunchPolicyError> {
    let supported =
        normalize_backend_list(node_id, environment_backends, BackendListField::Environment)?;
    let requested = placement_backends
        .filter(|value| !value.is_null())
        .map(|value| normalize_backend_list(node_id, Some(value), BackendListField::Placement))
        .transpose()?;
    select_backend_preferences(node_id, &supported, requested.as_deref())
}

fn select_backend_preferences(
    node_id: &str,
    supported: &[ExecutionBackend],
    requested: Option<&[ExecutionBackend]>,
) -> Result<Vec<ExecutionBackend>, LaunchPolicyError> {
    let Some(requested) = requested else {
        return Ok(supported.to_vec());
    };
    let not_declared = requested
        .iter()
        .filter(|backend| !supported.contains(*backend))
        .cloned()
        .collect::<Vec<_>>();
    if !not_declared.is_empty() {
        return Err(LaunchPolicyError::PlacementBackendsNotSubset {
            node_id: node_id.to_string(),
            backends: not_declared
                .iter()
                .map(|backend| backend.as_str())
                .collect::<Vec<_>>()
                .join(", "),
        });
    }
    Ok(requested.to_vec())
}

/// Validate one resolved execution policy against its authored environment.
/// This shape adapter deliberately delegates all list semantics to
/// [`effective_backend_preferences`].
pub fn validate_policy_backend_subset(
    node_id: &str,
    environment: &Value,
    policy: &Value,
) -> Result<(), LaunchPolicyError> {
    let environment_backends = environment
        .as_object()
        .and_then(|environment| environment.get("backends"));
    let placement_backends = match policy
        .as_object()
        .and_then(|policy| policy.get("placement"))
    {
        None | Some(Value::Null) => None,
        Some(Value::Object(placement)) => placement.get("backends"),
        Some(_) => {
            return Err(LaunchPolicyError::InvalidPlacementBackends {
                node_id: node_id.to_string(),
            });
        }
    };
    effective_backend_preferences(node_id, environment_backends, placement_backends).map(|_| ())
}

#[derive(Debug, Clone, Copy)]
enum BackendListField {
    Environment,
    Placement,
}

impl BackendListField {
    fn name(self) -> &'static str {
        match self {
            Self::Environment => "environment.backends",
            Self::Placement => "placement.backends",
        }
    }

    fn invalid(self, node_id: &str) -> LaunchPolicyError {
        match self {
            Self::Environment => LaunchPolicyError::InvalidEnvironmentBackends {
                node_id: node_id.to_string(),
            },
            Self::Placement => LaunchPolicyError::InvalidPlacementBackends {
                node_id: node_id.to_string(),
            },
        }
    }
}

fn normalize_backend_list(
    node_id: &str,
    value: Option<&Value>,
    field: BackendListField,
) -> Result<Vec<ExecutionBackend>, LaunchPolicyError> {
    let items = value
        .and_then(Value::as_array)
        .ok_or_else(|| field.invalid(node_id))?;
    let mut normalized = Vec::new();
    for item in items {
        let backend = item
            .as_str()
            .ok_or_else(|| field.invalid(node_id))?
            .trim()
            .to_ascii_lowercase();
        if backend.is_empty() {
            return Err(field.invalid(node_id));
        }
        if !normalized.contains(&backend) {
            normalized.push(backend);
        }
    }
    if normalized.is_empty() {
        return Err(field.invalid(node_id));
    }
    let unsupported = normalized
        .iter()
        .filter(|backend| ExecutionBackend::parse(backend).is_none())
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        return Err(LaunchPolicyError::UnsupportedExecutionBackends {
            node_id: node_id.to_string(),
            field: field.name().to_string(),
            backends: unsupported.join(", "),
        });
    }
    Ok(normalized
        .iter()
        .map(|backend| ExecutionBackend::parse(backend).expect("validated backend"))
        .collect())
}

pub fn normalize_policy_overlay(
    value: &Value,
    field: &str,
) -> Result<Map<String, Value>, LaunchPolicyError> {
    let object = object_or_error(value, field)?;
    let mut normalized = Map::new();
    for (key, item) in object {
        if !POLICY_FIELDS.contains(&key.as_str()) {
            return Err(LaunchPolicyError::UnknownField {
                field: field.to_string(),
                key: key.clone(),
            });
        }
        if item.is_null() {
            continue;
        }
        object_or_error(item, &format!("{field}.{key}"))?;
        if key == "pool_ref" {
            validate_pool_ref(item, &format!("{field}.{key}"))?;
        }
        let mut item = item.clone();
        if key == "placement" {
            if let Some(backends) = item.get("backends").filter(|value| !value.is_null()) {
                let backends =
                    normalize_backend_list(field, Some(backends), BackendListField::Placement)?;
                item["backends"] = serde_json::to_value(backends).expect("backends serialize");
            }
        }
        normalized.insert(key.clone(), item);
    }
    let mut resolved = policy_defaults();
    deep_merge_object(&mut resolved, &normalized);
    NodeLaunchPolicy::from_value(Value::Object(resolved))?;
    Ok(normalized)
}

fn validate_pool_ref(value: &Value, field: &str) -> Result<(), LaunchPolicyError> {
    let object = object_or_error(value, field)?;
    for key in object.keys() {
        if key != "scope" && key != "name" {
            return Err(LaunchPolicyError::UnknownField {
                field: field.to_string(),
                key: key.clone(),
            });
        }
    }
    if !matches!(
        object.get("scope").and_then(Value::as_str),
        Some("personal" | "lab")
    ) {
        return Err(LaunchPolicyError::InvalidPoolScope {
            field: field.to_string(),
        });
    }
    if object
        .get("name")
        .and_then(Value::as_str)
        .is_none_or(|name| name.trim().is_empty())
    {
        return Err(LaunchPolicyError::InvalidPoolName {
            field: field.to_string(),
        });
    }
    Ok(())
}

fn object_or_error<'a>(
    value: &'a Value,
    field: &str,
) -> Result<&'a Map<String, Value>, LaunchPolicyError> {
    value
        .as_object()
        .ok_or_else(|| LaunchPolicyError::ExpectedObject {
            field: field.to_string(),
        })
}

fn deep_merge_object(base: &mut Map<String, Value>, patch: &Map<String, Value>) {
    for (key, patch_value) in patch {
        match (base.get_mut(key), patch_value) {
            (Some(Value::Object(base_object)), Value::Object(patch_object)) => {
                deep_merge_object(base_object, patch_object);
            }
            _ => {
                base.insert(key.clone(), patch_value.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolved_policies_require_nullable_fields_in_persisted_state() {
        let resolved = NodeLaunchPolicy::default().to_value();
        for (section, field) in [
            ("resolution_policy", "from_run"),
            ("placement", "backends"),
            ("placement", "max_execution_s"),
            ("placement", "unschedulable_timeout_s"),
        ] {
            let mut corrupt = resolved.clone();
            corrupt[section].as_object_mut().unwrap().remove(field);
            assert!(
                NodeLaunchPolicy::from_value(corrupt).is_err(),
                "missing {section}.{field}"
            );
        }
        assert_eq!(
            NodeLaunchPolicy::from_value(resolved).unwrap(),
            NodeLaunchPolicy::default()
        );
    }

    #[test]
    fn ordered_sparse_overlays_match_identity_and_full_node_ids() {
        let policies = ExecutionPolicies::compile(Some(&json!({
            "defaults": {"placement": {"queue_timeout_s": 120}},
            "overrides": [
                {"block": {"repo_url": "https://github.com/acme/repo.git", "block_key": "train.py:train"}, "placement": {"priority": 3}},
                {"node": r"sweep\[[0-9]+\]/train", "pool_ref": {"scope": "lab", "name": "gpu"}},
                {"node": r"sweep\[0\]/train", "placement": {"priority": 1}},
                {"node": r"sweep\[0\]/train", "placement": {"max_execution_s": 60}}
            ]
        }))).unwrap();
        let block = Some(("github.com/acme/repo", "train.py:train"));
        let first = policies.resolve("sweep[0]/train", block).unwrap();
        assert_eq!(first.pool_ref.name, "gpu");
        assert_eq!(first.placement.priority, 1);
        assert_eq!(first.placement.queue_timeout_s, 120);
        assert_eq!(first.placement.max_execution_s, Some(60));
        assert_eq!(
            policies
                .resolve("sweep[1]/train", block)
                .unwrap()
                .placement
                .priority,
            3
        );
        for id in ["parent/sweep[0]/train", "sweep[0]/train_2", "sweep0/train"] {
            assert_eq!(
                policies.resolve(id, block).unwrap().pool_ref.name,
                "default",
                "{id}"
            );
        }
        assert_eq!(
            policies
                .resolve("train", Some(("other/repo", "train.py:train")))
                .unwrap()
                .placement
                .priority,
            5
        );
        // Stored rules remain sparse and ordered, including repeated selectors.
        let stored = serde_json::to_value(&policies).unwrap();
        assert!(stored["overrides"][1].get("placement").is_none());
        let restored: ExecutionPolicies = serde_json::from_value(stored).unwrap();
        restored.validate().unwrap();
        assert_eq!(restored.resolve("sweep[0]/train", block).unwrap(), first);
    }

    #[test]
    fn node_selectors_apply_to_expanders_and_unknown_future_children() {
        let policies = ExecutionPolicies::compile(Some(&json!({"overrides": [
            {"node": "map", "placement": {"priority": 1}},
            {"node": "runtime/.*/root", "placement": {"priority": 2}}
        ]})))
        .unwrap();
        assert_eq!(policies.resolve("map", None).unwrap().placement.priority, 1);
        assert_eq!(
            policies
                .resolve("map[0]/child", None)
                .unwrap()
                .placement
                .priority,
            5
        );
        assert_eq!(
            policies
                .resolve("runtime/new-id/root", None)
                .unwrap()
                .placement
                .priority,
            2
        );
    }

    #[test]
    fn null_clears_only_nullable_fields_and_omission_inherits() {
        let policies = ExecutionPolicies::compile(Some(&json!({
            "defaults": {
                "placement": {"queue_timeout_s": 120, "max_execution_s": 60, "unschedulable_timeout_s": 30, "backends": ["docker"]},
                "resolution_policy": {"mode": "seed", "from_run": "11111111-2222-4333-8444-555555555555"}
            },
            "overrides": [{"node": "load",
                "placement": {"priority": 7, "max_execution_s": null, "backends": null},
                "resolution_policy": {"from_run": null}
            }]
        }))).unwrap();
        let policy = policies.resolve("load", None).unwrap();
        assert_eq!(policy.placement.priority, 7);
        assert_eq!(policy.placement.queue_timeout_s, 120);
        assert_eq!(policy.placement.max_execution_s, None);
        assert_eq!(policy.placement.backends, None);
        assert_eq!(policy.placement.unschedulable_timeout_s, Some(30));
        assert_eq!(policy.resolution_policy.from_run, None);
        assert_eq!(policy.resolution_policy.mode, crate::ResolutionPolicy::Seed);
    }

    #[test]
    fn rejects_invalid_selectors_and_retired_shapes() {
        for entry in [
            json!({}),
            json!({"node": ""}),
            json!({"node": "["}),
            json!({"repo_url": "example.com/repo"}),
            json!({"block_key": "train.py:train"}),
            json!({"block": {"repo_url": "example.com/repo", "block_key": "train.py:train"}, "node": "train"}),
            json!({"node": "train", "policy": {"placement": {"priority": 2}}}),
            json!({"node": "train", "pool_ref": {"scope": "team", "name": "gpu"}}),
        ] {
            assert!(
                ExecutionPolicies::compile(Some(&json!({"overrides": [entry.clone()]}))).is_err(),
                "{entry}"
            );
        }
        for value in [
            json!({"nodes": {}}),
            json!({"node_overrides": {}}),
            json!({"block_overrides": []}),
            json!({"default_launch_policy": {}}),
        ] {
            assert!(ExecutionPolicies::compile(Some(&value)).is_err(), "{value}");
        }
    }

    #[test]
    fn admission_rejects_semantic_ranges_and_accepts_every_numeric_bound() {
        for (field, low, high) in [
            ("priority", 0, 100),
            ("queue_timeout_s", 1, i32::MAX),
            ("system_retry_limit", 0, 100),
            ("block_retry_limit", 0, 100),
            ("max_execution_s", 1, i32::MAX),
            ("runner_reconnect_grace_s", 0, 86400),
            ("unschedulable_timeout_s", 0, i32::MAX),
        ] {
            for value in [i64::from(low), i64::from(high)] {
                validate_policy_overlay(&json!({"placement": {field: value}}), "policy").unwrap();
            }
            for value in [i64::from(low) - 1, i64::from(high) + 1, i64::from(u32::MAX)] {
                assert!(
                    validate_policy_overlay(&json!({"placement": {field: value}}), "policy")
                        .is_err(),
                    "{field}={value}"
                );
            }
        }
        for field in [
            "priority",
            "queue_timeout_s",
            "system_retry_limit",
            "block_retry_limit",
            "runner_reconnect_grace_s",
        ] {
            assert!(
                validate_policy_overlay(&json!({"placement": {field: null}}), "policy").is_err()
            );
            assert!(
                validate_policy_overlay(&json!({"placement": {field: true}}), "policy").is_err()
            );
        }
    }

    #[test]
    fn placement_backends_may_only_narrow_authored_capabilities() {
        let environment = json!({"backends": [" Docker ", "process", "docker"]});
        assert_eq!(
            effective_backend_preferences(
                "load",
                environment.get("backends"),
                Some(&json!([" PROCESS ", "docker", "process"])),
            )
            .expect("selection is normalized without losing order"),
            vec![ExecutionBackend::Process, ExecutionBackend::Docker]
        );
        assert_eq!(
            effective_backend_preferences("load", environment.get("backends"), None)
                .expect("authored order is the default"),
            vec![ExecutionBackend::Docker, ExecutionBackend::Process]
        );
        validate_policy_backend_subset(
            "load",
            &environment,
            &json!({"placement": {"backends": ["docker"]}}),
        )
        .expect("declared subset is valid");
        validate_policy_backend_subset(
            "load",
            &environment,
            &json!({"placement": {"backends": null}}),
        )
        .expect("null preserves authored order");

        let widening = validate_policy_backend_subset(
            "load",
            &json!({"backends": ["process"]}),
            &json!({"placement": {"backends": ["docker"]}}),
        )
        .expect_err("profile must not add a container backend");
        assert_eq!(
            widening,
            LaunchPolicyError::PlacementBackendsNotSubset {
                node_id: "load".to_string(),
                backends: "docker".to_string()
            }
        );

        let empty = validate_policy_backend_subset(
            "load",
            &environment,
            &json!({"placement": {"backends": []}}),
        )
        .expect_err("an explicit selection must be non-empty");
        assert_eq!(
            empty,
            LaunchPolicyError::InvalidPlacementBackends {
                node_id: "load".to_string()
            }
        );

        let unsupported = effective_backend_preferences(
            "load",
            environment.get("backends"),
            Some(&json!(["future", "docker", "future"])),
        )
        .expect_err("unknown backends must name the invalid capability");
        assert_eq!(
            unsupported,
            LaunchPolicyError::UnsupportedExecutionBackends {
                node_id: "load".to_string(),
                field: "placement.backends".to_string(),
                backends: "future".to_string(),
            }
        );
    }

    #[test]
    fn block_retries_default_to_zero_and_resolve_from_the_frozen_profile() {
        let defaults = ExecutionPolicies::compile(None).unwrap();
        assert_eq!(defaults.defaults.placement.block_retry_limit, 0);
        let policies = ExecutionPolicies::compile(Some(&serde_json::json!({
            "defaults": {"placement": {"block_retry_limit": 2}},
            "overrides": [{"node": "train", "placement": {"block_retry_limit": 1}}]
        })))
        .unwrap();
        assert_eq!(
            policies
                .resolve("train", None)
                .unwrap()
                .placement
                .block_retry_limit,
            1
        );
        assert_eq!(
            policies
                .resolve("train/child", None)
                .unwrap()
                .placement
                .block_retry_limit,
            2
        );
        let captured: ExecutionPolicies =
            serde_json::from_value(serde_json::to_value(&policies).unwrap()).unwrap();
        assert_eq!(captured, policies);
    }
}
