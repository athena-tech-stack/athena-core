//! Trusted session-tool classification.
//!
//! The checked-in catalog manifest is the release-owned source shared with the
//! runtime worker. This module derives typed policy facts from the tool name
//! and input in model output; the worker does not supply authorization or
//! routing semantics.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::OnceLock,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

mod command_policy;
use command_policy::project_repo_command;
mod lab_authorization;
pub use lab_authorization::{
    lab_mcp_tools_for_actions, tool_accepts_explicit_lab_id, tool_call_required_lab_action,
    tool_discovery_lab_action, tool_supports_lab_credential,
};
mod scope;
use scope::input_schema_for_surface;
pub use scope::ExternalToolScope;

const SESSION_TOOL_CATALOG_SHA256: &str = env!("ATHENA_SESSION_TOOL_CATALOG_SHA256");
const SESSION_TOOL_CATALOG_JSON: &str = include_str!("../catalog/session_tool_catalog.json");
const SESSION_TOOL_OUTPUT_SCHEMAS_JSON: &str =
    include_str!("../catalog/session_tool_output_schemas.json");
const SESSION_CONTEXT_PRESSURE_JSON: &str =
    include_str!("../catalog/session_context_pressure.json");

/// Canonical provider-context skill catalog. The runtime-worker copy is a
/// checked generated projection for Python package isolation.
pub const SESSION_SKILL_CATALOG_JSON: &str = include_str!("../catalog/session_skill_catalog.json");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolMutationTier {
    ReadOnly,
    Mutating,
    Destructive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolConcurrency {
    ParallelSafe,
    Serial,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutorSurface {
    SessionServer,
    Daemon,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolDispatchTarget {
    None,
    SessionAttachment,
    DiscoverySource,
    WorkflowSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExposure {
    Stable,
    Deferred,
}

/// Model-facing adapters allowed to expose and invoke a capability. This is
/// independent of execution location and deferred provider-context loading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSurface {
    SessionAgent,
    Mcp,
}

/// Authorization, scheduling, and routing facts derived by the trusted Rust
/// classifier. Dynamic target lists are derived from the concrete tool input.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ToolInvocationMeta {
    pub mutation_tier: ToolMutationTier,
    pub concurrency: ToolConcurrency,
    pub executor_surface: ToolExecutorSurface,
    pub dispatch_target: ToolDispatchTarget,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command_patterns: Vec<String>,
}

impl ToolInvocationMeta {
    pub const fn requires_daemon(&self) -> bool {
        matches!(self.executor_surface, ToolExecutorSurface::Daemon)
    }

    pub fn into_value(self) -> Value {
        serde_json::to_value(self).expect("typed tool metadata must serialize")
    }

    pub fn from_value(value: &Value) -> Result<Self, String> {
        serde_json::from_value(value.clone())
            .map_err(|error| format!("invalid durable tool invocation metadata: {error}"))
    }
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum SessionToolInputError {
    #[error("unknown session tool: {0}")]
    UnknownTool(String),
    #[error("invalid input for session tool '{tool_name}': {message}")]
    InvalidInput { tool_name: String, message: String },
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum SessionToolOutputError {
    #[error("unknown session tool: {0}")]
    UnknownTool(String),
    #[error("invalid output for session tool '{tool_name}': {message}")]
    InvalidOutput { tool_name: String, message: String },
}

impl SessionToolInputError {
    /// Stable message persisted as the denied tool call's input error.
    pub fn input_error_message(&self) -> String {
        match self {
            Self::UnknownTool(name) => format!("Unknown session tool: {name}"),
            Self::InvalidInput { message, .. } => message.clone(),
        }
    }
}

#[derive(Debug)]
struct SessionToolCatalog {
    catalog_version: u32,
    command_policy: CommandPolicy,
    tools: Vec<SessionToolDescriptor>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionToolCatalogSource {
    catalog_version: u32,
    schema_fragments: BTreeMap<String, Value>,
    output_contracts: BTreeMap<String, String>,
    command_policy: CommandPolicy,
    tools: Vec<SessionToolDescriptor>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionToolOutputSchemas {
    contracts: BTreeMap<String, String>,
    schemas: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionContextPressureProjection {
    bytes_per_estimated_token: usize,
    static_context_bytes: usize,
    deferred_tools: Vec<DeferredToolContextBytes>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredToolContextBytes {
    name: String,
    revision: String,
    context_bytes: usize,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct CommandPolicy {
    read_only_prefixes: Vec<Vec<String>>,
    destructive_prefixes: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct SessionToolDescriptor {
    tool_id: String,
    name: String,
    description: String,
    input_schema: Value,
    #[serde(skip)]
    output_schema: Value,
    invocation: ToolInvocationMeta,
    input_projection: Option<InputProjection>,
    exposure: ToolExposure,
    surfaces: BTreeSet<ToolSurface>,
    external_scope: ExternalToolScope,
    revision: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SessionToolRecord {
    pub tool_id: String,
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub output_schema: Value,
    pub exposure: ToolExposure,
    pub surfaces: BTreeSet<ToolSurface>,
    pub external_scope: ExternalToolScope,
    pub revision: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SessionToolSearchMatch {
    pub tool_id: String,
    pub name: String,
    pub description: String,
    pub revision: String,
    pub score: f64,
}

/// A descriptor-selected projection. The classifier switches only on the
/// projection kind declared by the manifest, never on a tool name.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum InputProjection {
    RepoCommand {
        input_field: String,
    },
    Action {
        input_field: String,
        cases: BTreeMap<String, ActionInvocationProjection>,
    },
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ActionInvocationProjection {
    mutation_tier: ToolMutationTier,
    concurrency: ToolConcurrency,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dispatch_target: Option<ToolDispatchTarget>,
}

fn catalog() -> &'static SessionToolCatalog {
    static CATALOG: OnceLock<SessionToolCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let source: SessionToolCatalogSource = serde_json::from_str(SESSION_TOOL_CATALOG_JSON)
            .expect("canonical session-tool catalog must be valid");
        let catalog = expand_catalog_fragments(source)
            .expect("canonical session-tool catalog fragments must be valid");
        assert_eq!(
            catalog.catalog_version, 3,
            "canonical session-tool catalog version must be supported"
        );
        let mut tool_ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        for descriptor in &catalog.tools {
            assert!(
                tool_ids.insert(descriptor.tool_id.as_str())
                    && names.insert(descriptor.name.as_str()),
                "canonical session-tool identities must be unique"
            );
            assert_eq!(
                descriptor.revision,
                computed_tool_revision(descriptor, &catalog.command_policy),
                "canonical session-tool revision does not match its schema and trusted classification"
            );
        }
        catalog
    })
}

fn expand_catalog_fragments(
    source: SessionToolCatalogSource,
) -> Result<SessionToolCatalog, String> {
    if source.schema_fragments.is_empty() {
        return Err("schema_fragments must be a non-empty object".to_string());
    }
    for (name, fragment) in &source.schema_fragments {
        if !valid_fragment_name(name) {
            return Err(format!("invalid schema fragment name: {name:?}"));
        }
        if !fragment.is_object() {
            return Err(format!("schema_fragments.{name} must be an object"));
        }
        expand_fragment_node(
            &serde_json::json!({"$fragment": name}),
            &source.schema_fragments,
            &format!("schema_fragments.{name}"),
            &mut Vec::new(),
            &mut BTreeSet::new(),
        )?;
    }

    let output_projection: SessionToolOutputSchemas =
        serde_json::from_str(SESSION_TOOL_OUTPUT_SCHEMAS_JSON)
            .map_err(|error| format!("generated output schemas must be valid: {error}"))?;
    if source.output_contracts != output_projection.contracts {
        return Err(
            "generated output-schema references do not match the canonical catalog".to_string(),
        );
    }

    let mut output_schemas = output_projection.schemas;
    let tool_ids = source
        .tools
        .iter()
        .map(|descriptor| descriptor.tool_id.as_str())
        .collect::<BTreeSet<_>>();
    let output_tool_ids = output_schemas
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if tool_ids != output_tool_ids {
        return Err("generated output schemas must cover the exact tool catalog".to_string());
    }

    let mut used = BTreeSet::new();
    let mut tools = source.tools;
    for (index, descriptor) in tools.iter_mut().enumerate() {
        if descriptor.surfaces.is_empty() {
            return Err(format!("tools[{index}].surfaces must not be empty"));
        }
        descriptor.input_schema = expand_fragment_node(
            &descriptor.input_schema,
            &source.schema_fragments,
            &format!("tools[{index}].input_schema"),
            &mut Vec::new(),
            &mut used,
        )?;
        if let ExternalToolScope::LabOrSession { lab_input_schema } = &mut descriptor.external_scope
        {
            *lab_input_schema = expand_fragment_node(
                lab_input_schema,
                &source.schema_fragments,
                &format!("tools[{index}].external_scope.lab_input_schema"),
                &mut Vec::new(),
                &mut used,
            )?;
        }
        descriptor.output_schema = output_schemas
            .remove(&descriptor.tool_id)
            .expect("exact output-schema identity was checked");
        if !descriptor.output_schema.is_object() {
            return Err(format!(
                "output schema for {} must be an object",
                descriptor.tool_id
            ));
        }
    }

    let unused = source
        .schema_fragments
        .keys()
        .filter(|name| !used.contains(*name))
        .cloned()
        .collect::<Vec<_>>();
    if !unused.is_empty() {
        return Err(format!("unused schema fragments: {unused:?}"));
    }

    Ok(SessionToolCatalog {
        catalog_version: source.catalog_version,
        command_policy: source.command_policy,
        tools,
    })
}

fn expand_fragment_node(
    value: &Value,
    fragments: &BTreeMap<String, Value>,
    path: &str,
    stack: &mut Vec<String>,
    used: &mut BTreeSet<String>,
) -> Result<Value, String> {
    match value {
        Value::Array(values) => values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                expand_fragment_node(value, fragments, &format!("{path}[{index}]"), stack, used)
            })
            .collect(),
        Value::Object(fields) => {
            if let Some(reference) = fields.get("$fragment") {
                if fields.len() != 1 {
                    return Err(format!(
                        "{path} fragment reference must contain exactly $fragment"
                    ));
                }
                let Some(name) = reference.as_str().filter(|name| !name.is_empty()) else {
                    return Err(format!("{path}.$fragment must be a non-empty string"));
                };
                if !valid_fragment_name(name) {
                    return Err(format!("{path}.$fragment is not a valid fragment name"));
                }
                let Some(fragment) = fragments.get(name) else {
                    return Err(format!("{path} references unknown fragment: {name}"));
                };
                if stack.iter().any(|current| current == name) {
                    let mut cycle = stack.clone();
                    cycle.push(name.to_string());
                    return Err(format!(
                        "{path} contains a fragment cycle: {}",
                        cycle.join(" -> ")
                    ));
                }
                used.insert(name.to_string());
                stack.push(name.to_string());
                let expanded = expand_fragment_node(
                    fragment,
                    fragments,
                    &format!("schema_fragments.{name}"),
                    stack,
                    used,
                );
                stack.pop();
                expanded
            } else {
                fields
                    .iter()
                    .map(|(key, value)| {
                        expand_fragment_node(
                            value,
                            fragments,
                            &format!("{path}.{key}"),
                            stack,
                            used,
                        )
                        .map(|value| (key.clone(), value))
                    })
                    .collect()
            }
        }
        _ => Ok(value.clone()),
    }
}

fn valid_fragment_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    matches!(bytes.next(), Some(b'a'..=b'z'))
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn context_pressure_projection() -> &'static SessionContextPressureProjection {
    static PROJECTION: OnceLock<SessionContextPressureProjection> = OnceLock::new();
    PROJECTION.get_or_init(|| {
        let projection: SessionContextPressureProjection =
            serde_json::from_str(SESSION_CONTEXT_PRESSURE_JSON)
                .expect("generated session context pressure must be valid");
        assert_eq!(
            projection.bytes_per_estimated_token, 4,
            "session context pressure must use four UTF-8 bytes per estimated token"
        );
        assert!(
            projection.static_context_bytes > 0,
            "session context pressure must include static provider context"
        );

        let expected = catalog()
            .tools
            .iter()
            .filter(|tool| {
                tool.surfaces.contains(&ToolSurface::SessionAgent)
                    && tool.exposure == ToolExposure::Deferred
            })
            .map(|tool| (tool.name.as_str(), tool.revision.as_str()))
            .collect::<BTreeMap<_, _>>();
        let mut actual = BTreeMap::new();
        for tool in &projection.deferred_tools {
            assert!(
                tool.context_bytes > 0,
                "deferred tool context pressure must be positive"
            );
            assert_eq!(
                expected.get(tool.name.as_str()),
                Some(&tool.revision.as_str()),
                "deferred tool context pressure must match the canonical name and revision"
            );
            assert!(
                actual
                    .insert(tool.name.as_str(), tool.revision.as_str())
                    .is_none(),
                "deferred tool context pressure identities must be unique"
            );
        }
        assert_eq!(
            actual, expected,
            "generated context pressure must cover every deferred tool"
        );
        projection
    })
}

/// Shared byte-to-token heuristic generated with the provider context projection.
pub fn session_context_bytes_per_estimated_token() -> usize {
    context_pressure_projection().bytes_per_estimated_token
}

/// Exact generated static provider-context bytes for the sampled visible tool set.
pub fn session_context_static_bytes(visible_tool_revisions: &BTreeMap<String, String>) -> usize {
    let projection = context_pressure_projection();
    projection
        .deferred_tools
        .iter()
        .filter(|tool| visible_tool_revisions.get(&tool.name) == Some(&tool.revision))
        .fold(projection.static_context_bytes, |bytes, tool| {
            bytes.saturating_add(tool.context_bytes)
        })
}

/// Convert serialized UTF-8 context bytes with the shared ceiling estimate.
pub fn estimated_session_context_tokens(bytes: usize) -> i64 {
    let bytes_per_token = session_context_bytes_per_estimated_token();
    let estimated = bytes.saturating_add(bytes_per_token - 1) / bytes_per_token;
    i64::try_from(estimated).unwrap_or(i64::MAX)
}

/// Exact release identity required from every runtime worker at Hello.
pub const fn session_tool_catalog_hash() -> &'static str {
    SESSION_TOOL_CATALOG_SHA256
}

fn computed_tool_revision(
    descriptor: &SessionToolDescriptor,
    command_policy: &CommandPolicy,
) -> String {
    let classification_policy = match &descriptor.input_projection {
        Some(InputProjection::RepoCommand { .. }) => Some(command_policy),
        Some(InputProjection::Action { .. }) | None => None,
    };
    let payload = serde_json::json!({
        "tool_id": descriptor.tool_id,
        "name": descriptor.name,
        "description": descriptor.description,
        "input_schema": descriptor.input_schema,
        "output_schema": descriptor.output_schema,
        "invocation": descriptor.invocation,
        "input_projection": descriptor.input_projection,
        "exposure": descriptor.exposure,
        "surfaces": descriptor.surfaces,
        "external_scope": descriptor.external_scope,
        "classification_policy": classification_policy,
    });
    let encoded = crate::canonical_json_bytes(&payload)
        .expect("canonical tool revision payload must serialize");
    format!("sha256:{:x}", Sha256::digest(encoded))
}

fn tool_record(descriptor: &SessionToolDescriptor) -> SessionToolRecord {
    SessionToolRecord {
        tool_id: descriptor.tool_id.clone(),
        name: descriptor.name.clone(),
        description: descriptor.description.clone(),
        input_schema: descriptor.input_schema.clone(),
        output_schema: descriptor.output_schema.clone(),
        exposure: descriptor.exposure,
        surfaces: descriptor.surfaces.clone(),
        external_scope: descriptor.external_scope.clone(),
        revision: descriptor.revision.clone(),
    }
}

/// Canonical release-owned tool names in provider-catalog order.
pub fn session_tool_catalog_names() -> Vec<&'static str> {
    catalog()
        .tools
        .iter()
        .filter(|descriptor| descriptor.surfaces.contains(&ToolSurface::SessionAgent))
        .map(|descriptor| descriptor.name.as_str())
        .collect()
}

/// Provider-facing records for all tools. Executor bindings and trusted
/// invocation metadata deliberately remain private to this crate.
pub fn session_tool_catalog_records() -> Vec<SessionToolRecord> {
    tool_catalog_records(ToolSurface::SessionAgent)
}

/// Project the canonical catalog for one trusted adapter. Surface membership is
/// checked again by invocation validation; discovery alone is not admission.
pub fn tool_catalog_records(surface: ToolSurface) -> Vec<SessionToolRecord> {
    catalog()
        .tools
        .iter()
        .filter(|descriptor| descriptor.surfaces.contains(&surface))
        .map(|descriptor| {
            let mut record = tool_record(descriptor);
            record.input_schema = input_schema_for_surface(descriptor, surface);
            record
        })
        .collect()
}

/// Exact identity of one provider-visible tool name.
pub fn session_tool_record(name: &str) -> Option<SessionToolRecord> {
    catalog()
        .tools
        .iter()
        .find(|descriptor| {
            descriptor.name == name && descriptor.surfaces.contains(&ToolSurface::SessionAgent)
        })
        .map(tool_record)
}

pub fn stable_session_tool_records() -> Vec<SessionToolRecord> {
    catalog()
        .tools
        .iter()
        .filter(|descriptor| {
            descriptor.surfaces.contains(&ToolSurface::SessionAgent)
                && descriptor.exposure == ToolExposure::Stable
        })
        .map(tool_record)
        .collect()
}

/// Resolve the exact tool-name/revision set made visible for one sampled
/// context. Stable tools are always present. Deferred tools are admitted only
/// by canonical activation records whose id, name, and revision still match
/// this release's registry.
pub fn activated_session_tool_records<'a>(
    activation_payloads: impl IntoIterator<Item = &'a Value>,
) -> Vec<SessionToolRecord> {
    let mut activated = BTreeMap::new();
    for payload in activation_payloads {
        let Some(records) = payload
            .get("active_tools")
            .or_else(|| payload.get("activated_tools"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        for record in records {
            let (Some(tool_id), Some(name), Some(revision)) = (
                record.get("tool_id").and_then(Value::as_str),
                record.get("name").and_then(Value::as_str),
                record.get("revision").and_then(Value::as_str),
            ) else {
                continue;
            };
            let Some(descriptor) = catalog().tools.iter().find(|descriptor| {
                descriptor.surfaces.contains(&ToolSurface::SessionAgent)
                    && descriptor.exposure == ToolExposure::Deferred
                    && descriptor.tool_id == tool_id
                    && descriptor.name == name
                    && descriptor.revision == revision
            }) else {
                continue;
            };
            activated.insert(descriptor.tool_id.clone(), tool_record(descriptor));
        }
    }
    activated.into_values().collect()
}

pub fn visible_session_tool_revisions<'a>(
    activation_payloads: impl IntoIterator<Item = &'a Value>,
) -> BTreeMap<String, String> {
    let mut visible = catalog()
        .tools
        .iter()
        .filter(|descriptor| {
            descriptor.surfaces.contains(&ToolSurface::SessionAgent)
                && descriptor.exposure == ToolExposure::Stable
        })
        .map(|descriptor| (descriptor.name.clone(), descriptor.revision.clone()))
        .collect::<BTreeMap<_, _>>();
    for record in activated_session_tool_records(activation_payloads) {
        visible.insert(record.name, record.revision);
    }
    visible
}

/// Search the deferred capability catalog with a compact BM25 ranker. Search
/// returns identities and revisions only; a later provider sample receives the
/// full schemas from the release-owned catalog.
pub fn search_deferred_session_tools(query: &str, limit: usize) -> Vec<SessionToolSearchMatch> {
    let query_terms = tokenize_search_text(query);
    if query_terms.is_empty() || limit == 0 {
        return Vec::new();
    }
    let documents = catalog()
        .tools
        .iter()
        .filter(|descriptor| {
            descriptor.surfaces.contains(&ToolSurface::SessionAgent)
                && descriptor.exposure == ToolExposure::Deferred
        })
        .map(|descriptor| {
            let text = format!(
                "{} {} {}",
                descriptor.tool_id, descriptor.name, descriptor.description
            );
            (descriptor, tokenize_search_text(&text))
        })
        .collect::<Vec<_>>();
    if documents.is_empty() {
        return Vec::new();
    }
    let average_length = documents
        .iter()
        .map(|(_, terms)| terms.len() as f64)
        .sum::<f64>()
        / documents.len() as f64;
    let mut ranked = documents
        .iter()
        .filter_map(|(descriptor, terms)| {
            let mut score = 0.0;
            for query_term in &query_terms {
                let frequency = terms.iter().filter(|term| *term == query_term).count() as f64;
                if frequency == 0.0 {
                    continue;
                }
                let document_frequency = documents
                    .iter()
                    .filter(|(_, candidate)| candidate.iter().any(|term| term == query_term))
                    .count() as f64;
                let inverse_document_frequency = (1.0
                    + (documents.len() as f64 - document_frequency + 0.5)
                        / (document_frequency + 0.5))
                    .ln();
                const K1: f64 = 1.2;
                const B: f64 = 0.75;
                let length = terms.len() as f64;
                score += inverse_document_frequency * frequency * (K1 + 1.0)
                    / (frequency + K1 * (1.0 - B + B * length / average_length.max(1.0)));
            }
            (score > 0.0).then(|| SessionToolSearchMatch {
                tool_id: descriptor.tool_id.clone(),
                name: descriptor.name.clone(),
                description: descriptor.description.clone(),
                revision: descriptor.revision.clone(),
                score,
            })
        })
        .collect::<Vec<_>>();
    ranked.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.name.cmp(&right.name))
    });
    ranked.truncate(limit);
    ranked
}

fn tokenize_search_text(text: &str) -> Vec<String> {
    text.split(|character: char| !character.is_ascii_alphanumeric())
        .map(str::trim)
        .filter(|term| !term.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
}

/// Validate and classify one concrete invocation using one release-owned tool
/// descriptor. Validation and authorization metadata therefore cannot drift or
/// be supplied independently by a runtime worker.
pub fn validate_and_classify_session_tool(
    tool_name: &str,
    tool_input: &Value,
) -> Result<ToolInvocationMeta, SessionToolInputError> {
    validate_and_classify_tool(ToolSurface::SessionAgent, tool_name, tool_input)
}

/// Validate surface admission and the shared operation contract together.
/// The adapter supplies `surface`; it must never come from tool arguments.
pub fn validate_and_classify_tool(
    surface: ToolSurface,
    tool_name: &str,
    tool_input: &Value,
) -> Result<ToolInvocationMeta, SessionToolInputError> {
    let catalog = catalog();
    let descriptor = catalog
        .tools
        .iter()
        .find(|descriptor| descriptor.name == tool_name && descriptor.surfaces.contains(&surface))
        .ok_or_else(|| SessionToolInputError::UnknownTool(tool_name.to_string()))?;

    let schema = input_schema_for_surface(descriptor, surface);
    if let Err(error) = crate::validate_json_schema(tool_input, &schema) {
        let message = friendly_input_schema_error(error.message(), &schema);
        return Err(SessionToolInputError::InvalidInput {
            tool_name: tool_name.to_string(),
            message,
        });
    }

    let mut meta = descriptor.invocation.clone();
    if let Some(projection) = &descriptor.input_projection {
        if let Err(message) =
            apply_input_projection(&mut meta, projection, tool_input, &catalog.command_policy)
        {
            return Err(SessionToolInputError::InvalidInput {
                tool_name: tool_name.to_string(),
                message,
            });
        }
    }
    Ok(meta)
}

fn friendly_input_schema_error(message: &str, schema: &Value) -> String {
    if message == "$ must match exactly one allowed shape" {
        let singleton_fields = schema
            .get("oneOf")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|branch| {
                let required = branch.get("required")?.as_array()?;
                (required.len() == 1)
                    .then(|| required[0].as_str())
                    .flatten()
            })
            .collect::<BTreeSet<_>>();
        if singleton_fields == BTreeSet::from(["run_id", "run_number"]) {
            return "Provide exactly one of run_id or run_number.".to_string();
        }
    }
    message.to_string()
}

/// Validate one successful tool result against the same release-owned contract
/// projected to every model provider.
pub fn validate_session_tool_output(
    tool_name: &str,
    output: &Value,
) -> Result<(), SessionToolOutputError> {
    let descriptor = catalog()
        .tools
        .iter()
        .find(|descriptor| descriptor.name == tool_name)
        .ok_or_else(|| SessionToolOutputError::UnknownTool(tool_name.to_string()))?;
    crate::validate_json_schema(output, &descriptor.output_schema).map_err(|error| {
        SessionToolOutputError::InvalidOutput {
            tool_name: tool_name.to_string(),
            message: error.message().to_string(),
        }
    })
}

/// Validate the complete inspection view before its adapter selects a path
/// or defers large values. Its schemas are bundled with the model-facing output
/// contract; partial pages remain governed by the existing envelope validator.
pub fn validate_tool_inspection_document(
    tool_name: &str,
    view: &str,
    document: &Value,
) -> Result<(), SessionToolOutputError> {
    let views = match tool_name {
        "athena_run_get" => "RunInspectionViews",
        "athena_compute" => "ComputeInspectionViews",
        "athena_repo" => "RepoInspectionViews",
        "athena_compute_pool" => "ComputePoolInspectionViews",
        "athena_get_discovery" => "DiscoveryInspectionViews",
        "athena_run_plan" => "RunPreviewViews",
        "athena_inspector" => "InspectorInspectionViews",
        _ => return Err(SessionToolOutputError::UnknownTool(tool_name.to_string())),
    };
    let descriptor = catalog()
        .tools
        .iter()
        .find(|descriptor| descriptor.name == tool_name)
        .ok_or_else(|| SessionToolOutputError::UnknownTool(tool_name.to_string()))?;
    let root = &descriptor.output_schema;
    let schema = root
        .pointer(&format!("/$defs/{views}/properties"))
        .and_then(|views| views.get(view))
        .ok_or_else(|| SessionToolOutputError::InvalidOutput {
            tool_name: tool_name.to_string(),
            message: format!("inspection view '{view}' has no document contract"),
        })?;
    crate::json_schema::validate_json_schema_with_root(document, schema, root).map_err(|error| {
        SessionToolOutputError::InvalidOutput {
            tool_name: tool_name.to_string(),
            message: format!("inspection view '{view}': {error}"),
        }
    })
}

fn apply_input_projection(
    meta: &mut ToolInvocationMeta,
    projection: &InputProjection,
    tool_input: &Value,
    command_policy: &CommandPolicy,
) -> Result<(), String> {
    match projection {
        InputProjection::RepoCommand { input_field } => {
            project_repo_command(meta, tool_input.get(input_field), command_policy)?;
        }
        InputProjection::Action { input_field, cases } => {
            let action = tool_input
                .get(input_field)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("$.{input_field} must be string"))?;
            let projection = cases
                .get(action)
                .ok_or_else(|| format!("$.{input_field} has no classification policy"))?;
            meta.mutation_tier = projection.mutation_tier;
            meta.concurrency = projection.concurrency;
            if let Some(dispatch_target) = projection.dispatch_target {
                meta.dispatch_target = dispatch_target;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod metric_tests;

#[cfg(test)]
mod image_build_tests;

#[cfg(test)]
mod note_tests;

#[cfg(test)]
mod scope_tests;
