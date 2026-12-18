//! Native discovery registry and snapshot semantics.
//!
//! Language SDKs own reflection. Protobuf owns the scanner and endpoint wire.
//! This module is the transport-neutral admission boundary used by the Rust
//! endpoint and server. Persistence may serialize this model, but generated
//! messages and raw registry JSON never become the application model.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::logical_value::EncodedValue;
use crate::workflow_model::{
    validate_discovery_key, validate_identifier, CallSource, NamedValueExpression, ValueExpression,
    WorkflowIr, WorkflowNode, WorkflowNodeKind, WorkflowSpec,
};

pub const REGISTRY_REVISION_V2: u32 = 2;
pub const DISCOVERY_STORAGE_PROJECTION_REVISION_V1: u32 = 1;
pub const BLOCK_CONFIG_CODEC: &str = "athena.discovery.block-config.v1+json";
pub const BLOCK_CONFIG_MEDIA_TYPE: &str = "application/json";
pub const BLOCK_CONFIG_SCHEMA_URI: &str = "urn:athena:schema:discovery:block-config:1";
pub const BLOCK_CONFIG_MAX_INLINE_BYTES: usize = 8 * 1024 * 1024;
pub const CONFIG_RESOLUTION_FAILED_ERROR_CODE: &str = "config_resolution_failed";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigRef {
    pub search_path: String,
    pub config_name: String,
    pub overrides: Vec<String>,
}

impl ConfigRef {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        validate_repo_relative_path(&self.search_path, &format!("{scope}.search_path"))?;
        require_text(&self.config_name, &format!("{scope}.config_name"))?;
        for (index, value) in self.overrides.iter().enumerate() {
            require_text(value, &format!("{scope}.overrides[{index}]"))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AuthoredResourceSpec {
    pub cpu: Option<String>,
    pub memory: Option<String>,
    pub shared_memory: Option<String>,
    pub ephemeral_storage: Option<String>,
    pub gpu: u32,
    pub gpu_memory: Option<String>,
    pub accelerator_class: Option<String>,
}

impl AuthoredResourceSpec {
    pub fn validate(&self) -> Result<(), String> {
        crate::resources::validate_authored_resource_request(
            self.cpu.as_deref(),
            self.memory.as_deref(),
            self.shared_memory.as_deref(),
            self.ephemeral_storage.as_deref(),
            self.gpu,
            self.gpu_memory.as_deref(),
            self.accelerator_class.as_deref(),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImageFingerprintMode {
    ContextDigest,
    Commit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamedString {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DockerfileImageSpec {
    pub dockerfile: String,
    pub context: String,
    pub target: Option<String>,
    pub platform: String,
    /// Authored order is retained for deterministic hashing. Names are unique.
    pub build_arguments: Vec<NamedString>,
    pub fingerprint_mode: ImageFingerprintMode,
    pub context_digest: Option<String>,
}

impl Default for DockerfileImageSpec {
    fn default() -> Self {
        Self {
            dockerfile: "Dockerfile".to_owned(),
            context: ".".to_owned(),
            target: None,
            platform: "linux/amd64".to_owned(),
            build_arguments: Vec::new(),
            fingerprint_mode: ImageFingerprintMode::ContextDigest,
            context_digest: None,
        }
    }
}

impl DockerfileImageSpec {
    fn validate(&self, scope: &str) -> Result<(), String> {
        validate_repo_relative_path(&self.dockerfile, &format!("{scope}.dockerfile"))?;
        validate_repo_relative_path(&self.context, &format!("{scope}.context"))?;
        validate_optional_text(self.target.as_deref(), &format!("{scope}.target"))?;
        require_text(&self.platform, &format!("{scope}.platform"))?;
        validate_named_strings(&self.build_arguments, &format!("{scope}.build_arguments"))?;
        validate_optional_text(
            self.context_digest.as_deref(),
            &format!("{scope}.context_digest"),
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExecutionLifecycleFamily {
    /// Host-local process or container supervised directly by the endpoint.
    HostLocal,
    /// External cluster/cloud scheduler (Kubernetes, future Slurm/ECS/Modal)
    /// supervised through server-owned durable dispatch plans.
    ExternalOrchestrator,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionBackend {
    Process,
    Docker,
    Kubernetes,
}

impl ExecutionBackend {
    pub const fn lifecycle_family(self) -> ExecutionLifecycleFamily {
        match self {
            Self::Process | Self::Docker => ExecutionLifecycleFamily::HostLocal,
            Self::Kubernetes => ExecutionLifecycleFamily::ExternalOrchestrator,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "process" => Some(Self::Process),
            "docker" => Some(Self::Docker),
            "kubernetes" => Some(Self::Kubernetes),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Process => "process",
            Self::Docker => "docker",
            Self::Kubernetes => "kubernetes",
        }
    }

    pub fn is_container(self) -> bool {
        matches!(self, Self::Docker | Self::Kubernetes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockEnvironment {
    pub image: Option<String>,
    pub image_spec: Option<DockerfileImageSpec>,
    /// Scanner-normalized executable prefix. Rust never invents a
    /// language-specific executable default.
    pub executable: Vec<String>,
    pub resources: AuthoredResourceSpec,
    pub backends: Vec<ExecutionBackend>,
    pub environment_variables: Vec<NamedString>,
}

impl BlockEnvironment {
    pub fn default_backends() -> Vec<ExecutionBackend> {
        vec![ExecutionBackend::Process]
    }

    pub fn validate(&self, scope: &str) -> Result<(), String> {
        validate_optional_text(self.image.as_deref(), &format!("{scope}.image"))?;
        if self.image.is_some() && self.image_spec.is_some() {
            return Err(format!("{scope} cannot declare both image and image_spec"));
        }
        if let Some(spec) = &self.image_spec {
            spec.validate(&format!("{scope}.image_spec"))?;
        }
        if self.executable.is_empty() {
            return Err(format!("{scope}.executable must not be empty"));
        }
        for (index, argument) in self.executable.iter().enumerate() {
            require_text(argument, &format!("{scope}.executable[{index}]"))?;
        }
        self.resources
            .validate()
            .map_err(|error| format!("{scope}.{error}"))?;
        if self.backends.is_empty() {
            return Err(format!("{scope}.backends must not be empty"));
        }
        let mut backends = BTreeSet::new();
        for backend in &self.backends {
            if !backends.insert(*backend) {
                return Err(format!(
                    "{scope}.backends contains duplicate backend '{}'",
                    backend.as_str()
                ));
            }
        }
        validate_named_strings(
            &self.environment_variables,
            &format!("{scope}.environment_variables"),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockInput {
    pub name: String,
    pub source_type: String,
    pub value_type: crate::workflow_model::WorkflowValueType,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredBlock {
    pub block_key: String,
    pub name: String,
    pub inputs: Vec<BlockInput>,
    pub outputs: Vec<String>,
    pub config_ref: Option<ConfigRef>,
    pub secrets: Vec<String>,
    pub environment: BlockEnvironment,
    pub description: Option<String>,
    pub language: String,
}

impl DiscoveredBlock {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        validate_discovery_key(&self.block_key, &format!("{scope}.block_key"))?;
        require_text(&self.name, &format!("{scope}.name"))?;
        require_text(&self.language, &format!("{scope}.language"))?;
        validate_optional_text(self.description.as_deref(), &format!("{scope}.description"))?;

        let mut input_names = BTreeSet::new();
        for (index, input) in self.inputs.iter().enumerate() {
            let input_scope = format!("{scope}.inputs[{index}]");
            validate_identifier(&input.name, &format!("{input_scope}.name"))?;
            require_text(&input.source_type, &format!("{input_scope}.source_type"))?;
            if !input_names.insert(input.name.as_str()) {
                return Err(format!(
                    "{scope}.inputs contains duplicate input '{}'",
                    input.name
                ));
            }
        }
        validate_unique_identifiers(&self.outputs, &format!("{scope}.outputs"))?;
        validate_unique_nonempty(&self.secrets, &format!("{scope}.secrets"))?;
        if let Some(config_ref) = &self.config_ref {
            config_ref.validate(&format!("{scope}.config_ref"))?;
        }
        self.environment.validate(&format!("{scope}.environment"))
    }

    pub fn path_and_entrypoint(&self) -> (&str, &str) {
        self.block_key
            .rsplit_once(':')
            .expect("validated discovery block key")
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredWorkflow {
    pub workflow_key: String,
    pub name: String,
    pub spec: WorkflowSpec,
    pub description: Option<String>,
    pub language: String,
}

impl DiscoveredWorkflow {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        validate_discovery_key(&self.workflow_key, &format!("{scope}.workflow_key"))?;
        require_text(&self.name, &format!("{scope}.name"))?;
        require_text(&self.language, &format!("{scope}.language"))?;
        validate_optional_text(self.description.as_deref(), &format!("{scope}.description"))?;
        self.spec
            .validate(crate::workflow_model::WorkflowValidationMode::Complete)
            .map_err(|error| format!("{scope}.spec is invalid: {error}"))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockRegistry {
    pub registry_revision: u32,
    pub blocks: Vec<DiscoveredBlock>,
    pub workflows: Vec<DiscoveredWorkflow>,
}

impl BlockRegistry {
    pub fn try_new(
        registry_revision: u32,
        mut blocks: Vec<DiscoveredBlock>,
        mut workflows: Vec<DiscoveredWorkflow>,
    ) -> Result<Self, String> {
        blocks.sort_by(|left, right| left.block_key.cmp(&right.block_key));
        workflows.sort_by(|left, right| left.workflow_key.cmp(&right.workflow_key));
        let registry = Self {
            registry_revision,
            blocks,
            workflows,
        };
        registry.validate()?;
        Ok(registry)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.registry_revision != REGISTRY_REVISION_V2 {
            return Err(format!(
                "registry_revision must be {REGISTRY_REVISION_V2}, got {}",
                self.registry_revision
            ));
        }
        let mut keys = BTreeSet::new();
        let mut previous = None;
        for (index, block) in self.blocks.iter().enumerate() {
            block.validate(&format!("registry.blocks[{index}]"))?;
            if !keys.insert(block.block_key.as_str()) {
                return Err(format!(
                    "registry contains duplicate discovery key '{}'",
                    block.block_key
                ));
            }
            if previous.is_some_and(|previous: &str| previous > block.block_key.as_str()) {
                return Err("registry.blocks must be sorted by block_key".to_string());
            }
            previous = Some(block.block_key.as_str());
        }
        previous = None;
        for (index, workflow) in self.workflows.iter().enumerate() {
            workflow.validate(&format!("registry.workflows[{index}]"))?;
            if !keys.insert(workflow.workflow_key.as_str()) {
                return Err(format!(
                    "registry contains duplicate discovery key '{}'",
                    workflow.workflow_key
                ));
            }
            if previous.is_some_and(|previous: &str| previous > workflow.workflow_key.as_str()) {
                return Err("registry.workflows must be sorted by workflow_key".to_string());
            }
            previous = Some(workflow.workflow_key.as_str());
        }
        self.validate_local_workflow_contracts()?;
        self.validate_workflow_call_cycles()?;
        Ok(())
    }

    fn validate_local_workflow_contracts(&self) -> Result<(), String> {
        for workflow in &self.workflows {
            validate_registry_ir(
                self,
                &workflow.spec.ir,
                &BTreeMap::new(),
                &format!("workflow '{}'", workflow.workflow_key),
            )?;
        }
        Ok(())
    }

    fn validate_workflow_call_cycles(&self) -> Result<(), String> {
        let dependencies = self
            .workflows
            .iter()
            .map(|workflow| {
                let mut targets = BTreeSet::new();
                collect_local_workflow_calls(&workflow.spec.ir, &mut targets);
                (workflow.workflow_key.as_str(), targets)
            })
            .collect::<BTreeMap<_, _>>();
        let mut visiting = BTreeSet::new();
        let mut visited = BTreeSet::new();
        let mut path = Vec::new();
        for workflow_key in dependencies.keys().copied() {
            visit_workflow_dependency(
                workflow_key,
                &dependencies,
                &mut visiting,
                &mut visited,
                &mut path,
            )?;
        }
        Ok(())
    }

    pub fn block(&self, key: &str) -> Option<&DiscoveredBlock> {
        self.blocks
            .binary_search_by(|block| block.block_key.as_str().cmp(key))
            .ok()
            .map(|index| &self.blocks[index])
    }

    pub fn workflow(&self, key: &str) -> Option<&DiscoveredWorkflow> {
        self.workflows
            .binary_search_by(|workflow| workflow.workflow_key.as_str().cmp(key))
            .ok()
            .map(|index| &self.workflows[index])
    }
}

type OutputContract = Option<BTreeSet<String>>;

fn validate_registry_ir(
    registry: &BlockRegistry,
    ir: &WorkflowIr,
    inherited_outputs: &BTreeMap<String, OutputContract>,
    scope: &str,
) -> Result<(), String> {
    let mut available = inherited_outputs.clone();
    for node in &ir.nodes {
        available.insert(
            node.id.clone(),
            registry_node_outputs(registry, node, scope)?,
        );
    }

    for node in &ir.nodes {
        let node_scope = format!("{scope} node '{}'", node.id);
        validate_named_output_contracts(&node.inputs, &available, &format!("{node_scope} input"))?;
        match &node.kind {
            WorkflowNodeKind::Call(_) => {}
            WorkflowNodeKind::Branch(branch) => {
                validate_expression_output_contracts(
                    &branch.condition,
                    &available,
                    &format!("{node_scope} branch condition"),
                )?;
                validate_registry_ir(
                    registry,
                    &branch.then_ir,
                    &available,
                    &format!("{node_scope}.then"),
                )?;
                if let Some(else_ir) = &branch.else_ir {
                    validate_registry_ir(
                        registry,
                        else_ir,
                        &available,
                        &format!("{node_scope}.else"),
                    )?;
                }
            }
            WorkflowNodeKind::Map(map) => {
                validate_expression_output_contracts(
                    &map.collection,
                    &available,
                    &format!("{node_scope} map collection"),
                )?;
                validate_registry_ir(
                    registry,
                    &map.body_ir,
                    &available,
                    &format!("{node_scope}.body"),
                )?;
            }
            WorkflowNodeKind::Loop(loop_node) => {
                validate_named_output_contracts(
                    &loop_node.initial_state,
                    &available,
                    &format!("{node_scope} initial state"),
                )?;
                validate_registry_ir(
                    registry,
                    &loop_node.body_ir,
                    &available,
                    &format!("{node_scope}.body"),
                )?;
                validate_named_output_contracts(
                    &loop_node.next_state,
                    &available,
                    &format!("{node_scope} next state"),
                )?;
                validate_expression_output_contracts(
                    &loop_node.continue_condition,
                    &available,
                    &format!("{node_scope} continue condition"),
                )?;
            }
        }
    }
    validate_named_output_contracts(&ir.outputs, &available, &format!("{scope} output"))
}

fn registry_node_outputs(
    registry: &BlockRegistry,
    node: &WorkflowNode,
    scope: &str,
) -> Result<OutputContract, String> {
    match &node.kind {
        WorkflowNodeKind::Call(call) if call.code_selector.is_some() => Ok(None),
        WorkflowNodeKind::Call(call) => match &call.source {
            CallSource::Block(block_key) => {
                let block = registry.block(block_key).ok_or_else(|| {
                    format!(
                        "{scope} node '{}' references unknown local block '{}'",
                        node.id, block_key
                    )
                })?;
                validate_call_inputs(
                    node,
                    &block.block_key,
                    block
                        .inputs
                        .iter()
                        .map(|input| (input.name.as_str(), input.required)),
                    scope,
                )?;
                Ok(Some(block.outputs.iter().cloned().collect()))
            }
            CallSource::Workflow(workflow_key) => {
                let workflow = registry.workflow(workflow_key).ok_or_else(|| {
                    format!(
                        "{scope} node '{}' references unknown local workflow '{}'",
                        node.id, workflow_key
                    )
                })?;
                validate_call_inputs(
                    node,
                    &workflow.workflow_key,
                    workflow
                        .spec
                        .interface
                        .inputs
                        .iter()
                        .map(|input| (input.name.as_str(), input.required)),
                    scope,
                )?;
                Ok(Some(
                    workflow.spec.interface.outputs.iter().cloned().collect(),
                ))
            }
        },
        WorkflowNodeKind::Branch(branch) => Ok(Some(
            branch
                .then_ir
                .outputs
                .iter()
                .map(|output| output.name.clone())
                .collect(),
        )),
        WorkflowNodeKind::Map(map) => Ok(Some(
            map.body_ir
                .outputs
                .iter()
                .map(|output| output.name.clone())
                .collect(),
        )),
        WorkflowNodeKind::Loop(loop_node) => Ok(Some(
            loop_node
                .initial_state
                .iter()
                .map(|state| state.name.clone())
                .collect(),
        )),
    }
}

fn validate_call_inputs<'a>(
    node: &WorkflowNode,
    target: &str,
    expected: impl Iterator<Item = (&'a str, bool)>,
    scope: &str,
) -> Result<(), String> {
    let expected = expected.collect::<BTreeMap<_, _>>();
    let known = expected.keys().copied().collect::<BTreeSet<_>>();
    let authored = node
        .inputs
        .iter()
        .map(|input| input.name.as_str())
        .collect::<BTreeSet<_>>();
    let unknown = authored.difference(&known).copied().collect::<Vec<_>>();
    if !unknown.is_empty() {
        return Err(format!(
            "{scope} node '{}' passes unknown input(s) {unknown:?} to '{target}'",
            node.id
        ));
    }
    let missing = expected
        .iter()
        .filter_map(|(name, required)| (*required && !authored.contains(name)).then_some(*name))
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(format!(
            "{scope} node '{}' is missing required input(s) {missing:?} for '{target}'",
            node.id
        ));
    }
    Ok(())
}

fn validate_named_output_contracts(
    expressions: &[NamedValueExpression],
    available: &BTreeMap<String, OutputContract>,
    scope: &str,
) -> Result<(), String> {
    for expression in expressions {
        validate_expression_output_contracts(
            &expression.value,
            available,
            &format!("{scope} '{}'", expression.name),
        )?;
    }
    Ok(())
}

fn validate_expression_output_contracts(
    expression: &ValueExpression,
    available: &BTreeMap<String, OutputContract>,
    scope: &str,
) -> Result<(), String> {
    expression.try_visit(&mut |expression| {
        if let ValueExpression::OutputReference {
            node_id,
            output_name,
        } = expression
        {
            let outputs = available
                .get(node_id)
                .ok_or_else(|| format!("{scope} references unknown in-scope node '{node_id}'"))?;
            if let Some(outputs) = outputs {
                if !outputs.contains(output_name) {
                    return Err(format!(
                        "{scope} references unknown output '{output_name}' on node '{node_id}'"
                    ));
                }
            }
        }
        Ok(())
    })
}

fn collect_local_workflow_calls(ir: &WorkflowIr, result: &mut BTreeSet<String>) {
    for node in &ir.nodes {
        match &node.kind {
            WorkflowNodeKind::Call(call) => {
                if call.code_selector.is_none() {
                    if let CallSource::Workflow(workflow_key) = &call.source {
                        result.insert(workflow_key.clone());
                    }
                }
            }
            WorkflowNodeKind::Branch(branch) => {
                collect_local_workflow_calls(&branch.then_ir, result);
                if let Some(else_ir) = &branch.else_ir {
                    collect_local_workflow_calls(else_ir, result);
                }
            }
            WorkflowNodeKind::Map(map) => collect_local_workflow_calls(&map.body_ir, result),
            WorkflowNodeKind::Loop(loop_node) => {
                collect_local_workflow_calls(&loop_node.body_ir, result)
            }
        }
    }
}

fn visit_workflow_dependency<'a>(
    workflow_key: &'a str,
    dependencies: &BTreeMap<&'a str, BTreeSet<String>>,
    visiting: &mut BTreeSet<&'a str>,
    visited: &mut BTreeSet<&'a str>,
    path: &mut Vec<&'a str>,
) -> Result<(), String> {
    if visited.contains(workflow_key) {
        return Ok(());
    }
    if !visiting.insert(workflow_key) {
        let start = path
            .iter()
            .position(|item| *item == workflow_key)
            .unwrap_or(0);
        let mut cycle = path[start..].to_vec();
        cycle.push(workflow_key);
        return Err(format!(
            "registry contains a recursive local workflow call cycle: {}",
            cycle.join(" -> ")
        ));
    }
    path.push(workflow_key);
    if let Some(targets) = dependencies.get(workflow_key) {
        for target in targets {
            if let Some((target_key, _)) = dependencies.get_key_value(target.as_str()) {
                visit_workflow_dependency(target_key, dependencies, visiting, visited, path)?;
            }
        }
    }
    path.pop();
    visiting.remove(workflow_key);
    visited.insert(workflow_key);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockConfigEntry {
    pub block_key: String,
    pub config: EncodedValue,
    pub is_composed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InspectorBuildStatus {
    Building,
    Succeeded,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectorDescriptor {
    pub name: String,
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub path: Option<String>,
    pub entry: Option<String>,
    pub multi_run: Option<bool>,
    pub build_status: Option<InspectorBuildStatus>,
    pub build_error: Option<String>,
    pub build_log: Option<String>,
    pub bundle_revision: Option<String>,
}

/// Latest build observation for one exact materialization, independent of block discovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectorCatalog {
    pub sequence: u64,
    pub inspectors: Vec<InspectorDescriptor>,
    pub error: Option<String>,
}

impl InspectorCatalog {
    pub fn validate(&self) -> Result<(), String> {
        if self.sequence == 0 || self.sequence > i64::MAX as u64 {
            return Err(
                "inspector observation sequence must be a positive signed 64-bit integer".into(),
            );
        }
        let mut names = std::collections::BTreeSet::new();
        for inspector in &self.inspectors {
            inspector.validate("inspector_catalog")?;
            if !names.insert(&inspector.name) {
                return Err("inspector catalog has duplicate package names".into());
            }
            match inspector.build_status {
                Some(InspectorBuildStatus::Succeeded) if inspector.bundle_revision.is_none() => {
                    return Err(
                        "successful inspector observation requires an exact bundle revision".into(),
                    );
                }
                None | Some(InspectorBuildStatus::Skipped) => {
                    return Err(
                        "inspector observation requires a building, succeeded, or failed state"
                            .into(),
                    );
                }
                _ => {}
            }
            if let Some(revision) = &inspector.bundle_revision {
                if revision.len() != 64
                    || !revision
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                {
                    return Err(
                        "inspector bundle revision must be a lowercase SHA-256 digest".into(),
                    );
                }
            }
        }
        Ok(())
    }
}

impl InspectorDescriptor {
    fn validate(&self, scope: &str) -> Result<(), String> {
        require_text(&self.name, &format!("{scope}.name"))?;
        validate_optional_text(
            self.display_name.as_deref(),
            &format!("{scope}.display_name"),
        )?;
        validate_optional_text(self.description.as_deref(), &format!("{scope}.description"))?;
        if let Some(path) = &self.path {
            validate_repo_relative_path(path, &format!("{scope}.path"))?;
        }
        validate_optional_text(self.entry.as_deref(), &format!("{scope}.entry"))?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscoveryIssueStage {
    Scanner,
    Config,
    AthenaYaml,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscoveryIssueSeverity {
    Warning,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveryIssue {
    pub stage: DiscoveryIssueStage,
    pub severity: DiscoveryIssueSeverity,
    pub message: String,
    pub error_code: Option<String>,
    pub hint: Option<String>,
    pub recoverable: bool,
    pub language: Option<String>,
    pub interpreter: Option<String>,
    pub file: Option<String>,
    pub function: Option<String>,
    pub functions: Vec<String>,
    pub traceback: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_key: Option<String>,
}

impl DiscoveryIssue {
    fn validate(&self, scope: &str) -> Result<(), String> {
        require_text(&self.message, &format!("{scope}.message"))?;
        for (name, value) in [
            ("error_code", self.error_code.as_deref()),
            ("hint", self.hint.as_deref()),
            ("language", self.language.as_deref()),
            ("interpreter", self.interpreter.as_deref()),
            ("function", self.function.as_deref()),
        ] {
            validate_optional_text(value, &format!("{scope}.{name}"))?;
        }
        if let Some(file) = &self.file {
            validate_repo_relative_path(file, &format!("{scope}.file"))?;
        }
        if let Some(block_key) = &self.block_key {
            validate_discovery_key(block_key, &format!("{scope}.block_key"))?;
        }
        validate_unique_nonempty(&self.functions, &format!("{scope}.functions"))
    }
}

/// Canonical per-block coverage check for unresolved `ConfigRef` blocks.
/// Every block declaring a `ConfigRef` without a resolved config entry must be
/// explicitly explained by a `config_resolution_failed` issue naming that exact
/// `block_key`.
pub fn validate_unresolved_config_ref_coverage<'a>(
    unresolved_block_keys: impl IntoIterator<Item = &'a str>,
    config_issue_block_keys: impl IntoIterator<Item = Option<&'a str>>,
) -> Result<(), String> {
    let covered = config_issue_block_keys
        .into_iter()
        .flatten()
        .collect::<BTreeSet<_>>();
    let missing = unresolved_block_keys
        .into_iter()
        .filter(|block_key| !covered.contains(block_key))
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(format!(
            "discovery snapshot silently omitted ConfigRef resolution for {}",
            missing.join(", ")
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NativeDiscoverySnapshot {
    pub registry: BlockRegistry,
    pub block_configs: Vec<BlockConfigEntry>,
    pub inspectors: Vec<InspectorDescriptor>,
    pub issues: Vec<DiscoveryIssue>,
    pub sdk_versions: BTreeMap<String, String>,
}

impl NativeDiscoverySnapshot {
    pub fn try_new(
        registry: BlockRegistry,
        mut block_configs: Vec<BlockConfigEntry>,
        mut inspectors: Vec<InspectorDescriptor>,
        issues: Vec<DiscoveryIssue>,
        sdk_versions: BTreeMap<String, String>,
    ) -> Result<Self, String> {
        block_configs.sort_by(|left, right| left.block_key.cmp(&right.block_key));
        inspectors.sort_by(|left, right| left.name.cmp(&right.name));
        let snapshot = Self {
            registry,
            block_configs,
            inspectors,
            issues,
            sdk_versions,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }

    pub fn validate(&self) -> Result<(), String> {
        self.registry.validate()?;
        for (language, version) in &self.sdk_versions {
            require_text(language, "sdk_versions language")?;
            require_text(version, &format!("sdk_versions.{language}"))?;
        }
        for block in &self.registry.blocks {
            if !self.sdk_versions.contains_key(&block.language) {
                return Err(format!(
                    "registry block '{}' names language '{}' without an SDK version",
                    block.block_key, block.language
                ));
            }
        }
        for workflow in &self.registry.workflows {
            if !self.sdk_versions.contains_key(&workflow.language) {
                return Err(format!(
                    "registry workflow '{}' names language '{}' without an SDK version",
                    workflow.workflow_key, workflow.language
                ));
            }
        }

        let mut configs = BTreeSet::new();
        let mut previous = None;
        for (index, entry) in self.block_configs.iter().enumerate() {
            validate_discovery_key(
                &entry.block_key,
                &format!("block_configs[{index}].block_key"),
            )?;
            if self.registry.block(&entry.block_key).is_none() {
                return Err(format!(
                    "block_configs[{index}] references unknown block '{}'",
                    entry.block_key
                ));
            }
            entry
                .config
                .validate(&format!("block_configs[{index}].config"))?;
            validate_block_config_document(&entry.config, &entry.block_key)?;
            let block = self
                .registry
                .block(&entry.block_key)
                .expect("block membership checked above");
            if entry.is_composed && block.config_ref.is_none() {
                return Err(format!(
                    "block config '{}' cannot be composed without a ConfigRef",
                    entry.block_key
                ));
            }
            if !configs.insert(entry.block_key.as_str()) {
                return Err(format!(
                    "discovery snapshot contains duplicate config for '{}'",
                    entry.block_key
                ));
            }
            if previous.is_some_and(|previous: &str| previous > entry.block_key.as_str()) {
                return Err("block_configs must be sorted by block_key".to_string());
            }
            previous = Some(entry.block_key.as_str());
        }

        let mut inspectors = BTreeSet::new();
        previous = None;
        for (index, inspector) in self.inspectors.iter().enumerate() {
            inspector.validate(&format!("inspectors[{index}]"))?;
            if !inspectors.insert(inspector.name.as_str()) {
                return Err(format!(
                    "discovery snapshot contains duplicate inspector '{}'",
                    inspector.name
                ));
            }
            if previous.is_some_and(|previous: &str| previous > inspector.name.as_str()) {
                return Err("inspectors must be sorted by name".to_string());
            }
            previous = Some(inspector.name.as_str());
        }
        // A scanner may fail before emitting its Hello/result, so diagnostics
        // can legitimately name an attempted language absent from
        // `sdk_versions`. Only admitted resources require a producing SDK
        // version; issues carry no executable capability.
        for (index, issue) in self.issues.iter().enumerate() {
            issue.validate(&format!("issues[{index}]"))?;
        }

        let missing_default_configs = self
            .registry
            .blocks
            .iter()
            .filter(|block| {
                block.config_ref.is_none() && !configs.contains(block.block_key.as_str())
            })
            .map(|block| block.block_key.as_str())
            .collect::<Vec<_>>();
        if !missing_default_configs.is_empty() {
            return Err(format!(
                "discovery snapshot omitted default config entries for {}",
                missing_default_configs.join(", ")
            ));
        }
        validate_unresolved_config_ref_coverage(
            self.registry
                .blocks
                .iter()
                .filter(|block| {
                    block.config_ref.is_some() && !configs.contains(block.block_key.as_str())
                })
                .map(|block| block.block_key.as_str()),
            self.issues
                .iter()
                .filter(|issue| {
                    issue.stage == DiscoveryIssueStage::Config
                        && issue.error_code.as_deref() == Some(CONFIG_RESOLUTION_FAILED_ERROR_CODE)
                })
                .map(|issue| issue.block_key.as_deref()),
        )?;
        Ok(())
    }

    pub fn block(&self, key: &str) -> Option<&DiscoveredBlock> {
        self.registry.block(key)
    }

    pub fn workflow(&self, key: &str) -> Option<&DiscoveredWorkflow> {
        self.registry.workflow(key)
    }

    pub fn block_config(&self, key: &str) -> Option<&BlockConfigEntry> {
        self.block_configs
            .binary_search_by(|entry| entry.block_key.as_str().cmp(key))
            .ok()
            .map(|index| &self.block_configs[index])
    }

    /// Private persistence projection. This JSON shape is not a public or
    /// application contract and never reintroduces workflow marker objects.
    pub fn to_storage_json(&self) -> Result<Value, String> {
        self.validate()?;
        serde_json::to_value(DiscoveryStorageProjectionV1 {
            storage_projection_revision: DISCOVERY_STORAGE_PROJECTION_REVISION_V1,
            snapshot: self,
        })
        .map_err(|error| format!("failed to encode discovery storage projection: {error}"))
    }

    pub fn from_storage_json(value: &Value) -> Result<Self, String> {
        let projection: OwnedDiscoveryStorageProjectionV1 =
            serde_json::from_value(value.clone())
                .map_err(|error| format!("invalid discovery storage projection: {error}"))?;
        if projection.storage_projection_revision != DISCOVERY_STORAGE_PROJECTION_REVISION_V1 {
            return Err(format!(
                "unsupported discovery storage projection revision {}",
                projection.storage_projection_revision
            ));
        }
        projection.snapshot.validate()?;
        Ok(projection.snapshot)
    }
}

#[derive(Serialize)]
struct DiscoveryStorageProjectionV1<'a> {
    storage_projection_revision: u32,
    snapshot: &'a NativeDiscoverySnapshot,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedDiscoveryStorageProjectionV1 {
    storage_projection_revision: u32,
    snapshot: NativeDiscoverySnapshot,
}

fn validate_repo_relative_path(value: &str, scope: &str) -> Result<(), String> {
    require_text(value, scope)?;
    if value.starts_with('/') || value.split('/').any(|part| part == "..") {
        return Err(format!("{scope} must be repository-relative"));
    }
    Ok(())
}

fn validate_block_config_document(config: &EncodedValue, block_key: &str) -> Result<(), String> {
    if config.codec != BLOCK_CONFIG_CODEC
        || config.media_type.as_deref() != Some(BLOCK_CONFIG_MEDIA_TYPE)
        || config.schema_uri.as_deref() != Some(BLOCK_CONFIG_SCHEMA_URI)
    {
        return Err(format!(
            "block config '{block_key}' has a non-canonical encoding"
        ));
    }
    let crate::logical_value::EncodedValueBody::InlineBytes(bytes) = &config.body else {
        return Err(format!(
            "block config '{block_key}' must use bounded inline bytes"
        ));
    };
    if bytes.len() > BLOCK_CONFIG_MAX_INLINE_BYTES {
        return Err(format!(
            "block config '{block_key}' exceeds {BLOCK_CONFIG_MAX_INLINE_BYTES} bytes"
        ));
    }
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("block config '{block_key}' is not valid JSON: {error}"))?;
    if !value.is_object() {
        return Err(format!(
            "block config '{block_key}' must resolve to an object"
        ));
    }
    Ok(())
}

fn validate_unique_identifiers(values: &[String], scope: &str) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for (index, value) in values.iter().enumerate() {
        validate_identifier(value, &format!("{scope}[{index}]"))?;
        if !seen.insert(value.as_str()) {
            return Err(format!("{scope} contains duplicate name '{value}'"));
        }
    }
    Ok(())
}

pub(crate) fn validate_unique_nonempty(values: &[String], scope: &str) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for (index, value) in values.iter().enumerate() {
        require_text(value, &format!("{scope}[{index}]"))?;
        if !seen.insert(value.as_str()) {
            return Err(format!("{scope} contains duplicate value '{value}'"));
        }
    }
    Ok(())
}

fn validate_named_strings(values: &[NamedString], scope: &str) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for (index, value) in values.iter().enumerate() {
        require_text(&value.name, &format!("{scope}[{index}].name"))?;
        if !seen.insert(value.name.as_str()) {
            return Err(format!("{scope} contains duplicate name '{}'", value.name));
        }
    }
    Ok(())
}

fn require_text(value: &str, scope: &str) -> Result<(), String> {
    if value.is_empty() || value.trim() != value || value.contains('\0') {
        Err(format!("{scope} must be non-empty and normalized"))
    } else {
        Ok(())
    }
}

fn validate_optional_text(value: Option<&str>, scope: &str) -> Result<(), String> {
    if value.is_some_and(|value| value.is_empty() || value.trim() != value || value.contains('\0'))
    {
        Err(format!(
            "{scope} must be non-empty and normalized when present"
        ))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
