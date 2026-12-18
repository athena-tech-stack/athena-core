//! Native, transport-neutral WorkflowSpec and Workflow IR semantics.
//!
//! Cross-process adapters construct these types from generated Protobuf
//! messages. The compiler, graph projection, fragment materializer, and
//! adaptive runtime consume this model instead of interpreting serialized
//! discriminators. Every recursive expression position is traversed here.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::cross_repo::ExplicitCodeSelector;
use crate::logical_value::{EncodedValue, EncodedValueBody, LogicalValue, ObjectField};
use crate::workflow_dependencies::validate_dependency_cycles;
mod comparison;
pub mod executable;
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod executable_test_support;
pub use crate::workflow_identifiers::{
    validate_discovery_key, validate_identifier, validate_node_id,
};

pub const WORKFLOW_SPEC_STORAGE_PROJECTION_REVISION_V1: u32 = 1;
pub const WORKFLOW_VALIDATION_SCHEMA_CODEC: &str = "athena.workflow.validation-schema.v1+json";
pub const WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE: &str = "application/schema+json";
pub const WORKFLOW_VALIDATION_SCHEMA_DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";
pub const WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowValidationMode {
    Complete,
    InlineBoundary,
    AdaptiveComplete,
    /// Materialized references have already passed admission and can cross fragment boundaries.
    #[serde(skip)]
    Executable,
}

impl WorkflowValidationMode {
    fn allows_external_output_refs(self) -> bool {
        matches!(self, Self::InlineBoundary | Self::Executable)
    }

    fn allows_unknown_inputs(self) -> bool {
        matches!(self, Self::InlineBoundary | Self::Executable)
    }

    fn allows_execution_outputs(self) -> bool {
        matches!(self, Self::AdaptiveComplete | Self::Executable)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowValueType {
    Any,
    ControlValue,
    ArtifactRef,
    BlobRef,
}

impl WorkflowValueType {
    pub fn accepts(self, value: &LogicalValue) -> bool {
        match self {
            Self::Any => true,
            Self::ControlValue => value.is_control_value(),
            Self::ArtifactRef => matches!(value, LogicalValue::ArtifactRef(_)),
            Self::BlobRef => matches!(value, LogicalValue::BlobRef(_)),
        }
    }

    fn accepts_for_input(self, value: &LogicalValue, required: bool) -> bool {
        (!required && matches!(value, LogicalValue::Null)) || self.accepts(value)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowInput {
    pub name: String,
    pub value_type: WorkflowValueType,
    pub required: bool,
    pub default_value: Option<LogicalValue>,
    pub description: Option<String>,
    pub validation_schema: Option<EncodedValue>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowInterface {
    pub inputs: Vec<WorkflowInput>,
    pub outputs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowSpec {
    pub interface: WorkflowInterface,
    pub ir: WorkflowIr,
}

/// Admit the one JSON-native document embedded in a Workflow interface.
///
/// JSON Schema is user-authored data, so it remains an `EncodedValue`; its
/// envelope is nevertheless canonical and bounded. Keeping this rule in the
/// native Workflow owner prevents transports and browser projection from
/// assigning different meanings to arbitrary codecs or blob bodies.
pub fn validate_workflow_validation_schema(
    schema: &EncodedValue,
    scope: &str,
) -> Result<(), String> {
    schema.validate(scope)?;
    if schema.codec != WORKFLOW_VALIDATION_SCHEMA_CODEC
        || schema.media_type.as_deref() != Some(WORKFLOW_VALIDATION_SCHEMA_MEDIA_TYPE)
        || schema.schema_uri.as_deref() != Some(WORKFLOW_VALIDATION_SCHEMA_DIALECT)
    {
        return Err(format!("{scope} has a non-canonical JSON Schema encoding"));
    }
    let EncodedValueBody::InlineBytes(bytes) = &schema.body else {
        return Err(format!("{scope} must use bounded inline JSON"));
    };
    if bytes.len() > WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES {
        return Err(format!(
            "{scope} exceeds {WORKFLOW_VALIDATION_SCHEMA_MAX_INLINE_BYTES} bytes"
        ));
    }
    let document: Value = serde_json::from_slice(bytes)
        .map_err(|error| format!("{scope} is not valid JSON: {error}"))?;
    if !document.is_object() {
        return Err(format!("{scope} must be a JSON object"));
    }
    Ok(())
}

impl WorkflowSpec {
    /// Normalize contract defaults and run the single semantic admission
    /// owner. Optional inputs without an authored default receive logical null.
    pub fn try_new(
        mut interface: WorkflowInterface,
        ir: WorkflowIr,
        mode: WorkflowValidationMode,
    ) -> Result<Self, String> {
        for input in &mut interface.inputs {
            if !input.required && input.default_value.is_none() {
                input.default_value = Some(LogicalValue::Null);
            }
        }
        let spec = Self { interface, ir };
        spec.validate(mode)?;
        Ok(spec)
    }

    pub fn validate(&self, mode: WorkflowValidationMode) -> Result<(), String> {
        let mut input_names = BTreeSet::new();
        for (index, input) in self.interface.inputs.iter().enumerate() {
            let scope = format!("workflow.interface.inputs[{index}]");
            validate_identifier(&input.name, &format!("{scope}.name"))?;
            if !input_names.insert(input.name.as_str()) {
                return Err(format!(
                    "workflow.interface.inputs contains duplicate input '{}'",
                    input.name
                ));
            }
            if input.description.as_ref().is_some_and(|value| {
                value.is_empty() || value.trim() != value || value.contains('\0')
            }) {
                return Err(format!(
                    "{scope}.description must be non-empty and normalized when present"
                ));
            }
            if let Some(default) = &input.default_value {
                if input.required {
                    return Err(format!(
                        "{scope}.default_value cannot be declared for a required input"
                    ));
                }
                default.validate(&format!("{scope}.default_value"))?;
                if mode == WorkflowValidationMode::AdaptiveComplete {
                    default.reject_attached_artifact_content(&format!("{scope}.default_value"))?;
                }
                if mode == WorkflowValidationMode::Complete
                    && !default.is_discovery_executor_materializable()
                {
                    return Err(format!(
                        "{scope}.default_value cannot be materialized from complete discovery without private byte/storage state"
                    ));
                }
                if !input.value_type.accepts_for_input(default, input.required) {
                    return Err(format!(
                        "{scope}.default_value does not match {:?}",
                        input.value_type
                    ));
                }
            } else if !input.required {
                return Err(format!(
                    "{scope} must carry its normalized null default when optional"
                ));
            }
            if let Some(schema) = &input.validation_schema {
                validate_workflow_validation_schema(schema, &format!("{scope}.validation_schema"))?;
            }
        }

        validate_unique_identifiers(&self.interface.outputs, "workflow.interface.outputs")?;
        self.ir.validate_in_scope(
            "workflow.ir",
            &BTreeSet::new(),
            &input_names.into_iter().map(str::to_string).collect(),
            mode,
        )?;

        if mode != WorkflowValidationMode::InlineBoundary {
            let interface_outputs: BTreeSet<&str> =
                self.interface.outputs.iter().map(String::as_str).collect();
            let ir_outputs: BTreeSet<&str> = self
                .ir
                .outputs
                .iter()
                .map(|item| item.name.as_str())
                .collect();
            if interface_outputs != ir_outputs {
                return Err(format!(
                    "workflow interface outputs {interface_outputs:?} do not match IR outputs {ir_outputs:?}"
                ));
            }
        }
        Ok(())
    }

    /// Versioned private persistence projection of the canonical native model.
    /// This is deliberately mechanical serde, not a second marker-object IR
    /// grammar. Transport adapters must convert Protobuf directly to the same
    /// native type before invoking application logic.
    pub fn to_storage_json(&self, mode: WorkflowValidationMode) -> Result<Value, String> {
        self.validate(mode)?;
        serde_json::to_value(WorkflowSpecStorageProjectionV1 {
            storage_projection_revision: WORKFLOW_SPEC_STORAGE_PROJECTION_REVISION_V1,
            spec: self,
        })
        .map_err(|error| format!("failed to encode WorkflowSpec storage projection: {error}"))
    }

    /// Restore and revalidate a private persistence projection. Callers choose
    /// the semantic boundary explicitly (complete discovery, adaptive, or
    /// inline fragment); the serialized document cannot weaken validation.
    pub fn from_storage_json(value: &Value, mode: WorkflowValidationMode) -> Result<Self, String> {
        let projection: OwnedWorkflowSpecStorageProjectionV1 =
            serde_json::from_value(value.clone())
                .map_err(|error| format!("invalid WorkflowSpec storage projection: {error}"))?;
        if projection.storage_projection_revision != WORKFLOW_SPEC_STORAGE_PROJECTION_REVISION_V1 {
            return Err(format!(
                "unsupported WorkflowSpec storage projection revision {}",
                projection.storage_projection_revision
            ));
        }
        projection.spec.validate(mode)?;
        Ok(projection.spec)
    }

    pub fn validate_root_inputs(
        &self,
        provided: &[ObjectField],
    ) -> Result<Vec<ObjectField>, String> {
        let mut by_name = BTreeMap::new();
        for field in provided {
            if by_name.insert(field.name.as_str(), &field.value).is_some() {
                return Err(format!(
                    "workflow inputs contain duplicate input '{}'",
                    field.name
                ));
            }
        }
        let known: BTreeSet<&str> = self
            .interface
            .inputs
            .iter()
            .map(|input| input.name.as_str())
            .collect();
        let unknown: Vec<&str> = by_name
            .keys()
            .copied()
            .filter(|name| !known.contains(name))
            .collect();
        if !unknown.is_empty() {
            return Err(format!("Unknown workflow input(s): {unknown:?}"));
        }

        let mut normalized = Vec::with_capacity(self.interface.inputs.len());
        for input in &self.interface.inputs {
            let value = match by_name.get(input.name.as_str()) {
                Some(value) => (*value).clone(),
                None if input.required => {
                    return Err(format!("Missing required workflow input '{}'", input.name));
                }
                None => input.default_value.clone().unwrap_or(LogicalValue::Null),
            };
            value.validate(&format!("workflow input '{}'", input.name))?;
            if !input.value_type.accepts_for_input(&value, input.required) {
                return Err(format!(
                    "Workflow input '{}' must match contract type {:?}",
                    input.name, input.value_type
                ));
            }
            normalized.push(ObjectField {
                name: input.name.clone(),
                value,
            });
        }
        Ok(normalized)
    }
}

#[derive(Serialize)]
struct WorkflowSpecStorageProjectionV1<'a> {
    storage_projection_revision: u32,
    spec: &'a WorkflowSpec,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedWorkflowSpecStorageProjectionV1 {
    storage_projection_revision: u32,
    spec: WorkflowSpec,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowIr {
    pub nodes: Vec<WorkflowNode>,
    pub outputs: Vec<NamedValueExpression>,
}

impl WorkflowIr {
    /// Authored topology only. Expressions, configuration, and metadata never
    /// contribute execution identities; materialized identities live in attempts.
    pub fn node_ids(&self) -> BTreeSet<String> {
        let mut ids = BTreeSet::new();
        self.visit_nodes(&mut |node| {
            ids.insert(node.id.clone());
        });
        ids
    }

    pub fn visit_nodes(&self, visitor: &mut impl FnMut(&WorkflowNode)) {
        for node in &self.nodes {
            visitor(node);
            match &node.kind {
                WorkflowNodeKind::Call(_) => {}
                WorkflowNodeKind::Branch(branch) => {
                    branch.then_ir.visit_nodes(visitor);
                    if let Some(otherwise) = &branch.else_ir {
                        otherwise.visit_nodes(visitor);
                    }
                }
                WorkflowNodeKind::Map(map) => map.body_ir.visit_nodes(visitor),
                WorkflowNodeKind::Loop(loop_node) => loop_node.body_ir.visit_nodes(visitor),
            }
        }
    }

    pub fn validate(
        &self,
        mode: WorkflowValidationMode,
        root_inputs: impl IntoIterator<Item = String>,
    ) -> Result<(), String> {
        self.validate_in_scope(
            "workflow.ir",
            &BTreeSet::new(),
            &root_inputs.into_iter().collect(),
            mode,
        )
        .map(|_| ())
    }

    /// Visit every expression in stable authored pre-order, including all
    /// recursive branch, map, and loop bodies. Expression subtrees use the
    /// same canonical traversal as validation and rewriting.
    pub fn try_visit_expressions<E>(
        &self,
        visitor: &mut impl FnMut(&ValueExpression) -> Result<(), E>,
    ) -> Result<(), E> {
        for node in &self.nodes {
            node.try_visit_expressions(visitor)?;
        }
        try_visit_named_expressions(&self.outputs, visitor)
    }

    /// Rewrite every expression position while preserving authored node,
    /// object-field, and output order. A replacement owns its full subtree.
    pub fn transform_expressions(
        &self,
        rewrite: &mut impl FnMut(&ValueExpression) -> Option<ValueExpression>,
    ) -> Self {
        Self {
            nodes: self
                .nodes
                .iter()
                .map(|node| WorkflowNode {
                    id: node.id.clone(),
                    label: node.label.clone(),
                    inputs: transform_named_expressions(&node.inputs, rewrite),
                    kind: match &node.kind {
                        WorkflowNodeKind::Call(call) => WorkflowNodeKind::Call(call.clone()),
                        WorkflowNodeKind::Branch(branch) => WorkflowNodeKind::Branch(BranchNode {
                            condition: branch.condition.transform(rewrite),
                            then_ir: branch.then_ir.transform_expressions(rewrite),
                            else_ir: branch
                                .else_ir
                                .as_ref()
                                .map(|ir| ir.transform_expressions(rewrite)),
                        }),
                        WorkflowNodeKind::Map(map) => WorkflowNodeKind::Map(MapNode {
                            item_argument: map.item_argument.clone(),
                            collection: map.collection.transform(rewrite),
                            body_ir: map.body_ir.transform_expressions(rewrite),
                            max_items: map.max_items,
                            min_success_ratio: map.min_success_ratio,
                        }),
                        WorkflowNodeKind::Loop(loop_node) => WorkflowNodeKind::Loop(LoopNode {
                            initial_state: transform_named_expressions(
                                &loop_node.initial_state,
                                rewrite,
                            ),
                            body_ir: loop_node.body_ir.transform_expressions(rewrite),
                            next_state: transform_named_expressions(&loop_node.next_state, rewrite),
                            continue_condition: loop_node.continue_condition.transform(rewrite),
                            max_iterations: loop_node.max_iterations,
                        }),
                    },
                })
                .collect(),
            outputs: transform_named_expressions(&self.outputs, rewrite),
        }
    }

    fn validate_in_scope(
        &self,
        scope: &str,
        inherited_nodes: &BTreeSet<String>,
        available_inputs: &BTreeSet<String>,
        mode: WorkflowValidationMode,
    ) -> Result<BTreeSet<String>, String> {
        let mut local_nodes = BTreeSet::new();
        for (index, node) in self.nodes.iter().enumerate() {
            validate_node_id(&node.id, &format!("{scope}.nodes[{index}].id"))?;
            require_text(&node.label, &format!("{scope}.nodes[{index}].label"))?;
            if !local_nodes.insert(node.id.clone()) {
                return Err(format!("{scope} has duplicate node id '{}'", node.id));
            }
        }
        let valid_nodes = inherited_nodes.union(&local_nodes).cloned().collect();
        validate_dependency_cycles(self, scope, &local_nodes)?;

        for (index, node) in self.nodes.iter().enumerate() {
            let node_scope = format!("{scope}.nodes[{index}]");
            validate_named_expressions(
                &node.inputs,
                &format!("{node_scope}.inputs"),
                Some(IdentifierRequirement::Identifier),
                &valid_nodes,
                available_inputs,
                mode,
            )?;
            match &node.kind {
                WorkflowNodeKind::Call(call) => call.validate(&format!("{node_scope}.call"))?,
                WorkflowNodeKind::Branch(branch) => {
                    branch.condition.validate_in_scope(
                        &format!("{node_scope}.branch.condition"),
                        &valid_nodes,
                        available_inputs,
                        mode,
                    )?;
                    branch.then_ir.validate_in_scope(
                        &format!("{node_scope}.branch.then_ir"),
                        &valid_nodes,
                        available_inputs,
                        mode,
                    )?;
                    let then_outputs = expression_names(&branch.then_ir.outputs);
                    let else_outputs = if let Some(else_ir) = &branch.else_ir {
                        else_ir.validate_in_scope(
                            &format!("{node_scope}.branch.else_ir"),
                            &valid_nodes,
                            available_inputs,
                            mode,
                        )?;
                        expression_names(&else_ir.outputs)
                    } else {
                        BTreeSet::new()
                    };
                    if then_outputs != else_outputs {
                        return Err(format!(
                            "{node_scope}.branch arms must expose the same output names"
                        ));
                    }
                }
                WorkflowNodeKind::Map(map) => {
                    validate_identifier(
                        &map.item_argument,
                        &format!("{node_scope}.map.item_argument"),
                    )?;
                    map.collection.validate_in_scope(
                        &format!("{node_scope}.map.collection"),
                        &valid_nodes,
                        available_inputs,
                        mode,
                    )?;
                    if map.max_items == Some(0) {
                        return Err(format!("{node_scope}.map.max_items must be at least 1"));
                    }
                    if let Some(ratio) = map.min_success_ratio {
                        if !ratio.is_finite() || !(0.0..=1.0).contains(&ratio) {
                            return Err(format!(
                                "{node_scope}.map.min_success_ratio must be a finite number between 0.0 and 1.0"
                            ));
                        }
                    }
                    let mut body_inputs = available_inputs.clone();
                    body_inputs.insert(map.item_argument.clone());
                    map.body_ir.validate_in_scope(
                        &format!("{node_scope}.map.body_ir"),
                        &valid_nodes,
                        &body_inputs,
                        mode,
                    )?;
                }
                WorkflowNodeKind::Loop(loop_node) => {
                    if loop_node.initial_state.is_empty() {
                        return Err(format!("{node_scope}.loop.initial_state must not be empty"));
                    }
                    validate_named_expressions(
                        &loop_node.initial_state,
                        &format!("{node_scope}.loop.initial_state"),
                        Some(IdentifierRequirement::Identifier),
                        &valid_nodes,
                        available_inputs,
                        mode,
                    )?;
                    let state_names = expression_names(&loop_node.initial_state);
                    let next_names = expression_names(&loop_node.next_state);
                    if state_names != next_names {
                        return Err(format!(
                            "{node_scope}.loop initial_state and next_state must have identical names"
                        ));
                    }
                    if loop_node.max_iterations == Some(0) {
                        return Err(format!(
                            "{node_scope}.loop.max_iterations must be at least 1"
                        ));
                    }
                    let mut loop_inputs = available_inputs.clone();
                    loop_inputs.extend(state_names);
                    let body_nodes = loop_node.body_ir.validate_in_scope(
                        &format!("{node_scope}.loop.body_ir"),
                        &valid_nodes,
                        &loop_inputs,
                        mode,
                    )?;
                    let loop_nodes = valid_nodes.union(&body_nodes).cloned().collect();
                    validate_named_expressions(
                        &loop_node.next_state,
                        &format!("{node_scope}.loop.next_state"),
                        Some(IdentifierRequirement::Identifier),
                        &loop_nodes,
                        &loop_inputs,
                        mode,
                    )?;
                    loop_node.continue_condition.validate_in_scope(
                        &format!("{node_scope}.loop.continue_condition"),
                        &loop_nodes,
                        &loop_inputs,
                        mode,
                    )?;
                }
            }
        }

        validate_named_expressions(
            &self.outputs,
            &format!("{scope}.outputs"),
            Some(IdentifierRequirement::Identifier),
            &valid_nodes,
            available_inputs,
            mode,
        )?;
        Ok(local_nodes)
    }
}

fn try_visit_named_expressions<E>(
    expressions: &[NamedValueExpression],
    visitor: &mut impl FnMut(&ValueExpression) -> Result<(), E>,
) -> Result<(), E> {
    for expression in expressions {
        expression.value.try_visit(visitor)?;
    }
    Ok(())
}

fn transform_named_expressions(
    expressions: &[NamedValueExpression],
    rewrite: &mut impl FnMut(&ValueExpression) -> Option<ValueExpression>,
) -> Vec<NamedValueExpression> {
    expressions
        .iter()
        .map(|expression| NamedValueExpression {
            name: expression.name.clone(),
            value: expression.value.transform(rewrite),
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowNode {
    pub id: String,
    pub label: String,
    pub kind: WorkflowNodeKind,
    pub inputs: Vec<NamedValueExpression>,
}

impl WorkflowNode {
    /// Visit expressions owned by this node, including recursive inline IR.
    /// This keeps per-node analyses able to attribute nested references to
    /// their containing node without reimplementing recursive traversal.
    pub fn try_visit_expressions<E>(
        &self,
        visitor: &mut impl FnMut(&ValueExpression) -> Result<(), E>,
    ) -> Result<(), E> {
        try_visit_named_expressions(&self.inputs, visitor)?;
        match &self.kind {
            WorkflowNodeKind::Call(_) => {}
            WorkflowNodeKind::Branch(branch) => {
                branch.condition.try_visit(visitor)?;
                branch.then_ir.try_visit_expressions(visitor)?;
                if let Some(else_ir) = &branch.else_ir {
                    else_ir.try_visit_expressions(visitor)?;
                }
            }
            WorkflowNodeKind::Map(map) => {
                map.collection.try_visit(visitor)?;
                map.body_ir.try_visit_expressions(visitor)?;
            }
            WorkflowNodeKind::Loop(loop_node) => {
                try_visit_named_expressions(&loop_node.initial_state, visitor)?;
                loop_node.body_ir.try_visit_expressions(visitor)?;
                try_visit_named_expressions(&loop_node.next_state, visitor)?;
                loop_node.continue_condition.try_visit(visitor)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum WorkflowNodeKind {
    Call(CallNode),
    Branch(BranchNode),
    Map(MapNode),
    Loop(LoopNode),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "key", rename_all = "snake_case")]
pub enum CallSource {
    Block(String),
    Workflow(String),
}

impl CallSource {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        let key = match self {
            Self::Block(key) | Self::Workflow(key) => key,
        };
        validate_discovery_key(key, scope)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallNode {
    pub source: CallSource,
    pub code_selector: Option<ExplicitCodeSelector>,
    #[serde(default)]
    pub allow_failure: bool,
}

impl CallNode {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        self.source.validate(&format!("{scope}.source"))?;
        if let Some(selector) = &self.code_selector {
            require_text(
                selector.repo_url(),
                &format!("{scope}.code_selector.repo_url"),
            )?;
            match selector {
                ExplicitCodeSelector::Branch { branch_name, .. } => {
                    require_text(branch_name, &format!("{scope}.code_selector.branch_name"))?
                }
                ExplicitCodeSelector::Commit { commit_sha, .. } => {
                    require_text(commit_sha, &format!("{scope}.code_selector.commit_sha"))?
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BranchNode {
    pub condition: ValueExpression,
    pub then_ir: WorkflowIr,
    pub else_ir: Option<WorkflowIr>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MapNode {
    pub item_argument: String,
    pub collection: ValueExpression,
    pub body_ir: WorkflowIr,
    pub max_items: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_success_ratio: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LoopNode {
    pub initial_state: Vec<NamedValueExpression>,
    pub body_ir: WorkflowIr,
    pub next_state: Vec<NamedValueExpression>,
    pub continue_condition: ValueExpression,
    pub max_iterations: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpressionOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
}

impl ExpressionOperator {
    pub(crate) fn short_name(self) -> &'static str {
        match self {
            Self::Equal => "eq",
            Self::NotEqual => "ne",
            Self::LessThan => "lt",
            Self::LessThanOrEqual => "le",
            Self::GreaterThan => "gt",
            Self::GreaterThanOrEqual => "ge",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NamedValueExpression {
    pub name: String,
    pub value: ValueExpression,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ValueExpression {
    Literal(LogicalValue),
    InputReference(String),
    OutputReference {
        node_id: String,
        output_name: String,
    },
    ExecutionOutputReference(Uuid),
    Operation {
        operator: ExpressionOperator,
        arguments: Vec<ValueExpression>,
    },
    List(Vec<ValueExpression>),
    Object(Vec<NamedValueExpression>),
}

impl ValueExpression {
    /// Stable pre-order traversal. List, operation, and object field order is
    /// authored order. Object order is retained for presentation/round trips;
    /// field names, not order, define expression meaning.
    pub fn visit(&self, visitor: &mut impl FnMut(&Self)) {
        visitor(self);
        match self {
            Self::Operation { arguments, .. } | Self::List(arguments) => {
                for argument in arguments {
                    argument.visit(visitor);
                }
            }
            Self::Object(fields) => {
                for field in fields {
                    field.value.visit(visitor);
                }
            }
            _ => {}
        }
    }

    pub fn try_visit<E>(&self, visitor: &mut impl FnMut(&Self) -> Result<(), E>) -> Result<(), E> {
        visitor(self)?;
        match self {
            Self::Operation { arguments, .. } | Self::List(arguments) => {
                for argument in arguments {
                    argument.try_visit(visitor)?;
                }
            }
            Self::Object(fields) => {
                for field in fields {
                    field.value.try_visit(visitor)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Pre-order replacement. A replacement owns the complete subtree and is
    /// therefore not traversed a second time.
    pub fn transform(&self, rewrite: &mut impl FnMut(&Self) -> Option<Self>) -> Self {
        if let Some(replacement) = rewrite(self) {
            return replacement;
        }
        match self {
            Self::Operation {
                operator,
                arguments,
            } => Self::Operation {
                operator: *operator,
                arguments: arguments
                    .iter()
                    .map(|argument| argument.transform(rewrite))
                    .collect(),
            },
            Self::List(items) => {
                Self::List(items.iter().map(|item| item.transform(rewrite)).collect())
            }
            Self::Object(fields) => Self::Object(
                fields
                    .iter()
                    .map(|field| NamedValueExpression {
                        name: field.name.clone(),
                        value: field.value.transform(rewrite),
                    })
                    .collect(),
            ),
            _ => self.clone(),
        }
    }

    fn validate_in_scope(
        &self,
        scope: &str,
        valid_nodes: &BTreeSet<String>,
        valid_inputs: &BTreeSet<String>,
        mode: WorkflowValidationMode,
    ) -> Result<(), String> {
        match self {
            Self::Literal(value) => {
                value.validate(&format!("{scope}.literal"))?;
                if mode == WorkflowValidationMode::AdaptiveComplete {
                    value.reject_attached_artifact_content(&format!("{scope}.literal"))?;
                }
                if mode == WorkflowValidationMode::Complete
                    && !value.is_discovery_executor_materializable()
                {
                    return Err(format!(
                        "{scope}.literal cannot be materialized from complete discovery without private byte/storage state"
                    ));
                }
                Ok(())
            }
            Self::InputReference(name) => {
                validate_identifier(name, &format!("{scope}.input"))?;
                if !mode.allows_unknown_inputs() && !valid_inputs.contains(name) {
                    return Err(format!("{scope} references unknown input '{name}'"));
                }
                Ok(())
            }
            Self::OutputReference {
                node_id,
                output_name,
            } => {
                validate_node_id(node_id, &format!("{scope}.node_id"))?;
                validate_identifier(output_name, &format!("{scope}.output_name"))?;
                if !mode.allows_external_output_refs() && !valid_nodes.contains(node_id) {
                    return Err(format!("{scope} references unknown node '{node_id}'"));
                }
                Ok(())
            }
            Self::ExecutionOutputReference(_) if !mode.allows_execution_outputs() => Err(format!(
                "{scope} may only reference an execution output in an authorized adaptive completion"
            )),
            Self::ExecutionOutputReference(_) => Ok(()),
            Self::Operation { arguments, .. } => {
                if arguments.len() != 2 {
                    return Err(format!(
                        "{scope}.operation must have exactly 2 arguments, got {}",
                        arguments.len()
                    ));
                }
                for (index, argument) in arguments.iter().enumerate() {
                    argument.validate_in_scope(
                        &format!("{scope}.arguments[{index}]"),
                        valid_nodes,
                        valid_inputs,
                        mode,
                    )?;
                }
                Ok(())
            }
            Self::List(items) => {
                for (index, item) in items.iter().enumerate() {
                    item.validate_in_scope(
                        &format!("{scope}.items[{index}]"),
                        valid_nodes,
                        valid_inputs,
                        mode,
                    )?;
                }
                Ok(())
            }
            Self::Object(fields) => validate_named_expressions(
                fields,
                &format!("{scope}.fields"),
                Some(IdentifierRequirement::AnyNonEmpty),
                valid_nodes,
                valid_inputs,
                mode,
            ),
        }
    }
}

#[derive(Clone, Copy)]
enum IdentifierRequirement {
    Identifier,
    AnyNonEmpty,
}

fn validate_named_expressions(
    expressions: &[NamedValueExpression],
    scope: &str,
    name_requirement: Option<IdentifierRequirement>,
    valid_nodes: &BTreeSet<String>,
    valid_inputs: &BTreeSet<String>,
    mode: WorkflowValidationMode,
) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for (index, expression) in expressions.iter().enumerate() {
        let field_scope = format!("{scope}[{index}]");
        match name_requirement {
            Some(IdentifierRequirement::Identifier) => {
                validate_identifier(&expression.name, &format!("{field_scope}.name"))?
            }
            Some(IdentifierRequirement::AnyNonEmpty) => {
                require_text(&expression.name, &format!("{field_scope}.name"))?
            }
            None => {}
        }
        if !seen.insert(expression.name.as_str()) {
            return Err(format!(
                "{scope} contains duplicate field '{}'",
                expression.name
            ));
        }
        expression.value.validate_in_scope(
            &format!("{field_scope}.value"),
            valid_nodes,
            valid_inputs,
            mode,
        )?;
    }
    Ok(())
}

fn expression_names(expressions: &[NamedValueExpression]) -> BTreeSet<String> {
    expressions
        .iter()
        .map(|expression| expression.name.clone())
        .collect()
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

fn require_text(value: &str, scope: &str) -> Result<(), String> {
    if value.is_empty() || value.trim() != value || value.contains('\0') {
        Err(format!("{scope} must be non-empty and normalized"))
    } else {
        Ok(())
    }
}

#[cfg(test)]
#[path = "workflow_model/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "workflow_model_regressions.rs"]
mod regressions;
