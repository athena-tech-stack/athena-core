//! Native discovery/workflow compiler boundary.
//!
//! Compile the admitted workflow into typed executable nodes, preserving logical
//! expressions during target resolution, defaulting, and reference validation.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};

use crate::cross_repo::{CodeRef, NativeCrossRepoResolution};
use crate::discovery_model::{
    BlockEnvironment, ConfigRef, DiscoveredBlock, DiscoveredWorkflow, NativeDiscoverySnapshot,
};
use crate::expansion_ancestry::{
    append_block_expansion_ancestry, append_expansion_identity, root_expansion_ancestry,
    ExpansionIdentity,
};
use crate::logical_value::{EncodedValue, EncodedValueBody, LogicalValue, ObjectField};
use crate::workflow_model::executable::{
    expression_bindings, ExecutableExpander, ExecutableLeaf, ExecutableNode, ExecutableNodeKind,
    ExecutableWorkflow,
};
use crate::workflow_model::{
    CallSource, NamedValueExpression, ValueExpression, WorkflowIr, WorkflowNode, WorkflowNodeKind,
    WorkflowValidationMode,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeCompileError {
    /// The node needs an immutable cross-repository discovery resolution that
    /// was not supplied to this pure compiler.
    CrossRepoNeeded {
        node_id: String,
    },
    Validation(String),
}

impl std::fmt::Display for NativeCompileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CrossRepoNeeded { node_id } => {
                write!(f, "node '{node_id}' requires cross-repo resolution")
            }
            Self::Validation(message) => f.write_str(message),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeCallTargetError {
    CrossRepoNeeded { node_id: String },
    Validation(String),
}

fn validation(message: impl Into<String>) -> NativeCompileError {
    NativeCompileError::Validation(message.into())
}

#[derive(Debug, Clone)]
pub enum NativeResolvedCallKind {
    Leaf { block_key: String, language: String },
    Workflow { workflow_key: String },
}

#[derive(Debug, Clone)]
pub struct NativeResolvedCallTarget {
    pub kind: NativeResolvedCallKind,
    pub code_ref: CodeRef,
    pub input_expressions: Vec<NamedValueExpression>,
    pub output_names: BTreeSet<String>,
    pub environment: Option<BlockEnvironment>,
    pub config: Option<EncodedValue>,
    pub config_ref: Option<ConfigRef>,
    pub secrets: Vec<String>,
}

pub struct NativeCompileRequest<'a> {
    pub discovery_snapshot: &'a NativeDiscoverySnapshot,
    pub workflow_key: &'a str,
    pub code_ref: &'a CodeRef,
    pub input_values: &'a [ObjectField],
    pub config_overrides: Option<&'a Value>,
    pub launch_policy: Option<&'a Value>,
    pub gates: Vec<Value>,
    pub cross_repo: &'a BTreeMap<String, NativeCrossRepoResolution>,
}

pub fn resolve_native_call_target(
    node: &WorkflowNode,
    call: &crate::workflow_model::CallNode,
    containing_snapshot: &NativeDiscoverySnapshot,
    containing_code_ref: &CodeRef,
    cross_repo: &BTreeMap<String, NativeCrossRepoResolution>,
) -> Result<NativeResolvedCallTarget, NativeCallTargetError> {
    call.validate(&format!("Workflow node '{}'.call", node.id))
        .map_err(NativeCallTargetError::Validation)?;
    let (snapshot, code_ref) = if let Some(selector) = &call.code_selector {
        let key = selector.lookup_key();
        let resolution =
            cross_repo
                .get(&key)
                .ok_or_else(|| NativeCallTargetError::CrossRepoNeeded {
                    node_id: node.id.clone(),
                })?;
        (&resolution.discovery_snapshot, resolution.code_ref.clone())
    } else {
        (containing_snapshot, containing_code_ref.clone())
    };
    let context = format!("{}@{}", code_ref.repo_url, code_ref.commit_sha);

    match &call.source {
        CallSource::Block(block_key) => {
            let block = snapshot.block(block_key).ok_or_else(|| {
                NativeCallTargetError::Validation(format!(
                    "Workflow node '{}' references unknown block '{}' at {context}",
                    node.id, block_key
                ))
            })?;
            let inputs = normalize_block_call_inputs(node, block)?;
            let config = snapshot.block_config(block_key).ok_or_else(|| {
                NativeCallTargetError::Validation(format!(
                    "Workflow node '{}' target block '{}' has no resolved config at {context}",
                    node.id, block_key
                ))
            })?;
            Ok(NativeResolvedCallTarget {
                kind: NativeResolvedCallKind::Leaf {
                    block_key: block_key.clone(),
                    language: block.language.clone(),
                },
                code_ref,
                input_expressions: inputs,
                output_names: block.outputs.iter().cloned().collect(),
                environment: Some(block.environment.clone()),
                config: Some(config.config.clone()),
                config_ref: block.config_ref.clone(),
                secrets: block.secrets.clone(),
            })
        }
        CallSource::Workflow(workflow_key) => {
            let workflow = snapshot.workflow(workflow_key).ok_or_else(|| {
                NativeCallTargetError::Validation(format!(
                    "Workflow node '{}' references unknown workflow '{}' at {context}",
                    node.id, workflow_key
                ))
            })?;
            workflow
                .spec
                .validate(WorkflowValidationMode::Complete)
                .map_err(|error| {
                    NativeCallTargetError::Validation(format!(
                        "Workflow node '{}' target workflow '{}' is invalid: {error}",
                        node.id, workflow_key
                    ))
                })?;
            Ok(NativeResolvedCallTarget {
                kind: NativeResolvedCallKind::Workflow {
                    workflow_key: workflow_key.clone(),
                },
                code_ref,
                input_expressions: normalize_workflow_call_inputs(node, workflow)?,
                output_names: workflow.spec.interface.outputs.iter().cloned().collect(),
                environment: None,
                config: None,
                config_ref: None,
                secrets: vec![],
            })
        }
    }
}

fn normalize_block_call_inputs(
    node: &WorkflowNode,
    block: &DiscoveredBlock,
) -> Result<Vec<NamedValueExpression>, NativeCallTargetError> {
    let authored = node_input_map(node)?;
    let known: BTreeSet<&str> = block
        .inputs
        .iter()
        .map(|input| input.name.as_str())
        .collect();
    reject_unknown_call_inputs(&node.id, &block.block_key, authored.keys().copied(), &known)?;
    let mut normalized = Vec::with_capacity(block.inputs.len());
    for input in &block.inputs {
        let Some(value) = authored.get(input.name.as_str()) else {
            if input.required {
                return Err(NativeCallTargetError::Validation(format!(
                    "Workflow node '{}' is missing required input '{}' for block '{}'",
                    node.id, input.name, block.block_key
                )));
            }
            // Omission is semantic for source-language callables: the Python SDK's
            // reflected default remains the only owner.
            continue;
        };
        normalized.push(NamedValueExpression {
            name: input.name.clone(),
            value: (*value).clone(),
        });
    }
    Ok(normalized)
}

fn normalize_workflow_call_inputs(
    node: &WorkflowNode,
    workflow: &DiscoveredWorkflow,
) -> Result<Vec<NamedValueExpression>, NativeCallTargetError> {
    let authored = node_input_map(node)?;
    let known: BTreeSet<&str> = workflow
        .spec
        .interface
        .inputs
        .iter()
        .map(|input| input.name.as_str())
        .collect();
    reject_unknown_call_inputs(
        &node.id,
        &workflow.workflow_key,
        authored.keys().copied(),
        &known,
    )?;
    let mut normalized = Vec::with_capacity(workflow.spec.interface.inputs.len());
    for input in &workflow.spec.interface.inputs {
        let value = if let Some(value) = authored.get(input.name.as_str()) {
            (*value).clone()
        } else if input.required {
            return Err(NativeCallTargetError::Validation(format!(
                "Workflow node '{}' is missing required input '{}' for workflow '{}'",
                node.id, input.name, workflow.workflow_key
            )));
        } else {
            ValueExpression::Literal(input.default_value.clone().unwrap_or(LogicalValue::Null))
        };
        normalized.push(NamedValueExpression {
            name: input.name.clone(),
            value,
        });
    }
    Ok(normalized)
}

fn node_input_map(
    node: &WorkflowNode,
) -> Result<BTreeMap<&str, &ValueExpression>, NativeCallTargetError> {
    let mut inputs = BTreeMap::new();
    for input in &node.inputs {
        if inputs.insert(input.name.as_str(), &input.value).is_some() {
            return Err(NativeCallTargetError::Validation(format!(
                "Workflow node '{}' contains duplicate input '{}'",
                node.id, input.name
            )));
        }
    }
    Ok(inputs)
}

fn reject_unknown_call_inputs<'a>(
    node_id: &str,
    target: &str,
    authored: impl Iterator<Item = &'a str>,
    known: &BTreeSet<&str>,
) -> Result<(), NativeCallTargetError> {
    let unknown: Vec<&str> = authored.filter(|name| !known.contains(name)).collect();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(NativeCallTargetError::Validation(format!(
            "Workflow node '{node_id}' passes unknown input(s) {unknown:?} to '{target}'"
        )))
    }
}

pub fn compile_native_workflow_snapshot(
    request: &NativeCompileRequest<'_>,
    project_value: &dyn Fn(&LogicalValue) -> Result<Value, String>,
) -> Result<ExecutableWorkflow, NativeCompileError> {
    request.discovery_snapshot.validate().map_err(validation)?;
    let workflow_key = request.workflow_key.trim();
    if workflow_key.is_empty() {
        return Err(validation("workflow_key is required"));
    }
    let workflow = request
        .discovery_snapshot
        .workflow(workflow_key)
        .ok_or_else(|| {
            validation(format!(
                "Discovery snapshot does not contain workflow '{workflow_key}'"
            ))
        })?;
    workflow
        .spec
        .validate(WorkflowValidationMode::Complete)
        .map_err(validation)?;
    let validated_inputs = workflow
        .spec
        .validate_root_inputs(request.input_values)
        .map_err(validation)?;
    let root_ancestry =
        root_expansion_ancestry(request.code_ref, workflow_key).map_err(validation)?;
    let config_overrides =
        crate::config_overrides::ConfigOverrides::compile(request.config_overrides)
            .map_err(validation)?;
    let execution_policies =
        crate::launch_policy::ExecutionPolicies::compile(request.launch_policy)
            .map_err(|error| validation(error.to_string()))?;
    let normalized_gates =
        crate::launch_gates::normalize_launch_gates(&request.gates, "Launch gate")
            .map_err(|error| validation(error.to_string()))?;
    let mut execution = BTreeMap::new();
    let mut resolved_outputs = BTreeMap::new();
    for node in &workflow.spec.ir.nodes {
        let executable = match &node.kind {
            WorkflowNodeKind::Call(call) => {
                let target = resolve_native_call_target(
                    node,
                    call,
                    request.discovery_snapshot,
                    request.code_ref,
                    request.cross_repo,
                )
                .map_err(|error| match error {
                    NativeCallTargetError::CrossRepoNeeded { node_id } => {
                        NativeCompileError::CrossRepoNeeded { node_id }
                    }
                    NativeCallTargetError::Validation(message) => validation(message),
                })?;
                resolved_outputs.insert(node.id.clone(), target.output_names.clone());
                executable_for_resolved_call(
                    node,
                    target,
                    &execution_policies,
                    &node.id,
                    &root_ancestry,
                    &config_overrides,
                )
                .map_err(validation)?
            }
            structural => ExecutableNode {
                plan_node_id: node.id.clone(),
                label: Some(node.label.clone()),
                code_ref: request.code_ref.clone(),
                authored_code_selector: None,
                allow_failure: false,
                policy: execution_policies
                    .resolve(&node.id, None)
                    .map_err(|error| validation(error.to_string()))?,
                input_exprs: expression_bindings(&node.inputs),
                expansion_ancestry: root_ancestry.clone(),
                kind: ExecutableNodeKind::Expander(
                    compile_expander(structural).map_err(validation)?,
                ),
            },
        };
        execution.insert(node.id.clone(), executable);
    }
    validate_native_current_level_output_refs(&workflow.spec.ir, &resolved_outputs)
        .map_err(validation)?;
    let input_values =
        project_named_values(&validated_inputs, project_value).map_err(validation)?;
    let compiled = ExecutableWorkflow {
        workflow_spec: workflow.spec.clone(),
        root_code_ref: request.code_ref.clone(),
        input_values: input_values.clone(),
        execution_policies,
        config_overrides,
        launch_snapshot: Map::from_iter([
            ("inputs".into(), Value::Object(input_values)),
            ("gates".into(), Value::Array(normalized_gates)),
        ]),
        execution,
        workflow_graph: None,
    };
    compiled.validate().map_err(validation)?;
    Ok(compiled)
}

/// Construct canonical expansion ancestry for one resolved native target.
pub fn native_target_ancestry(
    node_id: &str,
    target: &NativeResolvedCallTarget,
    containing: &[ExpansionIdentity],
) -> Result<Vec<ExpansionIdentity>, String> {
    let code_ref = &target.code_ref;
    let scope = format!("Workflow node '{node_id}'");
    let ancestry = match &target.kind {
        NativeResolvedCallKind::Leaf { block_key, .. } => {
            append_block_expansion_ancestry(containing, &code_ref, block_key, &scope)?
        }
        NativeResolvedCallKind::Workflow { workflow_key } => append_expansion_identity(
            containing,
            ExpansionIdentity::workflow(&code_ref, workflow_key)?,
            &scope,
        )?,
    };
    Ok(ancestry)
}

/// Root and fragment compilation construct the same admitted executable call.
pub fn executable_for_resolved_call(
    node: &WorkflowNode,
    target: NativeResolvedCallTarget,
    policies: &crate::launch_policy::ExecutionPolicies,
    policy_node_id: &str,
    ancestry: &[ExpansionIdentity],
    config_overrides: &crate::config_overrides::ConfigOverrides,
) -> Result<ExecutableNode, String> {
    let block = match &target.kind {
        NativeResolvedCallKind::Leaf { block_key, .. } => {
            Some((target.code_ref.repo_url.as_str(), block_key.as_str()))
        }
        NativeResolvedCallKind::Workflow { .. } => None,
    };
    let policy = policies
        .resolve(policy_node_id, block)
        .map_err(|error| error.to_string())?;
    let expansion_ancestry = native_target_ancestry(&node.id, &target, ancestry)?;
    let input_exprs = expression_bindings(&target.input_expressions);
    let kind = match target.kind {
        NativeResolvedCallKind::Leaf {
            block_key,
            language,
        } => {
            let environment = target.environment.expect("resolved leaf environment");
            policy
                .effective_backends(&node.id, &environment.backends)
                .map_err(|error| error.to_string())?;
            let config = decode_config(
                target.config.as_ref().expect("resolved leaf config"),
                &node.id,
            )?;
            let config = config_overrides.resolve(
                policy_node_id,
                (&target.code_ref.repo_url, &block_key),
                config.as_object().expect("validated config object"),
            );
            ExecutableNodeKind::Leaf(ExecutableLeaf {
                block_key,
                language,
                environment,
                config,
                config_ref: target.config_ref,
                secrets: target.secrets,
                output_names: target.output_names.into_iter().collect(),
            })
        }
        NativeResolvedCallKind::Workflow { workflow_key } => {
            ExecutableNodeKind::Expander(ExecutableExpander::Call { workflow_key })
        }
    };
    let (authored_code_selector, allow_failure) = match &node.kind {
        WorkflowNodeKind::Call(call) => (call.code_selector.clone(), call.allow_failure),
        _ => (None, false),
    };
    Ok(ExecutableNode {
        plan_node_id: node.id.clone(),
        label: Some(node.label.clone()),
        code_ref: target.code_ref,
        authored_code_selector,
        allow_failure,
        policy: policy.clone(),
        input_exprs,
        expansion_ancestry,
        kind,
    })
}

pub fn validate_native_current_level_output_refs(
    ir: &WorkflowIr,
    resolved_outputs: &BTreeMap<String, BTreeSet<String>>,
) -> Result<(), String> {
    validate_native_output_refs_ir(ir, &BTreeMap::new(), resolved_outputs, true, "workflow")
}

fn validate_native_output_refs_ir(
    ir: &WorkflowIr,
    inherited: &BTreeMap<String, Option<BTreeSet<String>>>,
    resolved_here: &BTreeMap<String, BTreeSet<String>>,
    resolve_calls_here: bool,
    scope: &str,
) -> Result<(), String> {
    let mut available = inherited.clone();
    for node in &ir.nodes {
        let outputs = match &node.kind {
            WorkflowNodeKind::Call(_) if resolve_calls_here => resolved_here.get(&node.id).cloned(),
            WorkflowNodeKind::Call(_) => None,
            WorkflowNodeKind::Branch(branch) => Some(expression_name_set(&branch.then_ir.outputs)),
            WorkflowNodeKind::Map(map) => Some(expression_name_set(&map.body_ir.outputs)),
            WorkflowNodeKind::Loop(loop_node) => {
                Some(expression_name_set(&loop_node.initial_state))
            }
        };
        available.insert(node.id.clone(), outputs);
    }
    for node in &ir.nodes {
        validate_native_expression_fields(
            &node.inputs,
            &format!("{scope} node '{}' input", node.id),
            &available,
        )?;
        match &node.kind {
            WorkflowNodeKind::Branch(branch) => {
                validate_native_expression(
                    &branch.condition,
                    &format!("{scope} branch '{}' condition", node.id),
                    &available,
                )?;
                validate_native_output_refs_ir(
                    &branch.then_ir,
                    &available,
                    &BTreeMap::new(),
                    false,
                    &format!("{scope}.{}.then", node.id),
                )?;
                if let Some(else_ir) = &branch.else_ir {
                    validate_native_output_refs_ir(
                        else_ir,
                        &available,
                        &BTreeMap::new(),
                        false,
                        &format!("{scope}.{}.else", node.id),
                    )?;
                }
            }
            WorkflowNodeKind::Map(map) => {
                validate_native_expression(
                    &map.collection,
                    &format!("{scope} map '{}' collection", node.id),
                    &available,
                )?;
                validate_native_output_refs_ir(
                    &map.body_ir,
                    &available,
                    &BTreeMap::new(),
                    false,
                    &format!("{scope}.{}.body", node.id),
                )?;
            }
            WorkflowNodeKind::Loop(loop_node) => {
                validate_native_expression_fields(
                    &loop_node.initial_state,
                    &format!("{scope} loop '{}' initial_state", node.id),
                    &available,
                )?;
                validate_native_output_refs_ir(
                    &loop_node.body_ir,
                    &available,
                    &BTreeMap::new(),
                    false,
                    &format!("{scope}.{}.body", node.id),
                )?;
                validate_native_expression_fields(
                    &loop_node.next_state,
                    &format!("{scope} loop '{}' next_state", node.id),
                    &available,
                )?;
                validate_native_expression(
                    &loop_node.continue_condition,
                    &format!("{scope} loop '{}' continue_condition", node.id),
                    &available,
                )?;
            }
            WorkflowNodeKind::Call(_) => {}
        }
    }
    validate_native_expression_fields(&ir.outputs, &format!("{scope} output"), &available)
}

fn validate_native_expression_fields(
    fields: &[NamedValueExpression],
    scope: &str,
    available: &BTreeMap<String, Option<BTreeSet<String>>>,
) -> Result<(), String> {
    for field in fields {
        validate_native_expression(
            &field.value,
            &format!("{scope} '{}'", field.name),
            available,
        )?;
    }
    Ok(())
}

fn validate_native_expression(
    expression: &ValueExpression,
    scope: &str,
    available: &BTreeMap<String, Option<BTreeSet<String>>>,
) -> Result<(), String> {
    expression.try_visit(&mut |node| {
        if let ValueExpression::OutputReference {
            node_id,
            output_name,
        } = node
        {
            if let Some(Some(outputs)) = available.get(node_id) {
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

fn expression_name_set(fields: &[NamedValueExpression]) -> BTreeSet<String> {
    fields.iter().map(|field| field.name.clone()).collect()
}

/// Canonical typed literal storage for executable snapshots.
pub fn project_logical_value(value: &LogicalValue) -> Result<Value, String> {
    serde_json::to_value(value).map_err(|error| error.to_string())
}

pub fn exact_json_value_projection(value: &LogicalValue) -> Result<Value, String> {
    value.to_exact_json()
}

pub(crate) fn compile_expander(kind: &WorkflowNodeKind) -> Result<ExecutableExpander, String> {
    Ok(match kind {
        WorkflowNodeKind::Call(_) => {
            return Err("workflow calls must resolve before executable construction".into())
        }
        WorkflowNodeKind::Branch(branch) => ExecutableExpander::Branch {
            condition: branch.condition.clone(),
            then_ir: branch.then_ir.clone(),
            else_ir: branch.else_ir.clone(),
        },
        WorkflowNodeKind::Map(map) => ExecutableExpander::Map {
            collection: map.collection.clone(),
            item_arg: map.item_argument.clone(),
            body_ir: map.body_ir.clone(),
            max_items: map.max_items,
            min_success_ratio: map.min_success_ratio,
        },
        WorkflowNodeKind::Loop(loop_node) => ExecutableExpander::Loop {
            state: expression_bindings(&loop_node.initial_state),
            continue_condition: loop_node.continue_condition.clone(),
            body_ir: loop_node.body_ir.clone(),
            next_state: loop_node.next_state.clone(),
            max_iterations: loop_node.max_iterations,
        },
    })
}

fn project_named_values(
    fields: &[ObjectField],
    project_value: &dyn Fn(&LogicalValue) -> Result<Value, String>,
) -> Result<Map<String, Value>, String> {
    let mut object = Map::new();
    for field in fields {
        object.insert(field.name.clone(), project_value(&field.value)?);
    }
    Ok(object)
}

/// Lower one validated authored environment into the existing executor shape.
pub fn project_environment(environment: &BlockEnvironment) -> Value {
    json!({
        "image": environment.image,
        "image_spec": environment.image_spec.as_ref().map(|spec| json!({
            "kind": "dockerfile",
            "dockerfile": spec.dockerfile,
            "context": spec.context,
            "target": spec.target,
            "platform": spec.platform,
            "build_args": spec.build_arguments.iter().map(|item| (item.name.clone(), Value::String(item.value.clone()))).collect::<Map<_, _>>(),
            "fingerprint_mode": match spec.fingerprint_mode {
                crate::discovery_model::ImageFingerprintMode::ContextDigest => "context_digest",
                crate::discovery_model::ImageFingerprintMode::Commit => "commit",
            },
            "context_digest": spec.context_digest,
        })),
        "executable": environment.executable,
        "resources": {
            "cpu": environment.resources.cpu,
            "memory": environment.resources.memory,
            "shared_memory": environment.resources.shared_memory,
            "ephemeral_storage": environment.resources.ephemeral_storage,
            "gpu": environment.resources.gpu,
            "gpu_memory": environment.resources.gpu_memory,
            "accelerator_class": environment.resources.accelerator_class,
        },
        "backends": environment.backends.iter().map(|backend| backend.as_str()).collect::<Vec<_>>(),
        "env": environment.environment_variables.iter().map(|item| (item.name.clone(), Value::String(item.value.clone()))).collect::<Map<_, _>>(),
    })
}

/// Decode the deliberately JSON-native resolved block configuration at the
/// executor boundary.
pub fn decode_config(config: &EncodedValue, node_id: &str) -> Result<Value, String> {
    decode_json_document(config).and_then(|value| {
        if value.is_object() {
            Ok(value)
        } else {
            Err(format!(
                "Workflow node '{node_id}' resolved config must be a JSON object"
            ))
        }
    })
}

fn decode_json_document(encoded: &EncodedValue) -> Result<Value, String> {
    let EncodedValueBody::InlineBytes(bytes) = &encoded.body else {
        return Err(format!(
            "encoded JSON document '{}' must be inline at this boundary",
            encoded.codec
        ));
    };
    serde_json::from_slice(bytes).map_err(|error| {
        format!(
            "encoded JSON document '{}' is invalid: {error}",
            encoded.codec
        )
    })
}

/// Persist/project one exact native CodeRef at the private JSON boundary.
pub fn code_ref_json(code_ref: &CodeRef) -> Value {
    json!({"repo_url": code_ref.repo_url, "commit_sha": code_ref.commit_sha})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery_model::*;
    use crate::logical_value::{EncodedValueBody, LogicalValue};
    use crate::workflow_model::*;

    fn config() -> EncodedValue {
        EncodedValue {
            codec: BLOCK_CONFIG_CODEC.into(),
            body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
            media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.into()),
            schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.into()),
        }
    }

    fn snapshot() -> NativeDiscoverySnapshot {
        let block = DiscoveredBlock {
            block_key: "blocks.py:echo".into(),
            name: "Echo".into(),
            inputs: vec![
                BlockInput {
                    name: "value".into(),
                    source_type: "int".into(),
                    value_type: WorkflowValueType::ControlValue,
                    required: true,
                },
                BlockInput {
                    name: "limit".into(),
                    source_type: "int | None".into(),
                    value_type: WorkflowValueType::ControlValue,
                    required: false,
                },
            ],
            outputs: vec!["result".into()],
            config_ref: Some(ConfigRef {
                search_path: "configs".into(),
                config_name: "echo".into(),
                overrides: vec!["profile=test".into()],
            }),
            secrets: vec![],
            environment: BlockEnvironment {
                image: None,
                image_spec: None,
                executable: vec!["python".into()],
                resources: AuthoredResourceSpec::default(),
                backends: vec![ExecutionBackend::Process],
                environment_variables: vec![],
            },
            description: None,
            language: "python".into(),
        };
        let workflow = DiscoveredWorkflow {
            workflow_key: "flows.py:main".into(),
            name: "Main".into(),
            spec: WorkflowSpec::try_new(
                WorkflowInterface {
                    inputs: vec![WorkflowInput {
                        name: "seed".into(),
                        value_type: WorkflowValueType::ControlValue,
                        required: true,
                        default_value: None,
                        description: None,
                        validation_schema: None,
                    }],
                    outputs: vec!["result".into()],
                },
                WorkflowIr {
                    nodes: vec![WorkflowNode {
                        id: "echo".into(),
                        label: "Echo".into(),
                        kind: WorkflowNodeKind::Call(CallNode {
                            source: CallSource::Block("blocks.py:echo".into()),
                            code_selector: None,
                            allow_failure: false,
                        }),
                        inputs: vec![NamedValueExpression {
                            name: "value".into(),
                            value: ValueExpression::InputReference("seed".into()),
                        }],
                    }],
                    outputs: vec![NamedValueExpression {
                        name: "result".into(),
                        value: ValueExpression::OutputReference {
                            node_id: "echo".into(),
                            output_name: "result".into(),
                        },
                    }],
                },
                WorkflowValidationMode::Complete,
            )
            .unwrap(),
            description: None,
            language: "python".into(),
        };
        NativeDiscoverySnapshot::try_new(
            BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![block], vec![workflow]).unwrap(),
            vec![BlockConfigEntry {
                block_key: "blocks.py:echo".into(),
                config: config(),
                is_composed: false,
            }],
            vec![],
            vec![],
            BTreeMap::from([("python".into(), "1.0.0".into())]),
        )
        .unwrap()
    }

    #[test]
    fn root_and_every_fragment_use_frozen_block_rules_without_parent_inheritance() {
        use crate::workflow_fragments_native::{
            materialize_workflow_fragment, NativeFragmentMaterializeRequest,
        };
        let snapshot = snapshot();
        let code_ref = CodeRef::try_new("https://example.com/repo.git", "abc123").unwrap();
        let input = json!({
            "defaults": {"placement": {"queue_timeout_s": 123}},
            "overrides": [
                {"block": {"repo_url": "https://example.com/repo.git", "block_key": "blocks.py:echo"},
                 "pool_ref": {"scope": "lab", "name": "evaluation"}, "placement": {"priority": 7}},
                {"node": "echo", "pool_ref": {"scope": "lab", "name": "training"}, "placement": {"priority": 9}},
                {"node": ".+/echo", "placement": {"max_execution_s": 100}},
                {"node": "map\\[1\\]/echo", "placement": {"priority": 6}}
            ]
        });
        let compiled = compile_native_workflow_snapshot(
            &NativeCompileRequest {
                discovery_snapshot: &snapshot,
                workflow_key: "flows.py:main",
                code_ref: &code_ref,
                input_values: &[ObjectField {
                    name: "seed".into(),
                    value: LogicalValue::Integer("1".into()),
                }],
                config_overrides: Some(&json!({"overrides": [
                    {"node": "echo", "values": {"epochs": 30}},
                    {"node": ".+/echo", "values": {"epochs": 20}},
                    {"node": r"map\[1\]/echo", "values": {"epochs": 7}}
                ]})),
                launch_policy: Some(&input),
                gates: vec![],
                cross_repo: &BTreeMap::new(),
            },
            &project_logical_value,
        )
        .unwrap();
        assert_eq!(compiled.execution["echo"].policy.pool_ref.name, "training");
        assert_eq!(compiled.execution["echo"].policy.placement.priority, 9);
        assert_eq!(
            compiled.execution["echo"].leaf().unwrap().config["epochs"],
            30
        );
        let frozen = compiled.execution_policies.clone();
        let ancestry = root_expansion_ancestry(&code_ref, "flows.py:outer").unwrap();
        // These are the native boundaries used by static calls, returned
        // expansions, branches, map items, and successive loop iterations.
        for (prefix, mode) in [
            ("subworkflow", WorkflowValidationMode::Complete),
            ("returned", WorkflowValidationMode::AdaptiveComplete),
            ("branch", WorkflowValidationMode::InlineBoundary),
            ("map[0]", WorkflowValidationMode::InlineBoundary),
            ("map[1]", WorkflowValidationMode::InlineBoundary),
            ("loop/iter_0", WorkflowValidationMode::InlineBoundary),
            ("loop/iter_1", WorkflowValidationMode::InlineBoundary),
        ] {
            let fragment = materialize_workflow_fragment(&NativeFragmentMaterializeRequest {
                discovery_snapshot: &snapshot,
                workflow_spec: &compiled.workflow_spec,
                node_id_prefix: prefix,
                input_bindings: &[NamedValueExpression {
                    name: "seed".into(),
                    value: ValueExpression::Literal(LogicalValue::Integer("1".into())),
                }],
                execution_policies: &frozen,
                config_overrides: &compiled.config_overrides,
                code_ref: &code_ref,
                cross_repo: &BTreeMap::new(),
                expansion_ancestry: &ancestry,
                validation_mode: mode,
            })
            .unwrap();
            let node = &fragment.nodes[0].1;
            assert_eq!(
                node.leaf().unwrap().config["epochs"],
                if prefix == "map[1]" { 7 } else { 20 }
            );
            assert_eq!(node.policy.pool_ref.name, "evaluation", "{prefix}");
            assert_eq!(
                node.policy.placement.priority,
                if prefix == "map[1]" { 6 } else { 7 }
            );
            assert_eq!(node.policy.placement.queue_timeout_s, 123);
            assert_eq!(node.policy.placement.max_execution_s, Some(100));
            assert_eq!(
                node.leaf().unwrap().environment,
                compiled.execution["echo"].leaf().unwrap().environment
            );
            let retained = ExecutableNode::from_storage_json(node.to_storage_json()).unwrap();
            assert_eq!(retained.policy, node.policy);
        }
        assert_eq!(frozen, compiled.execution_policies);
    }

    #[test]
    fn block_policy_backend_compatibility_is_checked_when_target_resolves() {
        let snapshot = snapshot();
        let code_ref = CodeRef::try_new("example.com/repo", "abc123").unwrap();
        let error = compile_native_workflow_snapshot(&NativeCompileRequest {
            discovery_snapshot: &snapshot, workflow_key: "flows.py:main", code_ref: &code_ref,
            input_values: &[ObjectField { name: "seed".into(), value: LogicalValue::Integer("1".into()) }],
            config_overrides: None,
            launch_policy: Some(&json!({"overrides": [{"block": {"repo_url":"example.com/repo", "block_key":"blocks.py:echo"}, "placement":{"backends":["kubernetes"]}}]})),
            gates: vec![], cross_repo: &BTreeMap::new(),
        }, &project_logical_value).unwrap_err();
        assert!(error.to_string().contains("subset"), "{error}");
    }

    #[test]
    fn native_compile_keeps_workflow_typed_until_final_projection() {
        let snapshot = snapshot();
        let code_ref = CodeRef::try_new("https://example.com/repo.git", "abc123").unwrap();
        let inputs = vec![ObjectField {
            name: "seed".into(),
            value: LogicalValue::Integer("1234567890123456789012345678901234567890".into()),
        }];
        let compiled = compile_native_workflow_snapshot(
            &NativeCompileRequest {
                discovery_snapshot: &snapshot,
                workflow_key: "flows.py:main",
                code_ref: &code_ref,
                input_values: &inputs,
                config_overrides: None,
                launch_policy: None,
                gates: vec![],
                cross_repo: &BTreeMap::new(),
            },
            &project_logical_value,
        )
        .expect("compile");
        assert_eq!(
            compiled.workflow_spec.interface.inputs[0].value_type,
            crate::workflow_model::WorkflowValueType::ControlValue
        );
        let node = &compiled.execution["echo"];
        let leaf = node.leaf().unwrap();
        assert_eq!(leaf.path_and_entrypoint().0, "blocks.py");
        assert_eq!(
            serde_json::to_value(leaf.config_ref.as_ref().unwrap()).unwrap(),
            json!({"search_path":"configs", "config_name":"echo", "overrides":["profile=test"]})
        );
        assert_eq!(
            node.input_exprs
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["value"],
            "omitted optional bindings retain source defaults"
        );
        assert_eq!(
            serde_json::from_value::<LogicalValue>(compiled.input_values["seed"].clone()).unwrap(),
            LogicalValue::Integer("1234567890123456789012345678901234567890".into())
        );
        assert_eq!(
            ExecutableWorkflow::from_storage_json(compiled.to_storage_json()).unwrap(),
            compiled
        );
    }

    #[test]
    fn native_compile_rejects_an_omitted_required_block_binding() {
        let mut snapshot = snapshot();
        snapshot.registry.workflows[0].spec.ir.nodes[0]
            .inputs
            .clear();
        let code_ref = CodeRef::try_new("https://example.com/repo.git", "abc123").unwrap();
        let error = compile_native_workflow_snapshot(
            &NativeCompileRequest {
                discovery_snapshot: &snapshot,
                workflow_key: "flows.py:main",
                code_ref: &code_ref,
                input_values: &[ObjectField {
                    name: "seed".into(),
                    value: LogicalValue::Integer("1".into()),
                }],
                config_overrides: None,
                launch_policy: None,
                gates: vec![],
                cross_repo: &BTreeMap::new(),
            },
            &project_logical_value,
        )
        .expect_err("required block binding");
        let message = error.to_string();
        assert!(message.contains("missing required input"), "{message}");
        assert!(message.contains("value"), "{message}");
    }

    #[test]
    fn policy_matches_resolved_target_repository_across_revisions() {
        use crate::cross_repo::ExplicitCodeSelector;
        let mut local = snapshot();
        let external = snapshot();
        let root_ref = CodeRef::try_new("example.com/local", "root123").unwrap();
        let selector = ExplicitCodeSelector::Branch {
            repo_url: "example.com/external".into(),
            branch_name: "main".into(),
        };
        let WorkflowNodeKind::Call(call) = &mut local.registry.workflows[0].spec.ir.nodes[0].kind
        else {
            unreachable!()
        };
        call.code_selector = Some(selector.clone());
        let input = json!({"overrides": [
            {"block": {"repo_url":"example.com/local", "block_key":"blocks.py:echo"}, "placement":{"priority":1}},
            {"block": {"repo_url":"https://example.com/external.git", "block_key":"blocks.py:echo"}, "placement":{"priority":8}}
        ]});
        for revision in ["commit-one", "commit-two"] {
            let resolutions = BTreeMap::from([(
                selector.lookup_key(),
                NativeCrossRepoResolution {
                    code_ref: CodeRef::try_new("example.com/external", revision).unwrap(),
                    discovery_snapshot: external.clone(),
                },
            )]);
            let compiled = compile_native_workflow_snapshot(
                &NativeCompileRequest {
                    discovery_snapshot: &local,
                    workflow_key: "flows.py:main",
                    code_ref: &root_ref,
                    input_values: &[ObjectField {
                        name: "seed".into(),
                        value: LogicalValue::Integer("1".into()),
                    }],
                    config_overrides: None,
                    launch_policy: Some(&input),
                    gates: vec![],
                    cross_repo: &resolutions,
                },
                &project_logical_value,
            )
            .unwrap();
            assert_eq!(compiled.execution["echo"].policy.placement.priority, 8);
            assert_eq!(compiled.execution["echo"].code_ref.commit_sha, revision);
        }
    }

    #[test]
    fn core_refuses_to_rebrand_blob_refs_as_data_refs() {
        let blob = LogicalValue::BlobRef(crate::logical_value::BlobRef {
            blob_id: "blob-1".into(),
            content_digest: "sha256:abc".into(),
            size_bytes: 1,
            media_type: None,
            codec: None,
        });
        assert!(exact_json_value_projection(&blob).is_err());
    }
}
