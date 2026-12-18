use super::*;
use crate::workflow_model::executable::{
    inline_workflow_spec, ExecutableExpander, ExecutableNode, ExecutableNodeKind,
    ExpressionBindings,
};
use crate::workflow_model::{NamedValueExpression, ValueExpression, WorkflowIr, WorkflowSpec};
use uuid::Uuid;
pub fn materialized_run_attempt_tick_inputs(
    materialized_node: Option<&ExecutableNode>,
) -> RunAttemptTickNodeKind {
    match materialized_node.map(|node| &node.kind) {
        Some(ExecutableNodeKind::Leaf(_)) => RunAttemptTickNodeKind::Leaf,
        Some(ExecutableNodeKind::Expander(_)) => RunAttemptTickNodeKind::Expander,
        None => RunAttemptTickNodeKind::Other,
    }
}

pub fn materialized_dependency_node_ids(
    materialized_node: Option<&ExecutableNode>,
    expansion_state: Option<&AttemptExpansionState>,
) -> Vec<String> {
    materialized_dependency_output_references(materialized_node, expansion_state)
        .into_iter()
        .filter_map(|reference| match reference {
            MaterializedOutputReference::NodeOutput { node_id, .. } => Some(node_id),
            MaterializedOutputReference::ExecutionOutput { .. } => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Exact durable output references that can influence a materialized node's
/// cache identity. Node-output references resolve against the current Run;
/// adaptive execution-output references already pin one immutable occurrence.
pub fn materialized_dependency_output_references(
    materialized_node: Option<&ExecutableNode>,
    expansion_state: Option<&AttemptExpansionState>,
) -> Vec<MaterializedOutputReference> {
    let Some(node) = materialized_node else {
        return Vec::new();
    };
    let mut references = BTreeSet::new();
    for expr in node.input_exprs.values() {
        collect_value_expr_output_references(expr, &mut references);
    }
    if expansion_state.is_none() {
        match node.expander() {
            Some(ExecutableExpander::Branch { condition, .. }) => {
                collect_value_expr_output_references(condition, &mut references)
            }
            Some(ExecutableExpander::Map { collection, .. }) => {
                collect_value_expr_output_references(collection, &mut references)
            }
            Some(ExecutableExpander::Loop {
                state,
                continue_condition,
                ..
            }) => {
                for expr in state.values() {
                    collect_value_expr_output_references(expr, &mut references);
                }
                collect_value_expr_output_references(continue_condition, &mut references);
            }
            _ => {}
        }
    }
    references.into_iter().collect()
}

/// Construct the exact static node set made unnecessary by explicit seed
/// boundaries. Start from every non-seeded terminal, walk only the inputs that
/// can contribute to those terminals, and stop traversal at seeded nodes.
/// Preview and runtime consume this same plan so they cannot disagree about
/// which authored attempts should execute.
pub fn materialized_nodes_pruned_by_seeds(
    nodes: &BTreeMap<String, ExecutableNode>,
) -> BTreeSet<String> {
    let dependencies: BTreeMap<String, Vec<String>> = nodes
        .iter()
        .map(|(node_id, node)| {
            (
                node_id.clone(),
                materialized_dependency_node_ids(Some(node), None),
            )
        })
        .collect();
    let mut downstream: BTreeMap<String, Vec<String>> = nodes
        .keys()
        .map(|node_id| (node_id.clone(), Vec::new()))
        .collect();
    for (node_id, node_dependencies) in &dependencies {
        for dependency in node_dependencies {
            if let Some(children) = downstream.get_mut(dependency) {
                children.push(node_id.clone());
            }
        }
    }
    let seeded: BTreeSet<String> = nodes
        .iter()
        .filter(|(_, node)| ResolutionPolicy::for_node(Some(node)) == Ok(ResolutionPolicy::Seed))
        .map(|(node_id, _)| node_id.clone())
        .collect();
    let mut required = BTreeSet::new();
    let mut pending: Vec<String> = nodes
        .keys()
        .filter(|node_id| {
            !seeded.contains(*node_id)
                && downstream.get(*node_id).map(Vec::is_empty).unwrap_or(true)
        })
        .cloned()
        .collect();
    while let Some(node_id) = pending.pop() {
        if seeded.contains(&node_id) || !required.insert(node_id.clone()) {
            continue;
        }
        if let Some(node_dependencies) = dependencies.get(&node_id) {
            pending.extend(node_dependencies.iter().cloned());
        }
    }
    nodes
        .keys()
        .filter(|node_id| !seeded.contains(*node_id) && !required.contains(*node_id))
        .cloned()
        .collect()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MaterializedRequiredOutputAttemptState {
    pub materialized_node: Option<ExecutableNode>,
    pub expansion_state: Option<AttemptExpansionState>,
}

pub fn materialized_required_output_names(
    node_id: &str,
    workflow_outputs: &[NamedValueExpression],
    attempt_states: &[MaterializedRequiredOutputAttemptState],
) -> Vec<String> {
    let target_node_id = node_id.trim();
    if target_node_id.is_empty() {
        return Vec::new();
    }

    let mut output_names = BTreeSet::new();
    for field in workflow_outputs {
        collect_value_expr_output_names_for_node(&field.value, target_node_id, &mut output_names);
    }

    for attempt_state in attempt_states {
        let materialized_node = attempt_state.materialized_node.as_ref();
        let Some(node) = materialized_node else {
            continue;
        };

        collect_expr_object_output_names_for_node(
            &node.input_exprs,
            target_node_id,
            &mut output_names,
        );

        if let Some(expander) = node.expander() {
            collect_expander_required_output_names(expander, target_node_id, &mut output_names);
        }

        collect_expansion_state_output_names(
            attempt_state.expansion_state.as_ref(),
            target_node_id,
            &mut output_names,
        );
    }

    output_names.into_iter().collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveCacheDependencyAttemptState {
    pub node_id: String,
    pub effective_cache_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveCacheDependencyOutputState {
    pub node_id: String,
    pub output_name: String,
    pub execution_output_id: Uuid,
    pub output_generation_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MaterializedOutputReference {
    NodeOutput {
        node_id: String,
        output_name: String,
    },
    ExecutionOutput {
        execution_output_id: Uuid,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializedExecutableSpec {
    pub kind: String,
    pub file_path: String,
    pub entrypoint: String,
    pub language: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MaterializedInlineFragmentSpec {
    pub workflow_spec: WorkflowSpec,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MaterializedMapFragmentSpec {
    pub workflow_spec: WorkflowSpec,
    pub item_arg: String,
    pub max_items: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_success_ratio: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MaterializedLoopFragmentSpec {
    pub workflow_spec: WorkflowSpec,
    pub next_state: Vec<NamedValueExpression>,
    pub max_iterations: Option<u64>,
}

pub fn materialized_branch_fragment_spec(
    materialized_node: Option<&ExecutableNode>,
    condition: bool,
) -> Result<MaterializedInlineFragmentSpec, String> {
    let Some(ExecutableExpander::Branch {
        then_ir, else_ir, ..
    }) = materialized_node.and_then(ExecutableNode::expander)
    else {
        return Err("materialized_node must be a branch expander".into());
    };
    let ir = if condition {
        then_ir.clone()
    } else {
        else_ir.clone().unwrap_or(WorkflowIr {
            nodes: Vec::new(),
            outputs: Vec::new(),
        })
    };
    Ok(MaterializedInlineFragmentSpec {
        workflow_spec: inline_workflow_spec(ir)?,
    })
}

pub fn materialized_map_fragment_spec(
    materialized_node: Option<&ExecutableNode>,
) -> Result<MaterializedMapFragmentSpec, String> {
    let Some(ExecutableExpander::Map {
        body_ir,
        item_arg,
        max_items,
        min_success_ratio,
        ..
    }) = materialized_node.and_then(ExecutableNode::expander)
    else {
        return Err("materialized_node must be a map expander".into());
    };
    Ok(MaterializedMapFragmentSpec {
        workflow_spec: inline_workflow_spec(body_ir.clone())?,
        item_arg: item_arg.clone(),
        max_items: *max_items,
        min_success_ratio: *min_success_ratio,
    })
}

pub fn materialized_loop_fragment_spec(
    materialized_node: Option<&ExecutableNode>,
) -> Result<MaterializedLoopFragmentSpec, String> {
    let Some(ExecutableExpander::Loop {
        body_ir,
        next_state,
        max_iterations,
        ..
    }) = materialized_node.and_then(ExecutableNode::expander)
    else {
        return Err("materialized_node must be a loop expander".into());
    };
    Ok(MaterializedLoopFragmentSpec {
        workflow_spec: inline_workflow_spec(body_ir.clone())?,
        next_state: next_state.clone(),
        max_iterations: *max_iterations,
    })
}

/// Count executable nodes and recursive inline-body depth directly from the
/// canonical native IR.
pub fn workflow_ir_stats(ir: &WorkflowIr, depth: u32) -> (u32, u32) {
    let mut nodes = u32::try_from(ir.nodes.len()).unwrap_or(u32::MAX);
    let mut max_depth = depth;
    for node in &ir.nodes {
        let nested: Vec<&WorkflowIr> = match &node.kind {
            crate::workflow_model::WorkflowNodeKind::Branch(branch) => branch
                .else_ir
                .iter()
                .chain(std::iter::once(&branch.then_ir))
                .collect(),
            crate::workflow_model::WorkflowNodeKind::Map(map) => vec![&map.body_ir],
            crate::workflow_model::WorkflowNodeKind::Loop(loop_node) => {
                vec![&loop_node.body_ir]
            }
            crate::workflow_model::WorkflowNodeKind::Call(_) => Vec::new(),
        };
        for nested_ir in nested {
            let (nested_nodes, nested_depth) =
                workflow_ir_stats(nested_ir, depth.saturating_add(1));
            nodes = nodes.saturating_add(nested_nodes);
            max_depth = max_depth.max(nested_depth);
        }
    }
    (nodes, max_depth)
}

/// Read the exact declared output-name set from a persisted block leaf.
///
/// Writers persist a sorted, duplicate-free array. Admission fails closed if
/// materialized state is missing or has drifted from that canonical shape.
pub fn materialized_leaf_declared_output_names(
    materialized_node: Option<&ExecutableNode>,
    scope: &str,
) -> Result<BTreeSet<String>, String> {
    let leaf = materialized_node
        .and_then(ExecutableNode::leaf)
        .ok_or_else(|| format!("{scope} materialized_node must be a leaf"))?;
    Ok(leaf.output_names.iter().cloned().collect())
}

pub fn materialized_executable_spec(
    materialized_node: Option<&ExecutableNode>,
) -> Option<MaterializedExecutableSpec> {
    let leaf = materialized_node?.leaf()?;
    Some(MaterializedExecutableSpec {
        kind: "sdk_block".into(),
        file_path: leaf.path_and_entrypoint().0.to_string(),
        entrypoint: leaf.path_and_entrypoint().1.to_string(),
        language: leaf.language.clone(),
    })
}

pub fn materialized_effective_cache_key(
    node: &ExecutableNode,
    worker_inputs: Option<&Value>,
    dependency_node_ids: &[String],
    dependency_attempts: &[EffectiveCacheDependencyAttemptState],
    dependency_outputs: &[EffectiveCacheDependencyOutputState],
) -> Result<String, String> {
    let repo_identity = &node.code_ref.repo_url;
    let code_sha = &node.code_ref.commit_sha;
    let cache_node_id = &node.plan_node_id;

    let dependency_outputs_by_occurrence: BTreeMap<Uuid, &EffectiveCacheDependencyOutputState> =
        dependency_outputs
            .iter()
            .map(|output| (output.execution_output_id, output))
            .collect();
    let mut config = node
        .leaf()
        .map(|leaf| leaf.config.clone())
        .unwrap_or_default();
    config.insert(
        "__workflow_inputs__".to_string(),
        cache_fingerprint_value(worker_inputs, &dependency_outputs_by_occurrence)?,
    );
    let output_generations: BTreeSet<(String, String, String)> = dependency_outputs
        .iter()
        .map(|output| {
            (
                output.node_id.trim().to_string(),
                output.output_name.trim().to_string(),
                output.output_generation_id.to_string(),
            )
        })
        .collect();
    config.insert(
        "__workflow_output_generations__".to_string(),
        Value::Array(
            output_generations
                .into_iter()
                .map(|(node_id, output_name, output_generation_id)| {
                    serde_json::json!({
                        "node_id": node_id,
                        "output_name": output_name,
                        "output_generation_id": output_generation_id,
                    })
                })
                .collect(),
        ),
    );
    let dependency_ids: BTreeSet<String> = dependency_node_ids
        .iter()
        .map(|node_id| node_id.trim().to_string())
        .filter(|node_id| !node_id.is_empty())
        .collect();
    let dependency_attempts_by_node: BTreeMap<String, String> = dependency_attempts
        .iter()
        .filter_map(|attempt| {
            let node_id = attempt.node_id.trim();
            let cache_key = attempt.effective_cache_key.as_deref()?.trim();
            if node_id.is_empty() || cache_key.is_empty() {
                None
            } else {
                Some((node_id.to_string(), cache_key.to_string()))
            }
        })
        .collect();
    let upstream_cache_keys = dependency_ids
        .iter()
        .filter_map(|node_id| dependency_attempts_by_node.get(node_id).cloned())
        .collect();

    Ok(compute_effective_cache_key(
        &repo_identity,
        &code_sha,
        cache_node_id,
        Value::Object(config),
        upstream_cache_keys,
    ))
}

fn collect_value_expr_output_references(
    expression: &ValueExpression,
    references: &mut BTreeSet<MaterializedOutputReference>,
) {
    expression.visit(&mut |expr| match expr {
        ValueExpression::OutputReference {
            node_id,
            output_name,
        } => {
            references.insert(MaterializedOutputReference::NodeOutput {
                node_id: node_id.clone(),
                output_name: output_name.clone(),
            });
        }
        ValueExpression::ExecutionOutputReference(id) => {
            references.insert(MaterializedOutputReference::ExecutionOutput {
                execution_output_id: *id,
            });
        }
        _ => {}
    });
}

fn cache_fingerprint_value(
    value: Option<&Value>,
    dependencies: &BTreeMap<Uuid, &EffectiveCacheDependencyOutputState>,
) -> Result<Value, String> {
    use crate::runtime_input::RuntimeInput;
    fn fingerprint(
        input: &RuntimeInput,
        dependencies: &BTreeMap<Uuid, &EffectiveCacheDependencyOutputState>,
    ) -> Result<Value, String> {
        match input {
            RuntimeInput::ExistingExecutionOutput(id) => {
                let dependency = dependencies.get(id).ok_or_else(|| {
                    format!("Execution output {id} is missing cache dependency metadata")
                })?;
                Ok(
                    serde_json::json!({"kind": "dependency_output", "node_id": dependency.node_id.trim(), "output_name": dependency.output_name.trim()}),
                )
            }
            RuntimeInput::NewValue(value) => {
                let mut value = value.clone();
                // Presentation metadata does not change the referenced value.
                fn strip_metadata(value: &mut crate::logical_value::LogicalValue) {
                    use crate::logical_value::LogicalValue;
                    match value {
                        LogicalValue::ArtifactRef(reference) => {
                            reference.name = None;
                            reference.external_uri = None;
                        }
                        LogicalValue::List(items) => {
                            for item in items {
                                strip_metadata(item);
                            }
                        }
                        LogicalValue::Object(fields) => {
                            for field in fields {
                                strip_metadata(&mut field.value);
                            }
                        }
                        _ => {}
                    }
                }
                strip_metadata(&mut value);
                serde_json::to_value(RuntimeInput::NewValue(value))
                    .map_err(|error| error.to_string())
            }
            RuntimeInput::List(items) => {
                Ok(serde_json::json!({"kind": "list", "value": items.iter()
                .map(|item| fingerprint(item, dependencies)).collect::<Result<Vec<_>, _>>()?}))
            }
            RuntimeInput::Object(fields) => {
                Ok(serde_json::json!({"kind": "object", "value": fields.iter()
                .map(|(name, item)| Ok((name.clone(), fingerprint(item, dependencies)?))).collect::<Result<Vec<_>, String>>()?}))
            }
        }
    }
    let Some(value) = value else {
        return Ok(serde_json::json!({}));
    };
    let inputs: BTreeMap<String, RuntimeInput> = serde_json::from_value(value.clone())
        .map_err(|error| format!("Invalid cache inputs: {error}"))?;
    inputs
        .iter()
        .map(|(name, input)| {
            input.validate(name)?;
            Ok((name.clone(), fingerprint(input, dependencies)?))
        })
        .collect::<Result<serde_json::Map<_, _>, String>>()
        .map(Value::Object)
}

pub fn compute_effective_cache_key(
    repo_identity: &str,
    code_sha: &str,
    node_id: &str,
    config: Value,
    upstream_cache_keys: Vec<String>,
) -> String {
    let config_for_hash = match config {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .filter(|(key, _)| !key.starts_with('$'))
                .collect(),
        ),
        _ => Value::Object(serde_json::Map::new()),
    };
    let mut upstream_cache_keys = upstream_cache_keys;
    upstream_cache_keys.sort();
    let components = [
        repo_identity.to_string(),
        code_sha.to_string(),
        node_id.to_string(),
        canonical_json(&config_for_hash),
        upstream_cache_keys.join(","),
    ];
    let combined = components.join("|");
    let digest = Sha256::digest(combined.as_bytes());
    format!("{digest:x}").chars().take(32).collect()
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(object) => {
            let mut parts = Vec::with_capacity(object.len());
            for key in object.keys().collect::<BTreeSet<_>>() {
                let key_json = serde_json::to_string(key).unwrap_or_else(|_| "\"\"".to_string());
                let value_json = canonical_json(&object[key]);
                parts.push(format!("{key_json}:{value_json}"));
            }
            format!("{{{}}}", parts.join(","))
        }
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", parts.join(","))
        }
        _ => serde_json::to_string(value).unwrap_or_else(|_| "null".to_string()),
    }
}

fn collect_expander_required_output_names(
    expander: &ExecutableExpander,
    target_node_id: &str,
    output_names: &mut BTreeSet<String>,
) {
    match expander {
        ExecutableExpander::Branch { condition, .. } => {
            collect_value_expr_output_names_for_node(condition, target_node_id, output_names)
        }
        ExecutableExpander::Map { collection, .. } => {
            collect_value_expr_output_names_for_node(collection, target_node_id, output_names)
        }
        ExecutableExpander::Loop {
            state,
            continue_condition,
            next_state,
            ..
        } => {
            collect_value_expr_output_names_for_node(
                continue_condition,
                target_node_id,
                output_names,
            );
            collect_expr_object_output_names_for_node(state, target_node_id, output_names);
            for expression in next_state {
                collect_value_expr_output_names_for_node(
                    &expression.value,
                    target_node_id,
                    output_names,
                );
            }
        }
        ExecutableExpander::Call { .. } => {}
    }
}

fn collect_expansion_state_output_names(
    expansion_state: Option<&AttemptExpansionState>,
    target_node_id: &str,
    output_names: &mut BTreeSet<String>,
) {
    let Some(state) = expansion_state else {
        return;
    };
    match state {
        AttemptExpansionState::Branch { output_exprs, .. }
        | AttemptExpansionState::Call { output_exprs, .. } => {
            collect_expr_object_output_names_for_node(&output_exprs, target_node_id, output_names);
        }
        // Map item bindings are read from the containing item's bounded row
        // and supplied as boundary outputs by the caller.
        AttemptExpansionState::Map { .. } => {}
        AttemptExpansionState::Loop {
            output_exprs,
            next_state,
            ..
        } => {
            collect_expr_object_output_names_for_node(&output_exprs, target_node_id, output_names);
            collect_expr_object_output_names_for_node(&next_state, target_node_id, output_names);
        }
    }
}

fn collect_expr_object_output_names_for_node(
    exprs: &ExpressionBindings,
    target_node_id: &str,
    output_names: &mut BTreeSet<String>,
) {
    for expr in exprs.values() {
        collect_value_expr_output_names_for_node(expr, target_node_id, output_names);
    }
}

fn collect_value_expr_output_names_for_node(
    value: &ValueExpression,
    target_node_id: &str,
    output_names: &mut BTreeSet<String>,
) {
    value.visit(&mut |expr| {
        if let ValueExpression::OutputReference {
            node_id,
            output_name,
        } = expr
        {
            if node_id == target_node_id {
                output_names.insert(output_name.clone());
            }
        }
    });
}
