//! Browser graph projection from the native Workflow IR.
//!
//! The result remains presentation JSON because the browser graph is an
//! intentional adapter surface. All semantic recursion and edge discovery is
//! over native enums; no JSON discriminator is interpreted here.

use serde_json::{json, Map, Value};

use crate::cross_repo::{CodeRef, ExplicitCodeSelector};
use crate::logical_value::{EncodedValueBody, LogicalValue};
use crate::workflow_model::{
    CallSource, NamedValueExpression, ValueExpression, WorkflowIr, WorkflowNode, WorkflowNodeKind,
    WorkflowSpec, WorkflowValueType,
};

const WORKFLOW_GRAPH_INPUTS_NODE_ID: &str = "__inputs__";
const WORKFLOW_GRAPH_OUTPUTS_NODE_ID: &str = "__outputs__";

/// Order-preserving graph-edge accumulator. A direct edge supersedes the
/// summary edge for the same source/output/destination triplet.
#[derive(Default)]
struct WorkflowGraphEdgeAccumulator {
    summary_keys: Vec<(String, Option<String>, String)>,
    summary_edges: Vec<Value>,
    direct_keys: Vec<(String, Option<String>, String, Option<String>)>,
    direct_edges: Vec<Value>,
    direct_triplets: Vec<(String, Option<String>, String)>,
}

impl WorkflowGraphEdgeAccumulator {
    fn add(
        &mut self,
        from_node: &str,
        from_output: Option<&str>,
        to_node: &str,
        to_input: Option<&str>,
        summary: bool,
    ) {
        let triplet = (
            from_node.to_string(),
            from_output.map(str::to_string),
            to_node.to_string(),
        );
        if summary {
            if self.direct_triplets.contains(&triplet) || self.summary_keys.contains(&triplet) {
                return;
            }
            self.summary_edges.push(json!({
                "from_node": from_node,
                "from_output": from_output,
                "to_node": to_node,
                "to_input": Value::Null,
            }));
            self.summary_keys.push(triplet);
            return;
        }
        let key = (
            from_node.to_string(),
            from_output.map(str::to_string),
            to_node.to_string(),
            to_input.map(str::to_string),
        );
        if self.direct_keys.contains(&key) {
            return;
        }
        if let Some(position) = self.summary_keys.iter().position(|key| *key == triplet) {
            self.summary_keys.remove(position);
            self.summary_edges.remove(position);
        }
        if !self.direct_triplets.contains(&triplet) {
            self.direct_triplets.push(triplet);
        }
        self.direct_edges.push(json!({
            "from_node": from_node,
            "from_output": from_output,
            "to_node": to_node,
            "to_input": to_input,
        }));
        self.direct_keys.push(key);
    }

    fn build(self) -> Vec<Value> {
        let mut edges = self.summary_edges;
        edges.extend(self.direct_edges);
        edges
    }
}

pub fn workflow_graph_projection(
    spec: &WorkflowSpec,
    default_code_ref: Option<&CodeRef>,
    resolve_code_ref: &dyn Fn(&WorkflowNode) -> Option<CodeRef>,
    project_value: &dyn Fn(&LogicalValue) -> Result<Value, String>,
) -> Result<Value, String> {
    let interface_inputs = spec
        .interface
        .inputs
        .iter()
        .map(|input| {
            let mut projection = Map::from_iter([
                ("name".to_string(), Value::String(input.name.clone())),
                (
                    "type".to_string(),
                    Value::String(workflow_value_type_name(input.value_type).to_string()),
                ),
                ("required".to_string(), Value::Bool(input.required)),
                ("description".to_string(), json!(input.description)),
                (
                    "json_schema".to_string(),
                    input
                        .validation_schema
                        .as_ref()
                        .map(inline_json_document)
                        .transpose()?
                        .unwrap_or(Value::Null),
                ),
            ]);
            if let Some(default) = input.default_value.as_ref() {
                projection.insert("default".to_string(), project_value(default)?);
            }
            Ok(Value::Object(projection))
        })
        .collect::<Result<Vec<_>, String>>()?;
    project_ir(
        &spec.ir,
        default_code_ref,
        resolve_code_ref,
        &[],
        interface_inputs,
        spec.interface
            .outputs
            .iter()
            .cloned()
            .map(Value::String)
            .collect(),
        project_value,
    )
}

fn workflow_value_type_name(value_type: WorkflowValueType) -> &'static str {
    match value_type {
        WorkflowValueType::Any => "any",
        WorkflowValueType::ControlValue => "control_value",
        WorkflowValueType::ArtifactRef => "artifact_ref",
        WorkflowValueType::BlobRef => "blob_ref",
    }
}

fn inline_json_document(encoded: &crate::logical_value::EncodedValue) -> Result<Value, String> {
    let EncodedValueBody::InlineBytes(bytes) = &encoded.body else {
        return Err(format!(
            "encoded JSON document '{}' must be inline for browser projection",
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

fn project_ir(
    ir: &WorkflowIr,
    default_code_ref: Option<&CodeRef>,
    resolve_code_ref: &dyn Fn(&WorkflowNode) -> Option<CodeRef>,
    scope_input_names: &[String],
    interface_inputs: Vec<Value>,
    interface_outputs: Vec<Value>,
    project_value: &dyn Fn(&LogicalValue) -> Result<Value, String>,
) -> Result<Value, String> {
    let mut graph_nodes = Vec::with_capacity(ir.nodes.len());
    let mut edges = WorkflowGraphEdgeAccumulator::default();

    for node in &ir.nodes {
        let (role, file_path, entrypoint, visual_kind, node_code_ref) = match &node.kind {
            WorkflowNodeKind::Call(call) => match &call.source {
                CallSource::Block(key) => {
                    let (path, entrypoint) = key
                        .rsplit_once(':')
                        .expect("native workflow admission validates discovery keys");
                    (
                        Some("leaf"),
                        Some(path.to_string()),
                        Some(entrypoint.to_string()),
                        None,
                        resolve_code_ref(node).or_else(|| {
                            call.code_selector
                                .is_none()
                                .then(|| default_code_ref.cloned())
                                .flatten()
                        }),
                    )
                }
                CallSource::Workflow(_) => (
                    Some("expander"),
                    None,
                    None,
                    Some("call"),
                    resolve_code_ref(node).or_else(|| {
                        call.code_selector
                            .is_none()
                            .then(|| default_code_ref.cloned())
                            .flatten()
                    }),
                ),
            },
            WorkflowNodeKind::Branch(_) => (Some("expander"), None, None, Some("branch"), None),
            WorkflowNodeKind::Map(_) => (Some("expander"), None, None, Some("map"), None),
            WorkflowNodeKind::Loop(_) => (Some("expander"), None, None, Some("loop"), None),
        };
        let inline_bodies = inline_bodies(&node.kind);
        let mut projected_bodies = Vec::with_capacity(inline_bodies.len());
        for (label, nested, locals) in &inline_bodies {
            projected_bodies.push(json!({
                "label": label,
                "graph": project_ir(
                    nested,
                    default_code_ref,
                    resolve_code_ref,
                    locals,
                    vec![],
                    vec![],
                    project_value,
                )?,
            }));
        }
        let input_exprs = (!node.inputs.is_empty())
            .then(|| project_named_expressions(&node.inputs, project_value))
            .transpose()?;
        let mut graph_node = Map::new();
        graph_node.insert("id".into(), Value::String(node.id.clone()));
        graph_node.insert("label".into(), Value::String(node.label.clone()));
        graph_node.insert(
            "block_key".into(),
            match &node.kind {
                WorkflowNodeKind::Call(call) => match &call.source {
                    CallSource::Block(key) => Value::String(key.clone()),
                    CallSource::Workflow(_) => Value::Null,
                },
                _ => Value::Null,
            },
        );
        graph_node.insert(
            "entrypoint".into(),
            entrypoint.map(Value::String).unwrap_or(Value::Null),
        );
        graph_node.insert(
            "file_path".into(),
            file_path.map(Value::String).unwrap_or(Value::Null),
        );
        graph_node.insert(
            "code_ref".into(),
            node_code_ref
                .as_ref()
                .map(code_ref_json)
                .unwrap_or(Value::Null),
        );
        if let WorkflowNodeKind::Call(call) = &node.kind {
            if let Some(selector) = &call.code_selector {
                graph_node.insert(
                    "authored_code_selector".into(),
                    authored_code_selector_projection(selector),
                );
            }
        }
        if let Some(input_exprs) = input_exprs {
            graph_node.insert("input_exprs".into(), input_exprs);
        }
        graph_node.insert(
            "role".into(),
            role.map(|role| Value::String(role.into()))
                .unwrap_or(Value::Null),
        );
        graph_node.insert("kind".into(), Value::String(kind_name(&node.kind).into()));
        graph_node.insert(
            "visual_kind".into(),
            visual_kind
                .map(|kind| Value::String(kind.into()))
                .unwrap_or(Value::Null),
        );
        graph_node.insert(
            "child_count".into(),
            if role == Some("expander") {
                let count = inline_bodies
                    .iter()
                    .map(|(_, body, _)| body.nodes.len())
                    .sum::<usize>();
                (!inline_bodies.is_empty())
                    .then(|| Value::from(count))
                    .unwrap_or(Value::Null)
            } else {
                Value::Null
            },
        );
        if role == Some("expander") {
            graph_node.insert(
                "expander".into(),
                expander_projection(&node.kind, project_value)?,
            );
        }
        if !projected_bodies.is_empty() {
            graph_node.insert("inline_bodies".into(), Value::Array(projected_bodies));
        }
        graph_nodes.push(Value::Object(graph_node));

        for input in &node.inputs {
            emit_expression_edges(
                &input.value,
                &node.id,
                Some(&input.name),
                false,
                &[],
                &[],
                &mut edges,
            );
        }
        match &node.kind {
            WorkflowNodeKind::Branch(branch) => emit_expression_edges(
                &branch.condition,
                &node.id,
                None,
                true,
                &[],
                &[],
                &mut edges,
            ),
            WorkflowNodeKind::Map(map) => {
                emit_expression_edges(&map.collection, &node.id, None, true, &[], &[], &mut edges)
            }
            WorkflowNodeKind::Loop(loop_node) => {
                for state in &loop_node.initial_state {
                    emit_expression_edges(
                        &state.value,
                        &node.id,
                        Some(&state.name),
                        false,
                        &[],
                        &[],
                        &mut edges,
                    );
                }
                let state_names = loop_node
                    .initial_state
                    .iter()
                    .map(|state| state.name.clone())
                    .collect::<Vec<_>>();
                emit_expression_edges(
                    &loop_node.continue_condition,
                    &node.id,
                    None,
                    true,
                    &state_names,
                    &[],
                    &mut edges,
                );
            }
            WorkflowNodeKind::Call(_) => {}
        }

        if !inline_bodies.is_empty() {
            let mut internal_ids = Vec::new();
            for (_, body, _) in &inline_bodies {
                collect_internal_node_ids(body, &mut internal_ids);
            }
            for (_, body, locals) in &inline_bodies {
                collect_nested_summary_edges(body, &node.id, locals, &internal_ids, &mut edges);
            }
        }
    }

    for output in &ir.outputs {
        emit_expression_edges(
            &output.value,
            WORKFLOW_GRAPH_OUTPUTS_NODE_ID,
            Some(&output.name),
            false,
            &[],
            &[],
            &mut edges,
        );
    }
    let mut scope_inputs = scope_input_names.to_vec();
    scope_inputs.sort();
    scope_inputs.dedup();
    Ok(json!({
        "scope_inputs": scope_inputs,
        "interface_inputs": interface_inputs,
        "interface_outputs": interface_outputs,
        "nodes": graph_nodes,
        "edges": edges.build(),
    }))
}

fn expression_refs(expression: &ValueExpression) -> (Vec<(String, String)>, Vec<String>) {
    let mut outputs = Vec::new();
    let mut inputs = Vec::new();
    expression.visit(&mut |node| match node {
        ValueExpression::OutputReference {
            node_id,
            output_name,
        } => outputs.push((node_id.clone(), output_name.clone())),
        ValueExpression::InputReference(name) => inputs.push(name.clone()),
        _ => {}
    });
    (outputs, inputs)
}

#[allow(clippy::too_many_arguments)]
fn emit_expression_edges(
    expression: &ValueExpression,
    to_node: &str,
    to_input: Option<&str>,
    summary: bool,
    local_inputs: &[String],
    internal_node_ids: &[String],
    edges: &mut WorkflowGraphEdgeAccumulator,
) {
    let (output_refs, input_refs) = expression_refs(expression);
    for (from_node, from_output) in output_refs {
        if !internal_node_ids.contains(&from_node) {
            edges.add(&from_node, Some(&from_output), to_node, to_input, summary);
        }
    }
    for input in input_refs {
        if !local_inputs.contains(&input) {
            edges.add(
                WORKFLOW_GRAPH_INPUTS_NODE_ID,
                Some(&input),
                to_node,
                to_input,
                summary,
            );
        }
    }
}

fn collect_nested_summary_edges(
    ir: &WorkflowIr,
    to_node: &str,
    local_inputs: &[String],
    internal_node_ids: &[String],
    edges: &mut WorkflowGraphEdgeAccumulator,
) {
    for node in &ir.nodes {
        for input in &node.inputs {
            emit_expression_edges(
                &input.value,
                to_node,
                None,
                true,
                local_inputs,
                internal_node_ids,
                edges,
            );
        }
        match &node.kind {
            WorkflowNodeKind::Branch(branch) => emit_expression_edges(
                &branch.condition,
                to_node,
                None,
                true,
                local_inputs,
                internal_node_ids,
                edges,
            ),
            WorkflowNodeKind::Map(map) => emit_expression_edges(
                &map.collection,
                to_node,
                None,
                true,
                local_inputs,
                internal_node_ids,
                edges,
            ),
            WorkflowNodeKind::Loop(loop_node) => {
                for state in &loop_node.initial_state {
                    emit_expression_edges(
                        &state.value,
                        to_node,
                        None,
                        true,
                        local_inputs,
                        internal_node_ids,
                        edges,
                    );
                }
                let mut loop_inputs = local_inputs.to_vec();
                for state in &loop_node.initial_state {
                    if !loop_inputs.contains(&state.name) {
                        loop_inputs.push(state.name.clone());
                    }
                }
                emit_expression_edges(
                    &loop_node.continue_condition,
                    to_node,
                    None,
                    true,
                    &loop_inputs,
                    internal_node_ids,
                    edges,
                );
            }
            WorkflowNodeKind::Call(_) => {}
        }
        for (_, nested, nested_locals) in inline_bodies(&node.kind) {
            let mut merged = local_inputs.to_vec();
            for local in nested_locals {
                if !merged.contains(&local) {
                    merged.push(local);
                }
            }
            collect_nested_summary_edges(&nested, to_node, &merged, internal_node_ids, edges);
        }
    }
}

fn collect_internal_node_ids(ir: &WorkflowIr, result: &mut Vec<String>) {
    for node in &ir.nodes {
        if !result.contains(&node.id) {
            result.push(node.id.clone());
        }
        for (_, nested, _) in inline_bodies(&node.kind) {
            collect_internal_node_ids(&nested, result);
        }
    }
}

fn inline_bodies(kind: &WorkflowNodeKind) -> Vec<(&'static str, &WorkflowIr, Vec<String>)> {
    match kind {
        WorkflowNodeKind::Branch(branch) => {
            let mut bodies = vec![("then", &branch.then_ir, vec![])];
            if let Some(else_ir) = &branch.else_ir {
                bodies.push(("else", else_ir, vec![]));
            }
            bodies
        }
        WorkflowNodeKind::Map(map) => {
            vec![("body", &map.body_ir, vec![map.item_argument.clone()])]
        }
        WorkflowNodeKind::Loop(loop_node) => vec![(
            "body",
            &loop_node.body_ir,
            loop_node
                .initial_state
                .iter()
                .map(|state| state.name.clone())
                .collect(),
        )],
        WorkflowNodeKind::Call(_) => vec![],
    }
}

fn expander_projection(
    kind: &WorkflowNodeKind,
    project_value: &dyn Fn(&LogicalValue) -> Result<Value, String>,
) -> Result<Value, String> {
    let mut projection = Map::new();
    for key in [
        "workflow_key",
        "item_arg",
        "condition",
        "collection",
        "continue_condition",
        "state",
        "next_state",
        "limits",
    ] {
        projection.insert(key.into(), Value::Null);
    }
    match kind {
        WorkflowNodeKind::Call(call) => {
            if let CallSource::Workflow(key) = &call.source {
                projection.insert("workflow_key".into(), Value::String(key.clone()));
            }
        }
        WorkflowNodeKind::Branch(branch) => {
            projection.insert(
                "condition".into(),
                project_presentation_expression(&branch.condition, project_value)?,
            );
        }
        WorkflowNodeKind::Map(map) => {
            projection.insert("item_arg".into(), Value::String(map.item_argument.clone()));
            projection.insert(
                "collection".into(),
                project_presentation_expression(&map.collection, project_value)?,
            );
            projection.insert("limits".into(), json!({"max_items": map.max_items}));
        }
        WorkflowNodeKind::Loop(loop_node) => {
            projection.insert(
                "continue_condition".into(),
                project_presentation_expression(&loop_node.continue_condition, project_value)?,
            );
            projection.insert(
                "state".into(),
                project_named_expressions(&loop_node.initial_state, project_value)?,
            );
            projection.insert(
                "next_state".into(),
                project_named_expressions(&loop_node.next_state, project_value)?,
            );
            projection.insert(
                "limits".into(),
                json!({"max_iterations": loop_node.max_iterations}),
            );
        }
    }
    Ok(Value::Object(projection))
}

fn project_named_expressions(
    fields: &[NamedValueExpression],
    project_value: &dyn Fn(&LogicalValue) -> Result<Value, String>,
) -> Result<Value, String> {
    fields
        .iter()
        .map(|field| {
            Ok(json!({
                "name": field.name,
                "value": project_presentation_expression(&field.value, project_value)?,
            }))
        })
        .collect::<Result<Vec<_>, String>>()
        .map(Value::Array)
}

/// Browser-only projection of the native expression tree. Named/object fields
/// are arrays so the browser can display them in authored order.
fn project_presentation_expression(
    expression: &ValueExpression,
    project_value: &dyn Fn(&LogicalValue) -> Result<Value, String>,
) -> Result<Value, String> {
    Ok(match expression {
        ValueExpression::Literal(value) => {
            json!({"type": "literal", "value": project_value(value)?})
        }
        ValueExpression::InputReference(name) => json!({"type": "input_ref", "name": name}),
        ValueExpression::OutputReference {
            node_id,
            output_name,
        } => json!({"type": "output_ref", "node_id": node_id, "output_name": output_name}),
        ValueExpression::ExecutionOutputReference(id) => {
            json!({"type": "execution_output_ref", "execution_output_id": id})
        }
        ValueExpression::Operation {
            operator,
            arguments,
        } => json!({
            "type": "expr",
            "op": operator.short_name(),
            "args": arguments
                .iter()
                .map(|argument| project_presentation_expression(argument, project_value))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        ValueExpression::List(items) => json!({
            "type": "list",
            "items": items
                .iter()
                .map(|item| project_presentation_expression(item, project_value))
                .collect::<Result<Vec<_>, _>>()?,
        }),
        ValueExpression::Object(fields) => json!({
            "type": "object",
            "items": project_named_expressions(fields, project_value)?,
        }),
    })
}

fn kind_name(kind: &WorkflowNodeKind) -> &'static str {
    match kind {
        WorkflowNodeKind::Call(_) => "call",
        WorkflowNodeKind::Branch(_) => "branch",
        WorkflowNodeKind::Map(_) => "map",
        WorkflowNodeKind::Loop(_) => "loop",
    }
}

fn code_ref_json(code_ref: &CodeRef) -> Value {
    json!({"repo_url": code_ref.repo_url, "commit_sha": code_ref.commit_sha})
}

/// Authored selection stays separate from the immutable code ref in browser projections.
pub fn authored_code_selector_projection(selector: &ExplicitCodeSelector) -> Value {
    let repo_url = crate::normalize_repo_identity(selector.repo_url());
    match selector {
        ExplicitCodeSelector::Branch { branch_name, .. } => {
            json!({"repo_url": repo_url, "branch_name": branch_name})
        }
        ExplicitCodeSelector::Commit { commit_sha, .. } => {
            json!({"repo_url": repo_url, "commit_sha": commit_sha})
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical_value::LogicalValue;
    use crate::workflow_compile_native::exact_json_value_projection;
    use crate::workflow_model::*;

    #[test]
    fn authored_selector_projection_uses_canonical_repository_identity() {
        for repo_url in [
            "github.com/test/workflow-repo",
            "https://github.com/test/workflow-repo.git",
            "git@github.com:test/workflow-repo.git",
        ] {
            let branch = ExplicitCodeSelector::Branch {
                repo_url: repo_url.into(),
                branch_name: "experiment/posterior".into(),
            };
            let commit = ExplicitCodeSelector::Commit {
                repo_url: repo_url.into(),
                commit_sha: "b".repeat(40),
            };
            assert_eq!(
                authored_code_selector_projection(&branch),
                json!({"repo_url": "github.com/test/workflow-repo", "branch_name": "experiment/posterior"}),
                "{repo_url}"
            );
            assert_eq!(
                authored_code_selector_projection(&commit),
                json!({"repo_url": "github.com/test/workflow-repo", "commit_sha": "b".repeat(40)}),
                "{repo_url}"
            );
        }
    }

    #[test]
    fn external_calls_preserve_authored_selectors_without_inheriting_root_code() {
        let root = CodeRef::try_new("github.com/test/workflow-repo", "a".repeat(40)).unwrap();
        let resolved = CodeRef::try_new("github.com/test/shared-blocks", "b".repeat(40)).unwrap();
        let branch = ExplicitCodeSelector::Branch {
            repo_url: resolved.repo_url.clone(),
            branch_name: "experiment/posterior".into(),
        };
        let commit = ExplicitCodeSelector::Commit {
            repo_url: resolved.repo_url.clone(),
            commit_sha: resolved.commit_sha.clone(),
        };
        for (selector, expected) in [
            (
                branch,
                json!({"repo_url": resolved.repo_url, "branch_name": "experiment/posterior"}),
            ),
            (
                commit,
                json!({"repo_url": resolved.repo_url, "commit_sha": resolved.commit_sha}),
            ),
        ] {
            for source in [
                CallSource::Block("blocks.py:infer_posterior_wells".into()),
                CallSource::Workflow("workflows.py:infer_posterior_wells".into()),
            ] {
                let spec = WorkflowSpec::try_new(
                    WorkflowInterface {
                        inputs: vec![],
                        outputs: vec![],
                    },
                    WorkflowIr {
                        nodes: vec![WorkflowNode {
                            id: "infer".into(),
                            label: "Infer".into(),
                            kind: WorkflowNodeKind::Call(CallNode {
                                source,
                                code_selector: Some(selector.clone()),
                                allow_failure: false,
                            }),
                            inputs: vec![],
                        }],
                        outputs: vec![],
                    },
                    WorkflowValidationMode::Complete,
                )
                .unwrap();
                let discovery = workflow_graph_projection(
                    &spec,
                    Some(&root),
                    &|_| None,
                    &exact_json_value_projection,
                )
                .unwrap();
                assert_eq!(discovery["nodes"][0]["authored_code_selector"], expected);
                assert_eq!(discovery["nodes"][0]["code_ref"], Value::Null);

                let compiled = workflow_graph_projection(
                    &spec,
                    Some(&root),
                    &|_| Some(resolved.clone()),
                    &exact_json_value_projection,
                )
                .unwrap();
                assert_eq!(compiled["nodes"][0]["authored_code_selector"], expected);
                assert_eq!(compiled["nodes"][0]["code_ref"], code_ref_json(&resolved));
            }
        }
    }

    #[test]
    fn native_projection_derives_edges_and_blob_ref_spelling() {
        let spec = WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: vec![WorkflowInput {
                    name: "seed".into(),
                    value_type: WorkflowValueType::BlobRef,
                    required: true,
                    default_value: None,
                    description: None,
                    validation_schema: None,
                }],
                outputs: vec!["result".into()],
            },
            WorkflowIr {
                nodes: vec![WorkflowNode {
                    id: "work".into(),
                    label: "Work".into(),
                    kind: WorkflowNodeKind::Call(CallNode {
                        source: CallSource::Block("blocks.py:work".into()),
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
                        node_id: "work".into(),
                        output_name: "result".into(),
                    },
                }],
            },
            WorkflowValidationMode::Complete,
        )
        .unwrap();
        let graph = workflow_graph_projection(&spec, None, &|_| None, &exact_json_value_projection)
            .unwrap();
        assert_eq!(
            graph.pointer("/interface_inputs/0/type"),
            Some(&Value::String("blob_ref".into()))
        );
        assert_eq!(graph["edges"].as_array().unwrap().len(), 2);
        assert_eq!(
            graph.pointer("/nodes/0/file_path"),
            Some(&Value::String("blocks.py".into()))
        );
        assert_eq!(
            graph.pointer("/nodes/0/role"),
            Some(&Value::String("leaf".into()))
        );
        assert_eq!(graph.pointer("/nodes/0/visual_kind"), Some(&Value::Null));
        assert!(graph.pointer("/nodes/0/expander").is_none());
    }

    #[test]
    fn native_projection_marks_workflow_calls_as_call_expanders() {
        let spec = WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: Vec::new(),
                outputs: Vec::new(),
            },
            WorkflowIr {
                nodes: vec![WorkflowNode {
                    id: "nested".into(),
                    label: "Nested".into(),
                    kind: WorkflowNodeKind::Call(CallNode {
                        source: CallSource::Workflow("workflows.py:nested".into()),
                        code_selector: None,
                        allow_failure: false,
                    }),
                    inputs: Vec::new(),
                }],
                outputs: Vec::new(),
            },
            WorkflowValidationMode::Complete,
        )
        .expect("valid workflow call");

        let graph = workflow_graph_projection(&spec, None, &|_| None, &exact_json_value_projection)
            .expect("browser graph projection");

        assert_eq!(
            graph.pointer("/nodes/0/role"),
            Some(&Value::String("expander".into()))
        );
        assert_eq!(
            graph.pointer("/nodes/0/visual_kind"),
            Some(&Value::String("call".into()))
        );
        assert_eq!(
            graph.pointer("/nodes/0/expander/workflow_key"),
            Some(&Value::String("workflows.py:nested".into()))
        );
    }

    #[test]
    fn workflow_input_projection_preserves_missing_and_explicit_null_defaults() {
        let spec = WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: vec![
                    WorkflowInput {
                        name: "required_value".into(),
                        value_type: WorkflowValueType::ControlValue,
                        required: true,
                        default_value: None,
                        description: None,
                        validation_schema: None,
                    },
                    WorkflowInput {
                        name: "optional_value".into(),
                        value_type: WorkflowValueType::ControlValue,
                        required: false,
                        default_value: Some(LogicalValue::Null),
                        description: None,
                        validation_schema: None,
                    },
                ],
                outputs: Vec::new(),
            },
            WorkflowIr {
                nodes: Vec::new(),
                outputs: Vec::new(),
            },
            WorkflowValidationMode::Complete,
        )
        .expect("valid workflow");

        let graph = workflow_graph_projection(&spec, None, &|_| None, &exact_json_value_projection)
            .expect("browser graph projection");
        let inputs = graph["interface_inputs"]
            .as_array()
            .expect("interface inputs");
        assert!(!inputs[0]
            .as_object()
            .expect("required input")
            .contains_key("default"));
        assert_eq!(inputs[1].get("default"), Some(&Value::Null));
    }

    #[test]
    fn object_expression_and_named_binding_order_reach_browser_projection() {
        let expression = ValueExpression::Object(vec![
            NamedValueExpression {
                name: "z".into(),
                value: ValueExpression::Literal(LogicalValue::Null),
            },
            NamedValueExpression {
                name: "a".into(),
                value: ValueExpression::Literal(LogicalValue::Bool(true)),
            },
        ]);
        let projected = project_presentation_expression(&expression, &exact_json_value_projection)
            .expect("browser expression projection");
        assert_eq!(projected.pointer("/items/0/name"), Some(&json!("z")));
        assert_eq!(projected.pointer("/items/1/name"), Some(&json!("a")));

        let bindings = project_named_expressions(
            &[
                NamedValueExpression {
                    name: "second".into(),
                    value: ValueExpression::Literal(LogicalValue::Null),
                },
                NamedValueExpression {
                    name: "first".into(),
                    value: ValueExpression::Literal(LogicalValue::Bool(true)),
                },
            ],
            &exact_json_value_projection,
        )
        .expect("browser named-binding projection");
        assert_eq!(bindings.pointer("/0/name"), Some(&json!("second")));
        assert_eq!(bindings.pointer("/1/name"), Some(&json!("first")));
    }
}
