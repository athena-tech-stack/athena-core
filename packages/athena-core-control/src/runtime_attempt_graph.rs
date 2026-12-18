//! Browser presentation of already-materialized runtime child attempts.
//!
//! This adapter does not parse authored WorkflowSpec/IR. It reads each attempt’s typed executable node and derives
//! only visual nodes, local-scope inputs, and edges for the browser inspector.

use crate::workflow_model::executable::{
    stored_expression, stored_expressions, ExecutableExpander, ExecutableNode,
};
use crate::workflow_model::ValueExpression;
use serde_json::{json, Map, Value};

const INPUTS_NODE_ID: &str = "__inputs__";

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeAttemptGraphNode {
    pub id: String,
    pub executable: ExecutableNode,
    pub child_count: Option<usize>,
}

fn expander_projection(kind: &ExecutableExpander) -> Value {
    let mut fields = Map::from_iter(
        [
            "workflow_key",
            "item_arg",
            "condition",
            "collection",
            "continue_condition",
            "state",
            "next_state",
            "limits",
        ]
        .into_iter()
        .map(|name| (name.into(), Value::Null)),
    );
    match kind {
        ExecutableExpander::Call { workflow_key } => {
            fields.insert("workflow_key".into(), json!(workflow_key));
        }
        ExecutableExpander::Branch { condition, .. } => {
            fields.insert("condition".into(), stored_expression::to_value(condition));
        }
        ExecutableExpander::Map {
            collection,
            item_arg,
            max_items,
            ..
        } => {
            fields.insert("collection".into(), stored_expression::to_value(collection));
            fields.insert("item_arg".into(), json!(item_arg));
            fields.insert("limits".into(), json!({"max_items": max_items}));
        }
        ExecutableExpander::Loop {
            state,
            continue_condition,
            max_iterations,
            ..
        } => {
            fields.insert(
                "continue_condition".into(),
                stored_expression::to_value(continue_condition),
            );
            if !state.is_empty() {
                fields.insert("state".into(), stored_expressions::to_value(state));
            }
            fields.insert("limits".into(), json!({"max_iterations": max_iterations}));
        }
    }
    Value::Object(fields)
}

#[derive(Default)]
struct EdgeAccumulator {
    keys: Vec<(String, Option<String>, String, Option<String>)>,
    edges: Vec<Value>,
}

impl EdgeAccumulator {
    fn add(
        &mut self,
        from_node: &str,
        from_output: Option<&str>,
        to_node: &str,
        to_input: Option<&str>,
    ) {
        let key = (
            from_node.to_string(),
            from_output.map(str::to_string),
            to_node.to_string(),
            to_input.map(str::to_string),
        );
        if self.keys.contains(&key) {
            return;
        }
        self.keys.push(key);
        self.edges.push(json!({
            "from_node": from_node,
            "from_output": from_output,
            "to_node": to_node,
            "to_input": to_input,
        }));
    }
}

fn emit_expression_edges(
    expression: &ValueExpression,
    to_node: &str,
    to_input: Option<&str>,
    allowed_output_nodes: &[String],
    edges: &mut EdgeAccumulator,
) {
    expression.visit(&mut |expr| {
        if let ValueExpression::OutputReference {
            node_id,
            output_name,
        } = expr
        {
            if allowed_output_nodes.contains(node_id) {
                edges.add(node_id, Some(output_name), to_node, to_input);
            }
        }
    });
    expression.visit(&mut |expr| {
        if let ValueExpression::InputReference(name) = expr {
            edges.add(INPUTS_NODE_ID, Some(name), to_node, to_input);
        }
    });
}

pub fn runtime_attempt_graph_projection(
    scope_input_names: &[String],
    nodes: &[RuntimeAttemptGraphNode],
) -> Value {
    let allowed_output_nodes = nodes
        .iter()
        .map(|node| node.id.trim())
        .filter(|node_id| !node_id.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    let mut graph_nodes = Vec::new();
    let mut edges = EdgeAccumulator::default();

    for node in nodes {
        let node_id = node.id.trim();
        if node_id.is_empty() {
            continue;
        }
        let executable = &node.executable;
        let leaf = executable.leaf();
        let expander = executable.expander();
        let role = if leaf.is_some() { "leaf" } else { "expander" };
        let input_exprs = (!executable.input_exprs.is_empty()).then_some(&executable.input_exprs);
        let expander_projection = expander.map(expander_projection);
        let mut graph_node = json!({
            "id": node_id,
            "label": executable.label.as_deref().unwrap_or(node_id),
            "block_key": leaf.map(|leaf| &leaf.block_key),
            "entrypoint": leaf.map(|leaf| leaf.path_and_entrypoint().1),
            "file_path": leaf.map(|leaf| leaf.path_and_entrypoint().0),
            "code_ref": Value::Null,
            "role": role,
            "kind": expander.map(ExecutableExpander::kind_name).unwrap_or("call"),
            "visual_kind": expander.map(ExecutableExpander::kind_name),
            "child_count": node.child_count,
        })
        .as_object()
        .cloned()
        .expect("graph node object");
        if let Some(input_exprs) = input_exprs {
            graph_node.insert(
                "input_exprs".to_string(),
                stored_expressions::to_value(input_exprs),
            );
        }
        if let Some(expander) = expander_projection {
            graph_node.insert("expander".to_string(), expander);
        }
        graph_nodes.push(Value::Object(graph_node));

        if let Some(input_exprs) = input_exprs {
            for (input_name, expression) in input_exprs {
                emit_expression_edges(
                    expression,
                    node_id,
                    (!input_name.trim().is_empty()).then_some(input_name.trim()),
                    &allowed_output_nodes,
                    &mut edges,
                );
            }
        }
    }

    let mut scope_inputs = scope_input_names
        .iter()
        .map(|name| name.trim())
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    scope_inputs.sort();
    scope_inputs.dedup();
    json!({
        "scope_inputs": scope_inputs,
        "interface_inputs": [],
        "interface_outputs": [],
        "nodes": graph_nodes,
        "edges": edges.edges,
    })
}

pub fn runtime_attempt_graph_scope_inputs(kind: Option<&ExecutableExpander>) -> Vec<String> {
    match kind {
        Some(ExecutableExpander::Map { item_arg, .. }) => vec![item_arg.clone()],
        Some(ExecutableExpander::Loop { state, .. }) => state.keys().cloned().collect(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow_model::executable_test_support as xt;

    #[test]
    fn runtime_projection_derives_only_materialized_edges_and_visuals() {
        let graph = runtime_attempt_graph_projection(
            &["item".to_string()],
            &[
                RuntimeAttemptGraphNode {
                    id: "parent.source".into(),
                    executable: {
                        let mut node = xt::leaf("node");
                        node.label = Some("Source".into());
                        node
                    },
                    child_count: Some(3),
                },
                RuntimeAttemptGraphNode {
                    id: "parent.sink".into(),
                    executable: {
                        let mut node = xt::leaf("node");
                        node.label = Some("Sink".into());
                        node.input_exprs = std::collections::BTreeMap::from([
                            (
                                "item".into(),
                                ValueExpression::InputReference("item".into()),
                            ),
                            (
                                "sample".into(),
                                ValueExpression::OutputReference {
                                    node_id: "parent.source".into(),
                                    output_name: "value".into(),
                                },
                            ),
                        ]);
                        node
                    },
                    child_count: None,
                },
            ],
        );
        assert_eq!(graph["scope_inputs"], json!(["item"]));
        assert_eq!(graph["edges"].as_array().unwrap().len(), 2);
        assert_eq!(graph["nodes"][0]["role"], "leaf");
        assert_eq!(graph["nodes"][0]["child_count"], 3);
        assert!(graph["nodes"][1]["child_count"].is_null());
    }
}
