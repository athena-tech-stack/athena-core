//! Lexically scoped Workflow IR dependency-cycle validation.

use std::collections::{BTreeMap, BTreeSet};

use crate::workflow_model::{
    NamedValueExpression, ValueExpression, WorkflowIr, WorkflowNode, WorkflowNodeKind,
};

pub(crate) fn validate_dependency_cycles(
    ir: &WorkflowIr,
    scope: &str,
    local_nodes: &BTreeSet<String>,
) -> Result<(), String> {
    let dependencies = ir
        .nodes
        .iter()
        .map(|node| {
            let mut dependencies = BTreeSet::new();
            collect_node_dependencies(node, local_nodes, &mut dependencies);
            (node.id.as_str(), dependencies)
        })
        .collect::<BTreeMap<_, _>>();
    let mut visiting = BTreeSet::new();
    let mut visited = BTreeSet::new();
    let mut path = Vec::new();
    for node_id in dependencies.keys().copied() {
        visit_dependency_node(
            node_id,
            &dependencies,
            &mut visiting,
            &mut visited,
            &mut path,
            scope,
        )?;
    }
    Ok(())
}

fn visit_dependency_node<'a>(
    node_id: &'a str,
    dependencies: &BTreeMap<&'a str, BTreeSet<String>>,
    visiting: &mut BTreeSet<&'a str>,
    visited: &mut BTreeSet<&'a str>,
    path: &mut Vec<&'a str>,
    scope: &str,
) -> Result<(), String> {
    if visited.contains(node_id) {
        return Ok(());
    }
    if !visiting.insert(node_id) {
        let start = path.iter().position(|item| *item == node_id).unwrap_or(0);
        let mut cycle = path[start..].to_vec();
        cycle.push(node_id);
        return Err(format!(
            "{scope} contains a cyclic output dependency: {}",
            cycle.join(" -> ")
        ));
    }
    path.push(node_id);
    if let Some(node_dependencies) = dependencies.get(node_id) {
        for dependency in node_dependencies {
            if let Some((dependency_id, _)) = dependencies.get_key_value(dependency.as_str()) {
                visit_dependency_node(dependency_id, dependencies, visiting, visited, path, scope)?;
            }
        }
    }
    path.pop();
    visiting.remove(node_id);
    visited.insert(node_id);
    Ok(())
}

fn collect_node_dependencies(
    node: &WorkflowNode,
    local_nodes: &BTreeSet<String>,
    result: &mut BTreeSet<String>,
) {
    let mut direct = BTreeSet::new();
    collect_all_named_output_refs(&node.inputs, &mut direct);
    match &node.kind {
        WorkflowNodeKind::Call(_) => {}
        WorkflowNodeKind::Branch(branch) => {
            collect_all_expression_output_refs(&branch.condition, &mut direct);
            collect_free_ir_refs(&branch.then_ir, local_nodes, result);
            if let Some(else_ir) = &branch.else_ir {
                collect_free_ir_refs(else_ir, local_nodes, result);
            }
        }
        WorkflowNodeKind::Map(map) => {
            collect_all_expression_output_refs(&map.collection, &mut direct);
            collect_free_ir_refs(&map.body_ir, local_nodes, result);
        }
        WorkflowNodeKind::Loop(loop_node) => {
            collect_all_named_output_refs(&loop_node.initial_state, &mut direct);
            collect_free_ir_refs(&loop_node.body_ir, local_nodes, result);
            collect_all_named_output_refs(&loop_node.next_state, &mut direct);
            collect_all_expression_output_refs(&loop_node.continue_condition, &mut direct);
        }
    }
    result.extend(
        direct
            .into_iter()
            .filter(|node_id| local_nodes.contains(node_id)),
    );
}

/// Collect references that escape `ir`'s lexical node scope. A complete local
/// ID set is installed before traversal, so forward references resolve locally
/// and nested IDs correctly shadow inherited IDs.
fn collect_free_ir_refs(
    ir: &WorkflowIr,
    outer_nodes: &BTreeSet<String>,
    result: &mut BTreeSet<String>,
) {
    result.extend(
        free_ir_output_refs(ir)
            .into_iter()
            .filter(|node_id| outer_nodes.contains(node_id)),
    );
}

fn free_ir_output_refs(ir: &WorkflowIr) -> BTreeSet<String> {
    let local_nodes = ir
        .nodes
        .iter()
        .map(|node| node.id.clone())
        .collect::<BTreeSet<_>>();
    let mut referenced = BTreeSet::new();
    for node in &ir.nodes {
        collect_all_named_output_refs(&node.inputs, &mut referenced);
        match &node.kind {
            WorkflowNodeKind::Call(_) => {}
            WorkflowNodeKind::Branch(branch) => {
                collect_all_expression_output_refs(&branch.condition, &mut referenced);
                referenced.extend(free_ir_output_refs(&branch.then_ir));
                if let Some(else_ir) = &branch.else_ir {
                    referenced.extend(free_ir_output_refs(else_ir));
                }
            }
            WorkflowNodeKind::Map(map) => {
                collect_all_expression_output_refs(&map.collection, &mut referenced);
                referenced.extend(free_ir_output_refs(&map.body_ir));
            }
            WorkflowNodeKind::Loop(loop_node) => {
                collect_all_named_output_refs(&loop_node.initial_state, &mut referenced);
                referenced.extend(free_ir_output_refs(&loop_node.body_ir));
                collect_all_named_output_refs(&loop_node.next_state, &mut referenced);
                collect_all_expression_output_refs(&loop_node.continue_condition, &mut referenced);
            }
        }
    }
    collect_all_named_output_refs(&ir.outputs, &mut referenced);
    referenced.retain(|node_id| !local_nodes.contains(node_id));
    referenced
}

fn collect_all_named_output_refs(
    expressions: &[NamedValueExpression],
    result: &mut BTreeSet<String>,
) {
    for expression in expressions {
        collect_all_expression_output_refs(&expression.value, result);
    }
}

fn collect_all_expression_output_refs(expression: &ValueExpression, result: &mut BTreeSet<String>) {
    expression.visit(&mut |expression| {
        if let ValueExpression::OutputReference { node_id, .. } = expression {
            result.insert(node_id.clone());
        }
    });
}
