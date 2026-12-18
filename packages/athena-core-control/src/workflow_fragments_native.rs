//! Native workflow-fragment rewrite and materialization.
//!
//! Input substitution is scope-aware: map item and loop-state bindings shadow
//! containing workflow inputs. Recursive output-reference rewriting is owned
//! by `ValueExpression::transform`; materialization passes typed input and output expressions to the run engine.

use std::collections::{BTreeMap, BTreeSet};

use crate::cross_repo::{CodeRef, NativeCrossRepoResolution};
use crate::discovery_model::NativeDiscoverySnapshot;
use crate::expansion_ancestry::ExpansionIdentity;
use crate::workflow_compile_native::{
    compile_expander, executable_for_resolved_call, resolve_native_call_target,
    validate_native_current_level_output_refs, NativeCallTargetError,
};
use crate::workflow_model::executable::{ExecutableNode, ExecutableNodeKind};
use crate::workflow_model::{
    BranchNode, LoopNode, MapNode, NamedValueExpression, ValueExpression, WorkflowIr, WorkflowNode,
    WorkflowNodeKind, WorkflowSpec, WorkflowValidationMode,
};

#[derive(Debug, Clone, PartialEq)]
pub struct NativeMaterializedFragment {
    /// `(full node id, executor projection)` in authored fragment order.
    pub nodes: Vec<(String, ExecutableNode)>,
    /// Rewritten output bindings for this fragment.
    pub rewritten_outputs: Vec<NamedValueExpression>,
    pub node_id_rewrites: BTreeMap<String, String>,
}

pub struct NativeFragmentMaterializeRequest<'a> {
    pub discovery_snapshot: &'a NativeDiscoverySnapshot,
    pub workflow_spec: &'a WorkflowSpec,
    pub node_id_prefix: &'a str,
    pub input_bindings: &'a [NamedValueExpression],
    pub execution_policies: &'a crate::launch_policy::ExecutionPolicies,
    pub config_overrides: &'a crate::config_overrides::ConfigOverrides,
    pub code_ref: &'a CodeRef,
    pub cross_repo: &'a BTreeMap<String, NativeCrossRepoResolution>,
    pub expansion_ancestry: &'a [ExpansionIdentity],
    pub validation_mode: WorkflowValidationMode,
}

pub fn substitute_value_expression(
    expression: &ValueExpression,
    input_bindings: &BTreeMap<String, ValueExpression>,
) -> ValueExpression {
    expression.transform(&mut |node| match node {
        ValueExpression::InputReference(name) => input_bindings.get(name).cloned(),
        _ => None,
    })
}

pub fn rewrite_output_references(
    expression: &ValueExpression,
    node_id_rewrites: &BTreeMap<String, String>,
) -> ValueExpression {
    expression.transform(&mut |node| match node {
        ValueExpression::OutputReference {
            node_id,
            output_name,
        } => node_id_rewrites
            .get(node_id)
            .map(|prefixed| ValueExpression::OutputReference {
                node_id: prefixed.clone(),
                output_name: output_name.clone(),
            }),
        _ => None,
    })
}

fn substitute_then_rewrite(
    expression: &ValueExpression,
    input_bindings: &BTreeMap<String, ValueExpression>,
    node_id_rewrites: &BTreeMap<String, String>,
) -> ValueExpression {
    rewrite_output_references(
        &substitute_value_expression(expression, input_bindings),
        node_id_rewrites,
    )
}

pub fn rewrite_named_expressions(
    expressions: &[NamedValueExpression],
    input_bindings: &BTreeMap<String, ValueExpression>,
    node_id_rewrites: &BTreeMap<String, String>,
) -> Vec<NamedValueExpression> {
    expressions
        .iter()
        .map(|expression| NamedValueExpression {
            name: expression.name.clone(),
            value: substitute_then_rewrite(&expression.value, input_bindings, node_id_rewrites),
        })
        .collect()
}

pub fn rewrite_loop_next_state_expressions(
    next_state: &[NamedValueExpression],
    input_bindings: &BTreeMap<String, ValueExpression>,
    node_id_rewrites: &BTreeMap<String, String>,
) -> Vec<NamedValueExpression> {
    rewrite_named_expressions(next_state, input_bindings, node_id_rewrites)
}

pub fn rewrite_workflow_ir(
    ir: &WorkflowIr,
    input_bindings: &BTreeMap<String, ValueExpression>,
    node_id_rewrites: &BTreeMap<String, String>,
) -> WorkflowIr {
    WorkflowIr {
        nodes: ir
            .nodes
            .iter()
            .map(|node| rewrite_node(node, input_bindings, node_id_rewrites))
            .collect(),
        outputs: rewrite_named_expressions(&ir.outputs, input_bindings, node_id_rewrites),
    }
}

/// Rewrite an inline IR while preserving lexical node-id shadowing.
///
/// `node_id_rewrites` belongs to the containing materialized scope. A nested
/// IR may reuse one of those local ids; references inside that IR then belong
/// to its own node and must remain unprefixed until the nested fragment is
/// materialized. References to non-shadowed containing nodes still inherit
/// the outer rewrite.
fn rewrite_nested_workflow_ir(
    ir: &WorkflowIr,
    input_bindings: &BTreeMap<String, ValueExpression>,
    node_id_rewrites: &BTreeMap<String, String>,
) -> WorkflowIr {
    let local_node_ids = ir
        .nodes
        .iter()
        .map(|node| node.id.as_str())
        .collect::<BTreeSet<_>>();
    let visible_rewrites = node_id_rewrites
        .iter()
        .filter(|(node_id, _)| !local_node_ids.contains(node_id.as_str()))
        .map(|(node_id, rewritten)| (node_id.clone(), rewritten.clone()))
        .collect();
    rewrite_workflow_ir(ir, input_bindings, &visible_rewrites)
}

fn rewrite_node(
    node: &WorkflowNode,
    input_bindings: &BTreeMap<String, ValueExpression>,
    node_id_rewrites: &BTreeMap<String, String>,
) -> WorkflowNode {
    WorkflowNode {
        id: node.id.clone(),
        label: node.label.clone(),
        inputs: rewrite_named_expressions(&node.inputs, input_bindings, node_id_rewrites),
        kind: match &node.kind {
            WorkflowNodeKind::Call(call) => WorkflowNodeKind::Call(call.clone()),
            WorkflowNodeKind::Branch(branch) => WorkflowNodeKind::Branch(BranchNode {
                condition: substitute_then_rewrite(
                    &branch.condition,
                    input_bindings,
                    node_id_rewrites,
                ),
                then_ir: rewrite_nested_workflow_ir(
                    &branch.then_ir,
                    input_bindings,
                    node_id_rewrites,
                ),
                else_ir: branch
                    .else_ir
                    .as_ref()
                    .map(|ir| rewrite_nested_workflow_ir(ir, input_bindings, node_id_rewrites)),
            }),
            WorkflowNodeKind::Map(map) => {
                let mut body_bindings = input_bindings.clone();
                body_bindings.remove(&map.item_argument);
                WorkflowNodeKind::Map(MapNode {
                    item_argument: map.item_argument.clone(),
                    collection: substitute_then_rewrite(
                        &map.collection,
                        input_bindings,
                        node_id_rewrites,
                    ),
                    body_ir: rewrite_nested_workflow_ir(
                        &map.body_ir,
                        &body_bindings,
                        node_id_rewrites,
                    ),
                    max_items: map.max_items,
                    min_success_ratio: map.min_success_ratio,
                })
            }
            WorkflowNodeKind::Loop(loop_node) => {
                let state_names = loop_node
                    .initial_state
                    .iter()
                    .map(|state| state.name.as_str())
                    .collect::<BTreeSet<_>>();
                let mut loop_bindings = input_bindings.clone();
                loop_bindings.retain(|name, _| !state_names.contains(name.as_str()));
                WorkflowNodeKind::Loop(LoopNode {
                    initial_state: rewrite_named_expressions(
                        &loop_node.initial_state,
                        input_bindings,
                        node_id_rewrites,
                    ),
                    body_ir: rewrite_nested_workflow_ir(
                        &loop_node.body_ir,
                        &loop_bindings,
                        node_id_rewrites,
                    ),
                    next_state: rewrite_named_expressions(
                        &loop_node.next_state,
                        &loop_bindings,
                        node_id_rewrites,
                    ),
                    continue_condition: substitute_then_rewrite(
                        &loop_node.continue_condition,
                        &loop_bindings,
                        node_id_rewrites,
                    ),
                    max_iterations: loop_node.max_iterations,
                })
            }
        },
    }
}

pub fn materialize_workflow_fragment(
    request: &NativeFragmentMaterializeRequest<'_>,
) -> Result<NativeMaterializedFragment, String> {
    request
        .discovery_snapshot
        .validate()
        .map_err(|error| format!("fragment discovery snapshot is invalid: {error}"))?;
    request
        .workflow_spec
        .validate(request.validation_mode)
        .map_err(|error| format!("fragment workflow is invalid: {error}"))?;
    let prefix = request.node_id_prefix;
    if prefix.is_empty() || prefix.trim() != prefix || prefix.contains('\0') {
        return Err("fragment node_id_prefix must be non-empty and normalized".to_string());
    }
    let mut bindings = BTreeMap::new();
    for binding in request.input_bindings {
        if bindings
            .insert(binding.name.clone(), binding.value.clone())
            .is_some()
        {
            return Err(format!(
                "fragment input bindings contain duplicate '{}'",
                binding.name
            ));
        }
    }
    let node_id_rewrites = request
        .workflow_spec
        .ir
        .nodes
        .iter()
        .map(|node| (node.id.clone(), format!("{prefix}/{}", node.id)))
        .collect::<BTreeMap<_, _>>();
    let rewritten_ir = rewrite_workflow_ir(&request.workflow_spec.ir, &bindings, &node_id_rewrites);

    let mut materialized = Vec::with_capacity(rewritten_ir.nodes.len());
    let mut resolved_outputs = BTreeMap::new();
    for node in &rewritten_ir.nodes {
        let node_id = node_id_rewrites
            .get(&node.id)
            .cloned()
            .ok_or_else(|| format!("fragment node '{}' has no rewrite", node.id))?;
        match &node.kind {
            WorkflowNodeKind::Call(call) => {
                let mut resolution_node = node.clone();
                resolution_node.id = node_id.clone();
                let target = resolve_native_call_target(
                    &resolution_node,
                    call,
                    request.discovery_snapshot,
                    request.code_ref,
                    request.cross_repo,
                )
                .map_err(|error| match error {
                    NativeCallTargetError::CrossRepoNeeded { .. } => format!(
                        "fragment node '{node_id}' requires explicit selector resolution that was not resolved for this expansion"
                    ),
                    NativeCallTargetError::Validation(message) => message,
                })?;
                resolved_outputs.insert(node.id.clone(), target.output_names.clone());
                let executable = executable_for_resolved_call(
                    node,
                    target,
                    request.execution_policies,
                    &node_id,
                    request.expansion_ancestry,
                    request.config_overrides,
                )?;
                executable.validate()?;
                materialized.push((node_id, executable));
            }
            kind => {
                let executable = ExecutableNode {
                    plan_node_id: node.id.clone(),
                    label: Some(node.label.clone()),
                    code_ref: request.code_ref.clone(),
                    authored_code_selector: None,
                    allow_failure: false,
                    policy: request
                        .execution_policies
                        .resolve(&node_id, None)
                        .map_err(|error| error.to_string())?,
                    input_exprs: crate::workflow_model::executable::expression_bindings(
                        &node.inputs,
                    ),
                    expansion_ancestry: request.expansion_ancestry.to_vec(),
                    kind: ExecutableNodeKind::Expander(compile_expander(kind)?),
                };
                executable.validate()?;
                materialized.push((node_id, executable));
            }
        }
    }

    validate_native_current_level_output_refs(&request.workflow_spec.ir, &resolved_outputs)?;
    Ok(NativeMaterializedFragment {
        nodes: materialized,
        rewritten_outputs: rewritten_ir.outputs,
        node_id_rewrites,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical_value::LogicalValue;

    fn input(name: &str) -> ValueExpression {
        ValueExpression::InputReference(name.into())
    }

    #[test]
    fn rewrites_every_recursive_expression_position() {
        let expression = ValueExpression::Object(vec![NamedValueExpression {
            name: "field".into(),
            value: ValueExpression::List(vec![ValueExpression::Operation {
                operator: crate::workflow_model::ExpressionOperator::Equal,
                arguments: vec![
                    input("seed"),
                    ValueExpression::OutputReference {
                        node_id: "source".into(),
                        output_name: "value".into(),
                    },
                ],
            }]),
        }]);
        let substituted = substitute_value_expression(
            &expression,
            &BTreeMap::from([(
                "seed".into(),
                ValueExpression::Literal(LogicalValue::Integer("7".into())),
            )]),
        );
        let rewritten = rewrite_output_references(
            &substituted,
            &BTreeMap::from([("source".into(), "parent/source".into())]),
        );
        let mut saw_literal = false;
        let mut saw_prefixed = false;
        rewritten.visit(&mut |node| match node {
            ValueExpression::Literal(LogicalValue::Integer(value)) if value == "7" => {
                saw_literal = true
            }
            ValueExpression::OutputReference { node_id, .. } if node_id == "parent/source" => {
                saw_prefixed = true
            }
            _ => {}
        });
        assert!(saw_literal && saw_prefixed);
    }

    #[test]
    fn map_and_loop_locals_shadow_outer_bindings() {
        let map = WorkflowIr {
            nodes: vec![WorkflowNode {
                id: "map".into(),
                label: "Map".into(),
                inputs: vec![],
                kind: WorkflowNodeKind::Map(MapNode {
                    item_argument: "item".into(),
                    collection: input("outer"),
                    body_ir: WorkflowIr {
                        nodes: vec![],
                        outputs: vec![NamedValueExpression {
                            name: "value".into(),
                            value: input("item"),
                        }],
                    },
                    max_items: Some(2),
                    min_success_ratio: None,
                }),
            }],
            outputs: vec![],
        };
        let rewritten = rewrite_workflow_ir(
            &map,
            &BTreeMap::from([
                (
                    "outer".into(),
                    ValueExpression::Literal(LogicalValue::Integer("1".into())),
                ),
                (
                    "item".into(),
                    ValueExpression::Literal(LogicalValue::Integer("999".into())),
                ),
            ]),
            &BTreeMap::new(),
        );
        let WorkflowNodeKind::Map(map) = &rewritten.nodes[0].kind else {
            panic!("map");
        };
        assert!(matches!(map.collection, ValueExpression::Literal(_)));
        assert_eq!(
            map.body_ir.outputs[0].value,
            ValueExpression::InputReference("item".into())
        );
    }

    #[test]
    fn fragment_materialization_preserves_nested_node_id_shadowing() {
        let nested_ir = WorkflowIr {
            nodes: vec![WorkflowNode {
                id: "mapped".into(),
                label: "Nested mapped".into(),
                inputs: vec![],
                kind: WorkflowNodeKind::Call(crate::workflow_model::CallNode {
                    source: crate::workflow_model::CallSource::Block(
                        "blocks/example.py:run".into(),
                    ),
                    code_selector: None,
                    allow_failure: false,
                }),
            }],
            outputs: vec![NamedValueExpression {
                name: "value".into(),
                value: ValueExpression::OutputReference {
                    node_id: "mapped".into(),
                    output_name: "result".into(),
                },
            }],
        };
        let spec = WorkflowSpec::try_new(
            crate::workflow_model::WorkflowInterface {
                inputs: vec![],
                outputs: vec!["value".into()],
            },
            WorkflowIr {
                nodes: vec![WorkflowNode {
                    id: "mapped".into(),
                    label: "Outer map".into(),
                    inputs: vec![],
                    kind: WorkflowNodeKind::Map(MapNode {
                        item_argument: "item".into(),
                        collection: ValueExpression::List(vec![]),
                        body_ir: nested_ir,
                        max_items: Some(1),
                        min_success_ratio: None,
                    }),
                }],
                outputs: vec![NamedValueExpression {
                    name: "value".into(),
                    value: ValueExpression::OutputReference {
                        node_id: "mapped".into(),
                        output_name: "value".into(),
                    },
                }],
            },
            WorkflowValidationMode::Complete,
        )
        .expect("lexically shadowed workflow");
        let discovery = NativeDiscoverySnapshot::try_new(
            crate::discovery_model::BlockRegistry::try_new(
                crate::discovery_model::REGISTRY_REVISION_V2,
                vec![],
                vec![],
            )
            .expect("empty registry"),
            vec![],
            vec![],
            vec![],
            BTreeMap::new(),
        )
        .expect("empty discovery");
        let code_ref =
            CodeRef::try_new("https://example.com/repo.git", "abc123").expect("code ref");
        let fragment = materialize_workflow_fragment(&NativeFragmentMaterializeRequest {
            discovery_snapshot: &discovery,
            workflow_spec: &spec,
            node_id_prefix: "parent",
            input_bindings: &[],
            config_overrides: &crate::config_overrides::ConfigOverrides::default(),
            execution_policies: &crate::launch_policy::ExecutionPolicies::compile(None).unwrap(),
            code_ref: &code_ref,
            cross_repo: &BTreeMap::new(),
            expansion_ancestry: &crate::root_expansion_ancestry(
                &code_ref,
                "workflows/root.py:root",
            )
            .unwrap(),
            validation_mode: WorkflowValidationMode::Complete,
        })
        .expect("materialized fragment");

        let ValueExpression::OutputReference { node_id, .. } = &fragment.rewritten_outputs[0].value
        else {
            panic!("fragment output must remain an output reference");
        };
        assert_eq!(node_id, "parent/mapped");

        let materialized_map = &fragment.nodes[0].1;
        let Some(crate::workflow_model::executable::ExecutableExpander::Map { body_ir, .. }) =
            materialized_map.expander()
        else {
            panic!("map");
        };
        let ValueExpression::OutputReference { node_id, .. } = &body_ir.outputs[0].value else {
            panic!("nested output must remain an output reference");
        };
        assert_eq!(node_id, "mapped");
    }
}
