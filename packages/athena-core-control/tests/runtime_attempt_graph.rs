use athena_core_control::logical_value::LogicalValue;
use athena_core_control::workflow_model::*;
use athena_core_control::{cross_repo, discovery_model, expansion_ancestry, launch_policy};
#[path = "../src/workflow_model/executable_test_support.rs"]
mod xt;
// Runtime-attempt browser projection; authored Workflow graphs are tested
// through the canonical native `workflow_graph_native` module.

use athena_core_control::runtime_attempt_graph::{
    runtime_attempt_graph_projection, runtime_attempt_graph_scope_inputs, RuntimeAttemptGraphNode,
};

#[test]
fn runtime_projection_discovers_nested_input_and_output_edges() {
    let graph = runtime_attempt_graph_projection(
        &["request".to_string()],
        &[
            RuntimeAttemptGraphNode {
                id: "parent.source".into(),
                executable: {
                    let mut node = xt::leaf("node");
                    node.label = Some("Source".into());
                    node
                },
                child_count: None,
            },
            RuntimeAttemptGraphNode {
                id: "parent.sink".into(),
                executable: {
                    let mut node = xt::leaf("node");
                    node.label = Some("Sink".into());
                    node.input_exprs.insert(
                        "payload".into(),
                        ValueExpression::Object(vec![NamedValueExpression {
                            name: "nested".into(),
                            value: ValueExpression::List(vec![
                                ValueExpression::OutputReference {
                                    node_id: "parent.source".into(),
                                    output_name: "value".into(),
                                },
                                ValueExpression::InputReference("request".into()),
                            ]),
                        }]),
                    );
                    node
                },
                child_count: None,
            },
        ],
    );

    assert_eq!(
        graph["edges"],
        serde_json::json!([
            {
                "from_node": "parent.source",
                "from_output": "value",
                "to_node": "parent.sink",
                "to_input": "payload",
            },
            {
                "from_node": "__inputs__",
                "from_output": "request",
                "to_node": "parent.sink",
                "to_input": "payload",
            },
        ])
    );
}

#[test]
fn runtime_scope_inputs_are_private_projection_details() {
    assert_eq!(
        runtime_attempt_graph_scope_inputs(Some(&executable::ExecutableExpander::Loop {
            state: std::collections::BTreeMap::from([
                (
                    "cursor".into(),
                    ValueExpression::Literal(LogicalValue::Integer("0".into()))
                ),
                (
                    "remaining".into(),
                    ValueExpression::Literal(LogicalValue::Integer("1".into()))
                )
            ]),
            continue_condition: ValueExpression::Literal(LogicalValue::Bool(false)),
            body_ir: xt::empty_ir(),
            next_state: vec![],
            max_iterations: Some(1),
        })),
        ["cursor", "remaining"]
    );
}
