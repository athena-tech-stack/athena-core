//! Complete executable fixtures for tests. Production code constructs nodes
//! through the compiler; these helpers let focused tests vary one fact.

use super::executable::*;
use super::{
    CallNode, CallSource, WorkflowInterface, WorkflowIr, WorkflowNode, WorkflowNodeKind,
    WorkflowSpec, WorkflowValidationMode,
};
use crate::cross_repo::CodeRef;
use crate::discovery_model::{AuthoredResourceSpec, BlockEnvironment, ExecutionBackend};
use crate::expansion_ancestry::{ExpansionIdentity, ExpansionIdentityKind};
use crate::launch_policy::NodeLaunchPolicy;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub fn policy(overlay: Value) -> NodeLaunchPolicy {
    crate::launch_policy::ExecutionPolicies::compile(Some(
        &serde_json::json!({"defaults": overlay}),
    ))
    .unwrap()
    .defaults
}

pub fn leaf(id: &str) -> ExecutableNode {
    ExecutableNode {
        plan_node_id: id.into(),
        label: Some(id.into()),
        code_ref: CodeRef::try_new("https://example.com/repo.git", "abc123").unwrap(),
        authored_code_selector: None,
        allow_failure: false,
        policy: policy(serde_json::json!({})),
        input_exprs: Default::default(),
        expansion_ancestry: vec![ExpansionIdentity {
            kind: ExpansionIdentityKind::Block,
            repo_url: "example.com/repo".into(),
            commit_sha: "abc123".into(),
            resource_key: "blocks/fixture.py:run".into(),
        }],
        kind: ExecutableNodeKind::Leaf(ExecutableLeaf {
            block_key: "blocks/fixture.py:run".into(),
            language: "python".into(),
            environment: BlockEnvironment {
                image: None,
                image_spec: None,
                executable: vec!["python".into()],
                resources: AuthoredResourceSpec::default(),
                backends: vec![ExecutionBackend::Process],
                environment_variables: vec![],
            },
            config: Map::new(),
            config_ref: None,
            secrets: vec![],
            output_names: vec!["result".into()],
        }),
    }
}

#[allow(dead_code)]
pub fn expander(id: &str, kind: ExecutableExpander) -> ExecutableNode {
    let mut node = leaf(id);
    node.expansion_ancestry[0].kind = ExpansionIdentityKind::Workflow;
    node.expansion_ancestry[0].resource_key = match &kind {
        ExecutableExpander::Call { workflow_key } => workflow_key.clone(),
        _ => "workflows/fixture.py:run".into(),
    };
    node.kind = ExecutableNodeKind::Expander(kind);
    node
}

pub fn empty_ir() -> WorkflowIr {
    WorkflowIr {
        nodes: vec![],
        outputs: vec![],
    }
}

#[allow(dead_code)]
pub fn workflow(execution: BTreeMap<String, ExecutableNode>) -> ExecutableWorkflow {
    let nodes = execution
        .iter()
        .map(|(id, node)| WorkflowNode {
            id: id.clone(),
            label: node.label.clone().unwrap_or_else(|| id.clone()),
            inputs: vec![],
            kind: WorkflowNodeKind::Call(CallNode {
                source: match &node.kind {
                    ExecutableNodeKind::Leaf(leaf) => CallSource::Block(leaf.block_key.clone()),
                    ExecutableNodeKind::Expander(ExecutableExpander::Call { workflow_key }) => {
                        CallSource::Workflow(workflow_key.clone())
                    }
                    ExecutableNodeKind::Expander(_) => {
                        CallSource::Workflow("workflows/fixture.py:run".into())
                    }
                },
                code_selector: None,
                allow_failure: false,
            }),
        })
        .collect();
    ExecutableWorkflow {
        config_overrides: Default::default(),
        workflow_spec: WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: vec![],
                outputs: vec![],
            },
            WorkflowIr {
                nodes,
                outputs: vec![],
            },
            WorkflowValidationMode::Complete,
        )
        .unwrap(),
        root_code_ref: CodeRef::try_new("https://example.com/repo.git", "abc123").unwrap(),
        input_values: Map::new(),
        execution_policies: crate::launch_policy::ExecutionPolicies::compile(None).unwrap(),
        launch_snapshot: Map::new(),
        execution,
        workflow_graph: None,
    }
}
