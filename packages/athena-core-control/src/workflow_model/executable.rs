//! The executable projection of an admitted workflow. Authored IR stays in
//! `WorkflowSpec`; only resolved calls and control-flow bodies enter this model.
//! JSON is its storage encoding, never an execution dispatch protocol.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{
    NamedValueExpression, ValueExpression, WorkflowInterface, WorkflowIr, WorkflowSpec,
    WorkflowValidationMode,
};
use crate::cross_repo::{CodeRef, ExplicitCodeSelector};
use crate::discovery_model::{BlockEnvironment, ConfigRef};
use crate::expansion_ancestry::ExpansionIdentity;
use crate::launch_policy::NodeLaunchPolicy;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutableWorkflow {
    #[serde(with = "stored_workflow_spec")]
    pub workflow_spec: WorkflowSpec,
    pub root_code_ref: CodeRef,
    pub input_values: Map<String, Value>,
    pub execution_policies: crate::launch_policy::ExecutionPolicies,
    pub config_overrides: crate::config_overrides::ConfigOverrides,
    pub launch_snapshot: Map<String, Value>,
    pub execution: BTreeMap<String, ExecutableNode>,
    pub workflow_graph: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutableNode {
    /// Authored node identity, retained independently of the runtime prefix.
    pub plan_node_id: String,
    pub label: Option<String>,
    pub code_ref: CodeRef,
    pub authored_code_selector: Option<ExplicitCodeSelector>,
    #[serde(default)]
    pub allow_failure: bool,
    pub policy: NodeLaunchPolicy,
    #[serde(with = "stored_expressions")]
    pub input_exprs: ExpressionBindings,
    pub expansion_ancestry: Vec<ExpansionIdentity>,
    pub kind: ExecutableNodeKind,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "role",
    content = "spec",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ExecutableNodeKind {
    Leaf(ExecutableLeaf),
    Expander(ExecutableExpander),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutableLeaf {
    pub block_key: String,
    pub language: String,
    pub environment: BlockEnvironment,
    pub config: Map<String, Value>,
    pub config_ref: Option<ConfigRef>,
    pub secrets: Vec<String>,
    pub output_names: Vec<String>,
}

impl ExecutableLeaf {
    pub fn path_and_entrypoint(&self) -> (&str, &str) {
        self.block_key
            .rsplit_once(':')
            .expect("validated block key")
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExecutableExpander {
    Call {
        workflow_key: String,
    },
    Branch {
        #[serde(with = "stored_expression")]
        condition: ValueExpression,
        then_ir: WorkflowIr,
        else_ir: Option<WorkflowIr>,
    },
    Map {
        #[serde(with = "stored_expression")]
        collection: ValueExpression,
        item_arg: String,
        body_ir: WorkflowIr,
        max_items: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        min_success_ratio: Option<f64>,
    },
    Loop {
        #[serde(with = "stored_expressions")]
        state: ExpressionBindings,
        #[serde(with = "stored_expression")]
        continue_condition: ValueExpression,
        body_ir: WorkflowIr,
        next_state: Vec<NamedValueExpression>,
        max_iterations: Option<u64>,
    },
}

impl ExecutableWorkflow {
    pub fn from_storage_json(value: Value) -> Result<Self, String> {
        let workflow: Self = serde_json::from_value(value)
            .map_err(|error| format!("invalid executable workflow: {error}"))?;
        workflow.validate()?;
        Ok(workflow)
    }

    pub fn to_storage_json(&self) -> Value {
        serde_json::to_value(self).expect("executable workflow serializes")
    }

    pub fn validate(&self) -> Result<(), String> {
        self.workflow_spec
            .validate(WorkflowValidationMode::Complete)?;
        self.execution_policies.validate()?;
        validate_code_ref(&self.root_code_ref)?;
        let roots = self
            .workflow_spec
            .ir
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<BTreeSet<_>>();
        if roots != self.execution.keys().map(String::as_str).collect() {
            return Err("executable roots do not match the admitted workflow topology".into());
        }
        for (node_id, node) in &self.execution {
            if node.plan_node_id != *node_id {
                return Err(format!(
                    "executable '{node_id}' has a different authored identity"
                ));
            }
            node.validate()?;
        }
        Ok(())
    }

    pub fn node_ids(&self) -> BTreeSet<String> {
        self.workflow_spec.ir.node_ids()
    }
}

impl ExecutableNode {
    pub fn from_storage_json(value: Value) -> Result<Self, String> {
        let node: Self = serde_json::from_value(value)
            .map_err(|error| format!("invalid executable node: {error}"))?;
        node.validate()?;
        Ok(node)
    }

    pub fn to_storage_json(&self) -> Value {
        serde_json::to_value(self).expect("executable node serializes")
    }

    pub fn leaf(&self) -> Option<&ExecutableLeaf> {
        match &self.kind {
            ExecutableNodeKind::Leaf(leaf) => Some(leaf),
            ExecutableNodeKind::Expander(_) => None,
        }
    }

    pub fn block_ref(&self) -> Option<crate::node_target::BlockRef> {
        self.leaf().map(|leaf| crate::node_target::BlockRef {
            repo_url: self.code_ref.repo_url.clone(),
            block_key: leaf.block_key.clone(),
        })
    }

    pub fn expander(&self) -> Option<&ExecutableExpander> {
        match &self.kind {
            ExecutableNodeKind::Expander(expander) => Some(expander),
            ExecutableNodeKind::Leaf(_) => None,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        super::validate_node_id(&self.plan_node_id, "executable.plan_node_id")?;
        validate_code_ref(&self.code_ref)?;
        NodeLaunchPolicy::from_value(self.policy.to_value()).map_err(|error| error.to_string())?;
        validate_expressions(&self.input_exprs)?;
        match &self.kind {
            ExecutableNodeKind::Leaf(leaf) => {
                super::validate_discovery_key(&leaf.block_key, "executable block")?;
                super::validate_node_id(&leaf.language, "executable.language")?;
                leaf.environment.validate("executable.environment")?;
                if let Some(config_ref) = &leaf.config_ref {
                    config_ref.validate("executable.config_ref")?;
                }
                crate::discovery_model::validate_unique_nonempty(
                    &leaf.secrets,
                    "executable.secrets",
                )?;
                for name in &leaf.output_names {
                    super::validate_identifier(name, "executable output")?;
                }
                if !leaf.output_names.windows(2).all(|pair| pair[0] < pair[1]) {
                    return Err("executable output names must be sorted and unique".into());
                }
                self.policy
                    .effective_backends(&self.plan_node_id, &leaf.environment.backends)
                    .map_err(|error| error.to_string())?;
            }
            ExecutableNodeKind::Expander(expander) => {
                if self.allow_failure && !matches!(expander, ExecutableExpander::Call { .. }) {
                    return Err(format!(
                        "executable {} node cannot set allow_failure",
                        expander.kind_name()
                    ));
                }
                expander.validate()?
            }
        }
        crate::expansion_ancestry::validate_executable_ancestry(self, "executable")
    }
}

impl ExecutableExpander {
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::Call { .. } => "call",
            Self::Branch { .. } => "branch",
            Self::Map { .. } => "map",
            Self::Loop { .. } => "loop",
        }
    }

    fn validate(&self) -> Result<(), String> {
        match self {
            Self::Call { workflow_key } => {
                super::validate_discovery_key(workflow_key, "executable workflow call")?
            }
            Self::Branch {
                condition,
                then_ir,
                else_ir,
            } => {
                validate_executable_expression(condition)?;
                inline_workflow_spec(then_ir.clone())?;
                if let Some(ir) = else_ir {
                    inline_workflow_spec(ir.clone())?;
                }
            }
            Self::Map {
                collection,
                item_arg,
                body_ir,
                max_items,
                min_success_ratio,
            } => {
                validate_executable_expression(collection)?;
                super::validate_identifier(item_arg, "executable map item")?;
                inline_workflow_spec(body_ir.clone())?;
                if *max_items == Some(0) {
                    return Err("executable map max_items must be positive".into());
                }
                if let Some(ratio) = min_success_ratio {
                    if !ratio.is_finite() || !(0.0..=1.0).contains(ratio) {
                        return Err(
                            "executable map min_success_ratio must be a finite number between 0.0 and 1.0"
                                .into(),
                        );
                    }
                }
            }
            Self::Loop {
                state,
                continue_condition,
                body_ir,
                next_state,
                max_iterations,
            } => {
                validate_expressions(state)?;
                validate_executable_expression(continue_condition)?;
                inline_workflow_spec(body_ir.clone())?;
                inline_workflow_spec(WorkflowIr {
                    nodes: Vec::new(),
                    outputs: next_state.clone(),
                })?;
                if *max_iterations == Some(0) {
                    return Err("executable loop max_iterations must be positive".into());
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn inline_workflow_spec(ir: WorkflowIr) -> Result<WorkflowSpec, String> {
    let outputs = ir
        .outputs
        .iter()
        .map(|output| output.name.clone())
        .collect();
    WorkflowSpec::try_new(
        WorkflowInterface {
            inputs: Vec::new(),
            outputs,
        },
        ir,
        WorkflowValidationMode::InlineBoundary,
    )
}

fn validate_code_ref(code_ref: &CodeRef) -> Result<(), String> {
    let canonical = CodeRef::try_new(&code_ref.repo_url, &code_ref.commit_sha)?;
    if canonical != *code_ref {
        return Err("executable code identity must be canonical".into());
    }
    Ok(())
}

pub type ExpressionBindings = BTreeMap<String, ValueExpression>;

pub fn expression_bindings(fields: &[NamedValueExpression]) -> ExpressionBindings {
    fields
        .iter()
        .map(|field| (field.name.clone(), field.value.clone()))
        .collect()
}

pub fn named_expressions(bindings: &ExpressionBindings) -> Vec<NamedValueExpression> {
    bindings
        .iter()
        .map(|(name, value)| NamedValueExpression {
            name: name.clone(),
            value: value.clone(),
        })
        .collect()
}

fn validate_executable_expression(expression: &ValueExpression) -> Result<(), String> {
    expression.validate_in_scope(
        "executable expression",
        &BTreeSet::new(),
        &BTreeSet::new(),
        WorkflowValidationMode::Executable,
    )
}

fn validate_expressions(expressions: &ExpressionBindings) -> Result<(), String> {
    for (name, value) in expressions {
        super::validate_identifier(name, "executable input")?;
        validate_executable_expression(value)?;
    }
    Ok(())
}

#[path = "stored_expression.rs"]
pub mod stored_expression;
pub use stored_expression::bindings as stored_expressions;

mod stored_workflow_spec {
    use super::*;
    pub(super) fn serialize<S: serde::Serializer>(
        spec: &WorkflowSpec,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        spec.to_storage_json(WorkflowValidationMode::Complete)
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<WorkflowSpec, D::Error> {
        WorkflowSpec::from_storage_json(
            &Value::deserialize(deserializer)?,
            WorkflowValidationMode::Complete,
        )
        .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery_model::{AuthoredResourceSpec, ExecutionBackend};
    use crate::expansion_ancestry::ExpansionIdentityKind;
    use serde_json::json;

    fn node() -> ExecutableNode {
        let policy = crate::launch_policy::ExecutionPolicies::compile(None)
            .unwrap()
            .defaults;
        ExecutableNode {
            plan_node_id: "train".into(),
            label: None,
            code_ref: CodeRef::try_new("https://example.com/repo.git", "abc123").unwrap(),
            authored_code_selector: None,
            allow_failure: false,
            policy,
            input_exprs: Default::default(),
            expansion_ancestry: vec![ExpansionIdentity {
                kind: ExpansionIdentityKind::Block,
                repo_url: "example.com/repo".into(),
                commit_sha: "abc123".into(),
                resource_key: "blocks/train.py:train".into(),
            }],
            kind: ExecutableNodeKind::Leaf(ExecutableLeaf {
                block_key: "blocks/train.py:train".into(),
                language: "python".into(),
                environment: BlockEnvironment {
                    image: None,
                    image_spec: None,
                    executable: vec!["python".into()],
                    resources: AuthoredResourceSpec::default(),
                    backends: vec![ExecutionBackend::Process],
                    environment_variables: vec![],
                },
                config: Map::from_iter([("nodes".into(), json!([{ "id": "not_topology" }]))]),
                config_ref: None,
                secrets: vec![],
                output_names: vec!["result".into()],
            }),
        }
    }

    #[test]
    fn every_executable_variant_round_trips_without_losing_source_or_policy() {
        let empty = || WorkflowIr {
            nodes: vec![],
            outputs: vec![],
        };
        let mut cases = vec![node()];
        for expansion in [
            ExecutableExpander::Call {
                workflow_key: "workflows/root.py:root".into(),
            },
            ExecutableExpander::Branch {
                condition: crate::workflow_model::ValueExpression::Literal(
                    crate::logical_value::LogicalValue::Bool(true),
                ),
                then_ir: empty(),
                else_ir: None,
            },
            ExecutableExpander::Map {
                collection: crate::workflow_model::ValueExpression::Literal(
                    crate::logical_value::LogicalValue::List(vec![]),
                ),
                item_arg: "item".into(),
                body_ir: empty(),
                max_items: Some(10),
                min_success_ratio: None,
            },
            ExecutableExpander::Loop {
                state: Default::default(),
                continue_condition: crate::workflow_model::ValueExpression::Literal(
                    crate::logical_value::LogicalValue::Bool(false),
                ),
                body_ir: empty(),
                next_state: vec![],
                max_iterations: Some(10),
            },
        ] {
            let mut node = node();
            node.expansion_ancestry[0].kind = ExpansionIdentityKind::Workflow;
            node.expansion_ancestry[0].resource_key = "workflows/root.py:root".into();
            node.kind = ExecutableNodeKind::Expander(expansion);
            cases.push(node);
        }
        for node in cases {
            assert_eq!(
                ExecutableNode::from_storage_json(node.to_storage_json()).unwrap(),
                node
            );
        }
    }

    #[test]
    fn malformed_persisted_structure_is_rejected_instead_of_defaulted() {
        let valid = node().to_storage_json();
        for field in [
            "plan_node_id",
            "code_ref",
            "policy",
            "input_exprs",
            "expansion_ancestry",
            "kind",
        ] {
            let mut missing = valid.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                ExecutableNode::from_storage_json(missing).is_err(),
                "accepted missing {field}"
            );
        }
        for (path, value) in [
            ("/kind/role", json!("unknown")),
            ("/kind/spec/environment", Value::Null),
            ("/policy/placement/priority", json!(101)),
            ("/expansion_ancestry", json!([])),
            ("/kind/spec/output_names", json!(["duplicate", "duplicate"])),
            ("/kind/spec/secrets", json!(["SECRET", "SECRET"])),
            ("/kind/spec/secrets", json!([" unnormalized "])),
        ] {
            let mut malformed = valid.clone();
            *malformed.pointer_mut(path).unwrap() = value;
            assert!(
                ExecutableNode::from_storage_json(malformed).is_err(),
                "accepted malformed {path}"
            );
        }
    }
}
