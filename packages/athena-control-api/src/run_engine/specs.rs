//! Initial/child execution-attempt spec builder.
//!
//! Turns a compiled execution payload into the `InitialAttemptSpec`s that the
//! atomic `create_prepared_run` command persists at run start, and that the
//! expander's atomic expansion apply persists mid-run. Placement stamping is
//! delegated to the shared [`super::placement`] module.
//!
//! The core compiler owns the canonical executable model. Materialization
//! retains each typed executable and stamps only lifecycle and placement fields;
//! it does not parse or reshape an internal JSON protocol.

use athena_core_control::workflow_model::executable::{ExecutableNode, ExecutableWorkflow};
use athena_core_control::AttemptStatus;
use athena_core_control_service::store::InitialAttemptSpec;
use uuid::Uuid;

use super::placement;

const RESOLUTION_EXECUTED: &str = "executed";

/// Build initial attempt specs for every executable node in a compiled payload
/// for the Run application and its durable admission command.
pub fn initial_attempt_specs_from_payload(
    payload: &ExecutableWorkflow,
) -> Result<Vec<InitialAttemptSpec>, String> {
    payload.validate()?;
    let execution = &payload.execution;
    let mut specs = Vec::with_capacity(execution.len());
    for (node_id, executable) in execution {
        let materialized_node = executable.clone();
        specs.push(build_spec(node_id, materialized_node, None, None)?);
    }
    Ok(specs)
}

/// Build child attempt specs for the freshly-materialized children that
/// [`super::expander`] hands to the store.
pub(super) fn child_attempt_specs(
    parent_node_id: &str,
    parent_attempt_id: Uuid,
    child_nodes: &[(String, ExecutableNode)],
) -> Result<Vec<InitialAttemptSpec>, String> {
    let mut specs = Vec::with_capacity(child_nodes.len());
    for (child_node_id, materialized_node) in child_nodes {
        specs.push(build_spec(
            child_node_id,
            materialized_node.clone(),
            Some(parent_node_id),
            Some(parent_attempt_id),
        )?);
    }
    Ok(specs)
}

fn build_spec(
    node_id: &str,
    materialized_node: ExecutableNode,
    parent_node_id: Option<&str>,
    parent_attempt_id: Option<Uuid>,
) -> Result<InitialAttemptSpec, String> {
    athena_core_control::validate_materialized_attempt_ancestry(
        &materialized_node,
        &format!("Compiled workflow executable '{node_id}'"),
    )?;
    let fields = placement::placement_fields_for_materialized_node(node_id, &materialized_node)?;
    Ok(InitialAttemptSpec {
        node_id: node_id.to_string(),
        parent_node_id: parent_node_id.map(str::to_string),
        parent_attempt_id,
        status: AttemptStatus::Pending,
        resolution: RESOLUTION_EXECUTED.to_string(),
        materialized_node,
        placement_backends: fields.placement_backends,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::logical_value::LogicalValue;
    use athena_core_control::workflow_model::WorkflowNodeKind;
    use athena_core_control::workflow_model::{
        executable::{ExecutableExpander, ExecutableNodeKind},
        executable_test_support as xt, MapNode, ValueExpression,
    };
    use serde_json::json;
    use std::collections::BTreeMap;
    fn leaf_executable(id: &str) -> ExecutableNode {
        let mut node = xt::leaf(id);
        node.policy = xt::policy(
            json!({"placement":{"priority":5,"queue_timeout_s":90,"backends":["docker"],"system_retry_limit":2}}),
        );
        if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
            leaf.environment.backends = vec![
                athena_core_control::discovery_model::ExecutionBackend::Docker,
                athena_core_control::discovery_model::ExecutionBackend::Process,
            ];
        }
        node
    }
    fn branch(id: &str) -> ExecutableNode {
        let mut node = xt::expander(
            id,
            ExecutableExpander::Branch {
                condition: athena_core_control::workflow_model::ValueExpression::Literal(
                    LogicalValue::Bool(true),
                ),
                then_ir: xt::empty_ir(),
                else_ir: None,
            },
        );
        node.policy = xt::policy(
            json!({"placement":{"priority":3,"queue_timeout_s":120,"backends":["docker"]}}),
        );
        node
    }
    fn plan(node: ExecutableNode) -> ExecutableWorkflow {
        xt::workflow(BTreeMap::from([(node.plan_node_id.clone(), node)]))
    }
    #[test]
    fn builds_leaf_spec_with_plan_node_id_and_placement() {
        let plan = plan(leaf_executable("train"));
        let specs = initial_attempt_specs_from_payload(&plan).unwrap();
        let spec = &specs[0];
        assert_eq!(specs.len(), 1);
        assert_eq!(spec.node_id, "train");
        assert_eq!(spec.status, AttemptStatus::Pending);
        assert_eq!(spec.resolution, "executed");
        assert!(spec.parent_node_id.is_none());
        assert_eq!(spec.materialized_node, plan.execution["train"]);
        assert!(spec.materialized_node.leaf().is_some());
        assert_eq!(
            spec.placement_backends,
            [athena_core_control::discovery_model::ExecutionBackend::Docker]
        );
        assert_eq!(spec.materialized_node.policy.placement.priority, 5);
        assert_eq!(spec.materialized_node.policy.placement.queue_timeout_s, 90);
        assert_eq!(
            spec.materialized_node.policy.placement.system_retry_limit,
            2
        );
    }
    #[test]
    fn builds_expander_spec_from_policy_without_an_environment() {
        let plan = plan(branch("branch"));
        let specs = initial_attempt_specs_from_payload(&plan).unwrap();
        let spec = &specs[0];
        assert!(spec.materialized_node.expander().is_some());
        assert_eq!(spec.materialized_node, plan.execution["branch"]);
        assert_eq!(
            spec.placement_backends,
            [athena_core_control::discovery_model::ExecutionBackend::Docker]
        );
        assert_eq!(spec.materialized_node.policy.placement.priority, 3);
        assert_eq!(spec.materialized_node.policy.placement.queue_timeout_s, 120);
    }
    #[test]
    fn malformed_executables_fail_at_decode_before_attempt_construction() {
        let valid = plan(leaf_executable("train")).to_storage_json();
        let mut unsupported = valid.clone();
        unsupported["execution"]["train"]["kind"]["role"] = json!("gadget");
        assert!(ExecutableWorkflow::from_storage_json(unsupported).is_err());
        let mut scalar = valid.clone();
        scalar["execution"]["train"] = json!(42);
        assert!(ExecutableWorkflow::from_storage_json(scalar).is_err());
        let mut missing = valid;
        missing.as_object_mut().unwrap().remove("execution");
        assert!(ExecutableWorkflow::from_storage_json(missing).is_err());
    }
    #[test]
    fn child_specs_carry_parent_linkage_and_authored_cache_identity() {
        let node = leaf_executable("child");
        let children = vec![("branch/child".into(), node.clone())];
        let specs = child_attempt_specs("branch", Uuid::nil(), &children).unwrap();
        assert_eq!(specs[0].parent_node_id.as_deref(), Some("branch"));
        assert_eq!(specs[0].parent_attempt_id, Some(Uuid::nil()));
        assert_eq!(specs[0].node_id, "branch/child");
        assert_eq!(specs[0].materialized_node, node);
    }
    #[test]
    fn accepts_authored_map_bounds_without_platform_clamping() {
        let mut payload = plan(branch("mapped"));
        payload.workflow_spec.ir.nodes[0].kind = WorkflowNodeKind::Map(MapNode {
            item_argument: "item".into(),
            collection: ValueExpression::Literal(LogicalValue::List(vec![])),
            body_ir: xt::empty_ir(),
            max_items: Some(10_001),
            min_success_ratio: None,
        });
        assert!(initial_attempt_specs_from_payload(&payload).is_ok());
    }
    #[test]
    fn ancestry_is_required_for_all_executables() {
        for node in [leaf_executable("node"), branch("node")] {
            let mut stored = node.to_storage_json();
            stored.as_object_mut().unwrap().remove("expansion_ancestry");
            assert!(ExecutableNode::from_storage_json(stored).is_err());
        }
    }
}
