//! Shared placement projection.
//!
//! One home for the placement logic two callers need: [`super::dispatch`] (when
//! it queues a prepared attempt) and [`super::specs`] (when it stamps placement
//! fields onto a freshly-created attempt spec). The functions are pure over
//! materialized-node JSON.
//!
//! Two entry points own the two placement shapes:
//!   * [`placement_intent_for_node`] — the full compiled intent used at dispatch
//!     time, where the node's `environment` is materialized and its backends are
//!     validated against `environment.backends`.
//!   * [`placement_fields_for_materialized_node`] — the spec-time projection
//!     that, when a node has no materialized `environment` yet (expanders, and
//!     leaves authored without one), reads the placement policy directly instead
//!     of validating against an absent environment.

use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::launch_policy::PlacementPolicy;
use athena_core_control::workflow_model::executable::ExecutableNode;
use serde_json::Value;

/// The six numeric fields in the canonical placement policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PlacementPolicyFields {
    pub priority: Option<i32>,
    pub queue_timeout_seconds: Option<i32>,
    pub system_retry_limit: Option<i32>,
    pub block_retry_limit: Option<i32>,
    pub max_execution_seconds: Option<i32>,
    pub runner_reconnect_grace_seconds: Option<i32>,
    pub unschedulable_timeout_seconds: Option<i32>,
}

/// Canonical compiled placement decision for one DAG node.
#[derive(Debug)]
pub(super) struct PlacementIntent {
    pub pool_scope: String,
    pub pool_name: String,
    pub backends: Vec<ExecutionBackend>,
    pub resources: Value,
    pub placement: PlacementPolicyFields,
    pub commit_sha: Option<String>,
}

/// Placement fields stamped onto an initial or child attempt spec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PlacementFields {
    pub placement_backends: Vec<ExecutionBackend>,
    pub placement: PlacementPolicyFields,
}

fn placement_policy_fields(placement: &PlacementPolicy) -> PlacementPolicyFields {
    PlacementPolicyFields {
        priority: Some(placement.priority),
        queue_timeout_seconds: Some(placement.queue_timeout_s),
        system_retry_limit: Some(placement.system_retry_limit),
        block_retry_limit: Some(placement.block_retry_limit),
        max_execution_seconds: placement.max_execution_s,
        runner_reconnect_grace_seconds: Some(placement.runner_reconnect_grace_s),
        unschedulable_timeout_seconds: placement.unschedulable_timeout_s,
    }
}

/// Build the dispatch-time placement intent from the validated leaf.
pub(super) fn placement_intent_for_node(
    node_id: &str,
    node: &ExecutableNode,
) -> Result<PlacementIntent, String> {
    let policy = &node.policy;
    let leaf = node
        .leaf()
        .ok_or_else(|| format!("Node '{node_id}' is not an executable leaf"))?;
    Ok(PlacementIntent {
        pool_scope: policy.pool_ref.scope.as_str().to_string(),
        pool_name: policy.pool_ref.name.clone(),
        backends: policy
            .effective_backends(node_id, &leaf.environment.backends)
            .map_err(|error| error.to_string())?,
        resources: serde_json::to_value(&leaf.environment.resources).expect("resources serialize"),
        placement: placement_policy_fields(&policy.placement),
        commit_sha: Some(node.code_ref.commit_sha.clone()),
    })
}

/// Runner environment with placement-owned fields overwritten from the intent
/// (`apply_intent_to_environment` parity). `None` when the environment is not an
/// object (the queue update then omits it).
pub(super) fn apply_intent_to_environment(
    environment: &Value,
    intent: &PlacementIntent,
) -> Option<Value> {
    let mut materialized = environment.as_object()?.clone();
    materialized.insert(
        "backends".to_string(),
        serde_json::to_value(&intent.backends).expect("execution backends serialize"),
    );
    materialized.insert("resources".to_string(), intent.resources.clone());
    Some(Value::Object(materialized))
}

/// Port of `placement_fields_for_materialized_node`: when the node has no
/// materialized `environment`, read the placement policy directly; otherwise
/// project through the full intent (validating backends against the environment).
pub(super) fn placement_fields_for_materialized_node(
    node_id: &str,
    node: &ExecutableNode,
) -> Result<PlacementFields, String> {
    let placement_backends = match node.leaf() {
        Some(leaf) => node
            .policy
            .effective_backends(node_id, &leaf.environment.backends)
            .map_err(|error| error.to_string())?,
        None => node.policy.placement.backends.clone().unwrap_or_default(),
    };
    Ok(PlacementFields {
        placement_backends,
        placement: placement_policy_fields(&node.policy.placement),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::workflow_model::{
        executable::{ExecutableExpander, ExecutableNodeKind},
        executable_test_support as xt,
    };
    use serde_json::json;
    fn leaf_node() -> ExecutableNode {
        let mut node = xt::leaf("train");
        node.policy = xt::policy(
            json!({"pool_ref":{"scope":"lab","name":"default"},"placement": {"priority":5,"queue_timeout_s":90,"backends":["docker"],"system_retry_limit":2,"max_execution_s":600,"runner_reconnect_grace_s":60,"unschedulable_timeout_s":30}}),
        );
        let ExecutableNodeKind::Leaf(leaf) = &mut node.kind else {
            unreachable!()
        };
        leaf.environment.backends = vec![ExecutionBackend::Docker, ExecutionBackend::Process];
        leaf.environment.resources.cpu = Some("2".into());
        node
    }
    #[test]
    fn intent_projects_policy_and_environment() {
        let intent = placement_intent_for_node("train", &leaf_node()).unwrap();
        assert_eq!(intent.pool_scope, "lab");
        assert_eq!(intent.pool_name, "default");
        assert_eq!(intent.backends, [ExecutionBackend::Docker]);
        assert_eq!(intent.resources["cpu"], "2");
        assert_eq!(intent.placement.priority, Some(5));
        assert_eq!(intent.placement.queue_timeout_seconds, Some(90));
        assert_eq!(intent.commit_sha.as_deref(), Some("abc123"));
    }
    #[test]
    fn intent_defaults_backends_to_environment() {
        let mut node = leaf_node();
        node.policy.placement.backends = None;
        assert_eq!(
            placement_intent_for_node("train", &node).unwrap().backends,
            [ExecutionBackend::Docker, ExecutionBackend::Process]
        );
    }
    #[test]
    fn intent_rejects_backend_not_in_environment() {
        let mut node = leaf_node();
        node.policy.placement.backends = Some(vec![ExecutionBackend::Kubernetes]);
        assert_eq!(placement_intent_for_node("train", &node).unwrap_err(), "Node 'train' placement.backends must be a subset of environment.backends; unsupported backend(s): kubernetes");
    }
    #[test]
    fn apply_intent_overwrites_backends_and_resources() {
        let intent = placement_intent_for_node("train", &leaf_node()).unwrap();
        let applied = apply_intent_to_environment(
            &json!({"backends":["process"],"resources":{},"image":"keep-me"}),
            &intent,
        )
        .unwrap();
        assert_eq!(applied["backends"], json!(["docker"]));
        assert_eq!(applied["resources"]["cpu"], "2");
        assert_eq!(applied["image"], "keep-me");
    }
    #[test]
    fn fields_use_environment_for_leaves() {
        let fields = placement_fields_for_materialized_node("train", &leaf_node()).unwrap();
        assert_eq!(fields.placement_backends, [ExecutionBackend::Docker]);
        assert_eq!(fields.placement.system_retry_limit, Some(2));
        assert_eq!(fields.placement.max_execution_seconds, Some(600));
    }
    #[test]
    fn fields_read_policy_directly_for_expanders() {
        let mut node = xt::expander(
            "branch",
            ExecutableExpander::Branch {
                condition: athena_core_control::workflow_model::ValueExpression::Literal(
                    athena_core_control::logical_value::LogicalValue::Bool(true),
                ),
                then_ir: xt::empty_ir(),
                else_ir: None,
            },
        );
        node.policy = xt::policy(
            json!({"placement":{"priority":3,"queue_timeout_s":120,"backends":["docker"]}}),
        );
        let fields = placement_fields_for_materialized_node("branch", &node).unwrap();
        assert_eq!(fields.placement_backends, [ExecutionBackend::Docker]);
        assert_eq!(fields.placement.priority, Some(3));
        assert_eq!(fields.placement.queue_timeout_seconds, Some(120));
    }
    #[test]
    fn admitted_numeric_bounds_reach_attempt_placement_without_omission() {
        let mut node = leaf_node();
        node.policy = xt::policy(
            json!({"placement":{"priority":100,"queue_timeout_s":i32::MAX,"system_retry_limit":100,"max_execution_s":i32::MAX,"runner_reconnect_grace_s":86400,"unschedulable_timeout_s":i32::MAX}}),
        );
        let fields = placement_fields_for_materialized_node("train", &node).unwrap();
        assert_eq!(
            fields.placement,
            PlacementPolicyFields {
                priority: Some(100),
                queue_timeout_seconds: Some(i32::MAX),
                system_retry_limit: Some(100),
                block_retry_limit: Some(0),
                max_execution_seconds: Some(i32::MAX),
                runner_reconnect_grace_seconds: Some(86400),
                unschedulable_timeout_seconds: Some(i32::MAX)
            }
        );
    }
}
