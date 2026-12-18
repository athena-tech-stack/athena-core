use super::*;
use crate::workflow_model::executable::{ExecutableNode, ExecutableNodeKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputeEndpointActionAttemptMatchKind {
    Live,
    Startable,
}

pub fn parse_compute_endpoint_action_attempt_match_kind(
    value: &str,
) -> Option<ComputeEndpointActionAttemptMatchKind> {
    match value.trim() {
        "live" => Some(ComputeEndpointActionAttemptMatchKind::Live),
        "startable" => Some(ComputeEndpointActionAttemptMatchKind::Startable),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RunAttemptTickNodeKind {
    Expander,
    Leaf,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaterializedAttemptRole {
    Expander,
    Leaf,
}

impl MaterializedAttemptRole {
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Expander => "expander",
            Self::Leaf => "leaf",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaterializedAttemptRoleAction {
    Continue,
    Fail,
}

impl MaterializedAttemptRoleAction {
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Continue => "continue",
            Self::Fail => "fail",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializedAttemptRoleDecision {
    pub action: MaterializedAttemptRoleAction,
    pub status: Option<AttemptStatus>,
    pub error_message: Option<String>,
}

pub fn parse_run_attempt_tick_node_kind(value: &str) -> RunAttemptTickNodeKind {
    match value.trim() {
        "expander" => RunAttemptTickNodeKind::Expander,
        "leaf" => RunAttemptTickNodeKind::Leaf,
        _ => RunAttemptTickNodeKind::Other,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RunAttemptTickAction {
    Skip,
    TickExpander,
    TickLeaf,
}

pub fn classify_run_attempt_tick(
    node_kind: RunAttemptTickNodeKind,
    status: AttemptStatus,
) -> RunAttemptTickAction {
    match node_kind {
        RunAttemptTickNodeKind::Expander => classify_expander_tick(status),
        RunAttemptTickNodeKind::Leaf => classify_leaf_tick(status),
        RunAttemptTickNodeKind::Other => RunAttemptTickAction::Skip,
    }
}

pub fn classify_materialized_run_attempt_tick(
    materialized_node: Option<&ExecutableNode>,
    status: AttemptStatus,
    pending_expansion: Option<&Value>,
    expansion_state: Option<&AttemptExpansionState>,
) -> RunAttemptTickAction {
    // Authored role is immutable. A durably accepted adaptive completion or
    // materialized expansion changes only this attempt's runtime phase.
    if pending_expansion.is_some() || expansion_state.is_some() {
        return classify_expander_tick(status);
    }
    classify_run_attempt_tick(
        materialized_run_attempt_tick_inputs(materialized_node),
        status,
    )
}

pub fn materialized_attempt_role_decision(
    node_id: &str,
    materialized_node: Option<&ExecutableNode>,
    expected_role: MaterializedAttemptRole,
) -> MaterializedAttemptRoleDecision {
    let matches_role = matches!(
        (materialized_node.map(|node| &node.kind), expected_role),
        (
            Some(ExecutableNodeKind::Leaf(_)),
            MaterializedAttemptRole::Leaf
        ) | (
            Some(ExecutableNodeKind::Expander(_)),
            MaterializedAttemptRole::Expander
        )
    );
    if matches_role {
        return MaterializedAttemptRoleDecision {
            action: MaterializedAttemptRoleAction::Continue,
            status: None,
            error_message: None,
        };
    }
    MaterializedAttemptRoleDecision {
        action: MaterializedAttemptRoleAction::Fail,
        status: Some(AttemptStatus::Failed),
        error_message: Some(format!(
            "Node '{}' is missing materialized state",
            node_id.trim()
        )),
    }
}

fn classify_expander_tick(status: AttemptStatus) -> RunAttemptTickAction {
    if status == AttemptStatus::Succeeded {
        return RunAttemptTickAction::Skip;
    }
    if matches!(
        status,
        AttemptStatus::Pending | AttemptStatus::ContextPending | AttemptStatus::Running
    ) {
        return RunAttemptTickAction::TickExpander;
    }
    RunAttemptTickAction::Skip
}

fn classify_leaf_tick(status: AttemptStatus) -> RunAttemptTickAction {
    if matches!(
        status,
        AttemptStatus::Pending | AttemptStatus::ContextPending
    ) {
        return RunAttemptTickAction::TickLeaf;
    }
    RunAttemptTickAction::Skip
}
