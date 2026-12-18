use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependencyAttemptState {
    pub node_id: String,
    pub status: AttemptStatus,
    pub resolution: Option<String>,
    #[serde(default)]
    pub allow_failure: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptDependencyDecision {
    pub failed_node_ids: Vec<String>,
    pub all_succeeded: bool,
    pub failure_message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeafDependencyCloseoutAction {
    Noop,
    Wait,
    Skip,
    Continue,
}

impl LeafDependencyCloseoutAction {
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Noop => "noop",
            Self::Wait => "wait",
            Self::Skip => "skip",
            Self::Continue => "continue",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeafDependencyCloseoutDecision {
    pub action: LeafDependencyCloseoutAction,
    pub status: Option<AttemptStatus>,
    pub resolution: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpanderDependencyCloseoutAction {
    Wait,
    Skip,
    Continue,
}

impl ExpanderDependencyCloseoutAction {
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Wait => "wait",
            Self::Skip => "skip",
            Self::Continue => "continue",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpanderDependencyCloseoutDecision {
    pub action: ExpanderDependencyCloseoutAction,
    pub status: Option<AttemptStatus>,
    pub resolution: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpanderChildCloseoutAction {
    Fail,
    Skip,
    Wait,
    Succeed,
}

impl ExpanderChildCloseoutAction {
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::Skip => "skip",
            Self::Wait => "wait",
            Self::Succeed => "succeed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpanderChildAttemptState {
    pub node_id: String,
    pub status: AttemptStatus,
    pub resolution: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MaterializedExpanderChildAttemptState {
    pub node_id: String,
    pub status: AttemptStatus,
    pub resolution: Option<String>,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpanderChildCloseoutDecision {
    pub action: ExpanderChildCloseoutAction,
    pub status: Option<AttemptStatus>,
    pub resolution: Option<String>,
    pub error_message: Option<String>,
    pub blocking_node_id: Option<String>,
}

pub fn attempt_dependency_failure_propagates(
    status: AttemptStatus,
    resolution: Option<&str>,
) -> bool {
    matches!(status, AttemptStatus::Failed | AttemptStatus::Killed)
        || (status == AttemptStatus::Skipped
            && resolution
                .map(|value| value.trim() == DEP_FAILED_RESOLUTION)
                .unwrap_or(false))
}

pub fn dependency_failed_message(node_ids: &[String]) -> Option<String> {
    let ordered = normalized_node_ids(node_ids);
    if ordered.is_empty() {
        return None;
    }
    Some(format!(
        "Skipped: upstream dependency failed ({})",
        ordered.join(", ")
    ))
}

pub fn expander_child_closeout_decision(
    children: &[ExpanderChildAttemptState],
) -> ExpanderChildCloseoutDecision {
    for child in children {
        let node_id = child.node_id.trim().to_string();
        if matches!(child.status, AttemptStatus::Failed | AttemptStatus::Killed) {
            return ExpanderChildCloseoutDecision {
                action: ExpanderChildCloseoutAction::Fail,
                status: Some(AttemptStatus::Failed),
                resolution: None,
                error_message: child
                    .error_message
                    .clone()
                    .or_else(|| Some(format!("Child node '{node_id}' failed"))),
                blocking_node_id: Some(node_id),
            };
        }
        if child.status == AttemptStatus::Skipped
            && child
                .resolution
                .as_deref()
                .map(|value| value.trim() == DEP_FAILED_RESOLUTION)
                .unwrap_or(false)
        {
            return ExpanderChildCloseoutDecision {
                action: ExpanderChildCloseoutAction::Skip,
                status: Some(AttemptStatus::Skipped),
                resolution: Some(DEP_FAILED_RESOLUTION.to_string()),
                error_message: child
                    .error_message
                    .clone()
                    .or_else(|| dependency_failed_message(std::slice::from_ref(&node_id))),
                blocking_node_id: Some(node_id),
            };
        }
    }

    if children
        .iter()
        .any(|child| child.status != AttemptStatus::Succeeded)
    {
        return ExpanderChildCloseoutDecision {
            action: ExpanderChildCloseoutAction::Wait,
            status: None,
            resolution: None,
            error_message: None,
            blocking_node_id: children
                .iter()
                .find(|child| child.status != AttemptStatus::Succeeded)
                .map(|child| child.node_id.trim().to_string()),
        };
    }

    ExpanderChildCloseoutDecision {
        action: ExpanderChildCloseoutAction::Succeed,
        status: Some(AttemptStatus::Succeeded),
        resolution: None,
        error_message: None,
        blocking_node_id: None,
    }
}

pub fn map_partial_success_closeout_decision(
    node_id: &str,
    total_items: u64,
    failed_items: u64,
    min_success_ratio: f64,
) -> ExpanderChildCloseoutDecision {
    let succeeded_items = total_items.saturating_sub(failed_items);
    if total_items > 0 && (succeeded_items as f64) / (total_items as f64) < min_success_ratio {
        return ExpanderChildCloseoutDecision {
            action: ExpanderChildCloseoutAction::Fail,
            status: Some(AttemptStatus::Failed),
            resolution: None,
            error_message: Some(format!(
                "Map node '{}' success ratio {}/{} is below min_success_ratio ({})",
                node_id.trim(),
                succeeded_items,
                total_items,
                min_success_ratio
            )),
            blocking_node_id: None,
        };
    }
    ExpanderChildCloseoutDecision {
        action: ExpanderChildCloseoutAction::Succeed,
        status: Some(AttemptStatus::Succeeded),
        resolution: None,
        error_message: None,
        blocking_node_id: None,
    }
}

pub fn materialized_expander_child_closeout_decision(
    children: &[MaterializedExpanderChildAttemptState],
) -> ExpanderChildCloseoutDecision {
    let children = children
        .iter()
        .map(|child| ExpanderChildAttemptState {
            node_id: child.node_id.clone(),
            status: child.status,
            resolution: child.resolution.clone(),
            error_message: child.error_message.clone(),
        })
        .collect::<Vec<_>>();
    expander_child_closeout_decision(&children)
}

pub fn attempt_dependencies_decision(
    dependency_node_ids: &[String],
    attempts: &[DependencyAttemptState],
) -> AttemptDependencyDecision {
    let dependencies = normalized_node_ids(dependency_node_ids);
    let attempts_by_node: BTreeMap<&str, &DependencyAttemptState> = attempts
        .iter()
        .filter_map(|attempt| {
            let node_id = attempt.node_id.trim();
            if node_id.is_empty() {
                None
            } else {
                Some((node_id, attempt))
            }
        })
        .collect();
    let failed_node_ids = dependencies
        .iter()
        .filter_map(|node_id| {
            let attempt = attempts_by_node.get(node_id.as_str())?;
            if !attempt.allow_failure
                && attempt_dependency_failure_propagates(
                    attempt.status,
                    attempt.resolution.as_deref(),
                )
            {
                Some(node_id.clone())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    let all_succeeded = dependencies.iter().all(|node_id| {
        attempts_by_node
            .get(node_id.as_str())
            .map(|attempt| {
                attempt.status == AttemptStatus::Succeeded
                    || (attempt.allow_failure && attempt.status.is_terminal())
            })
            .unwrap_or(false)
    });
    let failure_message = dependency_failed_message(&failed_node_ids);

    AttemptDependencyDecision {
        failed_node_ids,
        all_succeeded,
        failure_message,
    }
}

pub fn leaf_dependency_closeout_decision(
    current_status: AttemptStatus,
    current_resolution: Option<&str>,
    dependency_decision: &AttemptDependencyDecision,
) -> LeafDependencyCloseoutDecision {
    if !dependency_decision.failed_node_ids.is_empty() {
        if current_status == AttemptStatus::Skipped
            && current_resolution
                .map(|value| value.trim() == DEP_FAILED_RESOLUTION)
                .unwrap_or(false)
        {
            return LeafDependencyCloseoutDecision {
                action: LeafDependencyCloseoutAction::Noop,
                status: None,
                resolution: None,
                error_message: None,
            };
        }

        return LeafDependencyCloseoutDecision {
            action: LeafDependencyCloseoutAction::Skip,
            status: Some(AttemptStatus::Skipped),
            resolution: Some(DEP_FAILED_RESOLUTION.to_string()),
            error_message: dependency_decision
                .failure_message
                .clone()
                .or_else(|| dependency_failed_message(&dependency_decision.failed_node_ids)),
        };
    }

    if !dependency_decision.all_succeeded {
        return LeafDependencyCloseoutDecision {
            action: LeafDependencyCloseoutAction::Wait,
            status: None,
            resolution: None,
            error_message: None,
        };
    }

    LeafDependencyCloseoutDecision {
        action: LeafDependencyCloseoutAction::Continue,
        status: None,
        resolution: None,
        error_message: None,
    }
}

pub fn expander_dependency_closeout_decision(
    dependency_decision: &AttemptDependencyDecision,
) -> ExpanderDependencyCloseoutDecision {
    if !dependency_decision.failed_node_ids.is_empty() {
        return ExpanderDependencyCloseoutDecision {
            action: ExpanderDependencyCloseoutAction::Skip,
            status: Some(AttemptStatus::Skipped),
            resolution: Some(DEP_FAILED_RESOLUTION.to_string()),
            error_message: dependency_decision
                .failure_message
                .clone()
                .or_else(|| dependency_failed_message(&dependency_decision.failed_node_ids)),
        };
    }

    if !dependency_decision.all_succeeded {
        return ExpanderDependencyCloseoutDecision {
            action: ExpanderDependencyCloseoutAction::Wait,
            status: None,
            resolution: None,
            error_message: None,
        };
    }

    ExpanderDependencyCloseoutDecision {
        action: ExpanderDependencyCloseoutAction::Continue,
        status: None,
        resolution: None,
        error_message: None,
    }
}

pub fn materialized_expander_dependency_closeout_decision(
    dependency_decision: &AttemptDependencyDecision,
) -> ExpanderDependencyCloseoutDecision {
    expander_dependency_closeout_decision(dependency_decision)
}

fn normalized_node_ids(node_ids: &[String]) -> Vec<String> {
    node_ids
        .iter()
        .filter_map(|node_id| {
            let normalized = node_id.trim().to_string();
            if normalized.is_empty() {
                None
            } else {
                Some(normalized)
            }
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}
