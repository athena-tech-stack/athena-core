use super::*;

/// Authored policy. Resolution outcomes (cached/seeded/skipped) are never policies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionPolicy {
    Cache,
    Execute,
    Seed,
}

impl ResolutionPolicy {
    pub fn for_node(
        node: Option<&crate::workflow_model::executable::ExecutableNode>,
    ) -> Result<Self, String> {
        node.map(|node| node.policy.resolution_policy.mode)
            .ok_or_else(|| "missing materialized executable".into())
    }
}

#[derive(Debug, Default)]
pub struct ResolutionFacts<'a> {
    pub seed_pruned: bool,
    pub effective_cache_key: Option<&'a str>,
    pub required_output_names: &'a [String],
    /// None means the cache has not been read; Some([]) is a confirmed miss.
    pub available_output_names: Option<&'a [String]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolutionAction {
    Skip,
    ResolveSeed,
    AwaitInputs,
    LookupCache,
    ReuseCache,
    Execute,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolutionReason {
    SeedBoundary,
    ExplicitExecution,
    RuntimeInputs,
    CacheMiss,
    IncompleteCache,
}

impl ResolutionReason {
    pub fn message(self) -> &'static str {
        match self {
            Self::SeedBoundary => "dead code - upstream of seeded node",
            Self::ExplicitExecution => "forced execute",
            Self::RuntimeInputs => "cache identity depends on runtime values",
            Self::CacheMiss => "cache miss",
            Self::IncompleteCache => "cache incomplete for required outputs",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeResolutionPlan {
    pub action: ResolutionAction,
    pub reason: Option<ResolutionReason>,
    pub missing_required_output_names: Vec<String>,
}

impl NodeResolutionPlan {
    pub fn resolution(&self) -> Option<&'static str> {
        Some(match self.action {
            ResolutionAction::Skip => SKIPPED_RESOLUTION,
            ResolutionAction::ResolveSeed => SEEDED_RESOLUTION,
            ResolutionAction::AwaitInputs => "indeterminate",
            ResolutionAction::ReuseCache => CACHED_RESOLUTION,
            ResolutionAction::Execute => EXECUTED_RESOLUTION,
            ResolutionAction::LookupCache => return None,
        })
    }
}

/// Preview and execution feed this planner the facts they actually know.
/// Callers perform requested reads, then replan; only a resolved plan is applied.
pub fn plan_node_resolution(
    policy: ResolutionPolicy,
    facts: ResolutionFacts<'_>,
) -> NodeResolutionPlan {
    let mut missing_required_output_names = Vec::new();
    let (action, reason) = if facts.seed_pruned {
        (ResolutionAction::Skip, Some(ResolutionReason::SeedBoundary))
    } else if policy == ResolutionPolicy::Seed {
        (ResolutionAction::ResolveSeed, None)
    } else if policy == ResolutionPolicy::Execute {
        (
            ResolutionAction::Execute,
            Some(ResolutionReason::ExplicitExecution),
        )
    } else if facts
        .effective_cache_key
        .is_none_or(|key| key.trim().is_empty())
    {
        (
            ResolutionAction::AwaitInputs,
            Some(ResolutionReason::RuntimeInputs),
        )
    } else if let Some(available) = facts.available_output_names {
        let cache = crate::outputs::execution_output_cache_reuse_decision(
            facts.required_output_names,
            available,
        );
        missing_required_output_names = cache.missing_required_output_names;
        if cache.is_reusable {
            (ResolutionAction::ReuseCache, None)
        } else {
            (
                ResolutionAction::Execute,
                Some(if available.is_empty() {
                    ResolutionReason::CacheMiss
                } else {
                    ResolutionReason::IncompleteCache
                }),
            )
        }
    } else {
        (ResolutionAction::LookupCache, None)
    };
    NodeResolutionPlan {
        action,
        reason,
        missing_required_output_names,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow_model::{executable::ExecutableNode, executable_test_support as xt};
    use serde_json::json;

    #[test]
    fn unresolved_inputs_are_not_a_cache_miss() {
        let plan = plan_node_resolution(ResolutionPolicy::Cache, ResolutionFacts::default());
        assert_eq!(plan.action, ResolutionAction::AwaitInputs);
        assert_eq!(plan.resolution(), Some("indeterminate"));
        let plan = plan_node_resolution(
            ResolutionPolicy::Cache,
            ResolutionFacts {
                effective_cache_key: Some("exact-key"),
                ..Default::default()
            },
        );
        assert_eq!(plan.action, ResolutionAction::LookupCache);
        assert_eq!(plan.resolution(), None);
    }

    #[test]
    fn cache_reuse_requires_an_existing_complete_output_set() {
        let required = vec!["result".to_string(), "metrics".to_string()];
        for (available, action, reason, missing) in [
            (
                vec![],
                ResolutionAction::Execute,
                Some(ResolutionReason::CacheMiss),
                vec!["metrics", "result"],
            ),
            (
                vec!["result"],
                ResolutionAction::Execute,
                Some(ResolutionReason::IncompleteCache),
                vec!["metrics"],
            ),
            (
                vec!["result", "metrics", "extra"],
                ResolutionAction::ReuseCache,
                None,
                vec![],
            ),
        ] {
            let available = available
                .into_iter()
                .map(str::to_string)
                .collect::<Vec<_>>();
            let plan = plan_node_resolution(
                ResolutionPolicy::Cache,
                ResolutionFacts {
                    effective_cache_key: Some("exact-key"),
                    required_output_names: &required,
                    available_output_names: Some(&available),
                    ..Default::default()
                },
            );
            assert_eq!(plan.action, action);
            assert_eq!(plan.reason, reason);
            assert_eq!(plan.missing_required_output_names, missing);
        }
        let empty = plan_node_resolution(
            ResolutionPolicy::Cache,
            ResolutionFacts {
                effective_cache_key: Some("exact-key"),
                available_output_names: Some(&[]),
                ..Default::default()
            },
        );
        assert_eq!(empty.action, ResolutionAction::Execute);
    }

    #[test]
    fn explicit_execution_and_seed_policy_do_not_depend_on_cache_availability() {
        let available = vec!["result".to_string()];
        for outputs in [None, Some(available.as_slice())] {
            for (policy, action) in [
                (ResolutionPolicy::Execute, ResolutionAction::Execute),
                (ResolutionPolicy::Seed, ResolutionAction::ResolveSeed),
            ] {
                assert_eq!(
                    plan_node_resolution(
                        policy,
                        ResolutionFacts {
                            available_output_names: outputs,
                            ..Default::default()
                        }
                    )
                    .action,
                    action
                );
            }
        }
    }

    #[test]
    fn seed_boundaries_remove_unneeded_work_without_forcing_downstream_execution() {
        fn node(mode: &str, dependency: Option<&str>) -> ExecutableNode {
            let mut node = xt::leaf("node");
            node.policy = xt::policy(json!({"resolution_policy": {"mode": mode}}));
            if let Some(id) = dependency {
                node.input_exprs.insert(
                    "x".into(),
                    crate::workflow_model::ValueExpression::OutputReference {
                        node_id: id.into(),
                        output_name: "result".into(),
                    },
                );
            }
            node
        }
        let nodes = BTreeMap::from([
            ("a".into(), node("execute", None)),
            ("b".into(), node("seed", Some("a"))),
            ("c".into(), node("cache", Some("b"))),
        ]);
        let pruned = materialized_nodes_pruned_by_seeds(&nodes);
        let available = vec!["result".to_string()];
        let actions = nodes
            .iter()
            .map(|(id, node)| {
                plan_node_resolution(
                    ResolutionPolicy::for_node(Some(node)).unwrap(),
                    ResolutionFacts {
                        seed_pruned: pruned.contains(id),
                        effective_cache_key: Some("unchanged-seed-identity"),
                        required_output_names: &available,
                        available_output_names: Some(&available),
                    },
                )
                .action
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actions,
            [
                ResolutionAction::Skip,
                ResolutionAction::ResolveSeed,
                ResolutionAction::ReuseCache
            ]
        );
    }

    #[test]
    fn policy_is_canonical_and_does_not_accept_resolution_outcomes() {
        assert!(ResolutionPolicy::for_node(None).is_err());
        for mode in ["cached", "seeded", "skipped", "skip", "unexpected"] {
            let mut stored = xt::leaf("node").to_storage_json();
            stored["policy"]["resolution_policy"]["mode"] = json!(mode);
            assert!(ExecutableNode::from_storage_json(stored).is_err());
        }
    }
}
