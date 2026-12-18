//! Durable exact-code ancestry for workflow and block-produced expansion.
//!
//! Expansion ancestry is execution state, not authored workflow IR. Every
//! expander persists the exact graph-producing resources that enclose it so a
//! later materialization can reject exact recursion without resolving a branch again.

use crate::cross_repo::CodeRef;
use crate::workflow_model::executable::{ExecutableExpander, ExecutableNode, ExecutableNodeKind};
use serde::{Deserialize, Serialize};

/// Validate the typed executable's exact source and target ancestry. Storage
/// decode and attempt admission share this check; no caller infers roles from JSON.
pub fn validate_executable_ancestry(node: &ExecutableNode, scope: &str) -> Result<(), String> {
    let ancestry = &node.expansion_ancestry;
    if ancestry.is_empty() {
        return Err(format!("{scope} has empty expansion_ancestry"));
    }
    let mut identities = std::collections::HashSet::with_capacity(ancestry.len());
    for identity in ancestry {
        if !identities.insert(identity) {
            return Err(format!(
                "{scope} has duplicate expansion_ancestry identity {}",
                identity.display()
            ));
        }
        let canonical =
            crate::cross_repo::CodeRef::try_new(&identity.repo_url, &identity.commit_sha)?;
        if canonical.repo_url != identity.repo_url || canonical.commit_sha != identity.commit_sha {
            return Err(format!("{scope} has non-canonical expansion_ancestry"));
        }
        crate::workflow_model::validate_discovery_key(
            &identity.resource_key,
            "expansion identity resource_key",
        )?;
    }
    let last = ancestry.last().expect("nonempty ancestry");
    if last.repo_url != node.code_ref.repo_url || last.commit_sha != node.code_ref.commit_sha {
        return Err(format!(
            "{scope} expansion_ancestry does not end at its materialized code_ref"
        ));
    }
    let target = match &node.kind {
        ExecutableNodeKind::Leaf(leaf) => {
            Some((ExpansionIdentityKind::Block, leaf.block_key.clone()))
        }
        ExecutableNodeKind::Expander(ExecutableExpander::Call { workflow_key }) => {
            Some((ExpansionIdentityKind::Workflow, workflow_key.clone()))
        }
        ExecutableNodeKind::Expander(_) => None,
    };
    if let Some((kind, resource_key)) = target {
        if last.kind != kind || last.resource_key != resource_key {
            return Err(format!(
                "{scope} expansion_ancestry does not end at its materialized target"
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpansionIdentityKind {
    Workflow,
    Block,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpansionIdentity {
    pub kind: ExpansionIdentityKind,
    pub repo_url: String,
    pub commit_sha: String,
    pub resource_key: String,
}

impl ExpansionIdentity {
    pub fn workflow(code_ref: &CodeRef, workflow_key: &str) -> Result<Self, String> {
        Self::from_code_ref(ExpansionIdentityKind::Workflow, code_ref, workflow_key)
    }

    pub fn block(code_ref: &CodeRef, block_key: &str) -> Result<Self, String> {
        Self::from_code_ref(ExpansionIdentityKind::Block, code_ref, block_key)
    }

    fn from_code_ref(
        kind: ExpansionIdentityKind,
        code_ref: &CodeRef,
        resource_key: &str,
    ) -> Result<Self, String> {
        let code_ref = CodeRef::try_new(&code_ref.repo_url, &code_ref.commit_sha)?;
        let repo_url = code_ref.repo_url;
        let commit_sha = code_ref.commit_sha;
        crate::workflow_model::validate_discovery_key(
            resource_key,
            "expansion identity resource_key",
        )?;
        Ok(Self {
            kind,
            repo_url,
            commit_sha,
            resource_key: resource_key.to_string(),
        })
    }

    fn display(&self) -> String {
        let kind = match self.kind {
            ExpansionIdentityKind::Workflow => "workflow",
            ExpansionIdentityKind::Block => "block",
        };
        format!(
            "{kind} '{}' at {}@{}",
            self.resource_key, self.repo_url, self.commit_sha
        )
    }
}

/// Start one run's exact ancestry at its selected root workflow.
pub fn root_expansion_ancestry(
    code_ref: &CodeRef,
    workflow_key: &str,
) -> Result<Vec<ExpansionIdentity>, String> {
    Ok(vec![ExpansionIdentity::workflow(code_ref, workflow_key)?])
}

/// Append an exact graph-producing target, rejecting exact recursion.
pub fn append_expansion_identity(
    ancestry: &[ExpansionIdentity],
    target: ExpansionIdentity,
    scope: &str,
) -> Result<Vec<ExpansionIdentity>, String> {
    if ancestry.is_empty() {
        return Err(format!("{scope} is missing expansion ancestry"));
    }
    if ancestry.contains(&target) {
        let mut path = ancestry
            .iter()
            .map(ExpansionIdentity::display)
            .collect::<Vec<_>>();
        path.push(target.display());
        return Err(format!(
            "{scope} creates an exact graph-call cycle: {}",
            path.join(" -> ")
        ));
    }
    let mut next = ancestry.to_vec();
    next.push(target);
    Ok(next)
}

/// Append one exact block target to a containing expansion ancestry.
///
/// This is the shared construction path for authored block calls, generated
/// fragments, and same-run runtime calls.
pub fn append_block_expansion_ancestry(
    containing_ancestry: &[ExpansionIdentity],
    code_ref: &CodeRef,
    block_key: &str,
    scope: &str,
) -> Result<Vec<ExpansionIdentity>, String> {
    let target = ExpansionIdentity::block(code_ref, block_key)
        .map_err(|error| format!("{scope} has invalid block target: {error}"))?;
    append_expansion_identity(containing_ancestry, target, scope)
}

/// Read the validated exact-code ancestry.
pub fn materialized_expansion_ancestry(
    node: &ExecutableNode,
    scope: &str,
) -> Result<Vec<ExpansionIdentity>, String> {
    validate_executable_ancestry(node, scope)?;
    Ok(node.expansion_ancestry.clone())
}

pub use validate_executable_ancestry as validate_materialized_attempt_ancestry;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow_model::executable_test_support as xt;
    use serde_json::json;

    fn code_ref(repo: &str, commit: &str) -> CodeRef {
        CodeRef::try_new(repo, commit).unwrap()
    }

    #[test]
    fn exact_cycle_identity_includes_kind_repo_commit_and_resource_key() {
        let root = root_expansion_ancestry(
            &code_ref("https://example.com/org/repo.git", "a"),
            "workflows/main.py:wf",
        )
        .unwrap();
        let other_commit = ExpansionIdentity::workflow(
            &code_ref("example.com/org/repo", "b"),
            "workflows/main.py:wf",
        )
        .unwrap();
        let with_other_commit =
            append_expansion_identity(&root, other_commit, "node 'child'").unwrap();
        let block_same_key = ExpansionIdentity::block(
            &code_ref("example.com/org/repo", "a"),
            "workflows/main.py:wf",
        )
        .unwrap();
        assert!(
            append_expansion_identity(&with_other_commit, block_same_key, "node 'generator'")
                .is_ok()
        );

        let exact_root = ExpansionIdentity::workflow(
            &code_ref("example.com/org/repo", "a"),
            "workflows/main.py:wf",
        )
        .unwrap();
        let error =
            append_expansion_identity(&with_other_commit, exact_root, "node 'cycle'").unwrap_err();
        assert!(error.contains("exact graph-call cycle"));
        assert!(error.contains("example.com/org/repo@a"));
    }

    #[test]
    fn graph_call_ancestry_has_no_platform_depth_limit() {
        let mut ancestry =
            root_expansion_ancestry(&code_ref("example.com/a", "0"), "flows/root.py:root").unwrap();
        for index in 1..512 {
            let identity = ExpansionIdentity::workflow(
                &code_ref("example.com/a", &format!("{index:040x}")),
                "flows/child.py:child",
            )
            .unwrap();
            ancestry = append_expansion_identity(&ancestry, identity, "child").unwrap();
        }
        assert_eq!(ancestry.len(), 512);
        let repeated = ancestry[0].clone();
        assert!(append_expansion_identity(&ancestry, repeated, "cycle")
            .unwrap_err()
            .contains("exact graph-call cycle"));
    }

    #[test]
    fn persisted_ancestry_rejects_missing_empty_unknown_and_noncanonical_state() {
        let node = xt::leaf("node");
        let mut missing = node.to_storage_json();
        missing
            .as_object_mut()
            .unwrap()
            .remove("expansion_ancestry");
        assert!(ExecutableNode::from_storage_json(missing).is_err());
        let mut empty = node.to_storage_json();
        empty["expansion_ancestry"] = json!([]);
        assert!(ExecutableNode::from_storage_json(empty).is_err());
        let mut unknown = node.to_storage_json();
        unknown["expansion_ancestry"][0]["branch_name"] = json!("main");
        assert!(ExecutableNode::from_storage_json(unknown).is_err());
        let mut noncanonical = node.to_storage_json();
        noncanonical["expansion_ancestry"][0]["repo_url"] = json!("https://example.com/repo.git");
        assert!(ExecutableNode::from_storage_json(noncanonical).is_err());
        let mut duplicate = node;
        duplicate
            .expansion_ancestry
            .push(duplicate.expansion_ancestry[0].clone());
        assert!(ExecutableNode::from_storage_json(duplicate.to_storage_json()).is_err());
    }

    #[test]
    fn persisted_ancestry_is_bound_to_the_materialized_expander() {
        let workflow_call = {
            let mut node = xt::expander(
                "node",
                ExecutableExpander::Call {
                    workflow_key: "workflows/child.py:child".to_string(),
                },
            );
            node.code_ref = serde_json::from_value(
                serde_json::json!({"repo_url": "example.com/child", "commit_sha": "2"}),
            )
            .unwrap();
            for ancestor in &mut node.expansion_ancestry {
                ancestor.repo_url = node.code_ref.repo_url.clone();
                ancestor.commit_sha = node.code_ref.commit_sha.clone();
            }
            node.expansion_ancestry = serde_json::from_value(serde_json::json!([{
                "kind": "workflow",
                "repo_url": "example.com/root",
                "commit_sha": "1",
                "resource_key": "workflows/root.py:root",
            }, {
                "kind": "workflow",
                "repo_url": "example.com/child",
                "commit_sha": "2",
                "resource_key": "workflows/child.py:child",
            }]))
            .unwrap();
            node
        };
        assert!(materialized_expansion_ancestry(&workflow_call, "child").is_ok());
        let mut wrong_target = workflow_call.clone();
        wrong_target.kind = ExecutableNodeKind::Expander(ExecutableExpander::Call {
            workflow_key: "workflows/other.py:other".into(),
        });
        assert!(materialized_expansion_ancestry(&wrong_target, "child").is_err());

        let mut wrong_code_ref = workflow_call;
        wrong_code_ref.code_ref.commit_sha = "moved".into();
        assert!(materialized_expansion_ancestry(&wrong_code_ref, "child").is_err());
    }

    #[test]
    fn persisted_attempt_roles_have_one_ancestry_contract() {
        validate_materialized_attempt_ancestry(
            &{
                let mut node = xt::leaf("node");
                node.code_ref = serde_json::from_value(
                    serde_json::json!({"repo_url": "example.com/root", "commit_sha": "1"}),
                )
                .unwrap();
                if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                    leaf.block_key = "blocks/step.py:step".to_string();
                }
                for ancestor in &mut node.expansion_ancestry {
                    ancestor.repo_url = node.code_ref.repo_url.clone();
                    ancestor.commit_sha = node.code_ref.commit_sha.clone();
                }
                node.expansion_ancestry.last_mut().unwrap().resource_key =
                    node.leaf().unwrap().block_key.clone();
                node.expansion_ancestry = serde_json::from_value(serde_json::json!([{
                    "kind": "workflow",
                    "repo_url": "example.com/root",
                    "commit_sha": "1",
                    "resource_key": "workflows/root.py:root",
                }, {
                    "kind": "block",
                    "repo_url": "example.com/root",
                    "commit_sha": "1",
                    "resource_key": "blocks/step.py:step",
                }]))
                .unwrap();
                node
            },
            "leaf",
        )
        .expect("leaf");
        validate_materialized_attempt_ancestry(
            &{
                let mut node = xt::expander(
                    "node",
                    ExecutableExpander::Branch {
                        condition: crate::workflow_model::ValueExpression::Literal(
                            crate::logical_value::LogicalValue::Bool(true),
                        ),
                        then_ir: xt::empty_ir(),
                        else_ir: None,
                    },
                );
                node.code_ref = serde_json::from_value(
                    serde_json::json!({"repo_url": "example.com/root", "commit_sha": "1"}),
                )
                .unwrap();
                for ancestor in &mut node.expansion_ancestry {
                    ancestor.repo_url = node.code_ref.repo_url.clone();
                    ancestor.commit_sha = node.code_ref.commit_sha.clone();
                }
                node.expansion_ancestry = serde_json::from_value(serde_json::json!([{
                    "kind": "workflow",
                    "repo_url": "example.com/root",
                    "commit_sha": "1",
                    "resource_key": "workflows/root.py:root",
                }]))
                .unwrap();
                node
            },
            "branch",
        )
        .expect("expander");
    }
}
