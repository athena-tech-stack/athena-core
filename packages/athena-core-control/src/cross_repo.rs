//! Cross-repo code-selector plumbing shared by the root compiler and the
//! fragment materializer (`workflow_code_resolution_service` parity, split
//! pure/impure): the pure side here defines the resolution table shape and
//! the selector collection/keying, while the service layer resolves each
//! selector against published snapshots and hands the table back in.

use std::collections::BTreeMap;

use crate::discovery_model::NativeDiscoverySnapshot;
use crate::workflow_model::{WorkflowIr, WorkflowNode, WorkflowNodeKind};

/// One complete authored code selector. Selectors are intentionally explicit:
/// the repository and revision selector are always present, and revision
/// selection is an exclusive branch-or-commit choice.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "selection", rename_all = "snake_case")]
pub enum ExplicitCodeSelector {
    Branch {
        repo_url: String,
        branch_name: String,
    },
    Commit {
        repo_url: String,
        commit_sha: String,
    },
}

impl ExplicitCodeSelector {
    pub fn repo_url(&self) -> &str {
        match self {
            Self::Branch { repo_url, .. } | Self::Commit { repo_url, .. } => repo_url,
        }
    }

    /// Stable in-memory resolution-table key. The delimiter cannot be
    /// introduced by trimming and avoids ambiguous concatenation.
    pub fn lookup_key(&self) -> String {
        match self {
            Self::Branch {
                repo_url,
                branch_name,
            } => format!("{repo_url}\u{1}branch\u{1}{branch_name}"),
            Self::Commit {
                repo_url,
                commit_sha,
            } => format!("{repo_url}\u{1}commit\u{1}{commit_sha}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CodeRef {
    pub repo_url: String,
    pub commit_sha: String,
}

impl CodeRef {
    pub fn try_new(
        repo_url: impl Into<String>,
        commit_sha: impl Into<String>,
    ) -> Result<Self, String> {
        let repo_url = crate::normalize_repo_identity(&repo_url.into());
        if repo_url.is_empty() {
            return Err("code ref repo_url must not be empty".to_string());
        }
        let commit_sha = canonical_selector_text(commit_sha.into(), "code ref commit_sha")?;
        Ok(Self {
            repo_url,
            commit_sha,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NativeCrossRepoResolution {
    pub code_ref: CodeRef,
    pub discovery_snapshot: NativeDiscoverySnapshot,
}

pub fn explicit_code_selector_key(selector: &ExplicitCodeSelector) -> String {
    selector.lookup_key()
}

/// Collect selectors from the native Workflow IR without decoding node-kind
/// discriminators. The first authored occurrence provides the diagnostic node
/// id; identical selectors resolve once.
pub fn collect_native_code_selectors(
    nodes: &[WorkflowNode],
    recurse_nested: bool,
) -> BTreeMap<String, (ExplicitCodeSelector, String)> {
    let mut selectors = BTreeMap::new();
    collect_native_into(nodes, recurse_nested, &mut selectors);
    selectors
}

fn collect_native_into(
    nodes: &[WorkflowNode],
    recurse_nested: bool,
    selectors: &mut BTreeMap<String, (ExplicitCodeSelector, String)>,
) {
    for node in nodes {
        if let WorkflowNodeKind::Call(call) = &node.kind {
            if let Some(selector) = &call.code_selector {
                selectors
                    .entry(selector.lookup_key())
                    .or_insert_with(|| (selector.clone(), node.id.clone()));
            }
        }
        if !recurse_nested {
            continue;
        }
        match &node.kind {
            WorkflowNodeKind::Branch(branch) => {
                collect_native_ir(&branch.then_ir, selectors);
                if let Some(else_ir) = &branch.else_ir {
                    collect_native_ir(else_ir, selectors);
                }
            }
            WorkflowNodeKind::Map(map) => collect_native_ir(&map.body_ir, selectors),
            WorkflowNodeKind::Loop(loop_node) => collect_native_ir(&loop_node.body_ir, selectors),
            WorkflowNodeKind::Call(_) => {}
        }
    }
}

fn collect_native_ir(
    ir: &WorkflowIr,
    selectors: &mut BTreeMap<String, (ExplicitCodeSelector, String)>,
) {
    collect_native_into(&ir.nodes, true, selectors);
}

fn canonical_selector_text(value: String, scope: &str) -> Result<String, String> {
    let value = value.trim();
    if value.is_empty() {
        return Err(format!("{scope} must be a nonempty string"));
    }
    Ok(value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        logical_value::LogicalValue,
        workflow_model::{BranchNode, CallNode, CallSource, ValueExpression, WorkflowNodeKind},
    };

    fn selected_call(id: &str, repo_url: &str) -> WorkflowNode {
        WorkflowNode {
            id: id.to_string(),
            label: id.to_string(),
            inputs: Vec::new(),
            kind: WorkflowNodeKind::Call(CallNode {
                source: CallSource::Block("blocks/example.py:run".to_string()),
                code_selector: Some(ExplicitCodeSelector::Commit {
                    repo_url: repo_url.to_string(),
                    commit_sha: "a".repeat(40),
                }),
                allow_failure: false,
            }),
        }
    }

    #[test]
    fn parent_fragment_selector_collection_excludes_nested_future_bodies() {
        let root = selected_call("root", "https://example.com/root.git");
        let nested = selected_call("unused", "https://example.com/unpublished.git");
        let branch = WorkflowNode {
            id: "choice".to_string(),
            label: "Choice".to_string(),
            inputs: Vec::new(),
            kind: WorkflowNodeKind::Branch(BranchNode {
                condition: ValueExpression::Literal(LogicalValue::Bool(false)),
                then_ir: WorkflowIr {
                    nodes: vec![nested],
                    outputs: Vec::new(),
                },
                else_ir: None,
            }),
        };

        let current = collect_native_code_selectors(&[root.clone(), branch.clone()], false);
        assert_eq!(current.len(), 1);
        assert_eq!(current.values().next().unwrap().1, "root");

        let recursive = collect_native_code_selectors(&[root, branch], true);
        assert_eq!(recursive.len(), 2);
    }
}
