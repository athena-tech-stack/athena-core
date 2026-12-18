//! Checks execution readiness for each compiled worker node. Preview also
//! reports missing bundles for nodes that use code-bundle transport.

use athena_core_control::launch_policy::CodeTransportMode;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control::{attempts::ResolutionPolicy, discovery_model::ExecutionBackend};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use serde_json::{json, Value};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReadinessIssue {
    pub code: &'static str,
    pub blocking: bool,
    pub node_id: String,
    pub file_path: Option<String>,
    pub message: String,
    pub hint: String,
}

impl ReadinessIssue {
    pub fn to_value(&self) -> Value {
        json!({
            "code": self.code,
            "blocking": self.blocking,
            "node_id": self.node_id,
            "file_path": self.file_path,
            "message": self.message,
            "hint": self.hint,
        })
    }
}

#[derive(Debug)]
pub enum RequireRunnableError {
    Store(StoreError),
    Blocked(Vec<ReadinessIssue>),
}

impl From<StoreError> for RequireRunnableError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

/// Enforce the canonical immutable-plan admission rule.
///
/// Explicit Start and the post-publication phase of Publish-and-Run call this
/// boundary before execution can start. Non-blocking artifact warnings
/// (`missing_image_version`, `missing_code_bundle`) are surfaced in
/// preview/planning while placement keeps those attempts `pending_placement`
/// with typed placement diagnostics (`missing_image`, `missing_code_bundle`)
/// uniformly across root blocks and dynamically expanded subblocks.
pub async fn require_runnable(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
) -> Result<(), RequireRunnableError> {
    let issues: Vec<ReadinessIssue> =
        collect_readiness_issues_inner(store, lab_id, compiled_plan, false)
            .await?
            .into_iter()
            .filter(|issue| issue.blocking)
            .collect();
    if issues.is_empty() {
        Ok(())
    } else {
        Err(RequireRunnableError::Blocked(issues))
    }
}

fn uses_container_backend(backends: &[ExecutionBackend]) -> bool {
    backends.iter().any(|backend| backend.is_container())
}

/// Collect the compile-known blockers plus DB-backed image
/// fingerprint/version and code-bundle resolution.
pub async fn collect_readiness_issues(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
) -> Result<Vec<ReadinessIssue>, StoreError> {
    collect_readiness_issues_inner(store, lab_id, compiled_plan, true).await
}

async fn collect_readiness_issues_inner(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    check_code_bundles: bool,
) -> Result<Vec<ReadinessIssue>, StoreError> {
    let mut checked_bundles: std::collections::BTreeMap<(String, String), bool> =
        std::collections::BTreeMap::new();
    let mut issues = Vec::new();
    for (node_id, executable) in &compiled_plan.execution {
        let Some(leaf) = executable.leaf() else {
            continue;
        };
        if executable.policy.resolution_policy.mode == ResolutionPolicy::Seed {
            continue;
        }
        let environment = &leaf.environment;
        let target = leaf.path_and_entrypoint().0;
        let issue_block_path = Some(leaf.path_and_entrypoint().0.to_string());
        let language = &leaf.language;
        if !athena_proto::block_worker::supports_language(language) {
            issues.push(ReadinessIssue {
                code: "block_worker_unavailable",
                blocking: true,
                node_id: node_id.clone(),
                file_path: issue_block_path.clone(),
                message: format!(
                    "No typed {language} BlockWorker runtime is available for block '{target}'."
                ),
                hint: format!(
                    "Add the {language} BlockWorker adapter before starting this workflow."
                ),
            });
        }
        if environment.executable.is_empty() {
            issues.push(ReadinessIssue {
                code: "missing_executable",
                blocking: true,
                node_id: node_id.clone(),
                file_path: issue_block_path.clone(),
                message: format!("No process executable resolved for block '{target}'."),
                hint: "Set BlockEnvironment.executable when the default ['python'] is not the \
                       intended runtime, then re-run discovery before starting execution."
                    .to_string(),
            });
        }
        let backends = executable
            .policy
            .effective_backends(node_id, &environment.backends)
            .map_err(|error| StoreError::Internal(error.to_string()))?;
        let container = uses_container_backend(&backends);
        let image = environment.image.as_deref().unwrap_or("");
        let has_image_spec = environment.image_spec.is_some();
        if container && image.is_empty() && !has_image_spec {
            issues.push(ReadinessIssue {
                code: "missing_image",
                blocking: true,
                node_id: node_id.clone(),
                file_path: issue_block_path.clone(),
                message: format!("No image configured for block '{target}'."),
                hint: "Set BlockEnvironment.image or image_spec for container execution."
                    .to_string(),
            });
        }
        // Fingerprinted image specs must resolve to a built version — the
        // exact claim-path resolution (hash + fingerprint mode + platform).
        if container && image.is_empty() && has_image_spec {
            let repo_url = &executable.code_ref.repo_url;
            let commit_sha = &executable.code_ref.commit_sha;
            let environment =
                athena_core_control::workflow_compile_native::project_environment(environment);
            match athena_core_control::image_specs::node_image_spec(&environment) {
                Ok(Some(spec)) => {
                    let spec_value = Value::Object(spec.clone());
                    let resolved = athena_core_control::image_specs::image_spec_fingerprint(
                        &spec_value,
                        commit_sha,
                    )
                    .and_then(|(mode, fingerprint)| {
                        athena_core_control::image_specs::image_spec_hash(&spec_value)
                            .map(|hash| (mode, fingerprint, hash))
                    });
                    match resolved {
                        Ok((mode, fingerprint, hash)) => {
                            let platform = spec
                                .get("platform")
                                .and_then(Value::as_str)
                                .expect("normalized image spec has a platform");
                            let version = athena_core_control_service::store::image_builds::find_image_version(
                                    store.pool(),
                                    lab_id,
                                    repo_url,
                                    &hash,
                                    &mode,
                                    &fingerprint,
                                    platform,
                                )
                                .await?;
                            if version.is_none() {
                                issues.push(ReadinessIssue {
                                    code: "missing_image_version",
                                    blocking: false,
                                    node_id: node_id.clone(),
                                    file_path: issue_block_path.clone(),
                                    message: format!(
                                        "No built image version matches the image spec for block '{target}'."
                                    ),
                                    hint: "Build the image for this spec (via athena_image_build); otherwise this container attempt will stay pending_placement with missing_image."
                                        .to_string(),
                                });
                            }
                        }
                        Err(_) => {
                            issues.push(ReadinessIssue {
                                code: "missing_image_fingerprint",
                                blocking: true,
                                node_id: node_id.clone(),
                                file_path: issue_block_path.clone(),
                                message: format!(
                                    "The image spec for block '{target}' cannot be fingerprinted."
                                ),
                                hint: "Fix the image spec before starting remote execution."
                                    .to_string(),
                            });
                        }
                    }
                }
                _ => {
                    issues.push(ReadinessIssue {
                        code: "missing_image_fingerprint",
                        blocking: true,
                        node_id: node_id.clone(),
                        file_path: issue_block_path.clone(),
                        message: format!(
                            "The image spec for block '{target}' cannot be interpreted."
                        ),
                        hint: "Fix the image spec before starting remote execution.".to_string(),
                    });
                }
            }
        }
        if check_code_bundles
            && container
            && executable.policy.code_transport.mode == CodeTransportMode::CodeBundle
        {
            let repo_url = &executable.code_ref.repo_url;
            let commit_sha = &executable.code_ref.commit_sha;
            let normalized_repo = athena_core_control::normalize_repo_identity(repo_url);
            let key = (normalized_repo.clone(), commit_sha.clone());
            let exists = if let Some(cached) = checked_bundles.get(&key) {
                *cached
            } else {
                let found =
                    athena_core_control_service::store::code_bundles::code_bundle_by_repo_commit(
                        store.pool(),
                        lab_id,
                        repo_url,
                        commit_sha,
                    )
                    .await?
                    .is_some();
                checked_bundles.insert(key, found);
                found
            };
            if !exists {
                issues.push(ReadinessIssue {
                    code: "missing_code_bundle",
                    blocking: false,
                    node_id: node_id.clone(),
                    file_path: issue_block_path.clone(),
                    message: format!(
                        "No code bundle is uploaded for '{normalized_repo}@{commit_sha}' required by block '{target}'."
                    ),
                    hint: "Upload this commit with athena_code_bundle. For the root commit, Publish or Publish-and-Run can also upload it with upload_code_bundle=true."
                        .to_string(),
                });
            }
        }
    }
    Ok(issues)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::workflow_model::{
        executable::{ExecutableExpander, ExecutableNode, ExecutableNodeKind},
        executable_test_support as xt,
    };
    use std::collections::BTreeMap;
    fn store() -> PgCoreControlStore {
        PgCoreControlStore::new(
            sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
                .unwrap(),
        )
    }
    fn plan(node: ExecutableNode) -> ExecutableWorkflow {
        xt::workflow(BTreeMap::from([(node.plan_node_id.clone(), node)]))
    }
    fn leaf_mut(
        node: &mut ExecutableNode,
    ) -> &mut athena_core_control::workflow_model::executable::ExecutableLeaf {
        let ExecutableNodeKind::Leaf(leaf) = &mut node.kind else {
            panic!("leaf")
        };
        leaf
    }
    #[test]
    fn worker_executable_covers_only_leaves() {
        assert!(xt::leaf("leaf").leaf().is_some());
        assert!(xt::expander(
            "map",
            ExecutableExpander::Map {
                collection: athena_core_control::workflow_model::ValueExpression::Literal(
                    athena_core_control::logical_value::LogicalValue::List(vec![])
                ),
                item_arg: "item".into(),
                body_ir: xt::empty_ir(),
                max_items: Some(1),
                min_success_ratio: None,
            }
        )
        .leaf()
        .is_none());
    }
    #[test]
    fn placement_backends_override_environment() {
        let mut node = xt::leaf("node");
        leaf_mut(&mut node).environment.backends =
            vec![ExecutionBackend::Docker, ExecutionBackend::Process];
        node.policy = xt::policy(json!({"placement":{"backends":["process"]}}));
        let backends = node
            .policy
            .effective_backends("node", &node.leaf().unwrap().environment.backends)
            .unwrap();
        assert_eq!(backends, [ExecutionBackend::Process]);
        assert!(!uses_container_backend(&backends));
    }
    #[tokio::test]
    async fn seeded_nodes_do_not_require_runtime_assets() {
        let mut node = xt::leaf("seeded");
        node.policy.resolution_policy.mode = ResolutionPolicy::Seed;
        leaf_mut(&mut node).environment.backends = vec![ExecutionBackend::Docker];
        let plan = plan(node);
        assert!(collect_readiness_issues(&store(), Uuid::nil(), &plan)
            .await
            .unwrap()
            .is_empty());
        require_runnable(&store(), Uuid::nil(), &plan)
            .await
            .expect("pre-resolved plan runnable");
    }
    #[test]
    fn retired_skip_policy_is_rejected_before_readiness() {
        let mut stored = xt::leaf("node").to_storage_json();
        stored["policy"]["resolution_policy"]["mode"] = json!("skip");
        assert!(ExecutableNode::from_storage_json(stored).is_err());
    }
    #[tokio::test]
    async fn missing_bundle_does_not_block_container_run_admission() {
        let mut node = xt::leaf("remote");
        let leaf = leaf_mut(&mut node);
        leaf.environment.backends = vec![ExecutionBackend::Kubernetes];
        leaf.environment.image = Some("registry.example/athena:test".into());
        require_runnable(&store(), Uuid::nil(), &plan(node))
            .await
            .expect("container admission leaves bundle availability to placement");
    }
    #[tokio::test]
    async fn missing_executable_and_image_detected() {
        let mut node = xt::leaf("invalid");
        let leaf = leaf_mut(&mut node);
        leaf.environment.executable.clear();
        leaf.environment.backends = vec![ExecutionBackend::Docker];
        assert!(
            node.validate().is_err(),
            "invalid executable cannot pass storage admission"
        );
        let issues = collect_readiness_issues_inner(&store(), Uuid::nil(), &plan(node), false)
            .await
            .unwrap();
        assert_eq!(
            issues.iter().map(|issue| issue.code).collect::<Vec<_>>(),
            ["missing_executable", "missing_image"]
        );
    }
    #[tokio::test]
    async fn discovered_language_without_a_worker_is_visible_but_not_runnable() {
        let mut node = xt::leaf("unsupported");
        leaf_mut(&mut node).language = "other".into();
        let issues = collect_readiness_issues(&store(), Uuid::nil(), &plan(node))
            .await
            .unwrap();
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].code, "block_worker_unavailable");
        assert!(issues[0].message.contains("other"));
    }
}
