use super::*;
use crate::run_api::launch::{
    compiler::RunLaunchCompileError, preparation::RunLaunchPreview,
    source_resolution::preview_node_order, ResolvedSource, SourcePinning,
};
use athena_core_control::workflow_model::executable::{ExecutableNode, ExecutableWorkflow};
use athena_core_control::{
    discovery_model::NativeDiscoverySnapshot, plan_node_resolution, ResolutionAction,
    ResolutionFacts, ResolutionPolicy,
};
use serde_json::Map;
use std::collections::BTreeSet;

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct BrowserRunPreviewResponse {
    execution_plan_preview: BrowserExecutionPlanPreview,
    nodes: Vec<Value>,
    readiness: BrowserRunReadiness,
    pinning: Value,
    compile_source: Value,
    preparation: Value,
    warnings: Vec<String>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct BrowserExecutionPlanPreview {
    #[schemars(with = "Value")]
    payload: ExecutableWorkflow,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct BrowserRunReadiness {
    issues: Vec<Value>,
}

impl SourcePinning {
    pub(crate) fn to_value(&self) -> Value {
        match self {
            Self::Pinned => json!({
                "create_allowed": true,
                "reason_code": "pinned",
                "message": Value::Null,
            }),
            Self::Blocked { reason, message } => json!({
                "create_allowed": false,
                "reason_code": reason.as_str(),
                "message": message,
            }),
        }
    }
}
impl ResolvedSource {
    pub(super) fn compile_source_projection(&self) -> Value {
        match self.source_kind() {
            "attachment" => json!({
                "kind": self.compile_source_kind,
                "source_id": self.source_id,
                "repo_url": self.repo_url(),
                "commit_sha": self.revision_sha(),
                "source_kind": "attachment",
                "branch_name": self.launch_source.branch_name(),
                "availability": self.availability,
                "workspace_id": self.launch_source.workspace_id(),
                "attachment_id": self.launch_source.attachment_id(),
            }),
            _ => json!({
                "kind": "published_snapshot",
                "repo_url": self.repo_url(),
                "commit_sha": self.revision_sha(),
                "source_kind": "published_ref",
                "branch_name": self.launch_source.branch_name(),
                "availability": self.availability,
            }),
        }
    }

    pub(super) fn preparation_projection(&self) -> Value {
        let create_allowed = self.pinning.create_allowed();
        let requires_publish = self.pinning.requires_publish();
        let blocked_reason = if create_allowed || requires_publish {
            None
        } else {
            self.pinning
                .message()
                .map(str::trim)
                .filter(|message| !message.is_empty())
                .map(str::to_string)
                .or_else(|| Some("Run source is not pinnable right now.".to_string()))
        };
        let source_ref = self
            .launch_source
            .attachment_id()
            .map(|id| id.to_string())
            .unwrap_or_else(|| self.repo_url().to_string());
        let repo_rows = if self.repo_url().is_empty() || self.revision_sha().is_empty() {
            Vec::new()
        } else {
            vec![json!({
                "key": format!("{}:{}:{}", self.source_kind(), source_ref, self.revision_sha()),
                "repo_url": self.repo_url(),
                "branch_name": self.launch_source.branch_name().unwrap_or_default(),
                "commit_sha": self.revision_sha(),
                "is_dirty": self.launch_source.is_dirty(),
            })]
        };
        if requires_publish {
            let attachment = self.source_kind() == "attachment";
            return json!({
                "requires_publish": true,
                "blocked_reason": Value::Null,
                "action_label": "Publish and Run",
                "description": if attachment {
                    "Publish the latest session changes before starting the run."
                } else {
                    "Publish the latest attachment changes before starting the run."
                },
                "tooltip": if attachment {
                    "Publish session changes before running"
                } else {
                    "Publish attachment changes before running"
                },
                "repo_rows": repo_rows,
            });
        }
        if let Some(blocked_reason) = blocked_reason {
            return json!({
                "requires_publish": false,
                "blocked_reason": blocked_reason,
                "action_label": "Run",
                "description": blocked_reason,
                "tooltip": "Run unavailable",
                "repo_rows": repo_rows,
            });
        }
        json!({
            "requires_publish": false,
            "blocked_reason": Value::Null,
            "action_label": "Run",
            "description": "Review the run requirements before starting the run.",
            "tooltip": "Run pipeline",
            "repo_rows": repo_rows,
        })
    }
}
pub(crate) async fn preview_nodes(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    payload: &ExecutableWorkflow,
) -> Result<Vec<Value>, ApplicationError> {
    let workflow_spec = &payload.workflow_spec;
    let nodes = &payload.execution;
    let dependencies: BTreeMap<String, Vec<String>> = nodes
        .iter()
        .map(|(node_id, node)| {
            (
                node_id.clone(),
                athena_core_control::materialized_dependency_node_ids(Some(node), None),
            )
        })
        .collect();
    let order = preview_node_order(&workflow_spec, &nodes, &dependencies);
    let skippable = athena_core_control::materialized_nodes_pruned_by_seeds(&nodes);

    let attempt_states: Vec<athena_core_control::MaterializedRequiredOutputAttemptState> = nodes
        .values()
        .cloned()
        .map(
            |materialized_node| athena_core_control::MaterializedRequiredOutputAttemptState {
                materialized_node: Some(materialized_node),
                expansion_state: None,
            },
        )
        .collect();
    // Missing means unresolved; Some(None) means the node is known to have no
    // cache identity (for example, a skipped attempt); Some(Some(key)) is a
    // fully known runtime identity.
    let mut cache_keys = BTreeMap::<String, Option<String>>::new();
    let mut decisions = Vec::with_capacity(order.len());
    for node_id in order {
        let node = &nodes[&node_id];
        let policy = ResolutionPolicy::for_node(Some(node)).map_err(|message| {
            ApplicationError::known(
                athena_core_control::FailureKind::InvalidArgument,
                "invalid_launch",
                message,
            )
        })?;
        let initial = plan_node_resolution(
            policy,
            ResolutionFacts {
                seed_pruned: skippable.contains(&node_id),
                ..Default::default()
            },
        );
        if initial.action == ResolutionAction::Skip {
            decisions.push(json!({
                "node_id": node_id,
                "resolution": initial.resolution(),
                "reason": initial.reason.map(|reason| reason.message()),
            }));
            cache_keys.insert(node_id, None);
            continue;
        }
        let required_outputs = athena_core_control::materialized_required_output_names(
            &node_id,
            &workflow_spec.ir.outputs,
            &attempt_states,
        );
        let resolution = &node.policy.resolution_policy;
        if initial.action == ResolutionAction::ResolveSeed {
            let code_ref = &node.code_ref;
            let effective_cache_key = crate::run_engine::preview_seed_effective_cache_key(
                store,
                lab_id,
                &node_id,
                code_ref,
                &resolution,
                &required_outputs,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?
            .map_err(|message| {
                ApplicationError::known(
                    athena_core_control::FailureKind::InvalidArgument,
                    "invalid_launch",
                    message,
                )
            })?;
            let mut source = serde_json::to_value(resolution)
                .expect("policy serializes")
                .as_object()
                .cloned()
                .expect("policy object");
            source.insert(
                "effective_cache_key".to_string(),
                Value::String(effective_cache_key.clone()),
            );
            decisions.push(json!({
                "node_id": node_id,
                "resolution": "seeded",
                "source": source,
            }));
            cache_keys.insert(node_id, Some(effective_cache_key));
            continue;
        }

        let worker_inputs = crate::run_engine::preview_resolution_inputs(store, payload, node)
            .await
            .map_err(|error| match error {
                crate::run_engine::RunEngineError::Store(error) => {
                    ApplicationError::known_from_store_error(error)
                }
                crate::run_engine::RunEngineError::Validation(message) => ApplicationError::known(
                    athena_core_control::FailureKind::InvalidArgument,
                    "invalid_launch",
                    message,
                ),
                crate::run_engine::RunEngineError::TransientStorageOperation(message) => {
                    ApplicationError::known(
                        athena_core_control::FailureKind::Unavailable,
                        "unavailable",
                        message,
                    )
                }
            })?
            .map_err(|message| {
                ApplicationError::known(
                    athena_core_control::FailureKind::InvalidArgument,
                    "invalid_launch",
                    message,
                )
            })?;
        let effective_cache_key = preview_effective_cache_key(
            node,
            worker_inputs.as_ref(),
            dependencies.get(&node_id).map(Vec::as_slice).unwrap_or(&[]),
            &cache_keys,
        )
        .map_err(RunLaunchCompileError::internal)?;
        let facts = ResolutionFacts {
            effective_cache_key: effective_cache_key.as_deref(),
            required_output_names: &required_outputs,
            ..Default::default()
        };
        let mut plan = plan_node_resolution(policy, facts);
        let cached_outputs = if plan.action == ResolutionAction::LookupCache {
            store
                .list_latest_reusable_execution_outputs_by_output_name(
                    lab_id,
                    effective_cache_key
                        .as_deref()
                        .expect("lookup plan has a cache identity"),
                )
                .await
                .map_err(ApplicationError::known_from_store_error)?
        } else {
            Vec::new()
        };
        if plan.action == ResolutionAction::LookupCache {
            let available = cached_outputs
                .iter()
                .map(|output| output.output_name.clone())
                .collect::<Vec<_>>();
            plan = plan_node_resolution(
                policy,
                ResolutionFacts {
                    effective_cache_key: effective_cache_key.as_deref(),
                    required_output_names: &required_outputs,
                    available_output_names: Some(&available),
                    ..Default::default()
                },
            );
        }
        let mut step = json!({
            "node_id": node_id,
            "resolution": plan.resolution().expect("preview fulfilled the requested cache read"),
        });
        if let Some(reason) = plan.reason {
            step["reason"] = json!(reason.message());
        }
        if let Some(key) = effective_cache_key {
            let mut source = json!({"effective_cache_key": key});
            if plan.action == ResolutionAction::ReuseCache {
                source["execution_output_id"] = json!(cached_outputs[0].execution_output_id);
            }
            if !plan.missing_required_output_names.is_empty() {
                source["missing_outputs"] = json!(plan.missing_required_output_names);
            }
            step["source"] = source;
            cache_keys.insert(node_id, Some(key));
        }
        decisions.push(step);
    }
    Ok(decisions)
}

pub(crate) fn preview_effective_cache_key(
    materialized_node: &ExecutableNode,
    worker_inputs: Option<&Map<String, Value>>,
    dependency_node_ids: &[String],
    cache_keys: &BTreeMap<String, Option<String>>,
) -> Result<Option<String>, String> {
    let Some(worker_inputs) = worker_inputs else {
        return Ok(None);
    };
    let Some(dependency_attempts) = dependency_node_ids
        .iter()
        .map(|dependency_node_id| {
            Some(athena_core_control::EffectiveCacheDependencyAttemptState {
                node_id: dependency_node_id.clone(),
                effective_cache_key: cache_keys.get(dependency_node_id)?.clone(),
            })
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let worker_inputs = Value::Object(worker_inputs.clone());
    athena_core_control::materialized_effective_cache_key(
        materialized_node,
        Some(&worker_inputs),
        dependency_node_ids,
        &dependency_attempts,
        &[],
    )
    .map(Some)
}

fn preview_discovery_warnings(
    discovery: &NativeDiscoverySnapshot,
    payload: &ExecutableWorkflow,
) -> Vec<String> {
    let mut warnings = Vec::new();
    let mut error_files = BTreeSet::new();
    for error in &discovery.issues {
        let message = &error.message;
        if let Some(file) = error.file.as_deref() {
            error_files.insert(file.to_string());
            let function_suffix = if error.functions.is_empty() {
                String::new()
            } else {
                format!(": {}", error.functions.join(", "))
            };
            warnings.push(format!("{file}{function_suffix} - {message}"));
        } else {
            let stage = match error.stage {
                athena_core_control::discovery_model::DiscoveryIssueStage::Scanner => "scanner",
                athena_core_control::discovery_model::DiscoveryIssueStage::Config => "config",
                athena_core_control::discovery_model::DiscoveryIssueStage::AthenaYaml => {
                    "athena_yaml"
                }
            };
            warnings.push(format!("[{stage}] {message}"));
        }
    }
    if !error_files.is_empty() {
        for (node_id, executable) in &payload.execution {
            let Some(leaf) = executable.leaf() else {
                continue;
            };
            let file_path = leaf.path_and_entrypoint().0;
            if error_files.contains(file_path) {
                warnings.push(format!(
                    "Node '{node_id}' references block in file '{file_path}' which has scan errors"
                ));
            }
        }
    }
    for inspector in &discovery.inspectors {
        if inspector.build_status
            == Some(athena_core_control::discovery_model::InspectorBuildStatus::Failed)
        {
            let name = &inspector.name;
            let error = inspector.build_error.as_deref().unwrap_or("unknown error");
            warnings.push(format!("Inspector '{name}' has a failed build: {error}"));
        }
    }
    let known_blocks: BTreeSet<String> = discovery
        .registry
        .blocks
        .iter()
        .map(|block| block.block_key.clone())
        .collect();
    if !known_blocks.is_empty() {
        for (node_id, executable) in &payload.execution {
            if executable.code_ref != payload.root_code_ref {
                continue;
            }
            let Some(leaf) = executable.leaf() else {
                continue;
            };
            let block_key = &leaf.block_key;
            if !known_blocks.contains(block_key) {
                warnings.push(format!(
                    "Node '{node_id}': block '{block_key}' not found in discovery. Known blocks: {:?}",
                    known_blocks
                ));
            }
        }
    }
    warnings
}

pub(super) async fn project_preview(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    preview: RunLaunchPreview,
) -> Result<BrowserRunPreviewResponse, ApplicationError> {
    let RunLaunchPreview {
        source,
        payload,
        issues,
        mut warnings,
    } = preview;
    let nodes = preview_nodes(store, lab_id, &payload).await?;
    warnings.extend(preview_discovery_warnings(&source.payload, &payload));
    Ok(BrowserRunPreviewResponse {
        execution_plan_preview: BrowserExecutionPlanPreview { payload },
        nodes,
        readiness: BrowserRunReadiness {
            issues: issues
                .iter()
                .map(launch::readiness::ReadinessIssue::to_value)
                .collect(),
        },
        pinning: source.pinning.to_value(),
        compile_source: source.compile_source_projection(),
        preparation: source.preparation_projection(),
        warnings,
    })
}
