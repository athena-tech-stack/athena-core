//! Durable same-Run child-call materialization and closeout.
//!
//! A runtime call is a non-executable ledger entry owned by a running parent
//! attempt. The engine materializes exactly one executable root beneath it:
//!
//! * a block target becomes that block's leaf attempt directly;
//! * a workflow target becomes the canonical static-call expander, which then
//!   materializes the exact workflow fragment through the ordinary expander
//!   path (including the zero-node closeout path).
//!
//! The store atomically fences root materialization and tags every descendant
//! with `runtime_call_id`. This module only resolves persisted exact
//! target/input facts, drives cancellation, and projects the root attempt's
//! durable output ids back onto the call ledger. Placement and capacity remain
//! owned by the ordinary attempt scheduler.

use athena_core_control::cross_repo::CodeRef;
use athena_core_control::discovery_model::NativeDiscoverySnapshot;
#[cfg(test)]
use athena_core_control::logical_value::{ArtifactRef, BlobRef};
use athena_core_control::workflow_compile_native::{
    resolve_native_call_target, NativeCallTargetError, NativeResolvedCallTarget,
};
use athena_core_control::workflow_model::executable::ExecutableNode;
use athena_core_control::workflow_model::{
    CallNode, CallSource, NamedValueExpression, WorkflowNode, WorkflowNodeKind,
};
use athena_core_control::{canonical_runtime_call_request_hash, AttemptStatus, RuntimeCallState};
use athena_core_control_service::store::{
    ExpansionAdmission, PgCoreControlStore, RuntimeCallChildrenMaterialize,
    RuntimeCallProjectionRow, RuntimeCallReconcile, RuntimeCallReconcileCursor, StoreError,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const RECONCILE_BATCH_SIZE: i64 = 128;

/// Reconcile one bounded page per tick. The scan position is disposable: the
/// durable calls and version fences remain authoritative across restarts.
#[allow(clippy::too_many_arguments)]
pub(super) async fn tick_runtime_calls(
    store: &PgCoreControlStore,
    run_id: uuid::Uuid,
    lab_id: uuid::Uuid,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    cursor: &mut Option<RuntimeCallReconcileCursor>,
    safety: crate::config::ExpansionSafetyLimits,
) -> Result<bool, StoreError> {
    let page = store
        .list_reconcilable_runtime_calls(run_id, cursor.clone(), RECONCILE_BATCH_SIZE)
        .await?;
    let mut progress = false;
    for call in page.calls {
        progress |= match call.state {
            RuntimeCallState::Pending => {
                materialize_pending_call(
                    store,
                    lab_id,
                    execution_policies,
                    config_overrides,
                    &call,
                    safety,
                )
                .await?
            }
            RuntimeCallState::Running => close_running_call(store, &call).await?,
            RuntimeCallState::Succeeded | RuntimeCallState::Failed | RuntimeCallState::Killed => {
                false
            }
        };
    }
    *cursor = page.next_cursor;
    Ok(progress)
}

async fn materialize_pending_call(
    store: &PgCoreControlStore,
    lab_id: uuid::Uuid,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    call: &RuntimeCallProjectionRow,
    safety: crate::config::ExpansionSafetyLimits,
) -> Result<bool, StoreError> {
    let parent = match store.get_attempt(call.parent_execution_attempt_id).await {
        Ok(parent) => parent,
        Err(StoreError::NotFound { .. }) => {
            return fail_call(
                store,
                call,
                "runtime_call_parent_missing",
                "Runtime call parent attempt is unavailable".to_string(),
            )
            .await
        }
        Err(error) => return Err(error),
    };
    if matches!(
        parent.status,
        AttemptStatus::Pending
            | AttemptStatus::PendingPlacement
            | AttemptStatus::ContextPending
            | AttemptStatus::Dispatched
    ) {
        // A same-attempt claim release/reconnect temporarily parks the parent.
        // Keep the durable call pending until that exact attempt is running on
        // any compatible replacement lane in its effective pool.
        return Ok(false);
    }
    if parent.status != AttemptStatus::Running {
        return fail_call(
            store,
            call,
            "runtime_call_parent_not_running",
            format!(
                "Runtime call parent attempt is {:?}, not running",
                parent.status
            ),
        )
        .await;
    }
    let Some(parent_node) = parent.materialized_node.as_ref() else {
        return fail_call(
            store,
            call,
            "runtime_call_parent_invalid",
            "Runtime call parent has no materialized executable".to_string(),
        )
        .await;
    };

    let exact_code_ref = match exact_code_ref(&call.exact_code_ref) {
        Ok(code_ref) => code_ref,
        Err(message) => {
            return fail_call(store, call, "runtime_call_target_unavailable", message).await;
        }
    };
    let snapshot = match crate::code_resolution::published_snapshot_for_code_ref(
        store,
        lab_id,
        &exact_code_ref,
    )
    .await?
    {
        Some(snapshot) => snapshot,
        None => {
            return fail_call(
                store,
                call,
                "runtime_call_target_unavailable",
                format!(
                    "Runtime call exact target '{}@{}' is no longer published",
                    exact_code_ref.repo_url, exact_code_ref.commit_sha
                ),
            )
            .await;
        }
    };
    let child_root_node_id = child_root_node_id(call);
    let materialized_node = match materialize_child_root(
        call,
        &parent.node_id,
        parent_node,
        execution_policies,
        config_overrides,
        &snapshot,
        &child_root_node_id,
    ) {
        Ok(node) => node,
        Err(message) => {
            return fail_call(store, call, "runtime_call_materialization_failed", message).await;
        }
    };
    let child_attempts = match super::specs::child_attempt_specs(
        &parent.node_id,
        parent.execution_attempt_id,
        &[(child_root_node_id.clone(), materialized_node)],
    ) {
        Ok(specs) => specs,
        Err(message) => {
            return fail_call(store, call, "runtime_call_materialization_failed", message).await;
        }
    };

    match store
        .materialize_runtime_call_children(RuntimeCallChildrenMaterialize {
            runtime_call_id: call.runtime_call_id,
            expected_version: call.version,
            child_root_node_id,
            child_attempts,
            admission: ExpansionAdmission {
                max_state_bytes: safety.max_state_bytes,
            },
        })
        .await
    {
        Ok(outcome) => Ok(!outcome.idempotent_replay),
        // Another engine replica may have won the first-writer/version fence.
        // The next tick reads that durable winner.
        Err(StoreError::Conflict(_)) => Ok(false),
        Err(StoreError::Validation(message)) => {
            fail_call(store, call, "runtime_call_admission_rejected", message).await
        }
        Err(error) => Err(error),
    }
}

fn exact_code_ref(value: &Value) -> Result<CodeRef, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "Runtime call exact_code_ref must be an object".to_string())?;
    if object
        .keys()
        .any(|key| key != "repo_url" && key != "commit_sha")
    {
        return Err("Runtime call exact_code_ref contains unknown fields".to_string());
    }
    let repo_url = object
        .get("repo_url")
        .and_then(Value::as_str)
        .ok_or_else(|| "Runtime call exact_code_ref.repo_url is required".to_string())?;
    let commit_sha = object
        .get("commit_sha")
        .and_then(Value::as_str)
        .ok_or_else(|| "Runtime call exact_code_ref.commit_sha is required".to_string())?;
    CodeRef::try_new(repo_url, commit_sha)
}

fn authored_code_selector(
    value: &Value,
) -> Result<Option<athena_core_control::cross_repo::ExplicitCodeSelector>, String> {
    let Some(selector) = value.get("code_selector") else {
        return Ok(None);
    };
    let object = selector
        .as_object()
        .ok_or_else(|| "Runtime call code_selector must be an object".to_string())?;
    let repo_url = object
        .get("repo_url")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| "Runtime call code_selector.repo_url is required".to_string())?;
    let branch_name = object.get("branch_name").and_then(Value::as_str);
    let commit_sha = object.get("commit_sha").and_then(Value::as_str);
    let valid_branch = branch_name
        .is_some_and(|value| !value.trim().is_empty() && value.trim() == value)
        && commit_sha.is_none()
        && object
            .keys()
            .all(|key| key == "repo_url" || key == "branch_name");
    let valid_commit = commit_sha
        .is_some_and(|value| !value.trim().is_empty() && value.trim() == value)
        && branch_name.is_none()
        && object
            .keys()
            .all(|key| key == "repo_url" || key == "commit_sha");
    if !valid_branch && !valid_commit {
        return Err(
            "Runtime call code_selector must select exactly one branch or commit".to_string(),
        );
    }
    if repo_url.trim() != repo_url {
        return Err("Runtime call code_selector.repo_url must be trimmed".to_string());
    }
    Ok(Some(match (branch_name, commit_sha) {
        (Some(branch_name), None) => {
            athena_core_control::cross_repo::ExplicitCodeSelector::Branch {
                repo_url: repo_url.into(),
                branch_name: branch_name.into(),
            }
        }
        (None, Some(commit_sha)) => athena_core_control::cross_repo::ExplicitCodeSelector::Commit {
            repo_url: repo_url.into(),
            commit_sha: commit_sha.into(),
        },
        _ => unreachable!("selector validated above"),
    }))
}

fn call_source(value: &Value) -> Result<CallSource, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "Runtime call source must be an object".to_string())?;
    let kind = object
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| "Runtime call source.kind is required".to_string())?;
    let _ = authored_code_selector(value)?;
    let source = match kind {
        "block"
            if object
                .keys()
                .all(|key| key == "kind" || key == "block_key" || key == "code_selector") =>
        {
            CallSource::Block(
                object
                    .get("block_key")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "Runtime block source.block_key is required".to_string())?
                    .to_string(),
            )
        }
        "graph_static"
            if object
                .keys()
                .all(|key| key == "kind" || key == "workflow_key" || key == "code_selector") =>
        {
            CallSource::Workflow(
                object
                    .get("workflow_key")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "Runtime workflow source.workflow_key is required".to_string())?
                    .to_string(),
            )
        }
        "block" | "graph_static" => {
            return Err("Runtime call source contains unknown fields".to_string())
        }
        other => return Err(format!("Runtime call source kind '{other}' is unsupported")),
    };
    source.validate("Runtime call source")?;
    Ok(source)
}

fn materialize_child_root(
    call: &RuntimeCallProjectionRow,
    parent_node_id: &str,
    parent_node: &ExecutableNode,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    snapshot: &NativeDiscoverySnapshot,
    child_root_node_id: &str,
) -> Result<ExecutableNode, String> {
    let input_exprs = runtime_call_input_exprs(call);
    let authored_code_selector = authored_code_selector(&call.source)?;
    let source = call_source(&call.source)?;
    let code_ref = exact_code_ref(&call.exact_code_ref)?;
    let label = match &source {
        CallSource::Block(block_key) => snapshot.block(block_key).map(|block| block.name.clone()),
        CallSource::Workflow(workflow_key) => snapshot
            .workflow(workflow_key)
            .map(|workflow| workflow.name.clone()),
    }
    .ok_or_else(|| "Runtime call target is missing from discovery snapshot".to_string())?;
    let node = WorkflowNode {
        id: child_root_node_id.to_string(),
        label,
        kind: WorkflowNodeKind::Call(CallNode {
            source: source.clone(),
            code_selector: None,
            allow_failure: false,
        }),
        inputs: input_exprs,
    };
    let WorkflowNodeKind::Call(call_node) = &node.kind else {
        unreachable!("runtime-call materialization constructs a call node")
    };
    let target =
        resolve_native_call_target(&node, call_node, snapshot, &code_ref, &BTreeMap::new())
            .map_err(call_target_error)?;
    validate_resolved_contract(call, &target)?;

    let containing_ancestry =
        super::expander::expansion_ancestry_for_completion(parent_node, parent_node_id)?;
    let mut materialized_node =
        athena_core_control::workflow_compile_native::executable_for_resolved_call(
            &node,
            target,
            execution_policies,
            child_root_node_id,
            &containing_ancestry,
            config_overrides,
        )?;
    materialized_node.plan_node_id = runtime_call_plan_node_id(call);
    materialized_node.authored_code_selector = authored_code_selector;
    materialized_node.validate()?;

    Ok(materialized_node)
}

fn runtime_call_input_exprs(call: &RuntimeCallProjectionRow) -> Vec<NamedValueExpression> {
    call.inputs
        .iter()
        .map(|input| NamedValueExpression {
            name: input.input_name.clone(),
            value: input.value.expression(),
        })
        .collect()
}

fn validate_resolved_contract(
    call: &RuntimeCallProjectionRow,
    target: &NativeResolvedCallTarget,
) -> Result<(), String> {
    if target.code_ref != exact_code_ref(&call.exact_code_ref)? {
        return Err(
            "Runtime call target no longer matches its persisted exact code ref".to_string(),
        );
    }
    let persisted = call
        .expected_output_names
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    if target.output_names != persisted {
        return Err(
            "Runtime call target outputs no longer match its persisted interface".to_string(),
        );
    }
    Ok(())
}

fn call_target_error(error: NativeCallTargetError) -> String {
    match error {
        NativeCallTargetError::CrossRepoNeeded { .. } => {
            "Runtime call attempted to re-resolve a code selector instead of using its persisted exact code ref"
                .to_string()
        }
        NativeCallTargetError::Validation(message) => message,
    }
}

async fn close_running_call(
    store: &PgCoreControlStore,
    call: &RuntimeCallProjectionRow,
) -> Result<bool, StoreError> {
    let Some(child_root_node_id) = call.child_root_node_id.as_deref() else {
        return fail_call(
            store,
            call,
            "runtime_call_child_missing",
            "Running runtime call has no child root".to_string(),
        )
        .await;
    };
    let roots = store
        .get_run_attempts_by_node_ids(call.run_id, &[child_root_node_id.to_string()])
        .await?;
    let Some(root) = roots.first() else {
        return fail_call(
            store,
            call,
            "runtime_call_child_missing",
            format!("Runtime call child root '{child_root_node_id}' is unavailable"),
        )
        .await;
    };

    let parent = store.get_attempt(call.parent_execution_attempt_id).await?;
    if call.cancel_requested_at.is_some()
        || parent.status.is_terminal()
        || parent.status == AttemptStatus::Killing
    {
        if cancel_unfinished_children(store, call, "cancel").await? {
            return Ok(true);
        }
        if store
            .runtime_call_has_unfinished_attempts(call.runtime_call_id)
            .await?
        {
            return Ok(false);
        }
        return reconcile_terminal(
            store,
            call,
            RuntimeCallState::Killed,
            BTreeMap::new(),
            Some("runtime_call_canceled"),
            Some("Runtime call child execution was canceled"),
        )
        .await;
    }

    match root.status {
        AttemptStatus::Succeeded => {
            if store
                .runtime_call_has_unfinished_attempts(call.runtime_call_id)
                .await?
            {
                return Ok(false);
            }
            let outputs = store
                .list_latest_execution_outputs_by_output_name(
                    call.run_id,
                    child_root_node_id,
                    false,
                )
                .await?;
            let by_name = outputs
                .into_iter()
                .map(|output| (output.output_name, output.execution_output_id))
                .collect::<BTreeMap<_, _>>();
            let mut selected = BTreeMap::new();
            for output_name in &call.expected_output_names {
                let Some(output_id) = by_name.get(output_name).copied() else {
                    return fail_call(
                        store,
                        call,
                        "runtime_call_output_missing",
                        format!(
                            "Runtime call child succeeded without declared output '{output_name}'"
                        ),
                    )
                    .await;
                };
                selected.insert(output_name.clone(), output_id);
            }
            reconcile_terminal(
                store,
                call,
                RuntimeCallState::Succeeded,
                selected,
                None,
                None,
            )
            .await
        }
        AttemptStatus::Failed | AttemptStatus::Skipped => {
            if cancel_unfinished_children(store, call, "failed-closeout").await? {
                return Ok(true);
            }
            if store
                .runtime_call_has_unfinished_attempts(call.runtime_call_id)
                .await?
            {
                return Ok(false);
            }
            reconcile_terminal(
                store,
                call,
                RuntimeCallState::Failed,
                BTreeMap::new(),
                Some("runtime_call_child_failed"),
                Some(
                    root.error_message
                        .as_deref()
                        .unwrap_or("Runtime call child failed"),
                ),
            )
            .await
        }
        AttemptStatus::Killed => {
            if cancel_unfinished_children(store, call, "killed-closeout").await? {
                return Ok(true);
            }
            if store
                .runtime_call_has_unfinished_attempts(call.runtime_call_id)
                .await?
            {
                return Ok(false);
            }
            reconcile_terminal(
                store,
                call,
                RuntimeCallState::Killed,
                BTreeMap::new(),
                Some("runtime_call_child_killed"),
                Some("Runtime call child was killed"),
            )
            .await
        }
        AttemptStatus::Pending
        | AttemptStatus::PendingPlacement
        | AttemptStatus::ContextPending
        | AttemptStatus::Dispatched
        | AttemptStatus::Running
        | AttemptStatus::Killing => Ok(false),
    }
}

async fn cancel_unfinished_children(
    store: &PgCoreControlStore,
    call: &RuntimeCallProjectionRow,
    phase: &str,
) -> Result<bool, StoreError> {
    let node_ids = store
        .list_cancelable_runtime_call_nodes(call.runtime_call_id)
        .await?;
    if node_ids.is_empty() {
        return Ok(false);
    }

    let request_scope = runtime_call_child_kill_request_scope(phase, call.version, &node_ids)?;
    let request_id = super::engine_request_id(
        "runtime-call-child-kill",
        call.runtime_call_id,
        request_scope,
    );
    let outcome = store
        .request_node_kill(&request_id, call.run_id, node_ids.clone())
        .await?;
    Ok(!outcome.idempotent_replay)
}

fn runtime_call_child_kill_request_scope(
    phase: &str,
    version: i64,
    node_ids: &[String],
) -> Result<String, StoreError> {
    let canonical_node_ids =
        athena_core_control_service::store::canonical_normalized_node_ids(node_ids)
            .map_err(|error| StoreError::Internal(error.to_string()))?;
    Ok(format!("{phase}:v{version}:{}", canonical_node_ids.digest))
}

async fn fail_call(
    store: &PgCoreControlStore,
    call: &RuntimeCallProjectionRow,
    error_kind: &str,
    error_message: String,
) -> Result<bool, StoreError> {
    reconcile_terminal(
        store,
        call,
        RuntimeCallState::Failed,
        BTreeMap::new(),
        Some(error_kind),
        Some(&error_message),
    )
    .await
}

async fn reconcile_terminal(
    store: &PgCoreControlStore,
    call: &RuntimeCallProjectionRow,
    state: RuntimeCallState,
    outputs: BTreeMap<String, uuid::Uuid>,
    error_kind: Option<&str>,
    error_message: Option<&str>,
) -> Result<bool, StoreError> {
    match store
        .reconcile_runtime_call(RuntimeCallReconcile {
            runtime_call_id: call.runtime_call_id,
            expected_version: call.version,
            new_state: state,
            child_root_node_id: None,
            outputs,
            error_kind: error_kind.map(str::to_string),
            error_message: error_message.map(str::to_string),
        })
        .await
    {
        Ok(outcome) => Ok(outcome.changed),
        // A concurrent reconciler can only move this monotonic ledger forward;
        // a fresh tick observes the winner.
        Err(StoreError::Conflict(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

fn child_root_node_id(call: &RuntimeCallProjectionRow) -> String {
    format!("runtime/{}/root", call.runtime_call_id)
}

fn runtime_call_plan_node_id(call: &RuntimeCallProjectionRow) -> String {
    let mut source = call.source.clone();
    if let Some(source) = source.as_object_mut() {
        source.remove("code_selector");
    }
    let identity = json!({
        "call_key": call.call_key,
        "source": source,
    });
    format!(
        "runtime-call/{}",
        canonical_runtime_call_request_hash(&identity)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::discovery_model::{
        AuthoredResourceSpec, BlockConfigEntry, BlockEnvironment, BlockRegistry, ConfigRef,
        DiscoveredBlock, DiscoveredWorkflow, ExecutionBackend, BLOCK_CONFIG_CODEC,
        BLOCK_CONFIG_MEDIA_TYPE, BLOCK_CONFIG_SCHEMA_URI, REGISTRY_REVISION_V2,
    };
    use athena_core_control::logical_value::LogicalValue;
    use athena_core_control::logical_value::{EncodedValue, EncodedValueBody};
    use athena_core_control::workflow_model::ValueExpression;
    use athena_core_control::workflow_model::{
        executable::{ExecutableExpander, ExecutableNode, ExecutableNodeKind},
        executable_test_support as xt,
    };
    use athena_core_control::workflow_model::{
        WorkflowInterface, WorkflowIr, WorkflowSpec, WorkflowValidationMode,
    };
    use chrono::Utc;
    use uuid::Uuid;

    fn call(source: Value, expected_output_names: Vec<String>) -> RuntimeCallProjectionRow {
        RuntimeCallProjectionRow {
            runtime_call_id: Uuid::parse_str("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa").unwrap(),
            parent_execution_attempt_id: Uuid::new_v4(),
            run_id: Uuid::new_v4(),
            call_key: "child:0".to_string(),
            request_hash: "a".repeat(64),
            state: RuntimeCallState::Pending,
            source,
            exact_code_ref: json!({
                "repo_url": "example.test/repo",
                "commit_sha": "abc123"
            }),
            expected_output_names,
            child_root_node_id: None,
            error_kind: None,
            error_message: None,
            result_consumed_at: None,
            cancel_requested_at: None,
            version: 1,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            inputs: Vec::new(),
            outputs: Vec::new(),
        }
    }

    fn snapshot() -> NativeDiscoverySnapshot {
        let block = DiscoveredBlock {
            block_key: "blocks/score.py:score".into(),
            name: "Score".into(),
            inputs: vec![],
            outputs: vec!["score".into()],
            config_ref: Some(ConfigRef {
                search_path: "configs".into(),
                config_name: "score".into(),
                overrides: vec![],
            }),
            secrets: vec![],
            environment: BlockEnvironment {
                image: None,
                image_spec: None,
                executable: vec!["python".into()],
                resources: AuthoredResourceSpec::default(),
                backends: vec![ExecutionBackend::Process],
                environment_variables: vec![],
            },
            description: None,
            language: "python".into(),
        };
        let workflow = DiscoveredWorkflow {
            workflow_key: "workflows/rank.py:rank".into(),
            name: "Rank".into(),
            spec: WorkflowSpec::try_new(
                WorkflowInterface {
                    inputs: vec![],
                    outputs: vec!["winner".into()],
                },
                WorkflowIr {
                    nodes: vec![],
                    outputs: vec![NamedValueExpression {
                        name: "winner".into(),
                        value: ValueExpression::Literal(LogicalValue::Integer("1".into())),
                    }],
                },
                WorkflowValidationMode::Complete,
            )
            .unwrap(),
            description: None,
            language: "python".into(),
        };
        NativeDiscoverySnapshot::try_new(
            BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![block], vec![workflow]).unwrap(),
            vec![BlockConfigEntry {
                block_key: "blocks/score.py:score".into(),
                config: EncodedValue {
                    codec: BLOCK_CONFIG_CODEC.into(),
                    body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
                    media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.into()),
                    schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.into()),
                },
                is_composed: false,
            }],
            vec![],
            vec![],
            BTreeMap::from([("python".into(), "test".into())]),
        )
        .unwrap()
    }

    fn parent_node() -> ExecutableNode {
        {
            let mut node = xt::leaf("node");
            node.policy = xt::policy(serde_json::json!({
                "pool_ref": {"scope": "lab", "name": "default"},
                "placement": {"backends": ["process"]}
            }));
            node.code_ref = serde_json::from_value(serde_json::json!({
                "repo_url": "example.test/repo",
                "commit_sha": "abc123"
            }))
            .unwrap();
            if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                leaf.block_key = "blocks/driver.py:driver".to_string();
            }
            for ancestor in &mut node.expansion_ancestry {
                ancestor.repo_url = node.code_ref.repo_url.clone();
                ancestor.commit_sha = node.code_ref.commit_sha.clone();
            }
            node.expansion_ancestry.last_mut().unwrap().resource_key =
                node.leaf().unwrap().block_key.clone();
            node.expansion_ancestry = serde_json::from_value(serde_json::json!([
                {
                    "kind": "workflow",
                    "repo_url": "example.test/repo",
                    "commit_sha": "abc123",
                    "resource_key": "workflows/root.py:root"
                },
                {
                    "kind": "block",
                    "repo_url": "example.test/repo",
                    "commit_sha": "abc123",
                    "resource_key": "blocks/driver.py:driver"
                }
            ]))
            .unwrap();
            node
        }
    }

    #[test]
    fn awaited_calls_select_block_policy_independently_of_parent_and_call_identity() {
        let policies = athena_core_control::launch_policy::ExecutionPolicies::compile(Some(&json!({
            "defaults": {"placement": {"queue_timeout_s": 123}},
            "overrides": [{"block":{"repo_url": "https://example.test/repo.git", "block_key": "blocks/score.py:score"},
                "pool_ref": {"scope":"lab", "name":"evaluation"}, "placement":{"priority":8}},
                {"node":"runtime/.+/root", "placement":{"max_execution_s":100}},
                {"node":"runtime/child-1/root", "placement":{"priority":6}}]
        }))).unwrap();
        let mut parent = parent_node();
        parent.policy.pool_ref.name = "training".into();
        parent.policy.placement.priority = 1;
        parent.policy.placement.queue_timeout_s = 999;
        for index in 0..3 {
            let call = call(
                json!({"kind":"block", "block_key":"blocks/score.py:score"}),
                vec!["score".into()],
            );
            let child = materialize_child_root(
                &call,
                "parent",
                &parent,
                &policies,
                &Default::default(),
                &snapshot(),
                &format!("runtime/child-{index}/root"),
            )
            .unwrap();
            assert_eq!(child.policy.pool_ref.name, "evaluation");
            assert_eq!(
                child.policy.placement.priority,
                if index == 1 { 6 } else { 8 }
            );
            assert_eq!(child.policy.placement.queue_timeout_s, 123);
            assert_eq!(child.policy.placement.max_execution_s, Some(100));
            assert_eq!(child.code_ref.repo_url, "example.test/repo");
            assert_eq!(child.leaf().unwrap().path_and_entrypoint().1, "score");
            let persisted = ExecutableNode::from_storage_json(child.to_storage_json()).unwrap();
            assert_eq!(persisted.policy, child.policy);
        }
    }

    #[test]
    fn block_calls_materialize_as_one_direct_leaf() {
        let call = call(
            json!({
                "kind": "block",
                "block_key": "blocks/score.py:score",
                "code_selector": {
                    "repo_url": "example.test/repo",
                    "branch_name": "candidate/one"
                }
            }),
            vec!["score".to_string()],
        );
        let parent_node = parent_node();
        let child = materialize_child_root(
            &call,
            "parent",
            &parent_node,
            &athena_core_control::launch_policy::ExecutionPolicies::compile(None).unwrap(),
            &Default::default(),
            &snapshot(),
            &child_root_node_id(&call),
        )
        .unwrap();
        let leaf = child.leaf().unwrap();
        assert_eq!(leaf.path_and_entrypoint().0, "blocks/score.py");
        assert_eq!(leaf.language, "python");
        assert_eq!(
            serde_json::to_value(&leaf.config_ref).unwrap(),
            json!({"search_path":"configs", "config_name":"score", "overrides":[]})
        );
        assert_eq!(child.plan_node_id, runtime_call_plan_node_id(&call));
        assert_eq!(child.label.as_deref(), Some("Score"));
        assert_eq!(
            child.authored_code_selector,
            Some(
                athena_core_control::cross_repo::ExplicitCodeSelector::Branch {
                    repo_url: "example.test/repo".into(),
                    branch_name: "candidate/one".into()
                }
            )
        );
        assert!(child.expander().is_none());
    }

    #[test]
    fn zero_node_workflows_use_the_static_call_expander_root() {
        let call = call(
            json!({
                "kind": "graph_static",
                "workflow_key": "workflows/rank.py:rank"
            }),
            vec!["winner".to_string()],
        );
        let parent_node = parent_node();
        let child = materialize_child_root(
            &call,
            "parent",
            &parent_node,
            &athena_core_control::launch_policy::ExecutionPolicies::compile(None).unwrap(),
            &Default::default(),
            &snapshot(),
            &child_root_node_id(&call),
        )
        .unwrap();
        assert_eq!(child.plan_node_id, runtime_call_plan_node_id(&call));
        assert_eq!(child.label.as_deref(), Some("Rank"));
        assert_eq!(
            child.expander(),
            Some(&ExecutableExpander::Call {
                workflow_key: "workflows/rank.py:rank".into()
            })
        );
    }

    #[test]
    fn child_root_identity_is_restart_stable() {
        let call = call(
            json!({"kind": "block", "block_key": "blocks/score.py:score"}),
            vec!["score".to_string()],
        );
        assert_eq!(
            child_root_node_id(&call),
            "runtime/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa/root"
        );
    }

    #[test]
    fn nested_literal_inputs_preserve_blob_and_artifact_delivery() {
        let artifact_id = Uuid::new_v4();
        let logical = LogicalValue::List(vec![
            LogicalValue::BlobRef(BlobRef {
                blob_id: format!("sha256:{}", "ab".repeat(32)),
                content_digest: "ab".repeat(32),
                size_bytes: 0,
                media_type: Some("application/octet-stream".into()),
                codec: Some("bytes".into()),
            }),
            LogicalValue::ArtifactRef(ArtifactRef {
                artifact_id: artifact_id.to_string(),
                name: Some("model".into()),
                external_uri: None,
                content: None,
            }),
        ]);
        let projected =
            athena_core_control::workflow_compile_native::project_logical_value(&logical).unwrap();
        assert_eq!(
            serde_json::from_value::<LogicalValue>(projected).unwrap(),
            logical
        );
    }

    #[test]
    fn runtime_call_child_kill_identity_is_delimiter_safe() {
        let left = vec!["a".to_string(), "b|c".to_string()];
        let right = vec!["a|b".to_string(), "c".to_string()];
        assert_eq!(left.join("|"), right.join("|"));

        let left_scope = runtime_call_child_kill_request_scope("cancel", 7, &left).unwrap();
        let right_scope = runtime_call_child_kill_request_scope("cancel", 7, &right).unwrap();
        assert_ne!(left_scope, right_scope);

        let runtime_call_id = Uuid::parse_str("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa").unwrap();
        assert_ne!(
            super::super::engine_request_id("runtime-call-child-kill", runtime_call_id, left_scope,),
            super::super::engine_request_id(
                "runtime-call-child-kill",
                runtime_call_id,
                right_scope,
            ),
        );
    }

    #[test]
    fn private_runtime_call_projections_reject_unknown_fields() {
        assert!(call_source(&json!({
            "kind": "block",
            "block_key": "blocks/score.py:score",
            "unexpected": true,
        }))
        .is_err());
        assert!(exact_code_ref(&json!({
            "repo_url": "example.test/repo",
            "commit_sha": "abc123",
            "branch_name": "main",
        }))
        .is_err());
    }

    #[test]
    fn cache_identity_is_stable_and_separates_call_sites_and_target_kinds() {
        let block = call(
            json!({"kind": "block", "block_key": "blocks/score.py:score"}),
            vec!["score".to_string()],
        );
        let mut other_site = block.clone();
        other_site.call_key = "child:1".to_string();
        let workflow = call(
            json!({
                "kind": "graph_static",
                "workflow_key": "workflows/rank.py:rank"
            }),
            vec!["winner".to_string()],
        );
        let mut restarted = block.clone();
        restarted.runtime_call_id = Uuid::new_v4();
        restarted.parent_execution_attempt_id = Uuid::new_v4();
        restarted.run_id = Uuid::new_v4();
        restarted.request_hash = "b".repeat(64);

        assert_eq!(
            runtime_call_plan_node_id(&block),
            runtime_call_plan_node_id(&restarted)
        );
        assert_ne!(
            runtime_call_plan_node_id(&block),
            runtime_call_plan_node_id(&other_site)
        );
        assert_ne!(
            runtime_call_plan_node_id(&block),
            runtime_call_plan_node_id(&workflow)
        );
    }
}
