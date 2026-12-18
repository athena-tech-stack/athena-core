//! Dispatch-scoped adaptive runtime calls.
//!
//! The action capability identifies the parent execution attempt. Callers may
//! choose a target and provide durable value references, but the server owns
//! the Run/lab/principal, containing code snapshot, exact target resolution,
//! and durable call identity. Once persisted, the child enters the same
//! scheduler-owned placement lifecycle as every other executable attempt.

use super::*;
use athena_core_control::canonical_runtime_call_request_hash;
use athena_core_control::cross_repo::{CodeRef, ExplicitCodeSelector, NativeCrossRepoResolution};
use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use athena_core_control::runtime_input::RuntimeInput;
use athena_core_control::workflow_compile_native::{
    code_ref_json, resolve_native_call_target, NativeCallTargetError, NativeResolvedCallTarget,
};
use athena_core_control::workflow_model::{
    CallNode, CallSource, NamedValueExpression, WorkflowNode, WorkflowNodeKind,
};
use athena_core_control_service::store::{
    RuntimeCallActionRequest, RuntimeCallCreate, RuntimeCallInputCreate, RuntimeCallProjectionRow,
};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub(super) struct RuntimeCallRequest {
    pub(super) call_key: String,
    pub(super) source: CallSource,
    pub(super) code_selector: Option<ExplicitCodeSelector>,
    pub(super) inputs: BTreeMap<String, RuntimeInput>,
}

async fn published_snapshot_for_code_ref(
    state: &ComputeActionRouteState,
    lab_id: Uuid,
    code_ref: &CodeRef,
) -> ActionApplicationResult<NativeDiscoverySnapshot> {
    let repo_id = code_ref.repo_url.as_str();
    let commit_sha = code_ref.commit_sha.as_str();
    let snapshot =
        crate::code_resolution::published_snapshot_for_code_ref(&state.store, lab_id, code_ref)
            .await
            .map_err(known_store_error)?;
    snapshot.ok_or_else(|| {
        conflict_error(format!(
            "The parent attempt's immutable published snapshot '{repo_id}@{commit_sha}' is unavailable"
        ))
    })
}

async fn resolve_runtime_target(
    state: &ComputeActionRouteState,
    attempt: &AttemptProjectionRow,
    source: &CallSource,
    code_selector: Option<&ExplicitCodeSelector>,
    inputs: &BTreeMap<String, RuntimeInput>,
) -> ActionApplicationResult<NativeResolvedCallTarget> {
    let containing_code_ref = attempt
        .materialized_node
        .as_ref()
        .ok_or_else(|| conflict_error("Parent attempt has no immutable containing code reference"))?
        .code_ref
        .clone();
    let lab_id = action_run_lab_id(state, attempt.run_id).await?;
    let containing_snapshot =
        published_snapshot_for_code_ref(state, lab_id, &containing_code_ref).await?;

    let mut cross_repo = BTreeMap::<String, NativeCrossRepoResolution>::new();
    if let Some(selector) = code_selector {
        let key = selector.lookup_key();
        let selectors = BTreeMap::from([(
            key,
            (
                selector.clone(),
                format!("runtime call '{}'", attempt.node_id),
            ),
        )]);
        cross_repo = crate::code_resolution::resolve_runnable_cross_repo_selectors(
            &state.store,
            lab_id,
            &selectors,
        )
        .await
        .map_err(known_store_error)?
        .map_err(invalid_error)?;
    }
    let node = WorkflowNode {
        id: format!("runtime/{}", attempt.node_id),
        label: format!("Runtime call from {}", attempt.node_id),
        kind: WorkflowNodeKind::Call(CallNode {
            source: source.clone(),
            code_selector: code_selector.cloned(),
            allow_failure: false,
        }),
        inputs: inputs
            .iter()
            .map(|(name, input)| NamedValueExpression {
                name: name.clone(),
                value: input.expression(),
            })
            .collect(),
    };
    let WorkflowNodeKind::Call(call) = &node.kind else {
        unreachable!("runtime-call target validation constructs a call node")
    };
    resolve_native_call_target(
        &node,
        call,
        &containing_snapshot,
        &containing_code_ref,
        &cross_repo,
    )
    .map_err(|error| match error {
        NativeCallTargetError::CrossRepoNeeded { .. } => {
            invalid_error("Runtime call target selector was not resolved".to_string())
        }
        NativeCallTargetError::Validation(message) => invalid_error(message),
    })
}

fn call_source_json(source: &CallSource) -> Value {
    match source {
        CallSource::Block(block_key) => json!({"kind": "block", "block_key": block_key}),
        CallSource::Workflow(workflow_key) => {
            json!({"kind": "graph_static", "workflow_key": workflow_key})
        }
    }
}

fn code_selector_json(selector: &ExplicitCodeSelector) -> Value {
    match selector {
        ExplicitCodeSelector::Branch {
            repo_url,
            branch_name,
        } => json!({"repo_url": repo_url, "branch_name": branch_name}),
        ExplicitCodeSelector::Commit {
            repo_url,
            commit_sha,
        } => json!({"repo_url": repo_url, "commit_sha": commit_sha}),
    }
}

/// Retain authored selection for provenance; execution remains pinned by exact_code_ref.
fn authored_call_source_json(
    source: &CallSource,
    code_selector: Option<&ExplicitCodeSelector>,
) -> Value {
    let mut projection = call_source_json(source);
    if let Some(code_selector) = code_selector {
        let mut selector = code_selector_json(code_selector);
        selector["repo_url"] = Value::String(athena_core_control::normalize_repo_identity(
            code_selector.repo_url(),
        ));
        projection["code_selector"] = selector;
    }
    projection
}

pub(super) async fn create_runtime_call(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
    request: RuntimeCallRequest,
) -> ActionApplicationResult<RuntimeCallProjectionRow> {
    athena_core_control::validate_runtime_call_key(&request.call_key)
        .map_err(|error| invalid_error(error.to_string()))?;
    let action_match = startable_action_match(identity.clone());
    let attempt = matched_attempt_identity(&state, identity).await?;
    let source = request.source;
    let source_projection = call_source_json(&source);
    let code_selector_projection = request.code_selector.as_ref().map(code_selector_json);
    let authored_source_projection =
        authored_call_source_json(&source, request.code_selector.as_ref());
    for (name, input) in &request.inputs {
        input
            .validate(&format!("inputs.{name}"))
            .map_err(invalid_error)?;
    }
    crate::execution_value_budget::validate(request.inputs.values()).map_err(invalid_error)?;
    let canonical_request = json!({
        "source": source_projection,
        "code_selector": code_selector_projection,
        "inputs": request.inputs,
    });
    let request_hash = canonical_runtime_call_request_hash(&canonical_request);
    let existing = state
        .store
        .get_runtime_call_for_action(RuntimeCallActionRequest {
            action_match: action_match.clone(),
            call_key: request.call_key.clone(),
        })
        .await
        .map_err(known_store_error)?;
    if let Some(existing) = existing {
        if existing.request_hash != request_hash {
            return Err(conflict_error(format!(
                "runtime call key {:?} was already used for a different authored request",
                request.call_key
            )));
        }
        return Ok(existing);
    }

    let resolved_target = resolve_runtime_target(
        &state,
        &attempt,
        &source,
        request.code_selector.as_ref(),
        &request.inputs,
    )
    .await?;
    let exact_code_ref = code_ref_json(&resolved_target.code_ref);
    let expected_output_names = resolved_target.output_names.into_iter().collect();
    let create = RuntimeCallCreate {
        action_match,
        call_key: request.call_key,
        request_hash,
        source: authored_source_projection,
        exact_code_ref,
        expected_output_names,
        inputs: request
            .inputs
            .into_iter()
            .map(|(input_name, value)| RuntimeCallInputCreate { input_name, value })
            .collect(),
    };
    let outcome = state
        .store
        .create_runtime_call(create)
        .await
        .map_err(dispatched_store_mutation_error)?;
    crate::run_engine::wake_scheduler(&state.runtime);
    Ok(outcome.call)
}

fn runtime_call_action_request(
    identity: ActionAttemptIdentity,
    call_key: String,
) -> RuntimeCallActionRequest {
    RuntimeCallActionRequest {
        action_match: startable_action_match(identity),
        call_key,
    }
}

pub(super) async fn get_runtime_call(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
    call_key: String,
) -> ActionApplicationResult<RuntimeCallProjectionRow> {
    let request = runtime_call_action_request(identity, call_key);
    let call = state
        .store
        .get_runtime_call_for_action(request)
        .await
        .map_err(known_store_error)?
        .ok_or_else(|| not_found_error("Runtime call not found".to_string()))?;
    Ok(call)
}

pub(super) async fn consume_runtime_call(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
    call_key: String,
) -> ActionApplicationResult<RuntimeCallProjectionRow> {
    let request = runtime_call_action_request(identity, call_key);
    let outcome = state
        .store
        .consume_runtime_call(request)
        .await
        .map_err(dispatched_store_mutation_error)?;
    outcome
        .call
        .ok_or_else(|| not_found_error("Runtime call not found".to_string()))
}

pub(super) async fn cancel_runtime_call(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
    call_key: String,
) -> ActionApplicationResult<RuntimeCallProjectionRow> {
    let request = runtime_call_action_request(identity, call_key);
    let outcome = state
        .store
        .cancel_runtime_call(request)
        .await
        .map_err(dispatched_store_mutation_error)?;
    let call = outcome
        .call
        .ok_or_else(|| not_found_error("Runtime call not found".to_string()))?;
    crate::run_engine::wake_scheduler(&state.runtime);
    Ok(call)
}
