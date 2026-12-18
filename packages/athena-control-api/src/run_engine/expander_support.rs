use super::*;
use athena_core_control::workflow_model::executable::{ExecutableNode, ExecutableWorkflow};

// ---------------------------------------------------------------------------
// Preparation (pool + expander cache inputs)
// ---------------------------------------------------------------------------

/// Resolve the pool and compute the expander's effective cache key from its
/// cache inputs — evaluated input exprs plus the kind's control values
/// (`_prepare_expander_execution` parity).
#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_expander_execution(
    data_plane: &crate::data_plane::DataPlaneState,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    principal_user_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
    materialized_node: &ExecutableNode,
    safety: crate::config::ExpansionSafetyLimits,
) -> Result<PreparedExpander, RunEngineError> {
    let pool_scope = materialized_node.policy.pool_ref.scope.as_str();
    let pool_name = &materialized_node.policy.pool_ref.name;
    let resolved_pool =
        athena_core_control_service::store::compute_pools::resolve_compute_pool_by_ref(
            store.pool(),
            lab_id,
            &pool_scope,
            &pool_name,
            principal_user_id,
        )
        .await;
    let compute_pool_id = match resolved_pool {
        Ok(pool) => pool.id,
        Err(error @ (StoreError::Validation(_) | StoreError::NotFound { .. })) => {
            let message = format!("Unknown compute pool '{pool_scope}/{pool_name}': {error}");
            return dispatch::mark_context_pending(store, attempt, message)
                .await
                .map(preparation_progress)
                .map(PreparedExpander::Handled);
        }
        Err(error) => return Err(error.into()),
    };

    let cache_inputs = match values::evaluate_resolution_inputs(
        Some(data_plane),
        store,
        run_id,
        compiled_plan,
        materialized_node,
        safety.max_control_value_bytes,
    )
    .await
    {
        Ok(inputs) => inputs,
        Err(error @ (RunEngineError::Store(_) | RunEngineError::TransientStorageOperation(_))) => {
            return Err(error)
        }
        Err(RunEngineError::Validation(message)) => {
            return dispatch::fail_attempt(store, run_id, attempt, Some(compute_pool_id), message)
                .await
                .map(preparation_progress)
                .map(PreparedExpander::Handled);
        }
    };

    let dependency_node_ids = materialized_dependency_node_ids(Some(materialized_node), None);
    let effective_cache_key = dispatch::effective_cache_key(
        store,
        run_id,
        materialized_node,
        &cache_inputs,
        &dependency_node_ids,
    )
    .await?;
    let request_id = super::super::engine_request_id(
        "expander-cache-key",
        attempt.execution_attempt_id,
        format!(
            "{}:{effective_cache_key}",
            super::super::attempt_phase(attempt)
        ),
    );
    store
        .record_attempt_runtime_state(
            &request_id,
            attempt.execution_attempt_id,
            AttemptRuntimeStateUpdate {
                accepted_statuses: attempt_runtime_state_update_accepted_statuses(),
                effective_cache_key: Some(effective_cache_key.clone()),
            },
        )
        .await?;
    let required_output_names =
        dispatch::required_output_names(store, compiled_plan, attempt).await?;
    Ok(PreparedExpander::Prepared(PreparedExpanderExecution {
        compute_pool_id,
        effective_cache_key,
        required_output_names,
        node_inputs: Value::Object(cache_inputs),
    }))
}

pub(super) fn preparation_progress(preparation: Preparation) -> bool {
    match preparation {
        Preparation::Handled(progress) => progress,
        // Prepared cannot arise from the recoverable helpers.
        Preparation::Prepared(_) => true,
    }
}

pub(super) struct PreparedExpanderExecution {
    pub(super) compute_pool_id: Uuid,
    pub(super) effective_cache_key: String,
    pub(super) required_output_names: Vec<String>,
    pub(super) node_inputs: Value,
}

pub(super) enum PreparedExpander {
    Prepared(PreparedExpanderExecution),
    Handled(bool),
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// Load the published discovery snapshot used as the fragment materializer's
/// catalog. A missing snapshot is a recoverable validation problem.
pub(super) async fn snapshot_for_code_ref(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    code_ref: &CodeRef,
) -> Result<Result<athena_core_control::discovery_model::NativeDiscoverySnapshot, String>, StoreError>
{
    let row = sqlx::query!(
        "SELECT discovery_payload FROM published_snapshots \
         WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3 LIMIT 1",
        lab_id,
        code_ref.repo_url,
        code_ref.commit_sha,
    )
    .fetch_optional(store.pool())
    .await
    .map_err(StoreError::from)?;
    Ok(match row {
        Some(row) => {
            athena_core_control::discovery_model::NativeDiscoverySnapshot::from_storage_json(
                &row.discovery_payload,
            )
        }
        None => Err(format!(
            "No published snapshot for '{}' at '{}' — fragment \
             expansion resolves blocks against the published discovery snapshot",
            code_ref.repo_url, code_ref.commit_sha
        )),
    })
}

/// The referenced workflow's spec from the published snapshot
/// (`load_referenced_workflow_spec` parity).
pub(super) async fn referenced_workflow_spec(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    code_ref: &CodeRef,
    workflow_key: &str,
) -> Result<Result<WorkflowSpec, String>, StoreError> {
    let snapshot = match snapshot_for_code_ref(store, lab_id, code_ref).await? {
        Ok(snapshot) => snapshot,
        Err(message) => return Ok(Err(message)),
    };
    let workflow = snapshot
        .registry
        .workflows
        .iter()
        .find(|candidate| candidate.workflow_key == workflow_key);
    Ok(match workflow {
        Some(workflow) => Ok(workflow.spec.clone()),
        None => Err(format!(
            "Published snapshot does not contain workflow '{workflow_key}'"
        )),
    })
}

/// Convert one materialized fragment into child-attempt specs without writing.
pub(super) fn child_specs_and_ids(
    attempt: &AttemptProjectionRow,
    fragment: &NativeMaterializedFragment,
) -> Result<(Vec<InitialAttemptSpec>, Vec<String>), StoreError> {
    let specs = super::super::specs::child_attempt_specs(
        &attempt.node_id,
        attempt.execution_attempt_id,
        &fragment.nodes,
    )
    .map_err(StoreError::Validation)?;
    let child_ids = fragment.nodes.iter().map(|(id, _)| id.clone()).collect();
    Ok((specs, child_ids))
}

/// Persist child attempts, parent expansion state, and the live parent status
/// as one durable command.
pub(super) async fn apply_expansion(
    store: &PgCoreControlStore,
    run_id: Uuid,
    attempt: &AttemptProjectionRow,
    child_attempts: Vec<InitialAttemptSpec>,
    expansion_state: AttemptExpansionState,
    effective_cache_key: Option<String>,
    running_message: String,
    safety: crate::config::ExpansionSafetyLimits,
) -> Result<(), RunEngineError> {
    let request_id = super::super::engine_request_id(
        "apply-expansion",
        attempt.execution_attempt_id,
        format!(
            "{}:{child_attempts:?}:{expansion_state:?}:{effective_cache_key:?}:{running_message}",
            super::super::attempt_phase(attempt)
        ),
    );
    store
        .apply_attempt_expansion(
            &request_id,
            AttemptExpansionApply {
                run_id,
                execution_attempt_id: attempt.execution_attempt_id,
                child_attempts,
                expansion_state,
                effective_cache_key,
                running_message,
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: safety.max_state_bytes,
                },
            },
        )
        .await?;
    Ok(())
}

pub(super) async fn succeed_with_published(
    store: &PgCoreControlStore,
    run_id: Uuid,
    attempt: &AttemptProjectionRow,
    effective_cache_key: Option<&str>,
    published: PublishedOutputs,
) -> Result<bool, RunEngineError> {
    transition(
        store,
        run_id,
        attempt,
        AttemptStatus::Succeeded,
        AttemptStatusUpdate {
            resolution: Some("executed".to_string()),
            effective_cache_key: effective_cache_key
                .map(str::to_string)
                .or_else(|| attempt.effective_cache_key.clone()),
            outputs: published.outputs,
            ..empty_update()
        },
    )
    .await
    .map(|_| true)
}

pub(super) async fn transition(
    store: &PgCoreControlStore,
    run_id: Uuid,
    attempt: &AttemptProjectionRow,
    new_status: AttemptStatus,
    update: AttemptStatusUpdate,
) -> Result<(), RunEngineError> {
    let request_id = super::super::engine_request_id(
        "expander-transition",
        attempt.execution_attempt_id,
        format!(
            "{}:{new_status:?}:{update:?}",
            super::super::attempt_phase(attempt)
        ),
    );
    match store
        .transition_attempt_status(
            &request_id,
            run_id,
            &attempt.node_id,
            attempt.attempt_number,
            attempt.status,
            new_status,
            update,
        )
        .await
    {
        Ok(_) | Err(StoreError::Conflict(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Fail an expander attempt recoverably (loop-safe; an idempotent conflict is
/// handled).
pub(super) async fn fail_attempt(
    store: &PgCoreControlStore,
    run_id: Uuid,
    attempt: &AttemptProjectionRow,
    message: String,
) -> Result<(), RunEngineError> {
    transition(
        store,
        run_id,
        attempt,
        AttemptStatus::Failed,
        AttemptStatusUpdate {
            error_message: Some(message),
            ..empty_update()
        },
    )
    .await
}

pub(super) fn empty_update() -> AttemptStatusUpdate {
    AttemptStatusUpdate {
        error_message: None,
        resolution: None,
        effective_cache_key: None,
        outputs: Vec::new(),
        workspace_id: None,
        compute_endpoint_id: None,
        compute_pool_id: None,
        clear_dispatch_claim: false,
    }
}

pub(super) fn root_input_values(compiled_plan: &ExecutableWorkflow) -> Map<String, Value> {
    compiled_plan.input_values.clone()
}

/// Python `bool(...)` truthiness for control values (conditions arrive as
/// evaluated JSON, not guaranteed booleans).
pub(super) fn value_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().map(|n| n != 0.0).unwrap_or(true),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}
