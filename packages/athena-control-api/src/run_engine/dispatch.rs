//! Prepare, resolve, reuse, and queue executable runtime attempts.
//!
//! Ownership boundary: this module orchestrates the per-attempt dispatch
//! pipeline but owns no durable decisions or SQL. It leans on
//! `athena_core_control` pure functions (`materialized_dependency_node_ids`, `materialized_required_output_names`,
//! `materialized_effective_cache_key`, `plan_node_resolution`)
//! and the store commands (`resolve_compute_pool_by_ref`, `mark_attempt_context_pending`,
//! `transition_attempt_status`, `apply_cached_output_reuse`, `queue_prepared_attempt`).
//! Placement projection and seeded-output resolution are composed from their
//! canonical sibling modules before the durable store command runs.

use athena_core_control::workflow_model::executable::{ExecutableNode, ExecutableWorkflow};
use athena_core_control::{
    materialized_dependency_node_ids, materialized_dependency_output_references,
    materialized_effective_cache_key, plan_node_resolution, AttemptStatus,
    EffectiveCacheDependencyAttemptState, EffectiveCacheDependencyOutputState,
    MaterializedOutputReference, MaterializedRequiredOutputAttemptState, ResolutionAction,
    ResolutionFacts, ResolutionPolicy,
};
use athena_core_control_service::store::{
    AttemptProjectionRow, AttemptStatusUpdate, PgCoreControlStore, PreparedAttemptQueueUpdate,
    StoreError,
};
use serde_json::{Map, Value};
use uuid::Uuid;

use super::placement::{self, PlacementIntent};
use super::values;
use super::RunEngineError;

const PENDING_MESSAGE: &str = "Waiting for runner capacity";

/// Outcome of preparing an attempt: either a fully-prepared executable, or an
/// already-handled recoverable outcome carrying the progress flag to return.
pub(super) enum Preparation {
    Prepared(Box<PreparedAttempt>),
    Handled(bool),
}

#[derive(Debug)]
pub(super) struct PreparedAttempt {
    compute_pool_id: Uuid,
    placement_intent: PlacementIntent,
    environment: Value,
    config: Value,
    worker_inputs: Map<String, Value>,
    effective_cache_key: String,
    required_output_names: Vec<String>,
}

/// Prepare an executable attempt: placement, pool resolution, worker inputs,
/// dependency/required-output derivation, and effective cache key.
async fn prepare_executable_attempt(
    data_plane: &crate::data_plane::DataPlaneState,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    principal_user_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
    safety: crate::config::ExpansionSafetyLimits,
) -> Result<Preparation, RunEngineError> {
    let node_id = attempt.node_id.as_str();
    let Some(materialized_node) = attempt.materialized_node.as_ref() else {
        return mark_context_pending(
            store,
            attempt,
            format!("Node '{node_id}' is missing materialized state"),
        )
        .await;
    };

    let placement_intent = match placement::placement_intent_for_node(node_id, materialized_node) {
        Ok(intent) => intent,
        Err(message) => return fail_attempt(store, run_id, attempt, None, message).await,
    };

    let resolved_pool =
        athena_core_control_service::store::compute_pools::resolve_compute_pool_by_ref(
            store.pool(),
            lab_id,
            &placement_intent.pool_scope,
            &placement_intent.pool_name,
            principal_user_id,
        )
        .await;
    let compute_pool_id = match resolved_pool {
        Ok(pool) => pool.id,
        Err(error @ (StoreError::Validation(_) | StoreError::NotFound { .. })) => {
            let message = format!(
                "Unknown compute pool '{}/{}': {error}",
                placement_intent.pool_scope, placement_intent.pool_name
            );
            return mark_context_pending(store, attempt, message).await;
        }
        Err(error) => return Err(error.into()),
    };

    let leaf = materialized_node.leaf().ok_or_else(|| {
        StoreError::Internal("worker dispatch requires an executable leaf".into())
    })?;
    let worker_inputs = match values::evaluate_resolution_inputs(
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
            return fail_attempt(store, run_id, attempt, Some(compute_pool_id), message).await;
        }
    };

    let dependency_node_ids = materialized_dependency_node_ids(Some(materialized_node), None);
    let required_output_names = required_output_names(store, compiled_plan, attempt).await?;
    let effective_cache_key = effective_cache_key(
        store,
        run_id,
        materialized_node,
        &worker_inputs,
        &dependency_node_ids,
    )
    .await?;

    Ok(Preparation::Prepared(Box::new(PreparedAttempt {
        compute_pool_id,
        placement_intent,
        environment: athena_core_control::workflow_compile_native::project_environment(
            &leaf.environment,
        ),
        config: Value::Object(leaf.config.clone()),
        worker_inputs,
        effective_cache_key,
        required_output_names,
    })))
}

/// Dispatch a leaf/graph-call attempt via its policy resolution
/// (`dispatch_policy_executable_attempt` parity).
pub(super) async fn dispatch_policy_executable_attempt(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    principal_user_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
    safety: crate::config::ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let policy = ResolutionPolicy::for_node(attempt.materialized_node.as_ref())
        .map_err(StoreError::Validation)?;
    let plan = plan_node_resolution(policy, ResolutionFacts::default());
    if plan.action == ResolutionAction::ResolveSeed {
        return apply_seeded_attempt(store, run_id, lab_id, compiled_plan, attempt).await;
    }
    let prepared = match prepare_executable_attempt(
        publication.data_plane,
        store,
        run_id,
        lab_id,
        principal_user_id,
        compiled_plan,
        attempt,
        safety,
    )
    .await?
    {
        Preparation::Handled(progress) => return Ok(progress),
        Preparation::Prepared(prepared) => prepared,
    };

    let plan = plan_node_resolution(
        policy,
        ResolutionFacts {
            effective_cache_key: Some(&prepared.effective_cache_key),
            required_output_names: &prepared.required_output_names,
            ..Default::default()
        },
    );
    match plan.action {
        ResolutionAction::LookupCache => {
            // The store resolves and applies the cache plan in one transaction.
            // A confirmed miss or incomplete output set falls back to execution.
            if apply_cached_reuse(store, attempt, &prepared).await? {
                return Ok(true);
            }
            queue_prepared_attempt(publication, store, lab_id, attempt, &prepared).await
        }
        ResolutionAction::Execute => {
            queue_prepared_attempt(publication, store, lab_id, attempt, &prepared).await
        }
        _ => unreachable!(
            "prepared execution has a cache identity; seeds resolve before preparation"
        ),
    }
}

pub(super) async fn apply_seeded_attempt(
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
) -> Result<bool, RunEngineError> {
    let required_output_names = required_output_names(store, compiled_plan, attempt).await?;
    let code_sha = attempt
        .materialized_node
        .as_ref()
        .map(|node| node.code_ref.commit_sha.as_str());
    super::seeds::apply_seeded_reuse_for_attempt(
        store,
        run_id,
        lab_id,
        attempt,
        None,
        &required_output_names,
        code_sha,
    )
    .await
    .map_err(Into::into)
}

async fn apply_cached_reuse(
    store: &PgCoreControlStore,
    attempt: &AttemptProjectionRow,
    prepared: &PreparedAttempt,
) -> Result<bool, RunEngineError> {
    let node_inputs = Value::Object(prepared.worker_inputs.clone());
    let request_id = super::engine_request_id(
        "cached-reuse",
        attempt.execution_attempt_id,
        format!("{}:{prepared:?}", super::attempt_phase(attempt)),
    );
    let outcome = match store
        .apply_cached_output_reuse(
            crate::execution_value_delivery::validate_output_projection,
            &request_id,
            attempt.execution_attempt_id,
            Some(prepared.effective_cache_key.as_str()),
            &prepared.required_output_names,
            &node_inputs,
            prepared.placement_intent.commit_sha.as_deref(),
            Some(prepared.compute_pool_id),
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(StoreError::Validation(message)) => {
            return fail_attempt(
                store,
                attempt.run_id,
                attempt,
                Some(prepared.compute_pool_id),
                message,
            )
            .await
            .map(|_| true);
        }
        Err(error) => return Err(error.into()),
    };
    Ok(outcome.attempt.is_some())
}

async fn queue_prepared_attempt(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    lab_id: Uuid,
    attempt: &AttemptProjectionRow,
    prepared: &PreparedAttempt,
) -> Result<bool, RunEngineError> {
    let worker_inputs = match super::publication::prepare_worker_inputs(
        publication,
        store,
        lab_id,
        attempt,
        &prepared.worker_inputs,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(super::publication::PublishError::Infrastructure(error)) => return Err(error),
        Err(super::publication::PublishError::Failure { message, .. }) => {
            return match fail_attempt(
                store,
                attempt.run_id,
                attempt,
                Some(prepared.compute_pool_id),
                message,
            )
            .await?
            {
                Preparation::Handled(progress) => Ok(progress),
                Preparation::Prepared(_) => unreachable!("failure has no prepared attempt"),
            };
        }
    };
    let node_environment =
        placement::apply_intent_to_environment(&prepared.environment, &prepared.placement_intent);
    let request_id = super::engine_request_id(
        "queue",
        attempt.execution_attempt_id,
        format!("{}:{prepared:?}", super::attempt_phase(attempt)),
    );
    let outcome = store
        .queue_prepared_attempt(
            &request_id,
            attempt.execution_attempt_id,
            prepared.compute_pool_id,
            PreparedAttemptQueueUpdate {
                input_uploads: worker_inputs.uploads,
                input_sources: worker_inputs.sources,
                effective_cache_key: Some(prepared.effective_cache_key.clone()),
                node_config: Some(prepared.config.clone()),
                node_inputs: Some(Value::Object(worker_inputs.values)),
                executable_environment: Some(prepared.environment.clone()),
                node_environment,
                placement_backends: prepared.placement_intent.backends.clone(),
                queue_timeout_seconds: prepared.placement_intent.placement.queue_timeout_seconds,
                priority: prepared.placement_intent.placement.priority,
                error_message: Some(PENDING_MESSAGE.to_string()),
            },
        )
        .await?;
    Ok(!outcome.idempotent_replay)
}

/// Output requirements are lexical: the root workflow, the current fragment,
/// or a runtime call's declared return contract. Historical loop generations
/// and other map items cannot refer into this fragment's private node names.
pub(super) async fn required_output_names(
    store: &PgCoreControlStore,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
) -> Result<Vec<String>, StoreError> {
    if attempt.parent_attempt_id.is_none() && attempt.runtime_call_id.is_none() {
        let states = compiled_plan
            .execution
            .values()
            .map(|node| MaterializedRequiredOutputAttemptState {
                materialized_node: Some(node.clone()),
                expansion_state: None,
            })
            .collect::<Vec<_>>();
        return Ok(athena_core_control::materialized_required_output_names(
            &attempt.node_id,
            &compiled_plan.workflow_spec.ir.outputs,
            &states,
        ));
    };
    store.attempt_required_output_names(attempt).await
}

pub(super) async fn effective_cache_key(
    store: &PgCoreControlStore,
    run_id: Uuid,
    materialized_node: &ExecutableNode,
    worker_inputs: &Map<String, Value>,
    dependency_node_ids: &[String],
) -> Result<String, StoreError> {
    let dependencies = store
        .get_run_attempts_by_node_ids(run_id, dependency_node_ids)
        .await?;
    let by_node: std::collections::HashMap<&str, &AttemptProjectionRow> = dependencies
        .iter()
        .map(|attempt| (attempt.node_id.as_str(), attempt))
        .collect();
    let mut sorted_dependencies = dependency_node_ids.to_vec();
    sorted_dependencies.sort();
    let dependency_attempts: Vec<EffectiveCacheDependencyAttemptState> = sorted_dependencies
        .iter()
        .map(|dependency_node_id| EffectiveCacheDependencyAttemptState {
            node_id: dependency_node_id.clone(),
            effective_cache_key: by_node
                .get(dependency_node_id.as_str())
                .and_then(|attempt| attempt.effective_cache_key.clone()),
        })
        .collect();
    let mut dependency_outputs_by_occurrence = std::collections::BTreeMap::new();
    for reference in materialized_dependency_output_references(Some(materialized_node), None) {
        let output = match reference {
            MaterializedOutputReference::NodeOutput {
                node_id,
                output_name,
            } => match store
                .get_latest_execution_output(run_id, &node_id, &output_name)
                .await?
            {
                Some(output) => output,
                None if store
                    .is_allowed_failure_terminal_attempt(run_id, &node_id)
                    .await? =>
                {
                    continue;
                }
                None => {
                    return Err(StoreError::Validation(format!(
                        "Output '{node_id}.{output_name}' is not available for cache identity"
                    )));
                }
            },
            MaterializedOutputReference::ExecutionOutput {
                execution_output_id,
            } => {
                let output = store.get_execution_output(execution_output_id).await?;
                if output.deleted_at.is_some() {
                    return Err(StoreError::Validation(format!(
                        "Execution output '{execution_output_id}' is not available for cache identity"
                    )));
                }
                output
            }
        };
        dependency_outputs_by_occurrence.insert(
            output.execution_output_id,
            EffectiveCacheDependencyOutputState {
                node_id: output.node_id,
                output_name: output.output_name,
                execution_output_id: output.execution_output_id,
                output_generation_id: output.output_generation_id,
            },
        );
    }
    let dependency_outputs = dependency_outputs_by_occurrence
        .into_values()
        .collect::<Vec<_>>();
    let worker_inputs_value = Value::Object(worker_inputs.clone());
    materialized_effective_cache_key(
        materialized_node,
        Some(&worker_inputs_value),
        dependency_node_ids,
        &dependency_attempts,
        &dependency_outputs,
    )
    .map_err(StoreError::Validation)
}

pub(super) async fn mark_context_pending(
    store: &PgCoreControlStore,
    attempt: &AttemptProjectionRow,
    message: String,
) -> Result<Preparation, RunEngineError> {
    let request_id = super::engine_request_id(
        "context-pending",
        attempt.execution_attempt_id,
        format!("{}:{message}", super::attempt_phase(attempt)),
    );
    let outcome = store
        .mark_attempt_context_pending(&request_id, attempt.execution_attempt_id, message)
        .await?;
    Ok(Preparation::Handled(outcome.changed))
}

/// Transition an attempt to FAILED with a message (recoverable; loop-safe).
/// An idempotent conflict (already terminal) is treated as handled.
pub(super) async fn fail_attempt(
    store: &PgCoreControlStore,
    run_id: Uuid,
    attempt: &AttemptProjectionRow,
    compute_pool_id: Option<Uuid>,
    message: String,
) -> Result<Preparation, RunEngineError> {
    let request_id = super::engine_request_id(
        "fail",
        attempt.execution_attempt_id,
        format!(
            "{}:{compute_pool_id:?}:{message}",
            super::attempt_phase(attempt)
        ),
    );
    let update = AttemptStatusUpdate {
        error_message: Some(message),
        resolution: None,
        effective_cache_key: None,
        outputs: Vec::new(),
        workspace_id: None,
        compute_endpoint_id: None,
        compute_pool_id,
        clear_dispatch_claim: false,
    };
    match store
        .transition_attempt_status(
            &request_id,
            run_id,
            &attempt.node_id,
            attempt.attempt_number,
            attempt.status,
            AttemptStatus::Failed,
            update,
        )
        .await
    {
        Ok(_) | Err(StoreError::Conflict(_)) => Ok(Preparation::Handled(true)),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cache_source_deleted_after_selection_queues_ordinary_execution() {
        let Some(source) = crate::run_engine::test_support::fixture(false).await else {
            return;
        };
        let state = crate::data_plane::DataPlaneState::default();
        let attempts = source.store.list_run_attempts(source.run_id).await.unwrap();
        dispatch_policy_executable_attempt(
            &super::super::publication::PublicationServices { data_plane: &state, storage_policy: athena_core_control_service::store::storage_usage::StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap() },
            &source.store,
            source.run_id,
            source.lab_id,
            source.user_id,
            &source.plan,
            &attempts[0],
            Default::default(),
        )
        .await
        .unwrap();
        let prepared = source.attempt("producer").await;
        let source_output = source
            .complete_producer(prepared.effective_cache_key.as_deref())
            .await;
        let target = source.sibling().await;
        let target_attempt = target.attempt("producer").await;
        let plan = target
            .store
            .cached_output_reuse_plan(
                target_attempt.execution_attempt_id,
                prepared.effective_cache_key.as_deref(),
                &[],
            )
            .await
            .unwrap();
        assert!(plan.is_reusable);

        let mut blocker = target.store.pool().begin().await.unwrap();
        let blocker_pid = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"pid!\"")
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        // Pause reuse before it acquires team storage ownership, so source
        // deletion can commit in the canonical Run -> team -> source order.
        sqlx::query_scalar!(
            "SELECT id FROM runs WHERE id = $1 FOR UPDATE",
            target.run_id
        )
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
        let dispatch = tokio::spawn({
            let store = target.store.clone();
            let state = state.clone();
            let compiled = target.plan.clone();
            let run_id = target.run_id;
            let lab_id = target.lab_id;
            let user_id = target.user_id;
            async move {
                let attempts = store.list_run_attempts(run_id).await.unwrap();
                dispatch_policy_executable_attempt(
                    &super::super::publication::PublicationServices { data_plane: &state, storage_policy: athena_core_control_service::store::storage_usage::StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap() },
                    &store,
                    run_id,
                    lab_id,
                    user_id,
                    &compiled,
                    &attempts[0],
                    Default::default(),
                )
                .await
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let blocked = sqlx::query_scalar!(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS \"blocked!\"", blocker_pid)
                    .fetch_one(source.store.pool()).await.unwrap();
                if blocked { break; }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        source
            .store
            .tombstone_execution_outputs(
                &format!("cache-race-delete-{}", Uuid::new_v4()),
                vec![source_output],
                "cache invalidation".into(),
            )
            .await
            .unwrap();
        blocker.commit().await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(10), dispatch)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        );
        let queued = target.attempt("producer").await;
        assert_eq!(
            queued.status,
            athena_core_control::AttemptStatus::PendingPlacement
        );
        assert_eq!(queued.resolution.as_deref(), Some("executed"));
        assert_eq!(queued.system_retry_count, Some(0));
        assert_eq!(
            target.store.get_run_status(target.run_id).await.unwrap(),
            athena_core_control::RunStatus::Running
        );
        assert!(target
            .store
            .list_execution_outputs(target.run_id, None, false)
            .await
            .unwrap()
            .is_empty());
    }
}
