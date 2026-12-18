//! Expander-attempt execution and closeout
//! (`execution_expander_runtime_service` parity).
//!
//! An expander is a workflow node whose execution is ENGINE-side: instead of
//! dispatching a block, it compiles a fragment `WorkflowSpec` into child
//! attempts and later aggregates their outputs.
//!
//!   * **branch** — evaluate the condition, expand `then_ir`/`else_ir`.
//!   * **map** — evaluate the collection, expand `body_ir` once per item
//!     (`node[i]/...` children), aggregate per-output value lists on closeout.
//!   * **loop** — evaluate the state bindings, expand `body_ir` per iteration
//!     (`node/iter_N/...`), re-evaluate `continue_condition` against the
//!     rewritten `next_state` on each closeout, publish the final state.
//!   * **static graph call** — load the referenced workflow's spec from the
//!     published snapshot and expand it.
//!   * **adaptive leaf completion** — materialize the first-class fragment
//!     returned by an ordinary block execution.
//!
//! Ownership boundary: the store owns the role/dependency/child closeout
//! decisions and every durable mutation; `athena_core_control` owns fragment
//! rewriting/materialization and the fragment-spec decisions; this module
//! sequences them. Expansion state is stored separately on the attempt
//! through the atomic expansion-apply command.

use athena_core_control::cross_repo::{
    collect_native_code_selectors, CodeRef, NativeCrossRepoResolution,
};
use athena_core_control::runtime_input::RuntimeInput;
use athena_core_control::workflow_fragments_native::{
    materialize_workflow_fragment, rewrite_loop_next_state_expressions,
    NativeFragmentMaterializeRequest, NativeMaterializedFragment,
};
use athena_core_control::workflow_model::executable::{
    expression_bindings, named_expressions, ExecutableExpander, ExecutableNode, ExecutableWorkflow,
};
use athena_core_control::workflow_model::{
    NamedValueExpression, ValueExpression, WorkflowInterface, WorkflowSpec, WorkflowValidationMode,
};
use athena_core_control::{
    attempt_runtime_state_update_accepted_statuses, materialized_branch_fragment_spec,
    materialized_dependency_node_ids, materialized_loop_fragment_spec,
    materialized_map_fragment_spec, plan_node_resolution, AttemptExpansionState,
    AttemptMapExpansionItem, AttemptStatus, BlockCompletion, ExpanderChildCloseoutAction,
    ExpanderDependencyCloseoutAction, MaterializedAttemptRole, MaterializedAttemptRoleAction,
    ResolutionAction, ResolutionFacts, ResolutionPolicy,
};
use athena_core_control_service::store::{
    AttemptExpansionApply, AttemptProjectionRow, AttemptRuntimeStateUpdate, AttemptStatusUpdate,
    ExecutionOutputOwner, InitialAttemptSpec, PgCoreControlStore, StoreError,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::config::ExpansionSafetyLimits;

use super::dispatch::{self, Preparation};
use super::publication::{self, PublishError, PublishedOutputs};
use super::values::{self, EvalMode};
use super::RunEngineError;

#[path = "expander_map.rs"]
mod map;
use map::expand_map;

/// Resolve a fragment's explicit code selectors against published snapshots.
/// The inner `Err(String)` fails the expanding attempt.
async fn fragment_cross_repo_resolutions(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    workflow_spec: &WorkflowSpec,
) -> Result<Result<BTreeMap<String, NativeCrossRepoResolution>, String>, StoreError> {
    // Nested branch/map/loop bodies are separate future expansions. Resolve
    // only selectors materialized by this fragment so an unchosen or
    // not-yet-expanded body cannot fail its parent.
    let selectors = collect_native_code_selectors(&workflow_spec.ir.nodes, false);
    if selectors.is_empty() {
        return Ok(Ok(BTreeMap::new()));
    }
    crate::code_resolution::resolve_runnable_cross_repo_selectors(store, lab_id, &selectors).await
}

/// Tick one expander attempt. Returns `true` when a durable mutation happened
/// (progress), `false` when the attempt is waiting. Store and transient
/// storage-read errors propagate to the Run loop.
#[allow(clippy::too_many_arguments)]
pub(super) async fn tick_expander_attempt(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    principal_user_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let adaptive_leaf = attempt
        .materialized_node
        .as_ref()
        .is_some_and(|node| node.leaf().is_some())
        && attempt_has_adaptive_expansion(
            attempt.pending_expansion.as_ref(),
            attempt.expansion_state.as_ref(),
        );
    if !adaptive_leaf {
        let request_id = super::engine_request_id(
            "expander-role",
            attempt.execution_attempt_id,
            super::attempt_phase(attempt),
        );
        let role_decision = store
            .materialized_attempt_role_for_attempt(
                &request_id,
                attempt.execution_attempt_id,
                MaterializedAttemptRole::Expander,
            )
            .await?;
        if role_decision.action == MaterializedAttemptRoleAction::Fail {
            return Ok(true);
        }

        if let Err(message) = validate_persisted_expander_ancestry(
            attempt.materialized_node.as_ref(),
            &attempt.node_id,
        ) {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    }

    if let Some(expansion_state) = attempt.expansion_state.as_ref() {
        return tick_expanded_attempt(
            publication,
            store,
            run_id,
            lab_id,
            compiled_plan,
            attempt,
            expansion_state,
            safety,
        )
        .await;
    }
    tick_unexpanded_attempt(
        publication,
        store,
        run_id,
        lab_id,
        principal_user_id,
        compiled_plan,
        attempt,
        safety,
    )
    .await
}

fn validate_persisted_expander_ancestry(
    materialized_node: Option<&ExecutableNode>,
    node_id: &str,
) -> Result<(), String> {
    let materialized_node = materialized_node
        .ok_or_else(|| format!("Expander node '{node_id}' is missing materialized state"))?;
    athena_core_control::materialized_expansion_ancestry(
        materialized_node,
        &format!("Expander node '{node_id}'"),
    )
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
async fn tick_unexpanded_attempt(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    principal_user_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let policy = ResolutionPolicy::for_node(attempt.materialized_node.as_ref())
        .map_err(StoreError::Validation)?;
    if plan_node_resolution(policy, ResolutionFacts::default()).action
        == ResolutionAction::ResolveSeed
    {
        return dispatch::apply_seeded_attempt(store, run_id, lab_id, compiled_plan, attempt).await;
    }
    let request_id = super::engine_request_id(
        "expander-dep-closeout",
        attempt.execution_attempt_id,
        super::attempt_phase(attempt),
    );
    let dependency_decision = store
        .expander_dependency_closeout_for_attempt(&request_id, attempt.execution_attempt_id)
        .await?;
    match dependency_decision.action {
        ExpanderDependencyCloseoutAction::Skip => return Ok(true),
        ExpanderDependencyCloseoutAction::Continue => {}
        ExpanderDependencyCloseoutAction::Wait => return Ok(false),
    }

    let Some(materialized_node) = attempt.materialized_node.clone() else {
        return fail_attempt(
            store,
            run_id,
            attempt,
            format!(
                "Expander node '{}' is missing materialized state",
                attempt.node_id
            ),
        )
        .await
        .map(|_| true);
    };
    let code_ref = materialized_node.code_ref.clone();
    let code_sha = code_ref.commit_sha.clone();
    let root_inputs = root_input_values(compiled_plan);

    if let Some(pending_completion) =
        pending_adaptive_completion(attempt.pending_expansion.as_ref())
    {
        let completion = match pending_completion {
            Ok(completion) => completion,
            Err(message) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        };
        let BlockCompletion::Expansion { ir } = completion else {
            return fail_attempt(
                store,
                run_id,
                attempt,
                "Adaptive expansion marker must contain an expansion completion".to_string(),
            )
            .await
            .map(|_| true);
        };
        let output_names = ir
            .outputs
            .iter()
            .map(|output| output.name.clone())
            .collect();
        let workflow_spec = match WorkflowSpec::try_new(
            WorkflowInterface {
                inputs: Vec::new(),
                outputs: output_names,
            },
            ir,
            WorkflowValidationMode::AdaptiveComplete,
        ) {
            Ok(spec) => spec,
            Err(message) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true)
            }
        };
        return expand_and_apply(
            publication,
            store,
            run_id,
            lab_id,
            &compiled_plan.execution_policies,
            &compiled_plan.config_overrides,
            attempt,
            FragmentExpansionKind::AdaptiveCall,
            &code_ref,
            Some(&code_sha),
            &workflow_spec,
            &attempt.node_id,
            &[],
            &materialized_node,
            &root_inputs,
            attempt.effective_cache_key.as_deref(),
            "Expanded adaptive block completion",
            safety,
        )
        .await;
    }

    let kind = materialized_node.expander().ok_or_else(|| {
        StoreError::Internal(format!(
            "Expander '{}' has no expansion kind",
            attempt.node_id
        ))
    })?;

    // Prepare: pool resolution + expander cache inputs → effective cache key.
    let prepared = match prepare_expander_execution(
        publication.data_plane,
        store,
        run_id,
        lab_id,
        principal_user_id,
        compiled_plan,
        attempt,
        &materialized_node,
        safety,
    )
    .await?
    {
        PreparedExpander::Prepared(prepared) => prepared,
        PreparedExpander::Handled(progress) => return Ok(progress),
    };

    let plan = plan_node_resolution(
        policy,
        ResolutionFacts {
            effective_cache_key: Some(&prepared.effective_cache_key),
            required_output_names: &prepared.required_output_names,
            ..Default::default()
        },
    );
    if plan.action == ResolutionAction::LookupCache {
        let request_id = super::engine_request_id(
            "cached-reuse",
            attempt.execution_attempt_id,
            format!(
                "{}:{}:{}:{:?}:{code_sha:?}",
                super::attempt_phase(attempt),
                prepared.compute_pool_id,
                prepared.effective_cache_key,
                prepared.required_output_names,
            ),
        );
        let outcome = match store
            .apply_cached_output_reuse(
                crate::execution_value_delivery::validate_output_projection,
                &request_id,
                attempt.execution_attempt_id,
                Some(prepared.effective_cache_key.as_str()),
                &prepared.required_output_names,
                &prepared.node_inputs,
                Some(&code_sha),
                Some(prepared.compute_pool_id),
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(StoreError::Validation(message)) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
            Err(error) => return Err(error.into()),
        };
        if outcome.attempt.is_some() {
            return Ok(true);
        }
    }

    match kind {
        ExecutableExpander::Call { workflow_key } => {
            let workflow_spec =
                match referenced_workflow_spec(store, lab_id, &code_ref, workflow_key).await? {
                    Ok(spec) => spec,
                    Err(message) => {
                        return fail_attempt(store, run_id, attempt, message)
                            .await
                            .map(|_| true);
                    }
                };
            let input_bindings = named_expressions(&materialized_node.input_exprs);
            expand_and_apply(
                publication,
                store,
                run_id,
                lab_id,
                &compiled_plan.execution_policies,
                &compiled_plan.config_overrides,
                attempt,
                FragmentExpansionKind::Call,
                &code_ref,
                Some(&code_sha),
                &workflow_spec,
                &attempt.node_id,
                &input_bindings,
                &materialized_node,
                &root_inputs,
                Some(&prepared.effective_cache_key),
                "Expanded static workflow call",
                safety,
            )
            .await
        }
        ExecutableExpander::Branch { condition, .. } => {
            expand_branch(
                publication,
                store,
                run_id,
                lab_id,
                &compiled_plan.execution_policies,
                &compiled_plan.config_overrides,
                attempt,
                &materialized_node,
                condition,
                &code_ref,
                Some(&code_sha),
                &root_inputs,
                &prepared.effective_cache_key,
                safety,
            )
            .await
        }
        ExecutableExpander::Map { .. } => {
            expand_map(
                publication,
                store,
                run_id,
                lab_id,
                &compiled_plan.execution_policies,
                &compiled_plan.config_overrides,
                attempt,
                &materialized_node,
                &code_ref,
                Some(&code_sha),
                &root_inputs,
                &prepared.effective_cache_key,
                safety,
            )
            .await
        }
        ExecutableExpander::Loop { .. } => {
            expand_loop(
                publication,
                store,
                run_id,
                lab_id,
                &compiled_plan.execution_policies,
                &compiled_plan.config_overrides,
                attempt,
                &materialized_node,
                &code_ref,
                Some(&code_sha),
                &root_inputs,
                &prepared.effective_cache_key,
                safety,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// Unexpanded arms
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn expand_branch(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    attempt: &AttemptProjectionRow,
    materialized_node: &ExecutableNode,
    condition_expr: &ValueExpression,
    code_ref: &CodeRef,
    code_sha: Option<&str>,
    root_inputs: &Map<String, Value>,
    effective_cache_key: &str,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let condition = match values::evaluate_expr(
        Some(publication.data_plane),
        store,
        run_id,
        condition_expr,
        root_inputs,
        EvalMode::Control,
        safety.max_control_value_bytes,
    )
    .await
    {
        Ok(value) => value_truthy(&value),
        Err(error @ (RunEngineError::Store(_) | RunEngineError::TransientStorageOperation(_))) => {
            return Err(error)
        }
        Err(RunEngineError::Validation(message)) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let fragment_spec = match materialized_branch_fragment_spec(Some(materialized_node), condition)
    {
        Ok(spec) => spec,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    expand_and_apply(
        publication,
        store,
        run_id,
        lab_id,
        execution_policies,
        config_overrides,
        attempt,
        FragmentExpansionKind::Branch,
        code_ref,
        code_sha,
        &fragment_spec.workflow_spec,
        &attempt.node_id.clone(),
        &[],
        materialized_node,
        root_inputs,
        Some(effective_cache_key),
        "Expanded branch",
        safety,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn expand_loop(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    attempt: &AttemptProjectionRow,
    materialized_node: &ExecutableNode,
    code_ref: &CodeRef,
    code_sha: Option<&str>,
    root_inputs: &Map<String, Value>,
    effective_cache_key: &str,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let Some(ExecutableExpander::Loop {
        state: state_exprs,
        continue_condition: continue_expr,
        ..
    }) = materialized_node.expander()
    else {
        return fail_attempt(
            store,
            run_id,
            attempt,
            format!(
                "Loop node '{}' is missing continue_condition",
                attempt.node_id
            ),
        )
        .await
        .map(|_| true);
    };
    let mut state_values = BTreeMap::new();
    for (state_name, state_expr) in state_exprs {
        match values::evaluate_input(
            Some(publication.data_plane),
            store,
            run_id,
            state_expr,
            root_inputs,
            safety.max_control_value_bytes,
        )
        .await
        {
            Ok(value) => {
                state_values.insert(state_name.clone(), value);
            }
            Err(
                error @ (RunEngineError::Store(_) | RunEngineError::TransientStorageOperation(_)),
            ) => return Err(error),
            Err(RunEngineError::Validation(message)) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        }
    }
    let continue_condition = match evaluate_loop_condition(
        publication.data_plane,
        store,
        run_id,
        &continue_expr,
        &state_values,
        safety.max_control_value_bytes,
    )
    .await
    {
        Ok(value) => value_truthy(&value),
        Err(error @ (RunEngineError::Store(_) | RunEngineError::TransientStorageOperation(_))) => {
            return Err(error)
        }
        Err(RunEngineError::Validation(message)) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    if !continue_condition {
        // The loop never runs: its outputs are the initial state values.
        let published = match publication::publish_outputs_from_values(
            publication,
            store,
            ExecutionOutputOwner::Attempt(attempt.execution_attempt_id),
            lab_id,
            run_id,
            &attempt.node_id,
            &state_values,
            Some(effective_cache_key),
            code_sha,
        )
        .await
        {
            Ok(published) => published,
            Err(PublishError::Infrastructure(error)) => return Err(error),
            Err(PublishError::Failure { message, .. }) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        };
        return succeed_with_published(
            store,
            run_id,
            attempt,
            Some(effective_cache_key),
            published,
        )
        .await;
    }

    expand_loop_iteration(
        store,
        run_id,
        lab_id,
        execution_policies,
        config_overrides,
        attempt,
        materialized_node,
        code_ref,
        0,
        &state_values,
        safety,
    )
    .await
}

/// Expand one loop iteration's body and record the iteration's expansion
/// state (shared by the first expansion and every re-expansion on closeout).
#[allow(clippy::too_many_arguments)]
async fn expand_loop_iteration(
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    attempt: &AttemptProjectionRow,
    materialized_node: &ExecutableNode,
    code_ref: &CodeRef,
    iteration: u64,
    state_values: &BTreeMap<String, RuntimeInput>,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let fragment_spec = match materialized_loop_fragment_spec(Some(materialized_node)) {
        Ok(spec) => spec,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let snapshot = match snapshot_for_code_ref(store, lab_id, code_ref).await? {
        Ok(snapshot) => snapshot,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let cross_repo =
        match fragment_cross_repo_resolutions(store, lab_id, &fragment_spec.workflow_spec).await? {
            Ok(cross_repo) => cross_repo,
            Err(message) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        };
    let bindings = state_values
        .iter()
        .map(|(name, input)| NamedValueExpression {
            name: name.clone(),
            value: input.expression(),
        })
        .collect::<Vec<_>>();
    let expansion_ancestry =
        match expansion_ancestry_for_completion(materialized_node, &attempt.node_id) {
            Ok(ancestry) => ancestry,
            Err(message) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        };
    let fragment = match materialize_workflow_fragment(&NativeFragmentMaterializeRequest {
        discovery_snapshot: &snapshot,
        workflow_spec: &fragment_spec.workflow_spec,
        node_id_prefix: &format!("{}/iter_{iteration}", attempt.node_id),
        input_bindings: &bindings,
        execution_policies,
        config_overrides,
        code_ref,
        cross_repo: &cross_repo,
        expansion_ancestry: &expansion_ancestry,
        validation_mode: WorkflowValidationMode::InlineBoundary,
    }) {
        Ok(fragment) => fragment,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let (child_specs, child_ids) = child_specs_and_ids(attempt, &fragment)?;
    let binding_map = bindings
        .iter()
        .map(|binding| (binding.name.clone(), binding.value.clone()))
        .collect::<BTreeMap<_, _>>();
    let rewritten_next_state = rewrite_loop_next_state_expressions(
        &fragment_spec.next_state,
        &binding_map,
        &fragment.node_id_rewrites,
    );
    let rewritten_outputs = expression_bindings(&fragment.rewritten_outputs);
    let rewritten_next_state = expression_bindings(&rewritten_next_state);
    apply_expansion(
        store,
        run_id,
        attempt,
        child_specs,
        AttemptExpansionState::Loop {
            iteration,
            child_node_ids: child_ids,
            output_exprs: rewritten_outputs,
            next_state: rewritten_next_state,
        },
        attempt.effective_cache_key.clone(),
        format!("Expanded loop iteration {iteration}"),
        safety,
    )
    .await?;
    Ok(true)
}

fn attempt_has_adaptive_expansion(
    pending_expansion: Option<&Value>,
    expansion_state: Option<&AttemptExpansionState>,
) -> bool {
    pending_expansion.is_some() || expansion_state.is_some()
}

fn pending_adaptive_completion(value: Option<&Value>) -> Option<Result<BlockCompletion, String>> {
    let value = value?;
    Some(
        BlockCompletion::from_value(value)
            .map_err(|error| format!("Persisted adaptive block completion is invalid: {error}")),
    )
}

pub(super) fn expansion_ancestry_for_completion(
    materialized_node: &ExecutableNode,
    node_id: &str,
) -> Result<Vec<athena_core_control::ExpansionIdentity>, String> {
    athena_core_control::materialized_expansion_ancestry(
        materialized_node,
        &format!("Executable node '{node_id}'"),
    )
}

/// Expand one fragment spec and apply the result: record expansion state,
/// mark running when children exist, publish the fragment outputs and
/// succeed otherwise (`_apply_fragment_expansion_result` parity).
#[derive(Debug, Clone, Copy)]
enum FragmentExpansionKind {
    Branch,
    Call,
    AdaptiveCall,
}

#[allow(clippy::too_many_arguments)]
async fn expand_and_apply(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    attempt: &AttemptProjectionRow,
    kind: FragmentExpansionKind,
    code_ref: &CodeRef,
    code_sha: Option<&str>,
    workflow_spec: &WorkflowSpec,
    node_id_prefix: &str,
    input_bindings: &[NamedValueExpression],
    materialized_node: &ExecutableNode,
    root_inputs: &Map<String, Value>,
    effective_cache_key: Option<&str>,
    running_message: &str,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let snapshot = match snapshot_for_code_ref(store, lab_id, code_ref).await? {
        Ok(snapshot) => snapshot,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let cross_repo = match fragment_cross_repo_resolutions(store, lab_id, workflow_spec).await? {
        Ok(cross_repo) => cross_repo,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let expansion_ancestry =
        match expansion_ancestry_for_completion(materialized_node, &attempt.node_id) {
            Ok(ancestry) => ancestry,
            Err(message) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        };
    let fragment = match materialize_workflow_fragment(&NativeFragmentMaterializeRequest {
        discovery_snapshot: &snapshot,
        workflow_spec,
        node_id_prefix,
        input_bindings,
        execution_policies,
        config_overrides,
        code_ref,
        cross_repo: &cross_repo,
        expansion_ancestry: &expansion_ancestry,
        validation_mode: match kind {
            FragmentExpansionKind::Branch => WorkflowValidationMode::InlineBoundary,
            FragmentExpansionKind::Call => WorkflowValidationMode::Complete,
            FragmentExpansionKind::AdaptiveCall => WorkflowValidationMode::AdaptiveComplete,
        },
    }) {
        Ok(fragment) => fragment,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let (child_specs, child_ids) = child_specs_and_ids(attempt, &fragment)?;
    let rewritten_outputs = expression_bindings(&fragment.rewritten_outputs);

    if !child_ids.is_empty() {
        let expansion_state = match kind {
            FragmentExpansionKind::Branch => AttemptExpansionState::Branch {
                child_node_ids: child_ids,
                output_exprs: rewritten_outputs.clone(),
            },
            FragmentExpansionKind::Call | FragmentExpansionKind::AdaptiveCall => {
                AttemptExpansionState::Call {
                    child_node_ids: child_ids,
                    output_exprs: rewritten_outputs.clone(),
                }
            }
        };
        apply_expansion(
            store,
            run_id,
            attempt,
            child_specs,
            expansion_state,
            effective_cache_key
                .map(str::to_string)
                .or_else(|| attempt.effective_cache_key.clone()),
            running_message.to_string(),
            safety,
        )
        .await?;
        return Ok(true);
    }

    // An empty fragment succeeds immediately from its declared outputs.
    let published = match publication::publish_outputs_from_exprs(
        publication,
        store,
        ExecutionOutputOwner::Attempt(attempt.execution_attempt_id),
        lab_id,
        run_id,
        &attempt.node_id,
        &rewritten_outputs,
        root_inputs,
        effective_cache_key.or(attempt.effective_cache_key.as_deref()),
        code_sha,
        safety.max_control_value_bytes,
    )
    .await
    {
        Ok(published) => published,
        Err(PublishError::Infrastructure(error)) => return Err(error),
        Err(PublishError::Failure { message, .. }) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    succeed_with_published(store, run_id, attempt, effective_cache_key, published).await
}

// ---------------------------------------------------------------------------
// Expanded closeout
// ---------------------------------------------------------------------------

async fn tick_expanded_attempt(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
    expansion_state: &AttemptExpansionState,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let request_id = super::engine_request_id(
        "expander-child-closeout",
        attempt.execution_attempt_id,
        super::attempt_phase(attempt),
    );
    let closeout_decision = store
        .expander_child_closeout_for_attempt(&request_id, attempt.execution_attempt_id)
        .await?;
    match closeout_decision.action {
        // Fail/Skip closeouts are applied durably by the store command.
        ExpanderChildCloseoutAction::Fail | ExpanderChildCloseoutAction::Skip => return Ok(true),
        ExpanderChildCloseoutAction::Wait
            if !matches!(
                expansion_state,
                AttemptExpansionState::Map {
                    generation_complete: false,
                    ..
                }
            ) =>
        {
            return Ok(false)
        }
        ExpanderChildCloseoutAction::Wait | ExpanderChildCloseoutAction::Succeed => {}
    }

    let Some(materialized_node) = attempt.materialized_node.clone() else {
        return fail_attempt(
            store,
            run_id,
            attempt,
            format!(
                "Expander node '{}' is missing materialized state",
                attempt.node_id
            ),
        )
        .await
        .map(|_| true);
    };
    let code_ref = materialized_node.code_ref.clone();
    let code_sha = Some(code_ref.commit_sha.clone());
    let root_inputs = root_input_values(compiled_plan);

    match expansion_state.clone() {
        AttemptExpansionState::Map {
            generation_complete: false,
            ..
        } => {
            expand_map(
                publication,
                store,
                run_id,
                lab_id,
                &compiled_plan.execution_policies,
                &compiled_plan.config_overrides,
                attempt,
                &materialized_node,
                &code_ref,
                code_sha.as_deref(),
                &root_inputs,
                attempt.effective_cache_key.as_deref().unwrap_or_default(),
                safety,
            )
            .await
        }
        AttemptExpansionState::Map {
            generation_complete: true,
            next_index,
            ..
        } => {
            match map::collect_map_output_page(
                publication,
                store,
                run_id,
                lab_id,
                attempt,
                &materialized_node,
                &root_inputs,
                next_index,
                code_sha.as_deref(),
                safety,
            )
            .await
            {
                Ok(None) => Ok(true),
                Ok(Some(published)) => {
                    succeed_with_published(store, run_id, attempt, None, published).await
                }
                Err(PublishError::Infrastructure(error)) => Err(error),
                Err(PublishError::Failure { message, .. }) => {
                    fail_attempt(store, run_id, attempt, message)
                        .await
                        .map(|_| true)
                }
            }
        }
        AttemptExpansionState::Loop {
            iteration,
            next_state,
            ..
        } => {
            // Evaluate the iteration's rewritten next_state; continue or finish.
            let mut next_state_values = BTreeMap::new();
            for (state_name, state_expr) in next_state {
                let value = match values::evaluate_input(
                    Some(publication.data_plane),
                    store,
                    run_id,
                    &state_expr,
                    &root_inputs,
                    safety.max_control_value_bytes,
                )
                .await
                {
                    Ok(value) => value,
                    Err(
                        error @ (RunEngineError::Store(_)
                        | RunEngineError::TransientStorageOperation(_)),
                    ) => return Err(error),
                    Err(RunEngineError::Validation(message)) => {
                        return fail_attempt(store, run_id, attempt, message)
                            .await
                            .map(|_| true);
                    }
                };
                next_state_values.insert(state_name, value);
            }
            let Some(ExecutableExpander::Loop {
                continue_condition: continue_expr,
                ..
            }) = materialized_node.expander()
            else {
                return fail_attempt(
                    store,
                    run_id,
                    attempt,
                    format!(
                        "Loop node '{}' is missing continue_condition",
                        attempt.node_id
                    ),
                )
                .await
                .map(|_| true);
            };
            let continue_condition = match evaluate_loop_condition(
                publication.data_plane,
                store,
                run_id,
                &continue_expr,
                &next_state_values,
                safety.max_control_value_bytes,
            )
            .await
            {
                Ok(value) => value_truthy(&value),
                Err(
                    error @ (RunEngineError::Store(_)
                    | RunEngineError::TransientStorageOperation(_)),
                ) => return Err(error),
                Err(RunEngineError::Validation(message)) => {
                    return fail_attempt(store, run_id, attempt, message)
                        .await
                        .map(|_| true);
                }
            };
            if !continue_condition {
                let published = match publication::publish_outputs_from_values(
                    publication,
                    store,
                    ExecutionOutputOwner::Attempt(attempt.execution_attempt_id),
                    lab_id,
                    run_id,
                    &attempt.node_id,
                    &next_state_values,
                    attempt.effective_cache_key.as_deref(),
                    code_sha.as_deref(),
                )
                .await
                {
                    Ok(published) => published,
                    Err(PublishError::Infrastructure(error)) => return Err(error),
                    Err(PublishError::Failure { message, .. }) => {
                        return fail_attempt(store, run_id, attempt, message)
                            .await
                            .map(|_| true);
                    }
                };
                return succeed_with_published(store, run_id, attempt, None, published).await;
            }
            let Some(next_iteration) = iteration.checked_add(1) else {
                return fail_attempt(
                    store,
                    run_id,
                    attempt,
                    format!(
                        "Loop node '{}' exhausted its iteration counter",
                        attempt.node_id
                    ),
                )
                .await
                .map(|_| true);
            };
            let max_iterations = match materialized_loop_fragment_spec(Some(&materialized_node)) {
                Ok(spec) => spec.max_iterations,
                Err(message) => {
                    return fail_attempt(store, run_id, attempt, message)
                        .await
                        .map(|_| true);
                }
            };
            if max_iterations.is_some_and(|limit| next_iteration >= limit) {
                return fail_attempt(
                    store,
                    run_id,
                    attempt,
                    format!("Loop node '{}' exceeded max_iterations", attempt.node_id),
                )
                .await
                .map(|_| true);
            }
            expand_loop_iteration(
                store,
                run_id,
                lab_id,
                &compiled_plan.execution_policies,
                &compiled_plan.config_overrides,
                attempt,
                &materialized_node,
                &code_ref,
                next_iteration,
                &next_state_values,
                safety,
            )
            .await
        }
        // Branches and graph calls publish the fragment's declared outputs.
        AttemptExpansionState::Branch { output_exprs, .. }
        | AttemptExpansionState::Call { output_exprs, .. } => {
            let published = match publication::publish_outputs_from_exprs(
                publication,
                store,
                ExecutionOutputOwner::Attempt(attempt.execution_attempt_id),
                lab_id,
                run_id,
                &attempt.node_id,
                &output_exprs,
                &root_inputs,
                attempt.effective_cache_key.as_deref(),
                code_sha.as_deref(),
                safety.max_control_value_bytes,
            )
            .await
            {
                Ok(published) => published,
                Err(PublishError::Infrastructure(error)) => return Err(error),
                Err(PublishError::Failure { message, .. }) => {
                    return fail_attempt(store, run_id, attempt, message)
                        .await
                        .map(|_| true);
                }
            };
            succeed_with_published(store, run_id, attempt, None, published).await
        }
    }
}

#[path = "expander_support.rs"]
mod support;
use support::*;

#[cfg(test)]
mod tests;

/// Bind loop state as expressions so only operands used by the condition load data.
async fn evaluate_loop_condition(
    data_plane: &crate::data_plane::DataPlaneState,
    store: &PgCoreControlStore,
    run_id: Uuid,
    condition: &ValueExpression,
    state: &BTreeMap<String, RuntimeInput>,
    max_control_value_bytes: usize,
) -> Result<Value, RunEngineError> {
    use athena_core_control::workflow_fragments_native::substitute_value_expression;
    let bindings = state
        .iter()
        .map(|(name, input)| (name.clone(), input.expression()))
        .collect();
    let condition = substitute_value_expression(condition, &bindings);
    let input = values::evaluate_input(
        Some(data_plane),
        store,
        run_id,
        &condition,
        &Map::new(),
        max_control_value_bytes,
    )
    .await?;
    values::control_input(
        Some(data_plane),
        store,
        run_id,
        &input,
        max_control_value_bytes,
    )
    .await
}
