//! Leaf-attempt dependency evaluation and dispatch
//! (`execution_leaf_runtime_service` parity).
//!
//! Ownership boundary: this module owns only the small tick ordering — assert
//! the attempt is a leaf, close out its dependencies, then hand off to
//! [`super::dispatch`]. Every decision (role classification, dependency
//! closeout) is a store command that also applies the durable transition; this
//! module reads the returned decision to choose whether the attempt was handled
//! (skip → done), should proceed to dispatch (continue), or should wait.

use super::RunEngineError;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control::{
    plan_node_resolution, LeafDependencyCloseoutAction, MaterializedAttemptRole,
    MaterializedAttemptRoleAction, ResolutionAction, ResolutionFacts, ResolutionPolicy,
};
use athena_core_control_service::store::{AttemptProjectionRow, PgCoreControlStore, StoreError};
use uuid::Uuid;

/// Tick one leaf attempt. Returns `true` when a durable mutation happened
/// (progress), `false` when the attempt is waiting on dependencies. Only store
/// failures bubble as [`StoreError`].
pub(super) async fn tick_leaf_attempt(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    principal_user_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    attempt: &AttemptProjectionRow,
    safety: crate::config::ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    // Role assertion (applies a fail transition when the attempt is no longer a
    // materialized leaf); a fail decision means the tick is handled.
    let request_id = super::engine_request_id(
        "leaf-role",
        attempt.execution_attempt_id,
        super::attempt_phase(attempt),
    );
    let role_decision = store
        .materialized_attempt_role_for_attempt(
            &request_id,
            attempt.execution_attempt_id,
            MaterializedAttemptRole::Leaf,
        )
        .await?;
    if role_decision.action == MaterializedAttemptRoleAction::Fail {
        return Ok(true);
    }

    let policy = ResolutionPolicy::for_node(attempt.materialized_node.as_ref())
        .map_err(StoreError::Validation)?;
    if plan_node_resolution(policy, ResolutionFacts::default()).action
        == ResolutionAction::ResolveSeed
    {
        return super::dispatch::apply_seeded_attempt(
            store,
            run_id,
            lab_id,
            compiled_plan,
            attempt,
        )
        .await;
    }

    // Dependency closeout (applies skip transitions for dep-failed leaves).
    let request_id = super::engine_request_id(
        "leaf-closeout",
        attempt.execution_attempt_id,
        super::attempt_phase(attempt),
    );
    let dependency_decision = store
        .leaf_dependency_closeout_for_attempt(&request_id, attempt.execution_attempt_id)
        .await?;
    match dependency_decision.action {
        LeafDependencyCloseoutAction::Skip => return Ok(true),
        LeafDependencyCloseoutAction::Continue => {}
        LeafDependencyCloseoutAction::Wait | LeafDependencyCloseoutAction::Noop => {
            return Ok(false)
        }
    }

    super::dispatch::dispatch_policy_executable_attempt(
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
