use super::attempts::{get_attempt_closeout_state, AttemptCloseoutState};
use super::*;
use athena_core_control::{
    materialized_attempt_role_decision, MaterializedAttemptRole, MaterializedAttemptRoleAction,
    MaterializedAttemptRoleDecision,
};

pub(super) async fn materialized_attempt_role_for_attempt(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
    expected_role: MaterializedAttemptRole,
) -> Result<MaterializedAttemptRoleDecision, StoreError> {
    let attempt = get_attempt_closeout_state(pool, execution_attempt_id).await?;
    let decision = materialized_attempt_role_decision(
        &attempt.node_id,
        attempt.materialized_node.as_ref(),
        expected_role,
    );
    if decision.action == MaterializedAttemptRoleAction::Fail {
        apply_materialized_role_failure(pool, authority, request_id, &attempt, &decision).await?;
    }
    Ok(materialized_attempt_role_runtime_outcome(
        decision, &attempt,
    ))
}

async fn apply_materialized_role_failure(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    attempt: &AttemptCloseoutState,
    decision: &MaterializedAttemptRoleDecision,
) -> Result<(), StoreError> {
    let Some(next_status) = decision.status else {
        return Err(StoreError::Conflict(
            "materialized attempt role failure is missing status".to_string(),
        ));
    };
    if attempt.status == AttemptStatus::Failed {
        return Ok(());
    }
    let transition_request_id = format!(
        "{request_id}:materialized-role:{}",
        attempt.execution_attempt_id
    );
    attempt_transitions::transition_attempt_status(
        pool,
        authority,
        &transition_request_id,
        attempt.run_id,
        &attempt.node_id,
        attempt.attempt_number,
        attempt.status,
        next_status,
        AttemptStatusUpdate {
            error_message: decision.error_message.clone(),
            resolution: None,
            effective_cache_key: None,
            outputs: Vec::new(),
            workspace_id: None,
            compute_endpoint_id: None,
            compute_pool_id: None,
            clear_dispatch_claim: false,
        },
    )
    .await?;
    Ok(())
}

fn materialized_attempt_role_runtime_outcome(
    decision: MaterializedAttemptRoleDecision,
    attempt: &AttemptCloseoutState,
) -> MaterializedAttemptRoleDecision {
    if decision.action == MaterializedAttemptRoleAction::Continue
        && attempt.status == AttemptStatus::Failed
    {
        return MaterializedAttemptRoleDecision {
            action: MaterializedAttemptRoleAction::Fail,
            status: Some(AttemptStatus::Failed),
            error_message: attempt.error_message.clone(),
        };
    }
    decision
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn materialized_attempt_role_runtime_outcome_reports_existing_failed_attempt() {
        let attempt = AttemptCloseoutState {
            execution_attempt_id: Uuid::nil(),
            run_id: Uuid::nil(),
            node_id: "leaf".to_string(),
            attempt_number: 1,
            status: AttemptStatus::Failed,
            resolution: None,
            error_message: Some("Node 'leaf' is missing materialized state".to_string()),
            materialized_node: Some(
                athena_core_control::workflow_model::executable_test_support::leaf("leaf"),
            ),
            expansion_state: None,
        };
        let decision = MaterializedAttemptRoleDecision {
            action: MaterializedAttemptRoleAction::Continue,
            status: None,
            error_message: None,
        };

        let outcome = materialized_attempt_role_runtime_outcome(decision, &attempt);

        assert_eq!(outcome.action, MaterializedAttemptRoleAction::Fail);
        assert_eq!(outcome.status, Some(AttemptStatus::Failed));
        assert_eq!(
            outcome.error_message.as_deref(),
            Some("Node 'leaf' is missing materialized state")
        );
    }
}
