use super::attempts::{get_attempt_closeout_state, AttemptCloseoutState};
use super::*;
use athena_core_control::{
    map_partial_success_closeout_decision, materialized_expander_child_closeout_decision,
    workflow_model::executable::ExecutableExpander, AttemptExpansionState,
    ExpanderChildCloseoutAction, ExpanderChildCloseoutDecision,
    MaterializedExpanderChildAttemptState, DEP_FAILED_RESOLUTION,
};

pub(super) async fn expander_child_closeout_for_attempt(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
) -> Result<ExpanderChildCloseoutDecision, StoreError> {
    let attempt = get_attempt_closeout_state(pool, execution_attempt_id).await?;
    let partial_map_ratio = attempt
        .materialized_node
        .as_ref()
        .and_then(|node| node.expander())
        .and_then(|expander| match expander {
            ExecutableExpander::Map {
                min_success_ratio: Some(ratio),
                ..
            } if *ratio < 1.0 => Some(*ratio),
            _ => None,
        });
    let closeout = if let Some(min_success_ratio) = partial_map_ratio {
        partial_map_closeout_decision(pool, &attempt, min_success_ratio).await?
    } else {
        let children = child_closeout_evidence(pool, execution_attempt_id).await?;
        materialized_expander_child_closeout_decision(&children)
    };
    if closeout.action == ExpanderChildCloseoutAction::Fail
        || closeout.action == ExpanderChildCloseoutAction::Skip
    {
        apply_expander_child_terminal_closeout(pool, authority, request_id, &attempt, &closeout)
            .await?;
    }
    Ok(expander_child_closeout_runtime_outcome(closeout, &attempt))
}

async fn partial_map_closeout_decision(
    pool: &PgPool,
    attempt: &AttemptCloseoutState,
    min_success_ratio: f64,
) -> Result<ExpanderChildCloseoutDecision, StoreError> {
    if matches!(
        attempt.expansion_state,
        Some(AttemptExpansionState::Map {
            generation_complete: false,
            ..
        })
    ) {
        return Ok(ExpanderChildCloseoutDecision {
            action: ExpanderChildCloseoutAction::Wait,
            status: None,
            resolution: None,
            error_message: None,
            blocking_node_id: None,
        });
    }
    if let Some(blocking_node_id) = sqlx::query_scalar!(
        r#"
        SELECT node_id AS "node_id!"
        FROM execution_attempts
        WHERE parent_attempt_id = $1
          AND status NOT IN ('succeeded', 'failed', 'killed', 'skipped')
        ORDER BY node_id, attempt_number
        LIMIT 1
        "#,
        attempt.execution_attempt_id,
    )
    .fetch_optional(pool)
    .await?
    {
        return Ok(ExpanderChildCloseoutDecision {
            action: ExpanderChildCloseoutAction::Wait,
            status: None,
            resolution: None,
            error_message: None,
            blocking_node_id: Some(blocking_node_id),
        });
    }
    let counts = sqlx::query!(
        r#"
        SELECT COUNT(*)::bigint AS "total!",
               COUNT(*) FILTER (WHERE EXISTS (
                   SELECT 1
                   FROM unnest(item.child_node_ids) AS child(node_id)
                   CROSS JOIN LATERAL (
                       SELECT status, resolution, materialized_node
                       FROM execution_attempts
                       WHERE run_id = $2 AND node_id = child.node_id
                       ORDER BY attempt_number DESC
                       LIMIT 1
                   ) child_attempt
                   WHERE (child_attempt.status IN ('failed', 'killed')
                          OR (child_attempt.status = 'skipped' AND child_attempt.resolution = 'dep_failed'))
                     AND NOT COALESCE((child_attempt.materialized_node->>'allow_failure')::boolean, false)
               ))::bigint AS "failed!"
        FROM execution_map_items item
        WHERE item.parent_attempt_id = $1
        "#,
        attempt.execution_attempt_id,
        attempt.run_id,
    )
    .fetch_one(pool)
    .await?;
    Ok(map_partial_success_closeout_decision(
        &attempt.node_id,
        counts.total.max(0) as u64,
        counts.failed.max(0) as u64,
        min_success_ratio,
    ))
}

/// The first failed child and first non-succeeded child are sufficient for the
/// canonical closeout classifier. Partial indexes omit settled iterations.
async fn child_closeout_evidence(
    pool: &PgPool,
    parent_attempt_id: Uuid,
) -> Result<Vec<MaterializedExpanderChildAttemptState>, StoreError> {
    let rows = sqlx::query!(
        r#"
        (
            SELECT id AS "id!", node_id AS "node_id!", status AS "status!",
                   resolution AS "resolution!", error_message
            FROM execution_attempts
            WHERE parent_attempt_id = $1
              AND (status IN ('failed', 'killed')
                   OR (status = 'skipped' AND resolution = 'dep_failed'))
              AND NOT COALESCE((materialized_node->>'allow_failure')::boolean, false)
            ORDER BY node_id, attempt_number
            LIMIT 1
        )
        UNION ALL
        (
            SELECT id AS "id!", node_id AS "node_id!", status AS "status!",
                   resolution AS "resolution!", error_message
            FROM execution_attempts
            WHERE parent_attempt_id = $1
              AND status <> 'succeeded'
              AND NOT (
                  COALESCE((materialized_node->>'allow_failure')::boolean, false)
                  AND status IN ('failed', 'killed', 'skipped')
              )
            ORDER BY node_id, attempt_number
            LIMIT 1
        )
        "#,
        parent_attempt_id,
    )
    .fetch_all(pool)
    .await?;

    rows.into_iter()
        .map(|row| {
            let status = parse_attempt_status(&row.status).ok_or_else(|| {
                StoreError::Conflict(format!(
                    "attempt {} has invalid status {}",
                    row.id, row.status
                ))
            })?;
            Ok(MaterializedExpanderChildAttemptState {
                node_id: row.node_id,
                status,
                resolution: Some(row.resolution),
                error_message: row.error_message,
            })
        })
        .collect()
}

async fn apply_expander_child_terminal_closeout(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    attempt: &AttemptCloseoutState,
    closeout: &ExpanderChildCloseoutDecision,
) -> Result<(), StoreError> {
    let Some(next_status) = closeout.status else {
        return Err(StoreError::Conflict(
            "expander child closeout terminal decision is missing status".to_string(),
        ));
    };
    if attempt.status == AttemptStatus::Skipped
        && next_status == AttemptStatus::Skipped
        && attempt.resolution.as_deref().map(str::trim) == Some(DEP_FAILED_RESOLUTION)
    {
        return Ok(());
    }
    let transition_request_id = format!(
        "{request_id}:expander-child-closeout:{}",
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
            error_message: closeout.error_message.clone(),
            resolution: closeout.resolution.clone(),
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

fn expander_child_closeout_runtime_outcome(
    closeout: ExpanderChildCloseoutDecision,
    attempt: &AttemptCloseoutState,
) -> ExpanderChildCloseoutDecision {
    if closeout.action == ExpanderChildCloseoutAction::Wait {
        if attempt.status == AttemptStatus::Failed {
            return ExpanderChildCloseoutDecision {
                action: ExpanderChildCloseoutAction::Fail,
                status: Some(AttemptStatus::Failed),
                resolution: attempt.resolution.clone(),
                error_message: attempt.error_message.clone(),
                blocking_node_id: None,
            };
        }
        if attempt.status == AttemptStatus::Skipped
            && attempt.resolution.as_deref().map(str::trim) == Some(DEP_FAILED_RESOLUTION)
        {
            return ExpanderChildCloseoutDecision {
                action: ExpanderChildCloseoutAction::Skip,
                status: Some(AttemptStatus::Skipped),
                resolution: Some(DEP_FAILED_RESOLUTION.to_string()),
                error_message: attempt.error_message.clone(),
                blocking_node_id: None,
            };
        }
    }
    closeout
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expander_child_closeout_reports_existing_dep_skip_as_closed() {
        let attempt = AttemptCloseoutState {
            execution_attempt_id: Uuid::nil(),
            run_id: Uuid::nil(),
            node_id: "branch".to_string(),
            attempt_number: 1,
            status: AttemptStatus::Skipped,
            resolution: Some(DEP_FAILED_RESOLUTION.to_string()),
            error_message: Some("Skipped: upstream dependency failed (child)".to_string()),
            materialized_node: None,
            expansion_state: None,
        };
        let closeout = ExpanderChildCloseoutDecision {
            action: ExpanderChildCloseoutAction::Wait,
            status: None,
            resolution: None,
            error_message: None,
            blocking_node_id: Some("child".to_string()),
        };

        let outcome = expander_child_closeout_runtime_outcome(closeout, &attempt);

        assert_eq!(outcome.action, ExpanderChildCloseoutAction::Skip);
        assert_eq!(outcome.status, Some(AttemptStatus::Skipped));
        assert_eq!(outcome.resolution.as_deref(), Some(DEP_FAILED_RESOLUTION));
    }
}
