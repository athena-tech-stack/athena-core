//! Resolve a node's output contract from its containing fragment, never the run history.
use super::*;
use athena_core_control::workflow_model::NamedValueExpression;
use athena_core_control::MaterializedRequiredOutputAttemptState;

pub(super) async fn required_output_names(
    pool: &PgPool,
    attempt: &AttemptProjectionRow,
) -> Result<Vec<String>, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let names = required_output_names_tx(&mut tx, attempt).await?;
    tx.commit().await?;
    Ok(names)
}

pub(super) async fn required_output_names_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt: &AttemptProjectionRow,
) -> Result<Vec<String>, StoreError> {
    if let Some(call_id) = attempt.runtime_call_id {
        if let Some(names) = sqlx::query_scalar!(
            "SELECT expected_output_names FROM runtime_calls WHERE id = $1 AND child_root_node_id = $2",
            call_id, attempt.node_id,
        ).fetch_optional(&mut **tx).await? {
            return serde_json::from_value(names).map_err(|error| {
                StoreError::Conflict(format!("runtime call output contract is invalid: {error}"))
            });
        }
    }
    let (outputs, states) = if let Some(parent_id) = attempt.parent_attempt_id {
        let parent = sqlx::query!(
            "SELECT materialized_node, expansion_state FROM execution_attempts WHERE id = $1 AND run_id = $2",
            parent_id, attempt.run_id,
        ).fetch_optional(&mut **tx).await?.ok_or(StoreError::NotFound { entity: "Attempt", id: parent_id })?;
        let expansion = attempt_support::decode_attempt_expansion_state(
            parent_id,
            parent.expansion_state.as_ref(),
        )?
        .ok_or_else(|| {
            StoreError::Conflict(format!("attempt {parent_id} has no containing expansion"))
        })?;
        let map_item = if matches!(expansion, AttemptExpansionState::Map { .. }) {
            Some(
                map_items::map_expansion_item_for_child(&mut **tx, parent_id, &attempt.node_id)
                    .await?,
            )
        } else {
            None
        };
        let child_ids = map_item
            .as_ref()
            .map(|item| item.child_node_ids.as_slice())
            .unwrap_or_else(|| expansion.child_node_ids());
        let siblings = sqlx::query!(
            r#"SELECT sibling.materialized_node FROM unnest($2::text[]) AS child(node_id)
            CROSS JOIN LATERAL (
                SELECT materialized_node FROM execution_attempts
                WHERE run_id = $1 AND node_id = child.node_id ORDER BY attempt_number DESC LIMIT 1
            ) sibling"#,
            attempt.run_id,
            child_ids,
        )
        .fetch_all(&mut **tx)
        .await?;
        let mut states = siblings
            .into_iter()
            .map(|row| {
                Ok(MaterializedRequiredOutputAttemptState {
                    materialized_node: row
                        .materialized_node
                        .map(ExecutableNode::from_storage_json)
                        .transpose()
                        .map_err(StoreError::Internal)?,
                    expansion_state: None,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        states.push(MaterializedRequiredOutputAttemptState {
            materialized_node: parent
                .materialized_node
                .map(ExecutableNode::from_storage_json)
                .transpose()
                .map_err(StoreError::Internal)?,
            expansion_state: Some(expansion),
        });
        (
            map_item
                .map(|item| {
                    athena_core_control::workflow_model::executable::named_expressions(
                        &item.outputs,
                    )
                })
                .unwrap_or_default(),
            states,
        )
    } else {
        // Static roots are bounded by the admitted definition's byte budget.
        // Read their immutable definitions instead of every historical retry.
        let plan = sqlx::query!(
            r#"SELECT payload->'execution' AS "execution!",
            payload->'workflow_spec'->'spec'->'ir'->'outputs' AS "outputs!"
            FROM compiled_execution_plans WHERE run_id = $1"#,
            attempt.run_id,
        )
        .fetch_optional(&mut **tx)
        .await?;
        let Some(plan) = plan else {
            return Ok(Vec::new());
        };
        let nodes: BTreeMap<String, ExecutableNode> = serde_json::from_value(plan.execution)
            .map_err(|error| StoreError::Internal(error.to_string()))?;
        let outputs: Vec<NamedValueExpression> = serde_json::from_value(plan.outputs)
            .map_err(|error| StoreError::Internal(error.to_string()))?;
        let states = nodes
            .into_values()
            .map(|node| MaterializedRequiredOutputAttemptState {
                materialized_node: Some(node),
                expansion_state: None,
            })
            .collect();
        (outputs, states)
    };
    Ok(athena_core_control::materialized_required_output_names(
        &attempt.node_id,
        &outputs,
        &states,
    ))
}
