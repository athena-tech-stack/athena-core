use super::*;

// Creation receipts return the original children, even if those nodes have
// subsequently retried. One indexed identity lookup per requested child keeps
// replay independent of retry history.
pub(crate) async fn list_initial_attempts_by_node_ids_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    if node_ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids = sqlx::query_scalar!(
        r#"
        SELECT id
        FROM execution_attempts
        WHERE run_id = $1 AND node_id = ANY($2) AND attempt_number = 1
        "#,
        run_id,
        node_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    list_run_attempts_by_ids_tx(tx, run_id, &ids).await
}

// Keep identity reads separate from full inspection. Nullable filter predicates
// permit a generic prepared plan to scan a Run's complete attempt history.
pub(crate) async fn list_run_attempts_by_ids_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    attempt_ids: &[Uuid],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    if attempt_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as!(
        AttemptProjectionDbRow,
        r#"
        SELECT
            id,
            execution_plan_id,
            run_id,
            node_id,
            parent_node_id,
            parent_attempt_id,
            runtime_call_id,
            attempt_number,
            status,
            resolution,
            materialized_node,
            error_message,
            started_at,
            completed_at,
            created_at,
            dispatch_id,
            dispatch_token,
            claimed_connection_generation,
            execution_backend,
            compute_endpoint_id,
            workspace_id,
            compute_pool_id,
            compute_endpoint_backend_id,
            effective_cache_key,
            pending_expansion,
            expansion_state,
            (
                SELECT CASE
                    WHEN COUNT(*) > 0
                     AND COUNT(*) = COUNT(source_output.id)
                     AND COUNT(DISTINCT source_output.run_id) = 1
                    THEN MIN(source_output.run_id::text)::uuid
                    ELSE NULL
                END
                FROM execution_outputs target_output
                LEFT JOIN execution_outputs source_output
                  ON source_output.id = target_output.source_execution_output_id
                 AND source_output.deleted_at IS NULL
                     AND EXISTS (SELECT 1 FROM runs WHERE id = source_output.run_id)
                WHERE target_output.execution_attempt_id = execution_attempts.id
                  AND NOT target_output.is_list_page
                  AND target_output.resolution_origin IN ('cached', 'seeded')
            ) AS source_run_id,
            node_inputs,
            placement_failures,
            enqueued_at,
            queue_expires_at,
            queue_timeout_s,
            priority,
            claimed_at,
            lease_expires_at,
            system_retry_count,
            block_retry_count,
            system_retry_limit,
            block_retry_limit,
            backend_handle,
            resource_allocation,
            last_observed_at,
            node_config,
            node_environment,
            code_bundle_ref,
            input_artifact_ids,
            placement_backends,
            max_execution_s,
            runner_reconnect_grace_s,
            unschedulable_timeout_s,
            kill_requested_at,
            kill_error
        FROM execution_attempts
        WHERE run_id = $1 AND id = ANY($2)
        ORDER BY node_id ASC, attempt_number ASC
        "#,
        run_id,
        attempt_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(attempt_projection_from_db)
        .collect::<Result<Vec<_>, _>>()
}

pub(crate) async fn list_full_run_attempts_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    let rows = sqlx::query_as!(
        AttemptProjectionDbRow,
        r#"
        SELECT
            id,
            execution_plan_id,
            run_id,
            node_id,
            parent_node_id,
            parent_attempt_id,
            runtime_call_id,
            attempt_number,
            status,
            resolution,
            materialized_node,
            error_message,
            started_at,
            completed_at,
            created_at,
            dispatch_id,
            dispatch_token,
            claimed_connection_generation,
            execution_backend,
            compute_endpoint_id,
            workspace_id,
            compute_pool_id,
            compute_endpoint_backend_id,
            effective_cache_key,
            pending_expansion,
            expansion_state,
            (
                SELECT CASE
                    WHEN COUNT(*) > 0
                     AND COUNT(*) = COUNT(source_output.id)
                     AND COUNT(DISTINCT source_output.run_id) = 1
                    THEN MIN(source_output.run_id::text)::uuid
                    ELSE NULL
                END
                FROM execution_outputs target_output
                LEFT JOIN execution_outputs source_output
                  ON source_output.id = target_output.source_execution_output_id
                 AND source_output.deleted_at IS NULL
                     AND EXISTS (SELECT 1 FROM runs WHERE id = source_output.run_id)
                WHERE target_output.execution_attempt_id = execution_attempts.id
                  AND NOT target_output.is_list_page
                  AND target_output.resolution_origin IN ('cached', 'seeded')
            ) AS source_run_id,
            node_inputs,
            placement_failures,
            enqueued_at,
            queue_expires_at,
            queue_timeout_s,
            priority,
            claimed_at,
            lease_expires_at,
            system_retry_count,
            block_retry_count,
            system_retry_limit,
            block_retry_limit,
            backend_handle,
            resource_allocation,
            last_observed_at,
            node_config,
            node_environment,
            code_bundle_ref,
            input_artifact_ids,
            placement_backends,
            max_execution_s,
            runner_reconnect_grace_s,
            unschedulable_timeout_s,
            kill_requested_at,
            kill_error
        FROM execution_attempts
        WHERE run_id = $1
        ORDER BY node_id ASC, attempt_number ASC
        "#,
        run_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(attempt_projection_from_db)
        .collect::<Result<Vec<_>, _>>()
}

pub(crate) async fn get_full_attempt(
    pool: &PgPool,
    execution_attempt_id: Uuid,
) -> Result<AttemptProjectionRow, StoreError> {
    let mut tx = pool.begin().await?;
    let attempt = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
    tx.commit().await?;
    Ok(attempt)
}

pub(crate) async fn get_full_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
) -> Result<AttemptProjectionRow, StoreError> {
    let run_id: Option<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT run_id
        FROM execution_attempts
        WHERE id = $1
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(run_id) = run_id else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let mut attempts = list_run_attempts_by_ids_tx(tx, run_id, &[execution_attempt_id]).await?;
    attempts.pop().ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: execution_attempt_id,
    })
}
