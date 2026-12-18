use super::*;

pub(crate) async fn list_runtime_calls_for_parent_attempt(
    pool: &PgPool,
    parent_execution_attempt_id: Uuid,
) -> Result<Vec<RuntimeCallProjectionRow>, StoreError> {
    let mut tx = pool.begin().await?;
    let calls =
        list_runtime_calls_for_parent_attempt_tx(&mut tx, parent_execution_attempt_id).await?;
    tx.commit().await?;
    Ok(calls)
}

async fn runtime_call_ids_for_parent_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
) -> Result<Vec<Uuid>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM runtime_calls
        WHERE parent_execution_attempt_id = $1
        ORDER BY created_at, id
        "#,
        parent_execution_attempt_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
}

pub(crate) async fn list_runtime_calls_for_parent_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
) -> Result<Vec<RuntimeCallProjectionRow>, StoreError> {
    let runtime_call_ids =
        runtime_call_ids_for_parent_attempt_tx(tx, parent_execution_attempt_id).await?;
    let mut calls = Vec::with_capacity(runtime_call_ids.len());
    for runtime_call_id in runtime_call_ids {
        if let Some(call) = runtime_call_projection_tx(tx, runtime_call_id, false).await? {
            calls.push(call);
        }
    }
    Ok(calls)
}

pub(crate) async fn runtime_call_parent_completion_for_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
) -> Result<RuntimeCallParentCompletionOutcome, StoreError> {
    // An unfinished call takes precedence over an unconsumed terminal result.
    // Settled, consumed calls are omitted from the matching partial index.
    let blocker = sqlx::query!(
        r#"
        SELECT id, state, result_consumed_at
        FROM runtime_calls
        WHERE parent_execution_attempt_id = $1
          AND (state IN ('pending', 'running') OR result_consumed_at IS NULL)
        ORDER BY CASE WHEN state IN ('pending', 'running') THEN 0 ELSE 1 END, id
        LIMIT 1
        "#,
        parent_execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let facts = blocker
        .into_iter()
        .map(|call| {
            Ok(RuntimeCallParentCompletionFact {
                state: RuntimeCallState::parse(&call.state).map_err(|_| {
                    StoreError::Conflict(format!(
                        "runtime call {} has invalid state {}",
                        call.id, call.state
                    ))
                })?,
                result_consumed: call.result_consumed_at.is_some(),
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok(RuntimeCallParentCompletionOutcome {
        decision: runtime_call_parent_completion_decision(&facts),
    })
}

pub(crate) async fn runtime_call_parent_completion_for_attempt(
    pool: &PgPool,
    parent_execution_attempt_id: Uuid,
) -> Result<RuntimeCallParentCompletionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome =
        runtime_call_parent_completion_for_attempt_tx(&mut tx, parent_execution_attempt_id).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn request_runtime_call_cancellation_for_parent_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
) -> Result<RuntimeCallParentCancelOutcome, StoreError> {
    let changed = sqlx::query!(
        r#"
        UPDATE runtime_calls
        SET state = CASE WHEN state = 'pending' THEN 'killed' ELSE state END,
            error_kind = CASE
                WHEN state = 'pending' THEN 'parent_attempt_terminated'
                ELSE error_kind
            END,
            error_message = CASE
                WHEN state = 'pending' THEN 'Parent attempt terminated before child admission'
                ELSE error_message
            END,
            cancel_requested_at = COALESCE(cancel_requested_at, now()),
            version = version + 1,
            updated_at = now()
        WHERE id IN (
            SELECT id FROM runtime_calls
            WHERE parent_execution_attempt_id = $1
              AND state IN ('pending', 'running') AND cancel_requested_at IS NULL
            ORDER BY id LIMIT 128
        )
        "#,
        parent_execution_attempt_id,
    )
    .execute(&mut **tx)
    .await?;
    Ok(RuntimeCallParentCancelOutcome {
        changed_count: u32::try_from(changed.rows_affected()).unwrap_or(u32::MAX),
    })
}

pub(crate) async fn finalize_runtime_calls_for_terminal_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    terminal_status: RunStatus,
) -> Result<u32, StoreError> {
    if !terminal_status.is_terminal() {
        return Err(StoreError::Validation(
            "runtime calls can only be finalized for a terminal Run".to_string(),
        ));
    }
    if terminal_status == RunStatus::Succeeded {
        let has_unfinished_calls = sqlx::query_scalar!(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM runtime_calls
                WHERE runtime_calls.run_id = $1
                  AND runtime_calls.state IN ('pending', 'running')
            ) AS "exists!"
            "#,
            run_id,
        )
        .fetch_one(&mut **tx)
        .await?;
        if has_unfinished_calls {
            return Err(StoreError::Conflict(
                "Run cannot succeed with unfinished runtime calls".to_string(),
            ));
        }
        return Ok(0);
    }

    let changed = sqlx::query!(
        r#"
        UPDATE runtime_calls
        SET state = 'killed',
            error_kind = 'parent_run_terminated',
            error_message = 'Parent Run terminated before runtime-call closeout',
            cancel_requested_at = COALESCE(cancel_requested_at, now()),
            version = version + 1,
            updated_at = now()
        WHERE id IN (
            SELECT call.id FROM runtime_calls call
            WHERE call.run_id = $1 AND call.state IN ('pending', 'running')
            ORDER BY call.updated_at, call.id LIMIT 128
        )
        "#,
        run_id,
    )
    .execute(&mut **tx)
    .await?;
    Ok(u32::try_from(changed.rows_affected()).unwrap_or(u32::MAX))
}

pub(crate) async fn request_runtime_call_cancellation_for_parent_attempt(
    pool: &PgPool,
    parent_execution_attempt_id: Uuid,
) -> Result<RuntimeCallParentCancelOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let parent_exists = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM execution_attempts WHERE id = $1) AS \"exists!\"",
        parent_execution_attempt_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    if !parent_exists {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: parent_execution_attempt_id,
        });
    }
    let outcome = request_runtime_call_cancellation_for_parent_attempt_tx(
        &mut tx,
        parent_execution_attempt_id,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}
