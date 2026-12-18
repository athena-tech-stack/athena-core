use super::*;

pub(super) async fn transition_attempt_status(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    run_id: Uuid,
    node_id: &str,
    attempt_number: u32,
    expected_status: AttemptStatus,
    new_status: AttemptStatus,
    update: AttemptStatusUpdate,
) -> Result<AttemptTransitionOutcome, StoreError> {
    let command_scope = attempt_command_scope(run_id, node_id, attempt_number);
    let db_attempt_number = attempt_number_db(attempt_number)?;
    let mut tx = authority.begin_for_run(pool, run_id).await?;
    if let Some(status) = idempotent_attempt_replay(
        &mut tx,
        request_id,
        &command_scope,
        run_id,
        node_id,
        db_attempt_number,
        attempt_number,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(status);
    }

    let row = sqlx::query!(
        r#"
        SELECT id, status, compute_endpoint_id, workspace_id, compute_pool_id
        FROM execution_attempts
        WHERE run_id = $1 AND node_id = $2 AND attempt_number = $3
        FOR UPDATE
        "#,
        run_id,
        node_id,
        db_attempt_number,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::Conflict(format!(
            "attempt {run_id}:{node_id}:{attempt_number} was not found"
        )));
    };
    let execution_attempt_id = row.id;
    let current_status = row.status;
    let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {current_status}"
        ))
    })?;
    if current_status != expected_status {
        return Err(StoreError::Conflict(format!(
            "attempt {execution_attempt_id} expected status {expected_status:?} \
             but found {current_status:?}"
        )));
    }

    let now = Utc::now();
    let transition = athena_core_control::transition_attempt_status(current_status, new_status)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let clears_dispatch_claim = !new_status.is_terminal()
        && (transition.clears_dispatch_claim || update.clear_dispatch_claim);
    let step_event_payload = attempt_status_event_payload(
        new_status,
        update.error_message.as_deref(),
        update.resolution.as_deref(),
        update.effective_cache_key.as_deref(),
        &update.outputs,
    );
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = $2::text,
            resolution = COALESCE($5, resolution),
            started_at = CASE
                WHEN $2::text = 'running' AND started_at IS NULL THEN $3
                ELSE started_at
            END,
            -- Attempt messages describe the current state. A transition with
            -- no new message clears the previous state's explanation instead
            -- of leaking it into the new projection.
            error_message = $4,
            effective_cache_key = COALESCE($6, effective_cache_key),
            -- Clearing a completed dispatch releases live authority and
            -- capacity; placement is immutable provenance and must survive
            -- for terminal run projections and debugging.
            workspace_id = COALESCE($7, workspace_id),
            compute_endpoint_id = COALESCE($8, compute_endpoint_id),
            compute_pool_id = COALESCE($9, compute_pool_id),
            dispatch_id = CASE WHEN $10 THEN NULL ELSE dispatch_id END,
            dispatch_token = CASE WHEN $10 THEN NULL ELSE dispatch_token END,
            lease_expires_at = CASE WHEN $10 THEN NULL ELSE lease_expires_at END,
            last_observed_at = $3
        WHERE id = $1
        "#,
        execution_attempt_id,
        attempt_status_wire(new_status),
        now,
        update.error_message.clone(),
        update.resolution.clone(),
        update.effective_cache_key.clone(),
        update.workspace_id,
        update.compute_endpoint_id,
        update.compute_pool_id,
        clears_dispatch_claim,
    )
    .execute(&mut *tx)
    .await?;
    if new_status.is_terminal() {
        complete_attempt_tx(&mut tx, execution_attempt_id, now).await?;
    }
    if matches!(
        new_status,
        AttemptStatus::Failed | AttemptStatus::Killed | AttemptStatus::Skipped
    ) {
        runtime_calls::request_runtime_call_cancellation_for_parent_attempt_tx(
            &mut tx,
            execution_attempt_id,
        )
        .await?;
    }

    let event_name = format!("node/{node_id}");
    insert_attempt_event_tx(
        &mut tx,
        run_id,
        execution_attempt_id,
        "attempt_status",
        Some(&event_name),
        Some(node_id),
        step_event_payload,
    )
    .await?;

    record_attempt_idempotency(&mut tx, request_id, &command_scope, run_id, new_status, now)
        .await?;
    tx.commit().await?;
    Ok(AttemptTransitionOutcome {
        execution_attempt_id,
        run_id,
        node_id: node_id.to_string(),
        attempt_number,
        status: new_status,
        idempotent_replay: false,
    })
}

pub(super) async fn mark_attempt_context_pending(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
    error_message: String,
) -> Result<AttemptContextPendingOutcome, StoreError> {
    let command_scope = attempt_id_command_scope("context_pending", execution_attempt_id);
    let mut tx = authority
        .begin_for_attempt(pool, execution_attempt_id)
        .await?;
    if let Some(outcome) = idempotent_attempt_command_replay(
        &mut tx,
        request_id,
        "mark_attempt_context_pending",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(AttemptContextPendingOutcome {
            attempt: outcome,
            changed: false,
        });
    }

    let row = sqlx::query!(
        r#"
        SELECT run_id, node_id, attempt_number, status, error_message
        FROM execution_attempts
        WHERE id = $1
        FOR UPDATE
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let run_id = row.run_id;
    let node_id = row.node_id;
    let db_attempt_number = row.attempt_number;
    let current_status = row.status;
    let current_error_message = row.error_message;
    let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {current_status}"
        ))
    })?;
    let attempt_number = attempt_number_u32(execution_attempt_id, db_attempt_number)?;

    if current_status == AttemptStatus::ContextPending
        && current_error_message.as_deref() == Some(error_message.as_str())
    {
        record_attempt_command_idempotency(
            &mut tx,
            request_id,
            "mark_attempt_context_pending",
            &command_scope,
            run_id,
            AttemptStatus::ContextPending,
            Utc::now(),
        )
        .await?;
        tx.commit().await?;
        return Ok(AttemptContextPendingOutcome {
            attempt: AttemptTransitionOutcome {
                execution_attempt_id,
                run_id,
                node_id,
                attempt_number,
                status: AttemptStatus::ContextPending,
                idempotent_replay: false,
            },
            changed: false,
        });
    }

    athena_core_control::transition_attempt_status(current_status, AttemptStatus::ContextPending)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let now = Utc::now();
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'context_pending',
            error_message = $2,
            last_observed_at = $3
        WHERE id = $1
        "#,
        execution_attempt_id,
        &error_message,
        now,
    )
    .execute(&mut *tx)
    .await?;
    let event_name = format!("node/{node_id}");
    insert_attempt_event_tx(
        &mut tx,
        run_id,
        execution_attempt_id,
        "attempt_status",
        Some(&event_name),
        Some(&node_id),
        attempt_status_event_payload(
            AttemptStatus::ContextPending,
            Some(&error_message),
            None,
            None,
            &[],
        ),
    )
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "mark_attempt_context_pending",
        &command_scope,
        run_id,
        AttemptStatus::ContextPending,
        now,
    )
    .await?;
    tx.commit().await?;
    Ok(AttemptContextPendingOutcome {
        attempt: AttemptTransitionOutcome {
            execution_attempt_id,
            run_id,
            node_id,
            attempt_number,
            status: AttemptStatus::ContextPending,
            idempotent_replay: false,
        },
        changed: true,
    })
}

async fn idempotent_attempt_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    run_id: Uuid,
    node_id: &str,
    db_attempt_number: i32,
    attempt_number: u32,
) -> Result<Option<AttemptTransitionOutcome>, StoreError> {
    let row = attempt_transition_replay_status_tx(tx, request_id, command_scope).await?;
    let row = if row.is_some() {
        row
    } else {
        lock_run_for_attempt_transition_tx(tx, run_id).await?;
        attempt_transition_replay_status_tx(tx, request_id, command_scope).await?
    };
    let Some(status) = row else {
        return Ok(None);
    };
    let execution_attempt_id: Option<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT id
        FROM execution_attempts
        WHERE run_id = $1 AND node_id = $2 AND attempt_number = $3
        "#,
        run_id,
        node_id,
        db_attempt_number,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let execution_attempt_id = execution_attempt_id.ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {run_id}:{node_id}:{attempt_number} was not found for idempotent replay"
        ))
    })?;
    Ok(Some(AttemptTransitionOutcome {
        execution_attempt_id,
        run_id,
        node_id: node_id.to_string(),
        attempt_number,
        status,
        idempotent_replay: true,
    }))
}

async fn attempt_transition_replay_status_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
) -> Result<Option<AttemptStatus>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'transition_attempt_status'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(|result| decode_receipt(&result))
    .transpose()
}

async fn record_attempt_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    run_id: Uuid,
    status: AttemptStatus,
    created_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'transition_attempt_status', $2, $3, $4, $5)
        "#,
        request_id,
        command_scope,
        run_id,
        encode_receipt(&status)?,
        created_at,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
