use super::*;

pub(crate) async fn append_attempt_placement_failure(
    pool: &PgPool,
    request_id: &str,
    execution_attempt_id: Uuid,
    failure: AttemptPlacementFailureUpdate,
) -> Result<AttemptProjectionRow, StoreError> {
    let command_scope = attempt_id_command_scope("append_placement_failure", execution_attempt_id);
    let mut tx = pool.begin().await?;
    if let Some(outcome) = idempotent_attempt_projection_replay(
        &mut tx,
        request_id,
        "append_attempt_placement_failure",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return outcome.attempt.ok_or_else(|| StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    }

    let row = sqlx::query!(
        r#"
            SELECT
                id,
                run_id,
                node_id,
                attempt_number,
                status,
                error_message,
                started_at,
                dispatch_id,
                compute_endpoint_id,
                workspace_id,
                compute_pool_id,
                compute_endpoint_backend_id,
                placement_failures
            FROM execution_attempts
            WHERE id = $1
            FOR UPDATE
            "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((
        execution_attempt_id,
        run_id,
        node_id,
        attempt_number,
        status,
        error_message,
        started_at,
        dispatch_id,
        compute_endpoint_id,
        workspace_id,
        compute_pool_id,
        compute_endpoint_backend_id,
        placement_failures,
    )) = row.map(|row| {
        (
            row.id,
            row.run_id,
            row.node_id,
            row.attempt_number,
            row.status,
            row.error_message,
            row.started_at,
            row.dispatch_id,
            row.compute_endpoint_id,
            row.workspace_id,
            row.compute_pool_id,
            row.compute_endpoint_backend_id,
            row.placement_failures,
        )
    })
    else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let projection = row_to_cancelable_attempt_projection((
        execution_attempt_id,
        run_id,
        node_id,
        attempt_number,
        status,
        error_message,
        started_at,
        dispatch_id,
        compute_endpoint_id,
        workspace_id,
        compute_pool_id,
        compute_endpoint_backend_id,
    ))?;
    if projection.status != AttemptStatus::PendingPlacement {
        tx.commit().await?;
        return Ok(projection);
    }
    let mut failures = match placement_failures {
        serde_json::Value::Array(failures) => failures,
        serde_json::Value::Null => Vec::new(),
        _ => {
            return Err(StoreError::Conflict(format!(
                "attempt {execution_attempt_id} placement_failures must be an array"
            )));
        }
    };
    failures.push(attempt_placement_failure_payload(&failure));
    attempt_recovery::retain_placement_history(&mut failures);

    let observed_at = failure.at;
    let now = Utc::now();
    sqlx::query!(
        r#"
            UPDATE execution_attempts
            SET placement_failures = $2,
                last_observed_at = $3
            WHERE id = $1
              AND status = 'pending_placement'
            "#,
        execution_attempt_id,
        serde_json::Value::Array(failures),
        observed_at,
    )
    .execute(&mut *tx)
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "append_attempt_placement_failure",
        &command_scope,
        projection.run_id,
        projection.status,
        now,
    )
    .await?;
    tx.commit().await?;
    Ok(projection)
}

pub(crate) async fn record_attempt_contact_lost(
    pool: &PgPool,
    request_id: &str,
    execution_attempt_id: Uuid,
    contact: AttemptContactLostUpdate,
) -> Result<AttemptProjectionRow, StoreError> {
    let command_scope = attempt_id_command_scope("contact_lost", execution_attempt_id);
    let mut tx = pool.begin().await?;
    if let Some(outcome) = idempotent_attempt_projection_replay(
        &mut tx,
        request_id,
        "record_attempt_contact_lost",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return outcome.attempt.ok_or_else(|| StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    }

    let row = sqlx::query!(
        r#"
            SELECT
                id,
                run_id,
                node_id,
                attempt_number,
                status,
                error_message,
                started_at,
                dispatch_id,
                compute_endpoint_id,
                workspace_id,
                compute_pool_id,
                compute_endpoint_backend_id,
                node_config
            FROM execution_attempts
            WHERE id = $1
              AND compute_endpoint_id = $2
              AND claimed_connection_generation = $3
            FOR UPDATE
            "#,
        execution_attempt_id,
        contact.compute_endpoint_id,
        contact.connection_generation,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let projection = row_to_cancelable_attempt_projection((
        row.id,
        row.run_id,
        row.node_id,
        row.attempt_number,
        row.status,
        row.error_message,
        row.started_at,
        row.dispatch_id,
        row.compute_endpoint_id,
        row.workspace_id,
        row.compute_pool_id,
        row.compute_endpoint_backend_id,
    ))?;
    if !contact.accepted_statuses.contains(&projection.status) {
        return Err(StoreError::Conflict(format!(
            "attempt {execution_attempt_id} status {} cannot record contact loss",
            attempt_status_wire(projection.status)
        )));
    }

    sqlx::query!(
        r#"
            UPDATE execution_attempts
            SET lease_expires_at = CASE
                    WHEN lease_expires_at IS NULL OR lease_expires_at > $2 THEN $2
                    ELSE lease_expires_at
                END,
                last_observed_at = $3
            WHERE id = $1
            "#,
        execution_attempt_id,
        contact.contact_lost_at,
        contact.observed_at,
    )
    .execute(&mut *tx)
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "record_attempt_contact_lost",
        &command_scope,
        projection.run_id,
        projection.status,
        Utc::now(),
    )
    .await?;
    tx.commit().await?;
    Ok(projection)
}

pub(crate) async fn reconcile_connection_generation_attempts(
    pool: &PgPool,
    _request_id: &str,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
    replacement_connection_generation: i64,
    replacement_connection_owner_id: Uuid,
    reason: &str,
    contact_lost_at: DateTime<Utc>,
    observed_at: DateTime<Utc>,
) -> Result<ConnectionGenerationAttemptReconciliationOutcome, StoreError> {
    if connection_generation < 1 {
        return Err(StoreError::Conflict(
            "connection_generation must be positive".to_string(),
        ));
    }
    if replacement_connection_generation <= connection_generation {
        return Err(StoreError::Conflict(
            "replacement_connection_generation must be newer than connection_generation"
                .to_string(),
        ));
    }
    let reason = reason.trim();
    if reason.is_empty() {
        return Err(StoreError::Conflict("reason cannot be empty".to_string()));
    }

    let mut tx = pool.begin().await?;
    if !action_fence::lock_current_endpoint_session_tx(
        &mut tx,
        compute_endpoint_id,
        replacement_connection_generation,
        replacement_connection_owner_id,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "replacement endpoint generation is no longer current".to_string(),
        ));
    }
    let attempts = list_connection_generation_active_attempts_for_update_tx(
        &mut tx,
        compute_endpoint_id,
        connection_generation,
    )
    .await?;
    let mut outcome = ConnectionGenerationAttemptReconciliationOutcome {
        compute_endpoint_id,
        connection_generation,
        checked_count: u32::try_from(attempts.len()).map_err(|_| {
            StoreError::Conflict("worker-session attempt count exceeds response range".to_string())
        })?,
        contact_lost_count: 0,
        requeued_count: 0,
        failed_count: 0,
        unconfirmed_cancellation_count: 0,
        affected_run_ids: Vec::new(),
        notifications: Vec::new(),
    };
    for mut attempt in attempts {
        // Kubernetes workers have their own dispatch lease. Losing their
        // supervisor does not establish loss of the worker or its progress.
        if attempt.execution_backend == Some(ExecutionBackend::Kubernetes) {
            continue;
        }
        let effective_lease_expires_at = match attempt.lease_expires_at {
            Some(current) if current <= contact_lost_at => current,
            _ => contact_lost_at,
        };
        sqlx::query!(
            r#"
                UPDATE execution_attempts
                SET lease_expires_at = $2,
                    last_observed_at = $3
                WHERE id = $1
                "#,
            attempt.execution_attempt_id,
            effective_lease_expires_at,
            observed_at,
        )
        .execute(&mut *tx)
        .await?;
        attempt.lease_expires_at = Some(effective_lease_expires_at);
        outcome.contact_lost_count += 1;
        record_connection_generation_attempt_run(&mut outcome, attempt.run_id);

        if effective_lease_expires_at + attempt_deadlines::reconnect_grace_duration(&attempt)
            > observed_at
        {
            continue;
        }

        let reclaim_reason = format!("{reason}; reconnect grace expired");
        if attempt.status == AttemptStatus::Killing {
            if let Some(notification) =
                terminalize_unconfirmed_cancellation_tx(&mut tx, &attempt, observed_at).await?
            {
                outcome.notifications.push(notification);
            }
            outcome.unconfirmed_cancellation_count += 1;
            continue;
        }

        if settle_attempt_failure_tx(
            &mut tx,
            &attempt,
            Some(ExecutionRetryCategory::System),
            &reclaim_reason,
            None,
            observed_at,
        )
        .await?
            == AttemptStatus::PendingPlacement
        {
            outcome.requeued_count += 1;
        } else {
            outcome.failed_count += 1;
        }
    }
    outcome.affected_run_ids.sort();
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn record_attempt_runtime_state(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
    update: AttemptRuntimeStateUpdate,
) -> Result<AttemptProjectionRow, StoreError> {
    let command_scope = attempt_id_command_scope("runtime_state", execution_attempt_id);
    let mut tx = authority
        .begin_for_attempt(pool, execution_attempt_id)
        .await?;
    if let Some(outcome) = idempotent_attempt_projection_replay(
        &mut tx,
        request_id,
        "record_attempt_runtime_state",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return outcome.attempt.ok_or_else(|| StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    }

    let row = sqlx::query!(
        r#"
            SELECT
                id,
                run_id,
                node_id,
                attempt_number,
                status,
                error_message,
                started_at,
                dispatch_id,
                compute_endpoint_id,
                workspace_id,
                compute_pool_id,
                compute_endpoint_backend_id
            FROM execution_attempts
            WHERE id = $1
            FOR UPDATE
            "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((
        execution_attempt_id,
        run_id,
        node_id,
        attempt_number,
        status,
        error_message,
        started_at,
        dispatch_id,
        compute_endpoint_id,
        workspace_id,
        compute_pool_id,
        compute_endpoint_backend_id,
    )) = row.map(|row| {
        (
            row.id,
            row.run_id,
            row.node_id,
            row.attempt_number,
            row.status,
            row.error_message,
            row.started_at,
            row.dispatch_id,
            row.compute_endpoint_id,
            row.workspace_id,
            row.compute_pool_id,
            row.compute_endpoint_backend_id,
        )
    })
    else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let projection = row_to_cancelable_attempt_projection((
        execution_attempt_id,
        run_id,
        node_id,
        attempt_number,
        status,
        error_message,
        started_at,
        dispatch_id,
        compute_endpoint_id,
        workspace_id,
        compute_pool_id,
        compute_endpoint_backend_id,
    ))?;
    if !update.accepted_statuses.contains(&projection.status) {
        return Err(StoreError::Conflict(format!(
            "attempt {execution_attempt_id} status {} cannot record runtime state",
            attempt_status_wire(projection.status)
        )));
    }

    sqlx::query!(
        r#"
            UPDATE execution_attempts
            SET effective_cache_key = COALESCE($2, effective_cache_key)
            WHERE id = $1
            "#,
        execution_attempt_id,
        update.effective_cache_key,
    )
    .execute(&mut *tx)
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "record_attempt_runtime_state",
        &command_scope,
        projection.run_id,
        projection.status,
        Utc::now(),
    )
    .await?;
    tx.commit().await?;
    Ok(projection)
}

pub(crate) async fn restore_active_attempts(
    pool: &PgPool,
    request_id: &str,
    compute_endpoint_id: Uuid,
    connection_owner_id: Uuid,
    claimed_connection_generation: i64,
    lease_ttl_seconds: i32,
    active_attempts: Vec<ActiveAttemptRestore>,
) -> Result<Vec<ActiveAttemptRestoreOutcome>, StoreError> {
    if claimed_connection_generation < 1 {
        return Err(StoreError::Validation(
            "claimed_connection_generation must be positive".to_string(),
        ));
    }
    if lease_ttl_seconds <= 0 {
        return Err(StoreError::Validation(
            "lease_ttl_seconds must be positive".to_string(),
        ));
    }

    let mut tx = pool.begin().await?;
    if !action_fence::lock_current_endpoint_session_tx(
        &mut tx,
        compute_endpoint_id,
        claimed_connection_generation,
        connection_owner_id,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "active-attempt restore endpoint generation is no longer current".to_string(),
        ));
    }
    let execution_attempt_ids = active_attempts
        .iter()
        .map(|item| item.execution_attempt_id)
        .collect::<Vec<_>>();
    lock_runs_for_attempt_batch_tx(&mut tx, &execution_attempt_ids).await?;
    let mut restored = Vec::new();
    for item in active_attempts {
        if item.expected_connection_generation < 1
            || item.expected_connection_generation >= claimed_connection_generation
        {
            return Err(StoreError::Validation(
                "expected_connection_generation must be positive and older than the claimed generation"
                    .to_string(),
            ));
        }
        let command_scope = attempt_id_command_scope("restore_active", item.execution_attempt_id);
        if let Some(outcome) = idempotent_attempt_projection_replay(
            &mut tx,
            request_id,
            "restore_active_attempt",
            &command_scope,
            item.execution_attempt_id,
        )
        .await?
        {
            if let Some(attempt) = outcome.attempt {
                if let ActiveAttemptRestoreDecision::Restore {
                    needs_cancellation, ..
                } = active_attempt_restore_decision(attempt.status)
                {
                    restored.push(ActiveAttemptRestoreOutcome {
                        attempt,
                        needs_cancellation,
                        idempotent_replay: true,
                    });
                }
            }
            continue;
        }

        let row = sqlx::query!(
            r#"
                SELECT
                    run_id,
                    node_id,
                    attempt_number,
                    status,
                    dispatch_id,
                    dispatch_token,
                    compute_endpoint_id,
                    claimed_connection_generation,
                    error_message
                FROM execution_attempts
                WHERE id = $1
                FOR UPDATE
                "#,
            item.execution_attempt_id,
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some((
            run_id,
            node_id,
            db_attempt_number,
            current_status,
            dispatch_id,
            dispatch_token,
            attempt_compute_endpoint_id,
            attempt_connection_generation,
            error_message,
        )) = row.map(|row| {
            (
                row.run_id,
                row.node_id,
                row.attempt_number,
                row.status,
                row.dispatch_id,
                row.dispatch_token,
                row.compute_endpoint_id,
                row.claimed_connection_generation,
                row.error_message,
            )
        })
        else {
            continue;
        };
        let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
            StoreError::Conflict(format!(
                "attempt {} has invalid status {current_status}",
                item.execution_attempt_id
            ))
        })?;
        let ActiveAttemptRestoreDecision::Restore {
            next_status,
            needs_cancellation,
        } = active_attempt_restore_decision(current_status)
        else {
            continue;
        };
        if attempt_compute_endpoint_id != Some(compute_endpoint_id)
            || attempt_connection_generation != Some(item.expected_connection_generation)
            || dispatch_id.as_deref() != Some(item.dispatch_id.as_str())
            || dispatch_token.as_deref() != Some(item.dispatch_token.as_str())
        {
            continue;
        }

        let now = Utc::now();
        let lease_expires_at = now + Duration::seconds(i64::from(lease_ttl_seconds));
        let updated = sqlx::query!(
            r#"
                UPDATE execution_attempts
                SET compute_endpoint_id = $2,
                    status = $3,
                    claimed_connection_generation = $4,
                    dispatch_token = CASE WHEN execution_backend <> 'kubernetes' AND claimed_connection_generation <> $4
                                          THEN $8 ELSE dispatch_token END,
                    last_observed_at = CASE WHEN status = 'dispatched' THEN $5 ELSE last_observed_at END,
                    lease_expires_at = CASE WHEN status = 'dispatched' THEN $6 ELSE lease_expires_at END
                WHERE id = $1
                  AND compute_endpoint_id = $2
                  AND claimed_connection_generation = $7
                "#,
            item.execution_attempt_id,
            compute_endpoint_id,
            attempt_status_wire(next_status),
            claimed_connection_generation,
            now,
            lease_expires_at,
            item.expected_connection_generation,
            Uuid::new_v4().to_string(),
        )
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() != 1 {
            continue;
        }
        record_attempt_command_idempotency(
            &mut tx,
            request_id,
            "restore_active_attempt",
            &command_scope,
            run_id,
            next_status,
            now,
        )
        .await?;
        let attempt = get_full_attempt_tx(&mut tx, item.execution_attempt_id).await?;
        debug_assert_eq!(attempt.run_id, run_id);
        debug_assert_eq!(attempt.node_id, node_id);
        debug_assert_eq!(
            attempt.attempt_number,
            attempt_number_u32(item.execution_attempt_id, db_attempt_number)?
        );
        debug_assert_eq!(attempt.error_message, error_message);
        restored.push(ActiveAttemptRestoreOutcome {
            attempt,
            needs_cancellation,
            idempotent_replay: false,
        });
    }
    tx.commit().await?;
    Ok(restored)
}

/// Persist the resource actually created by the current dispatch. Identity is
/// immutable within a dispatch; replay neither starts execution nor renews it.
/// Reports arriving after dispatch retirement are stale, like other endpoint facts.
pub(crate) async fn record_attempt_resource(
    pool: &PgPool,
    supervisor: super::SupervisorFence,
    identity: ActionAttemptIdentity,
    handle: athena_core_control::BackendHandle,
) -> Result<AttemptResourceReportOutcome, StoreError> {
    use AttemptResourceReportOutcome::{AlreadyApplied, Applied, Stale};
    handle
        .validate()
        .map_err(|error| StoreError::Validation(error.into()))?;
    let mut tx = pool.begin().await?;
    let request = ActionAttemptMatch {
        identity,
        accepted_statuses: vec![
            AttemptStatus::Dispatched,
            AttemptStatus::Running,
            AttemptStatus::Killing,
        ],
    };
    let Some(attempt) =
        action_fence::lock_current_endpoint_action_attempt_tx(&mut tx, supervisor, &request)
            .await?
    else {
        return Ok(Stale);
    };
    if attempt.execution_backend != Some(handle.backend()) {
        return Err(StoreError::Validation(
            "resource identity does not match the dispatched backend".into(),
        ));
    }
    if handle.backend() == ExecutionBackend::Kubernetes {
        super::kubernetes_dispatches::record_resource_tx(
            &mut tx,
            request.identity.compute_endpoint_id,
            &request.identity.dispatch_id,
            &handle,
        )
        .await?;
    }
    let handle =
        serde_json::to_value(handle).map_err(|error| StoreError::Internal(error.to_string()))?;
    let outcome = match attempt.backend_handle {
        Some(existing) if existing == handle => AlreadyApplied,
        Some(_) => {
            return Err(StoreError::Conflict(
                "dispatch already reported a different resource identity".into(),
            ))
        }
        None => {
            sqlx::query!(
                "UPDATE execution_attempts SET backend_handle = $2 WHERE id = $1",
                attempt.execution_attempt_id,
                handle,
            )
            .execute(&mut *tx)
            .await?;
            Applied
        }
    };
    tx.commit().await?;
    Ok(outcome)
}
