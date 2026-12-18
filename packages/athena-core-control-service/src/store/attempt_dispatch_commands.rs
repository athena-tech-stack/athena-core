use super::*;

pub(crate) async fn recover_action_attempt_capability(
    pool: &PgPool,
    request: ActionAttemptRecoveryMatch,
) -> Result<Option<ActionAttemptCapability>, StoreError> {
    if request.connection_generation <= 0 {
        return Err(StoreError::Validation(
            "action attempt recovery generation must be positive".to_string(),
        ));
    }
    let row = sqlx::query!(
        r#"
        SELECT attempt.status,
               attempt.dispatch_id,
               attempt.dispatch_token,
               attempt.compute_endpoint_id,
               attempt.compute_endpoint_backend_id,
               attempt.claimed_connection_generation,
               run.status AS "run_status!"
        FROM execution_attempts attempt
        JOIN runs run ON run.id = attempt.run_id
        WHERE attempt.id = $1
        "#,
        request.execution_attempt_id,
    )
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let Some(status) = parse_attempt_status(&row.status) else {
        return Err(StoreError::Conflict(format!(
            "attempt {} has invalid status {}",
            request.execution_attempt_id, row.status
        )));
    };
    let Some(run_status) = parse_run_status(&row.run_status) else {
        return Err(StoreError::Conflict(format!(
            "attempt {} belongs to a Run with invalid status {}",
            request.execution_attempt_id, row.run_status
        )));
    };
    if run_status.is_terminal()
        || !request.accepted_statuses.contains(&status)
        || row.dispatch_id.as_deref() != Some(request.dispatch_id.as_str())
        || row.compute_endpoint_id != Some(request.compute_endpoint_id)
        || row.compute_endpoint_backend_id != Some(request.compute_endpoint_backend_id)
        || row.claimed_connection_generation != Some(request.connection_generation)
    {
        return Ok(None);
    }
    row.dispatch_token
        .map(ActionAttemptCapability::new)
        .transpose()
}

pub(crate) async fn inspect_dispatched_attempt_callback(
    pool: &PgPool,
    execution_attempt_id: Uuid,
    request: DispatchedAttemptMatch,
) -> Result<DispatchedAttemptCallbackInspectionOutcome, StoreError> {
    let row = sqlx::query!(
        r#"
            SELECT
                run_id,
                node_id,
                status,
                dispatch_id,
                dispatch_token,
                compute_endpoint_id,
                claimed_connection_generation
            FROM execution_attempts
            WHERE id = $1
            "#,
        execution_attempt_id,
    )
    .fetch_optional(pool)
    .await?;
    let Some((
        run_id,
        node_id,
        current_status,
        dispatch_id,
        dispatch_token,
        compute_endpoint_id,
        claimed_connection_generation,
    )) = row.map(|row| {
        (
            row.run_id,
            row.node_id,
            row.status,
            row.dispatch_id,
            row.dispatch_token,
            row.compute_endpoint_id,
            row.claimed_connection_generation,
        )
    })
    else {
        return Ok(DispatchedAttemptCallbackInspectionOutcome {
            identity_matched: false,
            status_accepted: false,
            current_status: None,
        });
    };
    let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {current_status}"
        ))
    })?;
    let identity_matched = dispatched_attempt_identity_matches(
        &request,
        current_status,
        run_id,
        &node_id,
        dispatch_id.as_deref(),
        dispatch_token.as_deref(),
        compute_endpoint_id,
        claimed_connection_generation,
    );
    let status_accepted = identity_matched && request.accepted_statuses.contains(&current_status);
    Ok(DispatchedAttemptCallbackInspectionOutcome {
        identity_matched,
        status_accepted,
        current_status: Some(current_status),
    })
}

pub(crate) async fn match_action_attempt(
    pool: &PgPool,
    request: ActionAttemptMatch,
) -> Result<DispatchedAttemptMatchOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let authority = action_fence::inspect_action_read_authority(&mut *tx, &request).await?;
    let attempt = if authority.is_some() {
        Some(get_full_attempt_tx(&mut tx, request.identity.execution_attempt_id).await?)
    } else {
        None
    };
    tx.commit().await?;
    Ok(DispatchedAttemptMatchOutcome {
        attempt,
        idempotent_replay: false,
    })
}

pub(crate) async fn release_attempt_claim(
    pool: &PgPool,
    request_id: &str,
    execution_attempt_id: Uuid,
    release: AttemptClaimRelease,
) -> Result<AttemptClaimReleaseOutcome, StoreError> {
    release_attempt_claim_with_owner(pool, request_id, None, execution_attempt_id, release).await
}

pub(crate) async fn release_endpoint_attempt_claim(
    pool: &PgPool,
    request_id: &str,
    supervisor: super::SupervisorFence,
    execution_attempt_id: Uuid,
    release: AttemptClaimRelease,
) -> Result<AttemptClaimReleaseOutcome, StoreError> {
    release_attempt_claim_with_owner(
        pool,
        request_id,
        Some(supervisor),
        execution_attempt_id,
        release,
    )
    .await
}

async fn release_attempt_claim_with_owner(
    pool: &PgPool,
    request_id: &str,
    supervisor: Option<super::SupervisorFence>,
    execution_attempt_id: Uuid,
    release: AttemptClaimRelease,
) -> Result<AttemptClaimReleaseOutcome, StoreError> {
    if execution_attempt_id != release.identity.execution_attempt_id {
        return Err(StoreError::Validation(
            "release execution_attempt_id must match its action identity".to_string(),
        ));
    }
    let reason = release.reason.trim();
    if reason.is_empty() {
        return Err(StoreError::Conflict(
            "release reason cannot be empty".to_string(),
        ));
    }
    let command_scope = format!(
        "{}:{}",
        action_release_command_scope(&release.identity, reason, release.details.as_ref()),
        release.retryable
    );
    let mut tx = pool.begin().await?;
    if let Some(outcome) = idempotent_attempt_projection_replay_if_present(
        &mut tx,
        request_id,
        "release_attempt_claim",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        let Some(attempt) = outcome.attempt else {
            return Err(StoreError::NotFound {
                entity: "ExecutionAttempt",
                id: execution_attempt_id,
            });
        };
        let action = release_action_for_status(attempt.status)?;
        return Ok(AttemptClaimReleaseOutcome {
            attempt,
            action,
            idempotent_replay: true,
        });
    }

    let action_match = ActionAttemptMatch {
        identity: release.identity.clone(),
        accepted_statuses: vec![AttemptStatus::Dispatched, AttemptStatus::Running],
    };
    let attempt = match supervisor {
        Some(supervisor) => {
            action_fence::lock_current_endpoint_action_attempt_tx(
                &mut tx,
                supervisor,
                &action_match,
            )
            .await?
        }
        None => action_fence::lock_current_action_attempt_tx(&mut tx, &action_match).await?,
    };
    let Some(attempt) = attempt else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    if let Some(outcome) = idempotent_attempt_projection_replay_after_run_lock(
        &mut tx,
        request_id,
        "release_attempt_claim",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        let Some(attempt) = outcome.attempt else {
            return Err(StoreError::NotFound {
                entity: "ExecutionAttempt",
                id: execution_attempt_id,
            });
        };
        let action = release_action_for_status(attempt.status)?;
        return Ok(AttemptClaimReleaseOutcome {
            attempt,
            action,
            idempotent_replay: true,
        });
    }
    let status = settle_attempt_failure_tx(
        &mut tx,
        &attempt,
        release.retryable.then_some(ExecutionRetryCategory::System),
        reason,
        release.details,
        release.observed_at,
    )
    .await?;
    let action = release_action_for_status(status)?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "release_attempt_claim",
        &command_scope,
        attempt.run_id,
        status,
        release.observed_at,
    )
    .await?;
    let mut refreshed = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
    refreshed.status = status;
    tx.commit().await?;
    Ok(AttemptClaimReleaseOutcome {
        attempt: refreshed,
        action,
        idempotent_replay: false,
    })
}

pub(crate) async fn renew_attempt_leases(
    pool: &PgPool,
    request_id: &str,
    request: AttemptLeaseRenewal,
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    let mut tx = pool.begin().await?;
    let compute_endpoint_id = request.compute_endpoint_id.ok_or_else(|| {
        StoreError::Validation(
            "compute_endpoint_id is required for attempt lease renewal".to_string(),
        )
    })?;
    let endpoint_is_current = match request.connection_owner_id {
        Some(connection_owner_id) => {
            action_fence::lock_current_endpoint_session_tx(
                &mut tx,
                compute_endpoint_id,
                request.connection_generation,
                connection_owner_id,
            )
            .await?
        }
        None => {
            action_fence::lock_current_compute_endpoint_generation_tx(
                &mut tx,
                compute_endpoint_id,
                request.connection_generation,
            )
            .await?
        }
    };
    if !endpoint_is_current {
        tx.commit().await?;
        return Ok(Vec::new());
    }
    lock_runs_for_attempt_batch_tx(&mut tx, &request.execution_attempt_ids).await?;
    let mut renewed = Vec::new();
    for execution_attempt_id in request.execution_attempt_ids {
        let command_scope = attempt_id_command_scope("renew_lease", execution_attempt_id);
        if let Some(outcome) = idempotent_attempt_projection_replay(
            &mut tx,
            request_id,
            "renew_attempt_lease",
            &command_scope,
            execution_attempt_id,
        )
        .await?
        {
            if let Some(attempt) = outcome.attempt {
                renewed.push(attempt);
            }
            continue;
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
                  AND claimed_connection_generation = $2
                  AND compute_endpoint_id = $3
                FOR UPDATE
                "#,
            execution_attempt_id,
            &request.connection_generation,
            compute_endpoint_id,
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            continue;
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
        if !athena_core_control::attempt_lease_renewal_accepted_statuses()
            .contains(&projection.status)
            || !request.accepted_statuses.contains(&projection.status)
        {
            continue;
        }

        let now = Utc::now();
        sqlx::query!(
            r#"
                UPDATE execution_attempts
                SET lease_expires_at = $2,
                    last_observed_at = $3
                WHERE id = $1
                "#,
            execution_attempt_id,
            now + Duration::seconds(i64::from(request.lease_ttl_seconds)),
            now,
        )
        .execute(&mut *tx)
        .await?;
        record_attempt_command_idempotency(
            &mut tx,
            request_id,
            "renew_attempt_lease",
            &command_scope,
            projection.run_id,
            projection.status,
            now,
        )
        .await?;
        renewed.push(projection);
    }
    tx.commit().await?;
    Ok(renewed)
}

pub(crate) async fn list_cancelable_attempts(
    pool: &PgPool,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    let mut tx = pool.begin().await?;
    let attempts = list_cancelable_attempts_tx(&mut tx, run_id, node_ids).await?;
    tx.commit().await?;
    Ok(attempts)
}
