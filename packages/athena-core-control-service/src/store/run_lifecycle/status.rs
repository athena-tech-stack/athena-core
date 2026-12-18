use super::*;

pub(crate) async fn get_run_status(pool: &PgPool, run_id: Uuid) -> Result<RunStatus, StoreError> {
    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1", run_id)
        .fetch_optional(pool)
        .await?;
    let Some(status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    parse_run_status(&status)
        .ok_or_else(|| StoreError::Conflict(format!("run {run_id} has invalid status {status}")))
}

pub(crate) async fn transition_run_status_command(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
    expected_status: RunStatus,
    new_status: RunStatus,
    failure: Option<Failure>,
) -> Result<RunTransitionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(status) = idempotent_replay(&mut tx, request_id, run_id, None).await? {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }
    let outcome = transition_run_status_after_replay_tx(
        &mut tx,
        request_id,
        run_id,
        expected_status,
        new_status,
        failure.as_ref(),
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn transition_run_status_after_replay_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    expected_status: RunStatus,
    new_status: RunStatus,
    failure: Option<&Failure>,
) -> Result<RunTransitionOutcome, StoreError> {
    let outcome = transition_run_status_without_idempotency_tx(
        tx,
        run_id,
        expected_status,
        new_status,
        failure,
    )
    .await?;
    record_idempotency(tx, request_id, run_id, None, outcome.status, Utc::now()).await?;
    Ok(outcome)
}

pub(crate) async fn transition_run_status_without_idempotency_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    expected_status: RunStatus,
    new_status: RunStatus,
    failure: Option<&Failure>,
) -> Result<RunTransitionOutcome, StoreError> {
    if expected_status == RunStatus::Paused && new_status == RunStatus::Running {
        return Err(StoreError::Conflict(
            "Resuming a Run requires a review decision".into(),
        ));
    }
    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let current_status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    if current_status != expected_status {
        return Err(StoreError::Conflict(format!(
            "run {run_id} expected status {expected_status:?} but found {current_status:?}"
        )));
    }
    transition_run_status(current_status, new_status)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;

    update_run_status_tx(tx, run_id, current_status, new_status, failure).await?;
    let notification = Some(super::run_notifications::status_after_mutation_tx(tx, run_id).await?);
    Ok(RunTransitionOutcome {
        status: new_status,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn pause_run(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
) -> Result<RunTransitionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(status) = idempotent_replay(&mut tx, request_id, run_id, None).await? {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }

    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let current_status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    if current_status != RunStatus::Running {
        return Err(StoreError::Conflict(format!(
            "run status transition from {current_status:?} to Paused is not allowed"
        )));
    }

    transition_run_status(current_status, RunStatus::Paused)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let status =
        update_run_status_tx(&mut tx, run_id, current_status, RunStatus::Paused, None).await?;
    record_idempotency(&mut tx, request_id, run_id, None, status, Utc::now()).await?;
    let notification =
        Some(super::run_notifications::status_after_mutation_tx(&mut tx, run_id).await?);
    tx.commit().await?;
    Ok(RunTransitionOutcome {
        status,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn fail_running_run_for_internal_error(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
    failure: Failure,
) -> Result<RunTransitionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(status) = idempotent_replay(&mut tx, request_id, run_id, None).await? {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }

    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let current_status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;

    if current_status != RunStatus::Running {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status: current_status,
            idempotent_replay: false,
            notification: None,
        });
    }

    transition_run_status(current_status, RunStatus::Failed)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let status = update_run_status_tx(
        &mut tx,
        run_id,
        current_status,
        RunStatus::Failed,
        Some(&failure),
    )
    .await?;
    record_idempotency(&mut tx, request_id, run_id, None, status, Utc::now()).await?;
    let notification =
        Some(super::run_notifications::status_after_mutation_tx(&mut tx, run_id).await?);
    tx.commit().await?;
    Ok(RunTransitionOutcome {
        status,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn fail_preparing_run(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
    failure: Failure,
    stale_after_seconds: Option<i64>,
) -> Result<RunTransitionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    if let Some(status) = idempotent_replay(&mut tx, request_id, run_id, None).await? {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }

    let row = sqlx::query!(
        "SELECT status, created_at FROM runs WHERE id = $1 FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let current_status = row.status;
    let current_status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    if current_status != RunStatus::Preparing {
        return Err(StoreError::Conflict(format!(
            "run status transition from {current_status:?} to Failed is not allowed"
        )));
    }
    if let Some(stale_after_seconds) = stale_after_seconds {
        let preparation = sqlx::query!(
            "SELECT updated_at, lease_expires_at \
             FROM run_preparations WHERE run_id = $1 FOR UPDATE",
            run_id,
        )
        .fetch_optional(&mut *tx)
        .await?;
        let (progress_at, lease_expires_at) = preparation
            .map(|preparation| (preparation.updated_at, preparation.lease_expires_at))
            .unwrap_or((row.created_at, None));
        let stale = sqlx::query_scalar!(
            "SELECT $1 < now() - ($3::bigint * interval '1 second') \
                    AND ($2::timestamptz IS NULL OR $2 <= now()) AS \"stale!\"",
            progress_at,
            lease_expires_at,
            stale_after_seconds,
        )
        .fetch_one(&mut *tx)
        .await?;
        if !stale {
            return Err(StoreError::Conflict(
                "Run preparation is owned or has recent durable progress".to_string(),
            ));
        }
    }

    transition_run_status(current_status, RunStatus::Failed)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let status = update_run_status_tx(
        &mut tx,
        run_id,
        current_status,
        RunStatus::Failed,
        Some(&failure),
    )
    .await?;
    sqlx::query!(
        r#"
        UPDATE run_preparations
        SET phase = 'failed',
            fence_token = NULL,
            lease_expires_at = NULL,
            updated_at = now()
        WHERE run_id = $1 AND phase NOT IN ('completed', 'failed')
        "#,
        run_id,
    )
    .execute(&mut *tx)
    .await?;
    record_idempotency(&mut tx, request_id, run_id, None, status, Utc::now()).await?;
    let notification =
        Some(super::run_notifications::status_after_mutation_tx(&mut tx, run_id).await?);
    tx.commit().await?;
    Ok(RunTransitionOutcome {
        status,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn complete_terminal_run(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    run_id: Uuid,
    success: bool,
    failure: Option<Failure>,
) -> Result<RunTransitionOutcome, StoreError> {
    let mut tx = authority.begin_for_run(pool, run_id).await?;
    if let Some(status) = idempotent_replay(&mut tx, request_id, run_id, None).await? {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }

    if success {
        lock_run_execution_barrier_tx(&mut tx, run_id)
            .await?
            .require_caught_up()?;
    }

    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let current_status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    if current_status != RunStatus::Running {
        return Err(StoreError::Conflict(format!(
            "run {run_id} expected status Running but found {current_status:?}"
        )));
    }

    let new_status = if success {
        RunStatus::Succeeded
    } else {
        RunStatus::Failed
    };
    transition_run_status(current_status, new_status)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let status = update_run_status_tx(
        &mut tx,
        run_id,
        current_status,
        new_status,
        failure.as_ref(),
    )
    .await?;
    record_idempotency(&mut tx, request_id, run_id, None, status, Utc::now()).await?;
    let notification =
        Some(super::run_notifications::status_after_mutation_tx(&mut tx, run_id).await?);
    tx.commit().await?;
    Ok(RunTransitionOutcome {
        status,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn fail_active_run(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    run_id: Uuid,
    failure: Failure,
) -> Result<RunTransitionOutcome, StoreError> {
    let mut tx = authority.begin_for_run(pool, run_id).await?;
    if let Some(status) = idempotent_replay(&mut tx, request_id, run_id, None).await? {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }
    let outcome = fail_active_run_after_replay_tx(&mut tx, request_id, run_id, &failure).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn fail_active_run_after_replay_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    failure: &Failure,
) -> Result<RunTransitionOutcome, StoreError> {
    let outcome = fail_active_run_without_idempotency_tx(tx, run_id, failure).await?;
    record_idempotency(tx, request_id, run_id, None, outcome.status, Utc::now()).await?;
    Ok(outcome)
}

pub(crate) async fn fail_active_run_without_idempotency_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    failure: &Failure,
) -> Result<RunTransitionOutcome, StoreError> {
    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let current_status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;

    transition_run_status(current_status, RunStatus::Failed)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let status =
        update_run_status_tx(tx, run_id, current_status, RunStatus::Failed, Some(failure)).await?;
    let notification = Some(super::run_notifications::status_after_mutation_tx(tx, run_id).await?);
    Ok(RunTransitionOutcome {
        status,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn resume_run(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
    decision: ReviewDecision<String>,
) -> Result<RunTransitionOutcome, StoreError> {
    let digest = idempotency::canonical_request_digest(&serde_json::json!(decision))?;
    let mut tx = pool.begin().await?;
    sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut *tx)
        .await?;
    if let Some(status) = idempotent_replay(&mut tx, request_id, run_id, Some(&digest)).await? {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }
    let now = Utc::now();
    let outcome = resume_run_without_idempotency_tx(&mut tx, run_id, decision).await?;
    record_idempotency(
        &mut tx,
        request_id,
        run_id,
        Some(&digest),
        RunStatus::Running,
        now,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn resume_run_without_idempotency_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    decision: ReviewDecision<String>,
) -> Result<RunTransitionOutcome, StoreError> {
    let row = sqlx::query!(
        "SELECT status, pause_gate, pause_review_id FROM runs WHERE id = $1 FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    if row.pause_review_id.map(|id| id.to_string()).as_ref() != Some(&decision.expected) {
        return Err(StoreError::Conflict(
            "The pause has changed. Refresh the Run before resuming.".into(),
        ));
    }
    let input = decision.input;
    let current_status = parse_run_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {}", row.status))
    })?;
    if current_status != RunStatus::Paused {
        return Err(StoreError::Conflict(format!(
            "run {run_id} expected status Paused but found {current_status:?}"
        )));
    }
    transition_run_status(current_status, RunStatus::Running)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;

    let block_pause = sqlx::query!(
        "SELECT execution_attempt_id, request_id, input_schema FROM run_block_pause_requests
         WHERE run_id = $1 AND resolved_at IS NULL",
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let gate = row
        .pause_gate
        .as_ref()
        .filter(|value| !value.is_null())
        .map(gate_support::ReviewGate::from_json)
        .transpose()?;
    if let Some(gate) = gate {
        gate_support::resolve_gate_targets_tx(tx, &gate, run_id, &[], input.as_ref()).await?;
    } else {
        gate_support::validate_review_input(
            block_pause
                .as_ref()
                .and_then(|request| request.input_schema.as_ref()),
            input.as_ref(),
        )?;
    }
    if let Some(request) = block_pause {
        sqlx::query!(
            "UPDATE run_block_pause_requests SET resolved_at = now(), resolution_payload = $3
             WHERE execution_attempt_id = $1 AND request_id = $2",
            request.execution_attempt_id,
            request.request_id,
            input,
        )
        .execute(&mut **tx)
        .await?;
    }
    update_run_status_tx(tx, run_id, current_status, RunStatus::Running, None).await?;
    let notification = Some(super::run_notifications::status_after_mutation_tx(tx, run_id).await?);
    Ok(RunTransitionOutcome {
        status: RunStatus::Running,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) enum PauseSource<'a> {
    Request {
        message: &'a str,
        input_schema: Option<serde_json::Value>,
    },
    Gate {
        gate: &'a GateProjectionRow,
        firing_id: Uuid,
        paused_at: DateTime<Utc>,
    },
}

pub(crate) async fn persist_pause_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    source: PauseSource<'_>,
) -> Result<(), StoreError> {
    let (review_id, pause_gate, message, input_schema) = match source {
        PauseSource::Request {
            message,
            input_schema,
        } => (Uuid::new_v4(), None, message, input_schema),
        PauseSource::Gate {
            gate,
            firing_id,
            paused_at,
        } => (
            firing_id,
            Some(serde_json::json!({
                "gate_id": gate.gate_id,
                "gate_firing_id": firing_id,
                "gate_name": gate.name,
                "paused_at": paused_at.to_rfc3339(),
            })),
            "Run paused by gate",
            gate.input_schema.clone(),
        ),
    };
    let row = sqlx::query!(
        "UPDATE runs SET status = 'paused', pause_gate = $2, pause_review_id = $3
         WHERE id = $1 RETURNING held_nodes, pause_gate",
        run_id,
        pause_gate,
        review_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let mut event =
        run_status_event_payload(RunStatus::Paused, message, row.held_nodes, row.pause_gate);
    event["pause_review_id"] = serde_json::json!(review_id);
    if let Some(schema) = input_schema {
        event["pause_input_schema"] = schema;
    }
    insert_event_tx(tx, run_id, "run_status", Some("run_status"), None, event).await?;
    Ok(())
}

pub(crate) async fn pause_run_without_idempotency_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    reason: Option<&str>,
) -> Result<RunTransitionOutcome, StoreError> {
    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let current_status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    if current_status != RunStatus::Running {
        return Err(StoreError::Conflict(format!(
            "run {run_id} expected status Running but found {current_status:?}"
        )));
    }
    transition_run_status(current_status, RunStatus::Paused)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let message = reason
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("Run paused");
    persist_pause_tx(
        tx,
        run_id,
        PauseSource::Request {
            message,
            input_schema: None,
        },
    )
    .await?;
    let notification = Some(super::run_notifications::status_after_mutation_tx(tx, run_id).await?);
    Ok(RunTransitionOutcome {
        status: RunStatus::Paused,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn request_run_pause_from_attempt(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    identity: ActionAttemptIdentity,
    pause_request_id: &str,
    reason: Option<&str>,
    input_schema: Option<serde_json::Value>,
) -> Result<(Uuid, RunTransitionOutcome), StoreError> {
    if pause_request_id.is_empty() || pause_request_id.trim() != pause_request_id {
        return Err(StoreError::Validation(
            "pause request ID must be nonempty and trimmed".into(),
        ));
    }
    if let Some(schema) = input_schema.as_ref() {
        athena_core_control::validate_input_schema_definition(schema)
            .map_err(|error| StoreError::Validation(error.to_string()))?;
    }
    let action_match = ActionAttemptMatch {
        identity,
        accepted_statuses: vec![AttemptStatus::Dispatched, AttemptStatus::Running],
    };
    let mut tx = pool.begin().await?;
    let Some(attempt) =
        action_fence::lock_current_action_attempt_tx(&mut tx, &action_match).await?
    else {
        return Err(StoreError::Conflict(
            "attempt fence is no longer current".to_string(),
        ));
    };
    let run_id = attempt.run_id;
    let row = sqlx::query!("SELECT status, lab_id FROM runs WHERE id = $1", run_id)
        .fetch_one(&mut *tx)
        .await?;
    lab_access::require_action_lab_access_tx(
        &mut tx,
        authorization,
        run_id,
        row.lab_id,
        athena_core_control::LabAction::ManageRuns,
    )
    .await?;
    let current_status = parse_run_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {}", row.status))
    })?;
    let message = reason
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("Run paused by block");
    let same_request = sqlx::query_scalar!(
        r#"SELECT (reason = $3 AND input_schema IS NOT DISTINCT FROM $4::jsonb) AS "matches!"
           FROM run_block_pause_requests WHERE execution_attempt_id = $1 AND request_id = $2"#,
        attempt.execution_attempt_id,
        pause_request_id,
        message,
        input_schema,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(matches) = same_request {
        if !matches {
            return Err(StoreError::Conflict(
                "pause request ID already has different arguments".into(),
            ));
        }
        tx.commit().await?;
        return Ok((
            run_id,
            RunTransitionOutcome {
                status: current_status,
                idempotent_replay: true,
                notification: None,
            },
        ));
    }
    if current_status == RunStatus::Paused {
        return Err(StoreError::Conflict(format!(
            "run {run_id} is already paused by another request"
        )));
    }
    if current_status != RunStatus::Running {
        return Err(StoreError::Conflict(format!(
            "run status transition from {current_status:?} to Paused is not allowed"
        )));
    }
    transition_run_status(current_status, RunStatus::Paused)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    sqlx::query!(
        "INSERT INTO run_block_pause_requests (run_id, execution_attempt_id, request_id, reason, input_schema)
         VALUES ($1, $2, $3, $4, $5)",
        run_id, attempt.execution_attempt_id, pause_request_id, message, input_schema,
    )
    .execute(&mut *tx)
    .await?;
    persist_pause_tx(
        &mut tx,
        run_id,
        PauseSource::Request {
            message,
            input_schema,
        },
    )
    .await?;
    let notification =
        Some(super::run_notifications::status_after_mutation_tx(&mut tx, run_id).await?);
    tx.commit().await?;
    Ok((
        run_id,
        RunTransitionOutcome {
            status: RunStatus::Paused,
            idempotent_replay: false,
            notification,
        },
    ))
}

pub(crate) async fn get_block_pause_resolution(
    pool: &PgPool,
    execution_attempt_id: Uuid,
    request_id: &str,
) -> Result<Option<serde_json::Value>, StoreError> {
    let row = sqlx::query!(
        "SELECT resolved_at, resolution_payload FROM run_block_pause_requests
         WHERE execution_attempt_id = $1 AND request_id = $2",
        execution_attempt_id,
        request_id,
    )
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| StoreError::Conflict("unknown pause request for this attempt".to_string()))?;
    if row.resolved_at.is_none() {
        return Err(StoreError::Conflict(
            "pause request is still pending".to_string(),
        ));
    }
    Ok(row.resolution_payload)
}

pub(crate) async fn count_active_runs_for_quota(
    pool: &PgPool,
    team_id: Uuid,
) -> Result<i64, StoreError> {
    count_active_runs_for_quota_with(pool, team_id).await
}

pub(crate) async fn count_active_runs_for_quota_with<'e, E>(
    executor: E,
    team_id: Uuid,
) -> Result<i64, StoreError>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let active_statuses = active_run_quota_status_values();
    let count: i64 = sqlx::query_scalar!(
        r#"
            SELECT COUNT(*) AS "count!"
            FROM runs
            JOIN labs ON labs.id = runs.lab_id
            WHERE runs.status = ANY($1)
              AND labs.team_id = $2
            "#,
        &active_statuses,
        team_id
    )
    .fetch_one(executor)
    .await?;
    Ok(count)
}

pub(crate) async fn count_runs_by_lab(
    pool: &PgPool,
    lab_ids: &[Uuid],
) -> Result<Vec<RunCountByLabRow>, StoreError> {
    if lab_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"
            SELECT runs.lab_id, COUNT(runs.id)::bigint AS "count!"
            FROM runs
            WHERE runs.lab_id = ANY($1)
            GROUP BY runs.lab_id
            "#,
        lab_ids,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| RunCountByLabRow {
            lab_id: row.lab_id,
            count: row.count,
        })
        .collect())
}

pub(crate) async fn resolve_run_numbers(
    pool: &PgPool,
    lab_id: Uuid,
    run_numbers: &[i32],
) -> Result<Vec<RunNumberResolutionRow>, StoreError> {
    if run_numbers.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"
            SELECT runs.run_number AS "run_number!", runs.id
            FROM runs
            WHERE runs.lab_id = $1
              AND runs.run_number = ANY($2)
            ORDER BY runs.run_number ASC
            "#,
        lab_id,
        run_numbers,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| RunNumberResolutionRow {
            run_number: row.run_number,
            run_id: row.id,
        })
        .collect())
}

pub(crate) async fn list_referenced_code_bundle_ids(
    pool: &PgPool,
) -> Result<Vec<Uuid>, StoreError> {
    let rows = sqlx::query!(
        r#"
            SELECT DISTINCT NULLIF(code_bundle_ref->>'bundle_id', '') AS bundle_id
            FROM execution_attempts
            WHERE code_bundle_ref IS NOT NULL
              AND code_bundle_ref ? 'bundle_id'
            "#,
    )
    .fetch_all(pool)
    .await?;
    let mut bundle_ids = Vec::new();
    for row in rows {
        let Some(raw_bundle_id) = row.bundle_id else {
            continue;
        };
        if let Ok(bundle_id) = Uuid::parse_str(raw_bundle_id.trim()) {
            bundle_ids.push(bundle_id);
        }
    }
    bundle_ids.sort();
    bundle_ids.dedup();
    Ok(bundle_ids)
}
