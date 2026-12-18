use super::*;

pub(crate) fn normalized_node_ids(node_ids: Vec<String>) -> Result<Vec<String>, StoreError> {
    let mut normalized = node_ids
        .into_iter()
        .map(|node_id| node_id.trim().to_string())
        .filter(|node_id| !node_id.is_empty())
        .collect::<Vec<_>>();
    normalized.sort();
    normalized.dedup();
    if normalized.is_empty() {
        return Err(StoreError::Conflict(
            "node_ids must contain at least one id".to_string(),
        ));
    }
    Ok(normalized)
}

pub(crate) async fn mark_attempts_kill_state_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempts: &[AttemptProjectionRow],
    status: AttemptStatus,
    error_message: Option<&str>,
    observed_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    for attempt in attempts {
        transition_attempt_status(attempt.status, status)
            .map_err(|err| StoreError::Conflict(err.to_string()))?;
        sqlx::query!(
            r#"
            UPDATE execution_attempts
            SET status = $2::text,
                kill_requested_at = COALESCE(kill_requested_at, $3),
                kill_error = NULL,
                error_message = COALESCE($4, error_message),
                last_observed_at = $3
            WHERE id = $1
            "#,
            attempt.execution_attempt_id,
            attempt_status_wire(status),
            observed_at,
            error_message,
        )
        .execute(&mut **tx)
        .await?;
        if status.is_terminal() {
            complete_attempt_tx(tx, attempt.execution_attempt_id, observed_at).await?;
        }
        if matches!(
            status,
            AttemptStatus::Failed | AttemptStatus::Killed | AttemptStatus::Skipped
        ) {
            runtime_calls::request_runtime_call_cancellation_for_parent_attempt_tx(
                tx,
                attempt.execution_attempt_id,
            )
            .await?;
        }
    }
    Ok(())
}

pub(crate) const UNCONFIRMED_CANCELLATION_ERROR: &str =
    "Cancellation could not be confirmed after runtime ownership expired";
const UNCONFIRMED_CANCELLATION_MARKER: &str = "unconfirmed_cancellation";

/// Terminalize one cancellation only after its exact runtime ownership lease
/// and reconnect grace have expired. The canonical terminal transition clears
/// the dead dispatch claim, fences stale callbacks, and releases scheduler
/// capacity without claiming that physical termination was observed.
pub(crate) async fn terminalize_unconfirmed_cancellation_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt: &AttemptProjectionRow,
    observed_at: DateTime<Utc>,
) -> Result<Option<RunLiveNotification>, StoreError> {
    let transition = finalize_unconfirmed_attempt_cancellation(attempt.status)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let terminal_status = transition.transition.to;
    let updated = sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = $2,
            kill_error = $3,
            error_message = $4
        WHERE id = $1 AND status = 'killing'
        "#,
        attempt.execution_attempt_id,
        attempt_status_wire(terminal_status),
        UNCONFIRMED_CANCELLATION_MARKER,
        UNCONFIRMED_CANCELLATION_ERROR,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(format!(
            "attempt {} changed while finalizing unconfirmed cancellation",
            attempt.execution_attempt_id
        )));
    }
    complete_attempt_tx(tx, attempt.execution_attempt_id, observed_at).await?;
    runtime_calls::request_runtime_call_cancellation_for_parent_attempt_tx(
        tx,
        attempt.execution_attempt_id,
    )
    .await?;

    let event_name = format!("node/{}", attempt.node_id);
    insert_attempt_event_tx(
        tx,
        attempt.run_id,
        attempt.execution_attempt_id,
        "attempt_status",
        Some(&event_name),
        Some(&attempt.node_id),
        attempt_status_event_payload(
            terminal_status,
            Some(UNCONFIRMED_CANCELLATION_ERROR),
            None,
            None,
            &[],
        ),
    )
    .await?;
    finalize_run_cancellation_if_ready_tx(tx, attempt.run_id).await
}

/// Close a run-level cancellation from the complete durable attempt ledger.
/// Confirmed attempts produce `Killed`; one unconfirmed physical result makes
/// the run `Failed` regardless of callback ordering.
pub(crate) async fn finalize_run_cancellation_if_ready_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Option<RunLiveNotification>, StoreError> {
    let status = sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
    let status = parse_run_status(&status)
        .ok_or_else(|| StoreError::Conflict(format!("run {run_id} has invalid status {status}")))?;
    if status != RunStatus::Killing {
        return Ok(None);
    }

    let has_unsettled = sqlx::query_scalar!(
        r#"SELECT EXISTS (
            SELECT 1 FROM execution_attempts WHERE run_id = $1
              AND status NOT IN ('succeeded', 'failed', 'killed', 'skipped')
        ) AS "exists!""#,
        run_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if has_unsettled {
        return Ok(None);
    }
    let has_unconfirmed_cancellation = sqlx::query_scalar!(
        r#"SELECT EXISTS (
            SELECT 1 FROM execution_attempts WHERE run_id = $1
              AND kill_error = 'unconfirmed_cancellation'
        ) AS "exists!""#,
        run_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let transition = if has_unconfirmed_cancellation {
        finalize_unconfirmed_run_cancellation(status)
            .map_err(|err| StoreError::Conflict(err.to_string()))?
    } else {
        finalize_confirmed_run_cancellation(status)
            .map_err(|err| StoreError::Conflict(err.to_string()))?
    };
    let failure = if has_unconfirmed_cancellation {
        Some(Failure::outcome_unknown(
            FailureKind::Internal,
            if transition.to == RunStatus::Killed {
                "run_killed"
            } else {
                "run_failed"
            },
            UNCONFIRMED_CANCELLATION_ERROR,
        ))
    } else {
        None
    };
    update_run_status_tx(tx, run_id, status, transition.to, failure.as_ref()).await?;
    Ok(Some(
        super::run_notifications::status_after_mutation_tx(tx, run_id).await?,
    ))
}

pub(crate) async fn release_held_nodes_for_node_kill_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<String>, StoreError> {
    let held_nodes = get_run_held_nodes_for_update_tx(tx, run_id).await?;
    let mut held = match held_nodes {
        Some(serde_json::Value::Object(map)) if !map.is_empty() => map,
        Some(serde_json::Value::Object(_)) | Some(serde_json::Value::Null) | None => {
            return Ok(Vec::new());
        }
        Some(_) => {
            return Err(StoreError::Conflict(format!(
                "run {run_id} has invalid held_nodes"
            )));
        }
    };

    let releasable = node_ids
        .iter()
        .filter(|node_id| held.contains_key(*node_id))
        .cloned()
        .collect::<Vec<_>>();
    if releasable.is_empty() {
        return Ok(Vec::new());
    }
    for node_id in &releasable {
        held.remove(node_id);
    }
    let updated_held_nodes = if held.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(held))
    };
    sqlx::query!(
        r#"
        UPDATE runs
        SET held_nodes = $2
        WHERE id = $1
        "#,
        run_id,
        updated_held_nodes,
    )
    .execute(&mut **tx)
    .await?;
    insert_event_tx(
        tx,
        run_id,
        "nodes_released",
        Some("nodes_released"),
        None,
        serde_json::json!({
            "node_ids": releasable.clone(),
            "released_by": serde_json::Value::Null,
            "source": "agent",
        }),
    )
    .await?;
    Ok(releasable)
}

pub(crate) async fn apply_run_kill_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    now: DateTime<Utc>,
    reason: &'static str,
) -> Result<RunKillOutcome, StoreError> {
    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let mut status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    let initial_status = status;

    let attempts = list_cancelable_attempts_tx(tx, run_id, &[]).await?;
    let mut local_attempts = Vec::new();
    let mut unstarted_attempts = Vec::new();
    let mut backend_attempts = Vec::new();
    for attempt in attempts {
        if is_unstarted_dispatched_attempt(&attempt) {
            unstarted_attempts.push(attempt);
        } else if attempt.status.is_killable() && attempt_has_backend_owner(&attempt) {
            backend_attempts.push(attempt);
        } else {
            local_attempts.push(attempt);
        }
    }

    let routes = unique_attempt_routes(&backend_attempts);
    if (!local_attempts.is_empty()
        || !unstarted_attempts.is_empty()
        || !backend_attempts.is_empty())
        && status != RunStatus::Killing
    {
        transition_run_status(status, RunStatus::Killing)
            .map_err(|err| StoreError::Conflict(err.to_string()))?;
        status = update_run_status_tx(tx, run_id, status, RunStatus::Killing, None).await?;
    }

    mark_attempts_kill_state_tx(
        tx,
        &local_attempts,
        AttemptStatus::Skipped,
        Some(reason),
        now,
    )
    .await?;
    mark_attempts_kill_state_tx(
        tx,
        &unstarted_attempts,
        AttemptStatus::Killed,
        Some(reason),
        now,
    )
    .await?;
    mark_attempts_kill_state_tx(
        tx,
        &backend_attempts,
        AttemptStatus::Killing,
        Some(reason),
        now,
    )
    .await?;
    if initial_status != RunStatus::Killing {
        interrupt_controller_agents_for_run_tx(tx, run_id, reason, now).await?;
    }

    let closeout_notification = if status == RunStatus::Killing {
        let notification = finalize_run_cancellation_if_ready_tx(tx, run_id).await?;
        if let Some(RunLiveNotification::Status { run }) = &notification {
            status = run.status;
        }
        notification
    } else if backend_attempts.is_empty() && status != RunStatus::Killed {
        transition_run_status(status, RunStatus::Killed)
            .map_err(|err| StoreError::Conflict(err.to_string()))?;
        status = update_run_status_tx(tx, run_id, status, RunStatus::Killed, None).await?;
        None
    } else {
        None
    };

    let notification = if closeout_notification.is_some() {
        closeout_notification
    } else if status == initial_status {
        None
    } else {
        Some(super::run_notifications::status_after_mutation_tx(tx, run_id).await?)
    };
    Ok(RunKillOutcome {
        status,
        live_routes: routes,
        local_attempt_count: count_to_u32(local_attempts.len() as i64),
        unstarted_attempt_count: count_to_u32(unstarted_attempts.len() as i64),
        backend_attempt_count: count_to_u32(backend_attempts.len() as i64),
        idempotent_replay: false,
        notification,
    })
}

/// Advance cancellation from durable Run intent. Terminal Runs can retain
/// queued work after a crash; recovery drives those same rows to settlement.
pub(crate) async fn advance_run_cancellation(
    pool: &PgPool,
    authority: RunMutationAuthority,
    run_id: Uuid,
) -> Result<(bool, Option<RunLiveNotification>), StoreError> {
    let mut tx = authority.begin_for_run(pool, run_id).await?;
    let row = sqlx::query!(
        "SELECT status, failure FROM runs WHERE id = $1 FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    let status = parse_run_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {}", row.status))
    })?;
    let (progress, notification) = if status == RunStatus::Killing {
        let outcome = apply_run_kill_tx(&mut tx, run_id, Utc::now(), "Run kill requested").await?;
        (
            outcome.local_attempt_count
                + outcome.unstarted_attempt_count
                + outcome.backend_attempt_count
                > 0
                || outcome.status != status,
            outcome.notification,
        )
    } else if matches!(status, RunStatus::Failed | RunStatus::Killed) {
        let failure = row
            .failure
            .map(serde_json::from_value::<Failure>)
            .transpose()
            .map_err(|error| StoreError::Internal(error.to_string()))?;
        let reason = failure
            .as_ref()
            .map(|failure| failure.message.as_str())
            .unwrap_or("Parent Run terminated");
        let attempts = list_cancelable_attempts_tx(&mut tx, run_id, &[]).await?;
        let progress = !attempts.is_empty();
        cancel_terminal_run_attempts_tx(&mut tx, &attempts, status, reason).await?;
        let calls =
            runtime_calls::finalize_runtime_calls_for_terminal_run_tx(&mut tx, run_id, status)
                .await?;
        (progress || calls > 0, None)
    } else {
        (false, None)
    };
    tx.commit().await?;
    Ok((progress, notification))
}

pub(crate) async fn cancel_terminal_run_attempts_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempts: &[AttemptProjectionRow],
    status: RunStatus,
    reason: &str,
) -> Result<(), StoreError> {
    let (backend, local): (Vec<_>, Vec<_>) = attempts
        .iter()
        .cloned()
        .partition(|attempt| attempt.status.is_killable() && attempt_has_backend_owner(attempt));
    let now = Utc::now();
    mark_attempts_kill_state_tx(
        tx,
        &local,
        if status == RunStatus::Failed {
            AttemptStatus::Failed
        } else {
            AttemptStatus::Killed
        },
        Some(reason),
        now,
    )
    .await?;
    mark_attempts_kill_state_tx(tx, &backend, AttemptStatus::Killing, Some(reason), now).await
}

/// Interrupt work already admitted to every open Agent controlled by this exact
/// Run. Agents remain open, and ingress after this transaction is a fresh turn.
async fn interrupt_controller_agents_for_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    reason: &str,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    let controller_agents = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid),
        "SELECT session.id, transcript.id \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE transcript.controller_run_id = $1 \
           AND transcript.ended_at IS NULL \
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL \
           AND transcript.lifecycle_generation = session.lifecycle_generation \
         ORDER BY session.id ASC, transcript.id ASC",
        run_id
    )
    .fetch_all(&mut **tx)
    .await?;

    for (session_id, transcript_id) in controller_agents {
        if let Err(error) =
            session_lifecycle::lock_active_transcript_for_session(tx, session_id, transcript_id)
                .await
        {
            match error {
                StoreError::NotFound { .. } => continue,
                error => return Err(error),
            }
        }
        if !session_work::transcript_has_active_agent_work_tx(tx, transcript_id).await? {
            continue;
        }

        // This kill owns queued work that predates the lock. New ingress is
        // serialized behind it and is intentionally left eligible.
        sqlx::query!(
            "UPDATE session_directives \
             SET status = 'interrupted', completed_at = $2 \
             WHERE transcript_id = $1 AND kind != 'interrupt' AND status = 'pending'",
            transcript_id,
            now,
        )
        .execute(&mut **tx)
        .await?;

        let interrupt_exists = sqlx::query_scalar!(
            "SELECT EXISTS(SELECT 1 FROM session_directives \
             WHERE transcript_id = $1 AND kind = 'interrupt' \
               AND status IN ('pending', 'processing')) AS \"value!\"",
            transcript_id,
        )
        .fetch_one(&mut **tx)
        .await?;
        if !interrupt_exists {
            session_ingress::persist_interrupt_tx(tx, session_id, transcript_id, Some(reason), now)
                .await?;
        }
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("Unknown nodes: {node_ids:?}")]
pub(crate) struct UnknownNodeTargets {
    pub node_ids: Vec<String>,
}

pub(crate) enum NodeKillResult {
    Applied(NodeKillOutcome),
    Rejected(UnknownNodeTargets),
}

impl NodeKillResult {
    /// Direct commands preserve their ordinary validation-error response.
    pub(crate) fn into_outcome(self) -> Result<NodeKillOutcome, StoreError> {
        match self {
            Self::Applied(outcome) => Ok(outcome),
            Self::Rejected(rejection) => Err(StoreError::Conflict(rejection.to_string())),
        }
    }
}

pub(crate) async fn apply_node_kill_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: &[String],
    now: DateTime<Utc>,
    reason: &'static str,
) -> Result<NodeKillResult, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT runs.status, compiled_execution_plans.payload AS compiled_plan
        FROM runs
        JOIN compiled_execution_plans ON compiled_execution_plans.run_id = runs.id
        WHERE runs.id = $1
        FOR UPDATE OF runs
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some((current_status, compiled_plan)) = row.map(|row| (row.status, row.compiled_plan))
    else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    if status != RunStatus::Running {
        return Err(StoreError::Conflict(format!(
            "run {run_id} is {}, not running",
            run_status_wire(status)
        )));
    }
    if let Some(rejection) = validate_node_kill_targets_tx(
        tx,
        run_id,
        node_ids,
        &ExecutableWorkflow::from_storage_json(compiled_plan).map_err(StoreError::Internal)?,
    )
    .await?
    {
        return Ok(NodeKillResult::Rejected(rejection));
    }

    let attempts = list_cancelable_attempts_tx(tx, run_id, node_ids).await?;
    let mut local_attempts = Vec::new();
    let mut unstarted_attempts = Vec::new();
    let mut backend_attempts = Vec::new();
    for attempt in attempts {
        if is_unstarted_dispatched_attempt(&attempt) {
            unstarted_attempts.push(attempt);
        } else if attempt.status.is_killable() && attempt_has_backend_owner(&attempt) {
            backend_attempts.push(attempt);
        } else {
            local_attempts.push(attempt);
        }
    }

    let routes = unique_attempt_routes(&backend_attempts);
    mark_attempts_kill_state_tx(
        tx,
        &local_attempts,
        AttemptStatus::Killed,
        Some(reason),
        now,
    )
    .await?;
    mark_attempts_kill_state_tx(
        tx,
        &unstarted_attempts,
        AttemptStatus::Killed,
        Some(reason),
        now,
    )
    .await?;
    mark_attempts_kill_state_tx(
        tx,
        &backend_attempts,
        AttemptStatus::Killing,
        Some(reason),
        now,
    )
    .await?;
    release_held_nodes_for_node_kill_tx(tx, run_id, node_ids).await?;

    Ok(NodeKillResult::Applied(NodeKillOutcome {
        status,
        live_routes: routes,
        local_attempt_count: count_to_u32(local_attempts.len() as i64),
        unstarted_attempt_count: count_to_u32(unstarted_attempts.len() as i64),
        backend_attempt_count: count_to_u32(backend_attempts.len() as i64),
        idempotent_replay: false,
    }))
}

pub(crate) async fn validate_node_kill_targets_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: &[String],
    compiled_plan: &ExecutableWorkflow,
) -> Result<Option<UnknownNodeTargets>, StoreError> {
    let mut valid_node_ids = compiled_plan_node_ids(compiled_plan);
    let existing = sqlx::query_scalar!(
        r#"SELECT requested.node_id AS "node_id!"
           FROM unnest($2::text[]) requested(node_id)
           WHERE EXISTS (SELECT 1 FROM execution_attempts attempt
                         WHERE attempt.run_id = $1 AND attempt.node_id = requested.node_id)"#,
        run_id,
        node_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    valid_node_ids.extend(existing);
    let unknown: Vec<String> = node_ids
        .iter()
        .filter(|node_id| !valid_node_ids.contains(*node_id))
        .cloned()
        .collect();
    if unknown.is_empty() {
        return Ok(None);
    }
    Ok(Some(UnknownNodeTargets { node_ids: unknown }))
}

pub(crate) fn compiled_plan_node_ids(compiled_plan: &ExecutableWorkflow) -> BTreeSet<String> {
    compiled_plan.node_ids()
}

pub(crate) async fn get_run_held_nodes_for_update_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Option<serde_json::Value>, StoreError> {
    let row = sqlx::query_scalar!(
        r#"
        SELECT held_nodes
        FROM runs
        WHERE id = $1
        FOR UPDATE
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(held_nodes) = row else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    Ok(held_nodes)
}

pub(crate) async fn idempotent_run_kill_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
) -> Result<Option<RunKillOutcome>, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT run_id AS "run_id!", result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'request_run_kill'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some((run_id, raw)) = row.map(|row| (row.run_id, row.result)) else {
        return Ok(None);
    };
    let (status, local_attempt_count, unstarted_attempt_count, backend_attempt_count) =
        decode_kill_result(&raw)?;
    let live_routes = list_killing_attempt_routes_tx(tx, run_id).await?;
    Ok(Some(RunKillOutcome {
        status,
        live_routes,
        local_attempt_count,
        unstarted_attempt_count,
        backend_attempt_count,
        idempotent_replay: true,
        notification: None,
    }))
}

pub(crate) async fn record_run_kill_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    run_id: Uuid,
    outcome: &RunKillOutcome,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'request_run_kill', $2, $3, $4, $5)
        "#,
        request_id,
        command_scope,
        run_id,
        encode_run_kill_result(outcome)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn idempotent_node_kill_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    request_digest: &str,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Option<NodeKillOutcome>, StoreError> {
    let replay = sqlx::query!(
        r#"
        SELECT request_digest, result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'request_node_kill'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(replay) = replay else {
        return Ok(None);
    };
    if replay.request_digest.as_deref() != Some(request_digest) {
        return Err(StoreError::Conflict(
            "request_node_kill idempotency key was already used for a different normalized node set"
                .to_string(),
        ));
    }
    let (status, local_attempt_count, unstarted_attempt_count, backend_attempt_count) =
        decode_kill_result(&replay.result)?;
    let live_routes = list_killing_attempt_routes_for_nodes_tx(tx, run_id, node_ids).await?;
    Ok(Some(NodeKillOutcome {
        status,
        live_routes,
        local_attempt_count,
        unstarted_attempt_count,
        backend_attempt_count,
        idempotent_replay: true,
    }))
}

pub(crate) async fn record_node_kill_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    request_digest: &str,
    run_id: Uuid,
    outcome: &NodeKillOutcome,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, request_digest, run_id, result, created_at)
        VALUES ($1, 'request_node_kill', $2, $3, $4, $5, $6)
        "#,
        request_id,
        command_scope,
        request_digest,
        run_id,
        encode_node_kill_result(outcome)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn list_killing_attempt_routes_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Vec<AttemptRouteRow>, StoreError> {
    let rows: Vec<(Uuid, Uuid)> = sqlx::query!(
        r#"
        SELECT DISTINCT compute_endpoint_id AS "compute_endpoint_id!", workspace_id AS "workspace_id!"
        FROM execution_attempts
        WHERE run_id = $1
          AND status = 'killing'
          AND compute_endpoint_id IS NOT NULL
          AND workspace_id IS NOT NULL
        ORDER BY compute_endpoint_id ASC, workspace_id ASC
        LIMIT 128
        "#,
        run_id,
    )
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(|row| (row.compute_endpoint_id, row.workspace_id))
    .collect();
    Ok(rows
        .into_iter()
        .map(|(compute_endpoint_id, workspace_id)| AttemptRouteRow {
            compute_endpoint_id,
            workspace_id,
        })
        .collect())
}

pub(crate) async fn list_killing_attempt_routes_for_nodes_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<AttemptRouteRow>, StoreError> {
    let rows: Vec<(Uuid, Uuid)> = sqlx::query!(
        r#"
        SELECT DISTINCT compute_endpoint_id AS "compute_endpoint_id!", workspace_id AS "workspace_id!"
        FROM execution_attempts
        WHERE run_id = $1
          AND node_id = ANY($2)
          AND status = 'killing'
          AND compute_endpoint_id IS NOT NULL
          AND workspace_id IS NOT NULL
        ORDER BY compute_endpoint_id ASC, workspace_id ASC
        LIMIT 128
        "#,
        run_id,
        node_ids,
    )
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(|row| (row.compute_endpoint_id, row.workspace_id))
    .collect();
    Ok(rows
        .into_iter()
        .map(|(compute_endpoint_id, workspace_id)| AttemptRouteRow {
            compute_endpoint_id,
            workspace_id,
        })
        .collect())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct KillReceipt {
    status: RunStatus,
    local_attempt_count: u32,
    unstarted_attempt_count: u32,
    backend_attempt_count: u32,
}

pub(crate) fn encode_run_kill_result(
    outcome: &RunKillOutcome,
) -> Result<serde_json::Value, StoreError> {
    encode_receipt(&KillReceipt {
        status: outcome.status,
        local_attempt_count: outcome.local_attempt_count,
        unstarted_attempt_count: outcome.unstarted_attempt_count,
        backend_attempt_count: outcome.backend_attempt_count,
    })
}

pub(crate) fn encode_node_kill_result(
    outcome: &NodeKillOutcome,
) -> Result<serde_json::Value, StoreError> {
    encode_receipt(&KillReceipt {
        status: outcome.status,
        local_attempt_count: outcome.local_attempt_count,
        unstarted_attempt_count: outcome.unstarted_attempt_count,
        backend_attempt_count: outcome.backend_attempt_count,
    })
}

pub(crate) fn decode_kill_result(
    raw: &serde_json::Value,
) -> Result<(RunStatus, u32, u32, u32), StoreError> {
    let result: KillReceipt = decode_receipt(raw)?;
    Ok((
        result.status,
        result.local_attempt_count,
        result.unstarted_attempt_count,
        result.backend_attempt_count,
    ))
}

#[derive(Debug)]
struct TerminalPayloadFailure {
    node_id: String,
    error_message: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct TerminalPayloadCompletionIdempotencyResult {
    status: String,
    #[serde(default)]
    scan: TerminalPayloadScan,
    decision: TerminalPayloadCompletionDecision,
    completed: bool,
    error_message: Option<String>,
}

/// Run admission and terminal mutations hold the run lock. Read only the
/// unsettled evidence needed under that lock, never the completed history.
async fn has_pending_payload_attempts_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<bool, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT id, status
        FROM execution_attempts
        WHERE run_id = $1
          AND status NOT IN ('succeeded', 'failed', 'killed', 'skipped')
        LIMIT 1
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(row) = row {
        parse_attempt_status(&row.status).ok_or_else(|| {
            StoreError::Conflict(format!(
                "attempt {} has invalid status {}",
                row.id, row.status
            ))
        })?;
        return Ok(true);
    }
    Ok(false)
}

/// Select the candidate page before checking handled calls. Filtering handled
/// failures before LIMIT would still walk an unbounded completed call history.
async fn terminal_payload_failure_page_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    scan: &mut TerminalPayloadScan,
) -> Result<Option<TerminalPayloadFailure>, StoreError> {
    if scan.complete {
        return Ok(None);
    }
    let priority = scan
        .after
        .as_ref()
        .map(|cursor| cursor.priority)
        .unwrap_or(-1);
    let null_created = scan
        .after
        .as_ref()
        .is_some_and(|cursor| cursor.created_at.is_none());
    let created = scan
        .after
        .as_ref()
        .and_then(|cursor| cursor.created_at)
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    let node_id = scan
        .after
        .as_ref()
        .map(|cursor| cursor.node_id.as_str())
        .unwrap_or("");
    let number = scan
        .after
        .as_ref()
        .map(|cursor| cursor.attempt_number)
        .unwrap_or(0);
    let id = scan
        .after
        .as_ref()
        .map(|cursor| cursor.id)
        .unwrap_or(Uuid::nil());
    let mut rows = sqlx::query!(
        r#"
        WITH RECURSIVE candidates AS MATERIALIZED (
            SELECT id, node_id, error_message, runtime_call_id, parent_attempt_id, materialized_node,
                   created_at, attempt_number,
                   CASE status WHEN 'failed' THEN 0 WHEN 'killed' THEN 1 ELSE 2 END AS priority
            FROM execution_attempts
            WHERE run_id = $1
              AND (status IN ('failed', 'killed') OR (status = 'skipped' AND resolution <> 'skipped'))
              AND (CASE status WHEN 'failed' THEN 0 WHEN 'killed' THEN 1 ELSE 2 END,
                   created_at IS NULL, COALESCE(created_at, 'epoch'::timestamptz), node_id, attempt_number, id)
                  > ($2, $3, $4, $5, $6, $7)
            ORDER BY CASE status WHEN 'failed' THEN 0 WHEN 'killed' THEN 1 ELSE 2 END,
                     created_at IS NULL, COALESCE(created_at, 'epoch'::timestamptz), node_id, attempt_number, id
            LIMIT 129
        ),
        ancestors AS (
            SELECT candidate.id AS candidate_id,
                   ancestor.id AS ancestor_id,
                   ancestor.parent_attempt_id,
                   ancestor.status,
                   COALESCE((ancestor.materialized_node->>'allow_failure')::boolean, false) AS allow_failure,
                   1 AS depth
            FROM candidates candidate
            JOIN execution_attempts ancestor ON ancestor.id = candidate.parent_attempt_id
            UNION ALL
            SELECT a.candidate_id,
                   ancestor.id AS ancestor_id,
                   ancestor.parent_attempt_id,
                   ancestor.status,
                   COALESCE((ancestor.materialized_node->>'allow_failure')::boolean, false) AS allow_failure,
                   a.depth + 1
            FROM ancestors a
            JOIN execution_attempts ancestor ON ancestor.id = a.parent_attempt_id
            WHERE a.depth < 64
              AND a.status <> 'succeeded'
              AND NOT a.allow_failure
        )
        SELECT candidate.id AS "id!", candidate.node_id AS "node_id!", candidate.error_message,
               candidate.created_at, candidate.attempt_number AS "attempt_number!", candidate.priority AS "priority!",
               (
                   COALESCE(call.state IN ('failed', 'killed') AND call.result_consumed_at IS NOT NULL
                       AND parent.status = 'succeeded', false)
                   OR COALESCE((candidate.materialized_node->>'allow_failure')::boolean, false)
                   OR EXISTS (
                       SELECT 1 FROM ancestors a
                       WHERE a.candidate_id = candidate.id
                         AND (a.status = 'succeeded' OR a.allow_failure)
                   )
               ) AS "handled!"
        FROM candidates candidate
        LEFT JOIN runtime_calls call ON call.id = candidate.runtime_call_id
        LEFT JOIN execution_attempts parent ON parent.id = call.parent_execution_attempt_id
        ORDER BY candidate.priority, candidate.created_at IS NULL,
                 COALESCE(candidate.created_at, 'epoch'::timestamptz), candidate.node_id, candidate.attempt_number, candidate.id
        "#,
        run_id, priority, null_created, created, node_id, number, id,
    ).fetch_all(&mut **tx).await?;
    let has_more = rows.len() > 128;
    rows.truncate(128);
    for row in rows {
        if !row.handled {
            return Ok(Some(TerminalPayloadFailure {
                node_id: row.node_id,
                error_message: row.error_message,
            }));
        }
        scan.after = Some(TerminalPayloadFailureCursor {
            priority: row.priority,
            created_at: row.created_at,
            node_id: row.node_id,
            attempt_number: row.attempt_number,
            id: row.id,
        });
    }
    scan.complete = !has_more;
    Ok(None)
}

pub(crate) async fn idempotent_terminal_payload_completion_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
) -> Result<Option<TerminalPayloadCompletionOutcome>, StoreError> {
    let result: Option<serde_json::Value> = sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'finalize_terminal_payload_run'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    result
        .map(|raw| {
            decode_terminal_payload_completion_result(&raw).map(|mut outcome| {
                outcome.idempotent_replay = true;
                outcome
            })
        })
        .transpose()
}

pub(crate) async fn record_terminal_payload_completion_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    run_id: Uuid,
    outcome: &TerminalPayloadCompletionOutcome,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'finalize_terminal_payload_run', $2, $3, $4, $5)
        "#,
        request_id,
        command_scope,
        run_id,
        encode_terminal_payload_completion_result(outcome)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) fn encode_terminal_payload_completion_result(
    outcome: &TerminalPayloadCompletionOutcome,
) -> Result<serde_json::Value, StoreError> {
    let record = TerminalPayloadCompletionIdempotencyResult {
        status: run_status_wire(outcome.status).to_string(),
        scan: outcome.scan.clone(),
        decision: outcome.decision,
        completed: outcome.completed,
        error_message: outcome.error_message.clone(),
    };
    serde_json::to_value(&record).map_err(|err| {
        StoreError::Conflict(format!(
            "failed to encode finalize_terminal_payload_run idempotency result: {err}"
        ))
    })
}

pub(crate) fn decode_terminal_payload_completion_result(
    raw: &serde_json::Value,
) -> Result<TerminalPayloadCompletionOutcome, StoreError> {
    let record: TerminalPayloadCompletionIdempotencyResult = serde_json::from_value(raw.clone())
        .map_err(|err| {
            StoreError::Conflict(format!(
                "invalid finalize_terminal_payload_run idempotency result {raw}: {err}"
            ))
        })?;
    let status = parse_run_status(&record.status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "invalid finalize_terminal_payload_run status {}",
            record.status
        ))
    })?;
    Ok(TerminalPayloadCompletionOutcome {
        status,
        scan: record.scan,
        decision: record.decision,
        completed: record.completed,
        error_message: record.error_message,
        idempotent_replay: false,
        notification: None,
    })
}

pub(crate) async fn request_run_kill(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
) -> Result<RunKillOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome = request_run_kill_tx(&mut tx, request_id, run_id).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn request_run_kill_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
) -> Result<RunKillOutcome, StoreError> {
    // Every caller uses the repository-wide Run-before-idempotency ordering.
    // This also serializes concurrent first submissions before either can
    // decide that the idempotency row is absent.
    let locked_run_id = sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
    debug_assert_eq!(locked_run_id, run_id);
    let command_scope = run_id.to_string();
    if let Some(outcome) = idempotent_run_kill_replay(tx, request_id, &command_scope).await? {
        return Ok(outcome);
    }

    let outcome = apply_run_kill_tx(tx, run_id, Utc::now(), "Run kill requested").await?;
    record_run_kill_idempotency(tx, request_id, &command_scope, run_id, &outcome).await?;
    Ok(outcome)
}

pub(crate) async fn request_node_kill(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    run_id: Uuid,
    node_ids: Vec<String>,
) -> Result<NodeKillOutcome, StoreError> {
    let node_ids = normalized_node_ids(node_ids)?;
    let canonical_node_ids = canonical_normalized_node_ids(&node_ids)
        .map_err(|error| StoreError::Internal(error.to_string()))?;
    let command_scope = run_id.to_string();
    let mut tx = authority.begin_for_run(pool, run_id).await?;
    // Match the repository-wide Run-before-idempotency ordering. This makes
    // concurrent first submissions serialize before either can conclude that
    // the ledger row is absent, so the loser returns the exact replay instead
    // of surfacing a duplicate-key error.
    let locked_run_id = sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
    debug_assert_eq!(locked_run_id, run_id);
    if let Some(outcome) = idempotent_node_kill_replay(
        &mut tx,
        request_id,
        &command_scope,
        &canonical_node_ids.digest,
        run_id,
        &node_ids,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(outcome);
    }

    let outcome = apply_node_kill_tx(
        &mut tx,
        run_id,
        &node_ids,
        Utc::now(),
        "Node kill requested",
    )
    .await?
    .into_outcome()?;
    record_node_kill_idempotency(
        &mut tx,
        request_id,
        &command_scope,
        &canonical_node_ids.digest,
        run_id,
        &outcome,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn finalize_terminal_payload_run(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    run_id: Uuid,
    complete_success: bool,
    prior_scan: &TerminalPayloadScan,
) -> Result<TerminalPayloadCompletionOutcome, StoreError> {
    let command_scope = format!(
        "{}:{}",
        run_id,
        if complete_success {
            "complete_success"
        } else {
            "classify"
        }
    );
    let mut tx = authority.begin_for_run(pool, run_id).await?;
    let policy_barrier = if complete_success {
        Some(lock_run_execution_barrier_tx(&mut tx, run_id).await?)
    } else {
        None
    };
    let row = sqlx::query!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut *tx)
        .await?;
    // Serialize first submissions before checking the receipt. Success retains
    // the established policy -> Run lock order; failures remain available even
    // when an unrelated policy event is poisoned.
    if let Some(outcome) =
        idempotent_terminal_payload_completion_replay(&mut tx, request_id, &command_scope).await?
    {
        tx.commit().await?;
        return Ok(outcome);
    }
    if let Some(barrier) = policy_barrier {
        barrier.require_caught_up()?;
    }

    let Some(current_status) = row.map(|row| row.status) else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let mut status = parse_run_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {current_status}"))
    })?;
    let initial_status = status;
    let sequence = sqlx::query_scalar!(
        "SELECT available_sequence FROM run_event_heads WHERE run_id = $1",
        run_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let mut scan = if prior_scan.sequence == Some(sequence) {
        prior_scan.clone()
    } else {
        TerminalPayloadScan {
            sequence: Some(sequence),
            ..Default::default()
        }
    };

    let mut outcome = if status != RunStatus::Running {
        TerminalPayloadCompletionOutcome {
            status,
            scan: scan.clone(),
            decision: TerminalPayloadCompletionDecision::NotRunning,
            completed: status.is_terminal(),
            error_message: None,
            idempotent_replay: false,
            notification: None,
        }
    } else if has_pending_payload_attempts_tx(&mut tx, run_id).await? {
        scan = TerminalPayloadScan::default();
        TerminalPayloadCompletionOutcome {
            status,
            scan: scan.clone(),
            decision: TerminalPayloadCompletionDecision::PendingAttempts,
            completed: false,
            error_message: None,
            idempotent_replay: false,
            notification: None,
        }
    } else if let Some(failed) =
        terminal_payload_failure_page_tx(&mut tx, run_id, &mut scan).await?
    {
        let error_message = failed
            .error_message
            .as_deref()
            .map(str::trim)
            .filter(|message| !message.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("Node '{}' did not succeed", failed.node_id));
        transition_run_status(status, RunStatus::Failed)
            .map_err(|err| StoreError::Conflict(err.to_string()))?;
        let failure = Failure::known(FailureKind::Internal, "run_failed", error_message.clone());
        status = update_run_status_tx(&mut tx, run_id, status, RunStatus::Failed, Some(&failure))
            .await?;
        TerminalPayloadCompletionOutcome {
            status,
            scan: scan.clone(),
            decision: TerminalPayloadCompletionDecision::Failed,
            completed: true,
            error_message: Some(error_message),
            idempotent_replay: false,
            notification: None,
        }
    } else if !scan.complete {
        TerminalPayloadCompletionOutcome {
            status,
            scan: scan.clone(),
            decision: TerminalPayloadCompletionDecision::ScanningHistory,
            completed: false,
            error_message: None,
            idempotent_replay: false,
            notification: None,
        }
    } else if !complete_success {
        TerminalPayloadCompletionOutcome {
            status,
            scan: scan.clone(),
            decision: TerminalPayloadCompletionDecision::SucceededReady,
            completed: false,
            error_message: None,
            idempotent_replay: false,
            notification: None,
        }
    } else {
        transition_run_status(status, RunStatus::Succeeded)
            .map_err(|err| StoreError::Conflict(err.to_string()))?;
        status = update_run_status_tx(&mut tx, run_id, status, RunStatus::Succeeded, None).await?;
        TerminalPayloadCompletionOutcome {
            status,
            scan: scan.clone(),
            decision: TerminalPayloadCompletionDecision::Succeeded,
            completed: true,
            error_message: None,
            idempotent_replay: false,
            notification: None,
        }
    };

    if status != initial_status {
        outcome.notification =
            Some(super::run_notifications::status_after_mutation_tx(&mut tx, run_id).await?);
    }

    if matches!(
        outcome.decision,
        TerminalPayloadCompletionDecision::Failed | TerminalPayloadCompletionDecision::Succeeded
    ) {
        record_terminal_payload_completion_idempotency(
            &mut tx,
            request_id,
            &command_scope,
            run_id,
            &outcome,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(outcome)
}
