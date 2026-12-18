use super::*;

mod reads;
pub(crate) use reads::{
    get_full_attempt, get_full_attempt_tx, list_full_run_attempts_tx,
    list_initial_attempts_by_node_ids_tx, list_run_attempts_by_ids_tx,
};

/// Common terminal effects, after the caller's locked, fenced status decision.
/// Placement and committed expansion remain history; only live authority and
/// an unconsumed worker expansion completion are cleared. Requeue is separate.
pub(crate) async fn complete_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
    observed_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    let updated = sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET completed_at = $2,
            dispatch_id = NULL,
            dispatch_token = NULL,
            lease_expires_at = NULL,
            pending_expansion = NULL,
            last_observed_at = $2
        WHERE id = $1 AND status IN ('succeeded', 'failed', 'skipped', 'killed')
        "#,
        execution_attempt_id,
        observed_at,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(format!(
            "attempt {execution_attempt_id} must be terminal before completing it"
        )));
    }
    Ok(())
}

// This preserves the shared SQL projection contract. Individual wire views do
// not consume every selected field, but SQLx still validates the full shape.
#[allow(dead_code)]
pub(super) struct AttemptProjectionDbRow {
    pub(super) id: Uuid,
    pub(super) execution_plan_id: Uuid,
    pub(super) run_id: Uuid,
    pub(super) node_id: String,
    pub(super) parent_node_id: Option<String>,
    pub(super) parent_attempt_id: Option<Uuid>,
    pub(super) runtime_call_id: Option<Uuid>,
    pub(super) attempt_number: i32,
    pub(super) status: String,
    pub(super) resolution: String,
    pub(super) materialized_node: Option<serde_json::Value>,
    pub(super) error_message: Option<String>,
    pub(super) started_at: Option<DateTime<Utc>>,
    pub(super) completed_at: Option<DateTime<Utc>>,
    pub(super) created_at: Option<DateTime<Utc>>,
    pub(super) dispatch_id: Option<String>,
    pub(super) dispatch_token: Option<String>,
    pub(super) claimed_connection_generation: Option<i64>,
    pub(super) execution_backend: String,
    pub(super) workspace_id: Option<Uuid>,
    pub(super) compute_pool_id: Option<Uuid>,
    pub(super) compute_endpoint_id: Option<Uuid>,
    pub(super) compute_endpoint_backend_id: Option<Uuid>,
    pub(super) effective_cache_key: Option<String>,
    pub(super) pending_expansion: Option<serde_json::Value>,
    pub(super) expansion_state: Option<serde_json::Value>,
    pub(super) source_run_id: Option<Uuid>,
    pub(super) node_inputs: Option<serde_json::Value>,
    pub(super) placement_failures: serde_json::Value,
    pub(super) enqueued_at: Option<DateTime<Utc>>,
    pub(super) queue_expires_at: Option<DateTime<Utc>>,
    pub(super) queue_timeout_s: i32,
    pub(super) priority: i32,
    pub(super) claimed_at: Option<DateTime<Utc>>,
    pub(super) lease_expires_at: Option<DateTime<Utc>>,
    pub(super) system_retry_count: i32,
    pub(super) system_retry_limit: i32,
    pub(super) block_retry_count: i32,
    pub(super) block_retry_limit: i32,
    pub(super) backend_handle: Option<serde_json::Value>,
    pub(super) resource_allocation: Option<serde_json::Value>,
    pub(super) last_observed_at: Option<DateTime<Utc>>,
    pub(super) node_config: Option<serde_json::Value>,
    pub(super) node_environment: Option<serde_json::Value>,
    pub(super) code_bundle_ref: Option<serde_json::Value>,
    pub(super) input_artifact_ids: Option<serde_json::Value>,
    pub(super) placement_backends: Option<serde_json::Value>,
    pub(super) max_execution_s: Option<i32>,
    pub(super) runner_reconnect_grace_s: i32,
    pub(super) unschedulable_timeout_s: Option<i32>,
    pub(super) kill_requested_at: Option<DateTime<Utc>>,
    pub(super) kill_error: Option<String>,
}

pub(super) fn attempt_projection_from_db(
    row: AttemptProjectionDbRow,
) -> Result<AttemptProjectionRow, StoreError> {
    let status = parse_attempt_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {} has invalid status {}",
            row.id, row.status
        ))
    })?;
    let execution_backend = ExecutionBackend::parse(&row.execution_backend).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {} has invalid execution backend {}",
            row.id, row.execution_backend
        ))
    })?;
    Ok(AttemptProjectionRow {
        execution_attempt_id: row.id,
        run_id: row.run_id,
        node_id: row.node_id,
        parent_node_id: row.parent_node_id,
        parent_attempt_id: row.parent_attempt_id,
        runtime_call_id: row.runtime_call_id,
        attempt_number: attempt_number_u32(row.id, row.attempt_number)?,
        status,
        resolution: Some(row.resolution),
        materialized_node: decode_materialized_node(row.materialized_node)?,
        error_message: row.error_message,
        started_at: row.started_at,
        completed_at: row.completed_at,
        created_at: row.created_at,
        dispatch_id: row.dispatch_id,
        claimed_connection_generation: row.claimed_connection_generation,
        execution_backend: Some(execution_backend),
        workspace_id: row.workspace_id,
        compute_pool_id: row.compute_pool_id,
        compute_endpoint_id: row.compute_endpoint_id,
        compute_endpoint_backend_id: row.compute_endpoint_backend_id,
        effective_cache_key: row.effective_cache_key,
        pending_expansion: row.pending_expansion,
        expansion_state: decode_attempt_expansion_state(row.id, row.expansion_state.as_ref())?,
        source_run_id: row.source_run_id,
        node_inputs: row.node_inputs,
        placement_failures: Some(row.placement_failures),
        enqueued_at: row.enqueued_at,
        queue_expires_at: row.queue_expires_at,
        queue_timeout_seconds: Some(row.queue_timeout_s),
        priority: Some(row.priority),
        claimed_at: row.claimed_at,
        lease_expires_at: row.lease_expires_at,
        system_retry_count: Some(row.system_retry_count),
        block_retry_count: Some(row.block_retry_count),
        system_retry_limit: Some(row.system_retry_limit),
        block_retry_limit: Some(row.block_retry_limit),
        backend_handle: row.backend_handle,
        resource_allocation: row
            .resource_allocation
            .map(ResourceAllocation::from_value)
            .transpose()
            .map_err(|error| StoreError::Conflict(format!("attempt {} has {error}", row.id)))?,
        last_observed_at: row.last_observed_at,
        node_config: row.node_config,
        node_environment: row.node_environment,
        input_artifact_ids: string_array_from_json(row.input_artifact_ids.as_ref()),
        placement_backends: execution_backend_array_from_json(row.placement_backends.as_ref())?,
        max_execution_seconds: row.max_execution_s,
        runner_reconnect_grace_seconds: Some(row.runner_reconnect_grace_s),
        unschedulable_timeout_seconds: row.unschedulable_timeout_s,
    })
}

type CancelableAttemptProjectionTuple = (
    Uuid,
    Uuid,
    String,
    i32,
    String,
    Option<String>,
    Option<DateTime<Utc>>,
    Option<String>,
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
);

pub(crate) fn row_to_cancelable_attempt_projection(
    row: CancelableAttemptProjectionTuple,
) -> Result<AttemptProjectionRow, StoreError> {
    let (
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
    ) = row;
    let status = parse_attempt_status(&status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {status}"
        ))
    })?;
    let mut attempt = AttemptProjectionRow::minimal(
        execution_attempt_id,
        run_id,
        node_id,
        attempt_number_u32(execution_attempt_id, attempt_number)?,
        status,
        error_message,
    );
    attempt.started_at = started_at;
    attempt.dispatch_id = dispatch_id;
    attempt.workspace_id = workspace_id;
    attempt.compute_pool_id = compute_pool_id;
    attempt.compute_endpoint_id = compute_endpoint_id;
    attempt.compute_endpoint_backend_id = compute_endpoint_backend_id;
    Ok(attempt)
}

pub(crate) async fn list_cancelable_attempts_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    let rows: Vec<CancelableAttemptProjectionTuple> = if node_ids.is_empty() {
        sqlx::query!(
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
            WHERE run_id = $1
              AND status IN (
                  'pending',
                  'context_pending',
                  'pending_placement',
                  'dispatched',
                  'running'
              )
            ORDER BY node_id ASC, attempt_number ASC
            LIMIT 128
            FOR UPDATE
            "#,
            run_id,
        )
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .map(|row| {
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
        .collect()
    } else {
        sqlx::query!(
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
            WHERE run_id = $1
              AND node_id = ANY($2)
              AND status IN (
                  'pending',
                  'context_pending',
                  'pending_placement',
                  'dispatched',
                  'running',
                  'killing'
              )
            ORDER BY node_id ASC, attempt_number ASC
            FOR UPDATE
            "#,
            run_id,
            node_ids,
        )
        .fetch_all(&mut **tx)
        .await?
        .into_iter()
        .map(|row| {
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
        .collect()
    };
    rows.into_iter()
        .map(row_to_cancelable_attempt_projection)
        .collect::<Result<Vec<_>, _>>()
}

pub(crate) fn attempt_has_backend_owner(attempt: &AttemptProjectionRow) -> bool {
    attempt.dispatch_id.is_some()
        || attempt.compute_endpoint_id.is_some()
        || attempt.compute_endpoint_backend_id.is_some()
}

pub(crate) fn is_unstarted_dispatched_attempt(attempt: &AttemptProjectionRow) -> bool {
    attempt.status == AttemptStatus::Dispatched
        && attempt.started_at.is_none()
        && !attempt_has_backend_owner(attempt)
}

pub(crate) fn unique_attempt_routes(attempts: &[AttemptProjectionRow]) -> Vec<AttemptRouteRow> {
    let mut routes = Vec::new();
    for attempt in attempts {
        let (Some(compute_endpoint_id), Some(workspace_id)) =
            (attempt.compute_endpoint_id, attempt.workspace_id)
        else {
            continue;
        };
        let route = AttemptRouteRow {
            compute_endpoint_id,
            workspace_id,
        };
        if !routes.contains(&route) {
            routes.push(route);
        }
    }
    routes.sort_by_key(|route| (route.compute_endpoint_id, route.workspace_id));
    routes
}

pub(crate) fn attempt_placement_failure_payload(
    failure: &AttemptPlacementFailureUpdate,
) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "reason".to_string(),
        serde_json::Value::String(failure.reason.clone()),
    );
    payload.insert(
        "at".to_string(),
        serde_json::Value::String(failure.at.to_rfc3339()),
    );
    if let Some(backend) = failure.backend.as_deref() {
        payload.insert(
            "backend".to_string(),
            serde_json::Value::String(backend.to_string()),
        );
    }
    match failure.details.as_ref() {
        Some(serde_json::Value::Object(details)) if details.is_empty() => {}
        Some(details) => {
            payload.insert("details".to_string(), details.clone());
        }
        None => {}
    }
    serde_json::Value::Object(payload)
}

pub(crate) fn decode_attempt_expansion_state(
    execution_attempt_id: Uuid,
    value: Option<&serde_json::Value>,
) -> Result<Option<AttemptExpansionState>, StoreError> {
    value
        .map(AttemptExpansionState::from_value)
        .transpose()
        .map_err(|error| {
            StoreError::Conflict(format!(
                "attempt {execution_attempt_id} has invalid committed expansion state: {error}"
            ))
        })
}

/// Lock every run referenced by an attempt batch in canonical run-id order.
/// Callers retain their original attempt order for validation and responses;
/// only acquisition of the shared run fences is normalized here.
pub(crate) async fn lock_runs_for_attempt_batch_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_ids: &[Uuid],
) -> Result<Vec<Uuid>, StoreError> {
    let run_ids = sqlx::query_scalar!(
        r#"
        SELECT runs.id AS "id!"
        FROM runs
        WHERE runs.id IN (
            SELECT execution_attempts.run_id
            FROM execution_attempts
            WHERE execution_attempts.id = ANY($1)
        )
        ORDER BY runs.id
        FOR UPDATE
        "#,
        execution_attempt_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(run_ids)
}

pub(crate) async fn list_connection_generation_active_attempts_for_update_tx(
    tx: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    // Fix the reconciliation cohort before acquiring locks. Attempts that
    // become active after this read belong to the next reconciliation pass.
    let candidate_ids: Vec<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM execution_attempts
        WHERE compute_endpoint_id = $1
          AND claimed_connection_generation = $2
          AND status IN ('dispatched', 'running', 'killing')
          AND dispatch_id IS NOT NULL
        ORDER BY created_at ASC, id ASC
        "#,
        compute_endpoint_id,
        connection_generation,
    )
    .fetch_all(&mut **tx)
    .await?;
    if candidate_ids.is_empty() {
        return Ok(Vec::new());
    }

    lock_runs_for_attempt_batch_tx(tx, &candidate_ids).await?;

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
            workspace_id,
            compute_pool_id,
            compute_endpoint_id,
            compute_endpoint_backend_id,
            effective_cache_key,
            pending_expansion,
            expansion_state,
            NULL::uuid AS source_run_id,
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
        WHERE id = ANY($3)
          AND compute_endpoint_id = $1
          AND claimed_connection_generation = $2
          AND status IN ('dispatched', 'running', 'killing')
          AND dispatch_id IS NOT NULL
        ORDER BY run_id ASC, created_at ASC, id ASC
        FOR UPDATE
        "#,
        compute_endpoint_id,
        connection_generation,
        &candidate_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    let mut attempts = rows
        .into_iter()
        .map(attempt_projection_from_db)
        .collect::<Result<Vec<_>, _>>()?;

    // Lock acquisition is canonical, while reconciliation still observes the
    // same order as the original cohort query.
    let candidate_order: HashMap<Uuid, usize> = candidate_ids
        .into_iter()
        .enumerate()
        .map(|(index, id)| (id, index))
        .collect();
    attempts.sort_by_key(|attempt| {
        candidate_order
            .get(&attempt.execution_attempt_id)
            .copied()
            .unwrap_or(usize::MAX)
    });
    Ok(attempts)
}

pub(crate) fn record_connection_generation_attempt_run(
    outcome: &mut ConnectionGenerationAttemptReconciliationOutcome,
    run_id: Uuid,
) {
    if !outcome.affected_run_ids.contains(&run_id) {
        outcome.affected_run_ids.push(run_id);
    }
}

pub(crate) async fn fail_attempt_with_error_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt: &AttemptProjectionRow,
    error_message: &str,
    observed_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    transition_attempt_status(attempt.status, AttemptStatus::Failed)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'failed',
            error_message = $3,
            last_observed_at = $2
        WHERE id = $1
        "#,
        attempt.execution_attempt_id,
        observed_at,
        error_message,
    )
    .execute(&mut **tx)
    .await?;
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
        attempt_status_event_payload(AttemptStatus::Failed, Some(error_message), None, None, &[]),
    )
    .await?;
    Ok(())
}

/// One fenced settlement for execution failures. Classification chooses the
/// allowance; counters, history, authority release, and redispatch have one owner.
/// None is a permanent platform error and never spends an execution retry.
pub(crate) async fn settle_attempt_failure_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt: &AttemptProjectionRow,
    category: Option<ExecutionRetryCategory>,
    reason: &str,
    details: Option<serde_json::Value>,
    observed_at: DateTime<Utc>,
) -> Result<AttemptStatus, StoreError> {
    let mut system_count = attempt
        .system_retry_count
        .ok_or_else(|| StoreError::Conflict("missing captured system retry count".into()))?;
    let mut block_count = attempt
        .block_retry_count
        .ok_or_else(|| StoreError::Conflict("missing captured block retry count".into()))?;
    let decision = match category {
        Some(ExecutionRetryCategory::System) => Some(attempt_retry_decision(
            attempt.compute_pool_id.is_some(),
            system_count,
            attempt.system_retry_limit.ok_or_else(|| {
                StoreError::Conflict("missing captured system retry limit".into())
            })?,
        )),
        Some(ExecutionRetryCategory::Block) => Some(attempt_retry_decision(
            attempt.compute_pool_id.is_some(),
            block_count,
            attempt
                .block_retry_limit
                .ok_or_else(|| StoreError::Conflict("missing captured block retry limit".into()))?,
        )),
        None => None,
    };
    let mut failures = match attempt.placement_failures.clone() {
        Some(serde_json::Value::Array(failures)) => failures,
        _ => {
            return Err(StoreError::Conflict(
                "attempt placement_failures must be an array".into(),
            ))
        }
    };
    let mut entry = attempt_placement_failure_payload(&AttemptPlacementFailureUpdate {
        reason: reason.to_owned(),
        at: observed_at,
        backend: attempt
            .execution_backend
            .map(|backend| backend.as_str().to_owned()),
        details,
    });
    let retrying = matches!(decision, Some(AttemptRetryDecision::Retry { .. }));
    if let Some(AttemptRetryDecision::Retry { next_retry_count }) = decision {
        match category {
            Some(ExecutionRetryCategory::System) => system_count = next_retry_count,
            Some(ExecutionRetryCategory::Block) => block_count = next_retry_count,
            None => unreachable!("retry requires a category"),
        }
        entry["retry"] = serde_json::json!(system_count + block_count);
        entry["category"] = serde_json::to_value(&category).expect("retry category serializes");
    }
    failures.push(entry);
    attempt_recovery::retain_placement_history(&mut failures);
    if retrying {
        requeue_attempt_claim_release_tx(
            tx,
            attempt,
            failures,
            system_count,
            block_count,
            reason,
            observed_at,
        )
        .await?;
        return Ok(AttemptStatus::PendingPlacement);
    }
    sqlx::query!(
        "UPDATE execution_attempts SET placement_failures = $2, last_observed_at = $3 WHERE id = $1",
        attempt.execution_attempt_id, serde_json::Value::Array(failures), observed_at,
    ).execute(&mut **tx).await?;
    let terminal_reason = match decision {
        Some(AttemptRetryDecision::NoComputePool) => {
            format!("{reason}; attempt has no compute pool to requeue")
        }
        Some(AttemptRetryDecision::Exhausted) => format!(
            "{reason}; {} retry limit exhausted",
            if category == Some(ExecutionRetryCategory::System) {
                "system"
            } else {
                "block"
            }
        ),
        _ => reason.to_owned(),
    };
    fail_attempt_with_error_tx(tx, attempt, &terminal_reason, observed_at).await?;
    Ok(AttemptStatus::Failed)
}

async fn requeue_attempt_claim_release_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt: &AttemptProjectionRow,
    failures: Vec<serde_json::Value>,
    system_retry_count: i32,
    block_retry_count: i32,
    reason: &str,
    observed_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    transition_attempt_status(attempt.status, AttemptStatus::PendingPlacement)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;
    let Some(compute_pool_id) = attempt.compute_pool_id else {
        return Err(StoreError::Conflict(format!(
            "attempt {} has no compute pool to requeue",
            attempt.execution_attempt_id
        )));
    };
    let queue_timeout_seconds = attempt.queue_timeout_seconds.unwrap_or(0);
    let queue_expires_at = observed_at + Duration::seconds(i64::from(queue_timeout_seconds));
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'pending_placement',
            compute_pool_id = $2,
            effective_cache_key = $3,
            node_config = $4,
            node_inputs = $5,
            node_environment = $6,
            placement_backends = $7,
            enqueued_at = $8,
            queue_expires_at = $9,
            placement_failures = $10,
            system_retry_count = $11,
            block_retry_count = $13,
            error_message = $12,
            claimed_at = NULL,
            lease_expires_at = NULL,
            dispatch_id = NULL,
            dispatch_token = NULL,
            claimed_connection_generation = NULL,
            compute_endpoint_id = NULL,
            workspace_id = NULL,
            compute_endpoint_backend_id = NULL,
            backend_handle = NULL,
            resource_allocation = NULL,
            last_observed_at = $8
        WHERE id = $1
        "#,
        attempt.execution_attempt_id,
        compute_pool_id,
        attempt.effective_cache_key.clone(),
        attempt.node_config.clone(),
        attempt.node_inputs.clone(),
        attempt.node_environment.clone(),
        execution_backend_array_json(attempt.placement_backends.clone()),
        observed_at,
        queue_expires_at,
        serde_json::Value::Array(failures),
        system_retry_count,
        format!("{reason}; retrying execution"),
        block_retry_count,
    )
    .execute(&mut **tx)
    .await?;
    create_placement_queue_depth_event(
        tx,
        attempt.execution_attempt_id,
        attempt.run_id,
        &attempt.node_id,
        compute_pool_id,
        attempt.node_environment.as_ref(),
        &attempt.placement_backends,
        observed_at,
        queue_expires_at,
    )
    .await
}

pub(crate) fn release_action_for_status(status: AttemptStatus) -> Result<String, StoreError> {
    Ok(attempt_claim_release_action_for_status(status)
        .map_err(|_| {
            StoreError::Conflict(format!(
                "release replay status {} is not a release outcome",
                attempt_status_wire(status)
            ))
        })?
        .as_str()
        .to_string())
}

pub(crate) fn attempt_number_u32(
    execution_attempt_id: Uuid,
    attempt_number: i32,
) -> Result<u32, StoreError> {
    u32::try_from(attempt_number).map_err(|_| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid attempt_number"
        ))
    })
}

pub(crate) async fn idempotent_attempt_command_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    execution_attempt_id: Uuid,
) -> Result<Option<AttemptTransitionOutcome>, StoreError> {
    let row = attempt_command_replay_status_tx(tx, request_id, command_kind, command_scope).await?;
    let row = if row.is_some() {
        row
    } else {
        lock_run_for_attempt_command_tx(tx, execution_attempt_id).await?;
        attempt_command_replay_status_tx(tx, request_id, command_kind, command_scope).await?
    };
    let Some(status) = row else {
        return Ok(None);
    };
    let row = sqlx::query!(
        r#"
        SELECT run_id, node_id, attempt_number
        FROM execution_attempts
        WHERE id = $1
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some((run_id, node_id, attempt_number)) =
        row.map(|row| (row.run_id, row.node_id, row.attempt_number))
    else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    Ok(Some(AttemptTransitionOutcome {
        execution_attempt_id,
        run_id,
        node_id,
        attempt_number: attempt_number_u32(execution_attempt_id, attempt_number)?,
        status,
        idempotent_replay: true,
    }))
}

pub(crate) async fn idempotent_attempt_command_replay_if_present(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    execution_attempt_id: Uuid,
) -> Result<Option<AttemptTransitionOutcome>, StoreError> {
    let Some(status) =
        attempt_command_replay_status_tx(tx, request_id, command_kind, command_scope).await?
    else {
        return Ok(None);
    };
    let row = sqlx::query!(
        "SELECT run_id, node_id, attempt_number FROM execution_attempts WHERE id = $1",
        execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    Ok(Some(AttemptTransitionOutcome {
        execution_attempt_id,
        run_id: row.run_id,
        node_id: row.node_id,
        attempt_number: attempt_number_u32(execution_attempt_id, row.attempt_number)?,
        status,
        idempotent_replay: true,
    }))
}

async fn attempt_command_replay_status_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
) -> Result<Option<AttemptStatus>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = $2
          AND command_scope = $3
        FOR UPDATE
        "#,
        request_id,
        command_kind,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(|result| decode_receipt(&result))
    .transpose()
}

pub(crate) async fn lock_run_for_attempt_command_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
) -> Result<Uuid, StoreError> {
    let run_id = sqlx::query_scalar!(
        r#"
        SELECT runs.id
        FROM runs
        JOIN execution_attempts ON execution_attempts.run_id = runs.id
        WHERE execution_attempts.id = $1
        FOR UPDATE OF runs
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    run_id.ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: execution_attempt_id,
    })
}

pub(crate) async fn lock_run_for_attempt_transition_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<(), StoreError> {
    let locked = sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?;
    if locked.is_none() {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    }
    Ok(())
}

pub(crate) async fn idempotent_attempt_projection_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    execution_attempt_id: Uuid,
) -> Result<Option<DispatchedAttemptMatchOutcome>, StoreError> {
    let row = attempt_command_replay_status_tx(tx, request_id, command_kind, command_scope).await?;
    let row = if row.is_some() {
        row
    } else {
        lock_run_for_attempt_command_tx(tx, execution_attempt_id).await?;
        attempt_command_replay_status_tx(tx, request_id, command_kind, command_scope).await?
    };
    let Some(status) = row else {
        return Ok(None);
    };
    let mut attempt = get_full_attempt_tx(tx, execution_attempt_id).await?;
    attempt.status = status;
    Ok(Some(DispatchedAttemptMatchOutcome {
        attempt: Some(attempt),
        idempotent_replay: true,
    }))
}

/// Replay an attempt command after the caller has already acquired the run
/// fence. Action commands use this form when a successful first request can
/// clear the live dispatch ownership before the caller receives its response.
pub(crate) async fn idempotent_attempt_projection_replay_after_run_lock(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    execution_attempt_id: Uuid,
) -> Result<Option<DispatchedAttemptMatchOutcome>, StoreError> {
    let Some(status) =
        attempt_command_replay_status_tx(tx, request_id, command_kind, command_scope).await?
    else {
        return Ok(None);
    };
    let mut attempt = get_full_attempt_tx(tx, execution_attempt_id).await?;
    attempt.status = status;
    Ok(Some(DispatchedAttemptMatchOutcome {
        attempt: Some(attempt),
        idempotent_replay: true,
    }))
}

/// Probe only for an already-committed exact replay.
///
/// A miss acquires no row lock, allowing endpoint-owned callers to take the
/// canonical endpoint fence before they proceed to the Run and attempt.
pub(crate) async fn idempotent_attempt_projection_replay_if_present(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    execution_attempt_id: Uuid,
) -> Result<Option<DispatchedAttemptMatchOutcome>, StoreError> {
    idempotent_attempt_projection_replay_after_run_lock(
        tx,
        request_id,
        command_kind,
        command_scope,
        execution_attempt_id,
    )
    .await
}

/*
 * Attempt command lock order is runs -> execution_attempts -> idempotency.
 * The idempotency row references runs, so inserting it after locking only the
 * attempt can otherwise deadlock with run-owned work that is waiting on the
 * same attempt. The replay helpers acquire the run fence on a cache miss and
 * re-read the key after that serialization point.
 */

pub(crate) async fn record_attempt_command_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    run_id: Uuid,
    status: AttemptStatus,
    created_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
        request_id,
        command_kind,
        command_scope,
        run_id,
        encode_receipt(&status)?,
        created_at,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) fn attempt_command_scope(run_id: Uuid, node_id: &str, attempt_number: u32) -> String {
    format!("attempt:{run_id}:{node_id}:{attempt_number}")
}

pub(crate) fn attempt_id_command_scope(command: &str, execution_attempt_id: Uuid) -> String {
    format!("attempt:{command}:{execution_attempt_id}")
}

pub(crate) fn action_identity_fingerprint(identity: &ActionAttemptIdentity) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    for value in [
        identity.execution_attempt_id.to_string(),
        identity.compute_endpoint_id.to_string(),
        identity.compute_endpoint_backend_id.to_string(),
        identity.dispatch_id.clone(),
        identity.capability.expose().to_string(),
    ] {
        hasher.update(value.as_bytes());
        hasher.update([0]);
    }
    format!("{:x}", hasher.finalize())
}

pub(crate) fn action_release_command_scope(
    identity: &ActionAttemptIdentity,
    reason: &str,
    details: Option<&serde_json::Value>,
) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(action_identity_fingerprint(identity));
    hasher.update([0]);
    hasher.update(reason.as_bytes());
    hasher.update([0]);
    if let Some(details) = details {
        hasher.update(details.to_string().as_bytes());
    }
    format!("action:release_attempt_claim:{:x}", hasher.finalize())
}

pub(crate) fn dispatched_attempt_identity_matches(
    request: &DispatchedAttemptMatch,
    current_status: AttemptStatus,
    run_id: Uuid,
    node_id: &str,
    dispatch_id: Option<&str>,
    dispatch_token: Option<&str>,
    compute_endpoint_id: Option<Uuid>,
    claimed_connection_generation: Option<i64>,
) -> bool {
    if run_id != request.run_id
        || node_id != request.node_id
        || dispatch_id != Some(request.dispatch_id.as_str())
        || dispatch_token != Some(request.dispatch_token.as_str())
    {
        return false;
    }
    if request.compute_endpoint_id.is_none() {
        return false;
    }
    if let Some(expected_compute_endpoint_id) = request.compute_endpoint_id {
        if compute_endpoint_id != Some(expected_compute_endpoint_id) {
            return false;
        }
    }
    if claimed_connection_generation != Some(request.connection_generation)
        && !current_status.is_live_route()
    {
        return false;
    }
    true
}

pub(crate) fn attempt_number_db(attempt_number: u32) -> Result<i32, StoreError> {
    i32::try_from(attempt_number)
        .map_err(|_| StoreError::Conflict(format!("invalid attempt_number {attempt_number}")))
}

/// JSONB is decoded once before persisted executable state reaches consumers.
pub(super) fn decode_materialized_node(
    value: Option<serde_json::Value>,
) -> Result<Option<ExecutableNode>, StoreError> {
    value
        .map(ExecutableNode::from_storage_json)
        .transpose()
        .map_err(StoreError::Internal)
}
