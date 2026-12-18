use super::*;
use athena_core_control::{
    leaf_dependency_closeout_decision, materialized_expander_dependency_closeout_decision,
    ExpanderDependencyCloseoutDecision, LeafDependencyCloseoutAction, DEP_FAILED_RESOLUTION,
};

pub(super) async fn list_run_attempts(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    // The trait's canonical attempt listing returns FULL projection rows —
    // the run engine reads materialized_node/resolution/dispatch state from
    // them (a narrow id/status read here left those fields None and parked
    // every leaf as "missing materialized state").
    let mut tx = pool.begin().await?;
    let rows = attempt_support::list_full_run_attempts_tx(&mut tx, run_id).await?;
    tx.commit().await?;
    Ok(rows)
}

/// Fetch the latest version of exact nodes, without reading their siblings or
/// any preceding attempt versions. Input names come from the admitted fragment.
pub(super) async fn get_run_attempts_by_node_ids(
    pool: &PgPool,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    if node_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut tx = pool.begin().await?;
    let ids = sqlx::query_scalar!(
        r#"
        SELECT attempt.id AS "id!"
        FROM unnest($2::text[]) AS dependency(node_id)
        CROSS JOIN LATERAL (
            SELECT id FROM execution_attempts
            WHERE run_id = $1 AND node_id = dependency.node_id
            ORDER BY attempt_number DESC LIMIT 1
        ) attempt
        "#,
        run_id,
        node_ids,
    )
    .fetch_all(&mut *tx)
    .await?;
    let rows = attempt_support::list_run_attempts_by_ids_tx(&mut tx, run_id, &ids).await?;
    tx.commit().await?;
    Ok(rows)
}

pub(super) async fn runtime_call_has_unfinished_attempts(
    pool: &PgPool,
    runtime_call_id: Uuid,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM execution_attempts
            WHERE runtime_call_id = $1
              AND status NOT IN ('succeeded', 'failed', 'killed', 'skipped')
        ) AS "unfinished!"
        "#,
        runtime_call_id,
    )
    .fetch_one(pool)
    .await
    .map_err(Into::into)
}

pub(super) async fn list_cancelable_runtime_call_nodes(
    pool: &PgPool,
    runtime_call_id: Uuid,
) -> Result<Vec<String>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT node_id FROM execution_attempts
        WHERE runtime_call_id = $1
          AND status NOT IN ('succeeded', 'failed', 'killed', 'skipped')
          AND status <> 'killing'
        ORDER BY node_id, attempt_number
        LIMIT 128
        "#,
        runtime_call_id,
    )
    .fetch_all(pool)
    .await
    .map_err(Into::into)
}

/// One page of actionable attempts, ordered by immutable identity. Callers
/// advance the disposable cursor even when a page is waiting on dependencies.
pub(super) async fn list_run_tick_attempts(
    pool: &PgPool,
    run_id: Uuid,
    after: Option<Uuid>,
    limit: i64,
) -> Result<RunTickAttemptPage, StoreError> {
    if !(1..=256).contains(&limit) {
        return Err(StoreError::Validation(
            "attempt tick page size must be between 1 and 256".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    let mut ids = sqlx::query_scalar!(
        r#"
        SELECT id
        FROM execution_attempts
        WHERE run_id = $1 AND id > $2
          AND (status IN ('pending', 'context_pending')
               OR (status = 'running' AND (
                   materialized_node #>> '{kind,role}' = 'expander'
                   OR pending_expansion IS NOT NULL OR expansion_state IS NOT NULL)))
        ORDER BY id
        LIMIT $3
        "#,
        run_id,
        after.unwrap_or(Uuid::nil()),
        limit + 1,
    )
    .fetch_all(&mut *tx)
    .await?;
    let has_more = ids.len() > limit as usize;
    ids.truncate(limit as usize);
    let next_cursor = has_more.then(|| ids.last().copied()).flatten();
    let mut attempts = attempt_support::list_run_attempts_by_ids_tx(&mut tx, run_id, &ids).await?;
    attempts.sort_unstable_by_key(|attempt| attempt.execution_attempt_id);
    tx.commit().await?;
    Ok(RunTickAttemptPage {
        attempts,
        next_cursor,
    })
}

pub(super) async fn leaf_dependency_closeout_for_attempt(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
) -> Result<LeafDependencyCloseoutDecision, StoreError> {
    let attempt = get_attempt_closeout_state(pool, execution_attempt_id).await?;
    let dependency_node_ids =
        materialized_dependency_node_ids(attempt.materialized_node.as_ref(), None);
    let dependencies =
        list_dependency_attempt_states(pool, attempt.run_id, &dependency_node_ids).await?;
    let dependency_decision = attempt_dependencies_decision(&dependency_node_ids, &dependencies);
    let closeout = leaf_dependency_closeout_decision(
        attempt.status,
        attempt.resolution.as_deref(),
        &dependency_decision,
    );
    if let Some(next_status) = closeout.status {
        let transition_request_id = format!("{request_id}:leaf-closeout:{execution_attempt_id}");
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
    }
    Ok(leaf_dependency_closeout_runtime_outcome(closeout, &attempt))
}

pub(super) async fn expander_dependency_closeout_for_attempt(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
) -> Result<ExpanderDependencyCloseoutDecision, StoreError> {
    let attempt = get_attempt_closeout_state(pool, execution_attempt_id).await?;
    let dependency_node_ids =
        materialized_dependency_node_ids(attempt.materialized_node.as_ref(), None);
    let dependencies =
        list_dependency_attempt_states(pool, attempt.run_id, &dependency_node_ids).await?;
    let dependency_decision = attempt_dependencies_decision(&dependency_node_ids, &dependencies);
    let closeout = materialized_expander_dependency_closeout_decision(&dependency_decision);
    if let Some(next_status) = closeout.status {
        if !(attempt.status == AttemptStatus::Skipped
            && next_status == AttemptStatus::Skipped
            && attempt.resolution.as_deref().map(str::trim) == Some(DEP_FAILED_RESOLUTION))
        {
            let transition_request_id =
                format!("{request_id}:expander-closeout:{execution_attempt_id}");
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
        }
    }
    Ok(closeout)
}

pub(super) async fn get_attempt(
    pool: &PgPool,
    execution_attempt_id: Uuid,
) -> Result<AttemptProjectionRow, StoreError> {
    attempt_support::get_full_attempt(pool, execution_attempt_id).await
}

pub(super) async fn list_pending_placement_attempts(
    pool: &PgPool,
    compute_pool_id: Uuid,
    limit: Option<i64>,
    exclude_execution_attempt_ids: &[Uuid],
    eligible_backend: Option<&str>,
    exclude_run_ids: &[Uuid],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    let rows = sqlx::query_as!(
        attempt_support::AttemptProjectionDbRow,
        r#"
        SELECT
            ea.id,
            ea.execution_plan_id,
            ea.run_id,
            ea.node_id,
            ea.parent_node_id,
            ea.parent_attempt_id,
            ea.runtime_call_id,
            ea.attempt_number,
            ea.status,
            ea.resolution,
            ea.materialized_node,
            ea.error_message,
            ea.started_at,
            ea.completed_at,
            ea.created_at,
            ea.dispatch_id,
            ea.dispatch_token,
            ea.claimed_connection_generation,
            ea.execution_backend,
            ea.workspace_id,
            ea.compute_pool_id,
            ea.compute_endpoint_id,
            ea.compute_endpoint_backend_id,
            ea.effective_cache_key,
            ea.pending_expansion,
            ea.expansion_state,
            NULL::uuid AS source_run_id,
            ea.node_inputs,
            ea.placement_failures,
            ea.enqueued_at,
            ea.queue_expires_at,
            ea.queue_timeout_s,
            ea.priority,
            ea.claimed_at,
            ea.lease_expires_at,
            ea.system_retry_count,
            ea.block_retry_count,
            ea.system_retry_limit,
            ea.block_retry_limit,
            ea.backend_handle,
            ea.resource_allocation,
            ea.last_observed_at,
            ea.node_config,
            ea.node_environment,
            ea.code_bundle_ref,
            ea.input_artifact_ids,
            ea.placement_backends,
            ea.max_execution_s,
            ea.runner_reconnect_grace_s,
            ea.unschedulable_timeout_s,
            ea.kill_requested_at,
            ea.kill_error
        FROM execution_attempts ea
        JOIN runs r ON r.id = ea.run_id
        WHERE ea.compute_pool_id = $1
          AND ea.status = 'pending_placement'
          AND r.status = 'running'
          AND (
              cardinality($2::uuid[]) = 0
              OR ea.id <> ALL($2::uuid[])
          )
          AND ($4::text IS NULL OR ea.placement_backends ? $4)
          AND ea.run_id <> ALL($5::uuid[])
          AND (
              ea.runtime_call_id IS NULL
              OR EXISTS (
                  SELECT 1
                  FROM runtime_calls call
                  WHERE call.id = ea.runtime_call_id
                    AND call.state IN ('pending', 'running')
                    AND call.cancel_requested_at IS NULL
              )
          )
        ORDER BY ea.priority ASC, ea.last_observed_at ASC NULLS FIRST,
                 ea.enqueued_at ASC, ea.created_at ASC, ea.id ASC
        LIMIT $3
        "#,
        compute_pool_id,
        exclude_execution_attempt_ids,
        limit,
        eligible_backend,
        exclude_run_ids,
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(attempt_support::attempt_projection_from_db)
        .collect::<Result<Vec<_>, _>>()
}

/// Move inspected-but-not-dispatchable attempts behind their uninspected
/// peers at the same priority without changing their true enqueue time or
/// deadline. This is the durable cursor for bounded placement scans, so a
/// blocked queue head cannot starve later runnable work across polls or
/// control-api replicas.
pub(super) async fn defer_pending_placement_attempts(
    pool: &PgPool,
    execution_attempt_ids: &[Uuid],
) -> Result<(), StoreError> {
    if execution_attempt_ids.is_empty() {
        return Ok(());
    }
    sqlx::query!(
        "UPDATE execution_attempts \
         SET last_observed_at = GREATEST( \
             COALESCE(last_observed_at, statement_timestamp()), \
             statement_timestamp() \
         ) \
         WHERE id = ANY($1) AND status = 'pending_placement'",
        execution_attempt_ids
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn count_active_attempts(
    pool: &PgPool,
    filter: ActiveAttemptCountFilter,
) -> Result<i64, StoreError> {
    let count: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) AS "count!"
        FROM execution_attempts
        WHERE status IN ('dispatched', 'running', 'killing')
          AND dispatch_id IS NOT NULL
          AND ($1::uuid IS NULL OR compute_endpoint_id = $1)
          AND ($2::bigint IS NULL OR claimed_connection_generation = $2)
          AND ($3::uuid IS NULL OR compute_endpoint_backend_id = $3)
          AND ($4::uuid IS NULL OR compute_pool_id = $4)
        "#,
        filter.compute_endpoint_id,
        filter.connection_generation,
        filter.compute_endpoint_backend_id,
        filter.compute_pool_id,
    )
    .fetch_one(pool)
    .await?;
    Ok(count)
}

pub(super) async fn list_owned_active_attempts(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
    active_statuses: &[AttemptStatus],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    if connection_generation < 1 {
        return Err(StoreError::Conflict(
            "connection_generation is required".to_string(),
        ));
    }
    let status_values = active_status_values(active_statuses);
    let rows = sqlx::query_as!(
        attempt_support::AttemptProjectionDbRow,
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
        WHERE compute_endpoint_id = $1
          AND claimed_connection_generation = $2
          AND status = ANY($3)
          AND dispatch_id IS NOT NULL
        ORDER BY created_at ASC, id ASC
        "#,
        compute_endpoint_id,
        connection_generation,
        &status_values
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(attempt_support::attempt_projection_from_db)
        .collect::<Result<Vec<_>, _>>()
}

pub(super) async fn list_active_attempts(
    pool: &PgPool,
    filter: ActiveAttemptCountFilter,
    active_statuses: &[AttemptStatus],
) -> Result<Vec<AttemptProjectionRow>, StoreError> {
    if filter.compute_endpoint_id.is_none()
        && filter.compute_pool_id.is_none()
        && filter.connection_generation.is_none()
        && filter.compute_endpoint_backend_id.is_none()
    {
        return Err(StoreError::Conflict(
            "at least one active attempt filter is required".to_string(),
        ));
    }
    let status_values = active_status_values(active_statuses);
    let rows = sqlx::query_as!(
        attempt_support::AttemptProjectionDbRow,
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
        WHERE status = ANY($1)
          AND dispatch_id IS NOT NULL
          AND ($2::uuid IS NULL OR compute_endpoint_id = $2)
          AND ($3::bigint IS NULL OR claimed_connection_generation = $3)
          AND ($4::uuid IS NULL OR compute_endpoint_backend_id = $4)
          AND ($5::uuid IS NULL OR compute_pool_id = $5)
        ORDER BY created_at ASC, id ASC
        "#,
        &status_values,
        filter.compute_endpoint_id,
        filter.connection_generation,
        filter.compute_endpoint_backend_id,
        filter.compute_pool_id
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(attempt_support::attempt_projection_from_db)
        .collect::<Result<Vec<_>, _>>()
}

struct ComputeSummaryAttemptDbRow {
    id: Uuid,
    run_id: Uuid,
    node_id: String,
    compute_pool_id: Option<Uuid>,
    compute_endpoint_id: Option<Uuid>,
    compute_endpoint_backend_id: Option<Uuid>,
    started_at: Option<DateTime<Utc>>,
    enqueued_at: Option<DateTime<Utc>>,
    created_at: Option<DateTime<Utc>>,
    priority: i32,
    node_environment: Option<serde_json::Value>,
    placement_backends: Option<serde_json::Value>,
    pending: bool,
}

pub(super) async fn list_compute_summary_attempts(
    pool: &PgPool,
    compute_pool_ids: &[Uuid],
) -> Result<Vec<ComputeSummaryAttemptRow>, StoreError> {
    if compute_pool_ids.is_empty() {
        return Ok(Vec::new());
    }
    let active_statuses = active_status_values(&[]);
    let rows = sqlx::query_as!(
        ComputeSummaryAttemptDbRow,
        r#"
        SELECT id, run_id, node_id, compute_pool_id, compute_endpoint_id,
            compute_endpoint_backend_id, started_at, enqueued_at, created_at,
            priority, node_environment, placement_backends,
            (status = 'pending_placement') AS "pending!"
        FROM execution_attempts ea
        WHERE compute_pool_id = ANY($2::uuid[])
          AND (
            (status = ANY($1) AND dispatch_id IS NOT NULL)
            OR (
              status = 'pending_placement'
              AND EXISTS (SELECT 1 FROM runs r WHERE r.id = ea.run_id AND r.status = 'running')
              AND (runtime_call_id IS NULL OR EXISTS (
                SELECT 1 FROM runtime_calls call WHERE call.id = ea.runtime_call_id
                  AND call.state IN ('pending', 'running') AND call.cancel_requested_at IS NULL
              ))
            )
          )
        ORDER BY array_position($2::uuid[], compute_pool_id),
          (status = 'pending_placement') ASC,
          CASE WHEN status = 'pending_placement' THEN priority END ASC,
          CASE WHEN status = 'pending_placement' THEN last_observed_at END ASC NULLS FIRST,
          CASE WHEN status = 'pending_placement' THEN enqueued_at END ASC,
          created_at ASC, id ASC
        "#,
        &active_statuses,
        compute_pool_ids,
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(ComputeSummaryAttemptRow {
                execution_attempt_id: row.id,
                run_id: row.run_id,
                node_id: row.node_id,
                compute_pool_id: row.compute_pool_id,
                compute_endpoint_id: row.compute_endpoint_id,
                compute_endpoint_backend_id: row.compute_endpoint_backend_id,
                started_at: row.started_at,
                enqueued_at: row.enqueued_at,
                created_at: row.created_at,
                priority: row.priority,
                node_environment: row.node_environment,
                placement_backends: execution_backend_array_from_json(
                    row.placement_backends.as_ref(),
                )?,
                pending: row.pending,
            })
        })
        .collect()
}

pub(super) async fn list_active_compute_endpoint_backend_refs(
    pool: &PgPool,
    compute_endpoint_backend_ids: &[Uuid],
    active_statuses: &[AttemptStatus],
) -> Result<Vec<Uuid>, StoreError> {
    if compute_endpoint_backend_ids.is_empty() {
        return Ok(Vec::new());
    }
    let status_values = active_status_values(active_statuses);
    let rows: Vec<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT DISTINCT compute_endpoint_backend_id AS "compute_endpoint_backend_id!"
        FROM execution_attempts
        WHERE compute_endpoint_backend_id = ANY($1)
          AND status = ANY($2)
          AND dispatch_id IS NOT NULL
          AND compute_endpoint_backend_id IS NOT NULL
        ORDER BY compute_endpoint_backend_id ASC
        "#,
        compute_endpoint_backend_ids,
        &status_values,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub(super) async fn list_live_attempt_routes(
    pool: &PgPool,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<AttemptRouteRow>, StoreError> {
    let rows: Vec<AttemptRouteRow> = if node_ids.is_empty() {
        sqlx::query!(
            r#"
            SELECT DISTINCT compute_endpoint_id AS "compute_endpoint_id!", workspace_id AS "workspace_id!"
            FROM execution_attempts
            WHERE run_id = $1
              AND status IN ('dispatched', 'running', 'killing')
              AND dispatch_id IS NOT NULL
              AND compute_endpoint_id IS NOT NULL
              AND workspace_id IS NOT NULL
            ORDER BY compute_endpoint_id ASC, workspace_id ASC
            "#,
            run_id,
        )
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|row| AttemptRouteRow {
            compute_endpoint_id: row.compute_endpoint_id,
            workspace_id: row.workspace_id,
        })
        .collect()
    } else {
        sqlx::query!(
            r#"
            SELECT DISTINCT compute_endpoint_id AS "compute_endpoint_id!", workspace_id AS "workspace_id!"
            FROM execution_attempts
            WHERE run_id = $1
              AND node_id = ANY($2)
              AND status IN ('dispatched', 'running', 'killing')
              AND dispatch_id IS NOT NULL
              AND compute_endpoint_id IS NOT NULL
              AND workspace_id IS NOT NULL
            ORDER BY compute_endpoint_id ASC, workspace_id ASC
            "#,
            run_id,
            node_ids,
        )
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|row| AttemptRouteRow {
            compute_endpoint_id: row.compute_endpoint_id,
            workspace_id: row.workspace_id,
        })
        .collect()
    };
    Ok(rows)
}

pub(super) async fn list_killing_attempt_dispatches(
    pool: &PgPool,
    filter: KillingAttemptDispatchFilter,
) -> Result<Vec<String>, StoreError> {
    if filter.connection_generation < 1 {
        return Err(StoreError::Conflict(
            "connection_generation is required".to_string(),
        ));
    }
    let compute_endpoint_id = filter
        .compute_endpoint_id
        .ok_or_else(|| StoreError::Conflict("compute_endpoint_id is required".to_string()))?;
    let rows: Vec<String> = sqlx::query_scalar!(
        r#"
        SELECT dispatch_id AS "dispatch_id!"
        FROM execution_attempts
        WHERE compute_endpoint_id = $1
          AND claimed_connection_generation = $2
          AND dispatch_id IS NOT NULL
          AND status = 'killing'
        ORDER BY created_at ASC, id ASC
        "#,
        compute_endpoint_id,
        filter.connection_generation,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

fn active_status_values(active_statuses: &[AttemptStatus]) -> Vec<String> {
    if active_statuses.is_empty() {
        vec![
            attempt_status_wire(AttemptStatus::Dispatched).to_string(),
            attempt_status_wire(AttemptStatus::Running).to_string(),
            attempt_status_wire(AttemptStatus::Killing).to_string(),
        ]
    } else {
        active_statuses
            .iter()
            .map(|status| attempt_status_wire(*status).to_string())
            .collect()
    }
}

#[derive(Debug, Clone)]
pub(super) struct AttemptCloseoutState {
    pub(super) execution_attempt_id: Uuid,
    pub(super) run_id: Uuid,
    pub(super) node_id: String,
    pub(super) attempt_number: u32,
    pub(super) status: AttemptStatus,
    pub(super) resolution: Option<String>,
    pub(super) error_message: Option<String>,
    pub(super) materialized_node: Option<ExecutableNode>,
    pub(super) expansion_state: Option<athena_core_control::AttemptExpansionState>,
}

pub(super) async fn get_attempt_closeout_state(
    pool: &PgPool,
    execution_attempt_id: Uuid,
) -> Result<AttemptCloseoutState, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT id, run_id, node_id, attempt_number, status, resolution, error_message,
               materialized_node, expansion_state
        FROM execution_attempts
        WHERE id = $1
        "#,
        execution_attempt_id,
    )
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let status = parse_attempt_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {}",
            row.status
        ))
    })?;
    let expansion_state = row
        .expansion_state
        .as_ref()
        .map(athena_core_control::AttemptExpansionState::from_value)
        .transpose()
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    Ok(AttemptCloseoutState {
        execution_attempt_id,
        run_id: row.run_id,
        node_id: row.node_id,
        attempt_number: attempt_number_u32(execution_attempt_id, row.attempt_number)?,
        status,
        resolution: Some(row.resolution),
        error_message: row.error_message,
        materialized_node: super::attempt_support::decode_materialized_node(row.materialized_node)?,
        expansion_state,
    })
}

/// Read only the latest attempt of each named dependency. A run's completed
/// iterations and unrelated map items never participate in this decision.
async fn list_dependency_attempt_states(
    pool: &PgPool,
    run_id: Uuid,
    node_ids: &[String],
) -> Result<Vec<DependencyAttemptState>, StoreError> {
    if node_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"
        SELECT attempt.id AS "id!", dependency.node_id AS "node_id!",
               attempt.status AS "status!", attempt.resolution AS "resolution!",
               COALESCE((attempt.materialized_node->>'allow_failure')::boolean, false) AS "allow_failure!"
        FROM unnest($2::text[]) AS dependency(node_id)
        CROSS JOIN LATERAL (
            SELECT id, status, resolution, materialized_node FROM execution_attempts
            WHERE run_id = $1 AND node_id = dependency.node_id
            ORDER BY attempt_number DESC LIMIT 1
        ) attempt
        "#,
        run_id,
        node_ids,
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(DependencyAttemptState {
                node_id: row.node_id,
                status: parse_attempt_status(&row.status).ok_or_else(|| {
                    StoreError::Conflict(format!(
                        "attempt {} has invalid status {}",
                        row.id, row.status
                    ))
                })?,
                resolution: Some(row.resolution),
                allow_failure: row.allow_failure,
            })
        })
        .collect()
}

pub(super) async fn is_allowed_failure_terminal_attempt(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
) -> Result<bool, StoreError> {
    let allowed = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(
            (status IN ('failed', 'killed')
             OR (status = 'skipped' AND resolution = 'dep_failed'))
            AND COALESCE((materialized_node->>'allow_failure')::boolean, false),
            false
        ) AS "allowed!"
        FROM execution_attempts
        WHERE run_id = $1 AND node_id = $2
        ORDER BY attempt_number DESC
        LIMIT 1
        "#,
        run_id,
        node_id,
    )
    .fetch_optional(pool)
    .await?;
    Ok(allowed.unwrap_or(false))
}

pub(super) async fn map_item_has_unhandled_failure(
    pool: &PgPool,
    run_id: Uuid,
    child_node_ids: &[String],
) -> Result<bool, StoreError> {
    if child_node_ids.is_empty() {
        return Ok(false);
    }
    let failed = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1
            FROM unnest($2::text[]) AS child(node_id)
            CROSS JOIN LATERAL (
                SELECT status, resolution, materialized_node
                FROM execution_attempts
                WHERE run_id = $1 AND node_id = child.node_id
                ORDER BY attempt_number DESC
                LIMIT 1
            ) attempt
            WHERE (attempt.status IN ('failed', 'killed')
                   OR (attempt.status = 'skipped' AND attempt.resolution = 'dep_failed'))
              AND NOT COALESCE((attempt.materialized_node->>'allow_failure')::boolean, false)
        ) AS "failed!"
        "#,
        run_id,
        child_node_ids,
    )
    .fetch_one(pool)
    .await?;
    Ok(failed)
}

fn leaf_dependency_closeout_runtime_outcome(
    closeout: LeafDependencyCloseoutDecision,
    attempt: &AttemptCloseoutState,
) -> LeafDependencyCloseoutDecision {
    if closeout.action == LeafDependencyCloseoutAction::Noop
        && attempt.status == AttemptStatus::Skipped
        && attempt.resolution.as_deref().map(str::trim) == Some(DEP_FAILED_RESOLUTION)
    {
        return LeafDependencyCloseoutDecision {
            action: LeafDependencyCloseoutAction::Skip,
            status: Some(AttemptStatus::Skipped),
            resolution: Some(DEP_FAILED_RESOLUTION.to_string()),
            error_message: attempt
                .error_message
                .clone()
                .or_else(|| Some("Skipped: dependency failed".to_string())),
        };
    }
    closeout
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaf_closeout_runtime_outcome_reports_existing_dep_skip_as_closed() {
        let attempt = AttemptCloseoutState {
            execution_attempt_id: Uuid::nil(),
            run_id: Uuid::nil(),
            node_id: "leaf".to_string(),
            attempt_number: 1,
            status: AttemptStatus::Skipped,
            resolution: Some(DEP_FAILED_RESOLUTION.to_string()),
            error_message: Some("Skipped: upstream dependency failed (upstream)".to_string()),
            materialized_node: None,
            expansion_state: None,
        };
        let closeout = LeafDependencyCloseoutDecision {
            action: LeafDependencyCloseoutAction::Noop,
            status: None,
            resolution: None,
            error_message: None,
        };

        let outcome = leaf_dependency_closeout_runtime_outcome(closeout, &attempt);

        assert_eq!(outcome.action, LeafDependencyCloseoutAction::Skip);
        assert_eq!(outcome.status, Some(AttemptStatus::Skipped));
        assert_eq!(outcome.resolution.as_deref(), Some(DEP_FAILED_RESOLUTION));
    }
}
