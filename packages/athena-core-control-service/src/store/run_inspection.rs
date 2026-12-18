use super::*;

pub(super) async fn list_run_attempt_summaries(
    pool: &PgPool,
    filter: RunAttemptSummaryFilter,
) -> Result<RunAttemptSummaryPage, StoreError> {
    if filter.offset < 0 || filter.limit < 0 {
        return Err(StoreError::Validation(
            "inspection offset and limit must be nonnegative".into(),
        ));
    }
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let run = sqlx::query!(
        r#"SELECT runs.status, runs.principal_user_id AS "principal_user_id?", plan.id AS "plan_id?"
        FROM runs LEFT JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1"#,
        filter.run_id,
    ).fetch_optional(&mut *tx).await?.ok_or(StoreError::NotFound { entity: "Run", id: filter.run_id })?;
    run_projections::validate_browser_run_identity(
        filter.run_id,
        &run.status,
        run.principal_user_id,
        run.plan_id.is_some(),
    )?;
    let parent_node = if let Some(id) = filter.parent_attempt_id {
        Some(
            sqlx::query_scalar!(
                "SELECT node_id FROM execution_attempts WHERE id = $1 AND run_id = $2",
                id,
                filter.run_id
            )
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Attempt",
                id,
            })?,
        )
    } else {
        None
    };
    // Select retries before filtering status. A previous failed retry must not
    // make the current node appear failed. Only summary columns cross the wire.
    let rows = sqlx::query!(
        r#"
        WITH candidates AS (
            SELECT id, node_id, parent_node_id, parent_attempt_id, attempt_number,
                   status, resolution, started_at, completed_at, system_retry_count, block_retry_count, placement_failures,
                   error_message IS NOT NULL AS has_error,
                   row_number() OVER (PARTITION BY btrim(node_id) ORDER BY attempt_number DESC, id DESC) AS retry_rank
            FROM execution_attempts
            WHERE run_id = $1
              AND CASE WHEN $2::boolean THEN
                parent_attempt_id IS NOT DISTINCT FROM $3::uuid
                AND parent_node_id IS NOT DISTINCT FROM $4::text
                AND ($5::text IS NULL OR node_id = $5)
                AND btrim(node_id) <> ''
              ELSE node_id = $5 AND ($3::uuid IS NULL OR parent_attempt_id = $3) END
        ), selected AS MATERIALIZED (
            SELECT * FROM candidates
            WHERE (NOT $2 OR retry_rank = 1) AND ($6::text IS NULL OR status = $6)
        ), page AS (
            SELECT * FROM selected ORDER BY node_id COLLATE "C", attempt_number, id LIMIT $7 OFFSET $8
        )
        SELECT totals.total AS "total!", page.id AS "id?", page.node_id AS "node_id?",
               page.parent_node_id, page.parent_attempt_id,
               page.attempt_number AS "attempt_number?", page.status AS "status?",
               page.resolution AS "resolution?", page.started_at, page.completed_at,
               page.has_error AS "has_error?",
               page.system_retry_count AS "system_retry_count?", page.block_retry_count AS "block_retry_count?", page.placement_failures AS "placement_failures?",
               (SELECT count(DISTINCT btrim(child.node_id)) FROM execution_attempts child
                WHERE child.run_id = $1 AND child.parent_attempt_id = page.id
                  AND child.parent_node_id = page.node_id AND btrim(child.node_id) <> '') AS "child_count!"
        FROM (SELECT count(*) AS total FROM selected) totals
        LEFT JOIN page ON true
        ORDER BY page.node_id COLLATE "C", page.attempt_number, page.id
        "#,
        filter.run_id, filter.latest_per_node, filter.parent_attempt_id, parent_node,
        filter.node_id, filter.status, filter.limit, filter.offset,
    ).fetch_all(&mut *tx).await?;
    let total = rows.first().map_or(0, |row| row.total as usize);
    let mut summaries = Vec::new();
    for row in rows {
        let Some(id) = row.id else { continue };
        let status = row.status.expect("present page row");
        summaries.push(RunAttemptSummaryRow {
            attempt_id: id,
            node_id: row.node_id.expect("present page row"),
            parent_node_id: row.parent_node_id,
            parent_attempt_id: row.parent_attempt_id,
            attempt_number: row.attempt_number.expect("present page row") as u32,
            recovery: attempt_recovery::project_attempt_recovery(
                row.system_retry_count,
                row.block_retry_count,
                row.placement_failures.as_ref(),
            )?,
            status: parse_attempt_status(&status).ok_or_else(|| {
                StoreError::Conflict(format!("attempt {id} has invalid status {status}"))
            })?,
            resolution: row.resolution.expect("present page row"),
            child_count: row.child_count as usize,
            started_at: row.started_at,
            completed_at: row.completed_at,
            has_error: row.has_error.expect("present page row"),
        });
    }
    tx.commit().await?;
    Ok(RunAttemptSummaryPage {
        rows: summaries,
        total,
    })
}

pub(super) async fn get_run_inspection_plan(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunInspectionPlan, StoreError> {
    read_run_plan(pool, run_id).await
}

pub(super) async fn read_run_plan<'e>(
    executor: impl sqlx::Executor<'e, Database = Postgres>,
    run_id: Uuid,
) -> Result<RunInspectionPlan, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT runs.status, runs.principal_user_id AS "principal_user_id?", runs.launch_source,
               plan.id AS "plan_id?", plan.payload AS "payload?"
        FROM runs LEFT JOIN compiled_execution_plans plan ON plan.run_id = runs.id
        WHERE runs.id = $1
        "#,
        run_id,
    )
    .fetch_optional(executor)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    let source = parse_launch_source(row.launch_source)?;
    let plan = run_projections::parse_browser_plan(
        run_id,
        &row.status,
        row.principal_user_id,
        &source,
        row.plan_id,
        row.payload,
    )?;
    Ok(RunInspectionPlan {
        execution_plan_id: row.plan_id,
        compiled_plan: plan,
    })
}

pub(super) async fn get_run_inspection_profile(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<Option<serde_json::Value>, StoreError> {
    read_run_profile(pool, run_id).await
}

async fn read_run_profile<'e>(
    executor: impl sqlx::Executor<'e, Database = Postgres>,
    run_id: Uuid,
) -> Result<Option<serde_json::Value>, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT runs.status, runs.principal_user_id AS "principal_user_id?",
               plan.id AS "plan_id?", plan.payload->'launch_snapshot'->'run_profile' AS "profile?"
        FROM runs LEFT JOIN compiled_execution_plans plan ON plan.run_id = runs.id
        WHERE runs.id = $1
        "#,
        run_id,
    )
    .fetch_optional(executor)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    run_projections::validate_browser_run_identity(
        run_id,
        &row.status,
        row.principal_user_id,
        row.plan_id.is_some(),
    )?;
    Ok(row.profile)
}

pub(super) async fn get_run_attempt_inspection(
    pool: &PgPool,
    run_id: Uuid,
    attempt_id: Uuid,
) -> Result<RunAttemptInspection, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let attempt = inspection_attempt_tx(&mut tx, run_id, attempt_id).await?;
    let mut pool_names = run_projections::compute_pool_names_by_id_tx(
        &mut tx,
        &attempt.compute_pool_id.into_iter().collect::<Vec<_>>(),
    )
    .await?;
    let mut endpoint_names = run_projections::compute_endpoint_names_by_id_tx(
        &mut tx,
        &attempt.compute_endpoint_id.into_iter().collect::<Vec<_>>(),
    )
    .await?;
    let outputs =
        execution_outputs::list_deleted_outputs_for_attempt_ids_tx(&mut tx, &[attempt_id]).await?;
    let child_count = sqlx::query_scalar!(
        r#"SELECT count(DISTINCT btrim(node_id)) AS "count!" FROM execution_attempts
           WHERE run_id = $1 AND parent_attempt_id = $2 AND parent_node_id = $3 AND btrim(node_id) <> ''"#,
        run_id, attempt_id, attempt.node_id,
    ).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(RunAttemptInspection {
        compute_pool_name: attempt
            .compute_pool_id
            .and_then(|id| pool_names.remove(&id)),
        compute_endpoint_name: attempt
            .compute_endpoint_id
            .and_then(|id| endpoint_names.remove(&id)),
        attempt,
        outputs,
        child_count: child_count as usize,
    })
}

pub(super) async fn get_run_child_graph(
    pool: &PgPool,
    run_id: Uuid,
    parent_id: Uuid,
) -> Result<RunChildGraphInspection, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let parent = inspection_attempt_tx(&mut tx, run_id, parent_id).await?;
    let children = sqlx::query!(
        r#"
        SELECT selected.id,
               (SELECT count(DISTINCT btrim(child.node_id)) FROM execution_attempts child
                WHERE child.run_id = $1 AND child.parent_attempt_id = selected.id
                  AND child.parent_node_id = selected.node_id AND btrim(child.node_id) <> '') AS "child_count!"
        FROM (
            SELECT DISTINCT ON (btrim(node_id)) id, node_id
            FROM execution_attempts
            WHERE run_id = $1 AND parent_attempt_id = $2 AND parent_node_id = $3
              AND btrim(node_id) <> ''
            ORDER BY btrim(node_id), attempt_number DESC, id DESC
        ) selected
        "#,
        run_id, parent_id, parent.node_id,
    ).fetch_all(&mut *tx).await?;
    let ids = children.iter().map(|child| child.id).collect::<Vec<_>>();
    let child_counts = children
        .into_iter()
        .filter(|child| child.child_count > 0)
        .map(|child| (child.id, child.child_count as usize))
        .collect();
    let children = attempt_support::list_run_attempts_by_ids_tx(&mut tx, run_id, &ids).await?;
    tx.commit().await?;
    Ok(RunChildGraphInspection {
        parent,
        children,
        child_counts,
    })
}

async fn inspection_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    attempt_id: Uuid,
) -> Result<AttemptProjectionRow, StoreError> {
    attempt_support::list_run_attempts_by_ids_tx(tx, run_id, &[attempt_id])
        .await?
        .pop()
        .ok_or(StoreError::NotFound {
            entity: "Attempt",
            id: attempt_id,
        })
}

pub(super) async fn get_run_diagnostics(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunDiagnosticsRow, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let run = sqlx::query!(r#"SELECT runs.status, runs.principal_user_id AS "principal_user_id?", plan.id AS "plan_id?"
        FROM runs LEFT JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1"#, run_id)
        .fetch_optional(&mut *tx).await?.ok_or(StoreError::NotFound { entity: "Run", id: run_id })?;
    let status = run_projections::validate_browser_run_identity(
        run_id,
        &run.status,
        run.principal_user_id,
        run.plan_id.is_some(),
    )?;
    let rows = sqlx::query!(
        r#"SELECT resolution,
        execution_backend,
        queue_timeout_s AS queue_timeout_seconds,
        priority,
        system_retry_count,
        block_retry_count,
        system_retry_limit,
        block_retry_limit,
        created_at AS "created_at?",
        id AS "execution_attempt_id!",
        node_id AS "node_id!",
        attempt_number AS "attempt_number!",
        status AS "status!",
        workspace_id AS "workspace_id?",
        compute_pool_id AS "compute_pool_id?",
        compute_endpoint_id AS "compute_endpoint_id?",
        compute_endpoint_backend_id AS "compute_endpoint_backend_id?",
        claimed_connection_generation AS "claimed_connection_generation?",
        dispatch_id AS "dispatch_id?",
        enqueued_at AS "enqueued_at?",
        queue_expires_at AS "queue_expires_at?",
        claimed_at AS "claimed_at?",
        lease_expires_at AS "lease_expires_at?",
        placement_failures,
        backend_handle AS "backend_handle?",
        error_message AS "error_message?",
        started_at AS "started_at?",
        completed_at AS "completed_at?",
        last_observed_at AS "last_observed_at?"
        FROM execution_attempts WHERE run_id = $1 ORDER BY node_id, attempt_number"#,
        run_id
    )
    .fetch_all(&mut *tx)
    .await?;
    let attempts = rows
        .into_iter()
        .map(|row| {
            Ok(AttemptDiagnosticsRow {
                resolution: row.resolution,
                execution_backend: ExecutionBackend::parse(&row.execution_backend).ok_or_else(
                    || {
                        StoreError::Conflict(format!(
                            "invalid execution backend {}",
                            row.execution_backend
                        ))
                    },
                )?,
                queue_timeout_seconds: row.queue_timeout_seconds,
                priority: row.priority,
                system_retry_count: row.system_retry_count,
                block_retry_count: row.block_retry_count,
                system_retry_limit: row.system_retry_limit,
                block_retry_limit: row.block_retry_limit,
                created_at: row.created_at.ok_or_else(|| {
                    StoreError::Conflict("attempt diagnostics missing created_at".into())
                })?,
                execution_attempt_id: row.execution_attempt_id,
                node_id: row.node_id,
                attempt_number: row.attempt_number as u32,
                status: parse_attempt_status(&row.status).ok_or_else(|| {
                    StoreError::Conflict(format!("invalid attempt status {}", row.status))
                })?,
                workspace_id: row.workspace_id,
                compute_pool_id: row.compute_pool_id,
                compute_endpoint_id: row.compute_endpoint_id,
                compute_endpoint_backend_id: row.compute_endpoint_backend_id,
                claimed_connection_generation: row.claimed_connection_generation,
                dispatch_id: row.dispatch_id,
                enqueued_at: row.enqueued_at,
                queue_expires_at: row.queue_expires_at,
                claimed_at: row.claimed_at,
                lease_expires_at: row.lease_expires_at,
                placement_failures: row.placement_failures.as_array().cloned().ok_or_else(
                    || {
                        StoreError::Conflict(
                            "attempt diagnostics require placement failure array".into(),
                        )
                    },
                )?,
                backend_handle: row.backend_handle,
                error_message: row.error_message,
                started_at: row.started_at,
                completed_at: row.completed_at,
                last_observed_at: row.last_observed_at,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    tx.commit().await?;
    Ok(RunDiagnosticsRow {
        run_id,
        status,
        attempts,
    })
}

pub(super) async fn get_run_overview(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunOverviewProjectionRow, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let row = get_run_overview_tx(&mut tx, run_id).await?;
    tx.commit().await?;
    Ok(row)
}

async fn get_run_overview_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunOverviewProjectionRow, StoreError> {
    let row = read_run_overview_tx(tx, run_id).await?;
    let attempt_rows = sqlx::query!(
        r#"SELECT id, node_id, parent_node_id, parent_attempt_id, attempt_number, status,
                  compute_pool_id, compute_endpoint_id, execution_backend
           FROM execution_attempts WHERE run_id = $1 ORDER BY node_id COLLATE "C", attempt_number, id"#,
        run_id,
    ).fetch_all(&mut **tx).await?;
    let attempts = attempt_rows
        .into_iter()
        .map(|attempt| {
            Ok(RunOverviewAttemptRow {
                execution_attempt_id: attempt.id,
                node_id: attempt.node_id,
                parent_node_id: attempt.parent_node_id,
                parent_attempt_id: attempt.parent_attempt_id,
                attempt_number: attempt.attempt_number as u32,
                status: parse_attempt_status(&attempt.status).ok_or_else(|| {
                    StoreError::Conflict(format!("invalid attempt status {}", attempt.status))
                })?,
                placement: AttemptPlacementFacts {
                    compute_pool_id: attempt.compute_pool_id,
                    compute_endpoint_id: attempt.compute_endpoint_id,
                    execution_backend: Some(
                        ExecutionBackend::parse(&attempt.execution_backend).ok_or_else(|| {
                            StoreError::Conflict(format!(
                                "invalid execution backend {}",
                                attempt.execution_backend
                            ))
                        })?,
                    ),
                },
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let facts = latest_overview_attempts(&attempts)
        .values()
        .map(|attempt| attempt.placement.clone())
        .collect::<Vec<_>>();
    let pools = facts
        .iter()
        .filter_map(|fact| fact.compute_pool_id)
        .collect::<BTreeSet<_>>();
    let endpoints = facts
        .iter()
        .filter_map(|fact| fact.compute_endpoint_id)
        .collect::<BTreeSet<_>>();
    let pool_names =
        run_projections::compute_pool_names_by_id_tx(tx, &pools.into_iter().collect::<Vec<_>>())
            .await?;
    let endpoint_names = run_projections::compute_endpoint_names_by_id_tx(
        tx,
        &endpoints.into_iter().collect::<Vec<_>>(),
    )
    .await?;
    assemble_run_overview(row, attempts, &pool_names, &endpoint_names)
}

pub(super) struct RunOverviewDbRow {
    pub id: Uuid,
    pub experiment_id: Uuid,
    pub lab_id: Uuid,
    pub principal_user_id: Option<Uuid>,
    pub principal_display_name: Option<String>,
    pub launch_source: serde_json::Value,
    pub launch_session_id: Option<Uuid>,
    pub name: Option<String>,
    pub run_number: i32,
    pub workflow_key: String,
    pub status: String,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub failure: Option<serde_json::Value>,
    pub created_at: DateTime<Utc>,
    pub held_nodes: Option<serde_json::Value>,
    pub pause_gate: Option<serde_json::Value>,
    pub pause_review_id: Option<Uuid>,
    pub pause_input_schema: Option<serde_json::Value>,
    pub has_held_nodes: bool,
    pub has_pause_gate: bool,
    pub node_count: Option<i64>,
}

pub(super) async fn read_run_overview_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunOverviewDbRow, StoreError> {
    sqlx::query_as!(RunOverviewDbRow,
        r#"SELECT runs.id, runs.experiment_id, runs.lab_id, runs.principal_user_id AS "principal_user_id?",
                  NULLIF(btrim(principal.display_name), '') AS "principal_display_name?",
                  runs.launch_source, runs.launch_session_id, runs.name, runs.run_number,
                  runs.workflow_key, runs.status, runs.started_at, runs.completed_at,
                  runs.failure, runs.created_at, review.held_nodes AS "held_nodes?", runs.pause_gate, runs.pause_review_id,
                  review.pause_input_schema AS "pause_input_schema?",
                  COALESCE(runs.held_nodes NOT IN ('null'::jsonb, '{}'::jsonb, '[]'::jsonb), false) AS "has_held_nodes!",
                  COALESCE(runs.pause_gate NOT IN ('null'::jsonb, '{}'::jsonb, '[]'::jsonb), false) AS "has_pause_gate!",
                  CASE WHEN plan.id IS NOT NULL THEN
                      (SELECT count(*) FROM jsonb_object_keys(plan.payload->'execution'))
                  END AS "node_count?"
           FROM runs JOIN run_review_state review ON review.run_id = runs.id
           LEFT JOIN users principal ON principal.id = runs.principal_user_id
           LEFT JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1"#,
        run_id,
    ).fetch_optional(&mut **tx).await?.ok_or(StoreError::NotFound { entity: "Run", id: run_id })
}

fn latest_overview_attempts(
    attempts: &[RunOverviewAttemptRow],
) -> BTreeMap<&str, &RunOverviewAttemptRow> {
    let mut latest = BTreeMap::new();
    for attempt in attempts {
        latest.insert(attempt.node_id.as_str(), attempt);
    }
    latest
}

/// Both full inspection and scoped overview use these exact lifecycle and placement facts.
pub(super) fn assemble_run_overview(
    row: RunOverviewDbRow,
    attempts: Vec<RunOverviewAttemptRow>,
    pool_names: &BTreeMap<Uuid, String>,
    endpoint_names: &BTreeMap<Uuid, String>,
) -> Result<RunOverviewProjectionRow, StoreError> {
    let latest = latest_overview_attempts(&attempts);
    let facts = latest
        .values()
        .map(|attempt| attempt.placement.clone())
        .collect::<Vec<_>>();
    let placement =
        run_projections::run_placement_summary_from_facts(&facts, pool_names, endpoint_names);
    let summary = run_summaries::summary_from_db(run_summaries::RunSummaryDbRow {
        id: row.id,
        lab_id: row.lab_id,
        principal_user_id: row.principal_user_id,
        principal_display_name: row.principal_display_name,
        launch_source: row.launch_source,
        launch_session_id: row.launch_session_id,
        name: row.name,
        run_number: row.run_number,
        workflow_key: row.workflow_key,
        status: row.status,
        started_at: row.started_at,
        completed_at: row.completed_at,
        failure: row.failure,
        created_at: row.created_at,
        has_held_nodes: row.has_held_nodes,
        has_pause_gate: row.has_pause_gate,
        node_count: row.node_count,
        latest_statuses: latest
            .values()
            .map(|attempt| attempt_status_wire(attempt.status).to_owned())
            .collect(),
    })?;
    Ok(RunOverviewProjectionRow {
        summary,
        held_nodes: row.held_nodes,
        pause_gate: row.pause_gate,
        pause_review_id: row.pause_review_id,
        pause_input_schema: row.pause_input_schema,
        placement,
        attempts,
    })
}

pub(super) async fn get_run_attempts(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunAttemptsProjectionRow, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    require_inspection_run_tx(&mut tx, run_id).await?;
    let row = get_run_attempts_tx(&mut tx, run_id).await?;
    tx.commit().await?;
    Ok(row)
}

/// Shared validation and assembly for SQL step reads and full inspection.
pub(super) struct AttemptStepDbRow {
    pub resolution: Option<String>,
    pub created_at: Option<DateTime<Utc>>,
    pub execution_attempt_id: Uuid,
    pub node_id: String,
    pub parent_node_id: Option<String>,
    pub attempt_number: i32,
    pub system_retry_count: Option<i32>,
    pub block_retry_count: Option<i32>,
    pub placement_failures: Option<serde_json::Value>,
    pub status: String,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub error_message: Option<String>,
    pub source_run_id: Option<Uuid>,
}

impl TryFrom<AttemptStepDbRow> for AttemptStepRow {
    type Error = StoreError;

    fn try_from(row: AttemptStepDbRow) -> Result<Self, StoreError> {
        Ok(Self {
            resolution: row
                .resolution
                .ok_or_else(|| StoreError::Conflict("step missing resolution".into()))?,
            created_at: row
                .created_at
                .ok_or_else(|| StoreError::Conflict("step missing created_at".into()))?,
            execution_attempt_id: row.execution_attempt_id,
            node_id: row.node_id,
            parent_node_id: row.parent_node_id,
            attempt_number: row.attempt_number as u32,
            recovery: attempt_recovery::project_attempt_recovery(
                row.system_retry_count,
                row.block_retry_count,
                row.placement_failures.as_ref(),
            )?,
            status: parse_attempt_status(&row.status).ok_or_else(|| {
                StoreError::Conflict(format!("invalid attempt status {}", row.status))
            })?,
            started_at: row.started_at,
            completed_at: row.completed_at,
            error_message: row.error_message,
            source_run_id: row.source_run_id,
        })
    }
}

async fn get_run_attempts_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunAttemptsProjectionRow, StoreError> {
    let rows = sqlx::query_as!(AttemptStepDbRow, r#"WITH latest AS (
        SELECT DISTINCT ON (node_id) id, node_id, parent_node_id, attempt_number, status, resolution, created_at, started_at, completed_at, error_message, system_retry_count, block_retry_count, placement_failures FROM execution_attempts WHERE run_id = $1 ORDER BY node_id, attempt_number DESC
    ) SELECT resolution AS "resolution?",
        created_at AS "created_at?",
        id AS "execution_attempt_id!",
        node_id AS "node_id!",
        parent_node_id AS "parent_node_id?",
        attempt_number AS "attempt_number!",
        system_retry_count AS "system_retry_count?",
        block_retry_count AS "block_retry_count?",
        placement_failures AS "placement_failures?",
        status AS "status!",
        started_at AS "started_at?",
        completed_at AS "completed_at?",
        error_message AS "error_message?",
        (SELECT CASE WHEN COUNT(*) > 0 AND COUNT(*) = COUNT(source_output.id) AND COUNT(DISTINCT source_output.run_id) = 1
        THEN MIN(source_output.run_id::text)::uuid ELSE NULL END
        FROM execution_outputs target_output LEFT JOIN execution_outputs source_output
        ON source_output.id = target_output.source_execution_output_id AND source_output.deleted_at IS NULL
                     AND EXISTS (SELECT 1 FROM runs WHERE id = source_output.run_id)
        WHERE target_output.execution_attempt_id = latest.id AND target_output.resolution_origin IN ('cached', 'seeded')) AS "source_run_id?"
        FROM latest ORDER BY node_id COLLATE "C""#, run_id).fetch_all(&mut **tx).await?;
    let attempts = rows
        .into_iter()
        .map(AttemptStepRow::try_from)
        .collect::<Result<Vec<_>, StoreError>>()?;
    let ids = attempts
        .iter()
        .map(|attempt| attempt.execution_attempt_id)
        .collect::<Vec<_>>();
    let outputs = execution_outputs::list_deleted_outputs_for_attempt_ids_tx(tx, &ids).await?;
    Ok(RunAttemptsProjectionRow { attempts, outputs })
}

async fn require_inspection_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunStatus, StoreError> {
    let run = sqlx::query!(r#"SELECT runs.status, runs.principal_user_id AS "principal_user_id?", plan.id AS "plan_id?"
        FROM runs LEFT JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1"#, run_id)
        .fetch_optional(&mut **tx).await?.ok_or(StoreError::NotFound { entity: "Run", id: run_id })?;
    run_projections::validate_browser_run_identity(
        run_id,
        &run.status,
        run.principal_user_id,
        run.plan_id.is_some(),
    )
}

pub(super) async fn get_run_node_artifacts(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
) -> Result<Vec<RunNodeArtifactRow>, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    require_inspection_run_tx(&mut tx, run_id).await?;
    let rows = sqlx::query_as!(RunNodeArtifactRow,
        r#"SELECT output.output_name, reference.path AS reference_path, reference.artifact_id AS "artifact_id!"
           FROM (SELECT id FROM execution_attempts WHERE run_id = $1 AND node_id = $2 ORDER BY attempt_number DESC LIMIT 1) latest
           JOIN execution_outputs output ON output.execution_attempt_id = latest.id
           JOIN execution_output_references reference ON reference.execution_output_id = output.id
           WHERE output.deleted_at IS NULL AND NOT output.is_list_page AND reference.artifact_id IS NOT NULL
           ORDER BY output.created_at DESC, output.id DESC, reference.path ASC"#,
        run_id, node_id,
    ).fetch_all(&mut *tx).await?;
    tx.commit().await?;
    Ok(rows)
}

pub(super) async fn get_run_attempt_io(
    pool: &PgPool,
    run_id: Uuid,
    attempt_id: Uuid,
) -> Result<RunAttemptIoRead, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let run = sqlx::query!(
        r#"SELECT runs.lab_id, runs.status, runs.principal_user_id AS "principal_user_id?", plan.id AS "plan_id?"
           FROM runs LEFT JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1"#, run_id,
    ).fetch_optional(&mut *tx).await?.ok_or(StoreError::NotFound { entity: "Run", id: run_id })?;
    run_projections::validate_browser_run_identity(
        run_id,
        &run.status,
        run.principal_user_id,
        run.plan_id.is_some(),
    )?;
    let attempt = inspection_attempt_tx(&mut tx, run_id, attempt_id).await?;
    let required_output_names =
        attempt_output_contract::required_output_names_tx(&mut tx, &attempt).await?;
    let outputs =
        execution_outputs::list_execution_outputs_for_attempt_tx(&mut tx, attempt_id).await?;
    tx.commit().await?;
    Ok(RunAttemptIoRead {
        run_id,
        lab_id: run.lab_id,
        attempt,
        required_output_names,
        outputs,
    })
}

pub(super) async fn get_run_browser_detail(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunBrowserDetailRead, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let overview = get_run_overview_tx(&mut tx, run_id).await?;
    let plan = read_run_plan(&mut *tx, run_id).await?;
    let attempts = get_run_attempts_tx(&mut tx, run_id).await?;
    tx.commit().await?;
    Ok(RunBrowserDetailRead {
        overview,
        plan,
        attempts,
    })
}

pub(super) async fn get_run_detail_base(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunDetailBaseRead, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let overview = get_run_overview_tx(&mut tx, run_id).await?;
    let run_profile = read_run_profile(&mut *tx, run_id).await?;
    tx.commit().await?;
    Ok(RunDetailBaseRead {
        overview,
        run_profile,
    })
}

pub(super) async fn get_run_receipt(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunReceiptRow, StoreError> {
    let row = sqlx::query!(
        "SELECT run_number, status, launch_source FROM runs WHERE id = $1",
        run_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    Ok(RunReceiptRow {
        run_id,
        run_number: row.run_number,
        status: parse_run_status(&row.status)
            .ok_or_else(|| StoreError::Conflict(format!("invalid run status {}", row.status)))?,
        launch_source: parse_launch_source(row.launch_source)?,
    })
}

/// One statement observes both control state and latest-attempt lifecycle inputs.
pub(super) async fn get_run_control_state(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunControlStateRead, StoreError> {
    let row = sqlx::query!(
        r#"SELECT runs.status, review.held_nodes AS "held_nodes?", runs.pause_gate, runs.pause_review_id, review.pause_input_schema AS "pause_input_schema?",
           runs.started_at, runs.completed_at, runs.failure,
           ARRAY(SELECT DISTINCT latest.status FROM (
               SELECT DISTINCT ON (node_id) status FROM execution_attempts
               WHERE run_id = $1 ORDER BY node_id, attempt_number DESC
           ) latest) AS "latest_statuses!"
           FROM runs JOIN run_review_state review ON review.run_id = runs.id WHERE runs.id = $1"#,
        run_id,
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    let status = parse_run_status(&row.status)
        .ok_or_else(|| StoreError::Conflict(format!("invalid run status {}", row.status)))?;
    Ok(RunControlStateRead {
        run_id,
        status,
        has_held_nodes: event_support::json_has_content(row.held_nodes.as_ref()),
        has_pause_gate: event_support::json_has_content(row.pause_gate.as_ref()),
        held_nodes: row.held_nodes,
        pause_gate: row.pause_gate,
        pause_review_id: row.pause_review_id,
        pause_input_schema: row.pause_input_schema,
        latest_attempt_statuses: row
            .latest_statuses
            .iter()
            .map(|status| {
                parse_attempt_status(status)
                    .ok_or_else(|| StoreError::Conflict(format!("invalid attempt status {status}")))
            })
            .collect::<Result<_, _>>()?,
        started_at: row.started_at,
        completed_at: row.completed_at,
        failure: run_api_projections::parse_run_failure(run_id, status, row.failure)?,
    })
}
