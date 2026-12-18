use super::*;

pub(crate) const MAX_RUN_API_SNAPSHOT_IDS: usize = 1_000;

#[derive(Debug)]
struct RunApiSnapshotDbRow {
    run_id: Uuid,
    lab_id: Uuid,
    workflow_key: String,
    launch_source: serde_json::Value,
    resource_version: i64,
    status: String,
    failure: Option<serde_json::Value>,
    held_nodes: Option<serde_json::Value>,
    pause_review_id: Option<Uuid>,
    pause_input_schema: Option<serde_json::Value>,
    created_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug)]
struct RunApiOutputDbRow {
    execution_output_id: Uuid,
    execution_attempt_id: Option<Uuid>,
    node_id: String,
    output_name: String,
    resolution_origin: String,
    value: serde_json::Value,
    source_execution_output_id: Option<Uuid>,
}

#[derive(Debug)]
struct RunApiMetricDbRow {
    event_id: Option<i64>,
    payload: Option<serde_json::Value>,
}

fn validate_snapshot_ids(run_ids: &[Uuid]) -> Result<(), StoreError> {
    if run_ids.len() > MAX_RUN_API_SNAPSHOT_IDS {
        return Err(StoreError::LimitExceeded {
            resource: "Run snapshot IDs",
            scope: "one read",
            limit: MAX_RUN_API_SNAPSHOT_IDS as i64,
        });
    }
    if run_ids.iter().any(Uuid::is_nil) {
        return Err(StoreError::Validation(
            "Run snapshot IDs must not contain the nil UUID".to_string(),
        ));
    }
    let unique = run_ids.iter().copied().collect::<BTreeSet<_>>();
    if unique.len() != run_ids.len() {
        return Err(StoreError::Validation(
            "Run snapshot IDs must be unique".to_string(),
        ));
    }
    Ok(())
}

fn held_node_ids(
    run_id: Uuid,
    held_nodes: Option<serde_json::Value>,
) -> Result<Vec<String>, StoreError> {
    let mut node_ids = match held_nodes {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Object(nodes)) => nodes
            .into_iter()
            .map(|(node_id, _)| {
                if node_id.is_empty() || node_id.trim() != node_id {
                    return Err(StoreError::Conflict(format!(
                        "run {run_id} has an invalid held node ID"
                    )));
                }
                Ok(node_id)
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => {
            return Err(StoreError::Conflict(format!(
                "run {run_id} has invalid held_nodes state"
            )))
        }
    };
    node_ids.sort();
    Ok(node_ids)
}

pub(crate) fn parse_run_failure(
    run_id: Uuid,
    status: RunStatus,
    value: Option<serde_json::Value>,
) -> Result<Option<Failure>, StoreError> {
    let failure = value
        .map(|value| {
            serde_json::from_value::<Failure>(value).map_err(|error| {
                StoreError::Conflict(format!(
                    "run {run_id} has an invalid durable failure: {error}"
                ))
            })
        })
        .transpose()?;
    if let Some(failure) = failure.as_ref() {
        failure.validate().map_err(|error| {
            StoreError::Conflict(format!(
                "run {run_id} has an invalid durable failure: {error}"
            ))
        })?;
    }
    if matches!(status, RunStatus::Failed | RunStatus::Killed) != failure.is_some() {
        return Err(StoreError::Conflict(format!(
            "run {run_id} status {status:?} does not match its durable failure"
        )));
    }
    Ok(failure)
}

fn snapshot_from_db(row: RunApiSnapshotDbRow) -> Result<RunApiSnapshotRow, StoreError> {
    let run_id = row.run_id;
    let launch_source = parse_launch_source(row.launch_source)?;
    let status = parse_run_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {}", row.status))
    })?;
    let mut held_review_ids = BTreeMap::new();
    let mut held_input_schemas_json = BTreeMap::new();
    if let Some(serde_json::Value::Object(nodes)) = &row.held_nodes {
        for (node, entry) in nodes {
            if let Some(id) = entry["review_id"].as_str() {
                held_review_ids.insert(node.clone(), id.to_owned());
            }
            if let Some(schema) = entry.get("input_schema") {
                held_input_schemas_json.insert(node.clone(), schema.to_string());
            }
        }
    }
    let held_node_ids = held_node_ids(run_id, row.held_nodes)?;
    let projection = project_run_status(status, !held_node_ids.is_empty(), false, &[]);
    let resource_version = u64::try_from(row.resource_version).map_err(|_| {
        StoreError::Conflict(format!(
            "run {run_id} has invalid resource version {}",
            row.resource_version
        ))
    })?;
    let failure = parse_run_failure(run_id, status, row.failure)?;

    Ok(RunApiSnapshotRow {
        run_id,
        lab_id: row.lab_id,
        workflow_key: row.workflow_key,
        launch_source,
        resource_version,
        status,
        is_terminal: projection.is_terminal,
        failure,
        held_node_ids,
        held_review_ids,
        held_input_schemas_json,
        pause_review_id: row.pause_review_id,
        pause_input_schema: row.pause_input_schema,
        created_at: row.created_at,
        started_at: row.started_at,
        completed_at: row.completed_at,
        capabilities: projection.lifecycle.capabilities,
    })
}

pub(super) async fn get_run_api_snapshots(
    pool: &PgPool,
    run_ids: &[Uuid],
) -> Result<Vec<RunApiSnapshotRow>, StoreError> {
    validate_snapshot_ids(run_ids)?;
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }

    let rows = sqlx::query_as!(
        RunApiSnapshotDbRow,
        r#"
        WITH requested AS (
            SELECT run_id, ordinal
            FROM unnest($1::uuid[]) WITH ORDINALITY AS input(run_id, ordinal)
        )
        SELECT
            runs.id AS run_id,
            runs.lab_id,
            runs.workflow_key,
            runs.launch_source,
            COALESCE(
                (
                    SELECT MAX(events.id)::bigint
                    FROM events
                    WHERE events.run_id = runs.id
                ),
                0::bigint
            ) AS "resource_version!",
            runs.status,
            runs.failure,
            review.held_nodes AS "held_nodes?",
            runs.pause_review_id,
            review.pause_input_schema AS "pause_input_schema?",
            runs.created_at,
            runs.started_at,
            runs.completed_at
        FROM requested
        JOIN runs ON runs.id = requested.run_id
        JOIN run_review_state review ON review.run_id = runs.id
        ORDER BY requested.ordinal
        "#,
        run_ids,
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter().map(snapshot_from_db).collect()
}

pub(super) async fn get_run_api_snapshot(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunApiSnapshotRow, StoreError> {
    let mut rows = get_run_api_snapshots(pool, &[run_id]).await?;
    rows.pop().ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })
}

pub(super) async fn get_run_api_snapshot_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunApiSnapshotRow, StoreError> {
    let row = sqlx::query_as!(
        RunApiSnapshotDbRow,
        r#"
        SELECT
            runs.id AS run_id,
            runs.lab_id,
            runs.workflow_key,
            runs.launch_source,
            COALESCE(
                (
                    SELECT MAX(events.id)::bigint
                    FROM events
                    WHERE events.run_id = runs.id
                ),
                0::bigint
            ) AS "resource_version!",
            runs.status,
            runs.failure,
            review.held_nodes AS "held_nodes?",
            runs.pause_review_id,
            review.pause_input_schema AS "pause_input_schema?",
            runs.created_at,
            runs.started_at,
            runs.completed_at
        FROM runs JOIN run_review_state review ON review.run_id = runs.id
        WHERE runs.id = $1
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    snapshot_from_db(row)
}

fn declared_workflow_output_names(
    run_id: Uuid,
    compiled_plan: &serde_json::Value,
) -> Result<Vec<String>, StoreError> {
    let compiled = ExecutableWorkflow::from_storage_json(compiled_plan.clone())
        .map_err(|error| StoreError::Internal(format!("run {run_id}: {error}")))?;
    Ok(compiled.workflow_spec.interface.outputs)
}

fn output_from_db(
    run_id: Uuid,
    row: RunApiOutputDbRow,
) -> Result<RunApiNamedOutputRow, StoreError> {
    let value = serde_json::from_value(row.value).map_err(|error| {
        StoreError::Conflict(format!("run {run_id} has invalid output value: {error}"))
    })?;
    Ok(RunApiNamedOutputRow {
        name: row.output_name,
        execution_output_id: row.execution_output_id,
        execution_attempt_id: row.execution_attempt_id,
        node_id: row.node_id,
        resolution_origin: row.resolution_origin,
        source_execution_output_id: row.source_execution_output_id,
        value,
    })
}

pub(super) async fn get_run_api_outputs(
    pool: &PgPool,
    run_id: Uuid,
    selection: RunOutputSelection,
) -> Result<RunApiOutputPageRow, StoreError> {
    let mut tx = pool.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let row = sqlx::query!(
        r#"
        SELECT
            runs.status,
            runs.failure,
            compiled_execution_plans.payload AS "compiled_plan?"
        FROM runs
        LEFT JOIN compiled_execution_plans
          ON compiled_execution_plans.run_id = runs.id
        WHERE runs.id = $1
        "#,
        run_id,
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
    if matches!(status, RunStatus::Failed | RunStatus::Killed) {
        let failure = parse_run_failure(run_id, status, row.failure)?.ok_or_else(|| {
            StoreError::Conflict(format!("terminal run {run_id} has no failure projection"))
        })?;
        tx.commit().await?;
        return Ok(RunApiOutputPageRow::TerminalError {
            run_id,
            status,
            failure,
        });
    }
    if status != RunStatus::Succeeded {
        return Err(StoreError::Conflict(format!(
            "run {run_id} is not terminal"
        )));
    }
    let compiled_plan = row.compiled_plan.ok_or_else(|| {
        StoreError::Conflict(format!(
            "succeeded run {run_id} has no compiled execution plan"
        ))
    })?;
    let declared_names = declared_workflow_output_names(run_id, &compiled_plan)?;
    let (selected_names, next_offset) = match selection {
        RunOutputSelection::Name(name) => (
            declared_names
                .contains(&name)
                .then_some(name)
                .into_iter()
                .collect::<Vec<_>>(),
            None,
        ),
        RunOutputSelection::Page { offset, limit } => {
            if limit == 0 || limit > 128 || offset > declared_names.len() {
                return Err(StoreError::Validation("Invalid output page bounds".into()));
            }
            let end = offset.saturating_add(limit).min(declared_names.len());
            (
                declared_names[offset..end].to_vec(),
                (end < declared_names.len()).then_some(end),
            )
        }
    };
    let rows = sqlx::query_as!(
        RunApiOutputDbRow,
        r#"
        SELECT
            execution_outputs.id AS execution_output_id,
            execution_outputs.execution_attempt_id AS "execution_attempt_id?",
            execution_outputs.node_id,
            execution_outputs.output_name,
            execution_outputs.resolution_origin,
            execution_outputs.value,
            execution_outputs.source_execution_output_id
        FROM execution_outputs
        WHERE NOT execution_outputs.is_list_page AND execution_outputs.run_id = $1
          AND execution_outputs.output_name = ANY($2)
          AND execution_outputs.owner_kind = 'run'
          AND execution_outputs.execution_attempt_id IS NULL
          AND execution_outputs.node_id = '__workflow__'
          AND execution_outputs.deleted_at IS NULL
        ORDER BY execution_outputs.output_name ASC
        "#,
        run_id,
        &selected_names,
    )
    .fetch_all(&mut *tx)
    .await?;

    let mut outputs_by_name = BTreeMap::new();
    for row in rows {
        let output = output_from_db(run_id, row)?;
        let output_name = output.name.clone();
        if outputs_by_name
            .insert(output_name.clone(), output)
            .is_some()
        {
            return Err(StoreError::Conflict(format!(
                "run {run_id} has duplicate workflow output '{output_name}'"
            )));
        }
    }
    let mut outputs = Vec::with_capacity(selected_names.len());
    for output_name in selected_names {
        let output = outputs_by_name.remove(&output_name).ok_or_else(|| {
            StoreError::Conflict(format!(
                "run {run_id} workflow output '{output_name}' is unavailable"
            ))
        })?;
        outputs.push(output);
    }
    if !outputs_by_name.is_empty() {
        let undeclared = outputs_by_name.into_keys().collect::<Vec<_>>().join(", ");
        return Err(StoreError::Conflict(format!(
            "run {run_id} has undeclared workflow outputs: {undeclared}"
        )));
    }
    tx.commit().await?;
    Ok(RunApiOutputPageRow::Outputs {
        run_id,
        outputs,
        next_offset,
    })
}

pub(super) async fn get_run_api_metric(
    pool: &PgPool,
    run_id: Uuid,
    metric_name: &str,
) -> Result<RunApiMetricProjectionRow, StoreError> {
    athena_core_control::run_events::validate_metric_name(metric_name)
        .map_err(StoreError::Validation)?;
    let row = sqlx::query_as!(
        RunApiMetricDbRow,
        r#"
        SELECT
            latest.event_id AS "event_id?",
            latest.payload AS "payload?"
        FROM runs
        LEFT JOIN LATERAL (
            SELECT events.id::bigint AS event_id, events.payload
            FROM events
            WHERE events.run_id = runs.id
              AND events.event_type = 'metric'
              AND events.event_name = $2
            ORDER BY events.id DESC
            LIMIT 1
        ) latest ON TRUE
        WHERE runs.id = $1
        "#,
        run_id,
        metric_name,
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    let Some(event_id) = row.event_id else {
        return Ok(RunApiMetricProjectionRow {
            run_id,
            metric_name: metric_name.to_string(),
            event_id: None,
            value: None,
        });
    };
    let event_id = u64::try_from(event_id).map_err(|_| {
        StoreError::Conflict(format!(
            "run {run_id} metric '{metric_name}' has an invalid event ID"
        ))
    })?;
    let value = row
        .payload
        .as_ref()
        .and_then(|payload| payload.get("value"))
        .and_then(serde_json::Value::as_f64)
        .filter(|value| value.is_finite())
        .ok_or_else(|| {
            StoreError::Conflict(format!(
                "run {run_id} metric '{metric_name}' has a non-finite or non-numeric latest value"
            ))
        })?;
    Ok(RunApiMetricProjectionRow {
        run_id,
        metric_name: metric_name.to_string(),
        event_id: Some(event_id),
        value: Some(value),
    })
}
