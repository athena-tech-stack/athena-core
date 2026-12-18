use super::*;

/// Fixed-size database work per page; count and rows share one read snapshot.
pub(crate) async fn list_run_summaries(
    pool: &PgPool,
    filter: RunListFilter,
) -> Result<RunSummaryListOutcome, StoreError> {
    if !(1..=100).contains(&filter.limit) || filter.offset < 0 {
        return Err(StoreError::Conflict(
            "limit must be 1..100 and offset must be nonnegative".into(),
        ));
    }
    let status_values = filter
        .statuses
        .iter()
        .map(|s| run_status_wire(*s).to_owned())
        .collect::<Vec<_>>();
    let mut tx = pool.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let total: i64 = sqlx::query_scalar!(
        r#"
            SELECT COUNT(*) AS "count!"
            FROM runs
            WHERE runs.lab_id = $1
              AND ($2::uuid IS NULL OR runs.experiment_id = $2)
              AND ($3::uuid IS NULL OR runs.launch_session_id = $3)
              AND (cardinality($4::text[]) = 0 OR runs.status = ANY($4))
              AND ($5::uuid IS NULL OR runs.principal_user_id = $5)
            "#,
        filter.lab_id,
        filter.experiment_id,
        filter.launch_session_id,
        &status_values,
        filter.principal_user_id,
    )
    .fetch_one(&mut *tx)
    .await?;

    let rows = sqlx::query_as!(
        RunSummaryDbRow,
        r#"
        WITH page AS MATERIALIZED (
            SELECT runs.id, runs.lab_id, runs.principal_user_id, runs.launch_source,
                   runs.launch_session_id, runs.name, runs.run_number, runs.workflow_key,
                   runs.status, runs.started_at, runs.completed_at, runs.failure, runs.created_at,
                   COALESCE(runs.held_nodes NOT IN ('null'::jsonb, '{}'::jsonb, '[]'::jsonb), false) AS has_held_nodes,
                   COALESCE(runs.pause_gate NOT IN ('null'::jsonb, '{}'::jsonb, '[]'::jsonb), false) AS has_pause_gate
            FROM runs
            WHERE runs.lab_id = $1
              AND ($2::uuid IS NULL OR runs.experiment_id = $2)
              AND ($3::uuid IS NULL OR runs.launch_session_id = $3)
              AND (cardinality($4::text[]) = 0 OR runs.status = ANY($4))
              AND ($5::uuid IS NULL OR runs.principal_user_id = $5)
            ORDER BY runs.created_at DESC, runs.id DESC
            LIMIT $6 OFFSET $7
        )
        SELECT page.id, page.lab_id, page.principal_user_id AS "principal_user_id?",
               NULLIF(btrim(principal.display_name), '') AS "principal_display_name?",
               page.launch_source, page.launch_session_id, page.name, page.run_number,
               page.workflow_key, page.status, page.started_at, page.completed_at,
               page.failure, page.created_at, page.has_held_nodes AS "has_held_nodes!",
               page.has_pause_gate AS "has_pause_gate!",
               CASE WHEN plan.id IS NOT NULL THEN
                   (SELECT count(*) FROM jsonb_object_keys(plan.payload->'execution'))
               END AS "node_count?",
               ARRAY(
                   SELECT DISTINCT latest.status FROM (
                       SELECT DISTINCT ON (attempt.node_id) attempt.status
                       FROM execution_attempts attempt
                       WHERE attempt.run_id = page.id
                       ORDER BY attempt.node_id, attempt.attempt_number DESC
                   ) latest
               ) AS "latest_statuses!"
        FROM page
        LEFT JOIN users principal ON principal.id = page.principal_user_id
        LEFT JOIN compiled_execution_plans plan ON plan.run_id = page.id
        ORDER BY page.created_at DESC, page.id DESC
        "#,
        filter.lab_id, filter.experiment_id, filter.launch_session_id, &status_values,
        filter.principal_user_id, filter.limit, filter.offset,
    ).fetch_all(&mut *tx).await?;
    let runs = rows
        .into_iter()
        .map(summary_from_db)
        .collect::<Result<Vec<_>, StoreError>>()?;
    tx.commit().await?;
    Ok(RunSummaryListOutcome { runs, total })
}

pub(super) struct RunSummaryDbRow {
    pub id: Uuid,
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
    pub has_held_nodes: bool,
    pub has_pause_gate: bool,
    pub node_count: Option<i64>,
    pub latest_statuses: Vec<String>,
}

pub(super) fn summary_from_db(row: RunSummaryDbRow) -> Result<RunSummaryProjectionRow, StoreError> {
    let status = run_projections::validate_browser_run_identity(
        row.id,
        &row.status,
        row.principal_user_id,
        row.node_count.is_some(),
    )?;
    Ok(RunSummaryProjectionRow {
        run_id: row.id,
        lab_id: row.lab_id,
        principal_user_id: row.principal_user_id,
        principal_display_name: row.principal_display_name,
        launch_source: parse_launch_source(row.launch_source)?,
        launch_session_id: row.launch_session_id,
        name: row.name,
        run_number: row.run_number,
        workflow_key: row.workflow_key,
        node_count: row.node_count.map(|n| n as usize),
        status,
        started_at: row.started_at,
        completed_at: row.completed_at,
        failure: run_api_projections::parse_run_failure(row.id, status, row.failure)?,
        created_at: row.created_at,
        has_held_nodes: row.has_held_nodes,
        has_pause_gate: row.has_pause_gate,
        latest_attempt_statuses: row
            .latest_statuses
            .iter()
            .map(|s| {
                parse_attempt_status(s)
                    .ok_or_else(|| StoreError::Conflict(format!("invalid attempt status {s}")))
            })
            .collect::<Result<_, _>>()?,
    })
}
