//! Compact persisted Run projections for inspector and model context.
use super::*;
use serde_json::Value;

#[derive(sqlx::FromRow)]
struct RunContextRow {
    id: Uuid,
    name: Option<String>,
    run_number: i32,
    status: String,
    launch_source: Value,
}

#[derive(Debug)]
pub struct RunContext {
    pub id: Uuid,
    pub name: Option<String>,
    pub run_number: i32,
    pub status: RunStatus,
    pub launch_source: athena_core_control::RunLaunchSource,
}

/// Read only identity fields for already-admitted Runs, in selection order.
pub async fn read_run_contexts(
    pool: &PgPool,
    run_ids: &[Uuid],
) -> Result<Vec<RunContext>, StoreError> {
    let rows = sqlx::query_as!(
        RunContextRow,
        "SELECT id, name, run_number, status, launch_source FROM runs \
         WHERE id = ANY($1) ORDER BY array_position($1, id)",
        run_ids,
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(RunContext {
                id: row.id,
                name: row.name,
                run_number: row.run_number,
                status: athena_core_control::parse_run_status(&row.status).ok_or_else(|| {
                    StoreError::Conflict(format!(
                        "run {} has invalid status {}",
                        row.id, row.status
                    ))
                })?,
                launch_source: super::run_lifecycle::parse_launch_source(row.launch_source)?,
            })
        })
        .collect()
}

#[derive(sqlx::FromRow)]
struct SessionContextRunRow {
    id: Uuid,
    name: Option<String>,
    run_number: i32,
    status: String,
    launch_source: Value,
    failure: Option<Value>,
    workspace_name: Option<String>,
    node_count: i64,
}

/// Run facts decoded by the same owners as the public Run projection.
#[derive(Debug)]
pub struct RunContextSummary {
    pub id: Uuid,
    pub name: Option<String>,
    pub run_number: i32,
    pub status: RunStatus,
    pub launch_source: athena_core_control::RunLaunchSource,
    pub failure: Option<athena_core_control::Failure>,
    pub workspace_name: Option<String>,
    pub node_count: i64,
}

/// Focus the first existing lab-visible requested Run, followed by up to two
/// recent related Runs. Session provenance scopes suggestions, not visibility.
pub async fn run_context_summaries(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    requested_focus_ids: &[Uuid],
) -> Result<Vec<RunContextSummary>, StoreError> {
    let focus: Option<(Uuid, Value)> = if requested_focus_ids.is_empty() {
        None
    } else {
        athena_core_control_service::query_as_checked!(
            "SELECT run.id, run.launch_source FROM runs run \
             WHERE run.lab_id = $1 AND run.id = ANY($2) \
             ORDER BY array_position($2, run.id) LIMIT 1",
            lab_id,
            requested_focus_ids
        )
        .fetch_optional(pool)
        .await?
    };
    let focus_run_id = focus.as_ref().map(|(run_id, _)| *run_id);
    let focus_workspace_id = focus
        .map(|(_, launch_source)| super::run_lifecycle::parse_launch_source(launch_source))
        .transpose()?
        .and_then(|launch_source| launch_source.workspace_id());
    let runs = sqlx::query_as!(
        SessionContextRunRow,
        "SELECT run.id, run.name, run.run_number, run.status, run.launch_source, \
                run.failure, workspace.name AS \"workspace_name?\", \
                (SELECT count(*) FROM jsonb_object_keys(plan.payload->'execution')) AS \"node_count!\" \
         FROM runs run \
         LEFT JOIN workspaces workspace \
           ON workspace.id::text = run.launch_source ->> 'workspace_id' \
         JOIN compiled_execution_plans plan ON plan.run_id = run.id \
         WHERE run.lab_id = $1 \
           AND (run.id = $3 OR ( \
               run.status IN ('preparing', 'created', 'running', 'paused', 'failed') \
               AND run.launch_session_id = $2 \
               AND ($4::uuid IS NULL OR run.launch_source ->> 'workspace_id' = $4::text) \
           )) \
         ORDER BY CASE WHEN run.id = $3 THEN 0 ELSE 1 END, \
                  run.created_at DESC, run.id DESC LIMIT 3",
        lab_id,
        session_id,
        focus_run_id,
        focus_workspace_id
    )
    .fetch_all(pool)
    .await?;
    runs.into_iter()
        .map(|row| {
            let status = athena_core_control::parse_run_status(&row.status).ok_or_else(|| {
                StoreError::Conflict(format!("run {} has invalid status {}", row.id, row.status))
            })?;
            Ok(RunContextSummary {
                id: row.id,
                name: row.name,
                run_number: row.run_number,
                status,
                launch_source: super::run_lifecycle::parse_launch_source(row.launch_source)?,
                failure: super::run_api_projections::parse_run_failure(
                    row.id,
                    status,
                    row.failure,
                )?,
                workspace_name: row.workspace_name,
                node_count: row.node_count,
            })
        })
        .collect()
}
