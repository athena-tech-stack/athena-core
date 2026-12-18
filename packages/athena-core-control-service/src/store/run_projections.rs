use super::*;

async fn get_run_browser_inspection_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunBrowserProjectionRow, StoreError> {
    let row = run_inspection::read_run_overview_tx(tx, run_id).await?;
    let experiment_id = row.experiment_id;
    let plan = run_inspection::read_run_plan(&mut **tx, run_id).await?;
    let attempts = list_full_run_attempts_tx(tx, run_id).await?;
    let latest_attempts = latest_attempts_from_all(&attempts);
    let compute_pool_ids = attempts
        .iter()
        .filter_map(|attempt| attempt.compute_pool_id)
        .collect::<BTreeSet<_>>();
    let compute_endpoint_ids = attempts
        .iter()
        .filter_map(|attempt| attempt.compute_endpoint_id)
        .collect::<BTreeSet<_>>();
    let compute_pool_names_by_id =
        compute_pool_names_by_id_tx(tx, &compute_pool_ids.iter().copied().collect::<Vec<_>>())
            .await?;
    let compute_endpoint_names_by_id = compute_endpoint_names_by_id_tx(
        tx,
        &compute_endpoint_ids.iter().copied().collect::<Vec<_>>(),
    )
    .await?;
    let overview = run_inspection::assemble_run_overview(
        row,
        attempts.iter().map(RunOverviewAttemptRow::from).collect(),
        &compute_pool_names_by_id,
        &compute_endpoint_names_by_id,
    )?;
    let ids = attempts
        .iter()
        .map(|attempt| attempt.execution_attempt_id)
        .collect::<Vec<_>>();
    let outputs = execution_outputs::list_deleted_outputs_for_attempt_ids_tx(tx, &ids).await?;
    Ok(RunBrowserProjectionRow {
        overview,
        plan,
        experiment_id,
        attempts,
        latest_attempts,
        compute_pool_names_by_id,
        compute_endpoint_names_by_id,
        outputs,
    })
}

pub(crate) async fn compute_pool_names_by_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[Uuid],
) -> Result<BTreeMap<Uuid, String>, StoreError> {
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows: Vec<(Uuid, String)> = sqlx::query!(
        r#"
        SELECT id, name
        FROM compute_pools
        WHERE id = ANY($1)
        "#,
        ids,
    )
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(|row| (row.id, row.name))
    .collect();
    Ok(rows.into_iter().collect())
}

pub(crate) async fn compute_endpoint_names_by_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[Uuid],
) -> Result<BTreeMap<Uuid, String>, StoreError> {
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows: Vec<(Uuid, String)> = sqlx::query!(
        r#"
        SELECT id, name
        FROM compute_endpoints
        WHERE id = ANY($1)
        "#,
        ids,
    )
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(|row| (row.id, row.name))
    .collect();
    Ok(rows.into_iter().collect())
}

pub(crate) async fn get_engine_session_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
) -> Result<EngineSessionProjectionRow, StoreError> {
    let session_exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM athena_sessions WHERE id = $1) AS \"value!\"",
        session_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if !session_exists {
        return Err(StoreError::NotFound {
            entity: "AthenaSession",
            id: session_id,
        });
    }

    let transcript_rows: Vec<(Uuid, i32)> = sqlx::query!(
        r#"
            SELECT id, pending_directive_count
            FROM session_transcripts
            WHERE session_id = $1 AND id = $2
            "#,
        session_id,
        transcript_id,
    )
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(|row| (row.id, row.pending_directive_count))
    .collect();
    if transcript_rows.is_empty() {
        return Err(StoreError::NotFound {
            entity: "SessionTranscript",
            id: transcript_id,
        });
    }

    let mut transcripts = Vec::with_capacity(transcript_rows.len());
    for (transcript_id, pending_directive_count) in transcript_rows {
        let pending_engine_groups = list_engine_wake_queue_groups_tx(tx, transcript_id).await?;
        let pending_engine_directive_count = pending_engine_groups
            .iter()
            .map(|group| group.count)
            .sum::<i32>();
        transcripts.push(EngineSessionTranscriptProjectionRow {
            transcript_id,
            pending_directive_count,
            pending_engine_directive_count,
            pending_engine_groups,
        });
    }

    Ok(EngineSessionProjectionRow {
        session_id,
        transcripts,
    })
}

pub(crate) async fn list_engine_wake_queue_groups_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<Vec<EngineWakeQueueGroupRow>, StoreError> {
    let rows = sqlx::query!(
        r#"
        SELECT id, source_run_id, coalescing_key, payload, created_at
        FROM session_directives
        WHERE transcript_id = $1
          AND kind = 'system_event'
          AND status = 'pending'
          AND source_run_id IS NOT NULL
          AND source_gate_firing_id IS NOT NULL
        ORDER BY created_at DESC, id DESC
        "#,
        transcript_id,
    )
    .fetch_all(&mut **tx)
    .await?;

    let mut grouped: HashMap<(Option<Uuid>, Option<String>), Vec<EngineWakeDirectivePreviewRow>> =
        HashMap::new();
    for row in rows {
        let directive_id: Uuid = row.id;
        let source_run_id: Option<Uuid> = row.source_run_id;
        let coalescing_key: Option<String> = row.coalescing_key;
        let payload: serde_json::Value = row.payload;
        let created_at: DateTime<Utc> = row.created_at;
        grouped
            .entry((source_run_id, coalescing_key.clone()))
            .or_default()
            .push(EngineWakeDirectivePreviewRow {
                directive_id,
                source_event_id: first_cause_event_id(&payload),
                source_run_id,
                coalescing_key,
                created_at,
                preview_text: engine_wake_directive_summary(&payload),
            });
    }

    let mut groups = Vec::with_capacity(grouped.len());
    for ((source_run_id, coalescing_key), mut directives) in grouped {
        directives.sort_by(|left, right| {
            right
                .created_at
                .cmp(&left.created_at)
                .then_with(|| right.directive_id.cmp(&left.directive_id))
        });
        if directives.is_empty() {
            continue;
        }
        let latest_summary = directives[0].preview_text.clone();
        let newest_created_at = directives[0].created_at;
        let oldest_created_at = directives[directives.len() - 1].created_at;
        groups.push(EngineWakeQueueGroupRow {
            source_run_id,
            coalescing_key,
            count: directives.len() as i32,
            latest_summary,
            oldest_created_at,
            newest_created_at,
            directives,
        });
    }
    groups.sort_by(|left, right| {
        right
            .newest_created_at
            .cmp(&left.newest_created_at)
            .then_with(|| right.coalescing_key.cmp(&left.coalescing_key))
    });
    Ok(groups)
}

pub(crate) fn latest_attempts_from_all(
    attempts: &[AttemptProjectionRow],
) -> Vec<AttemptProjectionRow> {
    let mut latest_by_node: std::collections::BTreeMap<String, AttemptProjectionRow> =
        std::collections::BTreeMap::new();
    for attempt in attempts {
        latest_by_node.insert(attempt.node_id.clone(), attempt.clone());
    }
    latest_by_node.into_values().collect()
}

pub(crate) fn run_placement_summary_from_facts(
    latest_attempts: &[AttemptPlacementFacts],
    pool_names: &BTreeMap<Uuid, String>,
    compute_endpoint_names: &BTreeMap<Uuid, String>,
) -> Option<RunPlacementSummaryRow> {
    let placed_attempts = latest_attempts
        .iter()
        .filter(|attempt| {
            attempt.compute_endpoint_id.is_some() || attempt.compute_pool_id.is_some()
        })
        .collect::<Vec<_>>();
    if placed_attempts.is_empty() {
        return None;
    }

    let endpoint_attempts = placed_attempts
        .iter()
        .copied()
        .filter(|attempt| attempt.compute_endpoint_id.is_some())
        .collect::<Vec<_>>();
    let endpoint_ids = endpoint_attempts
        .iter()
        .filter_map(|attempt| attempt.compute_endpoint_id)
        .collect::<BTreeSet<_>>();
    let pool_ids = placed_attempts
        .iter()
        .filter_map(|attempt| attempt.compute_pool_id)
        .collect::<BTreeSet<_>>();
    let pool_consensus = pool_ids.len() <= 1;
    let pool_name = if pool_consensus {
        pool_ids
            .iter()
            .next()
            .and_then(|pool_id| pool_names.get(pool_id))
            .cloned()
    } else {
        None
    };

    if endpoint_ids.len() > 1 || !pool_consensus {
        return Some(RunPlacementSummaryRow {
            compute_pool_name: pool_name,
            compute_endpoint_name: None,
            execution_backend: None,
            mixed: true,
        });
    }

    let first = endpoint_attempts
        .first()
        .copied()
        .or_else(|| placed_attempts.first().copied())?;
    let backends = placed_attempts
        .iter()
        .filter_map(|attempt| attempt.execution_backend.as_ref())
        .collect::<BTreeSet<_>>();

    Some(RunPlacementSummaryRow {
        compute_pool_name: pool_name,
        compute_endpoint_name: first
            .compute_endpoint_id
            .and_then(|endpoint_id| compute_endpoint_names.get(&endpoint_id))
            .cloned(),
        execution_backend: if backends.len() == 1 {
            backends.iter().next().copied().copied()
        } else {
            None
        },
        mixed: false,
    })
}

pub(crate) async fn get_authoring_context_seed_branch(
    pool: &PgPool,
    context_id: Uuid,
    lab_id: Uuid,
    workspace_id: Uuid,
    repo_id: &str,
    branch_name: &str,
) -> Result<Option<String>, StoreError> {
    let seed: Option<Option<String>> = sqlx::query_scalar!(
        "SELECT seed_branch_name FROM authoring_contexts \
         WHERE id = $1 AND lab_id = $2 AND workspace_id = $3 \
           AND repo_id = $4 AND branch_name = $5",
        context_id,
        lab_id,
        workspace_id,
        repo_id,
        branch_name,
    )
    .fetch_optional(pool)
    .await?;
    Ok(seed.flatten())
}

pub(crate) async fn get_engine_session_projection(
    pool: &PgPool,
    session_id: Uuid,
    transcript_id: Uuid,
) -> Result<EngineSessionProjectionRow, StoreError> {
    let mut tx = pool.begin().await?;
    let projection = get_engine_session_projection_tx(&mut tx, session_id, transcript_id).await?;
    tx.commit().await?;
    Ok(projection)
}

pub(crate) async fn list_stale_preparing_runs(
    pool: &PgPool,
    max_idle_seconds: i64,
) -> Result<Vec<Uuid>, StoreError> {
    let run_ids = sqlx::query_scalar!(
        r#"
            SELECT runs.id
            FROM runs
            LEFT JOIN run_preparations preparation ON preparation.run_id = runs.id
            WHERE runs.status = 'preparing'
              AND COALESCE(preparation.updated_at, runs.created_at)
                    < now() - ($1::bigint * interval '1 second')
              AND (
                    preparation.run_id IS NULL
                    OR preparation.lease_expires_at IS NULL
                    OR preparation.lease_expires_at <= now()
                  )
            ORDER BY COALESCE(preparation.updated_at, runs.created_at) ASC
            "#,
        max_idle_seconds,
    )
    .fetch_all(pool)
    .await?;
    Ok(run_ids)
}

pub(super) fn validate_browser_run_identity(
    run_id: Uuid,
    status: &str,
    principal_user_id: Option<Uuid>,
    has_execution_plan: bool,
) -> Result<RunStatus, StoreError> {
    let status = parse_run_status(status)
        .ok_or_else(|| StoreError::Conflict(format!("run {run_id} has invalid status {status}")))?;
    if principal_user_id.is_none() && !status.is_terminal() {
        return Err(StoreError::Conflict(format!(
            "nonterminal run {run_id} has no live runtime principal"
        )));
    }
    if !has_execution_plan && !matches!(status, RunStatus::Preparing | RunStatus::Failed) {
        return Err(StoreError::Conflict(format!(
            "run {run_id} with status {status:?} cannot be projected without an execution plan"
        )));
    }
    Ok(status)
}

pub(super) fn parse_browser_plan(
    run_id: Uuid,
    status: &str,
    principal_user_id: Option<Uuid>,
    launch_source: &RunLaunchSource,
    execution_plan_id: Option<Uuid>,
    payload: Option<serde_json::Value>,
) -> Result<Option<ExecutableWorkflow>, StoreError> {
    validate_browser_run_identity(
        run_id,
        status,
        principal_user_id,
        execution_plan_id.is_some(),
    )?;
    match (execution_plan_id, payload) {
        (Some(_), Some(payload)) => parse_runnable_plan(launch_source, payload).map(Some),
        (None, None) => Ok(None),
        _ => Err(StoreError::Conflict(format!(
            "run {run_id} has an incomplete execution plan projection"
        ))),
    }
}

pub(crate) async fn get_run_browser_inspection(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunBrowserProjectionRow, StoreError> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let row = get_run_browser_inspection_tx(&mut tx, run_id).await?;
    tx.commit().await?;
    Ok(row)
}

fn parse_runnable_plan(
    source: &RunLaunchSource,
    payload: serde_json::Value,
) -> Result<ExecutableWorkflow, StoreError> {
    source.require_runnable().map_err(|error| {
        StoreError::Conflict(format!("persisted run source is invalid: {error}"))
    })?;
    let plan = ExecutableWorkflow::from_storage_json(payload).map_err(StoreError::Internal)?;
    validate_compiled_plan_source(source, &plan).map_err(|error| {
        StoreError::Conflict(format!(
            "persisted run plan/source invariant failed: {error}"
        ))
    })?;
    Ok(plan)
}

pub(crate) async fn find_run_execution_state(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<Option<RunExecutionState>, StoreError> {
    let Some(row) = sqlx::query!(
        r#"SELECT lab_id, principal_user_id AS "principal_user_id?", status FROM runs WHERE id = $1"#,
        run_id,
    ).fetch_optional(pool).await? else { return Ok(None) };
    Ok(Some(RunExecutionState {
        lab_id: row.lab_id,
        principal_user_id: row.principal_user_id.ok_or_else(|| {
            StoreError::Conflict(format!("run {run_id} has no live runtime principal"))
        })?,
        status: parse_run_status(&row.status).ok_or_else(|| {
            StoreError::Conflict(format!("run {run_id} has invalid status {}", row.status))
        })?,
    }))
}

pub(crate) async fn get_run_execution_read(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunExecutionRead, StoreError> {
    let row = sqlx::query!(
        r#"SELECT runs.lab_id, runs.principal_user_id AS "principal_user_id?", runs.status,
                  runs.launch_source, plan.payload
           FROM runs JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1"#,
        run_id,
    ).fetch_optional(pool).await?.ok_or(StoreError::NotFound { entity: "Run", id: run_id })?;
    let principal_user_id = row.principal_user_id.ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has no live runtime principal"))
    })?;
    let source = parse_launch_source(row.launch_source)?;
    let compiled_plan = parse_runnable_plan(&source, row.payload)?;
    let status = parse_run_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {}", row.status))
    })?;
    Ok(RunExecutionRead {
        lab_id: row.lab_id,
        principal_user_id,
        status,
        compiled_plan,
    })
}

pub(crate) async fn get_run_provenance(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunProvenanceRead, StoreError> {
    let row = sqlx::query!(
        r#"SELECT runs.lab_id, runs.launch_source, plan.payload
           FROM runs JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1"#,
        run_id,
    ).fetch_optional(pool).await?.ok_or(StoreError::NotFound { entity: "Run", id: run_id })?;
    let source = parse_launch_source(row.launch_source)?;
    Ok(RunProvenanceRead {
        lab_id: row.lab_id,
        compiled_plan: parse_runnable_plan(&source, row.payload)?,
    })
}
