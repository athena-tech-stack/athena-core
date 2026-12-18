use super::*;

/// Store-owned facts for one committed run lifecycle projection.
///
/// The control API maps this typed domain outcome into the generated
/// `LiveNotification` wire contract. Keeping lab ownership and lifecycle
/// state here means callers never reconstruct notification payloads from a
/// route-local query after the command commits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLiveStatusProjection {
    pub lab_id: Uuid,
    pub run_id: Uuid,
    pub status: RunStatus,
    pub held_nodes: Option<serde_json::Value>,
    pub pause_gate: Option<serde_json::Value>,
    pub projection: athena_core_control::RunStatusProjection,
}

/// The complete set of run lifecycle invalidations produced by store
/// commands. A command returns these facts only for a mutation it committed;
/// idempotent replays and semantic no-ops return no notification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunLiveNotification {
    Created { run: RunLiveStatusProjection },
    Status { run: RunLiveStatusProjection },
    Deleted { lab_id: Uuid, run_id: Uuid },
}

async fn status_projection_after_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunLiveStatusProjection, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT runs.lab_id, runs.status, runs.held_nodes, runs.pause_gate
        FROM runs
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
    let status = parse_run_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} has invalid status {}", row.status))
    })?;
    // Only an unheld running Run derives its display label from attempts.
    // Completion and cancellation notifications must never visit settled history.
    // Multiplicity is irrelevant to the domain projection, including on resume.
    let attempt_status_values: Vec<String> =
        if status == RunStatus::Running && !json_has_content(row.held_nodes.as_ref()) {
            sqlx::query_scalar!(
                r#"SELECT DISTINCT latest.status FROM (
                SELECT DISTINCT ON (node_id) status FROM execution_attempts
                WHERE run_id = $1 ORDER BY node_id, attempt_number DESC
            ) latest"#,
                run_id,
            )
            .fetch_all(&mut **tx)
            .await?
        } else {
            Vec::new()
        };
    let attempt_statuses = attempt_status_values
        .iter()
        .map(|value| {
            parse_attempt_status(value).ok_or_else(|| {
                StoreError::Conflict(format!(
                    "run {run_id} has an attempt with invalid status {value}"
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let projection = project_run_status(
        status,
        json_has_content(row.held_nodes.as_ref()),
        json_has_content(row.pause_gate.as_ref()),
        &attempt_statuses,
    );
    Ok(RunLiveStatusProjection {
        lab_id: row.lab_id,
        run_id,
        status,
        held_nodes: projection
            .has_held_nodes
            .then_some(row.held_nodes)
            .flatten(),
        pause_gate: projection
            .has_pause_gate
            .then_some(row.pause_gate)
            .flatten(),
        projection,
    })
}

/// Read the store-owned lifecycle projection for a run without requiring a
/// compiled execution plan.
///
/// Preparing reservations intentionally have no plan yet, and a failed
/// preparation never receives one. Command callers use this read only to
/// recover notification delivery after an ambiguous command response; the
/// lifecycle mutation itself remains owned by the idempotent store command.
pub async fn load_run_live_status_projection(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunLiveStatusProjection, StoreError> {
    let mut tx = pool.begin().await?;
    let projection = status_projection_after_mutation_tx(&mut tx, run_id).await?;
    tx.commit().await?;
    Ok(projection)
}

pub(crate) async fn created_after_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunLiveNotification, StoreError> {
    Ok(RunLiveNotification::Created {
        run: status_projection_after_mutation_tx(tx, run_id).await?,
    })
}

pub(crate) async fn status_after_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunLiveNotification, StoreError> {
    Ok(RunLiveNotification::Status {
        run: status_projection_after_mutation_tx(tx, run_id).await?,
    })
}

pub(crate) const fn deleted(lab_id: Uuid, run_id: Uuid) -> RunLiveNotification {
    RunLiveNotification::Deleted { lab_id, run_id }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deleted_notification_preserves_exact_lab_and_run_identity() {
        let lab_id = Uuid::new_v4();
        let run_id = Uuid::new_v4();
        assert_eq!(
            deleted(lab_id, run_id),
            RunLiveNotification::Deleted { lab_id, run_id }
        );
    }
}
