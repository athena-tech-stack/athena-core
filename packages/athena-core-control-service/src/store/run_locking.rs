use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

/// Lock a Run set in one canonical parent-first order.
///
/// Full ancestry depth makes the order independent of which ancestors happen
/// to be present in the requested set. UUID ordering provides a stable order
/// between unrelated Runs and for the defensive case of corrupt cyclic
/// lineage.
pub(super) async fn lock_run_set_parent_first_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_ids: &[Uuid],
) -> Result<Vec<Uuid>, StoreError> {
    let mut run_ids = run_ids.to_vec();
    run_ids.sort();
    run_ids.dedup();
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }

    sqlx::query_scalar!(
        r#"
        WITH RECURSIVE ancestry AS (
            SELECT run.id AS locked_run_id,
                   run.parent_run_id,
                   0::bigint AS depth,
                   ARRAY[run.id]::uuid[] AS path
            FROM runs run
            WHERE run.id = ANY($1)
            UNION ALL
            SELECT ancestry.locked_run_id,
                   parent.parent_run_id,
                   ancestry.depth + 1,
                   ancestry.path || parent.id
            FROM ancestry
            JOIN runs parent ON parent.id = ancestry.parent_run_id
            WHERE NOT parent.id = ANY(ancestry.path)
        ),
        lock_order AS (
            SELECT locked_run_id, MAX(depth) AS depth
            FROM ancestry
            GROUP BY locked_run_id
        )
        SELECT run.id AS "id!"
        FROM lock_order
        JOIN runs run ON run.id = lock_order.locked_run_id
        ORDER BY lock_order.depth, run.id
        FOR UPDATE OF run
        "#,
        &run_ids,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
}

/// Fence input/output retention and storage accounting before taking source locks.
/// Publication, input admission, and collection use Run -> team -> source ordering.
pub(super) async fn lock_run_storage_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Uuid, StoreError> {
    let team_id: Option<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT labs.team_id
        FROM runs
        JOIN labs ON runs.lab_id = labs.id
        WHERE runs.id = $1
        FOR UPDATE OF runs
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let team_id = team_id.ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    super::storage_usage::lock_team_storage_usage_tx(tx, team_id).await?;
    Ok(team_id)
}

/// Input resolution has an admitted lab but need not have a destination Run yet.
pub(super) async fn lock_lab_storage_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
) -> Result<(), StoreError> {
    let team_id = sqlx::query_scalar!(
        "SELECT team_id FROM labs WHERE id = $1 FOR KEY SHARE",
        lab_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Forbidden("Input lab is unavailable".into()))?;
    super::storage_usage::lock_team_storage_usage_tx(tx, team_id).await?;
    Ok(())
}
