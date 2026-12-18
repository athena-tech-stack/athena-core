//! Producer IDs are provenance, not cascading ownership. A retained Run owns
//! its input relationships and output values; those keep their artifacts alive.
use super::*;

/// Called after removing Run relationships or tombstoning outputs, while the
/// team storage fence is held. Lab-owned artifacts are explicitly managed and
/// are never collected just because they have no Run references.
pub(super) async fn collect_unreferenced_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    team_id: Uuid,
) -> Result<i64, StoreError> {
    // The caller holds the team storage fence, shared by publication and input
    // admission. Collect in dependency order: deleting a list root releases its
    // page relationships, making those ordinary outputs eligible next time.
    loop {
        let locked_outputs = unreferenced_outputs_tx(tx, lab_id, None).await?;
        let output_ids = unreferenced_outputs_tx(tx, lab_id, Some(&locked_outputs)).await?;
        if output_ids.is_empty() {
            break;
        }
        let references = sqlx::query!(
            r#"SELECT output.lab_id, reference.content_hash AS "content_hash!", COUNT(*) AS "count!"
            FROM execution_outputs output
            JOIN execution_output_references reference ON reference.execution_output_id = output.id
            WHERE output.id = ANY($1) AND output.deleted_at IS NULL AND reference.content_hash IS NOT NULL
            GROUP BY output.lab_id, reference.content_hash"#,
            &output_ids,
        ).fetch_all(&mut **tx).await?;
        super::artifacts_write::release_managed_blob_references_tx(
            tx,
            team_id,
            references
                .into_iter()
                .map(|row| (row.lab_id, row.content_hash, row.count))
                .collect(),
        )
        .await?;
        sqlx::query!(
            "DELETE FROM execution_outputs WHERE id = ANY($1)",
            &output_ids
        )
        .execute(&mut **tx)
        .await?;
    }

    let mut deleted = 0_i64;
    loop {
        let rows = unreferenced_artifacts_tx(tx, lab_id, None).await?;
        if rows.is_empty() {
            break;
        }
        let references = rows
            .iter()
            .filter(|row| row.source_kind == "managed")
            .filter_map(|row| {
                row.content_hash
                    .as_ref()
                    .map(|hash| (lab_id, hash.clone(), 1))
            })
            .collect();
        super::artifacts_write::release_managed_blob_references_tx(tx, team_id, references).await?;
        let ids: Vec<Uuid> = rows.iter().map(|row| row.id).collect();
        let removed = sqlx::query!("DELETE FROM artifacts WHERE id = ANY($1)", &ids)
            .execute(&mut **tx)
            .await?;
        deleted =
            deleted.saturating_add(i64::try_from(removed.rows_affected()).unwrap_or(i64::MAX));
    }
    Ok(deleted)
}

// Re-evaluate the candidates in a fresh statement after source locks are held.
// This includes consumers committed while the first locking read waited.
async fn unreferenced_outputs_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    candidates: Option<&[Uuid]>,
) -> Result<Vec<Uuid>, StoreError> {
    sqlx::query_scalar!(
        r#"SELECT output.id AS "id!" FROM execution_outputs output
        WHERE output.lab_id = $1
          AND ($2::uuid[] IS NULL OR output.id = ANY($2))
          AND (output.is_list_page OR NOT EXISTS (SELECT 1 FROM runs WHERE id = output.run_id))
          AND NOT EXISTS (SELECT 1 FROM run_input_lineage WHERE source_execution_output_id = output.id)
          AND NOT EXISTS (SELECT 1 FROM execution_input_lineage WHERE source_execution_output_id = output.id)
          AND NOT EXISTS (SELECT 1 FROM runtime_call_input_lineage WHERE source_execution_output_id = output.id)
          AND NOT EXISTS (SELECT 1 FROM runtime_call_outputs WHERE execution_output_id = output.id)
          AND NOT EXISTS (SELECT 1 FROM execution_output_value_links WHERE source_execution_output_id = output.id)
          AND NOT EXISTS (SELECT 1 FROM execution_output_list_pages WHERE page_output_id = output.id)
        ORDER BY output.id LIMIT 128 FOR UPDATE OF output"#,
        lab_id, candidates,
    ).fetch_all(&mut **tx).await.map_err(Into::into)
}

struct RetainedArtifactRow {
    id: Uuid,
    content_hash: Option<String>,
    source_kind: String,
}

async fn unreferenced_artifacts_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    candidates: Option<&[Uuid]>,
) -> Result<Vec<RetainedArtifactRow>, StoreError> {
    sqlx::query_as!(
        RetainedArtifactRow,
        r#"SELECT artifact.id, artifact.content_hash, artifact.source_kind
        FROM artifacts artifact
        WHERE artifact.lab_id = $1 AND artifact.run_id IS NOT NULL
          AND ($2::uuid[] IS NULL OR artifact.id = ANY($2))
          AND NOT EXISTS (SELECT 1 FROM runs WHERE id = artifact.run_id)
          AND NOT EXISTS (
              SELECT 1 FROM run_artifact_scope scope JOIN runs ON runs.id = scope.run_id
              WHERE scope.artifact_id = artifact.id)
          AND NOT EXISTS (
              SELECT 1 FROM execution_output_references reference
              JOIN execution_outputs output ON output.id = reference.execution_output_id
              WHERE reference.artifact_id = artifact.id AND output.deleted_at IS NULL)
        ORDER BY artifact.id LIMIT 128 FOR UPDATE OF artifact"#,
        lab_id,
        candidates,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
}
