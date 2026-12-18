//! Inspector read-query implementations (events and artifacts),
//! extracted verbatim from the inspector_proxy module.

use super::*;

// ---------------------------------------------------------------------------
// i1: canonical query handlers over the run-scope guard and native reads.
// ---------------------------------------------------------------------------

use athena_core_control_service::store::{
    EventQueryDirection, EventQueryFilter, RunEventCursorPosition,
};

/// query_events: list events for the scoped runs (execute_inspector_query's
/// query_events arm). The caller has already checked query_run_scope_allowed.
pub async fn inspector_query_events(
    store: &PgCoreControlStore,
    run_ids: &[Uuid],
    event_types: &[String],
    event_name: Option<&str>,
    node_id: Option<&str>,
    limit: i64,
) -> Result<Vec<serde_json::Value>, StoreError> {
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }
    let limit = limit.clamp(1, 1_000);
    let high_waters = store.get_run_event_high_waters(run_ids).await?;
    let positions = high_waters
        .iter()
        .map(|high_water| {
            let position = high_water
                .available_sequence
                .checked_add(1)
                .ok_or_else(|| {
                    StoreError::Validation(
                        "invalid available event sequence for inspector query".to_string(),
                    )
                })?;
            Ok(RunEventCursorPosition {
                run_id: high_water.run_id,
                position,
                snapshot_upper: high_water.available_sequence,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let events = store
        .list_events(EventQueryFilter {
            run_ids: run_ids.to_vec(),
            event_types: event_types.to_vec(),
            event_name: event_name.map(str::to_owned),
            node_id: node_id.map(str::to_owned),
            node_id_exact: false,
            metric_steps: Default::default(),
            direction: EventQueryDirection::Backward,
            positions,
            limit,
        })
        .await?;
    Ok(events
        .into_iter()
        .map(|event| {
            serde_json::json!({
                "id": event.id.to_string(),
                "run_id": event.run_id.to_string(),
                "run_sequence": event.run_sequence.to_string(),
                "execution_attempt_id": event.execution_attempt_id.map(|id| id.to_string()),
                "event_type": event.event_type,
                "event_name": event.event_name,
                "node_id": event.node_id,
                "payload": event.payload,
                "created_at": event.created_at.to_rfc3339(),
            })
        })
        .collect())
}

// ---------------------------------------------------------------------------
// i1: the two artifact queries — search_artifacts and get_artifact_meta —
// over the run-scope guard. Both are reads scoped to the session's admitted
// runs and their exact persisted input/output relationships.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactCursorPosition {
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub id: Uuid,
}

pub struct InspectorArtifactPage {
    pub artifacts: Vec<serde_json::Value>,
    pub next_position: Option<ArtifactCursorPosition>,
}

/// search_artifacts: cursor-paginated artifacts across the scoped runs,
/// newest first. The caller has checked query_run_scope_allowed.
pub async fn inspector_search_artifacts(
    store: &PgCoreControlStore,
    run_ids: &[Uuid],
    node_id: Option<&str>,
    tags: &[String],
    name_pattern: Option<&str>,
    mime_type: Option<&str>,
    limit: i64,
    cursor: Option<&ArtifactCursorPosition>,
    node_targets: Option<&[(Uuid, String)]>,
) -> Result<InspectorArtifactPage, StoreError> {
    if run_ids.is_empty() {
        return Ok(InspectorArtifactPage {
            artifacts: Vec::new(),
            next_position: None,
        });
    }
    let target_runs =
        node_targets.map(|nodes| nodes.iter().map(|(run, _)| *run).collect::<Vec<_>>());
    let target_nodes = node_targets.map(|nodes| {
        nodes
            .iter()
            .map(|(_, node)| node.clone())
            .collect::<Vec<_>>()
    });
    let name_like = name_pattern.map(|pattern| format!("%{pattern}%"));
    let cursor_created_at = cursor.map(|position| position.created_at);
    let cursor_id = cursor.map(|position| position.id);
    let query_limit = limit.clamp(1, 1_000) + 1;
    let rows = sqlx::query!(
        "SELECT id, run_id, node_id, name, format, mime_type, tags, metadata, \
                size_bytes, content_hash, created_at \
         FROM artifacts WHERE EXISTS ( \
           SELECT 1 FROM run_artifact_scope scope WHERE scope.artifact_id = artifacts.id \
             AND scope.run_id = ANY($1) AND ($2::text IS NULL OR scope.node_id = $2) \
             AND ($9::uuid[] IS NULL OR (scope.run_id, scope.node_id) IN (SELECT * FROM unnest($9, $10::text[])))) \
         AND (cardinality($3::text[]) = 0 OR tags::text[] && $3) \
         AND ($4::text IS NULL OR name ILIKE $4) \
         AND ($5::text IS NULL OR mime_type = $5) \
         AND ($6::timestamptz IS NULL OR (created_at, id) < ($6, $7)) \
         ORDER BY created_at DESC, id DESC LIMIT $8",
        run_ids,
        node_id,
        tags,
        name_like.as_deref(),
        mime_type,
        cursor_created_at,
        cursor_id,
        query_limit,
        target_runs.as_deref(),
        target_nodes.as_deref(),
    )
    .fetch_all(store.pool())
    .await?;
    let has_more = rows.len() > usize::try_from(limit.clamp(1, 1_000)).unwrap_or(1_000);
    let rows = rows
        .into_iter()
        .take(usize::try_from(limit.clamp(1, 1_000)).unwrap_or(1_000))
        .collect::<Vec<_>>();
    let next_position = has_more.then(|| {
        let row = rows
            .last()
            .expect("a page with more rows has a last visible row");
        ArtifactCursorPosition {
            created_at: row.created_at,
            id: row.id,
        }
    });
    let artifacts = rows
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "id": row.id.to_string(),
                "run_id": row.run_id.map(|run_id| run_id.to_string()),
                "node_id": row.node_id,
                "name": row.name,
                "format": row.format,
                "mime_type": row.mime_type,
                "tags": row.tags,
                "metadata": row.metadata,
                "size_bytes": row.size_bytes,
                "content_hash": row.content_hash,
                "created_at": row.created_at.to_rfc3339(),
            })
        })
        .collect();
    Ok(InspectorArtifactPage {
        artifacts,
        next_position,
    })
}

/// Return at most one newest matching artifact for every scoped run.
pub async fn inspector_latest_artifacts(
    store: &PgCoreControlStore,
    run_ids: &[Uuid],
    node_id: Option<&str>,
    tags: &[String],
    name_pattern: Option<&str>,
    mime_type: Option<&str>,
    node_targets: Option<&[(Uuid, String)]>,
) -> Result<Vec<serde_json::Value>, StoreError> {
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }
    let target_runs =
        node_targets.map(|nodes| nodes.iter().map(|(run, _)| *run).collect::<Vec<_>>());
    let target_nodes = node_targets.map(|nodes| {
        nodes
            .iter()
            .map(|(_, node)| node.clone())
            .collect::<Vec<_>>()
    });
    let name_like = name_pattern.map(|pattern| format!("%{pattern}%"));
    let rows = sqlx::query!(
        r#"WITH candidates AS (
            SELECT DISTINCT artifact_id AS id, run_id AS matched_run_id
            FROM run_artifact_scope
            WHERE run_id = ANY($1) AND ($2::text IS NULL OR node_id = $2)
              AND ($6::uuid[] IS NULL OR (run_id, node_id) IN (SELECT * FROM unnest($6, $7::text[])))
        )
        SELECT DISTINCT ON (candidate.matched_run_id) artifact.id, artifact.run_id, artifact.node_id,
               artifact.name, artifact.format, artifact.mime_type, artifact.tags, artifact.metadata,
               artifact.size_bytes, artifact.content_hash, artifact.created_at, candidate.matched_run_id
        FROM candidates candidate JOIN artifacts artifact ON artifact.id = candidate.id
        WHERE (cardinality($3::text[]) = 0 OR artifact.tags::text[] && $3)
          AND ($4::text IS NULL OR artifact.name ILIKE $4)
          AND ($5::text IS NULL OR artifact.mime_type = $5)
        ORDER BY candidate.matched_run_id, artifact.created_at DESC, artifact.id DESC"#,
        run_ids,
        node_id,
        tags,
        name_like.as_deref(),
        mime_type,
        target_runs.as_deref(),
        target_nodes.as_deref(),
    )
    .fetch_all(store.pool())
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "id": row.id.to_string(),
                "matched_run_id": row.matched_run_id,
                "run_id": row.run_id.map(|run_id| run_id.to_string()),
                "node_id": row.node_id,
                "name": row.name,
                "format": row.format,
                "mime_type": row.mime_type,
                "tags": row.tags,
                "metadata": row.metadata,
                "size_bytes": row.size_bytes,
                "content_hash": row.content_hash,
                "created_at": row.created_at.to_rfc3339(),
            })
        })
        .collect())
}

/// get_artifact_meta: a single artifact's metadata, but only if it belongs to
/// an admitted run, its persisted resolved inputs, or its live outputs.
pub async fn inspector_get_artifact_meta(
    store: &PgCoreControlStore,
    session_run_ids: &[Uuid],
    artifact_id: Uuid,
) -> Result<Option<serde_json::Value>, StoreError> {
    let row: Option<(
        Uuid,
        Option<Uuid>,
        Option<String>,
        String,
        Option<String>,
        Option<String>,
        Vec<String>,
        Option<i64>,
        Option<String>,
        serde_json::Value,
        chrono::DateTime<chrono::Utc>,
    )> = sqlx::query!(
        "SELECT id, run_id, node_id, name, format, mime_type, tags, size_bytes, \
                content_hash, metadata, created_at \
             FROM artifacts WHERE id = $1 AND EXISTS ( \
                 SELECT 1 FROM run_artifact_scope scope WHERE scope.artifact_id = artifacts.id \
                   AND scope.run_id = ANY($2))",
        artifact_id,
        session_run_ids,
    )
    .fetch_optional(store.pool())
    .await?
    .map(|row| {
        (
            row.id,
            row.run_id,
            row.node_id,
            row.name,
            row.format,
            row.mime_type,
            row.tags,
            row.size_bytes,
            row.content_hash,
            row.metadata,
            row.created_at,
        )
    });
    let Some((
        id,
        run_id,
        node_id,
        name,
        format,
        mime_type,
        tags,
        size_bytes,
        content_hash,
        metadata,
        created_at,
    )) = row
    else {
        return Ok(None);
    };
    // Search, latest, metadata, and content admission share run_artifact_scope.
    Ok(Some(serde_json::json!({
        "id": id.to_string(),
        "run_id": run_id,
        "node_id": node_id,
        "name": name,
        "format": format,
        "mime_type": mime_type,
        "tags": tags,
        "size_bytes": size_bytes,
        "content_hash": content_hash,
        "metadata": metadata,
        "created_at": created_at.to_rfc3339(),
    })))
}
