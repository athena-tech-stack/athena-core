use super::*;

pub(crate) async fn query_artifacts(
    state: &ArtifactsReadState,
    filters: &ArtifactFilters,
) -> Result<(Vec<ArtifactRow>, i64, bool), ApplicationError> {
    let name_like = filters
        .name_pattern
        .as_deref()
        .map(|pattern| format!("%{pattern}%"));
    let mut tx = state
        .store
        .pool()
        .begin()
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    // Page and total must describe the same catalog, even during uploads/deletions.
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    // Scope and ordering are finite SQL shapes so generic prepared plans retain
    // indexable predicates. Hydrate only the page, after visibility and filtering.
    macro_rules! page {
        ($scope:literal, $order:literal) => {
            sqlx::query_as!(
                ArtifactRow,
                r#"
                WITH visible AS (
                    SELECT artifact.id, artifact.node_id AS output_node_id, NULL::text AS reuse_kind,
                           artifact.created_at, artifact.size_bytes, artifact.name
                    FROM artifacts artifact
                    WHERE "# + $scope + r#"
                      AND ($3::text IS NULL OR artifact.node_id = $3)
                      AND ($4::text IS NULL OR artifact.mime_type = $4)
                      AND (cardinality($5::text[]) = 0 OR artifact.tags::text[] && $5)
                      AND ($6::text IS NULL OR artifact.content_hash = $6)
                      AND ($7::text IS NULL OR artifact.name ILIKE $7)
                      AND ($8::text IS NULL OR artifact.format = $8 OR artifact.source_kind = $8)
                    UNION
                    SELECT artifact.id, output.node_id AS output_node_id,
                           CASE WHEN output.resolution_origin IN ('cached', 'seeded')
                                THEN output.resolution_origin ELSE NULL END AS reuse_kind,
                           artifact.created_at, artifact.size_bytes, artifact.name
                    FROM execution_outputs output
                    JOIN execution_output_references reference ON reference.execution_output_id = output.id
                    JOIN artifacts artifact ON artifact.id = reference.artifact_id
                    WHERE artifact.lab_id = $1 AND output.deleted_at IS NULL
                      AND output.run_id = ANY($2::uuid[])
                      AND ($3::text IS NULL OR output.node_id = $3)
                      AND ($4::text IS NULL OR artifact.mime_type = $4)
                      AND (cardinality($5::text[]) = 0 OR artifact.tags::text[] && $5)
                      AND ($6::text IS NULL OR artifact.content_hash = $6)
                      AND ($7::text IS NULL OR artifact.name ILIKE $7)
                      AND ($8::text IS NULL OR artifact.format = $8 OR artifact.source_kind = $8)
                ), page AS MATERIALIZED (
                    SELECT id, output_node_id, reuse_kind, created_at, size_bytes, name
                    FROM visible
                    ORDER BY "# + $order + r#",
                             visible.id ASC, visible.output_node_id ASC NULLS LAST,
                             visible.reuse_kind ASC NULLS LAST
                    OFFSET $9 LIMIT $10
                )
                SELECT artifact.id, artifact.content_hash, artifact.lab_id,
                       artifact.run_id, artifact.node_id, artifact.created_by,
                       CASE WHEN artifact.run_id IS NULL THEN 'none'
                            WHEN EXISTS (SELECT 1 FROM runs WHERE id = artifact.run_id) THEN 'available'
                            ELSE 'deleted' END AS "source_state!",
                       artifact.name, artifact.format, artifact.mime_type,
                       artifact.size_bytes, artifact.tags, artifact.metadata,
                       artifact.source_kind, artifact.external_uri,
                       artifact.provider_connection_id, artifact.params_hash, artifact.code_sha,
                       artifact.producer_attempt_id,
                       producer.attempt_number AS "producer_attempt_number?",
                       producer.status AS "producer_attempt_status?",
                       visible.output_node_id AS "output_node_id?",
                       visible.reuse_kind AS "reuse_kind?",
                       CASE WHEN visible.reuse_kind IS NOT NULL THEN artifact.run_id END AS "reuse_source_run_id?",
                       CASE WHEN visible.reuse_kind IS NOT NULL THEN artifact.id END AS "reuse_source_artifact_id?",
                       artifact.created_at
                FROM page visible
                JOIN artifacts artifact ON artifact.id = visible.id
                LEFT JOIN execution_attempts producer ON producer.id = artifact.producer_attempt_id
                ORDER BY "# + $order + r#",
                         visible.id ASC, visible.output_node_id ASC NULLS LAST,
                         visible.reuse_kind ASC NULLS LAST
                "#,
                filters.lab_id,
                &filters.run_ids,
                filters.node_id.as_deref(),
                filters.mime_type.as_deref(),
                &filters.tags,
                filters.content_hash.as_deref(),
                name_like.as_deref(),
                filters.kind.as_deref(),
                filters.offset,
                filters.limit + 1,
            )
            .fetch_all(&mut *tx)
            .await
        };
    }

    macro_rules! ordered_page {
        ($scope:literal) => {
            match (filters.sort.sort_by, filters.sort.sort_order) {
                (ArtifactSortBy::CreatedAt, ArtifactSortOrder::Asc) => {
                    page!($scope, "visible.created_at ASC NULLS LAST")
                }
                (ArtifactSortBy::CreatedAt, ArtifactSortOrder::Desc) => {
                    page!($scope, "visible.created_at DESC NULLS LAST")
                }
                (ArtifactSortBy::SizeBytes, ArtifactSortOrder::Asc) => {
                    page!($scope, "visible.size_bytes ASC NULLS LAST")
                }
                (ArtifactSortBy::SizeBytes, ArtifactSortOrder::Desc) => {
                    page!($scope, "visible.size_bytes DESC NULLS LAST")
                }
                (ArtifactSortBy::Name, ArtifactSortOrder::Asc) => {
                    page!($scope, "visible.name ASC NULLS LAST")
                }
                (ArtifactSortBy::Name, ArtifactSortOrder::Desc) => {
                    page!($scope, "visible.name DESC NULLS LAST")
                }
            }
        };
    }

    let mut rows = if filters.run_ids.is_empty() {
        ordered_page!("artifact.lab_id = $1")
    } else {
        ordered_page!("artifact.lab_id = $1 AND artifact.run_id = ANY($2::uuid[])")
    }
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    macro_rules! count {
        ($scope:literal) => {
            sqlx::query_scalar!(
                r#"
                WITH visible AS (
                    SELECT artifact.id, artifact.node_id AS output_node_id, NULL::text AS reuse_kind
                    FROM artifacts artifact
                    WHERE "# + $scope + r#"
                      AND ($3::text IS NULL OR artifact.node_id = $3)
                      AND ($4::text IS NULL OR artifact.mime_type = $4)
                      AND (cardinality($5::text[]) = 0 OR artifact.tags::text[] && $5)
                      AND ($6::text IS NULL OR artifact.content_hash = $6)
                      AND ($7::text IS NULL OR artifact.name ILIKE $7)
                      AND ($8::text IS NULL OR artifact.format = $8 OR artifact.source_kind = $8)
                    UNION
                    SELECT artifact.id, output.node_id AS output_node_id,
                           CASE WHEN output.resolution_origin IN ('cached', 'seeded')
                                THEN output.resolution_origin ELSE NULL END AS reuse_kind
                    FROM execution_outputs output
                    JOIN execution_output_references reference ON reference.execution_output_id = output.id
                    JOIN artifacts artifact ON artifact.id = reference.artifact_id
                    WHERE artifact.lab_id = $1 AND output.deleted_at IS NULL
                      AND output.run_id = ANY($2::uuid[])
                      AND ($3::text IS NULL OR output.node_id = $3)
                      AND ($4::text IS NULL OR artifact.mime_type = $4)
                      AND (cardinality($5::text[]) = 0 OR artifact.tags::text[] && $5)
                      AND ($6::text IS NULL OR artifact.content_hash = $6)
                      AND ($7::text IS NULL OR artifact.name ILIKE $7)
                      AND ($8::text IS NULL OR artifact.format = $8 OR artifact.source_kind = $8)
                )
                SELECT count(*) AS "count!" FROM visible
                "#,
                filters.lab_id,
                &filters.run_ids,
                filters.node_id.as_deref(),
                filters.mime_type.as_deref(),
                &filters.tags,
                filters.content_hash.as_deref(),
                name_like.as_deref(),
                filters.kind.as_deref(),
            )
            .fetch_one(&mut *tx)
            .await
        };
    }
    let total = if filters.run_ids.is_empty() {
        count!("artifact.lab_id = $1")
    } else {
        count!("artifact.lab_id = $1 AND artifact.run_id = ANY($2::uuid[])")
    }
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    tx.commit()
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let has_more = rows.len() as i64 > filters.limit;
    if has_more {
        rows.truncate(filters.limit as usize);
    }
    Ok((rows, total, has_more))
}
