use super::*;

struct MetricSeriesDbRow {
    run_id: Uuid,
    node_id: Option<String>,
    name: String,
    point_count: i64,
    first_event_id: i64,
    first_run_sequence: i64,
    first_execution_attempt_id: Option<Uuid>,
    first_value: serde_json::Value,
    first_step: serde_json::Value,
    first_created_at: DateTime<Utc>,
    latest_event_id: i64,
    latest_run_sequence: i64,
    latest_execution_attempt_id: Option<Uuid>,
    latest_value: serde_json::Value,
    latest_step: serde_json::Value,
    latest_created_at: DateTime<Utc>,
}

pub(in crate::store) async fn list_metric_series(
    pool: &PgPool,
    filter: MetricSeriesListFilter,
) -> Result<Vec<MetricSeriesProjectionRow>, StoreError> {
    if filter.run_ids.is_empty() || filter.limit <= 0 {
        return Ok(Vec::new());
    }
    let metric_names = normalized_filter_strings(&filter.metric_names);
    let node_id = normalized_optional_filter_string(filter.node_id);
    let after_run_id = filter.after.as_ref().map(|key| key.run_id);
    let after_node_id = filter.after.as_ref().and_then(|key| key.node_id.as_deref());
    let after_name = filter.after.as_ref().map(|key| key.name.as_str());
    let target_runs = filter
        .node_targets
        .as_ref()
        .map(|nodes| nodes.iter().map(|(run, _)| *run).collect::<Vec<_>>());
    let target_nodes = filter.node_targets.as_ref().map(|nodes| {
        nodes
            .iter()
            .map(|(_, node)| node.clone())
            .collect::<Vec<_>>()
    });
    // Keep named lookups indexable when PostgreSQL reuses a generic prepared plan.
    macro_rules! query_series {
        ($names:literal) => {
            sqlx::query_as!(
                MetricSeriesDbRow,
                r#"
                WITH series AS (
                    SELECT run_id,
                           node_id,
                           event_name AS name,
                           COUNT(*)::bigint AS point_count,
                           MIN(run_sequence) AS first_sequence,
                           MAX(run_sequence) AS latest_sequence
                    FROM events
                    WHERE run_id = ANY($1)
                      AND event_type = 'metric'
                      AND event_name IS NOT NULL
                      AND "# + $names + r#"
                      AND ($3::text IS NULL OR node_id = $3)
                      AND ($8::uuid[] IS NULL OR (run_id, node_id) IN (SELECT * FROM unnest($8, $9::text[])))
                    GROUP BY run_id, node_id, event_name
                ), page AS (
                    SELECT run_id, node_id, name, point_count,
                           first_sequence, latest_sequence
                    FROM series
                    WHERE $4::uuid IS NULL
                       OR (run_id, node_id IS NOT NULL, COALESCE(node_id, ''), name)
                          > ($4, $5::text IS NOT NULL, COALESCE($5, ''), $6::text)
                    ORDER BY run_id, node_id NULLS FIRST, name
                    LIMIT $7
                )
                SELECT page.run_id AS "run_id!",
                       page.node_id,
                       page.name AS "name!",
                       page.point_count AS "point_count!",
                       first_event.id AS "first_event_id!",
                       first_event.run_sequence AS "first_run_sequence!",
                       first_event.execution_attempt_id AS "first_execution_attempt_id?",
                       COALESCE(first_event.payload -> 'value', 'null'::jsonb) AS "first_value!",
                       COALESCE(first_event.payload -> 'step', 'null'::jsonb) AS "first_step!",
                       first_event.created_at AS "first_created_at!",
                       latest_event.id AS "latest_event_id!",
                       latest_event.run_sequence AS "latest_run_sequence!",
                       latest_event.execution_attempt_id AS "latest_execution_attempt_id?",
                       COALESCE(latest_event.payload -> 'value', 'null'::jsonb) AS "latest_value!",
                       COALESCE(latest_event.payload -> 'step', 'null'::jsonb) AS "latest_step!",
                       latest_event.created_at AS "latest_created_at!"
                FROM page
                JOIN events AS first_event
                  ON first_event.run_id = page.run_id
                 AND first_event.node_id IS NOT DISTINCT FROM page.node_id
                 AND first_event.event_name = page.name
                 AND first_event.run_sequence = page.first_sequence
                JOIN events AS latest_event
                  ON latest_event.run_id = page.run_id
                 AND latest_event.node_id IS NOT DISTINCT FROM page.node_id
                 AND latest_event.event_name = page.name
                 AND latest_event.run_sequence = page.latest_sequence
                ORDER BY page.run_id, page.node_id NULLS FIRST, page.name
                "#,
                &filter.run_ids,
                &metric_names,
                node_id,
                after_run_id,
                after_node_id,
                after_name,
                filter.limit,
                target_runs.as_deref(),
                target_nodes.as_deref(),
            )
            .fetch_all(pool)
            .await?
        };
    }
    let rows = if metric_names.is_empty() {
        query_series!("cardinality($2::text[]) = 0")
    } else {
        query_series!("event_name = ANY($2)")
    };
    Ok(rows
        .into_iter()
        .map(|row| {
            let key = MetricSeriesKey {
                run_id: row.run_id,
                node_id: row.node_id,
                name: row.name,
            };
            MetricSeriesProjectionRow {
                point_count: row.point_count,
                first: MetricPointProjectionRow {
                    event_id: row.first_event_id,
                    run_id: key.run_id,
                    run_sequence: row.first_run_sequence,
                    execution_attempt_id: row.first_execution_attempt_id,
                    node_id: key.node_id.clone(),
                    metric_name: key.name.clone(),
                    value: row.first_value,
                    step: row.first_step,
                    created_at: row.first_created_at,
                },
                latest: MetricPointProjectionRow {
                    event_id: row.latest_event_id,
                    run_id: key.run_id,
                    run_sequence: row.latest_run_sequence,
                    execution_attempt_id: row.latest_execution_attempt_id,
                    node_id: key.node_id.clone(),
                    metric_name: key.name.clone(),
                    value: row.latest_value,
                    step: row.latest_step,
                    created_at: row.latest_created_at,
                },
                key,
            }
        })
        .collect())
}
