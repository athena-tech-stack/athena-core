use super::*;

#[derive(Debug)]
struct GateFiringHistoryDbRow {
    firing_id: Uuid,
    gate_id: Uuid,
    budget_before: Option<i64>,
    budget_after: Option<i64>,
    fired_at: DateTime<Utc>,
    decisions: serde_json::Value,
    resolved_at: Option<DateTime<Utc>>,
    has_open_reviews: bool,
    event_id: i64,
    event_run_id: Uuid,
    event_run_sequence: i64,
    execution_attempt_id: Option<Uuid>,
    event_type: String,
    event_name: Option<String>,
    node_id: Option<String>,
    event_payload: serde_json::Value,
    event_created_at: DateTime<Utc>,
    actions: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct GateFiringHistoryActionDbRow {
    run_results: Vec<GateRunActionResult>,
    action_index: i32,
    action: String,
    status: String,
    result: serde_json::Value,
}

fn gate_firing_history_from_db(
    row: GateFiringHistoryDbRow,
) -> Result<GateFiringHistoryRow, StoreError> {
    let actions = serde_json::from_value::<Vec<GateFiringHistoryActionDbRow>>(row.actions)
        .map_err(|error| {
            StoreError::Internal(format!("invalid stored gate firing actions: {error}"))
        })?;
    let actions = actions
        .into_iter()
        .map(|action| {
            let action_kind =
                serde_json::from_value::<GateActionKind>(serde_json::Value::String(action.action))
                    .map_err(|error| {
                        StoreError::Internal(format!("invalid stored gate firing action: {error}"))
                    })?;
            Ok(GateFiringHistoryActionRow {
                action_index: usize::try_from(action.action_index).map_err(|_| {
                    StoreError::Internal("negative gate firing action index".to_string())
                })?,
                action: action_kind,
                status: action.status,
                result: action.result,
                run_results: action.run_results,
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok(GateFiringHistoryRow {
        firing_id: row.firing_id,
        gate_id: row.gate_id,
        trigger_event: event_projection_row_from_tuple((
            row.event_id,
            row.event_run_id,
            row.event_run_sequence,
            row.execution_attempt_id,
            row.event_type,
            row.event_name,
            row.node_id,
            row.event_payload,
            row.event_created_at,
        )),
        budget_before: row.budget_before,
        budget_after: row.budget_after,
        fired_at: row.fired_at,
        decisions: serde_json::from_value(row.decisions).map_err(|error| {
            StoreError::Internal(format!("invalid stored gate firing decisions: {error}"))
        })?,
        resolved_at: row.resolved_at,
        has_open_reviews: row.has_open_reviews,
        actions,
    })
}

pub(in crate::store) async fn list_gate_firings(
    pool: &PgPool,
    gate_id: Uuid,
    before_sequence: Option<i64>,
    limit: i64,
) -> Result<GateFiringHistoryPage, StoreError> {
    let mut tx = pool.begin().await?;
    get_gate_tx(&mut tx, gate_id).await?;
    let limit = limit.clamp(1, 100);
    let fetch_limit = limit + 1;
    // Bound action/delivery aggregation to the page and its pagination lookahead.
    let rows = sqlx::query_as!(
        GateFiringHistoryDbRow,
        r#"
        WITH page AS MATERIALIZED (
            SELECT firing.id
            FROM gate_firings firing
            JOIN events event
              ON event.id = firing.trigger_event_id
             AND event.run_sequence = firing.trigger_run_sequence
            WHERE firing.gate_id = $1
              AND ($2::bigint IS NULL OR firing.trigger_run_sequence < $2)
            ORDER BY firing.trigger_run_sequence DESC
            LIMIT $3
        )
        SELECT
            firing.id AS firing_id,
            firing.gate_id,
            firing.budget_before,
            firing.budget_after,
            firing.fired_at,
            (SELECT COALESCE(jsonb_agg(jsonb_build_object(
                    'run_id', d.target_run_id, 'node_ids', d.node_ids, 'input', d.input,
                    'resolved_at', d.decided_at) ORDER BY d.id), '[]'::jsonb)
                FROM gate_firing_decisions d WHERE d.gate_firing_id = firing.id) AS "decisions!",
            CASE WHEN NOT EXISTS (SELECT FROM gate_firing_open_reviews pending
                                 WHERE pending.gate_firing_id = firing.id)
                 THEN (SELECT greatest(max(d.decided_at), (
                            SELECT max(delivery.updated_at) FROM gate_run_action_deliveries delivery
                            JOIN gate_firing_actions a USING (gate_firing_id, action_index)
                            WHERE delivery.gate_firing_id = firing.id AND a.action IN ('pause','hold')
                        )) FROM gate_firing_decisions d WHERE d.gate_firing_id = firing.id
                        HAVING count(*) > 0)
            END AS "resolved_at?",
            EXISTS (SELECT FROM gate_firing_open_reviews pending
                    WHERE pending.gate_firing_id = firing.id) AS "has_open_reviews!",
            event.id AS event_id,
            event.run_id AS event_run_id,
            event.run_sequence AS event_run_sequence,
            event.execution_attempt_id,
            event.event_type,
            event.event_name,
            event.node_id,
            event.payload AS event_payload,
            event.created_at AS event_created_at,
            COALESCE(
                jsonb_agg(
                    jsonb_build_object(
                        'action_index', action.action_index,
                        'action', action.action,
                        'status', action.status,
                        'result', action.result,
                        'run_results', COALESCE((
                            SELECT jsonb_agg(jsonb_build_object('run_id', delivery.run_id, 'status', delivery.status, 'result', delivery.result) ORDER BY delivery.run_id)
                            FROM gate_run_action_deliveries delivery
                            WHERE delivery.gate_firing_id = action.gate_firing_id AND delivery.action_index = action.action_index
                        ), '[]'::jsonb)
                    )
                    ORDER BY action.action_index
                ) FILTER (WHERE action.gate_firing_id IS NOT NULL),
                '[]'::jsonb
            ) AS "actions!"
        FROM page
        JOIN gate_firings firing ON firing.id = page.id
        JOIN events event
          ON event.id = firing.trigger_event_id
         AND event.run_sequence = firing.trigger_run_sequence
        LEFT JOIN gate_firing_actions action ON action.gate_firing_id = firing.id
        GROUP BY
            firing.id,
            event.id,
            event.run_sequence
        ORDER BY firing.trigger_run_sequence DESC
        "#,
        gate_id,
        before_sequence,
        fetch_limit,
    )
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;

    let has_more = rows.len() > limit as usize;
    let mut firings = rows
        .into_iter()
        .take(limit as usize)
        .map(gate_firing_history_from_db)
        .collect::<Result<Vec<_>, _>>()?;
    let next_before_sequence = has_more
        .then(|| {
            firings
                .last()
                .map(|firing| firing.trigger_event.run_sequence)
        })
        .flatten();
    firings.shrink_to_fit();
    Ok(GateFiringHistoryPage {
        firings,
        has_more,
        next_before_sequence,
    })
}
