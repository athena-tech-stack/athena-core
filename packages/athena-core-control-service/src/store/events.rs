use crate::event_payload_validation::validate_known_event_payload;

use super::*;

mod metric_series;
pub(super) use metric_series::list_metric_series;

pub(super) async fn count_events_by_lab(
    pool: &PgPool,
    lab_ids: &[Uuid],
) -> Result<Vec<EventCountByLabRow>, StoreError> {
    if lab_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"
        SELECT runs.lab_id, COUNT(events.id)::bigint AS "count!"
        FROM events
        JOIN runs ON events.run_id = runs.id
        WHERE runs.lab_id = ANY($1)
        GROUP BY runs.lab_id
        "#,
        lab_ids,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| EventCountByLabRow {
            lab_id: row.lab_id,
            count: row.count,
        })
        .collect())
}

pub(super) async fn count_events_for_run(
    pool: &PgPool,
    run_id: Uuid,
    event_types: &[String],
) -> Result<i64, StoreError> {
    let event_types = normalized_event_type_filters(event_types);
    let event_types_filter = if event_types.is_empty() {
        None
    } else {
        Some(event_types)
    };
    let row = sqlx::query_scalar!(
        r#"
        SELECT COUNT(events.id)::bigint AS "count!"
        FROM runs
        LEFT JOIN events ON events.run_id = runs.id
         AND ($2::text[] IS NULL OR events.event_type = ANY($2))
        WHERE runs.id = $1
        GROUP BY runs.id
        "#,
        run_id,
        event_types_filter.as_deref(),
    )
    .fetch_optional(pool)
    .await?;
    row.ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })
}

pub(super) async fn get_run_event_high_waters(
    pool: &PgPool,
    run_ids: &[Uuid],
) -> Result<Vec<RunEventHighWater>, StoreError> {
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }
    let requested = run_ids.iter().copied().collect::<BTreeSet<_>>();
    let rows = sqlx::query!(
        r#"
        SELECT run_id, available_sequence, retained_from_sequence
        FROM run_event_heads
        WHERE run_id = ANY($1)
        ORDER BY run_id
        "#,
        run_ids,
    )
    .fetch_all(pool)
    .await?;
    let found = rows.iter().map(|row| row.run_id).collect::<BTreeSet<_>>();
    if found != requested {
        let missing = requested
            .difference(&found)
            .next()
            .expect("different run-id sets must have one missing member");
        return Err(StoreError::NotFound {
            entity: "Run",
            id: *missing,
        });
    }
    Ok(rows
        .into_iter()
        .map(|row| RunEventHighWater {
            run_id: row.run_id,
            available_sequence: row.available_sequence,
            retained_from_sequence: row.retained_from_sequence,
        })
        .collect())
}

pub(super) async fn count_events(
    pool: &PgPool,
    filter: EventCountFilter,
) -> Result<i64, StoreError> {
    if filter.run_ids.is_empty() {
        return Ok(0);
    }
    let event_types = normalized_event_type_filters(&filter.event_types);
    let event_types_filter = if event_types.is_empty() {
        None
    } else {
        Some(event_types)
    };
    let event_name = normalized_optional_filter_string(filter.event_name);
    let node_id = normalized_optional_filter_string(filter.node_id);
    let match_node_id = filter.node_id_exact || node_id.is_some();
    let mut run_ids = Vec::with_capacity(filter.run_ids.len());
    let mut snapshot_uppers = Vec::with_capacity(filter.run_ids.len());
    for run_id in filter.run_ids {
        let Some(snapshot_upper) = filter.snapshot_upper.get(&run_id).copied() else {
            return Err(StoreError::Validation(format!(
                "missing snapshot upper bound for run {run_id}"
            )));
        };
        run_ids.push(run_id);
        snapshot_uppers.push(snapshot_upper);
    }
    let count: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(events.id)::bigint AS "count!"
        FROM UNNEST($1::uuid[], $2::bigint[]) AS bounds(run_id, snapshot_upper)
        JOIN events
          ON events.run_id = bounds.run_id
         AND events.run_sequence <= bounds.snapshot_upper
        WHERE ($3::text[] IS NULL OR events.event_type = ANY($3))
          AND ($4::text IS NULL OR events.event_name = $4)
          AND (NOT $5::boolean OR events.node_id IS NOT DISTINCT FROM $6::text)
          AND ($7::double precision IS NULL OR
               CASE WHEN events.event_type = 'metric'
                    THEN (events.payload ->> 'step')::double precision END = $7)
        "#,
        &run_ids,
        &snapshot_uppers,
        event_types_filter.as_deref(),
        event_name,
        match_node_id,
        node_id,
        filter.metric_step,
    )
    .fetch_one(pool)
    .await?;
    Ok(count)
}

pub(super) async fn list_events(
    pool: &PgPool,
    filter: EventQueryFilter,
) -> Result<Vec<EventProjectionRow>, StoreError> {
    if filter.run_ids.is_empty() || filter.limit <= 0 {
        return Ok(Vec::new());
    }
    let event_types = normalized_event_type_filters(&filter.event_types);
    let event_types_filter = if event_types.is_empty() {
        None
    } else {
        Some(event_types)
    };
    let event_name = normalized_optional_filter_string(filter.event_name);
    let node_id = normalized_optional_filter_string(filter.node_id);
    let match_node_id = filter.node_id_exact || node_id.is_some();
    let positions_by_run = filter
        .positions
        .into_iter()
        .map(|position| (position.run_id, position))
        .collect::<BTreeMap<_, _>>();
    let mut run_ids = Vec::with_capacity(filter.run_ids.len());
    let mut positions = Vec::with_capacity(filter.run_ids.len());
    let mut snapshot_uppers = Vec::with_capacity(filter.run_ids.len());
    for run_id in filter.run_ids {
        let Some(position) = positions_by_run.get(&run_id) else {
            return Err(StoreError::Validation(format!(
                "missing cursor position for run {run_id}"
            )));
        };
        run_ids.push(run_id);
        positions.push(position.position);
        snapshot_uppers.push(position.snapshot_upper);
    }

    match filter.direction {
        EventQueryDirection::Forward => {
            let rows = sqlx::query!(
                r#"
                SELECT
                    events.id,
                    events.run_id,
                    events.run_sequence,
                    events.execution_attempt_id,
                    events.event_type,
                    events.event_name,
                    events.node_id,
                    events.payload,
                    events.created_at
                FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                    AS bounds(run_id, position, snapshot_upper)
                JOIN events
                  ON events.run_id = bounds.run_id
                 AND events.run_sequence > bounds.position
                 AND events.run_sequence <= bounds.snapshot_upper
                WHERE ($4::text[] IS NULL OR events.event_type = ANY($4))
                  AND ($5::text IS NULL OR events.event_name = $5)
                  AND (NOT $6::boolean OR events.node_id IS NOT DISTINCT FROM $7::text)
                  AND ($9::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END >= $9)
                  AND ($10::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END <= $10)
                ORDER BY events.id ASC
                LIMIT $8
                "#,
                &run_ids,
                &positions,
                &snapshot_uppers,
                event_types_filter.as_deref(),
                event_name,
                match_node_id,
                node_id,
                filter.limit,
                filter.metric_steps.min,
                filter.metric_steps.max,
            )
            .fetch_all(pool)
            .await?;
            Ok(rows
                .into_iter()
                .map(|row| {
                    event_projection_row_from_tuple((
                        row.id,
                        row.run_id,
                        row.run_sequence,
                        row.execution_attempt_id,
                        row.event_type,
                        row.event_name,
                        row.node_id,
                        row.payload,
                        row.created_at,
                    ))
                })
                .collect())
        }
        EventQueryDirection::Backward => {
            let rows = sqlx::query!(
                r#"
                SELECT
                    events.id,
                    events.run_id,
                    events.run_sequence,
                    events.execution_attempt_id,
                    events.event_type,
                    events.event_name,
                    events.node_id,
                    events.payload,
                    events.created_at
                FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                    AS bounds(run_id, position, snapshot_upper)
                JOIN events
                  ON events.run_id = bounds.run_id
                 AND events.run_sequence < bounds.position
                 AND events.run_sequence <= bounds.snapshot_upper
                WHERE ($4::text[] IS NULL OR events.event_type = ANY($4))
                  AND ($5::text IS NULL OR events.event_name = $5)
                  AND (NOT $6::boolean OR events.node_id IS NOT DISTINCT FROM $7::text)
                  AND ($9::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END >= $9)
                  AND ($10::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END <= $10)
                ORDER BY events.id DESC
                LIMIT $8
                "#,
                &run_ids,
                &positions,
                &snapshot_uppers,
                event_types_filter.as_deref(),
                event_name,
                match_node_id,
                node_id,
                filter.limit,
                filter.metric_steps.min,
                filter.metric_steps.max,
            )
            .fetch_all(pool)
            .await?;
            Ok(rows
                .into_iter()
                .map(|row| {
                    event_projection_row_from_tuple((
                        row.id,
                        row.run_id,
                        row.run_sequence,
                        row.execution_attempt_id,
                        row.event_type,
                        row.event_name,
                        row.node_id,
                        row.payload,
                        row.created_at,
                    ))
                })
                .collect())
        }
    }
}

/// Capture the requested runs' event bounds and assign a stable, post-commit
/// delivery order to that exact retained prefix.
///
/// Event ingestion never takes this global lock. The singleton row only
/// serializes delivery-order projection after event transactions are visible.
/// When work exists, capturing bounds after taking the lock makes capture and
/// assignment one serialized operation across journal-watch connections. The returned
/// vector must also bound the caller's subsequent read.
/// Pending rows are ranked per run and only a contiguous run-sequence prefix
/// is eligible, so an out-of-order commit cannot make a watch vector skip an
/// unseen predecessor.
pub(super) async fn capture_and_seal_run_event_delivery(
    pool: &PgPool,
    run_ids: &[Uuid],
    limit: i64,
) -> Result<RunEventDeliverySealOutcome, StoreError> {
    if run_ids.is_empty() {
        return Ok(RunEventDeliverySealOutcome {
            high_waters: Vec::new(),
            assigned_count: 0,
        });
    }
    let requested = run_ids.iter().copied().collect::<BTreeSet<_>>();
    let run_ids = requested.iter().copied().collect::<Vec<_>>();

    // Idle streams avoid the global delivery lock. This statement captures
    // ordinary read bounds and checks for work against the same snapshot.
    let preflight_rows = sqlx::query!(
        r#"
        WITH requested_heads AS MATERIALIZED (
            SELECT run_id, available_sequence, retained_from_sequence
            FROM run_event_heads
            WHERE run_id = ANY($1)
        )
        SELECT
            requested_heads.run_id,
            requested_heads.available_sequence,
            requested_heads.retained_from_sequence,
            EXISTS (
                SELECT 1
                FROM requested_heads AS bounds
                JOIN events
                  ON events.run_id = bounds.run_id
                 AND events.delivery_sequence IS NULL
                 AND events.run_sequence >= bounds.retained_from_sequence
                 AND events.run_sequence <= bounds.available_sequence
            ) AS "has_pending!"
        FROM requested_heads
        ORDER BY requested_heads.run_id
        "#,
        &run_ids,
    )
    .fetch_all(pool)
    .await?;
    let found = preflight_rows
        .iter()
        .map(|row| row.run_id)
        .collect::<BTreeSet<_>>();
    if found != requested {
        let missing = requested
            .difference(&found)
            .next()
            .expect("different run-id sets must have one missing member");
        return Err(StoreError::NotFound {
            entity: "Run",
            id: *missing,
        });
    }
    let has_pending = preflight_rows.first().is_some_and(|row| row.has_pending);
    if limit <= 0 || !has_pending {
        return Ok(RunEventDeliverySealOutcome {
            high_waters: preflight_rows
                .into_iter()
                .map(|row| RunEventHighWater {
                    run_id: row.run_id,
                    available_sequence: row.available_sequence,
                    retained_from_sequence: row.retained_from_sequence,
                })
                .collect(),
            assigned_count: 0,
        });
    }

    let mut tx = pool.begin().await?;
    let assigned_sequence = sqlx::query_scalar!(
        "SELECT assigned_sequence \
         FROM run_event_delivery_state \
         WHERE singleton = 1 \
         FOR UPDATE"
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("run event delivery state is missing".to_string()))?;
    let rows = sqlx::query!(
        r#"
        SELECT run_id, available_sequence, retained_from_sequence
        FROM run_event_heads
        WHERE run_id = ANY($1)
        ORDER BY run_id
        "#,
        &run_ids,
    )
    .fetch_all(&mut *tx)
    .await?;
    let found = rows.iter().map(|row| row.run_id).collect::<BTreeSet<_>>();
    if found != requested {
        let missing = requested
            .difference(&found)
            .next()
            .expect("different run-id sets must have one missing member");
        return Err(StoreError::NotFound {
            entity: "Run",
            id: *missing,
        });
    }
    let high_waters = rows
        .into_iter()
        .map(|row| RunEventHighWater {
            run_id: row.run_id,
            available_sequence: row.available_sequence,
            retained_from_sequence: row.retained_from_sequence,
        })
        .collect::<Vec<_>>();
    let available_sequences = high_waters
        .iter()
        .map(|high_water| high_water.available_sequence)
        .collect::<Vec<_>>();
    let retained_from_sequences = high_waters
        .iter()
        .map(|high_water| high_water.retained_from_sequence)
        .collect::<Vec<_>>();
    let has_pending = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                AS bounds(run_id, available_sequence, retained_from_sequence)
            JOIN events
              ON events.run_id = bounds.run_id
             AND events.delivery_sequence IS NULL
             AND events.run_sequence >= bounds.retained_from_sequence
             AND events.run_sequence <= bounds.available_sequence
        ) AS "has_pending!"
        "#,
        &run_ids,
        &available_sequences,
        &retained_from_sequences,
    )
    .fetch_one(&mut *tx)
    .await?;
    if !has_pending {
        tx.commit().await?;
        return Ok(RunEventDeliverySealOutcome {
            high_waters,
            assigned_count: 0,
        });
    }

    let assigned_count = sqlx::query_scalar!(
        r#"
        WITH delivery_heads AS MATERIALIZED (
            SELECT
                bounds.run_id,
                bounds.available_sequence,
                GREATEST(
                    bounds.retained_from_sequence - 1,
                    COALESCE(delivered.run_sequence, 0)
                )::bigint AS delivered_through
            FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                AS bounds(run_id, available_sequence, retained_from_sequence)
            LEFT JOIN LATERAL (
                SELECT events.run_sequence
                FROM events
                WHERE events.run_id = bounds.run_id
                  AND events.delivery_sequence IS NOT NULL
                ORDER BY events.run_sequence DESC
                LIMIT 1
            ) AS delivered ON TRUE
        ),
        pending AS MATERIALIZED (
            SELECT
                pending_events.id,
                delivery_heads.run_id,
                pending_events.run_sequence,
                delivery_heads.delivered_through,
                pending_events.pending_offset
            FROM delivery_heads
            JOIN LATERAL (
                SELECT
                    events.id,
                    events.run_sequence,
                    ROW_NUMBER() OVER (
                        ORDER BY events.run_sequence
                    )::bigint AS pending_offset
                FROM events
                WHERE events.run_id = delivery_heads.run_id
                  AND events.delivery_sequence IS NULL
                  AND events.run_sequence > delivery_heads.delivered_through
                  AND events.run_sequence <= delivery_heads.available_sequence
                ORDER BY events.run_sequence
                LIMIT $4
            ) AS pending_events ON TRUE
        ),
        eligible AS MATERIALIZED (
            SELECT id, pending_offset
            FROM pending
            WHERE run_sequence = delivered_through + pending_offset
        ),
        candidates AS MATERIALIZED (
            SELECT
                id,
                ROW_NUMBER() OVER (
                    ORDER BY pending_offset, id
                )::bigint AS assignment_offset
            FROM eligible
            ORDER BY pending_offset, id
            LIMIT $4
        ),
        assigned AS (
            UPDATE events
            SET delivery_sequence = $5 + candidates.assignment_offset
            FROM candidates
            WHERE events.id = candidates.id
            RETURNING events.id
        )
        SELECT COUNT(*)::bigint AS "assigned_count!"
        FROM assigned
        "#,
        &run_ids,
        &available_sequences,
        &retained_from_sequences,
        limit,
        assigned_sequence,
    )
    .fetch_one(&mut *tx)
    .await?;
    if assigned_count > 0 {
        let next_sequence = assigned_sequence
            .checked_add(assigned_count)
            .ok_or_else(|| {
                StoreError::Conflict("run event delivery sequence overflow".to_string())
            })?;
        sqlx::query!(
            "UPDATE run_event_delivery_state \
             SET assigned_sequence = $1 \
             WHERE singleton = 1",
            next_sequence,
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(RunEventDeliverySealOutcome {
        high_waters,
        assigned_count,
    })
}

/// Read only events whose durable multi-Run watch order has been sealed.
///
/// The signed per-run vector remains the cursor. `delivery_sequence` is a
/// stable merge order shared by replicas and subscribers, never resume state.
pub(super) async fn list_delivered_events(
    pool: &PgPool,
    filter: EventQueryFilter,
) -> Result<Vec<DeliveredEventProjectionRow>, StoreError> {
    if filter.run_ids.is_empty() || filter.limit <= 0 {
        return Ok(Vec::new());
    }
    let event_types = normalized_event_type_filters(&filter.event_types);
    let event_types_filter = if event_types.is_empty() {
        None
    } else {
        Some(event_types)
    };
    let event_name = normalized_optional_filter_string(filter.event_name);
    let node_id = normalized_optional_filter_string(filter.node_id);
    let match_node_id = filter.node_id_exact || node_id.is_some();
    let positions_by_run = filter
        .positions
        .into_iter()
        .map(|position| (position.run_id, position))
        .collect::<BTreeMap<_, _>>();
    let mut run_ids = Vec::with_capacity(filter.run_ids.len());
    let mut positions = Vec::with_capacity(filter.run_ids.len());
    let mut snapshot_uppers = Vec::with_capacity(filter.run_ids.len());
    for run_id in filter.run_ids {
        let Some(position) = positions_by_run.get(&run_id) else {
            return Err(StoreError::Validation(format!(
                "missing cursor position for run {run_id}"
            )));
        };
        run_ids.push(run_id);
        positions.push(position.position);
        snapshot_uppers.push(position.snapshot_upper);
    }

    match filter.direction {
        EventQueryDirection::Forward => {
            let rows = sqlx::query!(
                r#"
                SELECT
                    events.delivery_sequence AS "delivery_sequence!",
                    events.id,
                    events.run_id,
                    events.run_sequence,
                    events.execution_attempt_id,
                    events.event_type,
                    events.event_name,
                    events.node_id,
                    events.payload,
                    events.created_at
                FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                    AS bounds(run_id, position, snapshot_upper)
                JOIN events
                  ON events.run_id = bounds.run_id
                 AND events.run_sequence > bounds.position
                 AND events.run_sequence <= bounds.snapshot_upper
                 AND events.delivery_sequence IS NOT NULL
                WHERE ($4::text[] IS NULL OR events.event_type = ANY($4))
                  AND ($5::text IS NULL OR events.event_name = $5)
                  AND (NOT $6::boolean OR events.node_id IS NOT DISTINCT FROM $7::text)
                  AND ($9::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END >= $9)
                  AND ($10::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END <= $10)
                ORDER BY events.delivery_sequence ASC
                LIMIT $8
                "#,
                &run_ids,
                &positions,
                &snapshot_uppers,
                event_types_filter.as_deref(),
                event_name,
                match_node_id,
                node_id,
                filter.limit,
                filter.metric_steps.min,
                filter.metric_steps.max,
            )
            .fetch_all(pool)
            .await?;
            Ok(rows
                .into_iter()
                .map(|row| DeliveredEventProjectionRow {
                    delivery_sequence: row.delivery_sequence,
                    event: event_projection_row_from_tuple((
                        row.id,
                        row.run_id,
                        row.run_sequence,
                        row.execution_attempt_id,
                        row.event_type,
                        row.event_name,
                        row.node_id,
                        row.payload,
                        row.created_at,
                    )),
                })
                .collect())
        }
        EventQueryDirection::Backward => {
            let rows = sqlx::query!(
                r#"
                SELECT
                    events.delivery_sequence AS "delivery_sequence!",
                    events.id,
                    events.run_id,
                    events.run_sequence,
                    events.execution_attempt_id,
                    events.event_type,
                    events.event_name,
                    events.node_id,
                    events.payload,
                    events.created_at
                FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[])
                    AS bounds(run_id, position, snapshot_upper)
                JOIN events
                  ON events.run_id = bounds.run_id
                 AND events.run_sequence < bounds.position
                 AND events.run_sequence <= bounds.snapshot_upper
                 AND events.delivery_sequence IS NOT NULL
                WHERE ($4::text[] IS NULL OR events.event_type = ANY($4))
                  AND ($5::text IS NULL OR events.event_name = $5)
                  AND (NOT $6::boolean OR events.node_id IS NOT DISTINCT FROM $7::text)
                  AND ($9::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END >= $9)
                  AND ($10::double precision IS NULL OR
                       CASE WHEN events.event_type = 'metric'
                            THEN (events.payload ->> 'step')::double precision END <= $10)
                ORDER BY events.delivery_sequence DESC
                LIMIT $8
                "#,
                &run_ids,
                &positions,
                &snapshot_uppers,
                event_types_filter.as_deref(),
                event_name,
                match_node_id,
                node_id,
                filter.limit,
                filter.metric_steps.min,
                filter.metric_steps.max,
            )
            .fetch_all(pool)
            .await?;
            Ok(rows
                .into_iter()
                .map(|row| DeliveredEventProjectionRow {
                    delivery_sequence: row.delivery_sequence,
                    event: event_projection_row_from_tuple((
                        row.id,
                        row.run_id,
                        row.run_sequence,
                        row.execution_attempt_id,
                        row.event_type,
                        row.event_name,
                        row.node_id,
                        row.payload,
                        row.created_at,
                    )),
                })
                .collect())
        }
    }
}

pub(super) async fn get_event(
    pool: &PgPool,
    event_id: i64,
) -> Result<Option<EventProjectionRow>, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT id, run_id, run_sequence, execution_attempt_id,
               event_type, event_name, node_id, payload, created_at
        FROM events
        WHERE id = $1
        "#,
        event_id,
    )
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| {
        event_projection_row_from_tuple((
            row.id,
            row.run_id,
            row.run_sequence,
            row.execution_attempt_id,
            row.event_type,
            row.event_name,
            row.node_id,
            row.payload,
            row.created_at,
        ))
    }))
}

pub(super) async fn latest_progress(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<Vec<LatestProgressProjectionRow>, StoreError> {
    let rows = sqlx::query!(
        r#"
        SELECT events.id,
               events.node_id AS "node_id!",
               COALESCE(events.payload -> 'current', 'null'::jsonb) AS "current!",
               COALESCE(events.payload -> 'total', 'null'::jsonb) AS "total!",
               COALESCE(events.payload -> 'message', 'null'::jsonb) AS "message!",
               events.created_at
        FROM events
        JOIN (
            SELECT node_id, MAX(id) AS max_id
            FROM events
            WHERE run_id = $1
              AND event_type = 'progress'
              AND node_id IS NOT NULL
            GROUP BY node_id
        ) latest ON latest.max_id = events.id
        ORDER BY events.node_id ASC
        "#,
        run_id,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| LatestProgressProjectionRow {
            node_id: row.node_id,
            event_id: i64::from(row.id),
            current: row.current,
            total: row.total,
            message: row.message,
            created_at: row.created_at,
        })
        .collect())
}

pub(super) async fn sample_metric_points(
    pool: &PgPool,
    series: MetricSeriesKey,
    snapshot_upper: i64,
    max_points: i64,
) -> Result<SampledMetricPointsProjection, StoreError> {
    if series.name.trim().is_empty() || snapshot_upper < 0 || max_points < 2 {
        return Err(StoreError::Validation(
            "metric sample requires a name, nonnegative snapshot, and at least two points"
                .to_string(),
        ));
    }
    let rows = sqlx::query!(
        r#"
        WITH ranked AS (
            SELECT id, run_sequence,
                   ROW_NUMBER() OVER (ORDER BY run_sequence)::bigint AS ordinal
            FROM events
            WHERE run_id = $1
              AND event_type = 'metric'
              AND event_name = $2
              AND node_id IS NOT DISTINCT FROM $3::text
              AND run_sequence <= $4
        ), cardinality AS (
            SELECT COUNT(*)::bigint AS source_point_count
            FROM ranked
        ), selected_ordinals AS (
            SELECT DISTINCT CASE
                       WHEN cardinality.source_point_count = 1 THEN 1::bigint
                       ELSE 1 + ROUND(
                           sample_index::numeric * (cardinality.source_point_count - 1)
                           / (LEAST($5::bigint, cardinality.source_point_count) - 1)
                       )::bigint
                   END AS ordinal, cardinality.source_point_count
            FROM cardinality
            CROSS JOIN LATERAL generate_series(
                0::bigint,
                GREATEST(LEAST($5::bigint, cardinality.source_point_count) - 1, 0)
            ) AS sample_index
            WHERE cardinality.source_point_count > 0
        ), selected AS MATERIALIZED (
            SELECT ranked.id, ranked.run_sequence, selected_ordinals.source_point_count
            FROM ranked JOIN selected_ordinals USING (ordinal)
            LIMIT $5
        )
        SELECT event.id,
               event.run_id,
               event.run_sequence,
               event.execution_attempt_id,
               event.node_id,
               event.event_name AS "event_name!",
               COALESCE(event.payload -> 'value', 'null'::jsonb) AS "value!",
               COALESCE(event.payload -> 'step', 'null'::jsonb) AS "step!",
               event.created_at,
               selected.source_point_count AS "source_point_count!"
        FROM selected
        JOIN events event ON event.id = selected.id
        ORDER BY event.run_sequence
        "#,
        series.run_id,
        series.name,
        series.node_id,
        snapshot_upper,
        max_points,
    )
    .fetch_all(pool)
    .await?;
    let source_point_count = rows.first().map(|row| row.source_point_count).unwrap_or(0);
    let points = rows
        .into_iter()
        .map(|row| MetricPointProjectionRow {
            event_id: row.id,
            run_id: row.run_id,
            run_sequence: row.run_sequence,
            execution_attempt_id: row.execution_attempt_id,
            node_id: row.node_id,
            metric_name: row.event_name,
            value: row.value,
            step: row.step,
            created_at: row.created_at,
        })
        .collect();
    Ok(SampledMetricPointsProjection {
        source_point_count,
        points,
    })
}

pub(super) async fn append_event(
    pool: &PgPool,
    request_id: &str,
    mut event: EventAppend,
) -> Result<EventAppendOutcome, StoreError> {
    validate_known_event_payload(&event.event_type, &event.payload)
        .map_err(StoreError::Validation)?;
    if matches!(event.event_type.as_str(), "metric" | "attempt_status")
        && event.execution_attempt_id.is_none()
    {
        return Err(StoreError::Validation(format!(
            "{} events require execution_attempt_id",
            event.event_type
        )));
    }
    let command_scope = format!("run:{}", event.run_id);
    let mut tx = pool.begin().await?;
    let locked_run = sqlx::query_scalar!(
        "SELECT status FROM runs WHERE id = $1 FOR KEY SHARE",
        event.run_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(locked_run) = locked_run else {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: event.run_id,
        });
    };
    let run_status = parse_run_status(&locked_run).ok_or_else(|| {
        StoreError::Conflict(format!(
            "run {} has invalid status {}",
            event.run_id, locked_run,
        ))
    })?;
    if let Some(execution_attempt_id) = event.execution_attempt_id {
        let canonical_node_id = sqlx::query_scalar!(
            r#"
            SELECT node_id
            FROM execution_attempts
            WHERE id = $1 AND run_id = $2
            FOR KEY SHARE
            "#,
            execution_attempt_id,
            event.run_id,
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some(canonical_node_id) = canonical_node_id else {
            return Err(StoreError::Validation(format!(
                "execution attempt {execution_attempt_id} does not belong to run {}",
                event.run_id
            )));
        };
        if event
            .node_id
            .as_deref()
            .is_some_and(|node_id| node_id != canonical_node_id)
        {
            return Err(StoreError::Validation(format!(
                "event node_id does not match execution attempt {execution_attempt_id}"
            )));
        }
        event.node_id = Some(canonical_node_id);
    }

    let replay = idempotent_append_event_replay(&mut tx, request_id, &command_scope).await?;
    if let Some(row) = replay {
        if row.run_id != event.run_id
            || row.execution_attempt_id != event.execution_attempt_id
            || row.event_type != event.event_type
            || row.event_name != event.event_name
            || row.node_id != event.node_id
            || row.payload != event.payload
        {
            return Err(StoreError::Conflict(
                "Event request_id was already used for a different event".to_string(),
            ));
        }
        tx.commit().await?;
        return Ok(EventAppendOutcome {
            event: row,
            idempotent_replay: true,
        });
    }
    if run_status.is_terminal() {
        return Err(StoreError::Conflict(format!(
            "cannot append events to terminal run {}",
            event.run_id
        )));
    }

    let event_id = match event.execution_attempt_id {
        Some(execution_attempt_id) => {
            insert_attempt_event_tx(
                &mut tx,
                event.run_id,
                execution_attempt_id,
                &event.event_type,
                event.event_name.as_deref(),
                event.node_id.as_deref(),
                event.payload.clone(),
            )
            .await?
        }
        None => {
            insert_event_tx(
                &mut tx,
                event.run_id,
                &event.event_type,
                event.event_name.as_deref(),
                event.node_id.as_deref(),
                event.payload.clone(),
            )
            .await?
        }
    };
    record_append_event_idempotency(&mut tx, request_id, &command_scope, event.run_id, event_id)
        .await?;
    let event = get_event_row_tx(&mut tx, event_id).await?;
    tx.commit().await?;
    Ok(EventAppendOutcome {
        event,
        idempotent_replay: false,
    })
}

pub(super) async fn append_action_event(
    pool: &PgPool,
    event: ActionEventAppend,
) -> Result<ActionEventAppendOutcome, StoreError> {
    validate_known_event_payload(&event.event_type, &event.payload)
        .map_err(StoreError::Validation)?;

    let identity = ExternalCommandIdentity::new(
        &event.request_id,
        "append_action_event",
        format!(
            "attempt:{}",
            event.action_match.identity.execution_attempt_id
        ),
        ExternalCommandPrincipal::action(&event.action_match.identity),
        serde_json::json!({
            "execution_attempt_id": event.action_match.identity.execution_attempt_id,
            "event_type": event.event_type,
            "event_name": event.event_name,
            "payload": event.payload,
        }),
    )?;

    let mut tx = pool.begin().await?;
    if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
        let event_id = decode_receipt(&receipt.result)?;
        let replayed_event = get_event_row_tx(&mut tx, event_id).await?;
        let node_id = replayed_event.node_id.clone().ok_or_else(|| {
            StoreError::Conflict("action event receipt has no canonical node".to_string())
        })?;
        let run_id = receipt.run_id.ok_or_else(|| {
            StoreError::Conflict("action event receipt has no Run identity".to_string())
        })?;
        tx.commit().await?;
        return Ok(ActionEventAppendOutcome {
            request_id: event.request_id,
            run_id,
            node_id,
            event: replayed_event,
            idempotent_replay: true,
        });
    }
    let Some(attempt) =
        action_fence::lock_current_action_attempt_tx(&mut tx, &event.action_match).await?
    else {
        return Err(StoreError::Forbidden(
            "Action attempt capability is no longer current".to_string(),
        ));
    };
    let run_id = attempt.run_id;
    let node_id = attempt.node_id.clone();
    let locked_run_id =
        sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR KEY SHARE", run_id,)
            .fetch_optional(&mut *tx)
            .await?;
    if locked_run_id.is_none() {
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    }

    let replay = external_command_replay_tx(&mut tx, &identity).await?;

    if let Some(receipt) = replay {
        let event_id = decode_receipt(&receipt.result)?;
        let replayed_event = get_event_row_tx(&mut tx, event_id).await?;
        tx.commit().await?;
        return Ok(ActionEventAppendOutcome {
            request_id: event.request_id,
            run_id,
            node_id,
            event: replayed_event,
            idempotent_replay: true,
        });
    }

    let event_id = insert_attempt_event_tx(
        &mut tx,
        run_id,
        attempt.execution_attempt_id,
        &event.event_type,
        event.event_name.as_deref(),
        Some(&node_id),
        event.payload.clone(),
    )
    .await?;
    record_external_command_receipt_tx(
        &mut tx,
        &identity,
        Some(run_id),
        encode_receipt(&event_id)?,
    )
    .await?;
    let persisted_event = get_event_row_tx(&mut tx, event_id).await?;
    tx.commit().await?;
    Ok(ActionEventAppendOutcome {
        request_id: event.request_id,
        run_id,
        node_id,
        event: persisted_event,
        idempotent_replay: false,
    })
}
