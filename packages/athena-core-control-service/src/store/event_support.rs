use super::*;
use crate::event_payload_validation::validate_known_event_payload;

pub(crate) fn first_cause_event_id(payload: &serde_json::Value) -> Option<Uuid> {
    payload
        .get("_routing")
        .and_then(|routing| routing.get("cause_event_ids"))
        .and_then(serde_json::Value::as_array)
        .and_then(|ids| ids.iter().find_map(uuid_from_json_value))
}

pub(crate) async fn insert_event_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    event_type: &str,
    event_name: Option<&str>,
    node_id: Option<&str>,
    payload: serde_json::Value,
) -> Result<i64, StoreError> {
    let mut rows = append_run_events_tx(
        tx,
        run_id,
        vec![NewRunEvent {
            execution_attempt_id: None,
            event_type: event_type.to_string(),
            event_name: event_name.map(ToOwned::to_owned),
            node_id: node_id.map(ToOwned::to_owned),
            payload,
        }],
    )
    .await?;
    Ok(rows
        .pop()
        .expect("one appended event must produce one projection")
        .id)
}

pub(crate) async fn insert_attempt_event_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    execution_attempt_id: Uuid,
    event_type: &str,
    event_name: Option<&str>,
    node_id: Option<&str>,
    payload: serde_json::Value,
) -> Result<i64, StoreError> {
    let mut rows = append_run_events_tx(
        tx,
        run_id,
        vec![NewRunEvent {
            execution_attempt_id: Some(execution_attempt_id),
            event_type: event_type.to_string(),
            event_name: event_name.map(ToOwned::to_owned),
            node_id: node_id.map(ToOwned::to_owned),
            payload,
        }],
    )
    .await?;
    Ok(rows
        .pop()
        .expect("one appended event must produce one projection")
        .id)
}

/// Append one atomic, contiguous segment to a run's event journal.
///
/// The event-head row is the sole allocator for per-run sequence numbers. Its
/// row lock serializes writers for one run without coupling unrelated
/// runs. A transaction rollback restores both the allocation and every event,
/// so run sequences never acquire committed holes.
pub(crate) async fn append_run_events_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    events: Vec<NewRunEvent>,
) -> Result<Vec<EventProjectionRow>, StoreError> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    for event in &events {
        if event.event_type == "metric" {
            athena_core_control::run_events::validate_metric_name(
                event.event_name.as_deref().unwrap_or_default(),
            )
            .map_err(StoreError::Validation)?;
        }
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
    }
    let event_count = i64::try_from(events.len())
        .map_err(|_| StoreError::Validation("event batch is too large".to_string()))?;
    let available_sequence = sqlx::query_scalar!(
        r#"
        UPDATE run_event_heads
        SET available_sequence = available_sequence + $2,
            policy_pending = TRUE,
            updated_at = NOW()
        WHERE run_id = $1
        RETURNING available_sequence
        "#,
        run_id,
        event_count,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    let first_sequence = available_sequence - event_count + 1;
    let mut persisted = Vec::with_capacity(events.len());
    for (offset, event) in events.into_iter().enumerate() {
        let run_sequence = first_sequence
            + i64::try_from(offset)
                .map_err(|_| StoreError::Validation("event batch is too large".to_string()))?;
        let row = sqlx::query!(
            r#"
            INSERT INTO events (
                run_id,
                run_sequence,
                execution_attempt_id,
                event_type,
                event_name,
                node_id,
                payload
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING
                id,
                run_id,
                run_sequence,
                execution_attempt_id,
                event_type,
                event_name,
                node_id,
                payload,
                created_at
            "#,
            run_id,
            run_sequence,
            event.execution_attempt_id,
            event.event_type,
            event.event_name,
            event.node_id,
            event.payload,
        )
        .fetch_one(&mut **tx)
        .await?;
        persisted.push(event_projection_row_from_tuple((
            row.id,
            row.run_id,
            row.run_sequence,
            row.execution_attempt_id,
            row.event_type,
            row.event_name,
            row.node_id,
            row.payload,
            row.created_at,
        )));
    }
    Ok(persisted)
}

/// Execution admission captured while the consumer, Run, and producer are locked.
/// Exact command replay may return before admission; new work must require the
/// journal to be caught up while retaining the same transaction.
#[must_use]
pub(crate) struct RunExecutionBarrier {
    applied_sequence: i64,
    available_sequence: i64,
    run_status: String,
    held_nodes: Option<serde_json::Value>,
}

impl RunExecutionBarrier {
    pub(crate) fn is_caught_up(&self) -> bool {
        self.applied_sequence == self.available_sequence
    }

    pub(crate) fn require_caught_up(&self) -> Result<(), StoreError> {
        if !self.is_caught_up() {
            return Err(StoreError::coded_conflict(
                StoreConflictKind::RunPolicyEvaluationPending,
            ));
        }
        Ok(())
    }

    /// Worker execution and local output reuse share the same admission rule.
    /// Completion callbacks for work already admitted do not use this check.
    pub(crate) fn require_attempt_admitted(&self, node_id: &str) -> Result<(), StoreError> {
        self.require_caught_up()?;
        let status = parse_run_status(&self.run_status).ok_or_else(|| {
            StoreError::Internal(format!("invalid run status {}", self.run_status))
        })?;
        if status != RunStatus::Running {
            return Err(StoreError::coded_conflict(StoreConflictKind::RunNotRunning));
        }
        match &self.held_nodes {
            Some(serde_json::Value::Object(held)) if held.contains_key(node_id) => {
                Err(StoreError::coded_conflict(StoreConflictKind::NodeHeld))
            }
            Some(serde_json::Value::Object(_)) | Some(serde_json::Value::Null) | None => Ok(()),
            Some(_) => Err(StoreError::Internal("invalid held_nodes state".into())),
        }
    }
}

/// Lock the policy consumer, run lifecycle, and event producer head—in that
/// order—and capture the journal progress for admission. The run lock keeps
/// event ingress and successful advancement in one order (`run -> head`) while
/// the leading consumer lock serializes evaluators and policy mutations.
pub(crate) async fn lock_run_execution_barrier_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<RunExecutionBarrier, StoreError> {
    let applied_sequence = sqlx::query_scalar!(
        "SELECT applied_sequence FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(format!(
            "run {run_id} is missing its policy evaluation state"
        ))
    })?;
    let run = sqlx::query!(
        "SELECT status, held_nodes FROM runs WHERE id = $1 FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    let available_sequence = sqlx::query_scalar!(
        "SELECT available_sequence FROM run_event_heads WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(format!("run {run_id} is missing its event journal head"))
    })?;
    Ok(RunExecutionBarrier {
        applied_sequence,
        available_sequence,
        run_status: run.status,
        held_nodes: run.held_nodes,
    })
}

pub(crate) async fn get_event_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    event_id: i64,
) -> Result<EventProjectionRow, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT
            id,
            run_id,
            run_sequence,
            execution_attempt_id,
            event_type,
            event_name,
            node_id,
            payload,
            created_at
        FROM events
        WHERE id = $1
        "#,
        event_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::Conflict(format!(
            "event {event_id} was not found"
        )));
    };
    Ok(event_projection_row_from_tuple((
        row.id,
        row.run_id,
        row.run_sequence,
        row.execution_attempt_id,
        row.event_type,
        row.event_name,
        row.node_id,
        row.payload,
        row.created_at,
    )))
}

pub(crate) async fn idempotent_append_event_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
) -> Result<Option<EventProjectionRow>, StoreError> {
    let result: Option<serde_json::Value> = sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'append_event'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(raw_event_id) = result else {
        return Ok(None);
    };
    let event_id = decode_receipt(&raw_event_id)?;
    Ok(Some(get_event_row_tx(tx, event_id).await?))
}

pub(crate) async fn record_append_event_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    run_id: Uuid,
    event_id: i64,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'append_event', $2, $3, $4, NOW())
        "#,
        request_id,
        command_scope,
        run_id,
        encode_receipt(&event_id)?,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) fn run_status_event_payload(
    status: RunStatus,
    message: &str,
    held_nodes: Option<serde_json::Value>,
    pause_gate: Option<serde_json::Value>,
) -> serde_json::Value {
    let projection = project_run_status(
        status,
        json_has_content(held_nodes.as_ref()),
        json_has_content(pause_gate.as_ref()),
        &[],
    );
    let projected_held_nodes = if projection.has_held_nodes {
        held_nodes
    } else {
        None
    };
    let projected_pause_gate = if projection.has_pause_gate {
        pause_gate
    } else {
        None
    };
    let lifecycle = projection.lifecycle;

    serde_json::json!({
        "status": run_status_wire(status),
        "message": message,
        "is_terminal": projection.is_terminal,
        "held_nodes": projected_held_nodes,
        "pause_gate": projected_pause_gate,
        "lifecycle": {
            "display_status": display_status_wire(lifecycle.display_status),
            "display_label": lifecycle.display_label,
            "display_tone": display_tone_wire(lifecycle.display_tone),
            "capabilities": {
                "can_start": lifecycle.capabilities.can_start,
                "can_pause": lifecycle.capabilities.can_pause,
                "can_resume": lifecycle.capabilities.can_resume,
                "can_kill": lifecycle.capabilities.can_kill,
            },
            "blocked_reason": lifecycle.blocked_reason,
        },
    })
}

pub(crate) fn attempt_status_event_payload(
    status: AttemptStatus,
    error_message: Option<&str>,
    resolution: Option<&str>,
    effective_cache_key: Option<&str>,
    outputs: &[athena_core_control::run_events::AttemptOutputEventPayload],
) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "status".to_string(),
        serde_json::Value::String(attempt_status_wire(status).to_string()),
    );
    payload.insert(
        "message".to_string(),
        error_message
            .map(|value| serde_json::Value::String(value.to_string()))
            .unwrap_or(serde_json::Value::Null),
    );
    // The public Run-event field is output provenance, not the attempt's
    // broader control-resolution vocabulary (`skipped`, `dep_failed`). Those
    // control resolutions remain on the canonical attempt projection.
    if let Some(resolution @ ("executed" | "cached" | "seeded")) = resolution {
        payload.insert(
            "resolution".to_string(),
            serde_json::Value::String(resolution.to_string()),
        );
    }
    if let Some(effective_cache_key) = effective_cache_key {
        payload.insert(
            "effective_cache_key".to_string(),
            serde_json::Value::String(effective_cache_key.to_string()),
        );
    }
    payload.insert(
        "outputs".to_string(),
        serde_json::to_value(outputs).expect("attempt outputs serialize"),
    );
    serde_json::Value::Object(payload)
}

pub(crate) fn attempt_output_event(
    output: &ExecutionOutputProjectionRow,
) -> Result<athena_core_control::run_events::AttemptOutputEventPayload, StoreError> {
    let value_kind = match &output.value {
        athena_core_control::logical_value::LogicalValue::ArtifactRef(_) => {
            athena_core_control::run_events::DurableOutputKind::ArtifactRef
        }
        _ => athena_core_control::run_events::DurableOutputKind::Data,
    };
    Ok(athena_core_control::run_events::AttemptOutputEventPayload {
        output_name: output.output_name.clone(),
        execution_output_id: output.execution_output_id,
        value_kind,
    })
}

pub(crate) async fn create_placement_queue_depth_event(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    compute_pool_id: Uuid,
    node_environment: Option<&serde_json::Value>,
    placement_backends: &[ExecutionBackend],
    enqueued_at: DateTime<Utc>,
    queue_expires_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    let depth = sqlx::query!(
        r#"
        WITH dimensions AS MATERIALIZED (
            SELECT * FROM placement_queue_dimensions($2::jsonb, $3::jsonb)
        ), counts AS MATERIALIZED (
            SELECT resource_class, backend_mask, depth
            FROM placement_queue_counts WHERE compute_pool_id = $1
        ), backend_depths AS (
            SELECT backend, COALESCE(sum(counts.depth), 0)::bigint AS depth
            FROM dimensions
            CROSS JOIN LATERAL unnest(dimensions.backends) AS backends(backend)
            CROSS JOIN LATERAL placement_queue_dimensions(NULL, jsonb_build_array(backend)) bucket
            LEFT JOIN counts ON counts.resource_class = dimensions.resource_class
                            AND counts.backend_mask & bucket.backend_mask <> 0
            GROUP BY backend
        )
        SELECT dimensions.resource_class AS "resource_class!",
               dimensions.backends AS "backends!",
               (SELECT COALESCE(sum(depth), 0)::bigint FROM counts) AS "pool_depth!",
               (SELECT COALESCE(sum(depth), 0)::bigint FROM counts
                WHERE resource_class = dimensions.resource_class) AS "queue_depth!",
               (SELECT COALESCE(jsonb_object_agg(backend, depth), '{}'::jsonb)
                FROM backend_depths) AS "depth_by_backend!"
        FROM dimensions
        "#,
        compute_pool_id,
        node_environment,
        execution_backend_array_json(placement_backends.to_vec()),
    )
    .fetch_one(&mut **tx)
    .await?;

    insert_event_tx(
        tx,
        run_id,
        "placement_queue_depth",
        Some("placement_queue_depth"),
        Some(node_id),
        serde_json::json!({
            "compute_pool_id": compute_pool_id.to_string(),
            "attempt_id": execution_attempt_id.to_string(),
            "node_id": node_id,
            "resource_class": depth.resource_class,
            "backends": depth.backends,
            "queue_depth": depth.queue_depth,
            "pool_depth": depth.pool_depth,
            "depth_by_backend": depth.depth_by_backend,
            "enqueued_at": enqueued_at,
            "queue_expires_at": queue_expires_at,
        }),
    )
    .await?;
    Ok(())
}

pub(crate) fn string_array_from_json(value: Option<&serde_json::Value>) -> Vec<String> {
    let Some(serde_json::Value::Array(values)) = value else {
        return Vec::new();
    };
    values
        .iter()
        .filter_map(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

pub(crate) fn json_has_content(value: Option<&serde_json::Value>) -> bool {
    match value {
        Some(serde_json::Value::Null) | None => false,
        Some(serde_json::Value::Object(map)) => !map.is_empty(),
        Some(serde_json::Value::Array(items)) => !items.is_empty(),
        Some(_) => true,
    }
}

pub(crate) fn normalized_event_type_filters(event_types: &[String]) -> Vec<String> {
    normalized_filter_strings(event_types)
}

pub(crate) fn normalized_filter_strings(values: &[String]) -> Vec<String> {
    values
        .iter()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

pub(crate) fn normalized_optional_filter_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub(crate) fn event_projection_row_from_tuple(
    row: (
        i64,
        Uuid,
        i64,
        Option<Uuid>,
        String,
        Option<String>,
        Option<String>,
        serde_json::Value,
        DateTime<Utc>,
    ),
) -> EventProjectionRow {
    let (
        id,
        run_id,
        run_sequence,
        execution_attempt_id,
        event_type,
        event_name,
        node_id,
        payload,
        created_at,
    ) = row;
    EventProjectionRow {
        id,
        run_id,
        run_sequence,
        execution_attempt_id,
        event_type,
        event_name,
        node_id,
        payload,
        created_at,
    }
}
