use super::*;

pub(super) async fn apply_attempt_expansion(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    expansion: AttemptExpansionApply,
) -> Result<AttemptExpansionOutcome, StoreError> {
    apply_expansion(pool, authority, request_id, expansion, None).await
}

pub(super) async fn apply_map_expansion_batch(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    expansion: AttemptExpansionApply,
    batch: MapExpansionBatch,
) -> Result<AttemptExpansionOutcome, StoreError> {
    apply_expansion(pool, authority, request_id, expansion, Some(batch)).await
}

async fn apply_expansion(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    expansion: AttemptExpansionApply,
    map_batch: Option<MapExpansionBatch>,
) -> Result<AttemptExpansionOutcome, StoreError> {
    if expansion.running_message.trim().is_empty() {
        return Err(StoreError::Validation(
            "attempt expansion running_message is required".to_string(),
        ));
    }

    let AttemptExpansionApply {
        run_id,
        execution_attempt_id,
        child_attempts,
        expansion_state,
        effective_cache_key,
        running_message,
        admission,
    } = expansion;
    let command_scope = attempt_id_command_scope("apply_expansion", execution_attempt_id);
    let requested_node_ids = child_attempts
        .iter()
        .map(|spec| spec.node_id.clone())
        .collect::<Vec<_>>();
    let unique_node_ids = requested_node_ids.iter().collect::<BTreeSet<_>>();
    if unique_node_ids.len() != requested_node_ids.len() {
        return Err(StoreError::Validation(
            "attempt expansion child node ids must be unique".to_string(),
        ));
    }
    let state_child_ids = if let Some(batch) = &map_batch {
        validate_map_batch(&expansion_state, batch)?;
        batch
            .items
            .iter()
            .flat_map(|item| item.child_node_ids.iter().cloned())
            .collect::<Vec<_>>()
    } else {
        if matches!(expansion_state, AttemptExpansionState::Map { .. }) {
            return Err(StoreError::Validation(
                "Map expansion requires an ordered item batch".into(),
            ));
        }
        expansion_state.child_node_ids().to_vec()
    };
    if state_child_ids != requested_node_ids {
        return Err(StoreError::Validation(
            "attempt expansion state child_node_ids must exactly match the inserted child attempts"
                .to_string(),
        ));
    }
    let map_inputs = map_batch.as_ref().map(|batch| {
        BTreeMap::from([("__collection__".to_string(), batch.collection_input.clone())])
    });
    if let Some(batch) = &map_batch {
        batch
            .collection_input
            .validate("Map collection")
            .map_err(StoreError::Validation)?;
    }
    let stored_map_inputs = map_inputs
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let mut expansion_state_bytes = serde_json::to_vec(&expansion_state)
        .map_err(|error| {
            StoreError::Validation(format!("could not serialize expansion state: {error}"))
        })?
        .len();
    if let Some(inputs) = &stored_map_inputs {
        expansion_state_bytes += serde_json::to_vec(inputs)
            .map_err(|error| StoreError::Validation(error.to_string()))?
            .len();
    }
    if let Some(batch) = &map_batch {
        expansion_state_bytes += serde_json::to_vec(&batch.items)
            .map_err(|error| StoreError::Validation(error.to_string()))?
            .len();
    }
    if expansion_state_bytes > admission.max_state_bytes {
        return Err(StoreError::Validation(format!(
            "Expansion state is {expansion_state_bytes} bytes, exceeding ATHENA_EXPANSION_MAX_STATE_BYTES ({})",
            admission.max_state_bytes
        )));
    }

    let mut tx = authority.begin_for_run(pool, run_id).await?;
    // Every generation uses the same Run -> parent order as cancellation.
    let run = sqlx::query!(
        "SELECT status, lab_id FROM runs WHERE id = $1 FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    if idempotent_attempt_command_replay(
        &mut tx,
        request_id,
        "apply_attempt_expansion",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    .is_some()
    {
        let attempt = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
        let child_attempts =
            list_initial_attempts_by_node_ids_tx(&mut tx, run_id, &requested_node_ids).await?;
        tx.commit().await?;
        return Ok(AttemptExpansionOutcome {
            attempt,
            child_attempts,
            idempotent_replay: true,
        });
    }

    if !matches!(run.status.as_str(), "running" | "created") {
        return Err(StoreError::Conflict(format!(
            "Run {run_id} no longer admits expansion"
        )));
    }
    let first_map_batch = map_batch.as_ref().is_some_and(|batch| {
        batch.expected_next_index == 0 && batch.expected_source_byte_offset == 0
    });
    if first_map_batch {
        // Pin admission keeps the existing Run -> team storage -> source order.
        super::run_locking::lock_run_storage_tx(&mut tx, run_id).await?;
    }
    let parent = sqlx::query!(
        r#"
        SELECT run_id, node_id, status, expansion_state, node_inputs, runtime_call_id
        FROM execution_attempts
        WHERE id = $1
        FOR UPDATE
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(parent) = parent else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let parent_run_id = parent.run_id;
    let parent_node_id = parent.node_id;
    let parent_status = parent.status;
    if let Some(existing) =
        decode_attempt_expansion_state(execution_attempt_id, parent.expansion_state.as_ref())?
    {
        if let Some(batch) = &map_batch {
            if parent.node_inputs != stored_map_inputs {
                return Err(StoreError::Conflict(
                    "Map collection identity changed".into(),
                ));
            }
            if !matches!(&existing, AttemptExpansionState::Map { next_index, source_byte_offset, .. }
                if *next_index == batch.expected_next_index && *source_byte_offset == batch.expected_source_byte_offset)
            {
                return Err(StoreError::Conflict("Map generation cursor changed".into()));
            }
        }
        if !existing.permits_successor(&expansion_state) {
            return Err(StoreError::Conflict(format!(
                "attempt {execution_attempt_id} already has a committed expansion"
            )));
        }
    } else if map_batch.as_ref().is_some_and(|batch| {
        batch.expected_next_index != 0 || batch.expected_source_byte_offset != 0
    }) || !expansion_state.is_valid_initial()
    {
        return Err(StoreError::Conflict(format!(
            "attempt {execution_attempt_id} loop expansion must begin at iteration 0"
        )));
    }
    if parent_run_id != run_id {
        return Err(StoreError::Conflict(format!(
            "attempt {execution_attempt_id} does not belong to run {run_id}"
        )));
    }
    let current_status = parse_attempt_status(&parent_status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {}",
            parent_status
        ))
    })?;
    athena_core_control::transition_attempt_status(current_status, AttemptStatus::Running)
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    for spec in &child_attempts {
        if spec.parent_attempt_id != Some(execution_attempt_id)
            || spec.parent_node_id.as_deref() != Some(parent_node_id.as_str())
        {
            return Err(StoreError::Conflict(format!(
                "child attempt {} does not belong to expansion parent {}",
                spec.node_id, parent_node_id
            )));
        }
    }
    let execution_plan_id = execution_plan_id_for_attempt_create_tx(&mut tx, run_id).await?;

    if first_map_batch {
        let inputs = map_inputs.as_ref().expect("map inputs");
        let mut sources = BTreeMap::new();
        inputs["__collection__"]
            .collect_execution_output_references("/__collection__", &mut sources);
        execution_inputs::consume_prepared_uploads_tx(
            &mut tx,
            run.lab_id,
            execution_attempt_id,
            inputs,
            &BTreeMap::new(),
            &sources,
        )
        .await?;
    }

    let mut existing_node_ids: Vec<String> = if requested_node_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_scalar!(
            r#"
            SELECT node_id
            FROM execution_attempts
            WHERE run_id = $1
              AND node_id = ANY($2)
            LIMIT 1
            "#,
            run_id,
            &requested_node_ids,
        )
        .fetch_all(&mut *tx)
        .await?
    };
    if !existing_node_ids.is_empty() {
        existing_node_ids.sort();
        return Err(StoreError::Conflict(format!(
            "attempt expansion child node ids already exist in run {run_id}: {}",
            existing_node_ids.join(", ")
        )));
    }
    for spec in &child_attempts {
        if !spec.status.is_pre_execution() {
            return Err(StoreError::Conflict(format!(
                "child attempt {} must use a pre-execution status",
                spec.node_id
            )));
        }
    }
    insert_attempts_tx(
        &mut tx,
        execution_plan_id,
        run_id,
        child_attempts,
        parent.runtime_call_id,
    )
    .await?;

    if let Some(batch) = &map_batch {
        for items in batch.items.chunks(ATTEMPT_INSERT_BATCH_SIZE) {
            let rows = items
                .iter()
                .map(|item| {
                    Ok(MapItemInsert {
                        item_index: i64::try_from(item.index).map_err(|_| {
                            StoreError::Validation("Map item index is out of range".into())
                        })?,
                        child_node_ids: &item.child_node_ids,
                        outputs: &item.outputs,
                    })
                })
                .collect::<Result<Vec<_>, StoreError>>()?;
            let rows = serde_json::to_value(rows)
                .map_err(|error| StoreError::Validation(error.to_string()))?;
            sqlx::query!(
                r#"
                INSERT INTO execution_map_items
                    (parent_attempt_id, item_index, child_node_ids, outputs)
                SELECT $1, item_index, child_node_ids, outputs
                FROM jsonb_to_recordset($2::jsonb)
                    AS items(item_index bigint, child_node_ids text[], outputs jsonb)
                ORDER BY item_index
                "#,
                execution_attempt_id,
                rows,
            )
            .execute(&mut *tx)
            .await?;
        }
    }

    let expansion_state = expansion_state.into_value();
    let now = Utc::now();
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'running',
            started_at = COALESCE(started_at, $2),
            error_message = $3,
            effective_cache_key = COALESCE($4, effective_cache_key),
            expansion_state = $5,
            pending_expansion = NULL,
            last_observed_at = $2,
            node_inputs = COALESCE($6::jsonb, node_inputs)
        WHERE id = $1
        "#,
        execution_attempt_id,
        now,
        &running_message,
        effective_cache_key.as_deref(),
        &expansion_state,
        stored_map_inputs,
    )
    .execute(&mut *tx)
    .await?;
    let event_name = format!("node/{parent_node_id}");
    insert_attempt_event_tx(
        &mut tx,
        run_id,
        execution_attempt_id,
        "attempt_status",
        Some(&event_name),
        Some(&parent_node_id),
        attempt_status_event_payload(
            AttemptStatus::Running,
            Some(&running_message),
            None,
            effective_cache_key.as_deref(),
            &[],
        ),
    )
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "apply_attempt_expansion",
        &command_scope,
        run_id,
        AttemptStatus::Running,
        now,
    )
    .await?;
    let attempt = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
    let child_attempts =
        list_initial_attempts_by_node_ids_tx(&mut tx, run_id, &requested_node_ids).await?;
    tx.commit().await?;
    Ok(AttemptExpansionOutcome {
        attempt,
        child_attempts,
        idempotent_replay: false,
    })
}

pub(crate) async fn execution_plan_id_for_attempt_create_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Uuid, StoreError> {
    let execution_plan_id = sqlx::query_scalar!(
        r#"
        SELECT plan.id
        FROM runs
        JOIN compiled_execution_plans plan ON plan.run_id = runs.id
        WHERE runs.id = $1
        FOR UPDATE OF runs, plan
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    execution_plan_id.ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })
}

// Bound each SQL parameter without changing the enclosing command transaction.
const ATTEMPT_INSERT_BATCH_SIZE: usize = 128;

#[derive(serde::Serialize)]
struct MapItemInsert<'a> {
    item_index: i64,
    child_node_ids: &'a [String],
    #[serde(
        serialize_with = "athena_core_control::workflow_model::executable::stored_expressions::serialize"
    )]
    outputs: &'a athena_core_control::workflow_model::executable::ExpressionBindings,
}

#[derive(serde::Serialize)]
struct AttemptInsert {
    id: Uuid,
    node_id: String,
    parent_node_id: Option<String>,
    parent_attempt_id: Option<Uuid>,
    status: &'static str,
    resolution: String,
    materialized_node: serde_json::Value,
    placement_backends: Option<serde_json::Value>,
    queue_timeout_s: Option<i32>,
    priority: Option<i32>,
    system_retry_limit: Option<i32>,
    block_retry_limit: Option<i32>,
    max_execution_s: Option<i32>,
    runner_reconnect_grace_s: Option<i32>,
    unschedulable_timeout_s: Option<i32>,
}

/// Callers validate the shared parent under its lock, or validate a root ledger.
/// An expansion inherits the locked parent's runtime call exactly once.
pub(super) async fn insert_attempts_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_plan_id: Uuid,
    run_id: Uuid,
    specs: Vec<InitialAttemptSpec>,
    runtime_call_id: Option<Uuid>,
) -> Result<(), StoreError> {
    let mut specs = specs.into_iter();
    loop {
        let rows = specs
            .by_ref()
            .take(ATTEMPT_INSERT_BATCH_SIZE)
            .map(|spec| {
                spec.materialized_node
                    .validate()
                    .map_err(StoreError::Validation)?;
                athena_core_control::validate_materialized_attempt_ancestry(
                    &spec.materialized_node,
                    &format!("Execution attempt '{}'", spec.node_id),
                )
                .map_err(StoreError::Validation)?;
                let placement = &spec.materialized_node.policy.placement;
                Ok(AttemptInsert {
                    id: Uuid::new_v4(),
                    node_id: spec.node_id,
                    parent_node_id: spec.parent_node_id,
                    parent_attempt_id: spec.parent_attempt_id,
                    status: attempt_status_wire(spec.status),
                    resolution: spec.resolution,
                    materialized_node: spec.materialized_node.to_storage_json(),
                    placement_backends: optional_execution_backend_array_json(
                        spec.placement_backends,
                    ),
                    queue_timeout_s: Some(placement.queue_timeout_s),
                    priority: Some(placement.priority),
                    system_retry_limit: Some(placement.system_retry_limit),
                    block_retry_limit: Some(placement.block_retry_limit),
                    max_execution_s: placement.max_execution_s,
                    runner_reconnect_grace_s: Some(placement.runner_reconnect_grace_s),
                    unschedulable_timeout_s: placement.unschedulable_timeout_s,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        if rows.is_empty() {
            break;
        }
        let rows = serde_json::to_value(rows)
            .map_err(|error| StoreError::Validation(error.to_string()))?;
        sqlx::query!(
            r#"
            INSERT INTO execution_attempts (
                id, execution_plan_id, run_id, runtime_call_id,
                node_id, parent_node_id, parent_attempt_id, attempt_number,
                status, resolution, materialized_node, placement_backends, execution_backend,
                queue_timeout_s, priority, system_retry_count, system_retry_limit,
                block_retry_limit, max_execution_s, runner_reconnect_grace_s,
                unschedulable_timeout_s, placement_failures
            )
            SELECT id, $1, $2, $3, node_id, parent_node_id, parent_attempt_id, 1,
                   status, resolution, materialized_node, NULLIF(placement_backends, 'null'::jsonb), 'process',
                   queue_timeout_s, priority, 0,
                   system_retry_limit, block_retry_limit,
                   max_execution_s, runner_reconnect_grace_s,
                   unschedulable_timeout_s, '[]'::jsonb
            FROM jsonb_to_recordset($4::jsonb) AS specs(
                id uuid, node_id text, parent_node_id text, parent_attempt_id uuid,
                status text, resolution text, materialized_node jsonb, placement_backends jsonb,
                queue_timeout_s integer, priority integer, system_retry_limit integer,
                block_retry_limit integer, max_execution_s integer,
                runner_reconnect_grace_s integer, unschedulable_timeout_s integer
            )
            "#,
            execution_plan_id,
            run_id,
            runtime_call_id,
            rows,
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

fn validate_map_batch(
    state: &AttemptExpansionState,
    batch: &MapExpansionBatch,
) -> Result<(), StoreError> {
    let AttemptExpansionState::Map {
        next_index,
        source_byte_offset,
        generation_complete,
    } = state
    else {
        return Err(StoreError::Validation(
            "Map item batch requires map expansion state".into(),
        ));
    };
    if batch
        .expected_next_index
        .checked_add(batch.items.len() as u64)
        != Some(*next_index)
        || *source_byte_offset < batch.expected_source_byte_offset
        || (batch.items.is_empty() && !generation_complete)
        || batch.items.iter().enumerate().any(|(offset, item)| {
            batch.expected_next_index.checked_add(offset as u64) != Some(item.index)
        })
    {
        return Err(StoreError::Validation(
            "Map batch must advance one contiguous item range".into(),
        ));
    }
    Ok(())
}
