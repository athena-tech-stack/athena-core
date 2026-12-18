use super::*;

mod inputs;
mod lifecycle;
pub(crate) use lifecycle::*;
mod reconciliation;
pub(crate) use reconciliation::*;

#[derive(Debug, Clone, sqlx::FromRow)]
struct RuntimeCallDbRow {
    runtime_call_id: Uuid,
    parent_execution_attempt_id: Uuid,
    run_id: Uuid,
    call_key: String,
    request_hash: String,
    state: String,
    source: serde_json::Value,
    exact_code_ref: serde_json::Value,
    expected_output_names: serde_json::Value,
    child_root_node_id: Option<String>,
    error_kind: Option<String>,
    error_message: Option<String>,
    result_consumed_at: Option<DateTime<Utc>>,
    cancel_requested_at: Option<DateTime<Utc>>,
    version: i64,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

fn validate_name(name: &str, scope: &str) -> Result<(), StoreError> {
    if name.is_empty() || name.trim() != name || name.len() > 255 {
        return Err(StoreError::Validation(format!(
            "{scope} must be non-empty, trimmed, and at most 255 bytes"
        )));
    }
    Ok(())
}

fn validate_runtime_call_create(create: &RuntimeCallCreate) -> Result<(), StoreError> {
    validate_runtime_call_key(&create.call_key)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    validate_runtime_call_request_hash(&create.request_hash)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    if !create.source.is_object() {
        return Err(StoreError::Validation(
            "runtime call source must be an object".to_string(),
        ));
    }
    if !create.exact_code_ref.is_object() {
        return Err(StoreError::Validation(
            "runtime call exact_code_ref must be an object".to_string(),
        ));
    }
    let mut output_names = BTreeSet::new();
    for output_name in &create.expected_output_names {
        validate_name(output_name, "runtime call output name")?;
        if !output_names.insert(output_name.as_str()) {
            return Err(StoreError::Validation(format!(
                "runtime call output name {output_name:?} is duplicated"
            )));
        }
    }
    let mut input_names = BTreeSet::new();
    for input in &create.inputs {
        validate_name(&input.input_name, "runtime call input name")?;
        input
            .value
            .validate(&input.input_name)
            .map_err(StoreError::Validation)?;
        if !input_names.insert(input.input_name.as_str()) {
            return Err(StoreError::Validation(format!(
                "runtime call input name {:?} is duplicated",
                input.input_name
            )));
        }
    }
    Ok(())
}

fn runtime_call_from_db(
    row: RuntimeCallDbRow,
    inputs: Vec<RuntimeCallInputProjectionRow>,
    outputs: Vec<RuntimeCallOutputProjectionRow>,
) -> Result<RuntimeCallProjectionRow, StoreError> {
    let state = RuntimeCallState::parse(&row.state)
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    let expected_output_names = serde_json::from_value::<Vec<String>>(row.expected_output_names)
        .map_err(|error| {
            StoreError::Conflict(format!(
                "runtime call {} has invalid expected_output_names: {error}",
                row.runtime_call_id
            ))
        })?;
    Ok(RuntimeCallProjectionRow {
        runtime_call_id: row.runtime_call_id,
        parent_execution_attempt_id: row.parent_execution_attempt_id,
        run_id: row.run_id,
        call_key: row.call_key,
        request_hash: row.request_hash,
        state,
        source: row.source,
        exact_code_ref: row.exact_code_ref,
        expected_output_names,
        child_root_node_id: row.child_root_node_id,
        error_kind: row.error_kind,
        error_message: row.error_message,
        result_consumed_at: row.result_consumed_at,
        cancel_requested_at: row.cancel_requested_at,
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
        inputs,
        outputs,
    })
}

async fn runtime_call_db_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    runtime_call_id: Uuid,
    for_update: bool,
) -> Result<Option<RuntimeCallDbRow>, StoreError> {
    let row = if for_update {
        sqlx::query_as!(
            RuntimeCallDbRow,
            r#"
            SELECT runtime_calls.id AS "runtime_call_id!",
                   runtime_calls.parent_execution_attempt_id AS "parent_execution_attempt_id!",
                   runtime_calls.run_id AS "run_id!",
                   runtime_calls.call_key AS "call_key!",
                   runtime_calls.request_hash AS "request_hash!",
                   runtime_calls.state AS "state!",
                   runtime_calls.source AS "source!",
                   runtime_calls.exact_code_ref AS "exact_code_ref!",
                   runtime_calls.expected_output_names AS "expected_output_names!",
                   runtime_calls.child_root_node_id,
                   runtime_calls.error_kind,
                   runtime_calls.error_message,
                   runtime_calls.result_consumed_at,
                   runtime_calls.cancel_requested_at,
                   runtime_calls.version AS "version!",
                   runtime_calls.created_at AS "created_at!",
                   runtime_calls.updated_at AS "updated_at!"
            FROM runtime_calls
            WHERE runtime_calls.id = $1
            FOR UPDATE OF runtime_calls
            "#,
            runtime_call_id,
        )
        .fetch_optional(&mut **tx)
        .await?
    } else {
        sqlx::query_as!(
            RuntimeCallDbRow,
            r#"
            SELECT runtime_calls.id AS "runtime_call_id!",
                   runtime_calls.parent_execution_attempt_id AS "parent_execution_attempt_id!",
                   runtime_calls.run_id AS "run_id!",
                   runtime_calls.call_key AS "call_key!",
                   runtime_calls.request_hash AS "request_hash!",
                   runtime_calls.state AS "state!",
                   runtime_calls.source AS "source!",
                   runtime_calls.exact_code_ref AS "exact_code_ref!",
                   runtime_calls.expected_output_names AS "expected_output_names!",
                   runtime_calls.child_root_node_id,
                   runtime_calls.error_kind,
                   runtime_calls.error_message,
                   runtime_calls.result_consumed_at,
                   runtime_calls.cancel_requested_at,
                   runtime_calls.version AS "version!",
                   runtime_calls.created_at AS "created_at!",
                   runtime_calls.updated_at AS "updated_at!"
            FROM runtime_calls
            WHERE runtime_calls.id = $1
            "#,
            runtime_call_id,
        )
        .fetch_optional(&mut **tx)
        .await?
    };
    Ok(row)
}

async fn runtime_call_id_for_parent_key_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
    call_key: &str,
) -> Result<Option<Uuid>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM runtime_calls
        WHERE parent_execution_attempt_id = $1 AND call_key = $2
        "#,
        parent_execution_attempt_id,
        call_key,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(Into::into)
}

async fn runtime_call_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    runtime_call_id: Uuid,
    for_update: bool,
) -> Result<Option<RuntimeCallProjectionRow>, StoreError> {
    let Some(row) = runtime_call_db_row_tx(tx, runtime_call_id, for_update).await? else {
        return Ok(None);
    };
    let inputs = sqlx::query!(
        r#"SELECT input_name AS "input_name!", value AS "value!"
           FROM runtime_call_inputs WHERE runtime_call_id = $1 ORDER BY input_name"#,
        runtime_call_id,
    )
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(|row| {
        Ok(RuntimeCallInputProjectionRow {
            input_name: row.input_name,
            value: serde_json::from_value(row.value)
                .map_err(|error| StoreError::Internal(error.to_string()))?,
        })
    })
    .collect::<Result<Vec<_>, StoreError>>()?;
    let outputs = sqlx::query_as!(
        RuntimeCallOutputProjectionRow,
        r#"
        SELECT output_name AS "output_name!",
               execution_output_id AS "execution_output_id!"
        FROM runtime_call_outputs
        WHERE runtime_call_id = $1
        ORDER BY output_name
        "#,
        runtime_call_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    runtime_call_from_db(row, inputs, outputs).map(Some)
}

pub(super) async fn create_runtime_call(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    create: RuntimeCallCreate,
) -> Result<RuntimeCallCreateOutcome, StoreError> {
    validate_runtime_call_create(&create)?;
    let mut tx = pool.begin().await?;
    let Some(parent_attempt) =
        action_fence::lock_current_action_attempt_tx(&mut tx, &create.action_match).await?
    else {
        return Err(StoreError::Forbidden(
            "Action attempt capability is no longer current".to_string(),
        ));
    };
    if parent_attempt.status != AttemptStatus::Running {
        return Err(StoreError::Conflict(
            "runtime calls require a running parent attempt".to_string(),
        ));
    }
    let run_status = sqlx::query_scalar!(
        "SELECT status AS \"status!\" FROM runs WHERE id = $1 FOR UPDATE",
        parent_attempt.run_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    if run_status != "running" {
        return Err(StoreError::Conflict(
            "runtime calls require a running Run".to_string(),
        ));
    }

    if let Some(existing_id) = runtime_call_id_for_parent_key_tx(
        &mut tx,
        parent_attempt.execution_attempt_id,
        &create.call_key,
    )
    .await?
    {
        let existing = runtime_call_projection_tx(&mut tx, existing_id, true)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "RuntimeCall",
                id: existing_id,
            })?;
        match runtime_call_replay_decision(Some(&existing.request_hash), &create.request_hash)
            .map_err(|error| StoreError::Validation(error.to_string()))?
        {
            RuntimeCallReplayDecision::Replay => {
                tx.commit().await?;
                return Ok(RuntimeCallCreateOutcome {
                    call: existing,
                    idempotent_replay: true,
                });
            }
            RuntimeCallReplayDecision::Conflict => {
                return Err(StoreError::Conflict(format!(
                    "runtime call key {:?} was already used for a different authored request",
                    create.call_key
                )));
            }
            RuntimeCallReplayDecision::Create => unreachable!("an existing hash was supplied"),
        }
    }

    let lab_id = sqlx::query_scalar!(
        "SELECT lab_id FROM runs WHERE id = $1",
        parent_attempt.run_id
    )
    .fetch_one(&mut *tx)
    .await?;
    authorization
        .check_lab_action(&mut tx, lab_id, athena_core_control::LabAction::CreateRuns)
        .await?;
    super::run_locking::lock_run_storage_tx(&mut tx, parent_attempt.run_id).await?;
    let mut canonical_inputs = create.inputs.clone();
    let lineage = inputs::admit_inputs(
        &mut tx,
        authorization,
        &parent_attempt,
        &create.call_key,
        &mut canonical_inputs,
    )
    .await?;

    let runtime_call_id = Uuid::new_v4();
    let expected_output_names =
        serde_json::to_value(&create.expected_output_names).map_err(|error| {
            StoreError::Internal(format!(
                "failed to serialize runtime call output names: {error}"
            ))
        })?;
    let now = Utc::now();
    sqlx::query!(
        r#"
        INSERT INTO runtime_calls (
            id,
            parent_execution_attempt_id,
            run_id,
            call_key,
            request_hash,
            state,
            source,
            exact_code_ref,
            expected_output_names,
            version,
            created_at,
            updated_at
        )
        VALUES (
            $1, $2, $9, $3, $4, 'pending', $5, $6, $7, 1,
            $8, $8
        )
        "#,
        runtime_call_id,
        parent_attempt.execution_attempt_id,
        &create.call_key,
        &create.request_hash,
        &create.source,
        &create.exact_code_ref,
        &expected_output_names,
        now,
        parent_attempt.run_id,
    )
    .execute(&mut *tx)
    .await?;
    for input in &canonical_inputs {
        sqlx::query!(
            r#"INSERT INTO runtime_call_inputs (runtime_call_id, input_name, value, created_at)
               VALUES ($1, $2, $3, $4)"#,
            runtime_call_id,
            &input.input_name,
            serde_json::to_value(&input.value)
                .map_err(|error| StoreError::Internal(error.to_string()))?,
            now,
        )
        .execute(&mut *tx)
        .await?;
    }
    for leaf in lineage {
        sqlx::query!(
            r#"INSERT INTO runtime_call_input_lineage (
                runtime_call_id, input_path, source_execution_output_id, artifact_id, upload_id
            ) VALUES ($1, $2, $3, $4, $5)"#,
            runtime_call_id,
            leaf.input_path,
            leaf.source_execution_output_id,
            leaf.artifact_id,
            leaf.upload_id,
        )
        .execute(&mut *tx)
        .await?;
    }
    let call = runtime_call_projection_tx(&mut tx, runtime_call_id, false)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "RuntimeCall",
            id: runtime_call_id,
        })?;
    tx.commit().await?;
    Ok(RuntimeCallCreateOutcome {
        call,
        idempotent_replay: false,
    })
}

async fn lock_action_runtime_call_tx(
    tx: &mut Transaction<'_, Postgres>,
    request: &RuntimeCallActionRequest,
) -> Result<(AttemptProjectionRow, Option<RuntimeCallProjectionRow>), StoreError> {
    validate_runtime_call_key(&request.call_key)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let Some(attempt) =
        action_fence::lock_current_action_attempt_tx(tx, &request.action_match).await?
    else {
        return Err(StoreError::Forbidden(
            "Action attempt capability is no longer current".to_string(),
        ));
    };
    let call_id =
        runtime_call_id_for_parent_key_tx(tx, attempt.execution_attempt_id, &request.call_key)
            .await?;
    let call = match call_id {
        Some(call_id) => runtime_call_projection_tx(tx, call_id, true).await?,
        None => None,
    };
    Ok((attempt, call))
}

pub(super) async fn get_runtime_call_for_action(
    pool: &PgPool,
    request: RuntimeCallActionRequest,
) -> Result<Option<RuntimeCallProjectionRow>, StoreError> {
    validate_runtime_call_key(&request.call_key)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let mut tx = pool.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    if action_fence::inspect_action_read_authority(&mut *tx, &request.action_match)
        .await?
        .is_none()
    {
        return Err(StoreError::Forbidden(
            "Action attempt capability is no longer current".into(),
        ));
    }
    let call_id = runtime_call_id_for_parent_key_tx(
        &mut tx,
        request.action_match.identity.execution_attempt_id,
        &request.call_key,
    )
    .await?;
    let call = match call_id {
        Some(id) => runtime_call_projection_tx(&mut tx, id, false).await?,
        None => None,
    };
    tx.commit().await?;
    Ok(call)
}

pub(super) async fn consume_runtime_call(
    pool: &PgPool,
    request: RuntimeCallActionRequest,
) -> Result<RuntimeCallMutationOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let (_attempt, call) = lock_action_runtime_call_tx(&mut tx, &request).await?;
    let Some(call) = call else {
        tx.commit().await?;
        return Ok(RuntimeCallMutationOutcome {
            call: None,
            changed: false,
            idempotent_replay: false,
        });
    };
    let decision = runtime_call_consume_decision(call.state, call.result_consumed_at.is_some());
    let changed = matches!(decision, RuntimeCallConsumeDecision::Consume);
    if changed {
        sqlx::query!(
            r#"
            UPDATE runtime_calls
            SET result_consumed_at = now(),
                version = version + 1,
                updated_at = now()
            WHERE id = $1
            "#,
            call.runtime_call_id,
        )
        .execute(&mut *tx)
        .await?;
    }
    let call = runtime_call_projection_tx(&mut tx, call.runtime_call_id, false).await?;
    tx.commit().await?;
    Ok(RuntimeCallMutationOutcome {
        call,
        changed,
        idempotent_replay: matches!(decision, RuntimeCallConsumeDecision::Replay),
    })
}

pub(super) async fn cancel_runtime_call(
    pool: &PgPool,
    request: RuntimeCallActionRequest,
) -> Result<RuntimeCallMutationOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let (_attempt, call) = lock_action_runtime_call_tx(&mut tx, &request).await?;
    let Some(call) = call else {
        tx.commit().await?;
        return Ok(RuntimeCallMutationOutcome {
            call: None,
            changed: false,
            idempotent_replay: false,
        });
    };
    let decision = runtime_call_cancel_decision(call.state, call.cancel_requested_at.is_some());
    match decision {
        RuntimeCallCancelDecision::KillPending => {
            sqlx::query!(
                r#"
                UPDATE runtime_calls
                SET state = 'killed',
                    error_kind = 'runtime_call_canceled',
                    error_message = 'Runtime call was canceled before child admission',
                    cancel_requested_at = now(),
                    version = version + 1,
                    updated_at = now()
                WHERE id = $1
                "#,
                call.runtime_call_id,
            )
            .execute(&mut *tx)
            .await?;
        }
        RuntimeCallCancelDecision::RequestChildCancellation => {
            sqlx::query!(
                r#"
                UPDATE runtime_calls
                SET cancel_requested_at = now(),
                    version = version + 1,
                    updated_at = now()
                WHERE id = $1
                "#,
                call.runtime_call_id,
            )
            .execute(&mut *tx)
            .await?;
        }
        RuntimeCallCancelDecision::Replay | RuntimeCallCancelDecision::Terminal => {}
    }
    let call = runtime_call_projection_tx(&mut tx, call.runtime_call_id, false).await?;
    tx.commit().await?;
    Ok(RuntimeCallMutationOutcome {
        call,
        changed: matches!(
            decision,
            RuntimeCallCancelDecision::KillPending
                | RuntimeCallCancelDecision::RequestChildCancellation
        ),
        idempotent_replay: matches!(
            decision,
            RuntimeCallCancelDecision::Replay | RuntimeCallCancelDecision::Terminal
        ),
    })
}

pub(super) async fn materialize_runtime_call_children(
    pool: &PgPool,
    authority: RunMutationAuthority,
    materialize: RuntimeCallChildrenMaterialize,
) -> Result<RuntimeCallChildrenMaterializeOutcome, StoreError> {
    if materialize.expected_version < 1 {
        return Err(StoreError::Validation(
            "runtime call expected_version must be positive".to_string(),
        ));
    }
    validate_name(
        &materialize.child_root_node_id,
        "runtime call child root node id",
    )?;
    if materialize.child_attempts.is_empty() {
        return Err(StoreError::Validation(
            "runtime call child materialization requires at least one attempt".to_string(),
        ));
    }
    let requested_node_ids = materialize
        .child_attempts
        .iter()
        .map(|spec| spec.node_id.clone())
        .collect::<Vec<_>>();
    let requested_node_id_set = requested_node_ids.iter().collect::<BTreeSet<_>>();
    if requested_node_id_set.len() != requested_node_ids.len() {
        return Err(StoreError::Validation(
            "runtime call child node ids must be unique".to_string(),
        ));
    }
    if !requested_node_id_set.contains(&materialize.child_root_node_id) {
        return Err(StoreError::Validation(
            "runtime call child root must be one of the materialized child attempts".to_string(),
        ));
    }

    let mut tx = authority
        .begin_for_runtime_call(pool, materialize.runtime_call_id)
        .await?;
    let parent_execution_attempt_id = sqlx::query_scalar!(
        r#"
        SELECT parent_execution_attempt_id AS "parent_execution_attempt_id!"
        FROM runtime_calls
        WHERE id = $1
        "#,
        materialize.runtime_call_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "RuntimeCall",
        id: materialize.runtime_call_id,
    })?;
    let locked_run_id = sqlx::query_scalar!(
        r#"
        SELECT runs.id AS "run_id!"
        FROM runs
        JOIN execution_attempts
          ON execution_attempts.run_id = runs.id
        WHERE execution_attempts.id = $1
        FOR UPDATE OF runs
        "#,
        parent_execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: parent_execution_attempt_id,
    })?;
    let parent = sqlx::query!(
        r#"
        SELECT run_id AS "run_id!",
               node_id AS "node_id!",
               status AS "status!"
        FROM execution_attempts
        WHERE id = $1
        FOR UPDATE
        "#,
        parent_execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: parent_execution_attempt_id,
    })?;
    if parent.run_id != locked_run_id || parent.status != "running" {
        return Err(StoreError::Conflict(
            "runtime call children require a running parent attempt".to_string(),
        ));
    }
    let call = runtime_call_projection_tx(&mut tx, materialize.runtime_call_id, true)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "RuntimeCall",
            id: materialize.runtime_call_id,
        })?;
    if call.parent_execution_attempt_id != parent_execution_attempt_id
        || call.run_id != parent.run_id
    {
        return Err(StoreError::Conflict(
            "runtime call parent changed during child materialization".to_string(),
        ));
    }
    if call.state != RuntimeCallState::Pending {
        let mut existing_node_ids = sqlx::query_scalar!(
            r#"
            SELECT node_id AS "node_id!"
            FROM execution_attempts
            WHERE runtime_call_id = $1 AND parent_attempt_id = $2 AND attempt_number = 1
            ORDER BY node_id
            LIMIT $3
            "#,
            call.runtime_call_id,
            parent_execution_attempt_id,
            requested_node_ids.len() as i64 + 1,
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut requested_node_ids_sorted = requested_node_ids.clone();
        existing_node_ids.sort();
        requested_node_ids_sorted.sort();
        if call.child_root_node_id.as_deref() == Some(materialize.child_root_node_id.as_str())
            && existing_node_ids == requested_node_ids_sorted
        {
            let child_attempts =
                list_initial_attempts_by_node_ids_tx(&mut tx, call.run_id, &requested_node_ids)
                    .await?;
            tx.commit().await?;
            return Ok(RuntimeCallChildrenMaterializeOutcome {
                call,
                child_attempts,
                idempotent_replay: true,
            });
        }
        return Err(StoreError::Conflict(format!(
            "runtime call {} already has a different materialized child set",
            call.runtime_call_id
        )));
    }
    if call.version != materialize.expected_version {
        return Err(StoreError::Conflict(format!(
            "runtime call {} changed from expected version {} to {}",
            call.runtime_call_id, materialize.expected_version, call.version
        )));
    }
    for spec in &materialize.child_attempts {
        if spec.parent_attempt_id != Some(parent_execution_attempt_id)
            || spec.parent_node_id.as_deref() != Some(parent.node_id.as_str())
        {
            return Err(StoreError::Conflict(format!(
                "runtime call child {:?} does not belong to parent attempt {}",
                spec.node_id, parent_execution_attempt_id
            )));
        }
        if !spec.status.is_pre_execution() {
            return Err(StoreError::Conflict(format!(
                "runtime call child {:?} must use a pre-execution status",
                spec.node_id
            )));
        }
    }
    let existing_node_ids = sqlx::query_scalar!(
        r#"
        SELECT node_id AS "node_id!"
        FROM execution_attempts
        WHERE run_id = $1 AND node_id = ANY($2)
        ORDER BY node_id
        LIMIT 1
        "#,
        call.run_id,
        &requested_node_ids,
    )
    .fetch_all(&mut *tx)
    .await?;
    if !existing_node_ids.is_empty() {
        return Err(StoreError::Conflict(format!(
            "runtime call child node ids already exist in run {}: {}",
            call.run_id,
            existing_node_ids.join(", ")
        )));
    }
    let execution_plan_id =
        attempt_creation::execution_plan_id_for_attempt_create_tx(&mut tx, call.run_id).await?;
    attempt_creation::insert_attempts_tx(
        &mut tx,
        execution_plan_id,
        call.run_id,
        materialize.child_attempts,
        Some(call.runtime_call_id),
    )
    .await?;
    let updated = sqlx::query_scalar!(
        r#"
        UPDATE runtime_calls
        SET state = 'running',
            child_root_node_id = $2,
            version = version + 1,
            updated_at = now()
        WHERE id = $1
          AND state = 'pending'
          AND version = $3
        RETURNING id AS "id!"
        "#,
        call.runtime_call_id,
        &materialize.child_root_node_id,
        materialize.expected_version,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if updated.is_none() {
        return Err(StoreError::Conflict(format!(
            "runtime call {} lost the child materialization fence",
            call.runtime_call_id
        )));
    }
    let child_attempts =
        list_initial_attempts_by_node_ids_tx(&mut tx, call.run_id, &requested_node_ids).await?;
    let call = runtime_call_projection_tx(&mut tx, call.runtime_call_id, false)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "RuntimeCall",
            id: call.runtime_call_id,
        })?;
    tx.commit().await?;
    Ok(RuntimeCallChildrenMaterializeOutcome {
        call,
        child_attempts,
        idempotent_replay: false,
    })
}
