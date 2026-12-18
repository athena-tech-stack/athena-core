use super::*;

#[derive(Debug, sqlx::FromRow)]
struct RuntimeCallInputPageRow {
    runtime_call_id: Uuid,
    input_name: String,
    value: serde_json::Value,
}

#[derive(Debug, sqlx::FromRow)]
struct RuntimeCallOutputPageRow {
    runtime_call_id: Uuid,
    output_name: String,
    execution_output_id: Uuid,
}

#[derive(Debug, sqlx::FromRow)]
struct RuntimeCallReconcileScanRow {
    runtime_call_id: Uuid,
    updated_at: DateTime<Utc>,
}

fn validate_reconcile_request(
    current: &RuntimeCallProjectionRow,
    reconcile: &RuntimeCallReconcile,
) -> Result<(), StoreError> {
    if reconcile.expected_version < 1 {
        return Err(StoreError::Validation(
            "runtime call expected_version must be positive".to_string(),
        ));
    }
    if let Some(node_id) = reconcile.child_root_node_id.as_deref() {
        validate_name(node_id, "runtime call child root node id")?;
    }
    match reconcile.new_state {
        RuntimeCallState::Pending => {
            if reconcile.child_root_node_id.is_some()
                || !reconcile.outputs.is_empty()
                || reconcile.error_kind.is_some()
                || reconcile.error_message.is_some()
            {
                return Err(StoreError::Validation(
                    "pending runtime-call reconciliation cannot publish child state".to_string(),
                ));
            }
        }
        RuntimeCallState::Running => {
            if reconcile.child_root_node_id.is_none()
                || !reconcile.outputs.is_empty()
                || reconcile.error_kind.is_some()
                || reconcile.error_message.is_some()
            {
                return Err(StoreError::Validation(
                    "running runtime-call reconciliation requires only a child root".to_string(),
                ));
            }
        }
        RuntimeCallState::Succeeded => {
            let expected = current
                .expected_output_names
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let actual = reconcile
                .outputs
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let distinct_output_ids = reconcile.outputs.values().copied().collect::<BTreeSet<_>>();
            if expected != actual
                || distinct_output_ids.len() != reconcile.outputs.len()
                || reconcile
                    .child_root_node_id
                    .as_ref()
                    .is_some_and(|node_id| current.child_root_node_id.as_ref() != Some(node_id))
                || reconcile.error_kind.is_some()
                || reconcile.error_message.is_some()
            {
                return Err(StoreError::Validation(
                    "succeeded runtime-call reconciliation requires the persisted child root, exact declared outputs, and distinct execution outputs"
                        .to_string(),
                ));
            }
        }
        RuntimeCallState::Failed => {
            if !reconcile.outputs.is_empty()
                || reconcile.error_kind.as_deref().is_none_or(str::is_empty)
                || reconcile.error_message.as_deref().is_none_or(str::is_empty)
            {
                return Err(StoreError::Validation(
                    "failed runtime-call reconciliation requires a typed error".to_string(),
                ));
            }
        }
        RuntimeCallState::Killed => {
            if !reconcile.outputs.is_empty()
                || (reconcile.error_kind.is_some() != reconcile.error_message.is_some())
            {
                return Err(StoreError::Validation(
                    "killed runtime-call reconciliation requires no outputs".to_string(),
                ));
            }
        }
    }
    Ok(())
}

fn reconciliation_matches(
    current: &RuntimeCallProjectionRow,
    reconcile: &RuntimeCallReconcile,
) -> bool {
    let outputs = current
        .outputs
        .iter()
        .map(|output| (output.output_name.clone(), output.execution_output_id))
        .collect::<BTreeMap<_, _>>();
    current.state == reconcile.new_state
        && reconcile
            .child_root_node_id
            .as_ref()
            .is_none_or(|node_id| current.child_root_node_id.as_ref() == Some(node_id))
        && outputs == reconcile.outputs
        && current.error_kind == reconcile.error_kind
        && current.error_message == reconcile.error_message
}

fn runtime_call_success_child_root(call: &RuntimeCallProjectionRow) -> Result<&str, StoreError> {
    call.child_root_node_id.as_deref().ok_or_else(|| {
        StoreError::Conflict(format!(
            "runtime call {} cannot succeed without a materialized child root",
            call.runtime_call_id
        ))
    })
}

async fn validate_runtime_call_outputs_tx(
    tx: &mut Transaction<'_, Postgres>,
    call: &RuntimeCallProjectionRow,
    outputs: &BTreeMap<String, Uuid>,
) -> Result<(), StoreError> {
    let child_root_node_id = runtime_call_success_child_root(call)?;
    let mut ordered_outputs = outputs
        .iter()
        .map(|(output_name, execution_output_id)| (*execution_output_id, output_name.as_str()))
        .collect::<Vec<_>>();
    ordered_outputs.sort_unstable();
    for (execution_output_id, output_name) in ordered_outputs {
        let owned = sqlx::query_scalar!(
            r#"
            SELECT execution_outputs.id AS "id!"
            FROM execution_outputs
            JOIN execution_attempts
              ON execution_attempts.id = execution_outputs.execution_attempt_id
            WHERE execution_outputs.id = $1
              AND NOT execution_outputs.is_list_page
              AND execution_outputs.deleted_at IS NULL
              AND execution_outputs.owner_kind = 'attempt'
              AND execution_outputs.run_id = $2
              AND execution_outputs.node_id = $4
              AND execution_outputs.output_name = $5
              AND execution_attempts.run_id = $2
              AND execution_attempts.runtime_call_id = $3
              AND execution_attempts.node_id = $4
              AND execution_attempts.status = 'succeeded'
            FOR UPDATE OF execution_outputs
            "#,
            execution_output_id,
            call.run_id,
            call.runtime_call_id,
            child_root_node_id,
            output_name,
        )
        .fetch_optional(&mut **tx)
        .await?;
        if owned.is_none() {
            return Err(StoreError::Conflict(format!(
                "execution output {execution_output_id} mapped to {output_name:?} is not the live {output_name:?} output of runtime call {} child root {child_root_node_id:?}",
                call.runtime_call_id,
            )));
        }
    }
    Ok(())
}

pub(crate) async fn reconcile_runtime_call(
    pool: &PgPool,
    authority: RunMutationAuthority,
    reconcile: RuntimeCallReconcile,
) -> Result<RuntimeCallMutationOutcome, StoreError> {
    let mut tx = authority
        .begin_for_runtime_call(pool, reconcile.runtime_call_id)
        .await?;
    let Some(current) =
        runtime_call_projection_tx(&mut tx, reconcile.runtime_call_id, true).await?
    else {
        tx.commit().await?;
        return Ok(RuntimeCallMutationOutcome {
            call: None,
            changed: false,
            idempotent_replay: false,
        });
    };
    validate_reconcile_request(&current, &reconcile)?;
    if current.version != reconcile.expected_version {
        if reconciliation_matches(&current, &reconcile) {
            tx.commit().await?;
            return Ok(RuntimeCallMutationOutcome {
                call: Some(current),
                changed: false,
                idempotent_replay: true,
            });
        }
        return Err(StoreError::Conflict(format!(
            "runtime call {} changed from expected version {} to {}",
            reconcile.runtime_call_id, reconcile.expected_version, current.version
        )));
    }
    let transition = transition_runtime_call_state(current.state, reconcile.new_state)
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    if !transition.changed {
        let replay = reconciliation_matches(&current, &reconcile);
        if !replay {
            return Err(StoreError::Conflict(format!(
                "runtime call {} already has incompatible state {:?}",
                current.runtime_call_id, current.state
            )));
        }
        tx.commit().await?;
        return Ok(RuntimeCallMutationOutcome {
            call: Some(current),
            changed: false,
            idempotent_replay: true,
        });
    }

    if matches!(reconcile.new_state, RuntimeCallState::Running) {
        let child_root_node_id = reconcile
            .child_root_node_id
            .as_deref()
            .expect("validated running reconciliation has a child root");
        let child_exists = sqlx::query_scalar!(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM execution_attempts
                WHERE runtime_call_id = $1
                  AND run_id = $2
                  AND node_id = $3
            ) AS "exists!"
            "#,
            current.runtime_call_id,
            current.run_id,
            child_root_node_id,
        )
        .fetch_one(&mut *tx)
        .await?;
        if !child_exists {
            return Err(StoreError::Conflict(format!(
                "runtime call {} child root {child_root_node_id:?} is not materialized",
                current.runtime_call_id
            )));
        }
    }
    if matches!(reconcile.new_state, RuntimeCallState::Succeeded) {
        validate_runtime_call_outputs_tx(&mut tx, &current, &reconcile.outputs).await?;
        for (output_name, execution_output_id) in &reconcile.outputs {
            sqlx::query!(
                r#"
                INSERT INTO runtime_call_outputs (
                    runtime_call_id,
                    output_name,
                    execution_output_id,
                    created_at
                )
                VALUES ($1, $2, $3, now())
                "#,
                current.runtime_call_id,
                output_name,
                execution_output_id,
            )
            .execute(&mut *tx)
            .await?;
        }
    }
    sqlx::query!(
        r#"
        UPDATE runtime_calls
        SET state = $2,
            child_root_node_id = COALESCE(child_root_node_id, $3),
            error_kind = $4,
            error_message = $5,
            version = version + 1,
            updated_at = now()
        WHERE id = $1
        "#,
        current.runtime_call_id,
        reconcile.new_state.as_str(),
        reconcile.child_root_node_id,
        reconcile.error_kind,
        reconcile.error_message,
    )
    .execute(&mut *tx)
    .await?;
    let call = runtime_call_projection_tx(&mut tx, current.runtime_call_id, false).await?;
    tx.commit().await?;
    Ok(RuntimeCallMutationOutcome {
        call,
        changed: true,
        idempotent_replay: false,
    })
}

async fn runtime_call_page_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    runtime_call_ids: &[Uuid],
) -> Result<Vec<RuntimeCallProjectionRow>, StoreError> {
    if runtime_call_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as!(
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
        WHERE runtime_calls.id = ANY($1)
        ORDER BY runtime_calls.updated_at, runtime_calls.id
        "#,
        runtime_call_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    let input_rows = sqlx::query_as!(
        RuntimeCallInputPageRow,
        r#"
        SELECT runtime_call_id AS "runtime_call_id!",
               input_name AS "input_name!",
               value AS "value!"
        FROM runtime_call_inputs
        WHERE runtime_call_id = ANY($1)
        ORDER BY runtime_call_id, input_name
        "#,
        runtime_call_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    let output_rows = sqlx::query_as!(
        RuntimeCallOutputPageRow,
        r#"
        SELECT runtime_call_id AS "runtime_call_id!",
               output_name AS "output_name!",
               execution_output_id AS "execution_output_id!"
        FROM runtime_call_outputs
        WHERE runtime_call_id = ANY($1)
        ORDER BY runtime_call_id, output_name
        "#,
        runtime_call_ids,
    )
    .fetch_all(&mut **tx)
    .await?;

    let mut inputs = BTreeMap::<Uuid, Vec<RuntimeCallInputProjectionRow>>::new();
    for row in input_rows {
        inputs
            .entry(row.runtime_call_id)
            .or_default()
            .push(RuntimeCallInputProjectionRow {
                input_name: row.input_name,
                value: serde_json::from_value(row.value)
                    .map_err(|error| StoreError::Internal(error.to_string()))?,
            });
    }
    let mut outputs = BTreeMap::<Uuid, Vec<RuntimeCallOutputProjectionRow>>::new();
    for row in output_rows {
        outputs
            .entry(row.runtime_call_id)
            .or_default()
            .push(RuntimeCallOutputProjectionRow {
                output_name: row.output_name,
                execution_output_id: row.execution_output_id,
            });
    }
    rows.into_iter()
        .map(|row| {
            let runtime_call_id = row.runtime_call_id;
            runtime_call_from_db(
                row,
                inputs.remove(&runtime_call_id).unwrap_or_default(),
                outputs.remove(&runtime_call_id).unwrap_or_default(),
            )
        })
        .collect()
}

pub(crate) async fn list_reconcilable_runtime_calls(
    pool: &PgPool,
    run_id: Uuid,
    cursor: Option<RuntimeCallReconcileCursor>,
    limit: i64,
) -> Result<RuntimeCallReconcilePage, StoreError> {
    if !(1..=1_000).contains(&limit) {
        return Err(StoreError::Validation(
            "runtime call reconciliation limit must be between 1 and 1000".to_string(),
        ));
    }
    let fetch_limit = limit + 1;
    let mut tx = pool.begin().await?;
    let mut selected = if let Some(cursor) = cursor {
        sqlx::query_as!(
            RuntimeCallReconcileScanRow,
            r#"
            SELECT runtime_calls.id AS "runtime_call_id!",
                   runtime_calls.updated_at AS "updated_at!"
            FROM runtime_calls
            WHERE runtime_calls.run_id = $1
              AND runtime_calls.state IN ('pending', 'running')
              AND (runtime_calls.updated_at, runtime_calls.id) > ($2, $3)
            ORDER BY runtime_calls.updated_at, runtime_calls.id
            LIMIT $4
            "#,
            run_id,
            cursor.updated_at,
            cursor.runtime_call_id,
            fetch_limit,
        )
        .fetch_all(&mut *tx)
        .await?
    } else {
        sqlx::query_as!(
            RuntimeCallReconcileScanRow,
            r#"
            SELECT runtime_calls.id AS "runtime_call_id!",
                   runtime_calls.updated_at AS "updated_at!"
            FROM runtime_calls
            WHERE runtime_calls.run_id = $1
              AND runtime_calls.state IN ('pending', 'running')
            ORDER BY runtime_calls.updated_at, runtime_calls.id
            LIMIT $2
            "#,
            run_id,
            fetch_limit,
        )
        .fetch_all(&mut *tx)
        .await?
    };
    let has_more = selected.len() > limit as usize;
    if has_more {
        selected.truncate(limit as usize);
    }
    let next_cursor =
        has_more
            .then(|| selected.last())
            .flatten()
            .map(|row| RuntimeCallReconcileCursor {
                updated_at: row.updated_at,
                runtime_call_id: row.runtime_call_id,
            });
    let runtime_call_ids = selected
        .iter()
        .map(|row| row.runtime_call_id)
        .collect::<Vec<_>>();
    let calls = runtime_call_page_projection_tx(&mut tx, &runtime_call_ids).await?;
    tx.commit().await?;
    Ok(RuntimeCallReconcilePage { calls, next_cursor })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running_call(
        expected_output_names: Vec<&str>,
        child_root_node_id: Option<&str>,
    ) -> RuntimeCallProjectionRow {
        let now = Utc::now();
        RuntimeCallProjectionRow {
            runtime_call_id: Uuid::new_v4(),
            parent_execution_attempt_id: Uuid::new_v4(),
            run_id: Uuid::new_v4(),
            call_key: "child".to_string(),
            request_hash: "a".repeat(64),
            state: RuntimeCallState::Running,
            source: serde_json::json!({
                "kind": "block",
                "block_key": "blocks/child.py:child",
            }),
            exact_code_ref: serde_json::json!({
                "repo_url": "https://example.test/repo.git",
                "commit_sha": "a".repeat(40),
            }),
            expected_output_names: expected_output_names
                .into_iter()
                .map(str::to_string)
                .collect(),
            child_root_node_id: child_root_node_id.map(str::to_string),
            error_kind: None,
            error_message: None,
            result_consumed_at: None,
            cancel_requested_at: None,
            version: 2,
            created_at: now,
            updated_at: now,
            inputs: Vec::new(),
            outputs: Vec::new(),
        }
    }

    fn succeeded_reconcile(
        runtime_call_id: Uuid,
        outputs: BTreeMap<String, Uuid>,
    ) -> RuntimeCallReconcile {
        RuntimeCallReconcile {
            runtime_call_id,
            expected_version: 2,
            new_state: RuntimeCallState::Succeeded,
            child_root_node_id: None,
            outputs,
            error_kind: None,
            error_message: None,
        }
    }

    #[test]
    fn succeeded_runtime_call_rejects_duplicate_execution_output_ids() {
        let call = running_call(vec!["left", "right"], Some("runtime/call/root"));
        let duplicate_output_id = Uuid::new_v4();
        let reconcile = succeeded_reconcile(
            call.runtime_call_id,
            BTreeMap::from([
                ("left".to_string(), duplicate_output_id),
                ("right".to_string(), duplicate_output_id),
            ]),
        );

        assert!(matches!(
            validate_reconcile_request(&call, &reconcile),
            Err(StoreError::Validation(message))
                if message.contains("distinct execution outputs")
        ));
    }

    #[test]
    fn succeeded_runtime_call_requires_a_persisted_child_root() {
        let call = running_call(vec!["result"], None);
        let reconcile = succeeded_reconcile(
            call.runtime_call_id,
            BTreeMap::from([("result".to_string(), Uuid::new_v4())]),
        );

        assert!(validate_reconcile_request(&call, &reconcile).is_ok());
        assert!(matches!(
            runtime_call_success_child_root(&call),
            Err(StoreError::Conflict(message))
                if message.contains("without a materialized child root")
        ));
    }

    #[test]
    fn succeeded_runtime_call_rejects_a_different_supplied_child_root() {
        let call = running_call(vec!["result"], Some("runtime/call/root"));
        let mut reconcile = succeeded_reconcile(
            call.runtime_call_id,
            BTreeMap::from([("result".to_string(), Uuid::new_v4())]),
        );
        reconcile.child_root_node_id = Some("runtime/other/root".to_string());

        assert!(matches!(
            validate_reconcile_request(&call, &reconcile),
            Err(StoreError::Validation(message))
                if message.contains("persisted child root")
        ));
    }
}
