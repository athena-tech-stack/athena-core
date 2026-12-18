use super::*;

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunDeletionSelector {
    Id(Uuid),
    Number(i32),
}

pub(super) async fn delete_run(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
) -> Result<DeleteRunOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome = delete_run_tx(&mut tx, request_id, run_id, None).await?;
    tx.commit().await?;
    Ok(outcome)
}

impl PgCoreControlStore {
    pub async fn delete_authorized_run(
        &self,
        request_id: &str,
        principal: &session_api_authority::SessionApiPrincipal,
        lab_id: Uuid,
        selector: RunDeletionSelector,
    ) -> Result<DeleteRunOutcome, StoreError> {
        use session_api_authority::SessionApiPrincipal;
        if matches!(
            principal,
            SessionApiPrincipal::Action { .. } | SessionApiPrincipal::ManagedAgent { .. }
        ) {
            return Err(StoreError::Forbidden(
                "DeleteRun requires a human user or external API key".into(),
            ));
        }
        let identity = ExternalCommandIdentity::for_caller(
            principal,
            request_id,
            "delete_run",
            lab_id.to_string(),
            serde_json::json!({"lab_id": lab_id, "selector": selector}),
        )?;
        let mut tx = self.pool().begin().await?;
        let receipt = external_command_replay_tx(&mut tx, &identity).await?;
        if let SessionApiPrincipal::Human { user_id } = principal {
            super::lab_access::lock_user_principal_tx(&mut tx, *user_id).await?;
        }
        let user_id = session_api_authority::authorize_lab_tx(
            &mut tx,
            self.authorization(),
            principal,
            lab_id,
            athena_core_control::LabAction::DeleteRuns,
        )
        .await?
        .principal_user_id;
        if let Some(receipt) = receipt {
            tx.commit().await?;
            return decode_delete_run_outcome(&receipt.result);
        }
        let (requested_id, run_number) = match selector {
            RunDeletionSelector::Id(id) => (Some(id), None),
            RunDeletionSelector::Number(number) => (None, Some(number)),
        };
        let run_id = sqlx::query_scalar!(
            "SELECT id FROM runs WHERE lab_id = $1 AND (id = $2 OR run_number = $3)",
            lab_id,
            requested_id,
            run_number,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StoreError::Validation("Run not found in this lab".into()))?;
        let outcome = delete_run_tx(&mut tx, request_id, run_id, Some(&identity)).await?;
        sqlx::query!(
            "INSERT INTO audit_logs \
               (id, user_id, lab_id, action, resource_type, resource_id, created_at) \
             VALUES ($1, $2, $3, 'run.delete', 'run', $4, now())",
            Uuid::new_v4(),
            user_id,
            lab_id,
            run_id.to_string(),
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn bulk_delete_runs_as_user(
        &self,
        request_id: &str,
        user_id: Uuid,
        run_ids: Vec<Uuid>,
    ) -> Result<DeleteRunOutcome, StoreError> {
        let mut run_ids = run_ids;
        run_ids.sort();
        run_ids.dedup();
        let batch_identity = ExternalCommandIdentity::new(
            request_id,
            "bulk_delete_runs",
            "runs".to_string(),
            ExternalCommandPrincipal::human(user_id),
            serde_json::json!({"run_ids": run_ids}),
        )?;
        let mut tx = self.pool().begin().await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &batch_identity).await? {
            tx.commit().await?;
            return decode_delete_run_outcome(&receipt.result);
        }
        super::lab_access::lock_user_principal_tx(&mut tx, user_id).await?;
        let mut replayed = std::collections::BTreeSet::new();
        for run_id in &run_ids {
            if idempotent_delete_run_replay(&mut tx, request_id, *run_id, Some(user_id))
                .await?
                .is_some()
            {
                replayed.insert(*run_id);
            }
        }
        let live_ids = run_ids
            .iter()
            .copied()
            .filter(|run_id| !replayed.contains(run_id))
            .collect::<Vec<_>>();
        let authority = sqlx::query!(
            r#"
            SELECT run.id, run.lab_id
            FROM runs run
            WHERE run.id = ANY($1)
            ORDER BY run.id
            "#,
            &live_ids,
        )
        .fetch_all(&mut *tx)
        .await?;
        let authorized_ids = authority.iter().map(|row| row.id).collect::<Vec<_>>();
        if authorized_ids.len() != live_ids.len()
            || authorized_ids
                .iter()
                .any(|run_id| !live_ids.contains(run_id))
        {
            return Err(StoreError::Forbidden(
                "You do not have access to every requested Run".to_string(),
            ));
        }
        let mut lab_ids = authority.iter().map(|row| row.lab_id).collect::<Vec<_>>();
        lab_ids.sort();
        lab_ids.dedup();
        for lab_id in lab_ids {
            super::lab_access::require_lab_access_tx(
                &mut tx,
                self.authorization(),
                lab_id,
                user_id,
                athena_core_control::LabAction::DeleteRuns,
            )
            .await?;
        }
        let outcome = bulk_delete_runs_tx(&mut tx, request_id, &run_ids, Some(user_id)).await?;
        record_external_command_receipt_tx(
            &mut tx,
            &batch_identity,
            None,
            encode_delete_run_outcome(&outcome)?,
        )
        .await?;
        for row in authority {
            sqlx::query!(
                "INSERT INTO audit_logs \
                   (id, user_id, lab_id, action, resource_type, resource_id, created_at) \
                 VALUES ($1, $2, $3, 'run.delete', 'run', $4, now())",
                Uuid::new_v4(),
                user_id,
                row.lab_id,
                row.id.to_string(),
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(outcome)
    }
}

pub(super) async fn bulk_delete_runs(
    pool: &PgPool,
    request_id: &str,
    run_ids: Vec<Uuid>,
) -> Result<DeleteRunOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome = bulk_delete_runs_tx(&mut tx, request_id, &run_ids, None).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(super) async fn delete_lab_with_terminal_runs(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    user_id: Uuid,
    lab_id: Uuid,
    storage_delete_not_before: DateTime<Utc>,
) -> Result<DeleteRunOutcome, StoreError> {
    delete_lab_with_terminal_runs_for_principal(
        pool,
        authorization,
        &super::authorization::ApiCallerPrincipal::HumanUser(user_id),
        lab_id,
        storage_delete_not_before,
    )
    .await
}

pub(super) async fn delete_lab_with_terminal_runs_for_principal(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    caller: &super::authorization::ApiCallerPrincipal,
    lab_id: Uuid,
    storage_delete_not_before: DateTime<Utc>,
) -> Result<DeleteRunOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1 FOR UPDATE", lab_id,)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StoreError::Forbidden("You do not have access to this lab".to_string()))?;
    super::authorization::authorize_principal_lab_delete_tx(
        &mut tx,
        authorization,
        caller,
        lab_id,
        team_id,
    )
    .await?;

    let run_ids = sqlx::query_scalar!(
        r#"
        SELECT id
        FROM runs
        WHERE lab_id = $1
        ORDER BY id
        "#,
        lab_id,
    )
    .fetch_all(&mut *tx)
    .await?;
    let has_active_obligations = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM runs run
            LEFT JOIN run_preparations preparation ON preparation.run_id = run.id
            LEFT JOIN execution_attempts attempt ON attempt.run_id = run.id
            WHERE run.lab_id = $1
              AND (
                run.status NOT IN ('succeeded', 'failed', 'killed')
                OR preparation.phase NOT IN ('completed', 'failed')
                OR attempt.status IN (
                    'pending', 'pending_placement', 'context_pending',
                    'dispatched', 'running', 'killing'
                )
              )
        ) AS "exists!"
        "#,
        lab_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    if has_active_obligations {
        return Err(StoreError::Conflict(
            "Lab deletion requires all Runs, preparations, and attempts to be terminal".to_string(),
        ));
    }
    super::kubernetes_dispatches::prepare_lab_deletion_tx(&mut tx, lab_id).await?;
    // The entire Lab identity is disappearing, so no public launch key can
    // remain addressable. Remove both live receipts and tombstones before any
    // Run lock, preserving launch-ledger -> Run ordering.
    super::public_run_launch::delete_scoped_lab_launches_tx(&mut tx, &[lab_id]).await?;
    let outcome = if run_ids.is_empty() {
        aggregate_delete_run_outcomes(&[])
    } else {
        bulk_delete_runs_tx(&mut tx, &format!("delete-lab:{lab_id}"), &run_ids, None).await?
    };
    let storage_usage = super::storage_usage::lock_team_storage_usage_tx(&mut tx, team_id).await?;
    super::storage_usage::enqueue_lab_managed_storage_deletions_tx(
        &mut tx,
        &storage_usage,
        lab_id,
        storage_delete_not_before,
    )
    .await?;
    sqlx::query!("DELETE FROM labs WHERE id = $1", lab_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(super) async fn bulk_delete_runs_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_ids: &[Uuid],
    principal_user_id: Option<Uuid>,
) -> Result<DeleteRunOutcome, StoreError> {
    let mut run_ids = run_ids.to_vec();
    run_ids.sort();
    run_ids.dedup();
    validate_bulk_delete_runs_tx(tx, request_id, &run_ids, principal_user_id).await?;
    let ordered_run_ids = sqlx::query_scalar!(
        r#"
        WITH RECURSIVE ancestry AS (
            SELECT run.id, run.parent_run_id, 0::bigint AS depth
            FROM runs run
            WHERE run.id = ANY($1)
            UNION ALL
            SELECT child.id, child.parent_run_id, ancestry.depth + 1
            FROM runs child
            JOIN ancestry ON child.parent_run_id = ancestry.id
            WHERE child.id = ANY($1)
        )
        SELECT id AS "id!"
        FROM ancestry
        GROUP BY id
        ORDER BY MAX(depth) DESC, id
        "#,
        &run_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    let locked_policy_run_ids = sqlx::query_scalar!(
        r#"
        SELECT run_id AS "run_id!"
        FROM run_policy_state
        WHERE run_id = ANY($1)
        ORDER BY run_id
        FOR UPDATE
        "#,
        &run_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    // Launch replay owns launch-ledger -> Run ordering. Tombstone those
    // identities while the policy fences are held but before taking any Run
    // lock. Any later validation error rolls the tombstones back with the
    // deletion transaction.
    for run_id in &locked_policy_run_ids {
        super::public_run_launch::tombstone_deleted_run_launches_tx(tx, *run_id).await?;
    }
    // Action-scoped child mutations lock their parent Run before the target
    // child Run. Lock the selected deletion graph in the same canonical order,
    // while retaining child-first order for the actual deletes below.
    let locked_run_ids =
        super::run_locking::lock_run_set_parent_first_tx(tx, &ordered_run_ids).await?;
    if locked_policy_run_ids.len() != locked_run_ids.len() {
        return Err(StoreError::Conflict(
            "Run policy state is missing for bulk deletion".to_string(),
        ));
    }
    let team_ids: Vec<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT labs.team_id AS "team_id!"
        FROM runs
        JOIN labs ON labs.id = runs.lab_id
        WHERE runs.id = ANY($1)
        "#,
        &run_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    super::storage_usage::lock_team_storage_usages_tx(tx, team_ids).await?;

    let mut outcomes = Vec::with_capacity(run_ids.len());
    for run_id in &ordered_run_ids {
        let identity = principal_user_id
            .map(|user_id| delete_run_identity(request_id, *run_id, user_id))
            .transpose()?;
        outcomes.push(delete_run_tx(tx, request_id, *run_id, identity.as_ref()).await?);
    }
    for run_id in run_ids
        .iter()
        .filter(|run_id| !ordered_run_ids.contains(run_id))
    {
        let identity = principal_user_id
            .map(|user_id| delete_run_identity(request_id, *run_id, user_id))
            .transpose()?;
        outcomes.push(delete_run_tx(tx, request_id, *run_id, identity.as_ref()).await?);
    }
    Ok(aggregate_delete_run_outcomes(&outcomes))
}

async fn count_run_child_rows(
    tx: &mut Transaction<'_, Postgres>,
    table_name: &'static str,
    run_id: Uuid,
) -> Result<i64, StoreError> {
    let count: i64 = match table_name {
        "artifacts" => {
            sqlx::query_scalar!(
                "SELECT COUNT(*)::bigint AS \"count!\" FROM artifacts WHERE run_id = $1",
                run_id,
            )
            .fetch_one(&mut **tx)
            .await?
        }
        "execution_attempts" => {
            sqlx::query_scalar!(
                "SELECT COUNT(*)::bigint AS \"count!\" FROM execution_attempts WHERE run_id = $1",
                run_id,
            )
            .fetch_one(&mut **tx)
            .await?
        }
        "gates" => {
            sqlx::query_scalar!(
                "SELECT COUNT(*)::bigint AS \"count!\" FROM gates WHERE run_id = $1",
                run_id,
            )
            .fetch_one(&mut **tx)
            .await?
        }
        _ => unreachable!("run child row table must be known"),
    };
    Ok(count)
}

async fn count_run_events(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"count!\" FROM events WHERE run_id = $1",
        run_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(Into::into)
}

async fn run_managed_runtime_call_input_references(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Vec<(Uuid, String, i64)>, StoreError> {
    let rows: Vec<(Uuid, String, i64)> = sqlx::query!(
        r#"
        SELECT uploads.lab_id,
               uploads.expected_content_hash AS "content_hash!",
               COUNT(*) AS "ref_count!"
        FROM runtime_call_input_uploads input
        JOIN artifact_uploads uploads ON uploads.id = input.upload_id
        JOIN execution_attempts parent
          ON parent.id = input.parent_execution_attempt_id
        WHERE parent.run_id = $1
          AND input.value_ref IS NOT NULL
          AND uploads.status = 'finalized'
        GROUP BY uploads.lab_id, uploads.expected_content_hash
        "#,
        run_id,
    )
    .fetch_all(&mut **tx)
    .await?
    .into_iter()
    .map(|row| (row.lab_id, row.content_hash, row.ref_count))
    .collect();
    Ok(rows)
}

async fn validate_bulk_delete_runs_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_ids: &[Uuid],
    principal_user_id: Option<Uuid>,
) -> Result<(), StoreError> {
    for run_id in run_ids {
        if idempotent_delete_run_replay(tx, request_id, *run_id, principal_user_id)
            .await?
            .is_some()
        {
            continue;
        }
        let Some(status) = sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", *run_id)
            .fetch_optional(&mut **tx)
            .await?
        else {
            if idempotent_delete_run_replay(tx, request_id, *run_id, principal_user_id)
                .await?
                .is_some()
            {
                continue;
            }
            return Err(StoreError::NotFound {
                entity: "Run",
                id: *run_id,
            });
        };
        let status = parse_run_status(&status).ok_or_else(|| {
            StoreError::Conflict(format!("run {run_id} has invalid status {status}"))
        })?;
        if !status.is_terminal() {
            return Err(StoreError::Conflict(format!(
                "Can only delete runs in terminal status (succeeded/failed/killed), got '{}'",
                run_status_wire(status)
            )));
        }
    }
    Ok(())
}

async fn delete_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    identity: Option<&ExternalCommandIdentity>,
) -> Result<DeleteRunOutcome, StoreError> {
    if let Some(outcome) = replay_delete_run_command(tx, request_id, run_id, identity).await? {
        return Ok(outcome);
    }

    let applied_sequence = lock_run_policy_deletion_barrier_tx(tx, run_id).await?;
    // A replaying launch locks its durable ledger before validating the Run.
    // Preserve that order here; rollback restores this provisional tombstone
    // if any deletion fence below rejects the command.
    super::public_run_launch::tombstone_deleted_run_launches_tx(tx, run_id).await?;
    let row = sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(status) = row else {
        if let Some(outcome) = replay_delete_run_command(tx, request_id, run_id, identity).await? {
            return Ok(outcome);
        }
        return Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        });
    };
    let status = parse_run_status(&status)
        .ok_or_else(|| StoreError::Conflict(format!("run {run_id} has invalid status {status}")))?;
    if !status.is_terminal() {
        return Err(StoreError::Conflict(format!(
            "Can only delete runs in terminal status (succeeded/failed/killed), got '{}'",
            run_status_wire(status)
        )));
    }
    require_policy_head_settled_tx(tx, run_id, applied_sequence).await?;
    require_no_retained_descendants_tx(tx, run_id).await?;

    let ownership: Option<(Uuid, Uuid)> = sqlx::query!(
        r#"
        SELECT runs.lab_id, labs.team_id
        FROM runs
        JOIN labs ON runs.lab_id = labs.id
        WHERE runs.id = $1
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(|row| (row.lab_id, row.team_id));

    let event_count = count_run_events(tx, run_id).await?;
    let execution_attempt_count = count_run_child_rows(tx, "execution_attempts", run_id).await?;
    let gate_count = count_run_child_rows(tx, "gates", run_id).await?;

    let (lab_id, team_id) = ownership.ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    // Serialize retention and content accounting with publication. Inputs and
    // outputs can keep values alive after their producer Run is removed.
    super::storage_usage::lock_team_storage_usage_tx(tx, team_id).await?;
    let mut managed_references = run_managed_runtime_call_input_references(tx, run_id).await?;
    let input_refs = sqlx::query!(
        r#"SELECT upload.lab_id, upload.expected_content_hash AS "content_hash!", COUNT(*) AS "ref_count!"
        FROM run_input_lineage input JOIN artifact_uploads upload ON upload.id = input.upload_id
        WHERE input.run_id = $1 GROUP BY upload.lab_id, upload.expected_content_hash"#,
        run_id,
    ).fetch_all(&mut **tx).await?;
    managed_references.extend(
        input_refs
            .into_iter()
            .map(|row| (row.lab_id, row.content_hash, row.ref_count)),
    );
    let prepared_input_refs = sqlx::query!(
        r#"SELECT upload.lab_id, upload.expected_content_hash AS "content_hash!", COUNT(*) AS "ref_count!"
        FROM execution_input_lineage input
        JOIN execution_attempts attempt ON attempt.id = input.execution_attempt_id
        JOIN artifact_uploads upload ON upload.id = input.upload_id
        WHERE attempt.run_id = $1
        GROUP BY upload.lab_id, upload.expected_content_hash"#,
        run_id,
    ).fetch_all(&mut **tx).await?;
    managed_references.extend(
        prepared_input_refs
            .into_iter()
            .map(|row| (row.lab_id, row.content_hash, row.ref_count)),
    );
    super::artifacts_write::release_managed_blob_references_tx(tx, team_id, managed_references)
        .await?;
    sqlx::query!("DELETE FROM runs WHERE id = $1", run_id)
        .execute(&mut **tx)
        .await?;

    let artifact_count =
        super::retained_run_values::collect_unreferenced_tx(tx, lab_id, team_id).await?;
    let outcome = DeleteRunOutcome {
        deleted_runs: 1,
        deleted_events: count_to_u32(event_count),
        deleted_artifacts: count_to_u32(artifact_count),
        deleted_execution_attempts: count_to_u32(execution_attempt_count),
        deleted_gates: count_to_u32(gate_count),
        idempotent_replay: false,
        notifications: vec![super::run_notifications::deleted(lab_id, run_id)],
    };
    record_delete_run_idempotency(tx, request_id, run_id, identity, &outcome).await?;
    Ok(outcome)
}

async fn lock_run_policy_deletion_barrier_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT applied_sequence
        FROM run_policy_state
        WHERE run_id = $1
        FOR UPDATE
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("Run policy state is missing".to_string()))
}

async fn require_policy_head_settled_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    applied_sequence: i64,
) -> Result<(), StoreError> {
    let head = sqlx::query!(
        "SELECT available_sequence, policy_pending \
         FROM run_event_heads WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("Run event head is missing".to_string()))?;
    if head.policy_pending || applied_sequence < head.available_sequence {
        return Err(StoreError::Conflict(
            "Run policy evaluation must settle before deletion".to_string(),
        ));
    }
    let blocker = sqlx::query!(
        r#"
        WITH firings AS MATERIALIZED (
            SELECT f.id FROM gates g JOIN gate_firings f ON f.gate_id = g.id WHERE g.run_id = $1
        )
        SELECT firing_id AS "firing_id!", destination AS "destination?", action_index AS "action_index?"
        FROM (
            SELECT f.id AS firing_id, d.run_id AS destination, d.action_index, 0 AS priority
            FROM firings f JOIN gate_run_action_deliveries d ON d.gate_firing_id = f.id
            WHERE d.status = 'pending'
            UNION ALL
            SELECT f.id, r.run_id, NULL, 1
            FROM firings f JOIN gate_firing_open_reviews r ON r.gate_firing_id = f.id
            UNION ALL
            SELECT f.id, NULL, a.action_index, 2
            FROM firings f JOIN gate_firing_actions a ON a.gate_firing_id = f.id
            WHERE a.action = 'webhook' AND a.status = 'pending'
        ) work ORDER BY priority, destination, firing_id, action_index LIMIT 1"#,
        run_id,
    ).fetch_optional(&mut **tx).await?;
    if let Some(blocker) = blocker {
        let reason = match (blocker.destination, blocker.action_index) {
            (Some(target), Some(_)) => {
                format!("Gate action deliveries must settle on target Run {target}")
            }
            (Some(target), None) => format!("Target Run {target} has an outstanding gate review"),
            (None, Some(index)) => {
                format!("Webhook delivery {}:{index} must settle", blocker.firing_id)
            }
            (None, None) => {
                return Err(StoreError::Internal(
                    "gate deletion blocker has no destination or action".into(),
                ))
            }
        };
        return Err(StoreError::Conflict(format!(
            "{reason} before deleting source Run {run_id}"
        )));
    }
    Ok(())
}

async fn require_no_retained_descendants_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<(), StoreError> {
    let has_descendants = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM runs WHERE parent_run_id = $1) AS \"exists!\"",
        run_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if has_descendants {
        return Err(StoreError::Conflict(
            "Delete retained descendant Runs before deleting their parent".to_string(),
        ));
    }
    Ok(())
}

fn aggregate_delete_run_outcomes(outcomes: &[DeleteRunOutcome]) -> DeleteRunOutcome {
    let mut aggregate = DeleteRunOutcome {
        deleted_runs: 0,
        deleted_events: 0,
        deleted_artifacts: 0,
        deleted_execution_attempts: 0,
        deleted_gates: 0,
        idempotent_replay: true,
        notifications: Vec::new(),
    };
    for outcome in outcomes {
        aggregate.deleted_runs = aggregate.deleted_runs.saturating_add(outcome.deleted_runs);
        aggregate.deleted_events = aggregate
            .deleted_events
            .saturating_add(outcome.deleted_events);
        aggregate.deleted_artifacts = aggregate
            .deleted_artifacts
            .saturating_add(outcome.deleted_artifacts);
        aggregate.deleted_execution_attempts = aggregate
            .deleted_execution_attempts
            .saturating_add(outcome.deleted_execution_attempts);
        aggregate.deleted_gates = aggregate
            .deleted_gates
            .saturating_add(outcome.deleted_gates);
        aggregate.idempotent_replay = aggregate.idempotent_replay && outcome.idempotent_replay;
        aggregate
            .notifications
            .extend(outcome.notifications.iter().cloned());
    }
    aggregate
}

fn delete_run_identity(
    request_id: &str,
    run_id: Uuid,
    user_id: Uuid,
) -> Result<ExternalCommandIdentity, StoreError> {
    ExternalCommandIdentity::new(
        request_id,
        "delete_run",
        run_id.to_string(),
        ExternalCommandPrincipal::human(user_id),
        serde_json::json!({"run_id": run_id}),
    )
}

async fn idempotent_delete_run_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    principal_user_id: Option<Uuid>,
) -> Result<Option<DeleteRunOutcome>, StoreError> {
    let identity = principal_user_id
        .map(|user_id| delete_run_identity(request_id, run_id, user_id))
        .transpose()?;
    replay_delete_run_command(tx, request_id, run_id, identity.as_ref()).await
}

async fn replay_delete_run_command(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    identity: Option<&ExternalCommandIdentity>,
) -> Result<Option<DeleteRunOutcome>, StoreError> {
    if let Some(identity) = identity {
        return external_command_replay_tx(tx, identity)
            .await?
            .map(|receipt| decode_delete_run_outcome(&receipt.result))
            .transpose();
    }
    let command_scope = run_id.to_string();
    let result: Option<serde_json::Value> = sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'delete_run'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    result
        .map(|raw| decode_delete_run_outcome(&raw))
        .transpose()
}

async fn record_delete_run_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    identity: Option<&ExternalCommandIdentity>,
    outcome: &DeleteRunOutcome,
) -> Result<(), StoreError> {
    if let Some(identity) = identity {
        return record_external_command_receipt_tx(
            tx,
            identity,
            None,
            encode_delete_run_outcome(outcome)?,
        )
        .await;
    }
    let command_scope = run_id.to_string();
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'delete_run', $2, NULL, $3, $4)
        "#,
        request_id,
        command_scope,
        encode_delete_run_outcome(outcome)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteRunReceipt {
    deleted_runs: u32,
    deleted_events: u32,
    deleted_artifacts: u32,
    deleted_execution_attempts: u32,
    deleted_gates: u32,
}

fn encode_delete_run_outcome(outcome: &DeleteRunOutcome) -> Result<serde_json::Value, StoreError> {
    encode_receipt(&DeleteRunReceipt {
        deleted_runs: outcome.deleted_runs,
        deleted_events: outcome.deleted_events,
        deleted_artifacts: outcome.deleted_artifacts,
        deleted_execution_attempts: outcome.deleted_execution_attempts,
        deleted_gates: outcome.deleted_gates,
    })
}

fn decode_delete_run_outcome(raw: &serde_json::Value) -> Result<DeleteRunOutcome, StoreError> {
    let receipt: DeleteRunReceipt = decode_receipt(raw)?;
    Ok(DeleteRunOutcome {
        deleted_runs: receipt.deleted_runs,
        deleted_events: receipt.deleted_events,
        deleted_artifacts: receipt.deleted_artifacts,
        deleted_execution_attempts: receipt.deleted_execution_attempts,
        deleted_gates: receipt.deleted_gates,
        idempotent_replay: true,
        notifications: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bulk_outcome_preserves_each_committed_delete_notification() {
        let lab_id = Uuid::new_v4();
        let first_run_id = Uuid::new_v4();
        let second_run_id = Uuid::new_v4();
        let outcomes = [
            DeleteRunOutcome {
                deleted_runs: 1,
                deleted_events: 0,
                deleted_artifacts: 0,
                deleted_execution_attempts: 0,
                deleted_gates: 0,
                idempotent_replay: false,
                notifications: vec![super::super::run_notifications::deleted(
                    lab_id,
                    first_run_id,
                )],
            },
            DeleteRunOutcome {
                deleted_runs: 1,
                deleted_events: 0,
                deleted_artifacts: 0,
                deleted_execution_attempts: 0,
                deleted_gates: 0,
                idempotent_replay: false,
                notifications: vec![super::super::run_notifications::deleted(
                    lab_id,
                    second_run_id,
                )],
            },
        ];

        let aggregate = aggregate_delete_run_outcomes(&outcomes);
        assert_eq!(
            aggregate.notifications,
            vec![
                super::super::run_notifications::deleted(lab_id, first_run_id),
                super::super::run_notifications::deleted(lab_id, second_run_id),
            ]
        );
        assert!(!aggregate.idempotent_replay);
    }

    #[test]
    fn encodes_delete_run_outcome_for_idempotent_replay() {
        let outcome = DeleteRunOutcome {
            deleted_runs: 1,
            deleted_events: 12,
            deleted_artifacts: 3,
            deleted_execution_attempts: 9,
            deleted_gates: 2,
            idempotent_replay: false,
            notifications: vec![super::run_notifications::deleted(
                Uuid::new_v4(),
                Uuid::new_v4(),
            )],
        };

        let encoded = encode_delete_run_outcome(&outcome).unwrap();
        assert_eq!(encoded["deleted_events"], 12);

        let decoded = decode_delete_run_outcome(&encoded).unwrap();
        assert_eq!(decoded.deleted_runs, outcome.deleted_runs);
        assert_eq!(decoded.deleted_events, outcome.deleted_events);
        assert_eq!(decoded.deleted_artifacts, outcome.deleted_artifacts);
        assert_eq!(
            decoded.deleted_execution_attempts,
            outcome.deleted_execution_attempts
        );
        assert_eq!(decoded.deleted_gates, outcome.deleted_gates);
        assert!(decoded.idempotent_replay);
        assert!(decoded.notifications.is_empty());
    }
}
