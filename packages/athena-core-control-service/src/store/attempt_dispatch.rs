use super::*;

pub(super) async fn queue_prepared_attempt(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
    compute_pool_id: Uuid,
    update: PreparedAttemptQueueUpdate,
) -> Result<AttemptTransitionOutcome, StoreError> {
    if !has_executable_environment(update.executable_environment.as_ref()) {
        let attempt = get_queue_attempt(pool, execution_attempt_id).await?;
        if attempt.status == AttemptStatus::Failed {
            return Ok(AttemptTransitionOutcome {
                execution_attempt_id,
                run_id: attempt.run_id,
                node_id: attempt.node_id,
                attempt_number: attempt.attempt_number,
                status: AttemptStatus::Failed,
                idempotent_replay: false,
            });
        }
        return attempt_transitions::transition_attempt_status(
            pool,
            authority,
            request_id,
            attempt.run_id,
            &attempt.node_id,
            attempt.attempt_number,
            attempt.status,
            AttemptStatus::Failed,
            AttemptStatusUpdate {
                error_message: Some(format!(
                    "Node '{}' is missing an executable environment",
                    attempt.node_id
                )),
                resolution: None,
                effective_cache_key: None,
                outputs: Vec::new(),
                workspace_id: None,
                compute_endpoint_id: None,
                compute_pool_id: Some(compute_pool_id),
                clear_dispatch_claim: false,
            },
        )
        .await;
    }

    mark_attempt_pending_placement(
        pool,
        authority,
        request_id,
        execution_attempt_id,
        compute_pool_id,
        AttemptPlacementUpdate {
            input_uploads: update.input_uploads,
            input_sources: update.input_sources,
            effective_cache_key: update.effective_cache_key,
            node_config: update.node_config,
            node_inputs: update.node_inputs,
            node_environment: update.node_environment,
            placement_backends: update.placement_backends,
            queue_timeout_seconds: update.queue_timeout_seconds,
            priority: update.priority,
            error_message: update.error_message,
        },
    )
    .await
}

pub(super) async fn mark_attempt_pending_placement(
    pool: &PgPool,
    authority: RunMutationAuthority,
    request_id: &str,
    execution_attempt_id: Uuid,
    compute_pool_id: Uuid,
    update: AttemptPlacementUpdate,
) -> Result<AttemptTransitionOutcome, StoreError> {
    let command_scope = attempt_id_command_scope("pending_placement", execution_attempt_id);
    let mut tx = authority
        .begin_for_attempt(pool, execution_attempt_id)
        .await?;
    super::compute_pools::lock_active_compute_pool_tx(&mut tx, compute_pool_id).await?;
    if let Some(outcome) = idempotent_attempt_command_replay(
        &mut tx,
        request_id,
        "mark_attempt_pending_placement",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(outcome);
    }

    let observed_run_id = sqlx::query_scalar!(
        "SELECT run_id FROM execution_attempts WHERE id = $1",
        execution_attempt_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: execution_attempt_id,
    })?;
    super::run_locking::lock_run_storage_tx(&mut tx, observed_run_id).await?;

    let row = sqlx::query!(
        r#"
        SELECT run_id, node_id, attempt_number, status, queue_timeout_s
        FROM execution_attempts
        WHERE id = $1
        FOR UPDATE
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let run_id = row.run_id;
    let node_id = row.node_id;
    let db_attempt_number = row.attempt_number;
    let current_status = row.status;
    let current_queue_timeout = row.queue_timeout_s;
    let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {current_status}"
        ))
    })?;
    athena_core_control::transition_attempt_status(current_status, AttemptStatus::PendingPlacement)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;

    let now = Utc::now();
    let queue_timeout_seconds = update
        .queue_timeout_seconds
        .unwrap_or(current_queue_timeout);
    let queue_expires_at = now + Duration::seconds(i64::from(queue_timeout_seconds));
    let node_environment_for_event = update.node_environment.clone();
    let placement_backends_for_event = update.placement_backends.clone();
    let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
        .fetch_one(&mut *tx)
        .await?;
    let inputs = execution_inputs::decode_inputs(
        update
            .node_inputs
            .as_ref()
            .ok_or_else(|| StoreError::Conflict("prepared attempt is missing inputs".into()))?,
    )?;
    execution_inputs::consume_prepared_uploads_tx(
        &mut tx,
        lab_id,
        execution_attempt_id,
        &inputs,
        &update.input_uploads,
        &update.input_sources,
    )
    .await?;
    let values = execution_inputs::resolve_inputs_tx(&mut tx, lab_id, &inputs).await?;
    let input_artifact_ids = string_array_json(execution_inputs::artifact_ids(&values));
    let placement_backends = optional_execution_backend_array_json(update.placement_backends);
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'pending_placement',
            compute_pool_id = $2,
            effective_cache_key = $3,
            input_artifact_ids = $4,
            node_config = $5,
            node_inputs = $6,
            node_environment = $7,
            placement_backends = COALESCE($8, placement_backends),
            queue_timeout_s = $9,
            priority = COALESCE($10, priority),
            enqueued_at = $11,
            queue_expires_at = $12,
            error_message = $13,
            claimed_at = NULL,
            lease_expires_at = NULL,
            dispatch_id = NULL,
            dispatch_token = NULL,
            claimed_connection_generation = NULL,
            compute_endpoint_id = NULL,
            workspace_id = NULL,
            compute_endpoint_backend_id = NULL,
            backend_handle = NULL,
            resource_allocation = NULL,
            last_observed_at = $11
        WHERE id = $1
        "#,
        execution_attempt_id,
        compute_pool_id,
        update.effective_cache_key,
        input_artifact_ids,
        update.node_config,
        update.node_inputs,
        update.node_environment,
        placement_backends,
        queue_timeout_seconds,
        update.priority,
        now,
        queue_expires_at,
        update.error_message,
    )
    .execute(&mut *tx)
    .await?;
    create_placement_queue_depth_event(
        &mut tx,
        execution_attempt_id,
        run_id,
        &node_id,
        compute_pool_id,
        node_environment_for_event.as_ref(),
        &placement_backends_for_event,
        now,
        queue_expires_at,
    )
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "mark_attempt_pending_placement",
        &command_scope,
        run_id,
        AttemptStatus::PendingPlacement,
        now,
    )
    .await?;
    tx.commit().await?;
    Ok(AttemptTransitionOutcome {
        execution_attempt_id,
        run_id,
        node_id,
        attempt_number: attempt_number_u32(execution_attempt_id, db_attempt_number)?,
        status: AttemptStatus::PendingPlacement,
        idempotent_replay: false,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct QueueAttempt {
    run_id: Uuid,
    node_id: String,
    attempt_number: u32,
    status: AttemptStatus,
}

async fn get_queue_attempt(
    pool: &PgPool,
    execution_attempt_id: Uuid,
) -> Result<QueueAttempt, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT run_id, node_id, attempt_number, status
        FROM execution_attempts
        WHERE id = $1
        "#,
        execution_attempt_id,
    )
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let run_id = row.run_id;
    let node_id = row.node_id;
    let db_attempt_number = row.attempt_number;
    let status = row.status;
    let status = parse_attempt_status(&status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {status}"
        ))
    })?;
    Ok(QueueAttempt {
        run_id,
        node_id,
        attempt_number: attempt_number_u32(execution_attempt_id, db_attempt_number)?,
        status,
    })
}

fn has_executable_environment(node_environment: Option<&serde_json::Value>) -> bool {
    node_environment
        .and_then(serde_json::Value::as_object)
        .map(|environment| !environment.is_empty())
        .unwrap_or(false)
}

/// Admit an endpoint/backend-owned dispatch while holding the same transaction
/// that persists its claim. Poll-time counts are useful for candidate
/// budgeting, but only this endpoint-scoped lock makes the limit authoritative
/// across control-api replicas.
async fn enforce_compute_endpoint_dispatch_capacity_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
    claim: &AttemptDispatchClaim,
) -> Result<Option<AttemptDispatchDeferral>, StoreError> {
    let runtime_call = sqlx::query!(
        r#"
        SELECT attempt.runtime_call_id,
               call.state AS "state?",
               call.cancel_requested_at
        FROM execution_attempts attempt
        LEFT JOIN runtime_calls call
          ON call.id = attempt.runtime_call_id
        WHERE attempt.id = $1
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: execution_attempt_id,
    })?;
    if let Some(call_id) = runtime_call.runtime_call_id {
        let state = runtime_call.state.as_deref().ok_or_else(|| {
            StoreError::Internal(format!(
                "attempt {execution_attempt_id} has missing runtime call {call_id}"
            ))
        })?;
        let state = athena_core_control::RuntimeCallState::parse(state)
            .map_err(|error| StoreError::Internal(error.to_string()))?;
        if state.is_terminal() || runtime_call.cancel_requested_at.is_some() {
            return Ok(Some(AttemptDispatchDeferral::RuntimeCallInactive));
        }
    }

    let compute_endpoint_backend_id = claim.compute_endpoint_backend_id;
    let compute_endpoint_id = claim.compute_endpoint_id.ok_or_else(|| {
        StoreError::Internal("runner dispatch requires a compute endpoint".to_string())
    })?;
    let capacity_scope = format!(
        "attempt-dispatch-capacity:{compute_endpoint_id}:{}",
        claim.claimed_connection_generation
    );
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        capacity_scope
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("attempt-resource-allocation:{compute_endpoint_backend_id}")
    )
    .execute(&mut **tx)
    .await?;

    let row = sqlx::query!(
        "SELECT endpoint.compute_pool_id, endpoint.id AS compute_endpoint_id, \
                backend.backend, endpoint.connection_generation, \
                endpoint.status AS endpoint_status, backend.status AS backend_status, \
                endpoint.worker_limit, backend.lane_limit \
         FROM compute_endpoint_backends backend \
         JOIN compute_endpoints endpoint ON endpoint.id = backend.compute_endpoint_id \
         WHERE backend.id = $1 FOR SHARE OF endpoint, backend",
        compute_endpoint_backend_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ComputeEndpointBackend",
        id: compute_endpoint_backend_id,
    })?;
    let compute_pool_id = row.compute_pool_id;
    let persisted_endpoint_id = row.compute_endpoint_id;
    let backend = ExecutionBackend::parse(&row.backend).ok_or_else(|| {
        StoreError::Internal(format!(
            "stored compute backend '{}' is invalid",
            row.backend
        ))
    })?;
    let connection_generation = row.connection_generation;
    let endpoint_status = row.endpoint_status;
    let backend_status = row.backend_status;
    let worker_limit = row.worker_limit;
    let lane_limit = row.lane_limit;
    if claim.compute_pool_id != compute_pool_id
        || compute_endpoint_id != persisted_endpoint_id
        || claim.execution_backend != backend
        || Some(claim.claimed_connection_generation) != connection_generation
        || endpoint_status != "connected"
        || backend_status != "connected"
    {
        return Ok(Some(AttemptDispatchDeferral::EndpointChanged));
    }

    let worker_active: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM execution_attempts \
         WHERE status IN ('dispatched', 'running', 'killing') \
           AND dispatch_id IS NOT NULL \
           AND compute_endpoint_id = $1 \
           AND claimed_connection_generation = $2",
        compute_endpoint_id,
        claim.claimed_connection_generation
    )
    .fetch_one(&mut **tx)
    .await?;
    let lane_active: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM execution_attempts \
         WHERE status IN ('dispatched', 'running', 'killing') \
           AND dispatch_id IS NOT NULL \
           AND compute_endpoint_backend_id = $1",
        compute_endpoint_backend_id
    )
    .fetch_one(&mut **tx)
    .await?;

    if worker_limit.is_some_and(|limit| worker_active >= i64::from(limit))
        || lane_limit.is_some_and(|limit| lane_active >= i64::from(limit))
    {
        return Ok(Some(AttemptDispatchDeferral::CapacityUnavailable));
    }
    Ok(None)
}

async fn dispatch_outcome_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt: AttemptTransitionOutcome,
) -> Result<AttemptDispatchOutcome, StoreError> {
    let resource_allocation = sqlx::query_scalar!(
        "SELECT resource_allocation FROM execution_attempts WHERE id = $1",
        attempt.execution_attempt_id,
    )
    .fetch_one(&mut **tx)
    .await?
    .map(ResourceAllocation::from_value)
    .transpose()
    .map_err(|error| {
        StoreError::Internal(format!(
            "attempt {} has {error}",
            attempt.execution_attempt_id
        ))
    })?;
    Ok(AttemptDispatchOutcome::Claimed {
        attempt,
        resource_allocation,
    })
}

pub(super) async fn claim_attempt_dispatch(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    request_id: &str,
    execution_attempt_id: Uuid,
    claim: AttemptDispatchClaim,
) -> Result<AttemptDispatchOutcome, StoreError> {
    if claim.max_concurrent_attempts_per_run <= 0 {
        return Err(StoreError::Validation(
            "max_concurrent_attempts_per_run must be positive".into(),
        ));
    }
    let command_scope = attempt_id_command_scope("dispatch_claim", execution_attempt_id);
    let mut tx = pool.begin().await?;
    if let Some(endpoint_id) = claim.compute_endpoint_id {
        // Lock user/membership/identity authority before the endpoint and run,
        // matching enrollment and identity revocation lock order.
        super::compute_endpoints::require_endpoint_use_tx(&mut tx, authorization, endpoint_id)
            .await?;
    }
    if let Some(outcome) = idempotent_attempt_command_replay_if_present(
        &mut tx,
        request_id,
        "claim_attempt_dispatch",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        let outcome = dispatch_outcome_tx(&mut tx, outcome).await?;
        tx.commit().await?;
        return Ok(outcome);
    }
    if let Some(compute_endpoint_id) = claim.compute_endpoint_id {
        let endpoint_is_current = match claim.connection_owner_id {
            Some(connection_owner_id) => {
                action_fence::lock_current_endpoint_session_tx(
                    &mut tx,
                    compute_endpoint_id,
                    claim.claimed_connection_generation,
                    connection_owner_id,
                )
                .await?
            }
            None => {
                action_fence::lock_current_compute_endpoint_generation_tx(
                    &mut tx,
                    compute_endpoint_id,
                    claim.claimed_connection_generation,
                )
                .await?
            }
        };
        if !endpoint_is_current {
            return Ok(AttemptDispatchOutcome::Deferred(
                AttemptDispatchDeferral::EndpointChanged,
            ));
        }
    }

    // This is the atomic dispatch barrier. It locks the consumer cursor, run,
    // and producer head, so no event or policy effect can commit between this
    // comparison and the dispatch claim.
    let run_id = sqlx::query_scalar!(
        "SELECT run_id FROM execution_attempts WHERE id = $1",
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: execution_attempt_id,
    })?;
    let policy_barrier = lock_run_execution_barrier_tx(&mut tx, run_id).await?;

    // Recheck after policy -> Run is fenced. A replay miss must not acquire
    // the Run ahead of the policy evaluator.
    if let Some(outcome) = idempotent_attempt_command_replay_if_present(
        &mut tx,
        request_id,
        "claim_attempt_dispatch",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        let outcome = dispatch_outcome_tx(&mut tx, outcome).await?;
        tx.commit().await?;
        return Ok(outcome);
    }

    if !policy_barrier.is_caught_up() {
        return Ok(AttemptDispatchOutcome::Deferred(
            AttemptDispatchDeferral::PolicyPending,
        ));
    }
    // Every admission for this run holds the same policy/run barrier. Count
    // only live worker claims: queued work, structural parents and settled
    // history do not occupy slots. An existing claim is never evicted when
    // policy is lowered; subsequent admissions wait for capacity.
    let run_active = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM execution_attempts \
         WHERE run_id = $1 AND status IN ('dispatched', 'running', 'killing') \
           AND dispatch_id IS NOT NULL",
        run_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if run_active >= claim.max_concurrent_attempts_per_run {
        return Ok(AttemptDispatchOutcome::Deferred(
            AttemptDispatchDeferral::RunCapacityUnavailable,
        ));
    }
    if let Some(reason) =
        enforce_compute_endpoint_dispatch_capacity_tx(&mut tx, execution_attempt_id, &claim).await?
    {
        return Ok(AttemptDispatchOutcome::Deferred(reason));
    }

    let row = sqlx::query!(
        r#"
        SELECT execution_attempts.run_id AS "run_id!",
               execution_attempts.node_id AS "node_id!",
               execution_attempts.attempt_number AS "attempt_number!",
               execution_attempts.status AS "status!",
               runs.lab_id AS "lab_id!",
               execution_attempts.node_environment AS "node_environment"
        FROM execution_attempts
        JOIN runs ON runs.id = execution_attempts.run_id
        WHERE execution_attempts.id = $1
        FOR UPDATE OF execution_attempts, runs
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let (run_id, node_id, db_attempt_number, current_status, run_lab_id, requested_environment) = (
        row.run_id,
        row.node_id,
        row.attempt_number,
        row.status,
        row.lab_id,
        row.node_environment,
    );
    authorization
        .check_lab_action(
            &mut tx,
            run_lab_id,
            athena_core_control::LabAction::CreateRuns,
        )
        .await?;
    if let Err(error) = policy_barrier.require_attempt_admitted(&node_id) {
        let reason = match error.conflict_kind() {
            Some(StoreConflictKind::RunPolicyEvaluationPending) => {
                AttemptDispatchDeferral::PolicyPending
            }
            Some(StoreConflictKind::RunNotRunning) => AttemptDispatchDeferral::RunNotRunning,
            Some(StoreConflictKind::NodeHeld) => AttemptDispatchDeferral::NodeHeld,
            _ => return Err(error),
        };
        return Ok(AttemptDispatchOutcome::Deferred(reason));
    }
    let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
        StoreError::Internal(format!(
            "attempt {execution_attempt_id} has invalid status {current_status}"
        ))
    })?;
    if athena_core_control::claim_attempt_dispatch_transition(current_status).is_err() {
        return Ok(AttemptDispatchOutcome::Deferred(
            AttemptDispatchDeferral::AttemptNotPending,
        ));
    }

    let resource_request = match claim
        .node_environment
        .as_ref()
        .or(requested_environment.as_ref())
    {
        Some(environment) => athena_core_control::resource_request_from_environment(environment)
            .map_err(|error| StoreError::Internal(format!("invalid resource request: {error}")))?,
        None => athena_core_control::ResourceRequest::default(),
    };
    let active_allocations = sqlx::query_scalar!(
        r#"
        SELECT resource_allocation
        FROM execution_attempts
        WHERE compute_endpoint_backend_id = $1
          AND id <> $2
          AND status IN ('dispatched', 'running', 'killing')
          AND dispatch_id IS NOT NULL
        "#,
        claim.compute_endpoint_backend_id,
        execution_attempt_id
    )
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .map(|allocation| {
        allocation
            .map(ResourceAllocation::from_value)
            .transpose()
            .map_err(StoreError::Internal)
    })
    .collect::<Result<Vec<_>, _>>()?;
    let resource_allocation = match athena_core_control::match_attempt_resources(
        &resource_request,
        claim.execution_backend,
        &claim.runner_capabilities,
        &active_allocations,
    ) {
        athena_core_control::ResourceMatchDecision::Matched {
            resource_allocation,
        } => resource_allocation,
        athena_core_control::ResourceMatchDecision::Ineligible { reason } => {
            return Ok(AttemptDispatchOutcome::Deferred(
                AttemptDispatchDeferral::ResourceIneligible { reason },
            ));
        }
    };
    let stored_resource_allocation = resource_allocation
        .as_ref()
        .map(ResourceAllocation::to_value);

    // A GC claimant holds the bundle row FOR UPDATE before deleting remote
    // bytes. Taking a conflicting share lock here makes reference creation and
    // deletion mutually exclusive: either this attempt commits first and GC's
    // transactional reference recheck retains the bundle, or GC claims first
    // and this dispatch is rejected before persisting a dangling reference.
    let canonical_code_bundle_ref = code_bundles::canonical_code_bundle_json_reference_tx(
        &mut tx,
        run_lab_id,
        claim.code_bundle_ref.as_ref(),
    )
    .await?;

    let now = Utc::now();
    // Belt-and-braces status guard: the row is locked FOR UPDATE above, but the
    // claim must never overwrite another claimer's dispatch identity even if a
    // future refactor weakens the locking. Zero rows updated means the claim
    // was lost, never silently reassigned.
    let claimed_rows = sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'dispatched',
            dispatch_id = $2,
            dispatch_token = $3,
            claimed_connection_generation = $4,
            compute_endpoint_id = $5,
            workspace_id = $6,
            compute_pool_id = $7,
            execution_backend = $8,
            backend_handle = $9,
            resource_allocation = $10,
            compute_endpoint_backend_id = $11,
            node_config = $12,
            node_inputs = $13,
            node_environment = $14,
            code_bundle_ref = $15,
            effective_cache_key = $16,
            claimed_at = COALESCE(claimed_at, $17),
            lease_expires_at = $18,
            error_message = $19,
            last_observed_at = $17
        WHERE id = $1
          AND status = 'pending_placement'
        "#,
        execution_attempt_id,
        claim.dispatch_id,
        claim.dispatch_token,
        claim.claimed_connection_generation,
        claim.compute_endpoint_id,
        claim.workspace_id,
        claim.compute_pool_id,
        claim.execution_backend.as_str(),
        None::<serde_json::Value>,
        stored_resource_allocation,
        claim.compute_endpoint_backend_id,
        claim.node_config,
        claim.node_inputs,
        claim.node_environment,
        canonical_code_bundle_ref,
        claim.effective_cache_key,
        now,
        claim.lease_expires_at,
        claim.dispatch_message,
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if claimed_rows != 1 {
        return Ok(AttemptDispatchOutcome::Deferred(
            AttemptDispatchDeferral::AttemptNotPending,
        ));
    }
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "claim_attempt_dispatch",
        &command_scope,
        run_id,
        AttemptStatus::Dispatched,
        now,
    )
    .await?;
    let attempt_number = attempt_number_u32(execution_attempt_id, db_attempt_number)?;
    if claim.execution_backend == ExecutionBackend::Kubernetes {
        super::kubernetes_dispatches::create_intent_tx(&mut tx, execution_attempt_id, &claim)
            .await?;
    }
    tx.commit().await?;
    Ok(AttemptDispatchOutcome::Claimed {
        attempt: AttemptTransitionOutcome {
            execution_attempt_id,
            run_id,
            node_id,
            attempt_number,
            status: AttemptStatus::Dispatched,
            idempotent_replay: false,
        },
        resource_allocation,
    })
}
