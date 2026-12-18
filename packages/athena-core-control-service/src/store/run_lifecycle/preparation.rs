use super::*;

pub(crate) async fn finalize_and_start_preparing_run(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
    finalization: PreparingRunFinalization,
) -> Result<CreatePreparedRunOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome =
        finalize_and_start_preparing_run_tx(&mut tx, request_id, run_id, finalization).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn finalize_and_start_owned_preparing_run(
    pool: &PgPool,
    request_id: &str,
    claim: RunPreparationClaim,
    finalization: PreparingRunFinalization,
) -> Result<CreatePreparedRunOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome =
        finalize_and_start_owned_preparing_run_tx(&mut tx, request_id, claim, finalization).await?;
    tx.commit().await?;
    Ok(outcome)
}

/// Attach the immutable plan to a Preparing run inside the caller's existing
/// transaction. Publication uses this boundary after inserting the exact
/// snapshot and advancing the published branch head, so those durable facts
/// and the run's `Preparing -> Running` transition have one commit point.
pub(crate) async fn finalize_and_start_preparing_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    finalization: PreparingRunFinalization,
) -> Result<CreatePreparedRunOutcome, StoreError> {
    finalize_and_start_preparing_run_with_claim_tx(tx, request_id, run_id, None, finalization).await
}

pub(crate) async fn finalize_and_start_owned_preparing_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    claim: RunPreparationClaim,
    finalization: PreparingRunFinalization,
) -> Result<CreatePreparedRunOutcome, StoreError> {
    finalize_and_start_preparing_run_with_claim_tx(
        tx,
        request_id,
        claim.run_id,
        Some(claim),
        finalization,
    )
    .await
}

async fn finalize_and_start_preparing_run_with_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    preparation_claim: Option<RunPreparationClaim>,
    finalization: PreparingRunFinalization,
) -> Result<CreatePreparedRunOutcome, StoreError> {
    validate_launch_source(&finalization.launch_source)?;
    validate_compiled_plan_source(&finalization.launch_source, &finalization.compiled_plan)?;
    validate_initial_ledger(&finalization.compiled_plan, &finalization.initial_attempts)?;
    let row = sqlx::query!(
        r#"
        SELECT runs.status, runs.lab_id, runs.launch_source, runs.run_number,
               runs.principal_user_id AS "principal_user_id!",
               runs.launch_session_id
        FROM runs
        WHERE runs.id = $1
        FOR UPDATE OF runs
        "#,
        run_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    if idempotent_preparing_finalization_replay(tx, request_id, run_id).await? {
        let (execution_plan_id, run_number) = prepared_run_receipt_tx(tx, run_id).await?;
        return Ok(CreatePreparedRunOutcome {
            run_id,
            execution_plan_id,
            run_number,
            idempotent_replay: true,
            notification: None,
        });
    }
    let status = row.status;
    let current_status = parse_run_status(&status)
        .ok_or_else(|| StoreError::Conflict(format!("run {run_id} has invalid status {status}")))?;
    if current_status != RunStatus::Preparing {
        return Err(StoreError::Conflict(format!(
            "run {run_id} expected status Preparing but found {current_status:?}"
        )));
    }
    if let Some(claim) = preparation_claim {
        let phase = super::super::run_preparation::require_owned_preparation_tx(tx, claim).await?;
        if phase != RunPreparationPhase::Finalizing {
            return Err(StoreError::Conflict(format!(
                "owned run preparation must be finalizing, found {}",
                phase.as_str()
            )));
        }
    }
    let prepared_source = parse_launch_source(row.launch_source)?;
    prepared_source
        .validate_finalization_from(&finalization.launch_source)
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    let lab_id = row.lab_id;
    let principal_user_id = row.principal_user_id;
    let launch_session_id = row.launch_session_id;
    validate_root_selection_fence_tx(
        tx,
        lab_id,
        &finalization.launch_source,
        principal_user_id,
        launch_session_id,
        finalization.root_selection_fence.as_ref(),
    )
    .await?;
    let finalized_source = launch_source_json(&finalization.launch_source)?;

    sqlx::query!(
        r#"
        UPDATE runs
        SET launch_source = $2,
            workflow_key = $3,
            failure = NULL
        WHERE id = $1 AND status = 'preparing'
        "#,
        run_id,
        finalized_source,
        &finalization.workflow_key
    )
    .execute(&mut **tx)
    .await?;
    let execution_plan_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO compiled_execution_plans (id, run_id, workflow_key, payload)
        VALUES ($1, $2, $3, $4)
        "#,
        execution_plan_id,
        run_id,
        finalization.workflow_key,
        finalization.compiled_plan.to_storage_json(),
    )
    .execute(&mut **tx)
    .await?;
    attempt_creation::insert_attempts_tx(
        tx,
        execution_plan_id,
        run_id,
        finalization.initial_attempts,
        None,
    )
    .await?;
    finalize_preparing_run_transition(RunStatus::Preparing)
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    update_run_status_tx(tx, run_id, RunStatus::Preparing, RunStatus::Running, None).await?;
    record_preparing_finalization_idempotency(tx, request_id, run_id).await?;
    if let Some(claim) = preparation_claim {
        super::super::run_preparation::complete_owned_preparation_tx(
            tx,
            claim,
            RunPreparationPhase::Completed,
        )
        .await?;
    }
    let run_number = row.run_number;
    let notification =
        Some(super::super::run_notifications::status_after_mutation_tx(tx, run_id).await?);
    Ok(CreatePreparedRunOutcome {
        run_id,
        execution_plan_id,
        run_number,
        idempotent_replay: false,
        notification,
    })
}
