//! Durable, cluster-wide ownership for browser Publish-and-Run preparation.
//!
//! The database lease fences only phase checkpoints and terminal Run writes.
//! No transaction or advisory lock spans endpoint Git I/O. Git commands use
//! stable `(run_id, phase)` identities, so lease takeover can replay an
//! ambiguous command without creating a second semantic mutation.

use super::*;

fn validate_lease_ttl(lease_ttl_seconds: i64) -> Result<(), StoreError> {
    if lease_ttl_seconds <= 0 {
        return Err(StoreError::Validation(
            "run preparation lease_ttl_seconds must be positive".to_string(),
        ));
    }
    Ok(())
}

fn clean_commit_sha(commit_sha: Option<String>) -> Result<Option<String>, StoreError> {
    let Some(commit_sha) = commit_sha else {
        return Ok(None);
    };
    if commit_sha.is_empty() || commit_sha.trim() != commit_sha {
        return Err(StoreError::Validation(
            "run preparation commit_sha must be non-empty and trimmed".to_string(),
        ));
    }
    Ok(Some(commit_sha))
}

fn parse_phase(value: &str) -> Result<RunPreparationPhase, StoreError> {
    RunPreparationPhase::parse(value).ok_or_else(|| {
        StoreError::Conflict(format!(
            "persisted run preparation has invalid phase {value}"
        ))
    })
}

pub(crate) async fn insert_run_preparation_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    command: &PreparedRunLaunchCommand,
    root_selection_fence: Option<RunAttachmentSelectionFence>,
    preparation_snapshot: serde_json::Value,
) -> Result<(), StoreError> {
    let root_selection_fence = root_selection_fence
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| {
            StoreError::Validation(format!("invalid run preparation selection fence: {error}"))
        })?;
    sqlx::query!(
        r#"
        INSERT INTO run_preparations (
            run_id, launch_request_id, request_digest, root_selection_fence,
            preparation_snapshot
        )
        VALUES ($1, $2, $3, $4, $5)
        "#,
        run_id,
        &command.idempotency_key,
        &command.request_digest,
        root_selection_fence,
        preparation_snapshot,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn claim_run_preparation(
    pool: &PgPool,
    identity: RunPreparationIdentity,
    lease_ttl_seconds: i64,
) -> Result<RunPreparationClaimOutcome, StoreError> {
    validate_lease_ttl(lease_ttl_seconds)?;
    let mut tx = pool.begin().await?;
    let status = sqlx::query_scalar!(
        "SELECT status FROM runs WHERE id = $1 FOR UPDATE",
        identity.run_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: identity.run_id,
    })?;
    let status = parse_run_status(&status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "run {} has an invalid persisted status",
            identity.run_id
        ))
    })?;
    let row = sqlx::query!(
        r#"
        SELECT launch_request_id,
               request_digest,
               root_selection_fence,
               preparation_snapshot,
               phase,
               fence_token,
               fence_generation,
               lease_expires_at,
               COALESCE(lease_expires_at > now(), FALSE) AS "lease_active!",
               commit_sha
        FROM run_preparations
        WHERE run_id = $1
        FOR UPDATE
        "#,
        identity.run_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run preparation",
        id: identity.run_id,
    })?;

    let _persisted_fence = row
        .root_selection_fence
        .map(serde_json::from_value::<RunAttachmentSelectionFence>)
        .transpose()
        .map_err(|error| {
            StoreError::Conflict(format!(
                "persisted run preparation selection fence is invalid: {error}"
            ))
        })?;
    if row.launch_request_id != identity.idempotency_key
        || row.request_digest != identity.request_digest
    {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::IdempotencyConflict,
        ));
    }
    if status != RunStatus::Preparing {
        tx.commit().await?;
        return Ok(RunPreparationClaimOutcome::Terminal { status });
    }

    let phase = parse_phase(&row.phase)?;
    if matches!(
        phase,
        RunPreparationPhase::Completed | RunPreparationPhase::Failed
    ) {
        return Err(StoreError::Conflict(format!(
            "preparing run {} has terminal preparation phase {}",
            identity.run_id,
            phase.as_str()
        )));
    }
    if let Some(lease_expires_at) = row.lease_expires_at {
        if row.fence_token.is_none() {
            return Err(StoreError::Conflict(
                "run preparation lease has no fence token".to_string(),
            ));
        }
        if row.lease_active {
            tx.commit().await?;
            return Ok(RunPreparationClaimOutcome::Busy {
                phase,
                lease_expires_at,
            });
        }
    }

    let fence_token = Uuid::new_v4();
    let claimed = sqlx::query!(
        r#"
        UPDATE run_preparations
        SET fence_token = $2,
            fence_generation = fence_generation + 1,
            lease_expires_at = now() + ($3::bigint * interval '1 second'),
            updated_at = now()
        WHERE run_id = $1
        RETURNING fence_generation
        "#,
        identity.run_id,
        fence_token,
        lease_ttl_seconds,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(RunPreparationClaimOutcome::Owned {
        claim: RunPreparationClaim {
            run_id: identity.run_id,
            fence_token,
            fence_generation: claimed.fence_generation,
        },
        phase,
        commit_sha: row.commit_sha,
        preparation_snapshot: row.preparation_snapshot,
    })
}

pub async fn renew_run_preparation(
    pool: &PgPool,
    claim: RunPreparationClaim,
    lease_ttl_seconds: i64,
) -> Result<bool, StoreError> {
    validate_lease_ttl(lease_ttl_seconds)?;
    let updated = sqlx::query!(
        r#"
        UPDATE run_preparations
        SET lease_expires_at = now() + ($4::bigint * interval '1 second'),
            updated_at = now()
        WHERE run_id = $1
          AND fence_token = $2
          AND fence_generation = $3
          AND lease_expires_at > now()
          AND phase NOT IN ('completed', 'failed')
        "#,
        claim.run_id,
        claim.fence_token,
        claim.fence_generation,
        lease_ttl_seconds,
    )
    .execute(pool)
    .await?;
    Ok(updated.rows_affected() == 1)
}

pub(crate) async fn require_owned_preparation_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: RunPreparationClaim,
) -> Result<RunPreparationPhase, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT phase,
               fence_token,
               fence_generation,
               lease_expires_at,
               (lease_expires_at > now()) AS "lease_active!"
        FROM run_preparations
        WHERE run_id = $1
        FOR UPDATE
        "#,
        claim.run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run preparation",
        id: claim.run_id,
    })?;
    if row.fence_token != Some(claim.fence_token)
        || row.fence_generation != claim.fence_generation
        || row.lease_expires_at.is_none()
        || !row.lease_active
    {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::RunPreparationLeaseLost,
        ));
    }
    let phase = parse_phase(&row.phase)?;
    if matches!(
        phase,
        RunPreparationPhase::Completed | RunPreparationPhase::Failed
    ) {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::RunPreparationLeaseLost,
        ));
    }
    Ok(phase)
}

pub async fn advance_run_preparation(
    pool: &PgPool,
    claim: RunPreparationClaim,
    target: RunPreparationPhase,
    commit_sha: Option<String>,
    lease_ttl_seconds: i64,
) -> Result<(), StoreError> {
    validate_lease_ttl(lease_ttl_seconds)?;
    let commit_sha = clean_commit_sha(commit_sha)?;
    let mut tx = pool.begin().await?;
    let current = require_owned_preparation_tx(&mut tx, claim).await?;
    let allowed = match target {
        RunPreparationPhase::Committing => {
            matches!(
                current,
                RunPreparationPhase::Reserved | RunPreparationPhase::Committing
            ) && commit_sha.is_none()
        }
        RunPreparationPhase::Publishing => {
            matches!(
                current,
                RunPreparationPhase::Reserved
                    | RunPreparationPhase::Committing
                    | RunPreparationPhase::Publishing
            ) && commit_sha.is_some()
        }
        RunPreparationPhase::Finalizing => {
            matches!(
                current,
                RunPreparationPhase::Publishing | RunPreparationPhase::Finalizing
            ) && commit_sha.is_none()
        }
        RunPreparationPhase::Reserved
        | RunPreparationPhase::Completed
        | RunPreparationPhase::Failed => false,
    };
    if !allowed {
        return Err(StoreError::Conflict(format!(
            "run preparation cannot advance from {} to {}",
            current.as_str(),
            target.as_str()
        )));
    }
    let updated = sqlx::query!(
        r#"
        UPDATE run_preparations
        SET phase = $4,
            commit_sha = COALESCE($5, commit_sha),
            lease_expires_at = now() + ($6::bigint * interval '1 second'),
            updated_at = now()
        WHERE run_id = $1
          AND fence_token = $2
          AND fence_generation = $3
          AND ($4 <> 'publishing' OR commit_sha IS NULL OR commit_sha = $5)
        "#,
        claim.run_id,
        claim.fence_token,
        claim.fence_generation,
        target.as_str(),
        commit_sha,
        lease_ttl_seconds,
    )
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "run preparation commit checkpoint cannot change".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn complete_owned_preparation_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: RunPreparationClaim,
    phase: RunPreparationPhase,
) -> Result<(), StoreError> {
    if !matches!(
        phase,
        RunPreparationPhase::Completed | RunPreparationPhase::Failed
    ) {
        return Err(StoreError::Validation(
            "run preparation terminal phase must be completed or failed".to_string(),
        ));
    }
    let updated = sqlx::query!(
        r#"
        UPDATE run_preparations
        SET phase = $4,
            fence_token = NULL,
            lease_expires_at = NULL,
            updated_at = now()
        WHERE run_id = $1
          AND fence_token = $2
          AND fence_generation = $3
        "#,
        claim.run_id,
        claim.fence_token,
        claim.fence_generation,
        phase.as_str(),
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::RunPreparationLeaseLost,
        ));
    }
    Ok(())
}

pub async fn fail_owned_preparing_run(
    pool: &PgPool,
    request_id: &str,
    claim: RunPreparationClaim,
    failure: Failure,
) -> Result<RunTransitionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let status = sqlx::query_scalar!(
        "SELECT status FROM runs WHERE id = $1 FOR UPDATE",
        claim.run_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: claim.run_id,
    })?;
    let current_status = parse_run_status(&status).ok_or_else(|| {
        StoreError::Conflict(format!("run {} has invalid status {status}", claim.run_id))
    })?;
    if let Some(status) =
        super::run_lifecycle::idempotent_replay(&mut tx, request_id, claim.run_id, None).await?
    {
        tx.commit().await?;
        return Ok(RunTransitionOutcome {
            status,
            idempotent_replay: true,
            notification: None,
        });
    }
    if current_status != RunStatus::Preparing {
        return Err(StoreError::Conflict(format!(
            "run {} expected status Preparing but found {current_status:?}",
            claim.run_id
        )));
    }
    require_owned_preparation_tx(&mut tx, claim).await?;
    transition_run_status(current_status, RunStatus::Failed)
        .map_err(|error| StoreError::Conflict(error.to_string()))?;
    let status = super::run_lifecycle::update_run_status_tx(
        &mut tx,
        claim.run_id,
        current_status,
        RunStatus::Failed,
        Some(&failure),
    )
    .await?;
    super::run_lifecycle::record_idempotency(
        &mut tx,
        request_id,
        claim.run_id,
        None,
        status,
        Utc::now(),
    )
    .await?;
    complete_owned_preparation_tx(&mut tx, claim, RunPreparationPhase::Failed).await?;
    let notification =
        Some(super::run_notifications::status_after_mutation_tx(&mut tx, claim.run_id).await?);
    tx.commit().await?;
    Ok(RunTransitionOutcome {
        status,
        idempotent_replay: false,
        notification,
    })
}
