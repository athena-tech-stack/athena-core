use super::*;

impl SupervisorFence {
    pub async fn lock(self, tx: &mut Transaction<'_, Postgres>) -> Result<(), StoreError> {
        if !lock_current_endpoint_session_tx(
            tx,
            self.compute_endpoint_id,
            self.connection_generation,
            self.connection_owner_id,
        )
        .await?
        {
            return Err(StoreError::Conflict(
                "Endpoint supervisor was superseded or its lease expired".into(),
            ));
        }
        Ok(())
    }
}

/// Authority for read-only action requests, projected from one database snapshot.
#[derive(Debug, Clone, Copy)]
pub struct ActionReadAuthority {
    pub lab_id: Uuid,
    pub principal_user_id: Option<Uuid>,
    pub run_authority: athena_core_control::AgentAuthority,
}

#[derive(Debug, Clone)]
pub struct ActionAttemptRead {
    pub authority: ActionReadAuthority,
    pub run_id: Uuid,
    pub node_id: String,
    pub status: AttemptStatus,
}

pub async fn inspect_action_read_authority<'e, E>(
    executor: E,
    request: &ActionAttemptMatch,
) -> Result<Option<ActionReadAuthority>, StoreError>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    Ok(inspect_action_attempt(executor, request)
        .await?
        .map(|attempt| attempt.authority))
}

fn action_identity_matches(
    request: &ActionAttemptMatch,
    status: AttemptStatus,
    dispatch_id: Option<&str>,
    capability: Option<&str>,
    endpoint_id: Option<Uuid>,
    backend_id: Option<Uuid>,
) -> bool {
    dispatch_id == Some(request.identity.dispatch_id.as_str())
        && capability == Some(request.identity.capability.expose())
        && endpoint_id == Some(request.identity.compute_endpoint_id)
        && backend_id == Some(request.identity.compute_endpoint_backend_id)
        && request.accepted_statuses.contains(&status)
}

fn action_run_is_active(status: &str) -> Result<bool, StoreError> {
    parse_run_status(status)
        .map(|status| !status.is_terminal())
        .ok_or_else(|| StoreError::Conflict(format!("Action Run has invalid status {status}")))
}

/// Inspect current authority without row locks, lease renewal, or activity writes.
/// Temporary endpoint disconnection does not revoke execution. Kubernetes
/// dispatches also survive supervisor replacement; endpoint revocation does not.
pub async fn inspect_action_attempt<'e, E>(
    executor: E,
    request: &ActionAttemptMatch,
) -> Result<Option<ActionAttemptRead>, StoreError>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let row = sqlx::query!(
        r#"
        SELECT attempt.run_id, attempt.node_id, attempt.status, attempt.dispatch_id, attempt.dispatch_token,
               attempt.compute_endpoint_id, attempt.compute_endpoint_backend_id,
               run.status AS run_status, run.lab_id,
               run.principal_user_id AS "principal_user_id?",
               run.authority_kind, run.authority_role, run.authority_custom_role_id
        FROM execution_attempts attempt
        JOIN runs run ON run.id = attempt.run_id
        JOIN compute_endpoints endpoint ON endpoint.id = attempt.compute_endpoint_id
        WHERE attempt.id = $1 AND endpoint.revoked_at IS NULL
          AND (attempt.execution_backend = 'kubernetes'
               OR endpoint.connection_generation = attempt.claimed_connection_generation)
        "#,
        request.identity.execution_attempt_id,
    )
    .fetch_optional(executor)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let status = parse_attempt_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!("Action attempt has invalid status {}", row.status))
    })?;
    if !action_run_is_active(&row.run_status)?
        || !action_identity_matches(
            request,
            status,
            row.dispatch_id.as_deref(),
            row.dispatch_token.as_deref(),
            row.compute_endpoint_id,
            row.compute_endpoint_backend_id,
        )
    {
        return Ok(None);
    }
    let run_authority = athena_core_control::AgentAuthority::from_stored(
        &row.authority_kind,
        row.authority_role.as_deref(),
        row.authority_custom_role_id,
    )
    .map_err(|_| StoreError::Internal("invalid stored run authority".to_string()))?;
    Ok(Some(ActionAttemptRead {
        run_id: row.run_id,
        node_id: row.node_id,
        status,
        authority: ActionReadAuthority {
            lab_id: row.lab_id,
            principal_user_id: row.principal_user_id,
            run_authority,
        },
    }))
}

/// Workers are dispatch-authorized. Kubernetes execution survives supervisor
/// replacement; local Process/Docker execution retains generation ownership.
/// Lock the endpoint before the Run/attempt so revocation fences mutations.
pub async fn lock_worker_endpoint_tx(
    tx: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    execution_attempt_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT endpoint.id FROM compute_endpoints endpoint \
         JOIN execution_attempts attempt ON attempt.compute_endpoint_id = endpoint.id \
         WHERE endpoint.id = $1 AND attempt.id = $2 AND endpoint.revoked_at IS NULL \
           AND (attempt.execution_backend = 'kubernetes' \
                OR endpoint.connection_generation = attempt.claimed_connection_generation) \
         FOR SHARE OF endpoint",
        compute_endpoint_id,
        execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .is_some())
}

/// Share-lock the exact non-revoked endpoint generation.
///
/// Action/user-worker authority survives a temporary transport outage, so
/// this deliberately does not require a connected status or live lease.
/// Enrollment still advances the same row under an exclusive lock, preventing
/// an old generation from racing a durable write after replacement.
pub async fn lock_current_compute_endpoint_generation_tx(
    tx: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
) -> Result<bool, StoreError> {
    if connection_generation <= 0 {
        return Err(StoreError::Validation(
            "compute endpoint connection generation must be positive".to_string(),
        ));
    }
    let current_generation = sqlx::query_scalar!(
        "SELECT connection_generation FROM compute_endpoints \
         WHERE id = $1 AND revoked_at IS NULL FOR SHARE",
        compute_endpoint_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(current_generation == Some(Some(connection_generation)))
}

/// Share-lock one exact live generation for new work addressed to an endpoint.
///
/// Any API replica may create durable work, so this predicate intentionally
/// does not bind to the process that currently owns the stream.
pub async fn lock_live_compute_endpoint_generation_tx(
    tx: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
) -> Result<bool, StoreError> {
    if connection_generation <= 0 {
        return Err(StoreError::Validation(
            "compute endpoint connection generation must be positive".to_string(),
        ));
    }
    let current_generation = sqlx::query_scalar!(
        "SELECT connection_generation FROM compute_endpoints \
         WHERE id = $1 AND status = 'connected' AND revoked_at IS NULL \
           AND connection_lease_expires_at > now() FOR SHARE",
        compute_endpoint_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(current_generation == Some(Some(connection_generation)))
}

/// Share-lock one exact transport owner for endpoint-session frames.
///
/// A same-generation stream adopted by another API process changes
/// `connection_owner_id`; the old process therefore loses this fence even
/// before a subsequent endpoint generation is minted.
pub async fn lock_current_endpoint_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
    connection_owner_id: Uuid,
) -> Result<bool, StoreError> {
    if connection_generation <= 0 {
        return Err(StoreError::Validation(
            "compute endpoint connection generation must be positive".to_string(),
        ));
    }
    let current = sqlx::query!(
        "SELECT connection_generation, connection_owner_id \
         FROM compute_endpoints \
         WHERE id = $1 AND status = 'connected' AND revoked_at IS NULL \
           AND connection_lease_expires_at > now() FOR SHARE",
        compute_endpoint_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(current.is_some_and(|current| {
        current.connection_generation == Some(connection_generation)
            && current.connection_owner_id == Some(connection_owner_id)
    }))
}

/// Lock and validate the exact action owner using the repository-wide
/// `compute_endpoints -> runs -> execution_attempts` order. Callers that
/// mutate action-owned state must keep this transaction open through their
/// final durable write.
pub async fn lock_current_action_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    request: &ActionAttemptMatch,
) -> Result<Option<AttemptProjectionRow>, StoreError> {
    if !lock_worker_endpoint_tx(
        tx,
        request.identity.compute_endpoint_id,
        request.identity.execution_attempt_id,
    )
    .await?
    {
        return Ok(None);
    }

    let Some(attempt) = lock_action_attempt_after_endpoint_fence_tx(tx, request).await? else {
        return Ok(None);
    };
    get_full_attempt_tx(tx, attempt.execution_attempt_id)
        .await
        .map(Some)
}

/// Lock and validate an action that arrived on one exact live endpoint stream.
///
/// The endpoint row is locked before the Run and attempt, matching every
/// endpoint-session mutation. A same-generation replacement stream therefore
/// fences the old API process before it can consume the action capability.
pub(crate) async fn lock_current_endpoint_action_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    supervisor: super::SupervisorFence,
    request: &ActionAttemptMatch,
) -> Result<Option<AttemptProjectionRow>, StoreError> {
    if supervisor.compute_endpoint_id != request.identity.compute_endpoint_id
        || !lock_current_endpoint_session_tx(
            tx,
            request.identity.compute_endpoint_id,
            supervisor.connection_generation,
            supervisor.connection_owner_id,
        )
        .await?
    {
        return Ok(None);
    }

    let Some(attempt) = lock_action_attempt_after_endpoint_fence_tx(tx, request).await? else {
        return Ok(None);
    };
    get_full_attempt_tx(tx, attempt.execution_attempt_id)
        .await
        .map(Some)
}

/// Minimal identity held by a mutating action transaction.
struct LockedActionAttempt {
    execution_attempt_id: Uuid,
    status: AttemptStatus,
    lease_expires_at: Option<DateTime<Utc>>,
}

/// AssignmentControl owns ongoing worker liveness. Observation and commands do
/// not renew it. Pause is a non-terminal Run state and does not revoke liveness.
/// Only running attempts renew timestamps; killing attempts retain their
/// cancellation-confirmation deadline while continuing to accept control traffic.
pub async fn renew_action_liveness(
    pool: &PgPool,
    request: &ActionAttemptMatch,
    lease_ttl_seconds: i32,
) -> Result<Option<AttemptStatus>, StoreError> {
    if lease_ttl_seconds <= 0 {
        return Err(StoreError::Validation(
            "action lease must be positive".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    if !lock_worker_endpoint_tx(
        &mut tx,
        request.identity.compute_endpoint_id,
        request.identity.execution_attempt_id,
    )
    .await?
    {
        return Ok(None);
    }
    let Some(attempt) = lock_action_attempt_after_endpoint_fence_tx(&mut tx, request).await? else {
        return Ok(None);
    };
    if attempt.status != AttemptStatus::Running {
        // Startup remains endpoint-owned until the atomic running handoff.
        // Killing uses lease_expires_at (or last_observed_at) as its cancellation
        // deadline anchor, so worker heartbeats must leave both fields intact.
        tx.commit().await?;
        return Ok(Some(attempt.status));
    }
    let now = Utc::now();
    let expires = attempt
        .lease_expires_at
        .map(|_| now + Duration::seconds(i64::from(lease_ttl_seconds)));
    sqlx::query!(
        "UPDATE execution_attempts SET lease_expires_at = $2, last_observed_at = $3 WHERE id = $1",
        attempt.execution_attempt_id,
        expires,
        now,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(attempt.status))
}

async fn lock_action_attempt_after_endpoint_fence_tx(
    tx: &mut Transaction<'_, Postgres>,
    request: &ActionAttemptMatch,
) -> Result<Option<LockedActionAttempt>, StoreError> {
    let run_status = sqlx::query_scalar!(
        r#"
        SELECT runs.status
        FROM runs
        JOIN execution_attempts
          ON execution_attempts.run_id = runs.id
        WHERE execution_attempts.id = $1
        FOR UPDATE OF runs
        "#,
        request.identity.execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(run_status) = run_status else {
        return Ok(None);
    };
    if !action_run_is_active(&run_status)? {
        return Ok(None);
    }

    let row = sqlx::query!(
        r#"
        SELECT id,
               lease_expires_at,
               status,
               dispatch_id,
               dispatch_token,
               compute_endpoint_id,
               compute_endpoint_backend_id
        FROM execution_attempts
        WHERE id = $1
        FOR UPDATE
        "#,
        request.identity.execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let current_status = parse_attempt_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {} has invalid status {}",
            row.id, row.status
        ))
    })?;
    if !action_identity_matches(
        request,
        current_status,
        row.dispatch_id.as_deref(),
        row.dispatch_token.as_deref(),
        row.compute_endpoint_id,
        row.compute_endpoint_backend_id,
    ) {
        return Ok(None);
    }

    Ok(Some(LockedActionAttempt {
        execution_attempt_id: row.id,
        status: current_status,
        lease_expires_at: row.lease_expires_at,
    }))
}
