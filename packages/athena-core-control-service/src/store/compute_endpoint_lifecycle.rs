//! Exact-generation lifecycle transitions for durable compute endpoints.

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputeEndpointConnectionTeardown {
    pub compute_endpoint_id: Uuid,
    pub connection_owner_id: Uuid,
    pub connection_generation: i64,
    pub disconnected_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputeEndpointGenerationDisconnect {
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub disconnected_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputeEndpointLifecycleOutcome {
    pub compute_endpoint_id: Uuid,
    pub compute_pool_id: Uuid,
    pub lab_id: Uuid,
    pub connection_generation: i64,
    pub workspace_ids: Vec<Uuid>,
}

struct LockedEndpointConnection {
    status: String,
    revoked_at: Option<DateTime<Utc>>,
    connection_owner_id: Option<Uuid>,
    connection_generation: Option<i64>,
}

enum LockedGenerationState {
    Connected(Uuid),
    Disconnected,
    NotDisconnectable,
}

fn classify_locked_generation(
    compute_endpoint_id: Uuid,
    endpoint: &LockedEndpointConnection,
    connection_generation: i64,
) -> Result<LockedGenerationState, StoreError> {
    if endpoint.revoked_at.is_some()
        || endpoint.connection_generation != Some(connection_generation)
    {
        return Ok(LockedGenerationState::NotDisconnectable);
    }
    match endpoint
        .status
        .parse::<athena_core_control::ComputeEndpointStatus>()
    {
        Ok(athena_core_control::ComputeEndpointStatus::Connected) => endpoint
            .connection_owner_id
            .map(LockedGenerationState::Connected)
            .ok_or_else(|| {
                StoreError::Conflict(format!(
                    "connected compute endpoint {compute_endpoint_id} has no connection owner"
                ))
            }),
        Ok(athena_core_control::ComputeEndpointStatus::Disconnected) => {
            Ok(LockedGenerationState::Disconnected)
        }
        Ok(athena_core_control::ComputeEndpointStatus::Pending) | Err(_) => {
            Ok(LockedGenerationState::NotDisconnectable)
        }
    }
}

async fn lock_endpoint_connection(
    transaction: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
) -> Result<Option<LockedEndpointConnection>, StoreError> {
    Ok(sqlx::query!(
        "SELECT status, revoked_at, connection_owner_id, connection_generation \
         FROM compute_endpoints WHERE id = $1 FOR UPDATE",
        compute_endpoint_id
    )
    .fetch_optional(&mut **transaction)
    .await?
    .map(|endpoint| LockedEndpointConnection {
        status: endpoint.status,
        revoked_at: endpoint.revoked_at,
        connection_owner_id: endpoint.connection_owner_id,
        connection_generation: endpoint.connection_generation,
    }))
}

async fn endpoint_owner_tx(
    transaction: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
) -> Result<(Uuid, Uuid), StoreError> {
    sqlx::query!(
        "SELECT endpoint.compute_pool_id, compute_pool.lab_id \
         FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         WHERE endpoint.id = $1",
        compute_endpoint_id
    )
    .fetch_optional(&mut **transaction)
    .await?
    .map(|row| (row.compute_pool_id, row.lab_id))
    .ok_or(StoreError::NotFound {
        entity: "ComputeEndpoint",
        id: compute_endpoint_id,
    })
}

async fn transition_connection_to_disconnected(
    transaction: &mut Transaction<'_, Postgres>,
    command: &ComputeEndpointConnectionTeardown,
) -> Result<ComputeEndpointLifecycleOutcome, StoreError> {
    let updated = sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = $4, \
             connection_owner_id = NULL, \
             connection_lease_expires_at = CASE WHEN kubernetes_config IS NULL THEN NULL ELSE connection_lease_expires_at END \
         WHERE id = $1 AND connection_owner_id = $2 \
           AND connection_generation = $3 AND status = 'connected' AND revoked_at IS NULL",
        command.compute_endpoint_id,
        command.connection_owner_id,
        command.connection_generation,
        command.disconnected_at
    )
    .execute(&mut **transaction)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(format!(
            "compute endpoint {} changed while its connection teardown was locked",
            command.compute_endpoint_id
        )));
    }

    sqlx::query!(
        "UPDATE compute_endpoint_backends \
         SET status = 'disconnected', disconnected_at = $2, \
             last_heartbeat_at = COALESCE(last_heartbeat_at, $2) \
         WHERE compute_endpoint_id = $1 AND status = 'connected'",
        command.compute_endpoint_id,
        command.disconnected_at
    )
    .execute(&mut **transaction)
    .await?;
    disconnected_lifecycle_outcome(
        transaction,
        command.compute_endpoint_id,
        command.connection_generation,
    )
    .await
}

async fn disconnected_lifecycle_outcome(
    transaction: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
) -> Result<ComputeEndpointLifecycleOutcome, StoreError> {
    let workspace_ids = sqlx::query_scalar!(
        "SELECT workspace_id FROM compute_endpoint_repository_mounts \
         WHERE compute_endpoint_id = $1 ORDER BY workspace_id",
        compute_endpoint_id
    )
    .fetch_all(&mut **transaction)
    .await?;
    let (compute_pool_id, lab_id) = endpoint_owner_tx(transaction, compute_endpoint_id).await?;
    Ok(ComputeEndpointLifecycleOutcome {
        compute_endpoint_id,
        compute_pool_id,
        lab_id,
        connection_generation,
        workspace_ids,
    })
}

pub(super) async fn disconnect_compute_endpoint_generation(
    pool: &PgPool,
    command: ComputeEndpointGenerationDisconnect,
) -> Result<Option<ComputeEndpointLifecycleOutcome>, StoreError> {
    if command.connection_generation < 1 {
        return Err(StoreError::Validation(
            "connection_generation must be positive".to_owned(),
        ));
    }
    let mut transaction = pool.begin().await?;
    let endpoint = lock_endpoint_connection(&mut transaction, command.compute_endpoint_id)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "ComputeEndpoint",
            id: command.compute_endpoint_id,
        })?;
    let outcome = match classify_locked_generation(
        command.compute_endpoint_id,
        &endpoint,
        command.connection_generation,
    )? {
        LockedGenerationState::Connected(connection_owner_id) => Some(
            transition_connection_to_disconnected(
                &mut transaction,
                &ComputeEndpointConnectionTeardown {
                    compute_endpoint_id: command.compute_endpoint_id,
                    connection_owner_id,
                    connection_generation: command.connection_generation,
                    disconnected_at: command.disconnected_at,
                },
            )
            .await?,
        ),
        LockedGenerationState::Disconnected => Some(
            disconnected_lifecycle_outcome(
                &mut transaction,
                command.compute_endpoint_id,
                command.connection_generation,
            )
            .await?,
        ),
        LockedGenerationState::NotDisconnectable => None,
    };
    transaction.commit().await?;
    Ok(outcome)
}

pub(super) async fn teardown_compute_endpoint_connection(
    pool: &PgPool,
    command: ComputeEndpointConnectionTeardown,
) -> Result<Option<ComputeEndpointLifecycleOutcome>, StoreError> {
    let mut transaction = pool.begin().await?;
    let outcome = match lock_endpoint_connection(&mut transaction, command.compute_endpoint_id)
        .await?
    {
        Some(endpoint) => {
            match classify_locked_generation(
                command.compute_endpoint_id,
                &endpoint,
                command.connection_generation,
            )? {
                LockedGenerationState::Connected(connection_owner_id)
                    if connection_owner_id == command.connection_owner_id =>
                {
                    Some(transition_connection_to_disconnected(&mut transaction, &command).await?)
                }
                LockedGenerationState::Disconnected => Some(
                    disconnected_lifecycle_outcome(
                        &mut transaction,
                        command.compute_endpoint_id,
                        command.connection_generation,
                    )
                    .await?,
                ),
                _ => None,
            }
        }
        None => None,
    };
    transaction.commit().await?;
    Ok(outcome)
}

pub(super) async fn expire_stale_compute_endpoint_runtime_leases(
    pool: &PgPool,
    observed_at: DateTime<Utc>,
) -> Result<Vec<ComputeEndpointLifecycleOutcome>, StoreError> {
    let mut transaction = pool.begin().await?;
    let candidates = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, i64),
        "SELECT id, connection_owner_id, connection_generation \
         FROM compute_endpoints \
         WHERE status = 'connected' AND revoked_at IS NULL AND connection_owner_id IS NOT NULL \
           AND connection_generation IS NOT NULL \
           AND connection_lease_expires_at <= $1 \
         ORDER BY id FOR UPDATE SKIP LOCKED",
        observed_at
    )
    .fetch_all(&mut *transaction)
    .await?;
    let mut outcomes = Vec::with_capacity(candidates.len());
    for (compute_endpoint_id, connection_owner_id, connection_generation) in candidates {
        outcomes.push(
            transition_connection_to_disconnected(
                &mut transaction,
                &ComputeEndpointConnectionTeardown {
                    compute_endpoint_id,
                    connection_owner_id,
                    connection_generation,
                    disconnected_at: observed_at,
                },
            )
            .await?,
        );
    }
    transaction.commit().await?;
    Ok(outcomes)
}

pub(super) async fn revoke_compute_endpoint_runtime_credentials(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
    preserve_access_credential_ids: &[Uuid],
    preserve_refresh_credential_ids: &[Uuid],
    revoke_refresh_credentials: bool,
) -> Result<Vec<Uuid>, StoreError> {
    let mut transaction = pool.begin().await?;
    let revoked_access = sqlx::query_scalar!(
        "UPDATE compute_endpoint_credentials \
         SET revoked_at = now() \
         WHERE compute_endpoint_id = $1 AND kind = 'access' AND revoked_at IS NULL \
           AND NOT (id = ANY($2)) RETURNING id",
        compute_endpoint_id,
        preserve_access_credential_ids
    )
    .fetch_all(&mut *transaction)
    .await?;
    if revoke_refresh_credentials {
        sqlx::query!(
            "UPDATE compute_endpoint_credentials SET revoked_at = now() \
             WHERE compute_endpoint_id = $1 AND kind = 'refresh' AND revoked_at IS NULL \
               AND NOT (id = ANY($2))",
            compute_endpoint_id,
            preserve_refresh_credential_ids
        )
        .execute(&mut *transaction)
        .await?;
    }
    transaction.commit().await?;
    Ok(revoked_access)
}

pub(super) async fn revoke_compute_endpoint_credential_set(
    pool: &PgPool,
    access_credential_ids: &[Uuid],
    refresh_credential_ids: &[Uuid],
) -> Result<Vec<Uuid>, StoreError> {
    let mut transaction = pool.begin().await?;
    let revoked_access = if access_credential_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_scalar!(
            "UPDATE compute_endpoint_credentials SET revoked_at = now() \
             WHERE id = ANY($1) AND kind = 'access' AND revoked_at IS NULL RETURNING id",
            access_credential_ids
        )
        .fetch_all(&mut *transaction)
        .await?
    };
    if !refresh_credential_ids.is_empty() {
        sqlx::query!(
            "UPDATE compute_endpoint_credentials SET revoked_at = now() \
             WHERE id = ANY($1) AND kind = 'refresh' AND revoked_at IS NULL",
            refresh_credential_ids
        )
        .execute(&mut *transaction)
        .await?;
    }
    transaction.commit().await?;
    Ok(revoked_access)
}
