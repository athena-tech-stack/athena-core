//! Durable compute-pool ownership and scoped resolution.

use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{lab_access::require_lab_access_tx, StoreError};

#[derive(Debug, Clone, serde::Serialize)]
pub struct ComputePoolRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub scope: String,
    pub owner_user_id: Option<Uuid>,
    pub name: String,
    pub metadata: serde_json::Value,
    pub created_at: DateTime<Utc>,
    /// Retirement is durable control-plane history, not part of the active
    /// browser/API projection.
    #[serde(skip_serializing)]
    pub retired_at: Option<DateTime<Utc>>,
}

type RowTuple = (
    Uuid,
    Uuid,
    String,
    Option<Uuid>,
    String,
    serde_json::Value,
    DateTime<Utc>,
    Option<DateTime<Utc>>,
);

fn row_from_tuple(row: RowTuple) -> ComputePoolRow {
    ComputePoolRow {
        id: row.0,
        lab_id: row.1,
        scope: row.2,
        owner_user_id: row.3,
        name: row.4,
        metadata: row.5,
        created_at: row.6,
        retired_at: row.7,
    }
}

pub async fn list_compute_pools_for_lab(
    pool: &PgPool,
    lab_id: Uuid,
) -> Result<Vec<ComputePoolRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
         FROM compute_pools WHERE lab_id = $1 AND retired_at IS NULL \
         ORDER BY scope ASC, name ASC",
        lab_id,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row_from_tuple((
                row.id,
                row.lab_id,
                row.scope,
                row.owner_user_id,
                row.name,
                row.metadata,
                row.created_at,
                row.retired_at,
            ))
        })
        .collect())
}

pub struct CreateComputePool {
    pub lab_id: Uuid,
    pub scope: String,
    pub name: String,
    pub metadata: serde_json::Value,
    /// The creating user; owner for personal scope.
    pub user_id: Uuid,
}

pub async fn create_compute_pool(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: CreateComputePool,
) -> Result<ComputePoolRow, StoreError> {
    let mut tx = pool.begin().await?;
    require_lab_access_tx(
        &mut tx,
        authorization,
        command.lab_id,
        command.user_id,
        athena_core_control::LabAction::ManageCompute,
    )
    .await?;
    let existing = match command.scope.as_str() {
        "personal" => {
            sqlx::query_scalar!(
                "SELECT id FROM compute_pools \
                 WHERE scope = 'personal' AND lab_id = $1 AND owner_user_id = $2 AND name = $3 \
                   AND retired_at IS NULL \
                 LIMIT 1 FOR UPDATE",
                command.lab_id,
                command.user_id,
                &command.name,
            )
            .fetch_optional(&mut *tx)
            .await?
        }
        "lab" => {
            sqlx::query_scalar!(
                "SELECT id FROM compute_pools \
                 WHERE scope = 'lab' AND lab_id = $1 AND name = $2 AND retired_at IS NULL \
                 LIMIT 1 FOR UPDATE",
                command.lab_id,
                &command.name,
            )
            .fetch_optional(&mut *tx)
            .await?
        }
        _ => {
            return Err(StoreError::Validation(
                "Compute pool scope must be personal or lab".to_string(),
            ));
        }
    };
    if existing.is_some() {
        return Err(StoreError::Conflict(format!(
            "A compute pool named '{}' already exists for this {} scope",
            command.name, command.scope
        )));
    }
    let id = Uuid::new_v4();
    let owner_user_id = if command.scope == "personal" {
        Some(command.user_id)
    } else {
        None
    };
    let row = sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, now()) \
         RETURNING id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at",
        id,
        command.lab_id,
        &command.scope,
        owner_user_id,
        &command.name,
        &command.metadata,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| match error {
        sqlx::Error::Database(db) if db.constraint().is_some() => StoreError::Conflict(format!(
            "A compute pool named '{}' already exists for this {} scope",
            command.name, command.scope
        )),
        other => StoreError::from(other),
    })?;
    tx.commit().await?;
    Ok(row_from_tuple((
        row.id,
        row.lab_id,
        row.scope,
        row.owner_user_id,
        row.name,
        row.metadata,
        row.created_at,
        row.retired_at,
    )))
}

/// Resolve an owned pool within its declared scope.
async fn find_owned_pool(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
) -> Result<ComputePoolRow, StoreError> {
    let row = sqlx::query!(
        "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
         FROM compute_pools \
         WHERE id = $1 AND retired_at IS NULL AND ( \
             (scope = 'lab' AND lab_id = $2) \
             OR (scope = 'personal' AND lab_id = $2 AND owner_user_id = $3) \
         )",
        compute_pool_id,
        lab_id,
        user_id,
    )
    .fetch_optional(pool)
    .await?;
    row.map(|row| {
        row_from_tuple((
            row.id,
            row.lab_id,
            row.scope,
            row.owner_user_id,
            row.name,
            row.metadata,
            row.created_at,
            row.retired_at,
        ))
    })
    .ok_or(StoreError::NotFound {
        entity: "ComputePool",
        id: compute_pool_id,
    })
}

pub async fn update_compute_pool_metadata(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
    metadata: serde_json::Value,
) -> Result<ComputePoolRow, StoreError> {
    let mut transaction = pool.begin().await?;
    require_lab_access_tx(
        &mut transaction,
        authorization,
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageCompute,
    )
    .await?;
    let row: Option<RowTuple> = athena_core_control_service::query_as_checked!(
        "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
         FROM compute_pools \
         WHERE id = $1 AND retired_at IS NULL AND ( \
             (scope = 'lab' AND lab_id = $2) \
             OR (scope = 'personal' AND lab_id = $2 AND owner_user_id = $3) \
         ) FOR UPDATE",
        compute_pool_id,
        lab_id,
        user_id,
    )
    .fetch_optional(&mut *transaction)
    .await?;
    if row.is_none() {
        return Err(StoreError::NotFound {
            entity: "ComputePool",
            id: compute_pool_id,
        });
    }
    let row = sqlx::query!(
        "UPDATE compute_pools SET metadata = $2 WHERE id = $1 \
         RETURNING id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at",
        compute_pool_id,
        &metadata,
    )
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;
    Ok(row_from_tuple((
        row.id,
        row.lab_id,
        row.scope,
        row.owner_user_id,
        row.name,
        row.metadata,
        row.created_at,
        row.retired_at,
    )))
}

/// The live conditions that must be clear before a pool can leave the live
/// namespace. Capacity is deliberately separate from workload: callers first
/// drain work and stop all connected endpoints. Idle enrollment credentials are
/// disabled by retirement and do not prevent it.
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct ComputePoolRetirementReadiness {
    pub active_or_queued_attempt_count: i64,
    pub active_endpoint_count: i64,
}

impl ComputePoolRetirementReadiness {
    pub const fn can_retire(self) -> bool {
        self.active_or_queued_attempt_count == 0 && self.active_endpoint_count == 0
    }

    fn conflict_message(self) -> String {
        let mut blockers = Vec::new();
        if self.active_or_queued_attempt_count > 0 {
            blockers.push(format!(
                "{} active or queued attempt{}",
                self.active_or_queued_attempt_count,
                if self.active_or_queued_attempt_count == 1 {
                    ""
                } else {
                    "s"
                }
            ));
        }
        if self.active_endpoint_count > 0 {
            blockers.push(format!(
                "{} connected compute endpoint{}",
                self.active_endpoint_count,
                if self.active_endpoint_count == 1 {
                    ""
                } else {
                    "s"
                }
            ));
        }
        format!(
            "Compute pool cannot be deleted while it has {}. Finish or cancel work and stop connected compute endpoints first.",
            blockers.join(", ")
        )
    }
}

/// Fence a pool-dependent command against concurrent retirement. Commands that
/// create queued work or dispatch work take the shared side; retirement takes
/// the exclusive side before inspecting readiness and retiring the pool.
pub(crate) async fn lock_active_compute_pool_tx(
    transaction: &mut Transaction<'_, Postgres>,
    compute_pool_id: Uuid,
) -> Result<(), StoreError> {
    let active_pool = sqlx::query_scalar!(
        "SELECT id FROM compute_pools WHERE id = $1 AND retired_at IS NULL FOR SHARE",
        compute_pool_id
    )
    .fetch_optional(&mut **transaction)
    .await?;
    if active_pool.is_none() {
        return Err(StoreError::Conflict(
            "Compute pool is retired or unavailable".to_string(),
        ));
    }
    Ok(())
}

/// Read the current retirement readiness for one pool. The DELETE command
/// recomputes this under the pool's exclusive lock, so this is UI guidance
/// rather than an authorization to retire stale state.
pub async fn compute_pool_retirement_readiness(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
) -> Result<ComputePoolRetirementReadiness, StoreError> {
    find_owned_pool(pool, lab_id, user_id, compute_pool_id).await?;
    compute_pool_retirement_readiness_for_pool(pool, compute_pool_id).await
}

async fn compute_pool_retirement_readiness_for_pool(
    pool: &PgPool,
    compute_pool_id: Uuid,
) -> Result<ComputePoolRetirementReadiness, StoreError> {
    let active_or_queued_attempt_count = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM execution_attempts \
         WHERE compute_pool_id = $1 \
           AND status NOT IN ('succeeded', 'failed', 'skipped', 'killed')",
        compute_pool_id
    )
    .fetch_one(pool)
    .await?;
    let active_endpoint_count = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoints \
        WHERE compute_pool_id = $1 \
          AND status = 'connected' AND connection_owner_id IS NOT NULL \
          AND connection_generation IS NOT NULL AND connection_lease_expires_at > now() \
          AND revoked_at IS NULL",
        compute_pool_id
    )
    .fetch_one(pool)
    .await?;
    Ok(ComputePoolRetirementReadiness {
        active_or_queued_attempt_count,
        active_endpoint_count,
    })
}

async fn compute_pool_retirement_readiness_tx(
    transaction: &mut Transaction<'_, Postgres>,
    compute_pool_id: Uuid,
) -> Result<ComputePoolRetirementReadiness, StoreError> {
    let active_or_queued_attempt_count = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM execution_attempts \
         WHERE compute_pool_id = $1 \
           AND status NOT IN ('succeeded', 'failed', 'skipped', 'killed')",
        compute_pool_id
    )
    .fetch_one(&mut **transaction)
    .await?;
    let active_endpoint_count = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM compute_endpoints \
        WHERE compute_pool_id = $1 \
          AND status = 'connected' AND connection_owner_id IS NOT NULL \
          AND connection_generation IS NOT NULL AND connection_lease_expires_at > now() \
          AND revoked_at IS NULL",
        compute_pool_id
    )
    .fetch_one(&mut **transaction)
    .await?;
    Ok(ComputePoolRetirementReadiness {
        active_or_queued_attempt_count,
        active_endpoint_count,
    })
}

/// Retire a drained pool without modifying attached capacity. Retired pools no
/// longer resolve in the active namespace while all durable history remains
/// intact for audit.
pub async fn retire_compute_pool(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    compute_pool_id: Uuid,
) -> Result<(), StoreError> {
    let mut transaction = pool.begin().await?;
    require_lab_access_tx(
        &mut transaction,
        authorization,
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageCompute,
    )
    .await?;
    let row: Option<RowTuple> = athena_core_control_service::query_as_checked!(
        "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
         FROM compute_pools \
         WHERE id = $1 AND ( \
             (scope = 'lab' AND lab_id = $2) \
             OR (scope = 'personal' AND lab_id = $2 AND owner_user_id = $3) \
         ) \
         FOR UPDATE",
        compute_pool_id,
        lab_id,
        user_id
    )
    .fetch_optional(&mut *transaction)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ComputePool",
            id: compute_pool_id,
        });
    };
    if row.7.is_some() {
        transaction.commit().await?;
        return Ok(());
    }

    let readiness = compute_pool_retirement_readiness_tx(&mut transaction, compute_pool_id).await?;
    if !readiness.can_retire() {
        return Err(StoreError::Conflict(readiness.conflict_message()));
    }

    let retired_at = Utc::now();
    sqlx::query!(
        "UPDATE compute_pools SET retired_at = $2 WHERE id = $1",
        compute_pool_id,
        retired_at
    )
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Compute-summary loaders.
// ---------------------------------------------------------------------------

/// Pools visible to one lab member: personal-owned and lab-scoped pools.
pub async fn list_compute_pools(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<Vec<ComputePoolRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
         FROM compute_pools WHERE retired_at IS NULL AND ( \
             (lab_id = $1 AND scope = 'personal' AND owner_user_id = $2) \
             OR (lab_id = $1 AND scope = 'lab') \
         ) \
         ORDER BY scope ASC, name ASC",
        lab_id,
        user_id,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row_from_tuple((
                row.id,
                row.lab_id,
                row.scope,
                row.owner_user_id,
                row.name,
                row.metadata,
                row.created_at,
                row.retired_at,
            ))
        })
        .collect())
}

/// One stable window and its total, observed in the same read snapshot.
pub async fn inspect_compute_pools(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    offset: i64,
    limit: i64,
) -> Result<(Vec<ComputePoolRow>, usize), StoreError> {
    if offset < 0 || limit < 0 {
        return Err(StoreError::Validation(
            "inspection offset and limit must be nonnegative".into(),
        ));
    }
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let total = sqlx::query_scalar!(
        "SELECT count(*) AS \"total!\" FROM compute_pools
         WHERE retired_at IS NULL AND lab_id = $1
           AND (scope = 'lab' OR (scope = 'personal' AND owner_user_id = $2))",
        lab_id,
        user_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let rows = sqlx::query!(
        "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at
         FROM compute_pools WHERE retired_at IS NULL AND lab_id = $1
           AND (scope = 'lab' OR (scope = 'personal' AND owner_user_id = $2))
         ORDER BY scope, name, id LIMIT $3 OFFSET $4",
        lab_id,
        user_id,
        limit,
        offset
    )
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((
        rows.into_iter()
            .map(|row| {
                row_from_tuple((
                    row.id,
                    row.lab_id,
                    row.scope,
                    row.owner_user_id,
                    row.name,
                    row.metadata,
                    row.created_at,
                    row.retired_at,
                ))
            })
            .collect(),
        total as usize,
    ))
}

async fn resolve_compute_pool_by_ref_connection(
    connection: &mut PgConnection,
    lab_id: Uuid,
    scope: &str,
    name: &str,
    user_id: Uuid,
) -> Result<ComputePoolRow, StoreError> {
    let name = name.trim();
    if name.is_empty() {
        return Err(StoreError::Validation(
            "Compute pool name cannot be empty".to_string(),
        ));
    }
    let row: Option<RowTuple> = match scope {
        "personal" => {
            athena_core_control_service::query_as_checked!(
                RowTuple,
                "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
             FROM compute_pools WHERE scope = 'personal' AND lab_id = $1 \
             AND owner_user_id = $3 AND name = $2 AND retired_at IS NULL",
                lab_id,
                name,
                user_id,
            )
            .fetch_optional(&mut *connection)
            .await?
        }
        "lab" => {
            athena_core_control_service::query_as_checked!(
                RowTuple,
                "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
             FROM compute_pools WHERE scope = 'lab' AND lab_id = $1 AND name = $2 \
             AND retired_at IS NULL",
                lab_id,
                name,
            )
            .fetch_optional(&mut *connection)
            .await?
        }
        _ => {
            return Err(StoreError::Validation(
                "Compute pool ref must include a valid scope and name".to_string(),
            ));
        }
    };
    row.map(row_from_tuple).ok_or_else(|| {
        StoreError::Validation(format!(
            "Compute pool '{name}' was not found for scope {scope}"
        ))
    })
}

/// Resolve a pool using the stable `{scope, name}` reference carried by run
/// profiles. Personal references are always resolved for the requesting user.
pub async fn resolve_compute_pool_by_ref(
    pool: &PgPool,
    lab_id: Uuid,
    scope: &str,
    name: &str,
    user_id: Uuid,
) -> Result<ComputePoolRow, StoreError> {
    let mut connection = pool.acquire().await?;
    resolve_compute_pool_by_ref_connection(&mut connection, lab_id, scope, name, user_id).await
}

/// (run_number, name) display fields for a set of runs.
pub async fn run_display_for_ids(
    pool: &PgPool,
    run_ids: &[Uuid],
) -> Result<Vec<(Uuid, i32, Option<String>)>, StoreError> {
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        "SELECT id, run_number, name FROM runs WHERE id = ANY($1)",
        run_ids
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.id, row.run_number, row.name))
        .collect())
}
