//! Durable compute identities and their enrollment tokens.
//!
//! An identity belongs to exactly one compute pool. Enrollment tokens create
//! endpoints but never authenticate an enrolled endpoint afterward; endpoint
//! runtime credentials have their own lifecycle. Both credential families are
//! bounded by the identity owner's current lab access.

use super::authorization::{authorize_lab_action_tx, AuthorizationService};
use athena_core_control::compute_identity::ComputeIdentityPermissions;
use athena_core_control::LabAction;
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::compute_pools::ComputePoolRow;
use super::{lab_access::require_lab_access_tx, StoreError};

#[derive(Debug, Clone, serde::Serialize)]
pub struct ComputeIdentityRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub compute_pool_id: Uuid,
    pub created_by_user_id: Option<Uuid>,
    pub owner_user_id: Uuid,
    pub name: String,
    pub status: String,
    pub daemon_enabled: bool,
    pub allowed_backends: serde_json::Value,
    pub metadata: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub pool: Option<ComputePoolRow>,
}

struct IdentityDbRow {
    id: Uuid,
    lab_id: Uuid,
    compute_pool_id: Uuid,
    created_by_user_id: Option<Uuid>,
    owner_user_id: Uuid,
    name: String,
    status: String,
    daemon_enabled: bool,
    allowed_backends: serde_json::Value,
    metadata: serde_json::Value,
    created_at: DateTime<Utc>,
    revoked_at: Option<DateTime<Utc>>,
}

fn identity_from_db(row: IdentityDbRow, pool: Option<ComputePoolRow>) -> ComputeIdentityRow {
    ComputeIdentityRow {
        id: row.id,
        lab_id: row.lab_id,
        compute_pool_id: row.compute_pool_id,
        created_by_user_id: row.created_by_user_id,
        owner_user_id: row.owner_user_id,
        name: row.name,
        status: row.status,
        daemon_enabled: row.daemon_enabled,
        allowed_backends: row.allowed_backends,
        metadata: row.metadata,
        created_at: row.created_at,
        revoked_at: row.revoked_at,
        pool,
    }
}

async fn pools_by_ids_connection(
    connection: &mut PgConnection,
    ids: &[Uuid],
) -> Result<std::collections::BTreeMap<Uuid, ComputePoolRow>, StoreError> {
    if ids.is_empty() {
        return Ok(Default::default());
    }
    let rows = athena_core_control_service::query_as_checked!(
        (
            Uuid,
            Uuid,
            String,
            Option<Uuid>,
            String,
            serde_json::Value,
            DateTime<Utc>,
            Option<DateTime<Utc>>,
        ),
        "SELECT id, lab_id, scope, owner_user_id, name, metadata, created_at, retired_at \
         FROM compute_pools WHERE id = ANY($1)",
        ids
    )
    .fetch_all(&mut *connection)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.0,
                ComputePoolRow {
                    id: row.0,
                    lab_id: row.1,
                    scope: row.2,
                    owner_user_id: row.3,
                    name: row.4,
                    metadata: row.5,
                    created_at: row.6,
                    retired_at: row.7,
                },
            )
        })
        .collect())
}

pub fn hash_compute_identity_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    format!("{:x}", hasher.finalize())
}

/// Identity projection and permissions captured by the same authorized transaction.
#[derive(Debug, Clone)]
pub struct AuthorizedComputeIdentity {
    pub identity: ComputeIdentityRow,
    pub permissions: ComputeIdentityPermissions,
}

impl AuthorizedComputeIdentity {
    fn new(identity: ComputeIdentityRow, user_id: Uuid, can_manage: bool) -> Self {
        let permissions = ComputeIdentityPermissions::for_user(
            identity.owner_user_id,
            user_id,
            can_manage,
            identity.status == "active",
        );
        Self {
            identity,
            permissions,
        }
    }
}

pub struct ComputeIdentityList {
    pub identities: Vec<AuthorizedComputeIdentity>,
    pub permissions: ComputeIdentityCreationPermissions,
}

async fn can_manage_compute_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<bool, StoreError> {
    let grant =
        authorize_lab_action_tx(tx, authorization, lab_id, user_id, LabAction::ViewCompute).await?;
    Ok(authorization
        .effective_lab_decision(
            athena_core_control::PrincipalRef::HumanUser(user_id),
            lab_id,
            &grant.effective_role,
            LabAction::ManageCompute,
        )?
        .is_allowed())
}

async fn identity_permissions_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    owner_user_id: Uuid,
    active: bool,
) -> Result<ComputeIdentityPermissions, StoreError> {
    let can_manage = can_manage_compute_tx(tx, authorization, lab_id, user_id).await?;
    Ok(ComputeIdentityPermissions::for_user(
        owner_user_id,
        user_id,
        can_manage,
        active,
    ))
}

#[derive(serde::Serialize)]
pub struct ComputeIdentityCreationPermissions {
    pub can_create_identity: bool,
}

/// The same authority check protects enrollment, runtime credentials and live
/// endpoint messages. Loss of the owning user’s lab access fences credential use.
pub async fn require_identity_use(
    pool: &PgPool,
    authorization: &AuthorizationService,
    identity_id: Uuid,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    require_identity_use_tx(&mut tx, authorization, identity_id).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn require_identity_use_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    identity_id: Uuid,
) -> Result<(), StoreError> {
    let row = sqlx::query!(
        "SELECT identity.owner_user_id, compute_pool.lab_id \
         FROM compute_identities identity \
         JOIN compute_pools compute_pool ON compute_pool.id = identity.compute_pool_id \
         WHERE identity.id = $1 AND identity.status = 'active' AND identity.revoked_at IS NULL \
           AND compute_pool.retired_at IS NULL",
        identity_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Forbidden("Compute identity is not active".into()))?;
    sqlx::query_scalar!(
        "SELECT id FROM users WHERE id = $1 AND is_active FOR SHARE",
        row.owner_user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Forbidden("Compute identity owner is inactive".into()))?;
    super::authorization::authorize_lab_role_tx(
        &mut **tx,
        authorization,
        row.lab_id,
        row.owner_user_id,
        LabAction::ManageCompute,
    )
    .await?;
    // Recheck and fence the identity after membership authorization. Ownership
    // is immutable, and revocation must serialize with enrollment admission.
    sqlx::query_scalar!(
        "SELECT identity.id FROM compute_identities identity \
         JOIN compute_pools compute_pool ON compute_pool.id = identity.compute_pool_id \
         WHERE identity.id = $1 AND identity.status = 'active' AND identity.revoked_at IS NULL \
           AND compute_pool.retired_at IS NULL FOR SHARE OF identity, compute_pool",
        identity_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Forbidden("Compute identity is not active".into()))?;
    Ok(())
}

pub async fn list_compute_identities(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    active_only: bool,
) -> Result<ComputeIdentityList, StoreError> {
    let mut tx = pool.begin().await?;
    let can_manage = can_manage_compute_tx(&mut tx, authorization, lab_id, user_id).await?;
    let rows = sqlx::query_as!(
        IdentityDbRow,
        "SELECT identity.id, compute_pool.lab_id, identity.compute_pool_id, \
                identity.created_by_user_id, identity.owner_user_id, identity.name, identity.status, \
                identity.daemon_enabled, identity.allowed_backends, identity.metadata, \
                identity.created_at, identity.revoked_at \
         FROM compute_identities identity \
         JOIN compute_pools compute_pool ON compute_pool.id = identity.compute_pool_id \
         WHERE compute_pool.lab_id = $1 AND (compute_pool.scope = 'lab' OR \
               (compute_pool.scope = 'personal' AND compute_pool.owner_user_id = $2)) \
               AND compute_pool.retired_at IS NULL \
               AND ($3 = FALSE OR identity.status = 'active') \
               AND identity.owner_user_id = $2 \
         ORDER BY identity.created_at ASC",
        lab_id,
        user_id,
        active_only
    )
    .fetch_all(&mut *tx)
    .await?;
    let pool_ids: Vec<Uuid> = rows.iter().map(|row| row.compute_pool_id).collect();
    let pools = pools_by_ids_connection(&mut tx, &pool_ids).await?;
    let identities = rows
        .into_iter()
        .map(|row| {
            let pool_row = pools.get(&row.compute_pool_id).cloned();
            AuthorizedComputeIdentity::new(identity_from_db(row, pool_row), user_id, can_manage)
        })
        .collect();
    tx.commit().await?;
    Ok(ComputeIdentityList {
        identities,
        permissions: ComputeIdentityCreationPermissions {
            can_create_identity: can_manage,
        },
    })
}

pub struct CreateComputeIdentity {
    pub lab_id: Uuid,
    pub created_by_user_id: Uuid,
    pub name: String,
    pub daemon_enabled: bool,
    pub token_hash: String,
    pub allowed_backends: serde_json::Value,
    pub metadata: serde_json::Value,
    pub compute_pool_id: Uuid,
}

pub async fn create_compute_identity(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: CreateComputeIdentity,
) -> Result<AuthorizedComputeIdentity, StoreError> {
    let mut tx = pool.begin().await?;
    require_lab_access_tx(
        &mut tx,
        authorization,
        command.lab_id,
        command.created_by_user_id,
        athena_core_control::LabAction::ManageCompute,
    )
    .await?;
    let pool_exists = sqlx::query_scalar!(
        "SELECT id FROM compute_pools \
         WHERE id = $1 AND lab_id = $2 AND retired_at IS NULL \
           AND (scope = 'lab' OR owner_user_id = $3) FOR SHARE",
        command.compute_pool_id,
        command.lab_id,
        command.created_by_user_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    if pool_exists.is_none() {
        return Err(StoreError::NotFound {
            entity: "ComputePool",
            id: command.compute_pool_id,
        });
    }
    let id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_identities \
             (id, compute_pool_id, created_by_user_id, name, status, daemon_enabled, \
              allowed_backends, metadata, created_at, owner_user_id) \
         VALUES ($1, $2, $3, $4, 'active', $5, $6, $7, now(), $3)",
        id,
        command.compute_pool_id,
        command.created_by_user_id,
        &command.name,
        command.daemon_enabled,
        &command.allowed_backends,
        &command.metadata
    )
    .execute(&mut *tx)
    .await
    .map_err(|error| match error {
        sqlx::Error::Database(db) if db.constraint().is_some() => StoreError::Conflict(format!(
            "A compute identity named '{}' already exists in this pool",
            command.name
        )),
        other => StoreError::from(other),
    })?;
    sqlx::query!(
        "INSERT INTO compute_identity_tokens \
             (id, compute_identity_id, token_hash, created_at) \
         VALUES ($1, $2, $3, now())",
        Uuid::new_v4(),
        id,
        &command.token_hash
    )
    .execute(&mut *tx)
    .await?;
    let identity = get_compute_identity_tx(&mut tx, command.lab_id, id).await?;
    let result = AuthorizedComputeIdentity::new(identity, command.created_by_user_id, true);
    tx.commit().await?;
    Ok(result)
}

pub async fn get_compute_identity_for_user(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    compute_identity_id: Uuid,
) -> Result<ComputeIdentityRow, StoreError> {
    let mut tx = pool.begin().await?;
    authorize_lab_action_tx(
        &mut tx,
        authorization,
        lab_id,
        user_id,
        LabAction::ViewCompute,
    )
    .await?;
    let identity = get_compute_identity_tx(&mut tx, lab_id, compute_identity_id).await?;
    if identity.owner_user_id != user_id {
        return Err(StoreError::NotFound {
            entity: "ComputeIdentity",
            id: compute_identity_id,
        });
    }
    tx.commit().await?;
    Ok(identity)
}

async fn get_compute_identity_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    compute_identity_id: Uuid,
) -> Result<ComputeIdentityRow, StoreError> {
    get_compute_identity_connection(&mut **tx, lab_id, compute_identity_id).await
}

async fn get_compute_identity_connection(
    connection: &mut PgConnection,
    lab_id: Uuid,
    compute_identity_id: Uuid,
) -> Result<ComputeIdentityRow, StoreError> {
    let row = sqlx::query_as!(
        IdentityDbRow,
        "SELECT identity.id, compute_pool.lab_id, identity.compute_pool_id, \
                identity.created_by_user_id, identity.owner_user_id, identity.name, identity.status, \
                identity.daemon_enabled, identity.allowed_backends, identity.metadata, \
                identity.created_at, identity.revoked_at \
         FROM compute_identities identity \
         JOIN compute_pools compute_pool ON compute_pool.id = identity.compute_pool_id \
         WHERE identity.id = $1 AND compute_pool.lab_id = $2 \
           AND compute_pool.retired_at IS NULL",
        compute_identity_id,
        lab_id
    )
    .fetch_optional(&mut *connection)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ComputeIdentity",
            id: compute_identity_id,
        });
    };
    let pools = pools_by_ids_connection(connection, &[row.compute_pool_id]).await?;
    let pool = pools.get(&row.compute_pool_id).cloned();
    Ok(identity_from_db(row, pool))
}

pub async fn rotate_compute_identity_token(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    compute_identity_id: Uuid,
    token_hash: String,
) -> Result<AuthorizedComputeIdentity, StoreError> {
    let mut tx = pool.begin().await?;
    let identity_row = get_compute_identity_tx(&mut tx, lab_id, compute_identity_id).await?;
    let permissions = identity_permissions_tx(
        &mut tx,
        authorization,
        lab_id,
        user_id,
        identity_row.owner_user_id,
        identity_row.status == "active",
    )
    .await?;
    if !permissions.can_rotate_token {
        return Err(StoreError::NotFound {
            entity: "ComputeIdentity",
            id: compute_identity_id,
        });
    }
    authorization
        .check_lab_action(&mut tx, lab_id, LabAction::ManageCompute)
        .await?;
    let identity = sqlx::query_scalar!(
        "SELECT identity.id FROM compute_identities identity \
         JOIN compute_pools compute_pool ON compute_pool.id = identity.compute_pool_id \
         WHERE identity.id = $1 AND compute_pool.lab_id = $2 AND identity.status = 'active' \
         FOR UPDATE OF identity",
        compute_identity_id,
        lab_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    if identity.is_none() {
        return Err(StoreError::NotFound {
            entity: "ComputeIdentity",
            id: compute_identity_id,
        });
    }
    sqlx::query!(
        "UPDATE compute_identity_tokens SET revoked_at = now() \
         WHERE compute_identity_id = $1 AND revoked_at IS NULL",
        compute_identity_id
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "INSERT INTO compute_identity_tokens \
             (id, compute_identity_id, token_hash, created_at) VALUES ($1, $2, $3, now())",
        Uuid::new_v4(),
        compute_identity_id,
        &token_hash
    )
    .execute(&mut *tx)
    .await?;
    let identity = get_compute_identity_tx(&mut tx, lab_id, compute_identity_id).await?;
    let result = AuthorizedComputeIdentity::new(identity, user_id, true);
    tx.commit().await?;
    Ok(result)
}

pub async fn revoke_compute_identity(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    compute_identity_id: Uuid,
) -> Result<AuthorizedComputeIdentity, StoreError> {
    let mut tx = pool.begin().await?;
    let identity_row = get_compute_identity_tx(&mut tx, lab_id, compute_identity_id).await?;
    let permissions = identity_permissions_tx(
        &mut tx,
        authorization,
        lab_id,
        user_id,
        identity_row.owner_user_id,
        identity_row.status == "active",
    )
    .await?;
    if !permissions.can_revoke {
        return Err(StoreError::NotFound {
            entity: "ComputeIdentity",
            id: compute_identity_id,
        });
    }
    authorization
        .check_lab_action(&mut tx, lab_id, LabAction::ManageCompute)
        .await?;
    let identity = sqlx::query_scalar!(
        "SELECT identity.id FROM compute_identities identity \
         JOIN compute_pools compute_pool ON compute_pool.id = identity.compute_pool_id \
         WHERE identity.id = $1 AND compute_pool.lab_id = $2 \
           AND identity.status = 'active' AND identity.revoked_at IS NULL \
         FOR UPDATE OF identity, compute_pool",
        compute_identity_id,
        lab_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    if identity.is_none() {
        return Err(StoreError::NotFound {
            entity: "ComputeIdentity",
            id: compute_identity_id,
        });
    }
    let compute_endpoint_ids = sqlx::query_scalar!(
        "SELECT id FROM compute_endpoints \
         WHERE compute_identity_id = $1 AND revoked_at IS NULL \
         ORDER BY id FOR UPDATE",
        compute_identity_id
    )
    .fetch_all(&mut *tx)
    .await?;
    let active_attempt_count =
        super::compute_endpoints::nonterminal_attempt_count_for_endpoints_tx(
            &mut tx,
            &compute_endpoint_ids,
        )
        .await?;
    if active_attempt_count != 0 {
        return Err(StoreError::Conflict(format!(
            "Compute identity has {active_attempt_count} active attempt{}. Finish or cancel work before revoking this identity.",
            if active_attempt_count == 1 { "" } else { "s" }
        )));
    }
    super::kubernetes_dispatches::require_cleanup_complete_tx(&mut tx, &compute_endpoint_ids)
        .await?;
    let revoked_at = Utc::now();
    let updated = sqlx::query!(
        "UPDATE compute_identities identity \
         SET status = 'revoked', revoked_at = COALESCE(revoked_at, $3) \
         FROM compute_pools compute_pool \
         WHERE identity.compute_pool_id = compute_pool.id AND identity.id = $1 \
           AND compute_pool.lab_id = $2",
        compute_identity_id,
        lab_id,
        revoked_at
    )
    .execute(&mut *tx)
    .await?;
    debug_assert_eq!(updated.rows_affected(), 1);
    sqlx::query!(
        "UPDATE compute_identity_tokens SET revoked_at = COALESCE(revoked_at, $2) \
         WHERE compute_identity_id = $1",
        compute_identity_id,
        revoked_at
    )
    .execute(&mut *tx)
    .await?;
    super::compute_endpoints::revoke_compute_endpoints_tx(
        &mut tx,
        &compute_endpoint_ids,
        revoked_at,
    )
    .await?;
    let identity = get_compute_identity_tx(&mut tx, lab_id, compute_identity_id).await?;
    let result = AuthorizedComputeIdentity::new(identity, user_id, true);
    tx.commit().await?;
    Ok(result)
}

/// Authenticate the presented credential while holding its authority through admission.
pub(super) async fn authenticate_compute_identity_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    token_hash: &str,
) -> Result<ComputeIdentityRow, StoreError> {
    let row = sqlx::query_as!(
        IdentityDbRow,
        "SELECT identity.id, compute_pool.lab_id, identity.compute_pool_id, \
                identity.created_by_user_id, identity.owner_user_id, identity.name, identity.status, \
                identity.daemon_enabled, identity.allowed_backends, identity.metadata, \
                identity.created_at, identity.revoked_at \
         FROM compute_identity_tokens token \
         JOIN compute_identities identity ON identity.id = token.compute_identity_id \
         JOIN compute_pools compute_pool ON compute_pool.id = identity.compute_pool_id \
         WHERE token.token_hash = $1 AND token.revoked_at IS NULL \
           AND identity.status = 'active' AND identity.revoked_at IS NULL \
           AND compute_pool.retired_at IS NULL",
        &token_hash
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::Forbidden(
            "Invalid compute identity enrollment token".to_string(),
        ));
    };
    require_identity_use_tx(tx, authorization, row.id).await?;
    let updated = sqlx::query!(
        "UPDATE compute_identity_tokens SET last_used_at = now() WHERE token_hash = $1 AND revoked_at IS NULL",
        &token_hash
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Forbidden(
            "Enrollment token has been revoked".into(),
        ));
    }
    let pools = pools_by_ids_connection(&mut **tx, &[row.compute_pool_id]).await?;
    let pool_row = pools.get(&row.compute_pool_id).cloned();
    Ok(identity_from_db(row, pool_row))
}

#[derive(Debug, Clone)]
pub struct CodeBundleRow {
    pub id: Uuid,
    pub storage_key: String,
    pub content_hash: String,
    pub size_bytes: i64,
}

/// get_by_repo_commit parity (repo_url pre-normalized by the caller).
pub async fn get_code_bundle_by_repo_commit(
    pool: &PgPool,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
) -> Result<Option<CodeBundleRow>, StoreError> {
    let row =
        super::code_bundles::code_bundle_by_repo_commit(pool, lab_id, repo_url, commit_sha).await?;
    Ok(row.map(|row| CodeBundleRow {
        id: row.id,
        storage_key: row.storage_key,
        content_hash: row.content_hash,
        size_bytes: row.size_bytes,
    }))
}
