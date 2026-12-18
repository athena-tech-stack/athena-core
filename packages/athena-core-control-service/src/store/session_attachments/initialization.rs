//! Durable admission and finalization for a missing attachment materialization.
//!
//! The endpoint command may outlive the API process that dispatched it. This
//! intent preserves the exact selection, authoring-pool, endpoint-generation,
//! claim, and binding identity needed for another replica to apply the
//! replayable result.

use athena_core_control::authoring_placement::AuthoringPlacementScope;
use chrono::Duration;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::live_observation::{clean, require_active_claim_tx};
use crate::store::session_attachment_mutations::{
    abandon_attachment_mutation_claim_tx, complete_attachment_mutation_claim_tx,
    validate_attachment_authoring_context_id_tx, AttachmentMutationClaim,
};
use crate::store::{session_authoring_placement, session_lifecycle, StoreError};

#[derive(Debug, Clone)]
pub struct AttachmentInitializationPlan {
    pub id: Uuid,
    pub command_id: Uuid,
    pub claim: AttachmentMutationClaim,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub selection_version: i32,
    pub authoring_placement_scope: AuthoringPlacementScope,
    pub target_compute_endpoint_id: Uuid,
    pub target_connection_generation: i64,
    pub target_repository_mount_path: String,
    pub target_repository_remote_name: String,
    pub branch_name: String,
    pub head_sha: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentInitializationObservation {
    pub head_sha: String,
    pub materialized_path: String,
}

#[derive(Debug, sqlx::FromRow)]
struct InitializationProjectionRow {
    id: Uuid,
    claim_token: Uuid,
    session_id: Uuid,
    attachment_id: Uuid,
    user_id: Uuid,
    authoring_context_id: Uuid,
    lab_id: Uuid,
    workspace_id: Uuid,
    selection_version: i32,
    authoring_compute_pool_id: Option<Uuid>,
    authoring_pool_version: i32,
    target_compute_endpoint_id: Uuid,
    connection_generation: i64,
    target_repository_mount_path: String,
    target_repository_remote_name: String,
    branch_name: String,
    head_sha: String,
}

#[allow(clippy::too_many_arguments)]
pub async fn prepare_attachment_initialization_tx(
    tx: &mut Transaction<'_, Postgres>,
    command_id: Uuid,
    claim: AttachmentMutationClaim,
    lab_id: Uuid,
    workspace_id: Uuid,
    selection_version: i32,
    authoring_placement_scope: AuthoringPlacementScope,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
    target_repository_mount_path: &str,
    target_repository_remote_name: &str,
    branch_name: &str,
    head_sha: &str,
    lease_duration: Duration,
) -> Result<AttachmentInitializationPlan, StoreError> {
    let target_repository_mount_path =
        clean(Some(target_repository_mount_path)).ok_or_else(|| {
            StoreError::Validation("initialization mount path is required".to_owned())
        })?;
    let target_repository_remote_name =
        clean(Some(target_repository_remote_name)).ok_or_else(|| {
            StoreError::Validation("initialization remote name is required".to_owned())
        })?;
    let branch_name = clean(Some(branch_name))
        .ok_or_else(|| StoreError::Validation("initialization branch is required".to_owned()))?;
    let head_sha = clean(Some(head_sha))
        .ok_or_else(|| StoreError::Validation("initialization head is required".to_owned()))?;
    if selection_version < 1
        || target_connection_generation < 1
        || lease_duration <= Duration::zero()
    {
        return Err(StoreError::Validation(
            "initialization requires a positive selection version, generation, and lease"
                .to_owned(),
        ));
    }

    let locked = session_lifecycle::lock_active_session_attachment(tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id
        || locked.user_id != claim.user_id
        || locked.workspace_id != workspace_id
        || locked.selected_authoring_context_id != claim.authoring_context_id
        || locked.version != selection_version
    {
        return Err(StoreError::Conflict(
            "attachment selection changed before initialization dispatch".to_owned(),
        ));
    }
    validate_attachment_authoring_context_id_tx(tx, locked, claim.authoring_context_id).await?;
    require_active_claim_tx(tx, claim).await?;
    crate::store::session_attachment_mutations::reserve_mutation_checkout_tx(
        tx,
        claim,
        target_compute_endpoint_id,
        target_connection_generation,
        None,
    )
    .await?;

    let context = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, String),
        "SELECT lab_id, workspace_id, branch_name \
         FROM authoring_contexts WHERE id = $1 FOR SHARE",
        claim.authoring_context_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if context.0 != lab_id || context.1 != workspace_id || context.2 != branch_name {
        return Err(StoreError::Conflict(
            "initialization context geometry changed before dispatch".to_owned(),
        ));
    }
    session_authoring_placement::require_current_authoring_placement_scope_tx(
        tx,
        lab_id,
        claim.session_id,
        claim.user_id,
        authoring_placement_scope,
    )
    .await?;
    let endpoint = session_authoring_placement::lock_authoring_endpoint_eligibility_tx(
        tx,
        lab_id,
        claim.user_id,
        workspace_id,
        target_compute_endpoint_id,
        authoring_placement_scope,
        Some(target_connection_generation),
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "authoring initialization target is no longer current or accessible".to_owned(),
        )
    })?;
    if endpoint.repository_mount_path != target_repository_mount_path
        || endpoint.repository_remote_name != target_repository_remote_name
    {
        return Err(StoreError::Conflict(
            "initialization repository mount changed before dispatch".to_owned(),
        ));
    }

    sqlx::query!(
        "UPDATE session_attachment_initialization_intents \
         SET status = 'expired', lease_expires_at = NULL, completed_at = now() \
         WHERE status = 'dispatching' AND lease_expires_at <= now() \
           AND (attachment_id = $1 OR authoring_context_id = $2)",
        claim.attachment_id,
        claim.authoring_context_id
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "INSERT INTO session_attachment_initialization_intents \
             (id, command_id, claim_token, session_id, attachment_id, user_id, \
              authoring_context_id, workspace_id, selection_version, \
              authoring_compute_pool_id, authoring_pool_version, \
              target_compute_endpoint_id, connection_generation, \
              target_repository_mount_path, target_repository_remote_name, \
              branch_name, head_sha, status, lease_expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, \
                 $14, $15, $16, $17, 'dispatching', \
                 now() + ($18::bigint * interval '1 second'))",
        claim.id,
        command_id,
        claim.claim_token,
        claim.session_id,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
        workspace_id,
        selection_version,
        authoring_placement_scope.selected_compute_pool_id,
        authoring_placement_scope.version,
        target_compute_endpoint_id,
        target_connection_generation,
        &target_repository_mount_path,
        &target_repository_remote_name,
        &branch_name,
        &head_sha,
        lease_duration.num_seconds()
    )
    .execute(&mut **tx)
    .await?;

    Ok(AttachmentInitializationPlan {
        id: claim.id,
        command_id,
        claim,
        lab_id,
        workspace_id,
        selection_version,
        authoring_placement_scope,
        target_compute_endpoint_id,
        target_connection_generation,
        target_repository_mount_path,
        target_repository_remote_name,
        branch_name,
        head_sha,
    })
}

pub async fn load_attachment_initialization_plan(
    pool: &PgPool,
    command_id: Uuid,
) -> Result<Option<AttachmentInitializationPlan>, StoreError> {
    let row = sqlx::query_as!(
        InitializationProjectionRow,
        "SELECT intent.id, intent.claim_token, intent.session_id, \
                intent.attachment_id, intent.user_id, intent.authoring_context_id, \
                context.lab_id, intent.workspace_id, intent.selection_version, \
                intent.authoring_compute_pool_id, intent.authoring_pool_version, \
                intent.target_compute_endpoint_id, intent.connection_generation, \
                intent.target_repository_mount_path, \
                intent.target_repository_remote_name, intent.branch_name, intent.head_sha \
         FROM session_attachment_initialization_intents intent \
         JOIN session_attachment_mutation_claims claim \
           ON claim.id = intent.id AND claim.claim_token = intent.claim_token \
          AND claim.session_id = intent.session_id \
          AND claim.attachment_id = intent.attachment_id \
          AND claim.user_id = intent.user_id \
          AND claim.authoring_context_id = intent.authoring_context_id \
         JOIN authoring_contexts context ON context.id = intent.authoring_context_id \
         WHERE intent.command_id = $1 AND intent.status = 'dispatching' \
           AND intent.lease_expires_at > now() \
           AND claim.status = 'active' AND claim.lease_expires_at > now()",
        command_id
    )
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let authoring_placement_scope =
        AuthoringPlacementScope::new(row.authoring_compute_pool_id, row.authoring_pool_version)
            .map_err(|error| {
                StoreError::Conflict(format!(
                    "stored initialization authoring scope is invalid: {error}"
                ))
            })?;
    Ok(Some(AttachmentInitializationPlan {
        id: row.id,
        command_id,
        claim: AttachmentMutationClaim {
            id: row.id,
            claim_token: row.claim_token,
            session_id: row.session_id,
            attachment_id: row.attachment_id,
            user_id: row.user_id,
            authoring_context_id: row.authoring_context_id,
        },
        lab_id: row.lab_id,
        workspace_id: row.workspace_id,
        selection_version: row.selection_version,
        authoring_placement_scope,
        target_compute_endpoint_id: row.target_compute_endpoint_id,
        target_connection_generation: row.connection_generation,
        target_repository_mount_path: row.target_repository_mount_path,
        target_repository_remote_name: row.target_repository_remote_name,
        branch_name: row.branch_name,
        head_sha: row.head_sha,
    }))
}

async fn lock_current_initialization_tx(
    tx: &mut Transaction<'_, Postgres>,
    plan: &AttachmentInitializationPlan,
) -> Result<(), StoreError> {
    let locked =
        session_lifecycle::lock_active_session_attachment(tx, plan.claim.attachment_id).await?;
    if locked.session_id != plan.claim.session_id
        || locked.user_id != plan.claim.user_id
        || locked.workspace_id != plan.workspace_id
        || locked.selected_authoring_context_id != plan.claim.authoring_context_id
        || locked.version != plan.selection_version
    {
        return Err(StoreError::Conflict(
            "attachment selection changed during initialization".to_owned(),
        ));
    }
    validate_attachment_authoring_context_id_tx(tx, locked, plan.claim.authoring_context_id)
        .await?;
    crate::store::session_attachment_mutations::require_mutation_checkout_tx(
        tx,
        plan.claim,
        plan.target_compute_endpoint_id,
        plan.target_connection_generation,
        None,
    )
    .await?;
    let intent = athena_core_control_service::query_as_checked!(
        (
            Uuid,
            i32,
            Option<Uuid>,
            i32,
            Uuid,
            i64,
            String,
            String,
            String,
            String
        ),
        "SELECT authoring_context_id, selection_version, \
                authoring_compute_pool_id, authoring_pool_version, \
                target_compute_endpoint_id, connection_generation, \
                target_repository_mount_path, target_repository_remote_name, \
                branch_name, head_sha \
         FROM session_attachment_initialization_intents \
         WHERE id = $1 AND command_id = $2 AND claim_token = $3 \
           AND session_id = $4 AND attachment_id = $5 AND user_id = $6 \
           AND workspace_id = $7 AND status = 'dispatching' \
           AND lease_expires_at > now() FOR UPDATE",
        plan.id,
        plan.command_id,
        plan.claim.claim_token,
        plan.claim.session_id,
        plan.claim.attachment_id,
        plan.claim.user_id,
        plan.workspace_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("initialization intent is no longer active".to_owned()))?;
    if intent.0 != plan.claim.authoring_context_id
        || intent.1 != plan.selection_version
        || intent.2 != plan.authoring_placement_scope.selected_compute_pool_id
        || intent.3 != plan.authoring_placement_scope.version
        || intent.4 != plan.target_compute_endpoint_id
        || intent.5 != plan.target_connection_generation
        || intent.6 != plan.target_repository_mount_path
        || intent.7 != plan.target_repository_remote_name
        || intent.8 != plan.branch_name
        || intent.9 != plan.head_sha
    {
        return Err(StoreError::Conflict(
            "initialization intent geometry changed".to_owned(),
        ));
    }
    session_authoring_placement::require_current_authoring_placement_scope_tx(
        tx,
        plan.lab_id,
        plan.claim.session_id,
        plan.claim.user_id,
        plan.authoring_placement_scope,
    )
    .await?;
    let endpoint = session_authoring_placement::lock_authoring_endpoint_eligibility_tx(
        tx,
        plan.lab_id,
        plan.claim.user_id,
        plan.workspace_id,
        plan.target_compute_endpoint_id,
        plan.authoring_placement_scope,
        Some(plan.target_connection_generation),
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "authoring initialization target is no longer current or accessible".to_owned(),
        )
    })?;
    if endpoint.repository_mount_path != plan.target_repository_mount_path
        || endpoint.repository_remote_name != plan.target_repository_remote_name
    {
        return Err(StoreError::Conflict(
            "initialization repository mount changed before finalization".to_owned(),
        ));
    }
    Ok(())
}

pub async fn finalize_attachment_initialization(
    pool: &PgPool,
    plan: &AttachmentInitializationPlan,
    observation: AttachmentInitializationObservation,
) -> Result<Uuid, StoreError> {
    let head_sha = clean(Some(&observation.head_sha))
        .ok_or_else(|| StoreError::Validation("initialized head is required".to_owned()))?;
    let materialized_path = clean(Some(&observation.materialized_path))
        .ok_or_else(|| StoreError::Validation("initialized path is required".to_owned()))?;
    if head_sha != plan.head_sha {
        return Err(StoreError::Conflict(
            "initialization result does not match its exact head".to_owned(),
        ));
    }

    let mut tx = pool.begin().await?;
    lock_current_initialization_tx(&mut tx, plan).await?;
    super::set_attachment_preferred_compute_endpoint_tx(
        &mut tx,
        plan.claim.attachment_id,
        plan.claim.user_id,
        plan.claim.authoring_context_id,
        plan.selection_version,
        plan.target_compute_endpoint_id,
    )
    .await?;
    let binding_id = super::upsert_materialization_binding_observation_tx(
        &mut tx,
        plan.id,
        plan.claim.attachment_id,
        plan.claim.user_id,
        plan.claim.authoring_context_id,
        plan.target_compute_endpoint_id,
        plan.workspace_id,
        "managed_worktree",
        &materialized_path,
        Some(plan.target_connection_generation),
        &head_sha,
        false,
    )
    .await?;
    if binding_id != plan.id {
        return Err(StoreError::Conflict(
            "initialization binding identity changed before finalization".to_owned(),
        ));
    }
    let updated = sqlx::query!(
        "UPDATE session_attachment_initialization_intents \
         SET status = 'succeeded', lease_expires_at = NULL, completed_at = now() \
         WHERE id = $1 AND command_id = $2 AND status = 'dispatching'",
        plan.id,
        plan.command_id
    )
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "initialization intent is no longer active".to_owned(),
        ));
    }
    super::record_attachment_preparation_outcome_tx(
        &mut tx,
        plan.claim.attachment_id,
        plan.claim.user_id,
        plan.selection_version,
        None,
    )
    .await?;
    complete_attachment_mutation_claim_tx(&mut tx, plan.claim, true).await?;
    tx.commit().await?;
    Ok(binding_id)
}

pub async fn completed_attachment_initialization_binding(
    pool: &PgPool,
    plan: &AttachmentInitializationPlan,
) -> Result<Option<Uuid>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT binding.id \
         FROM session_attachment_initialization_intents intent \
         JOIN context_materialization_bindings binding \
           ON binding.id = intent.id \
          AND binding.authoring_context_id = intent.authoring_context_id \
          AND binding.compute_endpoint_id = intent.target_compute_endpoint_id \
          AND binding.workspace_id = intent.workspace_id \
          AND binding.binding_kind = 'managed_worktree' \
          AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         WHERE intent.id = $1 AND intent.command_id = $2 \
           AND intent.claim_token = $3 AND intent.status = 'succeeded'",
        plan.id,
        plan.command_id,
        plan.claim.claim_token
    )
    .fetch_optional(pool)
    .await?)
}

pub async fn abort_attachment_initialization(
    pool: &PgPool,
    plan: &AttachmentInitializationPlan,
    failure: &athena_core_control::Failure,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let locked =
        session_lifecycle::lock_active_session_attachment(&mut tx, plan.claim.attachment_id)
            .await?;
    if locked.session_id != plan.claim.session_id
        || locked.user_id != plan.claim.user_id
        || locked.workspace_id != plan.workspace_id
    {
        return Err(StoreError::Conflict(
            "attachment initialization geometry changed".to_owned(),
        ));
    }
    let intent = sqlx::query_scalar!(
        "SELECT id FROM session_attachment_initialization_intents \
         WHERE id = $1 AND command_id = $2 AND claim_token = $3 \
           AND attachment_id = $4 AND user_id = $5 \
           AND authoring_context_id = $6 AND status = 'dispatching' \
         FOR UPDATE",
        plan.id,
        plan.command_id,
        plan.claim.claim_token,
        plan.claim.attachment_id,
        plan.claim.user_id,
        plan.claim.authoring_context_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    if intent.is_none() {
        return Err(StoreError::Conflict(
            "initialization intent is no longer active".to_owned(),
        ));
    }
    sqlx::query!(
        "UPDATE session_attachment_initialization_intents \
         SET status = 'failed', lease_expires_at = NULL, completed_at = now() \
         WHERE id = $1 AND status = 'dispatching'",
        plan.id
    )
    .execute(&mut *tx)
    .await?;
    super::record_attachment_preparation_outcome_tx(
        &mut tx,
        plan.claim.attachment_id,
        plan.claim.user_id,
        plan.selection_version,
        Some(failure),
    )
    .await?;
    abandon_attachment_mutation_claim_tx(&mut tx, plan.claim).await?;
    tx.commit().await?;
    Ok(())
}
