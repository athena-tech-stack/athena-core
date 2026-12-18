//! Claimed live discovery for one actor-selected attachment binding.

use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use chrono::Duration;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::store::session_attachment_mutations::{
    claim_visible_attachment_mutation, complete_attachment_mutation_claim,
    complete_attachment_mutation_claim_tx, try_claim_visible_attachment_binding_mutation,
    validate_attachment_authoring_context_id_tx,
    wait_claim_visible_selected_attachment_context_mutation, AttachmentMutationClaim,
    MutationClaimAttempt, MutationClaimBusy,
};
use crate::store::{
    authorization::AuthorizationService,
    discovery_projection::{upsert_live_discovery_projection_tx, DiscoveryProjectionWrite},
    session_lifecycle, StoreError,
};

const DISCOVERY_OPERATION_KIND: &str = "materialization_discovery";
const DISCOVERY_FOLLOW_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

#[derive(Debug, Clone)]
pub struct ClaimedDiscoverySurface {
    pub claim: AttachmentMutationClaim,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub target_kind: String,
    pub materialization_binding_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub worktree_path: String,
    pub branch_name: String,
    pub published_head_sha: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ObservedDiscoverySurface {
    pub target_kind: String,
    pub authoring_context_id: Option<Uuid>,
    pub branch_name: String,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub worktree_path: String,
    pub discovery: NativeDiscoverySnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FollowedDiscoveryClaim {
    claim_id: Uuid,
    authoring_context_id: Uuid,
}

#[derive(Debug, Clone)]
pub enum PinnedDiscoveryAdmission {
    Claimed(ClaimedDiscoverySurface),
    Followed(NativeDiscoverySnapshot),
}

#[derive(Debug, sqlx::FromRow)]
struct DiscoveryContextRow {
    lab_id: Uuid,
    workspace_id: Uuid,
    branch_name: String,
    published_head_sha: Option<String>,
}

fn clean(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Return the active discovery claim for one logical authoring surface.
///
/// Callers use this only after their own claim attempt observed contention.
/// A different operation remains a real conflict; only discovery may share a
/// discovery refresh.
async fn active_discovery_follower(
    pool: &PgPool,
    authoring_context_id: Uuid,
    binding_id: Uuid,
) -> Result<Option<FollowedDiscoveryClaim>, StoreError> {
    let active = athena_core_control_service::query_as_checked!(
        (Uuid, String),
        "SELECT claim.id, claim.operation_kind \
         FROM session_attachment_mutation_claims claim \
         JOIN attachment_mutation_checkouts checkout ON checkout.claim_id = claim.id \
         WHERE claim.authoring_context_id = $1 AND claim.status = 'active' \
           AND checkout.materialization_binding_id = $2 AND claim.lease_expires_at > now() \
         ORDER BY claim.created_at DESC, claim.id DESC LIMIT 1",
        authoring_context_id,
        binding_id
    )
    .fetch_optional(pool)
    .await?;
    match active {
        None => Ok(None),
        Some((claim_id, operation_kind)) if operation_kind == DISCOVERY_OPERATION_KIND => {
            Ok(Some(FollowedDiscoveryClaim {
                claim_id,
                authoring_context_id,
            }))
        }
        Some(_) => Err(StoreError::Conflict(format!(
            "checkout {binding_id} already has an active mutation"
        ))),
    }
}

/// Wait for one exact discovery leader and consume only the durable projection
/// it produced for the caller's pinned materialization generation.
///
/// `None` means the leader failed, expired, or refreshed a different binding;
/// the caller may compete to become the next leader. Request cancellation
/// cancels this wait naturally, while the durable claim remains recoverable.
async fn wait_followed_discovery_projection(
    pool: &PgPool,
    followed: FollowedDiscoveryClaim,
    materialization_binding_id: Uuid,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<Option<NativeDiscoverySnapshot>, StoreError> {
    loop {
        if cancellation.is_cancelled() {
            return Err(StoreError::InterruptPending);
        }
        let still_active = sqlx::query_scalar!(
            "SELECT status = 'active' AND lease_expires_at > now() AS \"active!\" \
             FROM session_attachment_mutation_claims \
             WHERE id = $1 AND authoring_context_id = $2 \
               AND operation_kind = 'materialization_discovery'",
            followed.claim_id,
            followed.authoring_context_id,
        )
        .fetch_optional(pool)
        .await?
        .unwrap_or(false);
        if !still_active {
            break;
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(StoreError::InterruptPending),
            _ = tokio::time::sleep(DISCOVERY_FOLLOW_POLL_INTERVAL) => {}
        }
    }

    let payload = sqlx::query_scalar!(
        r#"
        SELECT live.payload
        FROM session_attachment_mutation_claims claim
        JOIN live_discovery_payloads live
          ON live.authoring_context_id = claim.authoring_context_id
         AND live.materialization_binding_id = $3
         AND live.compute_endpoint_id = $4
         AND live.connection_generation = $5
         AND live.updated_at >= claim.created_at
        JOIN context_materialization_bindings binding
          ON binding.id = live.materialization_binding_id
         AND binding.authoring_context_id = live.authoring_context_id
         AND binding.compute_endpoint_id = live.compute_endpoint_id
         AND binding.binding_state = 'active'
         AND binding.released_at IS NULL
        JOIN compute_endpoints endpoint
          ON endpoint.id = live.compute_endpoint_id
         AND endpoint.connection_generation = live.connection_generation
         AND endpoint.status = 'connected'
         AND endpoint.connection_lease_expires_at > now()
         AND endpoint.revoked_at IS NULL
        JOIN context_materialization_observations observation
          ON observation.materialization_binding_id = binding.id
         AND observation.authoring_context_id = binding.authoring_context_id
         AND observation.connection_generation = endpoint.connection_generation
        WHERE claim.id = $1
          AND claim.authoring_context_id = $2
          AND claim.operation_kind = 'materialization_discovery'
          AND claim.status = 'completed'
          AND live.observed_head_sha
                IS NOT DISTINCT FROM observation.observed_head_sha
          AND live.observed_is_dirty = observation.observed_is_dirty
          AND NOT EXISTS (
              SELECT 1
              FROM attachment_mutation_checkouts later
              WHERE later.materialization_binding_id = live.materialization_binding_id
                AND later.created_at >= live.updated_at
          )
        LIMIT 1
        "#,
        followed.claim_id,
        followed.authoring_context_id,
        materialization_binding_id,
        compute_endpoint_id,
        connection_generation,
    )
    .fetch_optional(pool)
    .await?;
    payload
        .map(|payload| {
            NativeDiscoverySnapshot::from_storage_json(&payload).map_err(StoreError::Validation)
        })
        .transpose()
}

async fn discovery_context_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
) -> Result<DiscoveryContextRow, StoreError> {
    sqlx::query_as!(
        DiscoveryContextRow,
        "SELECT context.lab_id, attachment.workspace_id, context.branch_name, \
                published.commit_sha AS \"published_head_sha?\" \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN authoring_contexts context \
           ON context.id = $2 AND context.lab_id = session.lab_id \
          AND context.workspace_id = attachment.workspace_id \
         LEFT JOIN published_branch_heads published \
           ON published.lab_id = context.lab_id \
          AND published.repo_id = context.repo_id \
          AND published.branch_name = context.branch_name \
         WHERE attachment.id = $1 AND attachment.session_id = $3 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        claim.attachment_id,
        claim.authoring_context_id,
        claim.session_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Claimed discovery surface",
        id: claim.attachment_id,
    })
}

async fn read_claimed_discovery_surface(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    exact_binding_id: Option<Uuid>,
) -> Result<ClaimedDiscoverySurface, StoreError> {
    let mut tx = pool.begin().await?;
    let locked =
        session_lifecycle::lock_active_session_attachment(&mut tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Claimed discovery surface",
            id: claim.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(&mut tx, locked, claim.authoring_context_id)
        .await?;
    let surface = match exact_binding_id {
        Some(binding_id) => {
            super::effective_context::resolve_authoring_context_binding_surface_tx(
                &mut tx,
                claim.attachment_id,
                claim.user_id,
                claim.authoring_context_id,
                binding_id,
            )
            .await?
        }
        None => {
            super::resolve_authoring_context_runtime_surface_tx(
                &mut tx,
                claim.attachment_id,
                claim.user_id,
                claim.authoring_context_id,
            )
            .await?
        }
    }
    .ok_or_else(|| {
        StoreError::Conflict("claimed discovery surface has no active materialization".to_string())
    })?;
    let materialization_binding_id = surface.materialization_binding_id.ok_or_else(|| {
        StoreError::Conflict("claimed discovery surface has no binding".to_string())
    })?;
    let compute_endpoint_id = surface.host_compute_endpoint_id.ok_or_else(|| {
        StoreError::Conflict("claimed discovery surface has no host compute endpoint".to_string())
    })?;
    let connection_generation = surface.connection_generation.ok_or_else(|| {
        StoreError::Conflict(
            "claimed discovery surface has no connected endpoint generation".to_string(),
        )
    })?;
    let worktree_path = clean(surface.worktree_path.as_deref()).ok_or_else(|| {
        StoreError::Conflict("claimed discovery surface has no worktree path".to_string())
    })?;
    crate::store::session_attachment_mutations::reserve_mutation_checkout_tx(
        &mut tx,
        claim,
        compute_endpoint_id,
        connection_generation,
        Some(materialization_binding_id),
    )
    .await?;
    let row = discovery_context_row_tx(&mut tx, claim).await?;
    tx.commit().await?;
    Ok(ClaimedDiscoverySurface {
        claim,
        lab_id: row.lab_id,
        workspace_id: row.workspace_id,
        target_kind: surface.target_kind.to_string(),
        materialization_binding_id,
        compute_endpoint_id,
        connection_generation,
        worktree_path,
        branch_name: row.branch_name,
        published_head_sha: clean(row.published_head_sha.as_deref()),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn claim_visible_discovery_surface(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    lease_duration: Duration,
) -> Result<ClaimedDiscoverySurface, StoreError> {
    let claim = claim_visible_attachment_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        DISCOVERY_OPERATION_KIND,
        lease_duration,
    )
    .await?;
    finish_claimed_discovery_surface(pool, claim, None).await
}

#[allow(clippy::too_many_arguments)]
pub async fn wait_claim_visible_discovery_surface_for_context(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    lease_duration: Duration,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<ClaimedDiscoverySurface, StoreError> {
    let claim = wait_claim_visible_selected_attachment_context_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        authoring_context_id,
        DISCOVERY_OPERATION_KIND,
        lease_duration,
        cancellation,
    )
    .await?;
    finish_claimed_discovery_surface(pool, claim, None).await
}

#[allow(clippy::too_many_arguments)]
pub async fn claim_or_follow_visible_pinned_discovery_surface(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
    lease_duration: Duration,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<PinnedDiscoveryAdmission, StoreError> {
    loop {
        if cancellation.is_cancelled() {
            return Err(StoreError::InterruptPending);
        }
        match try_claim_visible_attachment_binding_mutation(
            pool,
            authorization,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            authoring_context_id,
            materialization_binding_id,
            DISCOVERY_OPERATION_KIND,
            lease_duration,
        )
        .await?
        {
            MutationClaimAttempt::Acquired(claim) => {
                return Ok(PinnedDiscoveryAdmission::Claimed(
                    finish_claimed_discovery_surface(pool, claim, Some(materialization_binding_id))
                        .await?,
                ));
            }
            MutationClaimAttempt::Busy(MutationClaimBusy::Checkout(busy_binding_id))
                if busy_binding_id == materialization_binding_id =>
            {
                if let Some(followed) = active_discovery_follower(
                    pool,
                    authoring_context_id,
                    materialization_binding_id,
                )
                .await?
                {
                    if let Some(discovery) = wait_followed_discovery_projection(
                        pool,
                        followed,
                        materialization_binding_id,
                        compute_endpoint_id,
                        connection_generation,
                        cancellation,
                    )
                    .await?
                    {
                        return Ok(PinnedDiscoveryAdmission::Followed(discovery));
                    }
                }
                // The owner either completed before lookup or did not produce
                // this exact projection. Compete for the now-free surface.
            }
            MutationClaimAttempt::Busy(busy) => return Err(busy.into_conflict()),
        }
    }
}

async fn finish_claimed_discovery_surface(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    exact_binding_id: Option<Uuid>,
) -> Result<ClaimedDiscoverySurface, StoreError> {
    match read_claimed_discovery_surface(pool, claim, exact_binding_id).await {
        Ok(surface) => Ok(surface),
        Err(error) => {
            if let Err(completion_error) =
                complete_attachment_mutation_claim(pool, claim, false).await
            {
                tracing::warn!(
                    %completion_error,
                    claim_id = %claim.id,
                    "failed to release rejected discovery claim"
                );
            }
            Err(error)
        }
    }
}

pub async fn abandon_claimed_discovery_surface(
    pool: &PgPool,
    claimed: &ClaimedDiscoverySurface,
) -> Result<(), StoreError> {
    complete_attachment_mutation_claim(pool, claimed.claim, false).await
}

pub async fn persist_claimed_discovery_observation(
    pool: &PgPool,
    claimed: &ClaimedDiscoverySurface,
    observed: ObservedDiscoverySurface,
) -> Result<(), StoreError> {
    const MAX_TRANSACTION_ATTEMPTS: u32 = 3;

    let mut attempt = 1_u32;
    loop {
        match persist_claimed_discovery_observation_once(pool, claimed, &observed).await {
            Err(error)
                if error.is_retryable_transaction_failure()
                    && attempt < MAX_TRANSACTION_ATTEMPTS =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(5 * u64::from(attempt))).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

async fn persist_claimed_discovery_observation_once(
    pool: &PgPool,
    claimed: &ClaimedDiscoverySurface,
    observed: &ObservedDiscoverySurface,
) -> Result<(), StoreError> {
    let head_sha = clean(observed.head_sha.as_deref());
    let branch_name = clean(Some(&observed.branch_name)).ok_or_else(|| {
        StoreError::Validation("attachment discovery observation has no branch".to_string())
    })?;
    let worktree_path = clean(Some(&observed.worktree_path)).ok_or_else(|| {
        StoreError::Validation("attachment discovery observation has no worktree".to_string())
    })?;
    observed
        .discovery
        .validate()
        .map_err(StoreError::Validation)?;
    let expected_context = Some(claimed.claim.authoring_context_id);
    if observed.target_kind != claimed.target_kind
        || observed.authoring_context_id != expected_context
        || branch_name != claimed.branch_name
    {
        return Err(StoreError::Conflict(
            "attachment discovery observation does not match the claimed surface".to_string(),
        ));
    }

    let mut tx = pool.begin().await?;
    let locked =
        session_lifecycle::lock_active_session_attachment(&mut tx, claimed.claim.attachment_id)
            .await?;
    if locked.session_id != claimed.claim.session_id || locked.user_id != claimed.claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Claimed discovery surface",
            id: claimed.claim.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(
        &mut tx,
        locked,
        claimed.claim.authoring_context_id,
    )
    .await?;
    if !super::super::action_fence::lock_live_compute_endpoint_generation_tx(
        &mut tx,
        claimed.compute_endpoint_id,
        claimed.connection_generation,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "claimed discovery endpoint generation is no longer live".to_string(),
        ));
    }
    super::super::session_attachment_mutations::require_mutation_checkout_tx(
        &mut tx,
        claimed.claim,
        claimed.compute_endpoint_id,
        claimed.connection_generation,
        Some(claimed.materialization_binding_id),
    )
    .await?;
    let surface = super::resolve_authoring_context_binding_surface_tx(
        &mut tx,
        claimed.claim.attachment_id,
        claimed.claim.user_id,
        claimed.claim.authoring_context_id,
        claimed.materialization_binding_id,
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict("claimed discovery materialization is unavailable".to_string())
    })?;
    if surface.host_compute_endpoint_id != Some(claimed.compute_endpoint_id)
        || surface.connection_generation != Some(claimed.connection_generation)
        || surface.target_kind != claimed.target_kind
    {
        return Err(StoreError::Conflict(
            "claimed discovery materialization changed".to_string(),
        ));
    }
    let row = discovery_context_row_tx(&mut tx, claimed.claim).await?;
    if row.lab_id != claimed.lab_id
        || row.workspace_id != claimed.workspace_id
        || row.branch_name != claimed.branch_name
    {
        return Err(StoreError::Conflict(
            "claimed discovery context changed".to_string(),
        ));
    }

    super::live_observation::persist_exact_observation_tx(
        &mut tx,
        super::live_observation::ExactBindingObservation {
            binding_id: claimed.materialization_binding_id,
            context_id: claimed.claim.authoring_context_id,
            endpoint_id: claimed.compute_endpoint_id,
            workspace_id: claimed.workspace_id,
            generation: claimed.connection_generation,
            path: &worktree_path,
            head: head_sha.as_deref(),
            dirty: observed.is_dirty,
            discovered: true,
        },
    )
    .await?;
    upsert_live_discovery_projection_tx(
        &mut tx,
        DiscoveryProjectionWrite {
            materialization_binding_id: claimed.materialization_binding_id,
            authoring_context_id: claimed.claim.authoring_context_id,
            compute_endpoint_id: claimed.compute_endpoint_id,
            connection_generation: claimed.connection_generation,
            observed_head_sha: head_sha.as_deref(),
            observed_is_dirty: observed.is_dirty,
            snapshot: &observed.discovery,
        },
    )
    .await?;
    complete_attachment_mutation_claim_tx(&mut tx, claimed.claim, true).await?;
    tx.commit().await?;
    Ok(())
}
