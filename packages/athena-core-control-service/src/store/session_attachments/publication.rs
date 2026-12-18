//! Claimed publication/reconciliation state for one attachment surface.
//!
//! The generic mutation claim is the durable exclusion fence. This module is
//! the sole owner that turns that fence into a publication target, persists a
//! post-claim live observation, and atomically finalizes publish/reconcile
//! outcomes. Mutable provenance, live placement, and the shared published
//! branch pointer remain separate durable facts.

use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use chrono::{Duration, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::live_observation::{claimed_context_row_tx, clean};
use super::surface_availability::{SurfaceAvailabilityDecision, SurfaceFacts, SurfaceLifecycle};
use crate::store::session_attachment_mutations::{
    claim_visible_attachment_binding_mutation, claim_visible_attachment_mutation,
    claim_visible_selected_attachment_context_mutation, complete_attachment_mutation_claim,
    complete_attachment_mutation_claim_tx, validate_attachment_authoring_context_id_tx,
    wait_claim_visible_attachment_binding_mutation,
    wait_claim_visible_selected_attachment_context_mutation, AttachmentMutationClaim,
};
use crate::store::{session_lifecycle, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationOperation {
    Publish,
    Reconcile,
}

impl PublicationOperation {
    pub(crate) fn claim_kind(self) -> &'static str {
        match self {
            Self::Publish => "materialization_push",
            Self::Reconcile => "materialization_reconcile",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClaimedPublicationSurface {
    pub claim: AttachmentMutationClaim,
    pub operation: PublicationOperation,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub repo_id: String,
    pub branch_name: String,
    pub target_kind: String,
    pub materialization_binding_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub worktree_path: Option<String>,
    pub canonical_remote_name: String,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub published_head_sha: Option<String>,
}

/// A published revision exists when its immutable snapshot is present.
/// Transport artifact availability (code bundles, images) is validated per node
/// against the resolved launch policy rather than via a repo-wide heuristic.
pub async fn published_revision_is_runnable(
    pool: &PgPool,
    lab_id: Uuid,
    repo_id: &str,
    commit_sha: &str,
) -> Result<bool, StoreError> {
    let exists = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1
            FROM published_snapshots snapshot
            WHERE snapshot.lab_id = $1
              AND snapshot.repo_id = $2
              AND snapshot.commit_sha = $3
        ) AS "exists!"
        "#,
        lab_id,
        repo_id,
        commit_sha,
    )
    .fetch_one(pool)
    .await?;
    Ok(exists)
}

async fn read_claimed_surface(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    operation: PublicationOperation,
    exact_binding_id: Option<Uuid>,
) -> Result<ClaimedPublicationSurface, StoreError> {
    let mut tx = pool.begin().await?;
    let locked =
        session_lifecycle::lock_active_session_attachment(&mut tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Claimed publication surface",
            id: claim.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(&mut tx, locked, claim.authoring_context_id)
        .await?;
    let surface = match exact_binding_id {
        Some(binding_id) => {
            super::resolve_authoring_context_binding_surface_tx(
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
        StoreError::Conflict(
            "claimed publication surface has no active materialization".to_string(),
        )
    })?;
    let compute_endpoint_id = surface.host_compute_endpoint_id.ok_or_else(|| {
        StoreError::Conflict("claimed publication surface has no host compute_endpoint".to_string())
    })?;
    let binding_id = surface.materialization_binding_id.ok_or_else(|| {
        StoreError::Conflict("claimed publication surface has no binding generation".to_string())
    })?;
    let connection_generation = surface.connection_generation.ok_or_else(|| {
        StoreError::Conflict("publication endpoint generation unavailable".into())
    })?;
    crate::store::session_attachment_mutations::reserve_mutation_checkout_tx(
        &mut tx,
        claim,
        compute_endpoint_id,
        connection_generation,
        Some(binding_id),
    )
    .await?;
    if operation == PublicationOperation::Publish {
        crate::store::session_attachment_mutations::reserve_mutation_publication_tx(&mut tx, claim)
            .await?;
    }
    let row = claimed_context_row_tx(&mut tx, claim, binding_id, compute_endpoint_id).await?;
    let branch_name = clean(Some(&row.branch_name)).ok_or_else(|| {
        StoreError::Conflict("claimed publication surface has no branch".to_string())
    })?;
    tx.commit().await?;
    Ok(ClaimedPublicationSurface {
        claim,
        operation,
        lab_id: row.lab_id,
        workspace_id: row.workspace_id,
        repo_id: row.repo_id,
        branch_name,
        target_kind: surface.target_kind.to_string(),
        materialization_binding_id: binding_id,
        compute_endpoint_id,
        connection_generation,
        worktree_path: clean(surface.worktree_path.as_deref()),
        canonical_remote_name: clean(Some(&row.canonical_remote_name)).ok_or_else(|| {
            StoreError::Conflict("claimed publication surface has no canonical remote".to_string())
        })?,
        head_sha: clean(row.head_sha.as_deref()),
        is_dirty: row.is_dirty,
        published_head_sha: clean(row.published_head_sha.as_deref()),
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn claim_visible_publication_surface(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    operation: PublicationOperation,
    lease_duration: Duration,
) -> Result<ClaimedPublicationSurface, StoreError> {
    let claim = claim_visible_attachment_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        operation.claim_kind(),
        lease_duration,
    )
    .await?;
    finish_claimed_publication_surface(pool, claim, operation, None).await
}

/// Claim publication for the context reserved before this operation began.
/// A newer attachment selection is rejected before target resolution or
/// compute_endpoint I/O, so the durable Preparing run cannot mutate another surface.
#[allow(clippy::too_many_arguments)]
pub async fn claim_visible_publication_surface_for_context(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    operation: PublicationOperation,
    lease_duration: Duration,
) -> Result<ClaimedPublicationSurface, StoreError> {
    let claim = claim_visible_selected_attachment_context_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        authoring_context_id,
        operation.claim_kind(),
        lease_duration,
    )
    .await?;
    finish_claimed_publication_surface(pool, claim, operation, None).await
}

/// Claim an already compiled model-step context without following or
/// requiring the actor's newer selection. The caller must additionally verify
/// the compiled physical binding before daemon I/O.
#[allow(clippy::too_many_arguments)]
pub async fn claim_visible_pinned_publication_surface(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    operation: PublicationOperation,
    lease_duration: Duration,
) -> Result<ClaimedPublicationSurface, StoreError> {
    let claim = claim_visible_attachment_binding_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        authoring_context_id,
        materialization_binding_id,
        operation.claim_kind(),
        lease_duration,
    )
    .await?;
    finish_claimed_publication_surface(pool, claim, operation, Some(materialization_binding_id))
        .await
}

/// Take over the exact physical route reserved by Publish-and-Run after any
/// prior publication claim expires. The route is revalidated after claim
/// acquisition; waiting never follows a newer user selection.
#[allow(clippy::too_many_arguments)]
pub async fn wait_claim_visible_pinned_publication_surface(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    operation: PublicationOperation,
    lease_duration: Duration,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<ClaimedPublicationSurface, StoreError> {
    loop {
        let claim = wait_claim_visible_attachment_binding_mutation(
            pool,
            authorization,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            authoring_context_id,
            materialization_binding_id,
            operation.claim_kind(),
            lease_duration,
            cancellation,
        )
        .await?;
        match finish_claimed_publication_surface(
            pool,
            claim,
            operation,
            Some(materialization_binding_id),
        )
        .await
        {
            Ok(surface) => return Ok(surface),
            Err(error)
                if error.conflict_kind()
                    == Some(crate::store::StoreConflictKind::AttachmentMutationBusy) =>
            {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(StoreError::InterruptPending),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(250)) => {}
                }
            }
            Err(error) => return Err(error),
        }
    }
}

/// Wait for the exact attachment context reserved by Publish-and-Run, then
/// claim its publication surface. Ordinary publication remains fail-fast.
#[allow(clippy::too_many_arguments)]
pub async fn wait_claim_visible_publication_surface_for_context(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    operation: PublicationOperation,
    lease_duration: Duration,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<ClaimedPublicationSurface, StoreError> {
    loop {
        let claim = wait_claim_visible_selected_attachment_context_mutation(
            pool,
            authorization,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            authoring_context_id,
            operation.claim_kind(),
            lease_duration,
            cancellation,
        )
        .await?;
        match finish_claimed_publication_surface(pool, claim, operation, None).await {
            Ok(surface) => return Ok(surface),
            Err(error)
                if error.conflict_kind()
                    == Some(crate::store::StoreConflictKind::AttachmentMutationBusy) =>
            {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(StoreError::InterruptPending),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(250)) => {}
                }
            }
            Err(error) => return Err(error),
        }
    }
}

/// Claim the caller's selected checkout for the public SessionRepo API.
#[allow(clippy::too_many_arguments)]
pub async fn claim_public_reconciliation_surface(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    principal: &crate::store::session_api_authority::SessionApiPrincipal,
    session_id: Uuid,
    attachment_id: Uuid,
    expected_selection_version: i32,
    lease_duration: Duration,
) -> Result<ClaimedPublicationSurface, StoreError> {
    claim_public_surface(
        pool,
        authorization,
        principal,
        session_id,
        attachment_id,
        expected_selection_version,
        PublicationOperation::Reconcile,
        lease_duration,
    )
    .await
}

/// Claim the caller's selected checkout for public SessionRepo publication.
#[allow(clippy::too_many_arguments)]
pub async fn claim_public_publication_surface(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    principal: &crate::store::session_api_authority::SessionApiPrincipal,
    session_id: Uuid,
    attachment_id: Uuid,
    expected_selection_version: i32,
    lease_duration: Duration,
) -> Result<ClaimedPublicationSurface, StoreError> {
    claim_public_surface(
        pool,
        authorization,
        principal,
        session_id,
        attachment_id,
        expected_selection_version,
        PublicationOperation::Publish,
        lease_duration,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn claim_public_surface<'a>(
    pool: &PgPool,
    authorization: &crate::store::authorization::AuthorizationService,
    principal: &crate::store::session_api_authority::SessionApiPrincipal,
    session_id: Uuid,
    attachment_id: Uuid,
    selection_fence: impl Into<crate::store::session_attachment_mutations::AttachmentSelectionFence<'a>>,
    operation: PublicationOperation,
    lease_duration: Duration,
) -> Result<ClaimedPublicationSurface, StoreError> {
    use crate::store::session_attachment_mutations::AttachmentSelectionFence;
    let selection_fence = selection_fence.into();
    let binding = match selection_fence {
        AttachmentSelectionFence::Version(_) => None,
        AttachmentSelectionFence::Sampled { route, .. } => {
            Some(route.materialization_binding_id.ok_or_else(|| {
                StoreError::Conflict(
                    "Pinned publication route has no materialization binding".to_owned(),
                )
            })?)
        }
    };
    let claim =
        crate::store::session_attachment_mutations::claim_public_attachment_selection_mutation(
            pool,
            authorization,
            principal,
            session_id,
            attachment_id,
            selection_fence,
            operation.claim_kind(),
            lease_duration,
        )
        .await?;
    finish_claimed_publication_surface(pool, claim, operation, binding).await
}

async fn finish_claimed_publication_surface(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    operation: PublicationOperation,
    exact_binding_id: Option<Uuid>,
) -> Result<ClaimedPublicationSurface, StoreError> {
    match read_claimed_surface(pool, claim, operation, exact_binding_id).await {
        Ok(surface) => Ok(surface),
        Err(error) => {
            if let Err(completion_error) =
                complete_attachment_mutation_claim(pool, claim, false).await
            {
                tracing::warn!(
                    %completion_error,
                    claim_id = %claim.id,
                    "failed to release rejected publication claim"
                );
            }
            Err(error)
        }
    }
}

pub async fn persist_claimed_live_observation(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
    connection_generation: i64,
    observed: super::ObservedMaterializationSurface,
) -> Result<ClaimedPublicationSurface, StoreError> {
    let persisted = super::persist_claimed_materialization_observation(
        pool,
        &super::ClaimedLiveObservationSurface {
            claim: claimed.claim,
            lab_id: claimed.lab_id,
            workspace_id: claimed.workspace_id,
            repo_id: claimed.repo_id.clone(),
            branch_name: claimed.branch_name.clone(),
            target_kind: claimed.target_kind.clone(),
            materialization_binding_id: claimed.materialization_binding_id,
            compute_endpoint_id: claimed.compute_endpoint_id,
            connection_generation,
        },
        observed,
    )
    .await?;

    let mut refreshed = claimed.clone();
    refreshed.worktree_path = Some(persisted.worktree_path);
    refreshed.head_sha = Some(persisted.head_sha);
    refreshed.is_dirty = persisted.is_dirty;
    refreshed.published_head_sha = persisted.published_head_sha;
    Ok(refreshed)
}

pub async fn claimed_availability_decision(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
) -> Result<SurfaceAvailabilityDecision, StoreError> {
    let attachment = athena_core_control_service::query_as_checked!(
        (Option<String>, String),
        "SELECT attachment.seed_branch_name, lab.default_branch \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN labs lab ON lab.id = session.lab_id \
         WHERE attachment.id = $1 AND attachment.session_id = $2 \
           AND attachment.user_id = $3 \
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL",
        claimed.claim.attachment_id,
        claimed.claim.session_id,
        claimed.claim.user_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: claimed.claim.attachment_id,
    })?;
    let lifecycle = if claimed.is_dirty {
        SurfaceLifecycle::Dirty
    } else if claimed.head_sha.is_some() && claimed.head_sha != claimed.published_head_sha {
        SurfaceLifecycle::Unpublished
    } else {
        SurfaceLifecycle::Ready
    };
    Ok(SurfaceAvailabilityDecision::derive(SurfaceFacts {
        lifecycle,
        preparation_failed: false,
        worktree_path: claimed.worktree_path.clone(),
        branch_name: Some(claimed.branch_name.clone()),
        attachment_seed_branch_name: clean(attachment.0.as_deref()),
        initial_seed_commit_sha: None,
        default_branch_name: clean(Some(&attachment.1)).unwrap_or_else(|| "main".to_string()),
        head_sha: claimed.head_sha.clone(),
        published_head_sha: claimed.published_head_sha.clone(),
        is_dirty: claimed.is_dirty,
    }))
}

async fn validate_finalization_geometry_tx(
    tx: &mut Transaction<'_, Postgres>,
    claimed: &ClaimedPublicationSurface,
) -> Result<(), StoreError> {
    let locked =
        session_lifecycle::lock_active_session_attachment(tx, claimed.claim.attachment_id).await?;
    if locked.session_id != claimed.claim.session_id || locked.user_id != claimed.claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Claimed publication surface",
            id: claimed.claim.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(tx, locked, claimed.claim.authoring_context_id)
        .await?;
    super::super::session_attachment_mutations::require_mutation_checkout_tx(
        tx,
        claimed.claim,
        claimed.compute_endpoint_id,
        claimed.connection_generation,
        Some(claimed.materialization_binding_id),
    )
    .await?;
    if claimed.operation == PublicationOperation::Publish {
        let owns_publication = sqlx::query_scalar!(
            "SELECT reserves_publication FROM session_attachment_mutation_claims WHERE id = $1",
            claimed.claim.id,
        )
        .fetch_one(&mut **tx)
        .await?;
        if !owns_publication {
            return Err(StoreError::Conflict(
                "operation does not own the published branch".into(),
            ));
        }
    }
    let surface = super::resolve_authoring_context_binding_surface_tx(
        tx,
        claimed.claim.attachment_id,
        claimed.claim.user_id,
        claimed.claim.authoring_context_id,
        claimed.materialization_binding_id,
    )
    .await?
    .ok_or_else(|| StoreError::Conflict("claimed publication surface disappeared".to_string()))?;
    if surface.host_compute_endpoint_id != Some(claimed.compute_endpoint_id)
        || surface.connection_generation != Some(claimed.connection_generation)
        || surface.target_kind != claimed.target_kind
    {
        return Err(StoreError::Conflict(
            "claimed publication surface changed before finalization".to_string(),
        ));
    }
    Ok(())
}

async fn finalize_published_head_tx(
    tx: &mut Transaction<'_, Postgres>,
    claimed: &ClaimedPublicationSurface,
    head_sha: &str,
    discovery: &NativeDiscoverySnapshot,
) -> Result<(), StoreError> {
    if claimed.operation != PublicationOperation::Publish {
        return Err(StoreError::Validation(
            "reconcile claim cannot finalize a published snapshot".to_string(),
        ));
    }
    let head_sha = clean(Some(head_sha)).ok_or_else(|| {
        StoreError::Validation("published attachment head is required".to_string())
    })?;
    if claimed.head_sha.as_deref() != Some(head_sha.as_str()) {
        return Err(StoreError::Conflict(
            "published head does not match the claimed local provenance".to_string(),
        ));
    }
    let snapshot = crate::store::authoring_context::canonical_published_snapshot_parts(discovery)?;

    validate_finalization_geometry_tx(tx, claimed).await?;
    crate::store::authoring_context::compare_and_set_published_branch_head_tx(
        tx,
        claimed.lab_id,
        &claimed.repo_id,
        &claimed.branch_name,
        claimed.published_head_sha.as_deref(),
        &head_sha,
        Utc::now(),
    )
    .await?;
    let now = Utc::now();
    crate::store::authoring_context::insert_published_snapshot_once_tx(
        tx,
        claimed.lab_id,
        &claimed.repo_id,
        &head_sha,
        &snapshot.manifest,
        &snapshot.discovery_payload,
        &snapshot.sdk_versions,
        &snapshot.scan_errors,
        now,
    )
    .await?;
    let verified = sqlx::query!(
        "UPDATE context_materialization_observations \
             SET last_discovered_sha = $3, last_seen_at = $4, updated_at = $4 \
             WHERE materialization_binding_id = $1 AND authoring_context_id = $2 \
               AND observed_head_sha = $3 AND observed_is_dirty = false",
        claimed.materialization_binding_id,
        claimed.claim.authoring_context_id,
        &head_sha,
        now
    )
    .execute(&mut **tx)
    .await?;
    if verified.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "attachment publication provenance changed before snapshot finalization".to_string(),
        ));
    }
    sqlx::query!("INSERT INTO authoring_context_verification_states \
                 (id, authoring_context_id, last_verified_snapshot_commit_sha, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $4) \
             ON CONFLICT (authoring_context_id) DO UPDATE SET \
               last_verified_snapshot_commit_sha = EXCLUDED.last_verified_snapshot_commit_sha, \
               updated_at = EXCLUDED.updated_at", Uuid::new_v4(), claimed.claim.authoring_context_id, &head_sha, now)
    .execute(&mut **tx)
    .await?;
    complete_attachment_mutation_claim_tx(tx, claimed.claim, true).await?;
    Ok(())
}

async fn finalize_published_head(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
    head_sha: &str,
    discovery: &NativeDiscoverySnapshot,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    finalize_published_head_tx(&mut tx, claimed, head_sha, discovery).await?;
    tx.commit().await?;
    Ok(())
}

/// Publish-and-Run atomically advances the branch pointer together with the
/// exact immutable discovery input required to make the commit runnable.
pub async fn finalize_published_head_with_snapshot(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
    head_sha: &str,
    discovery: &NativeDiscoverySnapshot,
) -> Result<(), StoreError> {
    finalize_published_head(pool, claimed, head_sha, discovery).await
}

/// Return the exact daemon-independent discovery bytes that immutable
/// publication will insert. Publish-and-Run compiles from this value before
/// committing it, so the compiler and the durable snapshot consume identical
/// source bytes.
pub fn canonical_published_discovery_snapshot(
    discovery: &NativeDiscoverySnapshot,
) -> Result<NativeDiscoverySnapshot, StoreError> {
    discovery.validate().map_err(StoreError::Validation)?;
    Ok(discovery.clone())
}

/// Complete Publish-and-Run at one durable commit point.
///
/// The run finalizer executes first inside the transaction so a response-loss
/// retry can recognize its idempotency record even though the publication
/// claim was completed by the original commit. On the first execution every
/// run write is still rolled back if publication geometry, CAS, immutable
/// snapshot insertion, observation verification, or claim completion fails.
pub async fn finalize_published_head_and_start_preparing_run(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
    head_sha: &str,
    discovery: &NativeDiscoverySnapshot,
    request_id: &str,
    run_id: Uuid,
    finalization: crate::store::PreparingRunFinalization,
) -> Result<crate::store::CreatePreparedRunOutcome, StoreError> {
    if claimed.operation != PublicationOperation::Publish {
        return Err(StoreError::Validation(
            "reconcile claim cannot finalize a preparing run".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let outcome = crate::store::run_lifecycle::finalize_and_start_preparing_run_tx(
        &mut tx,
        request_id,
        run_id,
        finalization,
    )
    .await?;
    if !outcome.idempotent_replay {
        finalize_published_head_tx(&mut tx, claimed, head_sha, discovery).await?;
    }
    tx.commit().await?;
    Ok(outcome)
}

/// Fenced Publish-and-Run completion. The immutable publication snapshot,
/// branch CAS, Run transition, and preparation-lease completion share one
/// transaction, so a superseded owner cannot publish or finalize durable
/// state after lease takeover.
pub async fn finalize_published_head_and_start_owned_preparing_run(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
    head_sha: &str,
    discovery: &NativeDiscoverySnapshot,
    request_id: &str,
    preparation_claim: crate::store::RunPreparationClaim,
    finalization: crate::store::PreparingRunFinalization,
) -> Result<crate::store::CreatePreparedRunOutcome, StoreError> {
    if claimed.operation != PublicationOperation::Publish {
        return Err(StoreError::Validation(
            "reconcile claim cannot finalize a preparing run".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let outcome = crate::store::run_lifecycle::finalize_and_start_owned_preparing_run_tx(
        &mut tx,
        request_id,
        preparation_claim,
        finalization,
    )
    .await?;
    if !outcome.idempotent_replay {
        finalize_published_head_tx(&mut tx, claimed, head_sha, discovery).await?;
    }
    tx.commit().await?;
    Ok(outcome)
}

pub async fn finalize_reconciled_head(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
    head_sha: &str,
) -> Result<(), StoreError> {
    if claimed.operation != PublicationOperation::Reconcile {
        return Err(StoreError::Validation(
            "publish claim cannot finalize a reconciled head".to_string(),
        ));
    }
    let head_sha = clean(Some(head_sha)).ok_or_else(|| {
        StoreError::Validation("reconciled attachment head is required".to_string())
    })?;
    let mut tx = pool.begin().await?;
    validate_finalization_geometry_tx(&mut tx, claimed).await?;
    let updated = sqlx::query!(
        "UPDATE context_materialization_observations \
         SET observed_head_sha = $3, observed_is_dirty = false, \
             last_seen_at = now(), updated_at = now() \
         WHERE materialization_binding_id = $1 AND authoring_context_id = $2",
        claimed.materialization_binding_id,
        claimed.claim.authoring_context_id,
        &head_sha
    )
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "claimed reconcile observation changed before finalization".to_string(),
        ));
    }
    complete_attachment_mutation_claim_tx(&mut tx, claimed.claim, true).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn abandon_claimed_publication(
    pool: &PgPool,
    claimed: &ClaimedPublicationSurface,
) -> Result<(), StoreError> {
    complete_attachment_mutation_claim(pool, claimed.claim, false).await
}

pub async fn published_head_for_authoring_context(
    pool: &PgPool,
    authoring_context_id: Uuid,
) -> Result<Option<String>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT head.commit_sha \
         FROM authoring_contexts context \
         JOIN published_branch_heads head \
           ON head.lab_id = context.lab_id \
          AND head.repo_id = context.repo_id \
          AND head.branch_name = context.branch_name \
         WHERE context.id = $1",
        authoring_context_id,
    )
    .fetch_optional(pool)
    .await?)
}
