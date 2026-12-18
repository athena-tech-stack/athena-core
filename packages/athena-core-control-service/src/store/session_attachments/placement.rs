//! Attachment placement and atomic checkout ownership transfer.
//!
//! Placement selects an existing binding, ensures a published commit, or adopts
//! a registered local checkout under selection and connection-generation fences.
//! Automatic continuity transfers the old checkout references with ownership;
//! explicit placement, including adoption, changes only the initiating preference.

mod adoption;
use adoption::{
    lock_adoption_sessions_tx, validate_adoption_attachments_tx, validate_adoption_destination_tx,
};
mod types;
pub use types::*;

use chrono::Duration;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use athena_core_control::authoring_placement::AuthoringPlacementScope;

use super::live_observation::{clean, require_active_claim_tx};
use crate::store::session_attachment_mutations::{
    abandon_attachment_mutation_claim_tx, complete_attachment_mutation_claim_tx,
    validate_attachment_authoring_context_id_tx, AttachmentMutationClaim,
};
use crate::store::{session_authoring_placement, session_lifecycle, StoreError};

const PLACEMENT_OBSERVATION_FRESHNESS_SECONDS: i64 = 65;

/// Load checkout identities once per preparation. A preference restricts the
/// continuity probe to that exact context/endpoint binding.
pub async fn managed_worktree_adoption_sources(
    pool: &PgPool,
    authoring_context_id: Uuid,
    workspace_id: Uuid,
    preferred_compute_endpoint_id: Option<Uuid>,
) -> Result<Vec<ManagedWorktreeAdoptionSource>, StoreError> {
    Ok(sqlx::query_as!(
        ManagedWorktreeAdoptionSource,
        "SELECT id AS binding_id, compute_endpoint_id, materialized_path \
         FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND workspace_id = $2 \
           AND ($3::uuid IS NULL OR compute_endpoint_id = $3) \
           AND binding_kind = 'managed_worktree' \
           AND binding_state = 'active' AND released_at IS NULL ORDER BY id",
        authoring_context_id,
        workspace_id,
        preferred_compute_endpoint_id
    )
    .fetch_all(pool)
    .await?)
}

#[derive(Debug, sqlx::FromRow)]
struct AttachmentSelectionRow {
    selected_authoring_context_id: Uuid,
    preferred_compute_endpoint_id: Option<Uuid>,
    version: i32,
}

#[derive(Debug, sqlx::FromRow)]
struct TargetBindingRow {
    id: Uuid,
    binding_kind: String,
    materialized_path: String,
    connection_generation: Option<i64>,
    observed_head_sha: Option<String>,
    observed_is_dirty: bool,
    observation_is_fresh: bool,
}

#[derive(Debug, sqlx::FromRow)]
struct PlacementProjectionRow {
    intent_id: Uuid,
    claim_id: Uuid,
    claim_token: Uuid,
    session_id: Uuid,
    attachment_id: Uuid,
    user_id: Uuid,
    authoring_context_id: Uuid,
    lab_id: Uuid,
    workspace_id: Uuid,
    authoring_compute_pool_id: Option<Uuid>,
    authoring_pool_version: i32,
    target_compute_endpoint_id: Uuid,
    connection_generation: i64,
    target_materialization_binding_id: Option<Uuid>,
    strategy: String,
    target_repository_mount_path: String,
    target_repository_remote_name: String,
    target_kind: Option<String>,
    target_materialized_path: Option<String>,
    adoption_source_binding_id: Option<Uuid>,
    adoption_source_endpoint_id: Option<Uuid>,
    branch_name: String,
    published_head_sha: Option<String>,
}

async fn lock_attachment_selection_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: session_lifecycle::LockedSessionAttachment,
    user_id: Uuid,
) -> Result<AttachmentSelectionRow, StoreError> {
    sqlx::query_as!(
        AttachmentSelectionRow,
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2 FOR UPDATE",
        locked.attachment_id,
        user_id
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(StoreError::from)
}

async fn require_portable_source_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: session_lifecycle::LockedSessionAttachment,
    claim: AttachmentMutationClaim,
    lab_id: Uuid,
    published_head_sha: &str,
) -> Result<(Uuid, Uuid), StoreError> {
    // An active binding must still match the endpoint's current generation.
    // A released repository root is immutable historical source proof: allow
    // it only when its last exact observation predates release and is clean at
    // the current published head. Placement still targets another endpoint and
    // leaves the released root untouched.
    // The admission guard already holds the endpoint generation under SHARE;
    // lock only the checkout rows here, never strengthen the endpoint fence.
    // A retired binding may coexist with its replacement. Preserve admission
    // when any matching binding supplies valid proof, as the predicate guard did.
    let source = sqlx::query!(
        "SELECT binding.id AS binding_id, endpoint.id AS endpoint_id, \
           CASE \
             WHEN endpoint.kind <> 'daemon' THEN 'preferred endpoint is not a daemon' \
             WHEN endpoint.revoked_at IS NOT NULL THEN 'preferred endpoint is revoked' \
             WHEN observation.last_seen_at IS NULL THEN 'observation timestamp is missing' \
             WHEN observation.connection_generation IS NULL THEN 'observation generation is missing' \
             WHEN observation.observation_confidence <> 'exact' THEN 'observation confidence is uncertain' \
             WHEN observation.observed_is_dirty THEN 'source checkout is dirty' \
             WHEN observation.observed_head_sha IS DISTINCT FROM $6 THEN 'source HEAD differs from published HEAD' \
             WHEN binding.binding_state = 'active' AND binding.released_at IS NULL THEN \
               CASE \
                 WHEN endpoint.connection_generation IS NULL THEN 'endpoint generation is missing' \
                 WHEN observation.connection_generation <> endpoint.connection_generation THEN 'observation generation is stale' \
               END \
             WHEN binding.binding_kind = 'repository_root' \
               AND binding.binding_state = 'released' AND binding.released_at IS NOT NULL THEN \
               CASE WHEN observation.last_seen_at > binding.released_at \
                 THEN 'source observation postdates repository-root release' END \
             ELSE 'preferred binding is neither active nor a released repository root' \
           END AS rejection_reason \
         FROM session_attachments attachment \
         JOIN context_materialization_bindings binding \
           ON binding.authoring_context_id = attachment.selected_authoring_context_id \
          AND binding.compute_endpoint_id = attachment.preferred_compute_endpoint_id \
          AND binding.workspace_id = $3 \
         JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
          AND observation.authoring_context_id = binding.authoring_context_id \
         JOIN compute_endpoints endpoint ON endpoint.id = binding.compute_endpoint_id \
         JOIN compute_pools pool \
           ON pool.id = endpoint.compute_pool_id AND pool.lab_id = $4 \
          AND (pool.scope = 'lab' OR \
               (pool.scope = 'personal' AND pool.owner_user_id = $2)) \
         WHERE attachment.id = $1 AND attachment.user_id = $2 \
           AND attachment.selected_authoring_context_id = $5 \
         ORDER BY rejection_reason NULLS FIRST, binding.id LIMIT 1 \
         FOR UPDATE OF attachment, binding, observation",
        claim.attachment_id,
        claim.user_id,
        locked.workspace_id,
        lab_id,
        claim.authoring_context_id,
        published_head_sha
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "portable placement rejected: preferred binding or its durable observation is missing or inaccessible"
                .to_string(),
        )
    })?;
    if let Some(reason) = source.rejection_reason {
        return Err(StoreError::Conflict(format!(
            "portable placement rejected: {reason}"
        )));
    }
    Ok((source.binding_id, source.endpoint_id))
}

/// The single admission policy for automatic preparation and explicit placement.
/// For automatic continuity, `checkout_endpoint_id` is the old checkout owner.
/// Explicit adoption admits the destination independently of any source.
#[allow(clippy::too_many_arguments)]
async fn admit_attachment_placement_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: session_lifecycle::LockedSessionAttachment,
    claim: AttachmentMutationClaim,
    selection: &AttachmentSelectionRow,
    lab_id: Uuid,
    policy: AttachmentPlacementPolicy,
    checkout_endpoint_id: Option<Uuid>,
    published_head_sha: Option<&str>,
) -> Result<(AttachmentPlacementPolicy, Option<(Uuid, Uuid)>), StoreError> {
    let admitted = match policy {
        AttachmentPlacementPolicy::Automatic => match selection.preferred_compute_endpoint_id {
            Some(preferred) => {
                let follows_preference = Some(preferred) == checkout_endpoint_id;
                if follows_preference {
                    AttachmentPlacementPolicy::ReuseExisting
                } else {
                    AttachmentPlacementPolicy::Portable
                }
            }
            None if checkout_endpoint_id.is_some() => AttachmentPlacementPolicy::ReuseExisting,
            None => AttachmentPlacementPolicy::PublishedHead,
        },
        explicit => explicit,
    };
    let mut source = None;
    match admitted {
        AttachmentPlacementPolicy::Portable | AttachmentPlacementPolicy::PublishedHead => {
            let published_head_sha = published_head_sha.ok_or_else(|| {
                StoreError::Conflict("attachment branch has no published head to place".to_owned())
            })?;
            if admitted == AttachmentPlacementPolicy::Portable {
                source = Some(
                    require_portable_source_tx(tx, locked, claim, lab_id, published_head_sha)
                        .await?,
                );
            }
        }
        AttachmentPlacementPolicy::ReuseExisting if checkout_endpoint_id.is_none() => {
            return Err(StoreError::Conflict(
                "reuse_existing requires an active binding on the target endpoint".to_owned(),
            ));
        }
        AttachmentPlacementPolicy::ReuseExisting | AttachmentPlacementPolicy::Adopt => {}
        AttachmentPlacementPolicy::Automatic => unreachable!("automatic policy was resolved"),
    }
    Ok((admitted, source))
}

/// Admit leaving the preferred checkout before selecting another destination.
/// The caller may refresh source observations under this same claim first.
/// Dispatch repeats admission under lock; this read creates no placement intent.
pub async fn admit_attachment_relocation(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    selection_version: i32,
    expected_scope: AuthoringPlacementScope,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let locked =
        session_lifecycle::lock_active_session_attachment(&mut tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::Conflict(
            "attachment ownership changed before placement".to_owned(),
        ));
    }
    require_active_claim_tx(&mut tx, claim).await?;
    let selection = lock_attachment_selection_tx(&mut tx, locked, claim.user_id).await?;
    if selection.selected_authoring_context_id != claim.authoring_context_id
        || selection.version != selection_version
    {
        return Err(StoreError::Conflict(
            "attachment selection changed before placement".to_owned(),
        ));
    }
    if let Some(endpoint_id) = selection.preferred_compute_endpoint_id {
        crate::store::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
            &mut tx,
            &[endpoint_id],
        )
        .await?;
    }
    let context = athena_core_control_service::query_as_checked!(
        (Uuid, Option<String>),
        "SELECT context.lab_id, published.commit_sha \
         FROM authoring_contexts context \
         LEFT JOIN published_branch_heads published \
           ON published.lab_id = context.lab_id AND published.repo_id = context.repo_id \
          AND published.branch_name = context.branch_name \
         WHERE context.id = $1 AND context.workspace_id = $2 FOR KEY SHARE OF context",
        claim.authoring_context_id,
        locked.workspace_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let scope = session_authoring_placement::lock_authoring_placement_scope_tx(
        &mut tx,
        context.0,
        claim.session_id,
        claim.user_id,
    )
    .await?;
    if scope != expected_scope {
        return Err(StoreError::Conflict(
            "authoring pool selection changed before placement".to_owned(),
        ));
    }
    admit_attachment_placement_tx(
        &mut tx,
        locked,
        claim,
        &selection,
        context.0,
        AttachmentPlacementPolicy::Automatic,
        None,
        context.1.as_deref(),
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn prepare_attachment_placement_tx(
    tx: &mut Transaction<'_, Postgres>,
    operation_id: Uuid,
    claim: AttachmentMutationClaim,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
    policy: AttachmentPlacementPolicy,
    lease_duration: Duration,
    expected_selection_version: Option<i32>,
    expected_authoring_placement_scope: Option<AuthoringPlacementScope>,
    adoption: Option<ManagedWorktreeAdoption>,
) -> Result<AttachmentPlacementPlan, StoreError> {
    let adoption_source_binding_id = adoption
        .as_ref()
        .and_then(|checkout| checkout.source_binding_id);
    let adoption_worktree_path = adoption
        .as_ref()
        .map(|checkout| checkout.worktree_path.as_str());
    if adoption_worktree_path.is_some_and(|path| {
        path.trim().is_empty() || path.trim() != path || !std::path::Path::new(path).is_absolute()
    }) {
        return Err(StoreError::Validation(
            "adoption requires an exact absolute checkout path".to_owned(),
        ));
    }
    if adoption_source_binding_id.is_some() && policy != AttachmentPlacementPolicy::Automatic {
        return Err(StoreError::Validation(
            "checkout adoption is internal to automatic preparation".to_owned(),
        ));
    }
    if policy == AttachmentPlacementPolicy::Adopt && adoption_worktree_path.is_none() {
        return Err(StoreError::Conflict(
            "adopt requires an existing destination checkout".into(),
        ));
    }
    if adoption_worktree_path.is_some()
        && adoption_source_binding_id.is_none()
        && policy != AttachmentPlacementPolicy::Adopt
    {
        return Err(StoreError::Validation(
            "automatic continuity requires a source binding".into(),
        ));
    }
    if target_connection_generation < 1 || lease_duration <= Duration::zero() {
        return Err(StoreError::Validation(
            "placement requires a positive generation and lease".to_string(),
        ));
    }

    if let Some(source_binding_id) = adoption_source_binding_id {
        lock_adoption_sessions_tx(
            tx,
            claim.session_id,
            claim.authoring_context_id,
            source_binding_id,
        )
        .await?;
    }
    let locked = session_lifecycle::lock_active_session_attachment(tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment placement",
            id: claim.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(tx, locked, claim.authoring_context_id).await?;
    require_active_claim_tx(tx, claim).await?;
    let selection = lock_attachment_selection_tx(tx, locked, claim.user_id).await?;
    if selection.selected_authoring_context_id != claim.authoring_context_id {
        return Err(StoreError::Conflict(
            "attachment selection changed before placement".to_string(),
        ));
    }
    if expected_selection_version.is_some_and(|version| selection.version != version) {
        return Err(StoreError::Conflict(
            "attachment selection changed before placement".to_string(),
        ));
    }

    let mut checkout_endpoints = vec![target_compute_endpoint_id];
    if policy != AttachmentPlacementPolicy::Adopt {
        checkout_endpoints.extend(selection.preferred_compute_endpoint_id);
    }
    if let Some(binding_id) = adoption_source_binding_id {
        let source_endpoint = sqlx::query_scalar!(
            "SELECT compute_endpoint_id FROM context_materialization_bindings WHERE id = $1",
            binding_id,
        )
        .fetch_optional(&mut **tx)
        .await?;
        checkout_endpoints.extend(source_endpoint);
    }
    crate::store::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
        tx,
        &checkout_endpoints,
    )
    .await?;
    let context = athena_core_control_service::query_as_checked!(
        (Uuid, String, Option<String>),
        "SELECT context.lab_id, context.branch_name, published.commit_sha \
         FROM authoring_contexts context \
         LEFT JOIN published_branch_heads published \
           ON published.lab_id = context.lab_id \
          AND published.repo_id = context.repo_id \
          AND published.branch_name = context.branch_name \
         WHERE context.id = $1 AND context.workspace_id = $2 \
         FOR KEY SHARE OF context",
        claim.authoring_context_id,
        locked.workspace_id
    )
    .fetch_one(&mut **tx)
    .await?;
    let published_head_sha = clean(context.2.as_deref());

    let authoring_placement_scope = session_authoring_placement::lock_authoring_placement_scope_tx(
        tx,
        context.0,
        claim.session_id,
        claim.user_id,
    )
    .await?;
    if expected_authoring_placement_scope
        .is_some_and(|expected| expected != authoring_placement_scope)
    {
        return Err(StoreError::Conflict(
            "authoring pool selection changed before placement".to_string(),
        ));
    }
    let target = session_authoring_placement::lock_authoring_endpoint_eligibility_tx(
        tx,
        context.0,
        claim.user_id,
        locked.workspace_id,
        target_compute_endpoint_id,
        authoring_placement_scope,
        Some(target_connection_generation),
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "target compute endpoint is not available for this attachment".to_string(),
        )
    })?;

    let target_binding = sqlx::query_as!(
        TargetBindingRow,
        "SELECT binding.id, binding.binding_kind, binding.materialized_path, \
                observation.connection_generation, observation.observed_head_sha, \
                COALESCE(observation.observed_is_dirty, false) AS \"observed_is_dirty!\", \
                COALESCE(observation.last_seen_at >= now() \
                    - ($4::bigint * interval '1 second'), false) AS \"observation_is_fresh!\" \
         FROM context_materialization_bindings binding \
         LEFT JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
          AND observation.authoring_context_id = binding.authoring_context_id \
         WHERE binding.authoring_context_id = $1 \
           AND binding.compute_endpoint_id = $2 AND binding.workspace_id = $3 \
           AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         FOR UPDATE OF binding",
        claim.authoring_context_id,
        target_compute_endpoint_id,
        locked.workspace_id,
        PLACEMENT_OBSERVATION_FRESHNESS_SECONDS
    )
    .fetch_optional(&mut **tx)
    .await?;
    if target_binding.as_ref().is_some_and(|binding| {
        binding.binding_kind == "repository_root"
            && binding.materialized_path.as_str() != target.repository_mount_path.as_str()
    }) {
        return Err(StoreError::Conflict(
            "repository root binding does not match the endpoint mount".to_string(),
        ));
    }

    crate::store::session_attachment_mutations::reserve_mutation_checkout_tx(
        tx,
        claim,
        target_compute_endpoint_id,
        target_connection_generation,
        target_binding.as_ref().map(|binding| binding.id),
    )
    .await?;

    if policy == AttachmentPlacementPolicy::Adopt
        && target_binding.as_ref().is_some_and(|binding| {
            binding.binding_kind != "managed_worktree"
                || Some(binding.materialized_path.as_str()) != adoption_worktree_path
        })
    {
        return Err(StoreError::Conflict("adopt destination differs from the existing target binding; use reuse_existing for that binding".into()));
    }
    if let Some(path) = adoption_worktree_path {
        validate_adoption_destination_tx(
            tx,
            target_compute_endpoint_id,
            claim.authoring_context_id,
            path,
        )
        .await?;
    }
    let adoption_source = if let Some(binding_id) = adoption_source_binding_id {
        if target_binding.is_some() {
            return Err(StoreError::Conflict(
                "adoption target already has an active binding".to_owned(),
            ));
        }
        Some(
            sqlx::query_as!(
                ManagedWorktreeAdoptionSource,
                "SELECT id AS binding_id, compute_endpoint_id, materialized_path \
             FROM context_materialization_bindings \
             WHERE id = $1 AND authoring_context_id = $2 AND workspace_id = $3 \
               AND compute_endpoint_id <> $4 AND binding_kind = 'managed_worktree' \
               AND binding_state = 'active' AND released_at IS NULL FOR UPDATE",
                binding_id,
                claim.authoring_context_id,
                locked.workspace_id,
                target_compute_endpoint_id
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| {
                StoreError::Conflict("adoption source changed before admission".to_owned())
            })?,
        )
    } else {
        None
    };
    if let Some(source) = &adoption_source {
        let generation = sqlx::query_scalar!(
            "SELECT connection_generation FROM compute_endpoints WHERE id = $1",
            source.compute_endpoint_id,
        )
        .fetch_one(&mut **tx)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict("adoption source has no endpoint generation".to_owned())
        })?;
        crate::store::session_attachment_mutations::reserve_mutation_checkout_tx(
            tx,
            claim,
            source.compute_endpoint_id,
            generation,
            Some(source.binding_id),
        )
        .await?;
    }
    let (admitted, portable_source) = admit_attachment_placement_tx(
        tx,
        locked,
        claim,
        &selection,
        context.0,
        policy,
        adoption_source
            .as_ref()
            .map(|source| source.compute_endpoint_id)
            .or_else(|| target_binding.as_ref().map(|_| target_compute_endpoint_id)),
        published_head_sha.as_deref(),
    )
    .await?;
    let strategy = if adoption_source.is_some() {
        AttachmentPlacementStrategy::AdoptExisting
    } else {
        match admitted {
            AttachmentPlacementPolicy::ReuseExisting => AttachmentPlacementStrategy::ReuseExisting,
            AttachmentPlacementPolicy::Portable => AttachmentPlacementStrategy::Portable,
            AttachmentPlacementPolicy::PublishedHead => AttachmentPlacementStrategy::PublishedHead,
            AttachmentPlacementPolicy::Adopt => AttachmentPlacementStrategy::Adopt,
            AttachmentPlacementPolicy::Automatic => unreachable!("automatic policy was resolved"),
        }
    };
    let source = adoption_source
        .as_ref()
        .map(|source| (source.binding_id, source.compute_endpoint_id))
        .or(portable_source);
    if adoption_source.is_none() {
        if let Some((source_binding_id, source_endpoint_id)) = portable_source {
            let generation = sqlx::query_scalar!(
                "SELECT endpoint.connection_generation \
                 FROM context_materialization_bindings binding \
                 JOIN compute_endpoints endpoint ON endpoint.id = binding.compute_endpoint_id \
                 WHERE binding.id = $1 AND binding.binding_state = 'active' AND binding.released_at IS NULL",
                source_binding_id,
            ).fetch_optional(&mut **tx).await?;
            if let Some(generation) = generation {
                let generation = generation.ok_or_else(|| {
                    StoreError::Conflict("portable source has no endpoint generation".into())
                })?;
                crate::store::session_attachment_mutations::reserve_mutation_checkout_tx(
                    tx,
                    claim,
                    source_endpoint_id,
                    generation,
                    Some(source_binding_id),
                )
                .await?;
            }
        }
    }
    if strategy == AttachmentPlacementStrategy::Portable && target_binding.is_none() {
        let has_released_repository_root = sqlx::query_scalar!(
            "SELECT EXISTS ( \
                 SELECT 1 FROM context_materialization_bindings \
                 WHERE authoring_context_id = $1 AND workspace_id = $2 \
                   AND compute_endpoint_id = $3 \
                   AND binding_kind = 'repository_root' \
                   AND binding_state = 'released' AND released_at IS NOT NULL \
             ) AS \"exists!\"",
            claim.authoring_context_id,
            locked.workspace_id,
            target_compute_endpoint_id,
        )
        .fetch_one(&mut **tx)
        .await?;
        if has_released_repository_root {
            return Err(StoreError::Conflict(
                "portable placement will not replace a released repository root with a managed worktree"
                    .to_string(),
            ));
        }
    }

    let target_is_exact_published = target_binding.as_ref().is_some_and(|binding| {
        binding.connection_generation == Some(target_connection_generation)
            && binding.observation_is_fresh
            && !binding.observed_is_dirty
            && binding.observed_head_sha.as_deref() == published_head_sha.as_deref()
    });
    if !matches!(
        strategy,
        AttachmentPlacementStrategy::ReuseExisting | AttachmentPlacementStrategy::Adopt
    ) && target_binding.as_ref().is_some_and(|binding| {
        binding.binding_kind == "repository_root" && !target_is_exact_published
    }) {
        return Err(StoreError::Conflict(
            "placement will not overwrite a dirty, stale, or diverged repository root".to_string(),
        ));
    }
    let requires_ensure = match strategy {
        AttachmentPlacementStrategy::ReuseExisting => false,
        AttachmentPlacementStrategy::Portable => !target_is_exact_published,
        AttachmentPlacementStrategy::PublishedHead
        | AttachmentPlacementStrategy::Adopt
        | AttachmentPlacementStrategy::AdoptExisting => true,
    };
    // The mutation-claim acquisition path expires its elapsed claim before a
    // retry. Keep the placement intent in the same lifecycle: an API process
    // may disappear after persisting a dispatching intent, and its partial
    // unique index otherwise prevents the next valid claim from retrying the
    // attachment forever.
    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET status = 'expired', lease_expires_at = NULL, \
             completed_at = COALESCE(completed_at, now()), updated_at = now() \
         WHERE attachment_id = $1 AND user_id = $2 \
           AND status = 'dispatching' AND lease_expires_at <= now()",
        claim.attachment_id,
        claim.user_id,
    )
    .execute(&mut **tx)
    .await?;
    let intent_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachment_placement_intents \
             (id, operation_id, attachment_id, user_id, authoring_context_id, \
              target_compute_endpoint_id, target_materialization_binding_id, \
              workspace_id, selection_version, authoring_compute_pool_id, \
              authoring_pool_version, connection_generation, \
              ensure_request_id, strategy, status, lease_expires_at, created_at, updated_at, adoption_source_binding_id, adoption_worktree_path) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
                 'dispatching', now() + ($15::bigint * interval '1 second'), now(), now(), $16, $17)",
        intent_id,
        operation_id,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
        target_compute_endpoint_id,
        target_binding.as_ref().map(|binding| binding.id),
        locked.workspace_id,
        selection.version,
        authoring_placement_scope.selected_compute_pool_id,
        authoring_placement_scope.version,
        target_connection_generation,
        operation_id.to_string(),
        strategy.as_str(),
        lease_duration.num_seconds(),
        adoption_source_binding_id,
        adoption_worktree_path
    )
    .execute(&mut **tx)
    .await?;

    let plan = AttachmentPlacementPlan {
        intent_id,
        operation_id,
        claim,
        strategy,
        lab_id: context.0,
        workspace_id: target.workspace_id,
        authoring_context_id: claim.authoring_context_id,
        authoring_placement_scope,
        target_compute_endpoint_id,
        target_connection_generation,
        target_repository_mount_path: target.repository_mount_path,
        target_repository_remote_name: target.repository_remote_name,
        target_kind: target_binding
            .as_ref()
            .map(|binding| binding.binding_kind.clone())
            .unwrap_or_else(|| "managed_worktree".to_string()),
        target_materialization_binding_id: target_binding.as_ref().map(|binding| binding.id),
        target_materialized_path: target_binding
            .as_ref()
            .map(|binding| binding.materialized_path.clone())
            .or_else(|| adoption_worktree_path.map(str::to_owned)),
        source_materialization_binding_id: source.map(|(binding_id, _)| binding_id),
        source_compute_endpoint_id: source.map(|(_, endpoint_id)| endpoint_id),
        branch_name: context.1,
        published_head_sha,
        requires_ensure,
    };
    if plan.strategy == AttachmentPlacementStrategy::AdoptExisting {
        validate_adoption_attachments_tx(tx, &plan).await?;
    }
    Ok(plan)
}

/// Reconstruct the exact durable plan for a completed endpoint command after
/// the API process that dispatched it has exited. Mutable admission facts are
/// not inferred: the placement intent and active mutation claim retain the
/// selection, pool, endpoint generation, and operation identity, while the
/// ordinary finalizer revalidates every current fence under lock.
pub async fn load_attachment_placement_plan_for_projection(
    pool: &PgPool,
    operation_id: Uuid,
    requires_ensure: bool,
) -> Result<Option<AttachmentPlacementPlan>, StoreError> {
    let row = sqlx::query_as!(
        PlacementProjectionRow,
        r#"
        SELECT intent.id AS intent_id,
               claim.id AS claim_id,
               claim.claim_token,
               claim.session_id AS "session_id!",
               intent.attachment_id,
               intent.user_id,
               intent.authoring_context_id,
               context.lab_id,
               intent.workspace_id,
               intent.authoring_compute_pool_id,
               intent.authoring_pool_version,
               intent.target_compute_endpoint_id,
               intent.connection_generation AS "connection_generation!",
               intent.target_materialization_binding_id,
               intent.strategy,
               mount.local_path AS target_repository_mount_path,
               mount.canonical_remote_name AS target_repository_remote_name,
               binding.binding_kind AS "target_kind?",
               COALESCE(binding.materialized_path, intent.adoption_worktree_path) AS "target_materialized_path?",
               intent.adoption_source_binding_id,
               source.compute_endpoint_id AS "adoption_source_endpoint_id?",
               context.branch_name,
               published.commit_sha AS "published_head_sha?"
        FROM session_attachment_placement_intents intent
        JOIN session_attachment_mutation_claims claim
          ON claim.attachment_id = intent.attachment_id
         AND claim.user_id = intent.user_id
         AND claim.authoring_context_id = intent.authoring_context_id
         AND claim.operation_kind = 'attachment_placement'
         AND claim.status = 'active'
         AND claim.lease_expires_at > now()
        JOIN authoring_contexts context
          ON context.id = intent.authoring_context_id
         AND context.workspace_id = intent.workspace_id
        JOIN compute_endpoint_repository_mounts mount
          ON mount.compute_endpoint_id = intent.target_compute_endpoint_id
         AND mount.workspace_id = intent.workspace_id
        LEFT JOIN context_materialization_bindings binding
          ON binding.id = intent.target_materialization_binding_id
        LEFT JOIN context_materialization_bindings source
          ON source.id = intent.adoption_source_binding_id
        LEFT JOIN published_branch_heads published
          ON published.lab_id = context.lab_id
         AND published.repo_id = context.repo_id
         AND published.branch_name = context.branch_name
        WHERE intent.operation_id = $1
          AND intent.ensure_request_id = $2
          AND intent.status = 'dispatching'
          AND intent.lease_expires_at > now()
        "#,
        operation_id,
        operation_id.to_string()
    )
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let strategy = match row.strategy.as_str() {
        "reuse_existing" => AttachmentPlacementStrategy::ReuseExisting,
        "portable" => AttachmentPlacementStrategy::Portable,
        "published_head" => AttachmentPlacementStrategy::PublishedHead,
        "adopt_existing" => AttachmentPlacementStrategy::AdoptExisting,
        "adopt" => AttachmentPlacementStrategy::Adopt,
        _ => {
            return Err(StoreError::Conflict(
                "stored attachment placement strategy is invalid".to_owned(),
            ))
        }
    };
    if requires_ensure == (strategy == AttachmentPlacementStrategy::ReuseExisting) {
        return Err(StoreError::Conflict(
            "stored attachment placement command does not match its strategy".to_owned(),
        ));
    }
    let authoring_placement_scope =
        AuthoringPlacementScope::new(row.authoring_compute_pool_id, row.authoring_pool_version)
            .map_err(|error| {
                StoreError::Conflict(format!(
                    "stored attachment placement authoring scope is invalid: {error}"
                ))
            })?;
    Ok(Some(AttachmentPlacementPlan {
        intent_id: row.intent_id,
        operation_id,
        claim: AttachmentMutationClaim {
            id: row.claim_id,
            claim_token: row.claim_token,
            session_id: row.session_id,
            attachment_id: row.attachment_id,
            user_id: row.user_id,
            authoring_context_id: row.authoring_context_id,
        },
        strategy,
        lab_id: row.lab_id,
        workspace_id: row.workspace_id,
        authoring_context_id: row.authoring_context_id,
        authoring_placement_scope,
        target_compute_endpoint_id: row.target_compute_endpoint_id,
        target_connection_generation: row.connection_generation,
        target_repository_mount_path: row.target_repository_mount_path,
        target_repository_remote_name: row.target_repository_remote_name,
        target_kind: row
            .target_kind
            .unwrap_or_else(|| "managed_worktree".to_owned()),
        target_materialization_binding_id: row.target_materialization_binding_id,
        target_materialized_path: row.target_materialized_path,
        source_materialization_binding_id: row.adoption_source_binding_id,
        source_compute_endpoint_id: row.adoption_source_endpoint_id,
        branch_name: row.branch_name,
        published_head_sha: clean(row.published_head_sha.as_deref()),
        requires_ensure,
    }))
}

async fn lock_current_plan_tx(
    tx: &mut Transaction<'_, Postgres>,
    plan: &AttachmentPlacementPlan,
    require_current_target: bool,
) -> Result<i32, StoreError> {
    let locked =
        session_lifecycle::lock_active_session_attachment(tx, plan.claim.attachment_id).await?;
    if locked.session_id != plan.claim.session_id
        || locked.user_id != plan.claim.user_id
        || locked.workspace_id != plan.workspace_id
    {
        return Err(StoreError::Conflict(
            "attachment placement geometry changed".to_string(),
        ));
    }
    crate::store::session_attachment_mutations::require_mutation_checkout_tx(
        tx,
        plan.claim,
        plan.target_compute_endpoint_id,
        plan.target_connection_generation,
        plan.target_materialization_binding_id,
    )
    .await?;
    let mut checkout_endpoints = vec![plan.target_compute_endpoint_id];
    checkout_endpoints.extend(plan.source_compute_endpoint_id);
    crate::store::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
        tx,
        &checkout_endpoints,
    )
    .await?;
    let intent = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, i32, Option<Uuid>, i32, Option<i64>, String, Option<Uuid>),
        "SELECT authoring_context_id, target_compute_endpoint_id, \
                selection_version, authoring_compute_pool_id, \
                authoring_pool_version, connection_generation, strategy, adoption_source_binding_id \
         FROM session_attachment_placement_intents \
         WHERE id = $1 AND operation_id = $2 AND attachment_id = $3 \
           AND user_id = $4 AND status = 'dispatching' \
           AND lease_expires_at > now() FOR UPDATE",
        plan.intent_id,
        plan.operation_id,
        plan.claim.attachment_id,
        plan.claim.user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("placement intent is no longer active".to_string()))?;
    if intent.0 != plan.authoring_context_id
        || intent.1 != plan.target_compute_endpoint_id
        || intent.3 != plan.authoring_placement_scope.selected_compute_pool_id
        || intent.4 != plan.authoring_placement_scope.version
        || intent.5 != Some(plan.target_connection_generation)
        || intent.6 != plan.strategy.as_str()
        || (plan.strategy == AttachmentPlacementStrategy::AdoptExisting
            && intent.7 != plan.source_materialization_binding_id)
    {
        return Err(StoreError::Conflict(
            "placement intent target changed".to_string(),
        ));
    }
    let selection = athena_core_control_service::query_as_checked!(
        (Uuid, i32),
        "SELECT selected_authoring_context_id, version \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2 FOR UPDATE",
        plan.claim.attachment_id,
        plan.claim.user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if selection != (plan.authoring_context_id, intent.2) {
        return Err(StoreError::Conflict(
            "attachment selection changed during placement".to_string(),
        ));
    }
    if require_current_target {
        session_authoring_placement::require_current_authoring_placement_scope_tx(
            tx,
            plan.lab_id,
            plan.claim.session_id,
            plan.claim.user_id,
            plan.authoring_placement_scope,
        )
        .await?;
        let target = session_authoring_placement::lock_authoring_endpoint_eligibility_tx(
            tx,
            plan.lab_id,
            plan.claim.user_id,
            plan.workspace_id,
            plan.target_compute_endpoint_id,
            plan.authoring_placement_scope,
            Some(plan.target_connection_generation),
        )
        .await?;
        if target.as_ref().is_none_or(|target| {
            target.repository_mount_path != plan.target_repository_mount_path
                || target.repository_remote_name != plan.target_repository_remote_name
        }) {
            return Err(StoreError::Conflict(
                "placement target is no longer current or accessible".to_string(),
            ));
        }
    }
    Ok(intent.2)
}

/// Lock the immutable placement intent for cleanup without requiring the
/// caller's current attachment selection or authoring-pool policy to match.
///
/// A failed daemon round trip must always be able to terminalize the exact
/// workflow it started. Successful finalization remains fenced by
/// `lock_current_plan_tx`.
async fn lock_abortable_plan_tx(
    tx: &mut Transaction<'_, Postgres>,
    plan: &AttachmentPlacementPlan,
) -> Result<i32, StoreError> {
    let locked =
        session_lifecycle::lock_active_session_attachment(tx, plan.claim.attachment_id).await?;
    if locked.session_id != plan.claim.session_id
        || locked.user_id != plan.claim.user_id
        || locked.workspace_id != plan.workspace_id
    {
        return Err(StoreError::Conflict(
            "attachment placement geometry changed".to_string(),
        ));
    }
    let intent = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, i32, Option<Uuid>, i32, Option<i64>, String),
        "SELECT authoring_context_id, target_compute_endpoint_id, \
                selection_version, authoring_compute_pool_id, \
                authoring_pool_version, connection_generation, strategy \
         FROM session_attachment_placement_intents \
         WHERE id = $1 AND operation_id = $2 AND attachment_id = $3 \
           AND user_id = $4 AND status = 'dispatching' \
         FOR UPDATE",
        plan.intent_id,
        plan.operation_id,
        plan.claim.attachment_id,
        plan.claim.user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("placement intent is no longer active".to_string()))?;
    if intent.0 != plan.authoring_context_id
        || intent.1 != plan.target_compute_endpoint_id
        || intent.2 < 1
        || intent.3 != plan.authoring_placement_scope.selected_compute_pool_id
        || intent.4 != plan.authoring_placement_scope.version
        || intent.5 != Some(plan.target_connection_generation)
        || intent.6 != plan.strategy.as_str()
    {
        return Err(StoreError::Conflict(
            "placement intent target changed".to_string(),
        ));
    }
    Ok(intent.2)
}

async fn require_reusable_target_binding_tx(
    tx: &mut Transaction<'_, Postgres>,
    plan: &AttachmentPlacementPlan,
) -> Result<Uuid, StoreError> {
    let expected_binding_id = plan.target_materialization_binding_id.ok_or_else(|| {
        StoreError::Conflict("placement target binding no longer exists".to_string())
    })?;
    if plan.strategy != AttachmentPlacementStrategy::Portable || plan.requires_ensure {
        return Err(StoreError::Conflict(
            "placement cannot reuse a target without an exact portable plan".to_string(),
        ));
    }
    sqlx::query_scalar!(
        "SELECT binding.id \
         FROM context_materialization_bindings binding \
         JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
          AND observation.authoring_context_id = binding.authoring_context_id \
         WHERE binding.id = $1 AND binding.authoring_context_id = $2 \
           AND binding.compute_endpoint_id = $3 AND binding.workspace_id = $4 \
           AND binding.binding_state = 'active' AND binding.released_at IS NULL \
           AND observation.connection_generation = $5 \
           AND observation.last_seen_at >= now() \
               - ($7::bigint * interval '1 second') \
           AND observation.observed_is_dirty = false \
           AND observation.observed_head_sha = $6 \
         FOR UPDATE OF binding, observation",
        expected_binding_id,
        plan.authoring_context_id,
        plan.target_compute_endpoint_id,
        plan.workspace_id,
        plan.target_connection_generation,
        plan.published_head_sha.as_deref(),
        PLACEMENT_OBSERVATION_FRESHNESS_SECONDS
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "placement target binding no longer satisfies the selected strategy".to_string(),
        )
    })
}

async fn lock_target_binding_geometry_tx(
    tx: &mut Transaction<'_, Postgres>,
    plan: &AttachmentPlacementPlan,
    observed: Option<&AttachmentPlacementObservation>,
) -> Result<(), StoreError> {
    match plan.target_materialization_binding_id {
        Some(expected_binding_id) => {
            let expected_path = plan.target_materialized_path.as_deref().ok_or_else(|| {
                StoreError::Conflict("placement target binding has no pinned path".to_string())
            })?;
            let binding_id = sqlx::query_scalar!(
                "SELECT binding.id \
                 FROM context_materialization_bindings binding \
                 WHERE binding.id = $1 AND binding.authoring_context_id = $2 \
                   AND binding.compute_endpoint_id = $3 AND binding.workspace_id = $4 \
                   AND binding.binding_kind = $5 AND binding.materialized_path = $6 \
                   AND binding.binding_state = 'active' AND binding.released_at IS NULL \
                 FOR UPDATE",
                expected_binding_id,
                plan.authoring_context_id,
                plan.target_compute_endpoint_id,
                plan.workspace_id,
                &plan.target_kind,
                expected_path
            )
            .fetch_optional(&mut **tx)
            .await?;
            if binding_id.is_none() {
                return Err(StoreError::Conflict(
                    "placement target binding geometry changed before finalization".to_string(),
                ));
            }
        }
        None => {
            let current = athena_core_control_service::query_as_checked!(
                (Uuid, Uuid, String, String),
                "SELECT binding.id, binding.workspace_id, binding.binding_kind, \
                        binding.materialized_path \
                 FROM context_materialization_bindings binding \
                 WHERE binding.authoring_context_id = $1 \
                   AND binding.compute_endpoint_id = $2 \
                   AND binding.binding_state = 'active' AND binding.released_at IS NULL \
                 FOR UPDATE",
                plan.authoring_context_id,
                plan.target_compute_endpoint_id
            )
            .fetch_optional(&mut **tx)
            .await?;
            if let Some((_, workspace_id, binding_kind, materialized_path)) = current {
                let observed_path = observed
                    .and_then(|value| clean(Some(&value.materialized_path)))
                    .ok_or_else(|| {
                        StoreError::Conflict(
                            "placement target binding appeared without an exact observation"
                                .to_string(),
                        )
                    })?;
                if workspace_id != plan.workspace_id
                    || binding_kind != plan.target_kind
                    || materialized_path != observed_path
                {
                    return Err(StoreError::Conflict(
                        "placement target binding changed before finalization".to_string(),
                    ));
                }
            }
        }
    }
    Ok(())
}

pub async fn finalize_attachment_placement(
    pool: &PgPool,
    plan: &AttachmentPlacementPlan,
    observed: Option<AttachmentPlacementObservation>,
) -> Result<Uuid, StoreError> {
    let requires_observation =
        plan.requires_ensure || plan.strategy == AttachmentPlacementStrategy::ReuseExisting;
    if requires_observation != observed.is_some() {
        return Err(StoreError::Validation(
            "placement observation does not match the planned strategy".to_string(),
        ));
    }
    if let Some(observed) = observed.as_ref() {
        let branch_name = clean(Some(&observed.branch_name))
            .ok_or_else(|| StoreError::Validation("placed branch is required".to_string()))?;
        let head_sha = clean(Some(&observed.head_sha))
            .ok_or_else(|| StoreError::Validation("placed head is required".to_string()))?;
        let materialized_path = clean(Some(&observed.materialized_path))
            .ok_or_else(|| StoreError::Validation("placed path is required".to_string()))?;
        if observed.authoring_context_id != plan.authoring_context_id
            || observed.target_kind != plan.target_kind
            || branch_name != plan.branch_name
        {
            return Err(StoreError::Conflict(
                "placement response does not match its pinned target".to_string(),
            ));
        }
        if plan.target_materialization_binding_id.is_some()
            && plan.target_materialized_path.as_deref() != Some(materialized_path.as_str())
        {
            return Err(StoreError::Conflict(
                "placement response does not match the existing target binding path".to_string(),
            ));
        }
        match plan.strategy {
            AttachmentPlacementStrategy::ReuseExisting => {
                if plan.target_materialization_binding_id.is_none()
                    || plan.target_materialized_path.as_deref()
                        != clean(Some(&observed.materialized_path)).as_deref()
                {
                    return Err(StoreError::Conflict(
                        "reuse_existing response does not match its exact target binding"
                            .to_string(),
                    ));
                }
            }
            AttachmentPlacementStrategy::Adopt | AttachmentPlacementStrategy::AdoptExisting => {
                if plan.target_materialized_path.as_deref() != Some(materialized_path.as_str()) {
                    return Err(StoreError::Conflict(
                        "adoption returned a different checkout".to_owned(),
                    ));
                }
            }
            AttachmentPlacementStrategy::Portable | AttachmentPlacementStrategy::PublishedHead => {
                if observed.is_dirty
                    || Some(head_sha.as_str()) != plan.published_head_sha.as_deref()
                {
                    return Err(StoreError::Conflict(
                        "placement response does not match its pinned published target".to_string(),
                    ));
                }
            }
        }
    }

    let mut tx = pool.begin().await?;
    if plan.strategy == AttachmentPlacementStrategy::AdoptExisting {
        lock_adoption_sessions_tx(
            &mut tx,
            plan.claim.session_id,
            plan.authoring_context_id,
            plan.source_materialization_binding_id
                .ok_or_else(|| StoreError::Conflict("adoption source is missing".to_owned()))?,
        )
        .await?;
    }
    let expected_selection_version = lock_current_plan_tx(&mut tx, plan, true).await?;
    lock_target_binding_geometry_tx(&mut tx, plan, observed.as_ref()).await?;
    if matches!(
        plan.strategy,
        AttachmentPlacementStrategy::Adopt | AttachmentPlacementStrategy::AdoptExisting
    ) {
        validate_adoption_destination_tx(
            &mut tx,
            plan.target_compute_endpoint_id,
            plan.authoring_context_id,
            plan.target_materialized_path
                .as_deref()
                .ok_or_else(|| StoreError::Conflict("adoption path is missing".into()))?,
        )
        .await?;
    }

    if plan.strategy == AttachmentPlacementStrategy::Portable {
        let locked =
            session_lifecycle::lock_active_session_attachment(&mut tx, plan.claim.attachment_id)
                .await?;
        let selection = lock_attachment_selection_tx(&mut tx, locked, plan.claim.user_id).await?;
        admit_attachment_placement_tx(
            &mut tx,
            locked,
            plan.claim,
            &selection,
            plan.lab_id,
            AttachmentPlacementPolicy::Portable,
            plan.target_materialization_binding_id
                .map(|_| plan.target_compute_endpoint_id),
            plan.published_head_sha.as_deref(),
        )
        .await?;
    }
    if plan.strategy == AttachmentPlacementStrategy::AdoptExisting {
        // Reapply the same admission policy for journal settlement as for dispatch.
        // The selection CAS is locked above; an ownership handoff alone never
        // authorizes this attachment to leave a different checkout behind.
        let locked =
            session_lifecycle::lock_active_session_attachment(&mut tx, plan.claim.attachment_id)
                .await?;
        let selection = lock_attachment_selection_tx(&mut tx, locked, plan.claim.user_id).await?;
        let (admitted, _) = admit_attachment_placement_tx(
            &mut tx,
            locked,
            plan.claim,
            &selection,
            plan.lab_id,
            AttachmentPlacementPolicy::Automatic,
            Some(
                plan.source_compute_endpoint_id
                    .ok_or_else(|| StoreError::Conflict("adoption source is missing".to_owned()))?,
            ),
            plan.published_head_sha.as_deref(),
        )
        .await?;
        if admitted == AttachmentPlacementPolicy::Portable {
            let observed = observed.as_ref().expect("adoption requires an observation");
            if observed.is_dirty
                || Some(observed.head_sha.trim()) != plan.published_head_sha.as_deref()
            {
                return Err(StoreError::Conflict(
                    "adopted checkout does not match the clean published placement".to_owned(),
                ));
            }
        }
        validate_adoption_attachments_tx(&mut tx, plan).await?;
        let released = sqlx::query!(
            "UPDATE context_materialization_bindings \
             SET binding_state = 'released', released_at = now() \
             WHERE id = $1 AND authoring_context_id = $2 AND workspace_id = $3 \
               AND compute_endpoint_id = $4 \
               AND binding_kind = 'managed_worktree' AND binding_state = 'active' \
               AND released_at IS NULL",
            plan.source_materialization_binding_id,
            plan.authoring_context_id,
            plan.workspace_id,
            plan.source_compute_endpoint_id
        )
        .execute(&mut *tx)
        .await?;
        if released.rows_affected() != 1 {
            return Err(StoreError::Conflict(
                "adoption source ownership changed during handoff".to_owned(),
            ));
        }
    }
    let binding_id = match observed {
        Some(observed) => {
            let materialization_binding_id = plan
                .target_materialization_binding_id
                .unwrap_or(plan.intent_id);
            let binding_id = super::upsert_materialization_binding_observation_tx(
                &mut tx,
                materialization_binding_id,
                plan.claim.attachment_id,
                plan.claim.user_id,
                plan.authoring_context_id,
                plan.target_compute_endpoint_id,
                plan.workspace_id,
                &plan.target_kind,
                &observed.materialized_path,
                Some(plan.target_connection_generation),
                &observed.head_sha,
                observed.is_dirty,
            )
            .await?;
            if plan
                .target_materialization_binding_id
                .is_some_and(|expected| expected != binding_id)
            {
                return Err(StoreError::Conflict(
                    "placement binding changed before finalization".to_string(),
                ));
            }
            binding_id
        }
        None => require_reusable_target_binding_tx(&mut tx, plan).await?,
    };

    if plan.strategy == AttachmentPlacementStrategy::AdoptExisting {
        // The initiating selection/version was checked by lock_current_plan_tx.
        // It may be joining this checkout under portable admission. Every other
        // attachment moves only when both its context and source preference match.
        sqlx::query!(
            "UPDATE session_attachments \
             SET preferred_compute_endpoint_id = $3, version = version + 1, updated_at = now() \
             WHERE selected_authoring_context_id = $1 \
               AND (preferred_compute_endpoint_id = $2 OR id = $4) \
               AND preferred_compute_endpoint_id IS DISTINCT FROM $3",
            plan.authoring_context_id,
            plan.source_compute_endpoint_id,
            plan.target_compute_endpoint_id,
            plan.claim.attachment_id
        )
        .execute(&mut *tx)
        .await?;
    } else {
        super::set_attachment_preferred_compute_endpoint_tx(
            &mut tx,
            plan.claim.attachment_id,
            plan.claim.user_id,
            plan.authoring_context_id,
            expected_selection_version,
            plan.target_compute_endpoint_id,
        )
        .await?;
    }
    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET target_materialization_binding_id = $2, status = 'succeeded', \
             lease_expires_at = NULL, completed_at = now(), updated_at = now() \
         WHERE id = $1 AND status = 'dispatching'",
        plan.intent_id,
        binding_id
    )
    .execute(&mut *tx)
    .await?;
    super::record_attachment_preparation_outcome_tx(
        &mut tx,
        plan.claim.attachment_id,
        plan.claim.user_id,
        expected_selection_version,
        None,
    )
    .await?;
    complete_attachment_mutation_claim_tx(&mut tx, plan.claim, true).await?;
    tx.commit().await?;
    Ok(binding_id)
}

pub async fn completed_attachment_placement_binding(
    pool: &PgPool,
    plan: &AttachmentPlacementPlan,
) -> Result<Option<Uuid>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT binding.id \
         FROM session_attachment_placement_intents intent \
         JOIN context_materialization_bindings binding \
           ON binding.id = intent.target_materialization_binding_id \
          AND binding.authoring_context_id = intent.authoring_context_id \
          AND binding.compute_endpoint_id = intent.target_compute_endpoint_id \
          AND binding.workspace_id = intent.workspace_id \
          AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         WHERE intent.id = $1 AND intent.operation_id = $2 \
           AND intent.attachment_id = $3 AND intent.user_id = $4 \
           AND intent.status = 'succeeded'",
        plan.intent_id,
        plan.operation_id,
        plan.claim.attachment_id,
        plan.claim.user_id
    )
    .fetch_optional(pool)
    .await?)
}

pub async fn abort_attachment_placement(
    pool: &PgPool,
    plan: &AttachmentPlacementPlan,
    failure: &athena_core_control::Failure,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let selection_version = lock_abortable_plan_tx(&mut tx, plan).await?;
    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET status = 'failed', lease_expires_at = NULL, \
             completed_at = now(), updated_at = now() \
         WHERE id = $1 AND status = 'dispatching'",
        plan.intent_id
    )
    .execute(&mut *tx)
    .await?;
    super::record_attachment_preparation_outcome_tx(
        &mut tx,
        plan.claim.attachment_id,
        plan.claim.user_id,
        selection_version,
        Some(failure),
    )
    .await?;
    abandon_attachment_mutation_claim_tx(&mut tx, plan.claim).await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests;
