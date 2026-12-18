//! Claim-fenced persistence for one exact materialization observation.
//!
//! Mutable Git state belongs to a materialization binding, not to an
//! attachment or canonical authoring context. Every write therefore proves
//! the attachment actor, canonical context, binding, endpoint, and live
//! connection generation before recording the observation.

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::store::session_attachment_mutations::{
    validate_attachment_authoring_context_id_tx, AttachmentMutationClaim,
};
use crate::store::{session_lifecycle, StoreError};

#[derive(Debug, sqlx::FromRow)]
pub(crate) struct ClaimedContextRow {
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub repo_id: String,
    pub branch_name: String,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub published_head_sha: Option<String>,
    pub canonical_remote_name: String,
}

#[derive(Debug, Clone)]
pub struct ClaimedLiveObservationSurface {
    pub claim: AttachmentMutationClaim,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub repo_id: String,
    pub branch_name: String,
    pub target_kind: String,
    pub materialization_binding_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
}

#[derive(Debug, Clone)]
pub struct ClaimedHostUnavailableSurface {
    pub claim: AttachmentMutationClaim,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub repo_id: String,
    pub branch_name: String,
    pub target_kind: String,
    pub materialization_binding_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedMaterializationSurface {
    pub target_kind: String,
    pub authoring_context_id: Option<Uuid>,
    pub branch_name: String,
    pub head_sha: String,
    pub is_dirty: bool,
    pub worktree_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedLiveObservation {
    pub attachment_state: String,
    pub head_sha: String,
    pub is_dirty: bool,
    pub published_head_sha: Option<String>,
    pub worktree_path: String,
}

pub(crate) fn clean(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub(crate) async fn require_active_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
) -> Result<(), StoreError> {
    let active = sqlx::query_scalar!(
        "SELECT id FROM session_attachment_mutation_claims \
         WHERE id = $1 AND claim_token = $2 AND session_id = $3 \
           AND attachment_id = $4 AND user_id = $5 \
           AND authoring_context_id = $6 \
           AND status = 'active' AND lease_expires_at > now() FOR UPDATE",
        claim.id,
        claim.claim_token,
        claim.session_id,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    if active.is_none() {
        return Err(StoreError::Conflict(
            "attachment mutation claim is no longer active".to_string(),
        ));
    }
    Ok(())
}

pub(crate) async fn claimed_context_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
    materialization_binding_id: Uuid,
    compute_endpoint_id: Uuid,
) -> Result<ClaimedContextRow, StoreError> {
    require_active_claim_tx(tx, claim).await?;
    sqlx::query_as!(
        ClaimedContextRow,
        "SELECT session.lab_id, attachment.workspace_id, context.repo_id, \
                context.branch_name, observation.observed_head_sha AS head_sha, \
                COALESCE(observation.observed_is_dirty, false) AS \"is_dirty!\", \
                published.commit_sha AS \"published_head_sha?\", \
                mount.canonical_remote_name \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN authoring_contexts context \
           ON context.id = $2 \
          AND context.lab_id = session.lab_id \
          AND context.workspace_id = attachment.workspace_id \
         JOIN context_materialization_bindings binding \
           ON binding.id = $3 \
          AND binding.authoring_context_id = context.id \
          AND binding.compute_endpoint_id = $4 \
          AND binding.workspace_id = attachment.workspace_id \
          AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         LEFT JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
          AND observation.authoring_context_id = context.id \
         LEFT JOIN published_branch_heads published \
           ON published.lab_id = context.lab_id \
          AND published.repo_id = context.repo_id \
          AND published.branch_name = context.branch_name \
         JOIN compute_endpoint_repository_mounts mount \
           ON mount.compute_endpoint_id = binding.compute_endpoint_id \
          AND mount.workspace_id = binding.workspace_id \
         WHERE attachment.id = $1 AND attachment.session_id = $5 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        claim.attachment_id,
        claim.authoring_context_id,
        materialization_binding_id,
        compute_endpoint_id,
        claim.session_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Claimed attachment surface",
        id: claim.attachment_id,
    })
}

fn observed_attachment_state(
    is_dirty: bool,
    observed_head_sha: &str,
    published_head_sha: Option<&str>,
) -> &'static str {
    if is_dirty {
        "dirty"
    } else if published_head_sha != Some(observed_head_sha) {
        "unpublished"
    } else {
        "ready"
    }
}

async fn validate_claimed_geometry_tx(
    tx: &mut Transaction<'_, Postgres>,
    claimed: &ClaimedLiveObservationSurface,
) -> Result<(), StoreError> {
    let locked =
        session_lifecycle::lock_active_session_attachment(tx, claimed.claim.attachment_id).await?;
    if locked.session_id != claimed.claim.session_id || locked.user_id != claimed.claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Claimed attachment surface",
            id: claimed.claim.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(tx, locked, claimed.claim.authoring_context_id)
        .await?;
    crate::store::session_attachment_mutations::require_mutation_checkout_tx(
        tx,
        claimed.claim,
        claimed.compute_endpoint_id,
        claimed.connection_generation,
        Some(claimed.materialization_binding_id),
    )
    .await?;

    let generation = sqlx::query_scalar!(
        "SELECT connection_generation FROM compute_endpoints \
         WHERE id = $1 AND status = 'connected' AND revoked_at IS NULL \
           AND connection_generation = $2 \
           AND connection_lease_expires_at > now() FOR SHARE",
        claimed.compute_endpoint_id,
        claimed.connection_generation
    )
    .fetch_optional(&mut **tx)
    .await?;
    if generation != Some(Some(claimed.connection_generation)) {
        return Err(StoreError::Conflict(
            "claimed attachment endpoint generation changed".to_string(),
        ));
    }

    let surface = super::effective_context::resolve_authoring_context_live_binding_surface_tx(
        tx,
        claimed.claim.attachment_id,
        claimed.claim.user_id,
        claimed.claim.authoring_context_id,
        claimed.materialization_binding_id,
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict("claimed attachment materialization is unavailable".to_string())
    })?;
    if surface.host_compute_endpoint_id != Some(claimed.compute_endpoint_id)
        || surface.connection_generation != Some(claimed.connection_generation)
        || surface.target_kind != claimed.target_kind
    {
        return Err(StoreError::Conflict(
            "claimed attachment materialization changed".to_string(),
        ));
    }
    Ok(())
}

pub async fn persist_claimed_materialization_observation(
    pool: &PgPool,
    claimed: &ClaimedLiveObservationSurface,
    observed: ObservedMaterializationSurface,
) -> Result<PersistedLiveObservation, StoreError> {
    let head_sha = clean(Some(&observed.head_sha))
        .ok_or_else(|| StoreError::Validation("observed head_sha is required".to_string()))?;
    let worktree_path = clean(Some(&observed.worktree_path))
        .ok_or_else(|| StoreError::Validation("observed worktree path is required".to_string()))?;
    let expected_context = Some(claimed.claim.authoring_context_id);
    if observed.target_kind != claimed.target_kind
        || observed.authoring_context_id != expected_context
        || observed.branch_name != claimed.branch_name
    {
        return Err(StoreError::Conflict(
            "claimed attachment status does not match its surface".to_string(),
        ));
    }

    let mut tx = pool.begin().await?;
    validate_claimed_geometry_tx(&mut tx, claimed).await?;
    let row = claimed_context_row_tx(
        &mut tx,
        claimed.claim,
        claimed.materialization_binding_id,
        claimed.compute_endpoint_id,
    )
    .await?;
    if row.lab_id != claimed.lab_id
        || row.workspace_id != claimed.workspace_id
        || row.repo_id != claimed.repo_id
        || row.branch_name != claimed.branch_name
    {
        return Err(StoreError::Conflict(
            "claimed attachment context changed".to_string(),
        ));
    }

    persist_exact_observation_tx(
        &mut tx,
        ExactBindingObservation {
            binding_id: claimed.materialization_binding_id,
            context_id: claimed.claim.authoring_context_id,
            endpoint_id: claimed.compute_endpoint_id,
            workspace_id: claimed.workspace_id,
            generation: claimed.connection_generation,
            path: &worktree_path,
            head: Some(&head_sha),
            dirty: observed.is_dirty,
            discovered: false,
        },
    )
    .await?;
    tx.commit().await?;

    let published_head_sha = clean(row.published_head_sha.as_deref());
    Ok(PersistedLiveObservation {
        attachment_state: observed_attachment_state(
            observed.is_dirty,
            &head_sha,
            published_head_sha.as_deref(),
        )
        .to_string(),
        head_sha,
        is_dirty: observed.is_dirty,
        published_head_sha,
        worktree_path,
    })
}

/// Host availability is derived from the bound endpoint's live generation.
/// A failed probe therefore validates its stale-result fence and writes no
/// attachment or context state.
pub async fn persist_claimed_host_unavailable(
    pool: &PgPool,
    claimed: &ClaimedHostUnavailableSurface,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let locked =
        session_lifecycle::lock_active_session_attachment(&mut tx, claimed.claim.attachment_id)
            .await?;
    if locked.session_id != claimed.claim.session_id || locked.user_id != claimed.claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Claimed attachment surface",
            id: claimed.claim.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(
        &mut tx,
        locked,
        claimed.claim.authoring_context_id,
    )
    .await?;
    require_active_claim_tx(&mut tx, claimed.claim).await?;
    let surface = match claimed.materialization_binding_id {
        Some(binding_id) => {
            super::resolve_authoring_context_binding_surface_tx(
                &mut tx,
                claimed.claim.attachment_id,
                claimed.claim.user_id,
                claimed.claim.authoring_context_id,
                binding_id,
            )
            .await?
        }
        None => {
            super::resolve_authoring_context_runtime_surface_tx(
                &mut tx,
                claimed.claim.attachment_id,
                claimed.claim.user_id,
                claimed.claim.authoring_context_id,
            )
            .await?
        }
    }
    .ok_or_else(|| {
        StoreError::Conflict("claimed attachment materialization is unavailable".to_string())
    })?;
    if surface.materialization_binding_id != claimed.materialization_binding_id
        || surface.host_compute_endpoint_id != claimed.compute_endpoint_id
        || surface.target_kind != claimed.target_kind
    {
        return Err(StoreError::Conflict(
            "claimed attachment materialization changed".to_string(),
        ));
    }
    let row = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, String, String),
        "SELECT session.lab_id, attachment.workspace_id, context.repo_id, \
                context.branch_name \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN authoring_contexts context \
           ON context.id = $2 AND context.lab_id = session.lab_id \
          AND context.workspace_id = attachment.workspace_id \
         WHERE attachment.id = $1 AND attachment.session_id = $3 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        claimed.claim.attachment_id,
        claimed.claim.authoring_context_id,
        claimed.claim.session_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Claimed attachment surface",
        id: claimed.claim.attachment_id,
    })?;
    if row.0 != claimed.lab_id
        || row.1 != claimed.workspace_id
        || row.2 != claimed.repo_id
        || row.3 != claimed.branch_name
    {
        return Err(StoreError::Conflict(
            "claimed attachment context changed".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(())
}

/// Callers admit the exact claim and endpoint generation before applying these
/// shared facts. Discovery and status probes must restore confidence together
/// with HEAD/dirty state; discovery additionally advances its own checkpoint.
pub(super) struct ExactBindingObservation<'a> {
    pub binding_id: Uuid,
    pub context_id: Uuid,
    pub endpoint_id: Uuid,
    pub workspace_id: Uuid,
    pub generation: i64,
    pub path: &'a str,
    pub head: Option<&'a str>,
    pub dirty: bool,
    pub discovered: bool,
}

pub(super) async fn persist_exact_observation_tx(
    tx: &mut Transaction<'_, Postgres>,
    observation: ExactBindingObservation<'_>,
) -> Result<(), StoreError> {
    let binding = sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET materialized_path = $2 \
         WHERE id = $1 AND authoring_context_id = $3 \
           AND compute_endpoint_id = $4 AND workspace_id = $5 \
           AND binding_state = 'active' AND released_at IS NULL",
        observation.binding_id,
        observation.path,
        observation.context_id,
        observation.endpoint_id,
        observation.workspace_id
    )
    .execute(&mut **tx)
    .await?;
    if binding.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "claimed observation binding is no longer active".to_string(),
        ));
    }
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, observation_confidence, last_discovered_sha, \
              last_seen_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4::varchar, $5, 'exact', CASE WHEN $6 THEN $4::varchar ELSE NULL END, now(), now(), now()) \
         ON CONFLICT (materialization_binding_id) DO UPDATE SET \
           authoring_context_id = EXCLUDED.authoring_context_id, \
           connection_generation = EXCLUDED.connection_generation, \
           observed_head_sha = EXCLUDED.observed_head_sha, \
           observed_is_dirty = EXCLUDED.observed_is_dirty, \
           observation_confidence = EXCLUDED.observation_confidence, \
           last_discovered_sha = CASE WHEN $6 THEN EXCLUDED.last_discovered_sha \
               ELSE context_materialization_observations.last_discovered_sha END, \
           last_seen_at = EXCLUDED.last_seen_at, updated_at = EXCLUDED.updated_at",
        observation.binding_id,
        observation.context_id,
        observation.generation,
        observation.head,
        observation.dirty,
        observation.discovered
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
