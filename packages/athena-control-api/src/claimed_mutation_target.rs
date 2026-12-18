//! One immutable compute-endpoint target held by a durable checkout reservation.
//!
//! A mutation claim pins the authoring context. This value additionally pins
//! the attachment workspace, materialization binding, and endpoint generation
//! so a later selection, placement change, or reconnect cannot reroute a
//! multi-phase operation.

use athena_core_control_service::store::{
    session_attachment_mutations::AttachmentMutationClaim,
    session_attachments::{
        resolve_access_target, resolve_access_target_connection,
        resolve_authoring_context_binding_surface_tx,
        resolve_authoring_context_durable_preferred_surface, AttachmentRuntimeSurface,
        SessionAttachmentAccessTarget,
    },
    StoreError,
};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub(crate) struct ClaimedMutationTarget {
    pub claim: AttachmentMutationClaim,
    pub access: SessionAttachmentAccessTarget,
    pub surface: AttachmentRuntimeSurface,
    pub materialization_binding_id: Uuid,
    pub compute_endpoint_id: Uuid,
}

#[derive(Debug, Clone)]
pub(crate) struct PinnedBindingGeometry {
    pub authoring_context_id: Uuid,
    pub materialization_binding_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub target_kind: String,
    pub worktree_path: String,
}

impl PinnedBindingGeometry {
    fn matches_surface(&self, surface: &AttachmentRuntimeSurface) -> bool {
        surface.authoring_context_id == self.authoring_context_id
            && surface.materialization_binding_id == Some(self.materialization_binding_id)
            && surface.host_compute_endpoint_id == Some(self.compute_endpoint_id)
            && surface.connection_generation == Some(self.connection_generation)
            && surface.target_kind == self.target_kind
            && surface.worktree_path.as_deref() == Some(self.worktree_path.as_str())
    }
}

fn target_conflict(message: impl Into<String>) -> StoreError {
    StoreError::Conflict(message.into())
}

fn require_surface_geometry(
    claim: AttachmentMutationClaim,
    access: SessionAttachmentAccessTarget,
    surface: AttachmentRuntimeSurface,
) -> Result<ClaimedMutationTarget, StoreError> {
    if access.session_id != claim.session_id || access.attachment_id != claim.attachment_id {
        return Err(target_conflict(
            "claimed mutation attachment identity changed during target resolution",
        ));
    }
    if surface.authoring_context_id != claim.authoring_context_id {
        return Err(target_conflict(
            "claimed mutation resolved a different authoring context",
        ));
    }
    let materialization_binding_id = surface
        .materialization_binding_id
        .ok_or_else(|| target_conflict("claimed mutation target has no materialization binding"))?;
    let compute_endpoint_id = surface
        .host_compute_endpoint_id
        .ok_or_else(|| target_conflict("claimed mutation target has no host compute endpoint"))?;
    let worktree_path = surface
        .worktree_path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .ok_or_else(|| target_conflict("claimed mutation target has no materialized path"))?;
    if worktree_path.is_empty() {
        return Err(target_conflict(
            "claimed mutation target has no materialized path",
        ));
    }
    Ok(ClaimedMutationTarget {
        claim,
        access,
        surface,
        materialization_binding_id,
        compute_endpoint_id,
    })
}

async fn access_for_claim(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
) -> Result<SessionAttachmentAccessTarget, StoreError> {
    resolve_access_target(pool, claim.session_id, claim.user_id, claim.attachment_id)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Session attachment mutation target",
            id: claim.attachment_id,
        })
}

pub(crate) async fn resolve_claimed_durable_preferred_target(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
) -> Result<ClaimedMutationTarget, StoreError> {
    let access = access_for_claim(pool, claim).await?;
    let surface = resolve_authoring_context_durable_preferred_surface(
        pool,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Claimed durable preferred authoring context",
        id: claim.authoring_context_id,
    })?;
    let target = require_surface_geometry(claim, access, surface)?;
    let mut tx = pool.begin().await?;
    athena_core_control_service::store::session_attachment_mutations::reserve_mutation_checkout_tx(
        &mut tx,
        claim,
        target.compute_endpoint_id,
        target
            .surface
            .connection_generation
            .ok_or_else(|| target_conflict("claimed checkout has no endpoint generation"))?,
        Some(target.materialization_binding_id),
    )
    .await?;
    tx.commit().await?;
    Ok(target)
}

pub(crate) async fn resolve_claimed_pinned_target(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    geometry: &PinnedBindingGeometry,
) -> Result<ClaimedMutationTarget, StoreError> {
    if claim.authoring_context_id != geometry.authoring_context_id {
        return Err(target_conflict(
            "mutation claim does not match the pinned authoring context",
        ));
    }
    let target =
        resolve_claimed_binding_target(pool, claim, geometry.materialization_binding_id).await?;
    if !geometry.matches_surface(&target.surface) {
        return Err(target_conflict(
            "pinned mutation materialization geometry changed",
        ));
    }
    Ok(target)
}

/// Resolve only the captured binding; never select or claim a new surface.
pub(crate) async fn resolve_claimed_binding_target(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    binding_id: Uuid,
) -> Result<ClaimedMutationTarget, StoreError> {
    let mut tx = pool.begin().await?;
    let target = resolve_claimed_binding_target_tx(&mut tx, claim, binding_id).await?;
    tx.commit().await?;
    Ok(target)
}

pub(crate) async fn resolve_claimed_binding_target_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    claim: AttachmentMutationClaim,
    binding_id: Uuid,
) -> Result<ClaimedMutationTarget, StoreError> {
    let access = resolve_access_target_connection(
        &mut **tx,
        claim.session_id,
        claim.user_id,
        claim.attachment_id,
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment mutation target",
        id: claim.attachment_id,
    })?;
    let surface = resolve_authoring_context_binding_surface_tx(
        tx,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
        binding_id,
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Pinned materialization binding",
        id: binding_id,
    })?;
    let target = require_surface_geometry(claim, access, surface)?;
    athena_core_control_service::store::session_attachment_mutations::require_mutation_checkout_tx(
        tx,
        claim,
        target.compute_endpoint_id,
        target
            .surface
            .connection_generation
            .ok_or_else(|| target_conflict("claimed checkout has no endpoint generation"))?,
        Some(target.materialization_binding_id),
    )
    .await?;
    Ok(target)
}

impl ClaimedMutationTarget {
    /// Re-read only the exact binding generation. This intentionally ignores
    /// later attachment selection and preferred compute-endpoint state.
    pub async fn verify_pinned_geometry(&self, pool: &PgPool) -> Result<(), StoreError> {
        let geometry = PinnedBindingGeometry {
            authoring_context_id: self.claim.authoring_context_id,
            materialization_binding_id: self.materialization_binding_id,
            compute_endpoint_id: self.compute_endpoint_id,
            connection_generation: self
                .surface
                .connection_generation
                .ok_or_else(|| target_conflict("claimed target lost its connection generation"))?,
            target_kind: self.surface.target_kind.to_string(),
            worktree_path: self
                .surface
                .worktree_path
                .clone()
                .ok_or_else(|| target_conflict("claimed target lost its materialized path"))?,
        };
        resolve_claimed_pinned_target(pool, self.claim, &geometry)
            .await
            .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_geometry_fences_connection_generation() {
        let authoring_context_id = Uuid::new_v4();
        let materialization_binding_id = Uuid::new_v4();
        let compute_endpoint_id = Uuid::new_v4();
        let geometry = PinnedBindingGeometry {
            authoring_context_id,
            materialization_binding_id,
            compute_endpoint_id,
            connection_generation: 7,
            target_kind: "managed_worktree".to_owned(),
            worktree_path: "/worktrees/repo".to_owned(),
        };
        let mut surface = AttachmentRuntimeSurface {
            target_kind: "managed_worktree",
            binding_kind: "managed_worktree".to_owned(),
            authoring_context_id,
            branch_name: Some("main".to_owned()),
            materialization_binding_id: Some(materialization_binding_id),
            host_compute_endpoint_id: Some(compute_endpoint_id),
            connection_generation: Some(7),
            worktree_path: Some("/worktrees/repo".to_owned()),
            workspace_sync_root: None,
        };

        assert!(geometry.matches_surface(&surface));
        surface.connection_generation = Some(8);
        assert!(!geometry.matches_surface(&surface));
    }
}
