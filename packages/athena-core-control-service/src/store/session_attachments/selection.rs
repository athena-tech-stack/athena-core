use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::effective_context::{
    lock_effective_attachment_context_tx, lock_pinned_attachment_context_tx,
    read_locked_availability_context_projection_tx,
    read_locked_durable_preferred_context_projection_tx,
    read_locked_effective_context_projection_tx, AttachmentSelectionMutation,
    AttachmentSelectionProjection, EffectiveContextProjection, LockedEffectiveAttachmentContext,
    SelectAttachmentAuthoringContext,
};
use crate::store::StoreError;

fn selection_projection(
    locked: LockedEffectiveAttachmentContext,
    projection: EffectiveContextProjection,
) -> AttachmentSelectionProjection {
    AttachmentSelectionProjection {
        attachment_id: locked.attachment.id,
        session_id: locked.attachment.session_id,
        workspace_id: locked.attachment.workspace_id,
        selected_authoring_context_id: locked.effective_context.id,
        selection_version: locked.selection_version,
        preferred_compute_endpoint_id: locked.preferred_compute_endpoint_id,
        branch_name: locked.effective_context.branch_name,
        head_sha: projection.head_sha,
        is_dirty: projection.is_dirty,
        published_head_sha: projection.published_head_sha,
        binding_is_in_current_policy: projection.binding_is_in_current_policy,
        surface: projection.surface,
    }
}

async fn selection_mutation(
    tx: &mut Transaction<'_, Postgres>,
    locked: LockedEffectiveAttachmentContext,
    projection: EffectiveContextProjection,
) -> Result<AttachmentSelectionMutation, StoreError> {
    let preparation_failure = super::projection::current_preparation_failure_tx(
        tx,
        locked.attachment.id,
        locked.attachment.user_id,
        locked.selection_version,
    )
    .await?;
    let committed_payload = super::projection::projection_payload_from_rows(
        locked.attachment.clone(),
        locked.selection_version,
        Some(projection.clone()),
        &locked.default_branch,
        preparation_failure,
    )?;
    Ok(AttachmentSelectionMutation {
        selection: selection_projection(locked, projection),
        committed_payload,
    })
}

pub async fn resolve_attachment_selection(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Option<AttachmentSelectionProjection>, StoreError> {
    let mut tx = pool.begin().await?;
    let selection =
        resolve_attachment_selection_tx(&mut tx, lab_id, session_id, user_id, attachment_id)
            .await?;
    tx.commit().await?;
    Ok(selection)
}

/// Resolve one exact selected attachment context inside a caller-owned
/// transaction. Keeping the transaction open lets resource projections lock
/// all ordered attachments and their live observations as one snapshot.
pub async fn resolve_attachment_selection_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Option<AttachmentSelectionProjection>, StoreError> {
    let Some(locked) = lock_effective_attachment_context_tx(tx, attachment_id, user_id).await?
    else {
        return Ok(None);
    };
    if locked.lab_id != lab_id || locked.attachment.session_id != session_id {
        return Ok(None);
    }
    let projection = read_locked_effective_context_projection_tx(tx, &locked)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict("attachment selected authoring context is unavailable".to_string())
        })?;
    Ok(Some(selection_projection(locked, projection)))
}

/// Resolve the selected attachment for presentation and availability policy.
/// Unlike executable selection, this retains an offline durable preferred
/// binding so callers can distinguish it from a never-materialized context.
pub async fn resolve_attachment_availability_selection_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Option<AttachmentSelectionProjection>, StoreError> {
    let Some(locked) = lock_effective_attachment_context_tx(tx, attachment_id, user_id).await?
    else {
        return Ok(None);
    };
    if locked.lab_id != lab_id || locked.attachment.session_id != session_id {
        return Ok(None);
    }
    let projection = read_locked_availability_context_projection_tx(tx, &locked)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict("attachment selected authoring context is unavailable".to_string())
        })?;
    Ok(Some(selection_projection(locked, projection)))
}

/// Commit selection under the claim that fenced the current checkout's live
/// observation. Claim completion and selection commit are atomic; errors leave
/// the claim active for the caller to release.
pub async fn select_attachment_authoring_context(
    pool: &PgPool,
    command: SelectAttachmentAuthoringContext,
    claim: crate::store::session_attachment_mutations::AttachmentMutationClaim,
) -> Result<AttachmentSelectionMutation, StoreError> {
    if command.expected_version < 1 {
        return Err(StoreError::Validation(
            "attachment expected_version must be at least 1".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let current = super::super::session_lifecycle::lock_visible_active_session_attachment(
        &mut tx,
        command.lab_id,
        command.session_id,
        command.user_id,
        command.attachment_id,
    )
    .await?;
    super::lock_authoring_contexts_tx(
        &mut tx,
        &[
            current.selected_authoring_context_id,
            command.authoring_context_id,
        ],
    )
    .await?;
    let locked = lock_pinned_attachment_context_tx(
        &mut tx,
        command.attachment_id,
        command.user_id,
        command.authoring_context_id,
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: command.attachment_id,
    })?;
    if locked.lab_id != command.lab_id || locked.attachment.session_id != command.session_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment",
            id: command.attachment_id,
        });
    }

    let current_version = current.version;
    if current_version != command.expected_version {
        return Err(StoreError::Conflict(
            "attachment selection changed; refresh and retry".to_string(),
        ));
    }
    if claim.session_id != command.session_id
        || claim.attachment_id != command.attachment_id
        || claim.user_id != command.user_id
        || claim.authoring_context_id != current.selected_authoring_context_id
    {
        return Err(StoreError::Conflict(
            "branch selection mutation claim does not match the current selection".to_string(),
        ));
    }
    super::live_observation::require_active_claim_tx(&mut tx, claim).await?;
    // Release our exclusion fence only inside the selection transaction. A
    // rejected switch rolls this completion back with the rest of the write.
    crate::store::session_attachment_mutations::complete_attachment_mutation_claim_tx(
        &mut tx, claim, true,
    )
    .await?;
    let previous_context_id = current.selected_authoring_context_id;
    if previous_context_id == command.authoring_context_id {
        let projection = read_locked_effective_context_projection_tx(&mut tx, &locked)
            .await?
            .ok_or_else(|| {
                StoreError::Conflict(
                    "attachment selected authoring context is unavailable".to_string(),
                )
            })?;
        let mutation = selection_mutation(&mut tx, locked, projection).await?;
        tx.commit().await?;
        return Ok(mutation);
    }
    if super::super::session_process_sessions::attachment_has_active_process_tx(
        &mut tx,
        command.attachment_id,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "terminate active attachment process sessions before switching branches".to_string(),
        ));
    }
    let previous = lock_pinned_attachment_context_tx(
        &mut tx,
        command.attachment_id,
        command.user_id,
        previous_context_id,
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: command.attachment_id,
    })?;
    if super::super::session_attachment_mutations::attachment_mutation_in_progress_tx(
        &mut tx,
        command.attachment_id,
    )
    .await?
    {
        return Err(StoreError::coded_conflict(
            crate::store::StoreConflictKind::AttachmentMutationBusy,
        ));
    }
    if let Some(endpoint) = previous.preferred_compute_endpoint_id {
        if super::super::session_attachment_mutations::checkout_mutation_in_progress_tx(
            &mut tx,
            previous_context_id,
            endpoint,
            None,
        )
        .await?
        {
            return Err(StoreError::coded_conflict(
                crate::store::StoreConflictKind::AttachmentMutationBusy,
            ));
        }
    }
    let previous_projection = if previous.preferred_compute_endpoint_id.is_some() {
        read_locked_durable_preferred_context_projection_tx(&mut tx, &previous).await?
    } else {
        read_locked_effective_context_projection_tx(&mut tx, &previous).await?
    }
    .ok_or_else(|| {
        StoreError::Conflict("attachment selected authoring context is unavailable".to_string())
    })?;
    if previous_projection.is_dirty {
        return Err(StoreError::Conflict(
            "commit or stash changes before switching branches".to_string(),
        ));
    }
    let next_version = current_version
        .checked_add(1)
        .ok_or_else(|| StoreError::Conflict("attachment selection version overflow".to_string()))?;
    let updated = sqlx::query!(
        "UPDATE session_attachments \
         SET selected_authoring_context_id = $3, \
             preferred_compute_endpoint_id = NULL, \
             seed_commit_sha = NULL, \
             version = $4, updated_at = now() \
         WHERE id = $1 AND user_id = $2 AND version = $5",
        command.attachment_id,
        command.user_id,
        command.authoring_context_id,
        next_version,
        current_version
    )
    .execute(&mut *tx)
    .await
    .map_err(super::map_attachment_selected_context_write_error)?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "attachment selection changed; refresh and retry".to_string(),
        ));
    }
    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET status = 'expired', completed_at = now(), lease_expires_at = NULL, updated_at = now() \
         WHERE attachment_id = $1 AND user_id = $2 \
           AND status IN ('pending', 'dispatching')",
        command.attachment_id,
        command.user_id
    )
    .execute(&mut *tx)
    .await?;

    let selected =
        lock_effective_attachment_context_tx(&mut tx, command.attachment_id, command.user_id)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Session attachment",
                id: command.attachment_id,
            })?;
    let projection = read_locked_effective_context_projection_tx(&mut tx, &selected)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict("attachment selected authoring context is unavailable".to_string())
        })?;
    let mutation = selection_mutation(&mut tx, selected, projection).await?;
    tx.commit().await?;
    Ok(mutation)
}
