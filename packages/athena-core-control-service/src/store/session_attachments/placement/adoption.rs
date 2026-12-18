//! Admission for Git-discovered checkouts and automatic continuity transfer.
use super::*;

/// Lock every referencing session before any attachment, including the initiating
/// session. The live context claim fences selection/preference writers; sorted
/// session locks also serialize handoffs of different contexts shared by sessions.
pub(super) async fn lock_adoption_sessions_tx(
    tx: &mut Transaction<'_, Postgres>,
    initiating_session_id: Uuid,
    authoring_context_id: Uuid,
    source_binding_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query_scalar!(
        "SELECT session.id FROM athena_sessions session \
         WHERE session.id = $1 OR EXISTS ( \
             SELECT 1 FROM session_attachments attachment \
             WHERE attachment.session_id = session.id \
               AND attachment.selected_authoring_context_id = $2 \
               AND attachment.preferred_compute_endpoint_id = ( \
                   SELECT compute_endpoint_id FROM context_materialization_bindings WHERE id = $3) \
         ) ORDER BY session.id FOR UPDATE",
        initiating_session_id,
        authoring_context_id,
        source_binding_id
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(())
}

pub(super) async fn validate_adoption_attachments_tx(
    tx: &mut Transaction<'_, Postgres>,
    plan: &AttachmentPlacementPlan,
) -> Result<(), StoreError> {
    // A branch name alone is not continuity proof across independent clones.
    // Endpoint identity may change, but automatic ownership transfer must stay
    // on the same machine and enrolled repository mount. No source connection
    // is needed: these are durable enrollment facts, rechecked at settlement.
    let same_clone = sqlx::query_scalar!(
        "SELECT source_mount.id FROM compute_endpoints source \
         JOIN compute_endpoints target ON target.id = $2 AND target.machine_id = source.machine_id \
         JOIN compute_endpoint_repository_mounts source_mount \
           ON source_mount.compute_endpoint_id = source.id AND source_mount.workspace_id = $3 \
         JOIN compute_endpoint_repository_mounts target_mount \
           ON target_mount.compute_endpoint_id = target.id AND target_mount.workspace_id = $3 \
          AND target_mount.local_path = source_mount.local_path \
         WHERE source.id = $1 FOR SHARE OF source_mount, target_mount",
        plan.source_compute_endpoint_id,
        plan.target_compute_endpoint_id,
        plan.workspace_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if same_clone.is_none() {
        return Err(StoreError::Conflict(
            "checkout adoption requires the same machine and repository mount; use explicit published_head placement for another clone".to_owned(),
        ));
    }
    let attachments = sqlx::query!(
        "SELECT id, session_id, user_id FROM session_attachments \
         WHERE selected_authoring_context_id = $1 AND preferred_compute_endpoint_id = $2 \
         ORDER BY session_id, id FOR UPDATE",
        plan.authoring_context_id,
        plan.source_compute_endpoint_id
    )
    .fetch_all(&mut **tx)
    .await?;
    for attachment in attachments {
        // Ownership references also survive session archival. The session is
        // already locked; validate its stored policy without reopening it.
        let scope = session_authoring_placement::lock_stored_authoring_placement_scope_tx(
            tx,
            attachment.session_id,
            attachment.user_id,
        )
        .await?;
        if session_authoring_placement::lock_authoring_endpoint_eligibility_tx(
            tx,
            plan.lab_id,
            attachment.user_id,
            plan.workspace_id,
            plan.target_compute_endpoint_id,
            scope,
            Some(plan.target_connection_generation),
        )
        .await?
        .is_none()
        {
            return Err(StoreError::Conflict(
                "adoption target is not eligible for every attachment referencing the checkout"
                    .to_owned(),
            ));
        }
    }
    Ok(())
}

pub(super) async fn validate_adoption_destination_tx(
    tx: &mut Transaction<'_, Postgres>,
    endpoint_id: Uuid,
    context_id: Uuid,
    path: &str,
) -> Result<(), StoreError> {
    crate::store::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
        tx,
        &[endpoint_id],
    )
    .await?;
    let conflict = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM context_materialization_bindings binding \
         JOIN compute_endpoints owner ON owner.id = binding.compute_endpoint_id \
         JOIN compute_endpoints target ON target.id = $1 \
         WHERE binding.materialized_path = $2 AND binding.authoring_context_id <> $3 \
           AND ((binding.compute_endpoint_id = $1 AND binding.binding_state = 'active' AND binding.released_at IS NULL) \
             OR (owner.machine_id = target.machine_id AND binding.retirement_command_id IS NOT NULL \
                 AND binding.retirement_cleanup_completed_at IS NULL)) \
         UNION ALL SELECT 1 FROM session_attachment_placement_intents \
         WHERE target_compute_endpoint_id = $1 AND adoption_worktree_path = $2 \
           AND authoring_context_id <> $3 AND status = 'dispatching' AND lease_expires_at > now()) AS \"conflict!\"",
        endpoint_id, path, context_id,
    ).fetch_one(&mut **tx).await?;
    if conflict {
        return Err(StoreError::Conflict(
            "destination checkout is bound or reserved by another authoring context".into(),
        ));
    }
    Ok(())
}
