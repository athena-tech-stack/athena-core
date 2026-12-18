use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::effective_context::{
    lock_effective_attachment_context_tx, read_locked_availability_context_projection_tx,
    read_locked_effective_context_projection_tx, EffectiveContextProjection,
};
use super::surface_availability::{SurfaceAvailabilityDecision, SurfaceFacts, SurfaceLifecycle};
use super::SessionAttachmentRow;
use crate::store::StoreError;

/// Settle a failed preparation before a durable checkout intent exists.
/// The exact active claim owns the outcome; a late or replayed claimant cannot
/// overwrite a later operation's result, even on the same selection version.
pub async fn fail_attachment_preparation_claim(
    pool: &PgPool,
    claim: crate::store::session_attachment_mutations::AttachmentMutationClaim,
    failure: &athena_core_control::Failure,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let locked = crate::store::session_lifecycle::lock_active_session_attachment(
        &mut tx,
        claim.attachment_id,
    )
    .await?;
    crate::store::session_attachment_mutations::abandon_attachment_mutation_claim_tx(
        &mut tx, claim,
    )
    .await?;
    if locked.selected_authoring_context_id == claim.authoring_context_id {
        record_attachment_preparation_outcome_tx(
            &mut tx,
            claim.attachment_id,
            claim.user_id,
            locked.version,
            Some(failure),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Persist the outcome in the transaction that releases the checkout claim.
pub(super) async fn record_attachment_preparation_outcome_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    user_id: Uuid,
    selection_version: i32,
    failure: Option<&athena_core_control::Failure>,
) -> Result<(), StoreError> {
    let failure_json = failure
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    sqlx::query!(
        "UPDATE session_attachments \
         SET preparation_failure_version = $4, preparation_failure_json = $5 \
         WHERE id = $1 AND user_id = $2 AND version = $3",
        attachment_id,
        user_id,
        selection_version,
        failure.map(|_| selection_version),
        failure_json
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(super) async fn current_preparation_failure_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    user_id: Uuid,
    selection_version: i32,
) -> Result<Option<Value>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT preparation_failure_json FROM session_attachments \
             WHERE id = $1 AND user_id = $2 AND preparation_failure_version = $3",
        attachment_id,
        user_id,
        selection_version
    )
    .fetch_optional(&mut **tx)
    .await?
    .flatten())
}

/// Read the preparation outcome for one exact attachment selection.
pub async fn attachment_preparation_failure_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    user_id: Uuid,
    selection_version: i32,
) -> Result<Option<athena_core_control::Failure>, StoreError> {
    current_preparation_failure_tx(tx, attachment_id, user_id, selection_version)
        .await?
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| StoreError::Validation(format!("Invalid preparation failure: {error}")))
}

/// Internal attachment target compiled alongside one provider turn. These
/// fields are intentionally kept out of the runtime-worker protocol and model
/// prompt; Rust uses them to bind returned tool calls to the exact surface the
/// model observed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentContextPin {
    pub attachment_id: Uuid,
    pub workspace_id: Uuid,
    pub selection_version: i32,
    pub authoring_context_id: Uuid,
    pub repo_id: String,
    pub branch_name: String,
    pub published_head_sha: Option<String>,
    pub materialization_binding_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub connection_generation: Option<i64>,
    pub target_kind: Option<String>,
    pub worktree_path: Option<String>,
}

impl AttachmentContextPin {
    pub fn tool_route(&self) -> athena_core_control::SessionAttachmentRoute {
        athena_core_control::SessionAttachmentRoute {
            attachment_id: self.attachment_id,
            workspace_id: self.workspace_id,
            selection_version: self.selection_version,
            authoring_context_id: self.authoring_context_id,
            repo_id: self.repo_id.clone(),
            branch_name: self.branch_name.clone(),
            published_head_sha: self.published_head_sha.clone(),
            materialization_binding_id: self.materialization_binding_id,
            compute_endpoint_id: self.compute_endpoint_id,
            connection_generation: self.connection_generation,
            target_kind: self.target_kind.clone(),
            worktree_path: self.worktree_path.clone(),
        }
    }
}

/// Fresh direct-call snapshot using the same authority and locked attachment
/// projection as managed context compilation. No Agent is created or consulted.
pub async fn tool_attachment_snapshot(
    store: &crate::store::PgCoreControlStore,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<(Uuid, Vec<athena_core_control::SessionAttachmentRoute>), StoreError> {
    crate::store::read_snapshot::retry_read_snapshot(
        || async {
            let mut tx = store.pool().begin().await?;
            sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *tx)
                .await?;
            let authorized = crate::store::session_api_authority::authorize_session_read_tx(
                &mut tx,
                store.authorization(),
                &crate::store::session_api_authority::SessionApiPrincipal::Human { user_id },
                session_id,
            )
            .await?;
            let attachments =
                super::lock_session_attachment_contexts_tx(&mut tx, session_id, user_id, None)
                    .await?;
            let mut routes = Vec::with_capacity(attachments.len());
            for attachment in attachments {
                if let Some(snapshot) =
                    attachment_context_snapshot_tx(&mut tx, attachment.id, user_id).await?
                {
                    routes.push(snapshot.pin.tool_route());
                }
            }
            tx.commit().await?;
            Ok((authorized.authority.lab_id, routes))
        },
        StoreError::is_retryable_transaction_failure,
    )
    .await
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AttachmentContextSnapshot {
    pub payload: Value,
    pub pin: AttachmentContextPin,
}

fn clean(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

/// Build the canonical command/session payload for one attachment from its
/// durable row and the selected context's provenance, published pointer, and
/// runtime placement.
pub async fn attachment_projection_payload(
    pool: &PgPool,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Option<Value>, StoreError> {
    let mut tx = pool.begin().await?;
    let payload = attachment_projection_payload_tx(&mut tx, attachment_id, user_id).await?;
    tx.commit().await?;
    Ok(payload)
}

/// Resolve the canonical availability policy for one attachment from the
/// same effective-context snapshot used by its browser projection.
pub async fn attachment_availability_decision(
    pool: &PgPool,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Option<SurfaceAvailabilityDecision>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(locked) =
        lock_effective_attachment_context_tx(&mut tx, attachment_id, user_id).await?
    else {
        return Ok(None);
    };
    let projection = read_locked_availability_context_projection_tx(&mut tx, &locked).await?;
    let failure =
        current_preparation_failure_tx(&mut tx, attachment_id, user_id, locked.selection_version)
            .await?;
    let decision = availability_decision_from_rows(
        &locked.attachment,
        projection.as_ref(),
        &locked.default_branch,
        failure.is_some(),
    )?;
    tx.commit().await?;
    Ok(Some(decision))
}

/// Transaction-scoped projection used by the turn-context snapshot. Every
/// attachment, selected-context, provenance, and binding read stays on the
/// caller's lifecycle transaction rather than escaping through the pool.
pub(crate) async fn attachment_projection_payload_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Option<Value>, StoreError> {
    Ok(attachment_context_snapshot_tx(tx, attachment_id, user_id)
        .await?
        .map(|snapshot| snapshot.payload))
}

/// Select the provider-visible projection and its private execution pin from
/// one locked attachment/context/binding snapshot.
pub(crate) async fn attachment_context_snapshot_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Option<AttachmentContextSnapshot>, StoreError> {
    let Some(locked) = lock_effective_attachment_context_tx(tx, attachment_id, user_id).await?
    else {
        return Ok(None);
    };
    let route_projection = read_locked_effective_context_projection_tx(tx, &locked).await?;
    let availability_projection =
        read_locked_availability_context_projection_tx(tx, &locked).await?;
    let pin = AttachmentContextPin {
        attachment_id: locked.attachment.id,
        workspace_id: locked.attachment.workspace_id,
        selection_version: locked.selection_version,
        authoring_context_id: locked.effective_context.id,
        repo_id: locked.effective_context.repo_id.clone(),
        branch_name: locked.effective_context.branch_name.clone(),
        published_head_sha: route_projection
            .as_ref()
            .and_then(|projection| projection.published_head_sha.clone()),
        materialization_binding_id: route_projection
            .as_ref()
            .and_then(|projection| projection.surface.materialization_binding_id),
        compute_endpoint_id: route_projection
            .as_ref()
            .and_then(|projection| projection.surface.host_compute_endpoint_id),
        connection_generation: route_projection
            .as_ref()
            .and_then(|projection| projection.surface.connection_generation),
        target_kind: route_projection.as_ref().and_then(|projection| {
            projection
                .surface
                .materialization_binding_id
                .map(|_| projection.surface.target_kind.to_string())
        }),
        worktree_path: route_projection
            .as_ref()
            .and_then(|projection| projection.surface.worktree_path.clone()),
    };
    let failure =
        current_preparation_failure_tx(tx, attachment_id, user_id, pin.selection_version).await?;
    let payload = projection_payload_from_rows(
        locked.attachment,
        locked.selection_version,
        availability_projection,
        &locked.default_branch,
        failure,
    )?;
    Ok(Some(AttachmentContextSnapshot { payload, pin }))
}

pub(super) fn projection_payload_from_rows(
    attachment: SessionAttachmentRow,
    selection_version: i32,
    projection: Option<EffectiveContextProjection>,
    default_branch: &str,
    preparation_failure: Option<Value>,
) -> Result<Value, StoreError> {
    let seed_branch = attachment.seed_branch_name.as_deref();
    let default_branch = clean(Some(default_branch)).unwrap_or_else(|| "main".to_string());
    let decision = availability_decision_from_rows(
        &attachment,
        projection.as_ref(),
        &default_branch,
        preparation_failure.is_some(),
    )?;
    let preparation_failure = preparation_failure.filter(|_| decision.checkout.unavailable());

    match projection {
        None => {
            let branch_name = clean(seed_branch).unwrap_or_else(|| default_branch.clone());
            Ok(json!({
                "attachment_id": attachment.id.to_string(),
                "position": attachment.position,
                "version": selection_version,
                "workspace_id": attachment.workspace_id.to_string(),
                "surface_kind": "attachment",
                "branch_name": branch_name,
                "head_sha": Value::Null,
                "published_head_sha": Value::Null,
                "is_dirty": false,
                "state": decision.lifecycle.as_str(),
                "host_compute_endpoint_id": Value::Null,
                "worktree_path": Value::Null,
                "workspace_sync_root": Value::Null,
                "checkout_status_label": decision.checkout.label(),
                "checkout_unavailable": decision.checkout.unavailable(),
                "preparation_failure": preparation_failure,
                "spawn_default_seed_branch_name": decision.spawn.default_seed_branch_name,
                "spawn_offline_helper_text": decision.spawn.offline_helper_text,
                "run_allowed": decision.run.allowed(),
                "run_warning": decision.run.warning(),
                "run_block_reason": decision.run.block_message(),
                "publish_allowed": decision.publish.allowed(),
                "publish_block_reason": decision.publish.block_message(),
            }))
        }
        Some(projection) => {
            let surface = projection.surface;
            // Runtime observation fields are valid only for the daemon
            // generation that produced them. Unavailable surfaces deliberately
            // project a conservative false dirty bit for display; that wire
            // value must never be reused as portability evidence.
            let has_live_observation = surface.connection_generation.is_some();
            let resolved_head = has_live_observation
                .then(|| clean(projection.head_sha.as_deref()))
                .flatten();
            let published_head = clean(projection.published_head_sha.as_deref());
            let is_dirty = has_live_observation && projection.is_dirty;
            let branch_name = surface
                .branch_name
                .clone()
                .or_else(|| clean(seed_branch))
                .unwrap_or_else(|| default_branch.clone());
            let projected_worktree_path = has_live_observation
                .then_some(surface.worktree_path)
                .flatten();
            let projected_workspace_sync_root = has_live_observation
                .then_some(surface.workspace_sync_root)
                .flatten();
            Ok(json!({
                "attachment_id": attachment.id.to_string(),
                "position": attachment.position,
                "version": selection_version,
                "workspace_id": attachment.workspace_id.to_string(),
                "surface_kind": "attachment",
                "branch_name": branch_name,
                "head_sha": resolved_head,
                "published_head_sha": published_head,
                "is_dirty": is_dirty,
                "state": decision.lifecycle.as_str(),
                "host_compute_endpoint_id": surface.host_compute_endpoint_id.map(|id| id.to_string()),
                "worktree_path": projected_worktree_path,
                "workspace_sync_root": projected_workspace_sync_root,
                "checkout_status_label": decision.checkout.label(),
                "checkout_unavailable": decision.checkout.unavailable(),
                "preparation_failure": preparation_failure,
                "spawn_default_seed_branch_name": decision.spawn.default_seed_branch_name,
                "spawn_offline_helper_text": decision.spawn.offline_helper_text,
                "run_allowed": decision.run.allowed(),
                "run_warning": decision.run.warning(),
                "run_block_reason": decision.run.block_message(),
                "publish_allowed": decision.publish.allowed(),
                "publish_block_reason": decision.publish.block_message(),
            }))
        }
    }
}

pub(super) fn availability_decision_from_rows(
    attachment: &SessionAttachmentRow,
    projection: Option<&EffectiveContextProjection>,
    default_branch: &str,
    preparation_failed: bool,
) -> Result<SurfaceAvailabilityDecision, StoreError> {
    let seed_branch = clean(attachment.seed_branch_name.as_deref());
    let initial_seed_commit_sha = clean(attachment.seed_commit_sha.as_deref());
    let default_branch = clean(Some(default_branch)).unwrap_or_else(|| "main".to_string());
    let Some(projection) = projection else {
        let branch_name = seed_branch
            .clone()
            .unwrap_or_else(|| default_branch.clone());
        return Ok(SurfaceAvailabilityDecision::derive(SurfaceFacts {
            lifecycle: SurfaceLifecycle::PendingInitialization,
            preparation_failed,
            worktree_path: None,
            branch_name: Some(branch_name),
            attachment_seed_branch_name: seed_branch,
            initial_seed_commit_sha,
            default_branch_name: default_branch,
            head_sha: None,
            published_head_sha: None,
            is_dirty: false,
        }));
    };
    let lifecycle = if projection.surface.materialization_binding_id.is_none()
        || !projection.binding_is_in_current_policy
    {
        SurfaceLifecycle::PendingInitialization
    } else if projection.surface.connection_generation.is_none() {
        SurfaceLifecycle::HostUnavailable
    } else if projection.is_dirty {
        SurfaceLifecycle::Dirty
    } else if projection.head_sha.is_some() && projection.head_sha != projection.published_head_sha
    {
        SurfaceLifecycle::Unpublished
    } else {
        SurfaceLifecycle::Ready
    };
    let branch_name = projection
        .surface
        .branch_name
        .clone()
        .or_else(|| seed_branch.clone())
        .unwrap_or_else(|| default_branch.clone());
    let binding_is_in_current_policy = projection.binding_is_in_current_policy;
    Ok(SurfaceAvailabilityDecision::derive(SurfaceFacts {
        lifecycle,
        preparation_failed,
        worktree_path: binding_is_in_current_policy
            .then(|| clean(projection.surface.worktree_path.as_deref()))
            .flatten(),
        branch_name: Some(branch_name),
        attachment_seed_branch_name: seed_branch,
        initial_seed_commit_sha,
        default_branch_name: default_branch,
        head_sha: binding_is_in_current_policy
            .then(|| clean(projection.head_sha.as_deref()))
            .flatten(),
        published_head_sha: clean(projection.published_head_sha.as_deref()),
        is_dirty: binding_is_in_current_policy && projection.is_dirty,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::session_attachments::effective_context::AttachmentRuntimeSurface;

    fn attachment() -> SessionAttachmentRow {
        SessionAttachmentRow {
            id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            position: 0,
            seed_branch_name: Some("main".to_string()),
            seed_commit_sha: None,
            selected_authoring_context_id: Uuid::new_v4(),
            preferred_compute_endpoint_id: None,
            version: 1,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        }
    }

    fn observed(connection_generation: Option<i64>) -> EffectiveContextProjection {
        EffectiveContextProjection {
            surface: AttachmentRuntimeSurface {
                target_kind: "managed_worktree",
                binding_kind: "managed_worktree".to_string(),
                authoring_context_id: Uuid::new_v4(),
                branch_name: Some("main".to_string()),
                materialization_binding_id: Some(Uuid::new_v4()),
                host_compute_endpoint_id: Some(Uuid::new_v4()),
                connection_generation,
                worktree_path: Some("/tmp/observed".to_string()),
                workspace_sync_root: None,
            },
            binding_is_in_current_policy: true,
            head_sha: Some("observed-head".to_string()),
            is_dirty: true,
            published_head_sha: Some("published-head".to_string()),
        }
    }

    #[test]
    fn dirty_state_is_present_for_live_attachment_projections() {
        let payload =
            projection_payload_from_rows(attachment(), 1, Some(observed(Some(1))), "main", None)
                .expect("live projection");

        assert_eq!(payload["is_dirty"], true);
        assert_eq!(payload["head_sha"], "observed-head");
        assert_eq!(payload["worktree_path"], "/tmp/observed");
    }

    #[test]
    fn unavailable_projection_does_not_publish_stale_observation_facts() {
        let payload =
            projection_payload_from_rows(attachment(), 1, Some(observed(None)), "main", None)
                .expect("unavailable projection");

        assert_eq!(payload["is_dirty"], false);
        assert!(payload["head_sha"].is_null());
        assert!(payload["worktree_path"].is_null());
        assert_eq!(payload["published_head_sha"], "published-head");
        assert_eq!(payload["state"], "host_unavailable");
    }

    #[test]
    fn retained_binding_outside_current_policy_keeps_immutable_run_available() {
        let mut projection = observed(None);
        projection.binding_is_in_current_policy = false;
        let retained_host = projection
            .surface
            .host_compute_endpoint_id
            .map(|id| id.to_string());

        let payload = projection_payload_from_rows(attachment(), 1, Some(projection), "main", None)
            .expect("policy-masked projection");

        assert_eq!(payload["state"], "pending_initialization");
        assert_eq!(
            payload["host_compute_endpoint_id"].as_str(),
            retained_host.as_deref()
        );
        assert!(payload["worktree_path"].is_null());
        assert_eq!(payload["run_allowed"], true);
    }

    #[test]
    fn failed_preparation_is_visible_before_a_binding_exists() {
        let mut unbound = observed(None);
        unbound.surface.materialization_binding_id = None;
        unbound.surface.host_compute_endpoint_id = None;
        unbound.surface.worktree_path = None;
        unbound.head_sha = None;
        unbound.is_dirty = false;
        let failure = json!({"code": "git_failed", "message": "worktree creation failed"});
        for projection in [None, Some(unbound)] {
            let payload = projection_payload_from_rows(
                attachment(),
                1,
                projection,
                "main",
                Some(failure.clone()),
            )
            .expect("failed initialization projection");
            assert_eq!(payload["checkout_unavailable"], true);
            assert_eq!(payload["checkout_status_label"], "Init failed");
            assert_eq!(payload["preparation_failure"], failure);
            assert!(payload["head_sha"].is_null());
        }
    }

    #[test]
    fn placement_version_changes_preserve_the_initial_seed() {
        let mut initial = attachment();
        initial.seed_commit_sha = Some("a".repeat(40));
        initial.version = 2;
        let initial_decision = availability_decision_from_rows(&initial, None, "main", false)
            .expect("placed seed availability");
        assert!(matches!(
            initial_decision.run,
            super::super::surface_availability::RunAvailability::PublishedSnapshot {
                ref commit_sha,
                ..
            } if commit_sha == &"a".repeat(40)
        ));

        initial.seed_commit_sha = None;
        let switched_decision = availability_decision_from_rows(&initial, None, "main", false)
            .expect("switched availability");
        assert!(!switched_decision.run.allowed());
    }
}
