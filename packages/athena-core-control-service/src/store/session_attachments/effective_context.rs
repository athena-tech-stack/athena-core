use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeSet;
use uuid::Uuid;

use super::SessionAttachmentRow;
use crate::store::StoreError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentRuntimeSurface {
    pub target_kind: &'static str,
    pub binding_kind: String,
    pub authoring_context_id: Uuid,
    pub branch_name: Option<String>,
    pub materialization_binding_id: Option<Uuid>,
    pub host_compute_endpoint_id: Option<Uuid>,
    pub connection_generation: Option<i64>,
    pub worktree_path: Option<String>,
    pub workspace_sync_root: Option<String>,
}

#[derive(Debug, Clone, Copy)]
enum AuthoringContextSelection {
    Effective,
    Pinned(Uuid),
}

#[derive(Debug, Clone, Copy)]
enum MaterializationSelection {
    ActivePreferred,
    /// Project the attachment's durable preferred binding even when its host
    /// is unavailable. This is presentation/policy state only; executable
    /// model-step routes continue to use `ActivePreferred`.
    AvailabilityPreferred,
    /// Inspect only the attachment's durable preferred binding without applying
    /// its current authoring-pool policy. Branch changes use this to avoid
    /// hiding dirty work merely because its endpoint is now out of scope.
    DurablePreferred,
    /// Validate one exact active binding against its endpoint's current live
    /// generation before persisting a fresh observation. This must not be used
    /// for model-step routing, where the existing observation generation is
    /// itself part of the compiled fence.
    LiveObservation(Uuid),
    Exact(Uuid),
}

#[derive(Debug, Clone)]
pub(crate) struct AuthoringContextIdentity {
    pub id: Uuid,
    pub repo_id: String,
    pub branch_name: String,
}

#[derive(Debug, Clone)]
pub(crate) struct LockedEffectiveAttachmentContext {
    pub attachment: SessionAttachmentRow,
    pub lab_id: Uuid,
    pub actor_user_id: Uuid,
    pub default_branch: String,
    pub selection_version: i32,
    pub preferred_compute_endpoint_id: Option<Uuid>,
    pub effective_context: AuthoringContextIdentity,
}

#[derive(Debug, Clone)]
pub(crate) struct EffectiveContextProjection {
    pub surface: AttachmentRuntimeSurface,
    /// Whether the retained presentation binding belongs to the actor's
    /// currently selected authoring pool. Availability may retain an old
    /// durable preference outside that pool, but it is pending placement,
    /// not an unavailable current-policy host.
    pub binding_is_in_current_policy: bool,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub published_head_sha: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AttachmentSelectionProjection {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub workspace_id: Uuid,
    pub selected_authoring_context_id: Uuid,
    pub selection_version: i32,
    pub preferred_compute_endpoint_id: Option<Uuid>,
    pub branch_name: String,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub published_head_sha: Option<String>,
    /// Whether the retained presentation binding is admitted by the actor's
    /// current authoring-pool policy. A false value preserves the durable
    /// preference for portability inspection without making it a live route.
    pub binding_is_in_current_policy: bool,
    pub surface: AttachmentRuntimeSurface,
}

#[derive(Debug, Clone)]
pub struct AttachmentSelectionMutation {
    /// Logical selection used only by post-commit placement.
    pub selection: AttachmentSelectionProjection,
    /// Canonical response captured before the selection transaction releases
    /// its lifecycle locks. A later archive cannot erase this successful result.
    pub committed_payload: Value,
}

#[derive(Debug, Clone, Copy)]
pub struct SelectAttachmentAuthoringContext {
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub attachment_id: Uuid,
    pub authoring_context_id: Uuid,
    /// Attachment versions are durable and start at one.
    pub expected_version: i32,
}

#[derive(Debug, Clone)]
pub struct ClaimedAttachmentSource {
    pub repo_id: String,
    pub branch_name: String,
}

#[derive(Debug, sqlx::FromRow)]
struct AuthoringContextLockRow {
    id: Uuid,
    lab_id: Uuid,
    workspace_id: Uuid,
    repo_id: String,
    branch_name: String,
}

#[derive(Debug, sqlx::FromRow)]
struct MaterializationProjectionRow {
    observed_head_sha: Option<String>,
    observed_is_dirty: bool,
    materialization_binding_id: Uuid,
    binding_kind: String,
    host_compute_endpoint_id: Uuid,
    live_endpoint_connection_generation: Option<i64>,
    connection_generation: Option<i64>,
    policy_eligible: bool,
    materialized_path: String,
    workspace_sync_root: Option<String>,
}

fn validate_context(
    context: AuthoringContextLockRow,
    lab_id: Uuid,
    workspace_id: Uuid,
) -> Result<AuthoringContextIdentity, StoreError> {
    if context.lab_id != lab_id || context.workspace_id != workspace_id {
        return Err(StoreError::Validation(
            "attachment authoring context belongs to another workspace".to_string(),
        ));
    }
    Ok(AuthoringContextIdentity {
        id: context.id,
        repo_id: context.repo_id,
        branch_name: context.branch_name,
    })
}

async fn lock_authoring_context(
    tx: &mut Transaction<'_, Postgres>,
    authoring_context_id: Uuid,
) -> Result<AuthoringContextLockRow, StoreError> {
    sqlx::query_as!(
        AuthoringContextLockRow,
        "SELECT id, lab_id, workspace_id, repo_id, branch_name \
         FROM authoring_contexts WHERE id = $1 AND retired_at IS NULL FOR SHARE",
        authoring_context_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Authoring context",
        id: authoring_context_id,
    })
}

/// Lock one actor's private attachment and its selected logical context.
async fn lock_attachment_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    context_selection: AuthoringContextSelection,
) -> Result<Option<LockedEffectiveAttachmentContext>, StoreError> {
    let Some(mut locked) =
        read_attachment_context_tx(tx, attachment_id, actor_user_id, context_selection).await?
    else {
        return Ok(None);
    };
    locked.effective_context = validate_context(
        lock_authoring_context(tx, locked.effective_context.id).await?,
        locked.lab_id,
        locked.attachment.workspace_id,
    )?;
    Ok(Some(locked))
}

/// Hold the session and attachment lifecycle fences while reading context identity.
/// Checkout admission must acquire its endpoint before locking this context.
async fn read_attachment_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    context_selection: AuthoringContextSelection,
) -> Result<Option<LockedEffectiveAttachmentContext>, StoreError> {
    let session = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, String),
        "SELECT session.id, session.lab_id, lab.default_branch \
         FROM athena_sessions session \
         JOIN labs lab ON lab.id = session.lab_id \
         JOIN effective_lab_members member \
           ON member.lab_id = session.lab_id AND member.user_id = $2 \
         WHERE session.id = ( \
             SELECT attachment.session_id FROM session_attachments attachment \
             WHERE attachment.id = $1 AND attachment.user_id = $2) \
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL \
         FOR SHARE OF session",
        attachment_id,
        actor_user_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(session) = session else {
        return Ok(None);
    };

    let attachment = sqlx::query_as!(
        SessionAttachmentRow,
        "SELECT attachment.id, attachment.session_id, attachment.user_id, \
                attachment.workspace_id, \
                attachment.position, attachment.seed_branch_name, attachment.seed_commit_sha, \
                attachment.selected_authoring_context_id, \
                attachment.preferred_compute_endpoint_id, \
                attachment.version, attachment.created_at, attachment.updated_at \
         FROM session_attachments attachment \
         WHERE attachment.id = $1 AND attachment.user_id = $2 \
           AND attachment.session_id = $3 \
         FOR SHARE OF attachment",
        attachment_id,
        actor_user_id,
        session.0
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(attachment) = attachment else {
        return Ok(None);
    };

    let selected_context_id = match context_selection {
        AuthoringContextSelection::Effective => attachment.selected_authoring_context_id,
        AuthoringContextSelection::Pinned(context_id) => context_id,
    };
    let context = sqlx::query_as!(
        AuthoringContextLockRow,
        "SELECT id, lab_id, workspace_id, repo_id, branch_name \
         FROM authoring_contexts WHERE id = $1",
        selected_context_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Authoring context",
        id: selected_context_id,
    })?;
    let effective_context = validate_context(context, session.1, attachment.workspace_id)?;
    Ok(Some(LockedEffectiveAttachmentContext {
        selection_version: attachment.version,
        preferred_compute_endpoint_id: attachment.preferred_compute_endpoint_id,
        attachment,
        lab_id: session.1,
        actor_user_id,
        default_branch: session.2,
        effective_context,
    }))
}

/// Resolve admission through the normal selection policy, taking the endpoint
/// fence before any context lock (including the mutation claim's foreign key).
pub(crate) async fn resolve_mutation_admission_surface_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
    exact_binding_id: Option<Uuid>,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    let Some(mut locked) = read_attachment_context_tx(
        tx,
        attachment_id,
        actor_user_id,
        AuthoringContextSelection::Pinned(authoring_context_id),
    )
    .await?
    else {
        return Ok(None);
    };
    let selection = exact_binding_id.map_or(
        MaterializationSelection::ActivePreferred,
        MaterializationSelection::Exact,
    );
    let candidate = read_locked_context_projection_tx(tx, &locked, selection)
        .await?
        .map(|projection| projection.surface);
    if let Some(endpoint_id) = candidate
        .as_ref()
        .and_then(|surface| surface.host_compute_endpoint_id)
    {
        crate::store::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
            tx,
            &[endpoint_id],
        )
        .await?;
    }
    locked.effective_context = validate_context(
        lock_authoring_context(tx, authoring_context_id).await?,
        locked.lab_id,
        locked.attachment.workspace_id,
    )?;
    let current = read_locked_context_projection_tx(tx, &locked, selection)
        .await?
        .map(|projection| projection.surface);
    if current != candidate {
        return Err(StoreError::Conflict(
            "mutation checkout changed during admission".into(),
        ));
    }
    Ok(current)
}

pub(crate) async fn lock_effective_attachment_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
) -> Result<Option<LockedEffectiveAttachmentContext>, StoreError> {
    lock_attachment_context_tx(
        tx,
        attachment_id,
        actor_user_id,
        AuthoringContextSelection::Effective,
    )
    .await
}

pub(super) async fn lock_pinned_attachment_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<Option<LockedEffectiveAttachmentContext>, StoreError> {
    lock_attachment_context_tx(
        tx,
        attachment_id,
        actor_user_id,
        AuthoringContextSelection::Pinned(authoring_context_id),
    )
    .await
}

pub async fn effective_authoring_context_id(
    pool: &PgPool,
    attachment_id: Uuid,
    actor_user_id: Uuid,
) -> Result<Option<Uuid>, StoreError> {
    let mut tx = pool.begin().await?;
    let context_id =
        effective_authoring_context_id_tx(&mut tx, attachment_id, actor_user_id).await?;
    tx.commit().await?;
    Ok(context_id)
}

pub(crate) async fn effective_authoring_context_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
) -> Result<Option<Uuid>, StoreError> {
    Ok(
        lock_effective_attachment_context_tx(tx, attachment_id, actor_user_id)
            .await?
            .map(|locked| locked.effective_context.id),
    )
}

pub(crate) async fn validate_pinned_authoring_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<(), StoreError> {
    let locked =
        lock_pinned_attachment_context_tx(tx, attachment_id, actor_user_id, authoring_context_id)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Session attachment",
                id: attachment_id,
            })?;
    if locked.effective_context.id != authoring_context_id {
        return Err(StoreError::Validation(
            "attachment mutation context belongs to another workspace".to_string(),
        ));
    }
    Ok(())
}

pub async fn resolve_attachment_inspector_surface(
    pool: &PgPool,
    attachment_id: Uuid,
    actor_user_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    let mut tx = pool.begin().await?;
    let surface =
        match lock_effective_attachment_context_tx(&mut tx, attachment_id, actor_user_id).await? {
            Some(locked) => read_locked_availability_context_projection_tx(&mut tx, &locked)
                .await?
                .filter(|projection| projection.binding_is_in_current_policy)
                .map(|projection| projection.surface),
            None => None,
        };
    tx.commit().await?;
    Ok(surface)
}

pub async fn resolve_attachment_runtime_surface(
    pool: &PgPool,
    attachment_id: Uuid,
    actor_user_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    let mut tx = pool.begin().await?;
    let surface =
        match lock_effective_attachment_context_tx(&mut tx, attachment_id, actor_user_id).await? {
            Some(locked) => read_locked_effective_context_projection_tx(&mut tx, &locked)
                .await?
                .map(|projection| projection.surface),
            None => None,
        };
    tx.commit().await?;
    Ok(surface)
}

pub async fn resolve_authoring_context_runtime_surface(
    pool: &PgPool,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    let mut tx = pool.begin().await?;
    let surface = resolve_authoring_context_runtime_surface_tx(
        &mut tx,
        attachment_id,
        actor_user_id,
        authoring_context_id,
    )
    .await?;
    tx.commit().await?;
    Ok(surface)
}

pub async fn resolve_authoring_context_runtime_surface_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    Ok(
        match lock_pinned_attachment_context_tx(
            tx,
            attachment_id,
            actor_user_id,
            authoring_context_id,
        )
        .await?
        {
            Some(locked) => read_locked_context_projection_tx(
                tx,
                &locked,
                MaterializationSelection::ActivePreferred,
            )
            .await?
            .map(|projection| projection.surface),
            None => None,
        },
    )
}

/// Resolve the attachment's durable preferred binding without applying the
/// current authoring-pool policy.
///
/// This is intentionally narrow: portable placement may need one exact live
/// status probe of the old preferred source after the destination pool
/// changes. Ordinary tools and projections must use the policy-aware runtime
/// resolver instead.
pub async fn resolve_authoring_context_durable_preferred_surface(
    pool: &PgPool,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    let mut tx = pool.begin().await?;
    let surface = match lock_pinned_attachment_context_tx(
        &mut tx,
        attachment_id,
        actor_user_id,
        authoring_context_id,
    )
    .await?
    {
        Some(locked) => read_locked_durable_preferred_context_projection_tx(&mut tx, &locked)
            .await?
            .map(|projection| projection.surface),
        None => None,
    };
    tx.commit().await?;
    Ok(surface)
}

pub async fn read_claimed_attachment_source_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<ClaimedAttachmentSource, StoreError> {
    let locked =
        lock_pinned_attachment_context_tx(tx, attachment_id, actor_user_id, authoring_context_id)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Session attachment",
                id: attachment_id,
            })?;
    Ok(ClaimedAttachmentSource {
        repo_id: locked.effective_context.repo_id,
        branch_name: locked.effective_context.branch_name,
    })
}

pub async fn resolve_authoring_context_binding_surface(
    pool: &PgPool,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    let mut tx = pool.begin().await?;
    let surface = resolve_authoring_context_binding_surface_tx(
        &mut tx,
        attachment_id,
        actor_user_id,
        authoring_context_id,
        materialization_binding_id,
    )
    .await?;
    tx.commit().await?;
    Ok(surface)
}

pub async fn resolve_authoring_context_binding_surface_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    Ok(
        match lock_pinned_attachment_context_tx(
            tx,
            attachment_id,
            actor_user_id,
            authoring_context_id,
        )
        .await?
        {
            Some(locked) => read_locked_context_projection_tx(
                tx,
                &locked,
                MaterializationSelection::Exact(materialization_binding_id),
            )
            .await?
            .map(|projection| projection.surface),
            None => None,
        },
    )
}

pub(crate) async fn resolve_authoring_context_live_binding_surface_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
) -> Result<Option<AttachmentRuntimeSurface>, StoreError> {
    Ok(
        match lock_pinned_attachment_context_tx(
            tx,
            attachment_id,
            actor_user_id,
            authoring_context_id,
        )
        .await?
        {
            Some(locked) => read_locked_context_projection_tx(
                tx,
                &locked,
                MaterializationSelection::LiveObservation(materialization_binding_id),
            )
            .await?
            .map(|projection| projection.surface),
            None => None,
        },
    )
}

pub(crate) async fn read_locked_effective_context_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: &LockedEffectiveAttachmentContext,
) -> Result<Option<EffectiveContextProjection>, StoreError> {
    read_locked_context_projection_tx(tx, locked, MaterializationSelection::ActivePreferred).await
}

pub(crate) async fn read_locked_availability_context_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: &LockedEffectiveAttachmentContext,
) -> Result<Option<EffectiveContextProjection>, StoreError> {
    read_locked_context_projection_tx(tx, locked, MaterializationSelection::AvailabilityPreferred)
        .await
}

pub(super) async fn read_locked_durable_preferred_context_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: &LockedEffectiveAttachmentContext,
) -> Result<Option<EffectiveContextProjection>, StoreError> {
    read_locked_context_projection_tx(tx, locked, MaterializationSelection::DurablePreferred).await
}

pub(crate) async fn read_locked_pinned_context_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: &LockedEffectiveAttachmentContext,
    materialization_binding_id: Uuid,
) -> Result<Option<EffectiveContextProjection>, StoreError> {
    read_locked_context_projection_tx(
        tx,
        locked,
        MaterializationSelection::Exact(materialization_binding_id),
    )
    .await
}

/// Project only the canonical logical context and its published head.
///
/// This deliberately does not inspect materialization candidates. It is used
/// when a model step captured a hostless attachment route: a binding that
/// appears after that snapshot must not silently retarget the in-flight call.
pub(crate) async fn read_locked_hostless_context_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: &LockedEffectiveAttachmentContext,
) -> Result<EffectiveContextProjection, StoreError> {
    let context = &locked.effective_context;
    let published_head_sha = sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
        locked.lab_id,
        &context.repo_id,
        &context.branch_name
    )
    .fetch_optional(&mut **tx)
    .await?;

    Ok(EffectiveContextProjection {
        surface: AttachmentRuntimeSurface {
            target_kind: "managed_worktree",
            binding_kind: String::new(),
            authoring_context_id: context.id,
            branch_name: Some(context.branch_name.clone()),
            materialization_binding_id: None,
            host_compute_endpoint_id: None,
            connection_generation: None,
            worktree_path: None,
            workspace_sync_root: None,
        },
        binding_is_in_current_policy: true,
        head_sha: None,
        is_dirty: false,
        published_head_sha,
    })
}

async fn read_locked_context_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: &LockedEffectiveAttachmentContext,
    materialization_selection: MaterializationSelection,
) -> Result<Option<EffectiveContextProjection>, StoreError> {
    let exact_binding_id = match materialization_selection {
        MaterializationSelection::ActivePreferred
        | MaterializationSelection::AvailabilityPreferred
        | MaterializationSelection::DurablePreferred => None,
        MaterializationSelection::LiveObservation(binding_id)
        | MaterializationSelection::Exact(binding_id) => Some(binding_id),
    };
    let read_current_authoring_policy = matches!(
        materialization_selection,
        MaterializationSelection::ActivePreferred | MaterializationSelection::AvailabilityPreferred
    );
    let authoring_scope = if read_current_authoring_policy {
        Some(
            crate::store::session_authoring_placement::read_authoring_placement_scope_tx(
                tx,
                locked.lab_id,
                locked.attachment.session_id,
                locked.actor_user_id,
            )
            .await?,
        )
    } else {
        None
    };
    let eligible_endpoint_ids = if let Some(scope) = authoring_scope {
        crate::store::session_authoring_placement::eligible_authoring_endpoint_mounts_tx(
            tx,
            locked.lab_id,
            locked.actor_user_id,
            &[locked.attachment.workspace_id],
            scope,
        )
        .await?
        .into_iter()
        .map(|endpoint| endpoint.compute_endpoint_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let context = &locked.effective_context;
    let published_head_sha = sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
        locked.lab_id,
        &context.repo_id,
        &context.branch_name
    )
    .fetch_optional(&mut **tx)
    .await?;
    let candidates = sqlx::query_as!(
        MaterializationProjectionRow,
        r#"
        SELECT observation.observed_head_sha,
               COALESCE(observation.observed_is_dirty, false) AS "observed_is_dirty!",
               binding.id AS materialization_binding_id,
               binding.binding_kind,
               binding.compute_endpoint_id AS host_compute_endpoint_id,
               CASE WHEN endpoint.kind = 'daemon'
                          AND endpoint.status = 'connected'
                          AND endpoint.connection_lease_expires_at > now()
                          AND endpoint.revoked_at IS NULL
                          AND endpoint.connection_owner_id IS NOT NULL
                    THEN endpoint.connection_generation END
                    AS live_endpoint_connection_generation,
               CASE WHEN endpoint.kind = 'daemon'
                          AND endpoint.status = 'connected'
                          AND endpoint.connection_lease_expires_at > now()
                          AND endpoint.revoked_at IS NULL
                          AND observation.connection_generation
                              = endpoint.connection_generation
                          AND observation.last_seen_at IS NOT NULL
                    THEN endpoint.connection_generation END AS connection_generation,
               ($7::uuid IS NULL OR compute_pool.id = $7) AS "policy_eligible!",
               binding.materialized_path,
               CASE WHEN binding.binding_kind = 'repository_root'
                    THEN mount.local_path END AS workspace_sync_root
        FROM context_materialization_bindings binding
        JOIN compute_endpoints endpoint ON endpoint.id = binding.compute_endpoint_id
        JOIN compute_pools compute_pool
          ON compute_pool.id = endpoint.compute_pool_id
         AND compute_pool.lab_id = $4
         AND (compute_pool.scope = 'lab' OR
              (compute_pool.scope = 'personal'
               AND compute_pool.owner_user_id = $5))
        LEFT JOIN context_materialization_observations observation
          ON observation.materialization_binding_id = binding.id
         AND observation.authoring_context_id = binding.authoring_context_id
        LEFT JOIN compute_endpoint_repository_mounts mount
          ON mount.workspace_id = binding.workspace_id
         AND mount.compute_endpoint_id = binding.compute_endpoint_id
        WHERE binding.authoring_context_id = $1 AND binding.workspace_id = $2
          AND endpoint.kind = 'daemon'
          AND binding.binding_state = 'active' AND binding.released_at IS NULL
          AND ($3::uuid IS NULL OR binding.id = $3)
        ORDER BY (binding.compute_endpoint_id = $6) DESC NULLS LAST,
                 (endpoint.kind = 'daemon'
                  AND endpoint.status = 'connected'
                  AND endpoint.connection_lease_expires_at > now()
                  AND endpoint.revoked_at IS NULL) DESC,
                 binding.bound_at ASC,
                 binding.id ASC
        "#,
        context.id,
        locked.attachment.workspace_id,
        exact_binding_id,
        locked.lab_id,
        locked.actor_user_id,
        locked.preferred_compute_endpoint_id,
        authoring_scope.and_then(|scope| scope.selected_compute_pool_id),
    )
    .fetch_all(&mut **tx)
    .await?;

    if exact_binding_id.is_some() && candidates.is_empty() {
        return Ok(None);
    }
    let row = select_materialization_projection(
        &candidates,
        locked.preferred_compute_endpoint_id,
        materialization_selection,
        &eligible_endpoint_ids,
    );
    let binding_kind = row.map(|row| row.binding_kind.clone()).unwrap_or_default();
    let target_kind = match binding_kind.as_str() {
        "repository_root" => "repository_root",
        "managed_worktree" => "managed_worktree",
        "" => "managed_worktree",
        other => {
            return Err(StoreError::Validation(format!(
                "materialization binding has unsupported kind '{other}'"
            )))
        }
    };
    let worktree_path = row
        .map(|row| row.materialized_path.clone())
        .filter(|path| !path.trim().is_empty())
        .or_else(|| row.and_then(|row| row.workspace_sync_root.clone()));
    let connection_generation = match materialization_selection {
        // The narrow durable-preferred resolver exists so a claim-fenced live
        // status probe can refresh a stale observation after reconnect. It
        // therefore pins the endpoint's current live generation; ordinary
        // active and exact routes continue to require an observation from that
        // exact generation.
        MaterializationSelection::DurablePreferred => {
            row.and_then(|row| row.live_endpoint_connection_generation)
        }
        MaterializationSelection::LiveObservation(_) => {
            row.and_then(|row| row.live_endpoint_connection_generation)
        }
        MaterializationSelection::AvailabilityPreferred => row
            .filter(|row| {
                row.policy_eligible && eligible_endpoint_ids.contains(&row.host_compute_endpoint_id)
            })
            .and_then(|row| row.connection_generation),
        MaterializationSelection::ActivePreferred | MaterializationSelection::Exact(_) => {
            row.and_then(|row| row.connection_generation)
        }
    };

    Ok(Some(EffectiveContextProjection {
        surface: AttachmentRuntimeSurface {
            target_kind,
            binding_kind,
            authoring_context_id: context.id,
            branch_name: Some(context.branch_name.clone()),
            materialization_binding_id: row.map(|row| row.materialization_binding_id),
            host_compute_endpoint_id: row.map(|row| row.host_compute_endpoint_id),
            connection_generation,
            worktree_path,
            workspace_sync_root: row.and_then(|row| row.workspace_sync_root.clone()),
        },
        binding_is_in_current_policy: projection_binding_is_in_current_policy(
            row,
            &candidates,
            read_current_authoring_policy,
        ),
        head_sha: row.and_then(|row| row.observed_head_sha.clone()),
        is_dirty: row.is_some_and(|row| row.observed_is_dirty),
        published_head_sha,
    }))
}

fn projection_binding_is_in_current_policy(
    selected: Option<&MaterializationProjectionRow>,
    candidates: &[MaterializationProjectionRow],
    read_current_authoring_policy: bool,
) -> bool {
    if !read_current_authoring_policy {
        return true;
    }
    selected.map(|row| row.policy_eligible).unwrap_or_else(|| {
        candidates.is_empty() || candidates.iter().any(|candidate| candidate.policy_eligible)
    })
}

fn select_materialization_projection<'a>(
    candidates: &'a [MaterializationProjectionRow],
    preferred_compute_endpoint_id: Option<Uuid>,
    materialization_selection: MaterializationSelection,
    eligible_endpoint_ids: &[Uuid],
) -> Option<&'a MaterializationProjectionRow> {
    match materialization_selection {
        MaterializationSelection::LiveObservation(_) | MaterializationSelection::Exact(_) => {
            candidates.first()
        }
        MaterializationSelection::DurablePreferred => {
            preferred_compute_endpoint_id.and_then(|endpoint_id| {
                candidates
                    .iter()
                    .find(|candidate| candidate.host_compute_endpoint_id == endpoint_id)
            })
        }
        MaterializationSelection::AvailabilityPreferred => {
            let live_eligible = |candidate: &&MaterializationProjectionRow| {
                candidate.connection_generation.is_some()
                    && eligible_endpoint_ids.contains(&candidate.host_compute_endpoint_id)
            };
            let presentation_eligible = |candidate: &&MaterializationProjectionRow| {
                candidate.policy_eligible
                    && (candidate.connection_generation.is_none()
                        || eligible_endpoint_ids.contains(&candidate.host_compute_endpoint_id))
            };
            match preferred_compute_endpoint_id {
                Some(endpoint_id) => candidates
                    .iter()
                    .find(|candidate| candidate.host_compute_endpoint_id == endpoint_id),
                None => candidates
                    .iter()
                    .find(live_eligible)
                    .or_else(|| candidates.iter().find(presentation_eligible)),
            }
        }
        MaterializationSelection::ActivePreferred => {
            let eligible = |candidate: &&MaterializationProjectionRow| {
                candidate.connection_generation.is_some()
                    && eligible_endpoint_ids.contains(&candidate.host_compute_endpoint_id)
            };
            let eligible_binding = || candidates.iter().find(eligible);
            let Some(preferred_endpoint_id) = preferred_compute_endpoint_id else {
                return eligible_binding();
            };
            candidates
                .iter()
                .find(|candidate| candidate.host_compute_endpoint_id == preferred_endpoint_id)
                .filter(eligible)
        }
    }
}

#[cfg(test)]
mod materialization_selection_tests {
    use super::*;

    fn candidate(
        binding_id: Uuid,
        endpoint_id: Uuid,
        head: &str,
        dirty: bool,
        live_generation: Option<i64>,
    ) -> MaterializationProjectionRow {
        MaterializationProjectionRow {
            observed_head_sha: Some(head.to_string()),
            observed_is_dirty: dirty,
            materialization_binding_id: binding_id,
            binding_kind: "managed_worktree".to_string(),
            host_compute_endpoint_id: endpoint_id,
            live_endpoint_connection_generation: live_generation,
            connection_generation: live_generation,
            policy_eligible: true,
            materialized_path: format!("/tmp/{binding_id}"),
            workspace_sync_root: None,
        }
    }

    #[test]
    fn active_policy_does_not_route_around_a_dirty_preference() {
        let preferred_endpoint = Uuid::new_v4();
        let fallback_endpoint = Uuid::new_v4();
        let preferred = candidate(Uuid::new_v4(), preferred_endpoint, "published", true, None);
        let fallback = candidate(
            Uuid::new_v4(),
            fallback_endpoint,
            "published",
            false,
            Some(1),
        );
        let candidates = vec![preferred, fallback];
        assert!(select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::ActivePreferred,
            &[fallback_endpoint],
        )
        .is_none());
    }

    #[test]
    fn availability_retains_but_does_not_route_a_live_preference_outside_current_pool() {
        let preferred_endpoint = Uuid::new_v4();
        let fallback_endpoint = Uuid::new_v4();
        let mut preferred = candidate(
            Uuid::new_v4(),
            preferred_endpoint,
            "published",
            false,
            Some(1),
        );
        preferred.policy_eligible = false;
        let fallback = candidate(
            Uuid::new_v4(),
            fallback_endpoint,
            "published",
            false,
            Some(1),
        );
        let candidates = vec![preferred, fallback];

        let retained = select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::AvailabilityPreferred,
            &[fallback_endpoint],
        )
        .expect("durable preferred binding remains visible for presentation");
        assert_eq!(retained.host_compute_endpoint_id, preferred_endpoint);
        assert!(!retained.policy_eligible);

        assert!(select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::ActivePreferred,
            &[fallback_endpoint],
        )
        .is_none());
    }

    #[test]
    fn availability_does_not_fall_back_to_an_out_of_policy_candidate() {
        let endpoint_id = Uuid::new_v4();
        let mut out_of_policy = candidate(Uuid::new_v4(), endpoint_id, "published", false, Some(1));
        out_of_policy.policy_eligible = false;
        let candidates = [out_of_policy];
        assert!(select_materialization_projection(
            &candidates,
            None,
            MaterializationSelection::AvailabilityPreferred,
            &[],
        )
        .is_none());
        assert!(!projection_binding_is_in_current_policy(
            None,
            &candidates,
            true,
        ));
    }

    #[test]
    fn availability_retains_an_offline_binding_inside_the_current_policy() {
        let endpoint_id = Uuid::new_v4();
        let offline = candidate(Uuid::new_v4(), endpoint_id, "published", false, None);
        let candidates = [offline];
        let selected = select_materialization_projection(
            &candidates,
            Some(endpoint_id),
            MaterializationSelection::AvailabilityPreferred,
            &[],
        )
        .expect("offline in-policy preference remains visible");
        assert_eq!(selected.host_compute_endpoint_id, endpoint_id);
        assert_eq!(selected.connection_generation, None);
    }

    #[test]
    fn durable_preferred_inspection_still_exposes_dirty_out_of_scope_work() {
        let preferred_endpoint = Uuid::new_v4();
        let candidates = vec![candidate(
            Uuid::new_v4(),
            preferred_endpoint,
            "published",
            true,
            None,
        )];
        let selected = select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::DurablePreferred,
            &[],
        )
        .expect("durable preferred binding");
        assert_eq!(selected.host_compute_endpoint_id, preferred_endpoint);
        assert!(selected.observed_is_dirty);
    }

    #[test]
    fn unpublished_preference_does_not_route_to_an_eligible_alternate() {
        let preferred_endpoint = Uuid::new_v4();
        let fallback_endpoint = Uuid::new_v4();
        let preferred = candidate(
            Uuid::new_v4(),
            preferred_endpoint,
            "local-only",
            false,
            None,
        );
        let fallback = candidate(
            Uuid::new_v4(),
            fallback_endpoint,
            "published",
            false,
            Some(1),
        );
        let candidates = vec![preferred, fallback];
        assert!(select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::ActivePreferred,
            &[fallback_endpoint],
        )
        .is_none());
    }

    #[test]
    fn exact_published_preference_requires_fenced_placement_before_an_alternate() {
        let preferred_endpoint = Uuid::new_v4();
        let fallback_endpoint = Uuid::new_v4();
        let candidates = vec![
            candidate(Uuid::new_v4(), preferred_endpoint, "published", false, None),
            candidate(
                Uuid::new_v4(),
                fallback_endpoint,
                "published",
                false,
                Some(1),
            ),
        ];
        assert!(select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::ActivePreferred,
            &[fallback_endpoint],
        )
        .is_none());
    }

    #[test]
    fn headless_preference_cannot_reuse_an_eligible_alternate() {
        let preferred_endpoint = Uuid::new_v4();
        let fallback_endpoint = Uuid::new_v4();
        let mut preferred = candidate(Uuid::new_v4(), preferred_endpoint, "ignored", false, None);
        preferred.observed_head_sha = None;
        let fallback = candidate(
            Uuid::new_v4(),
            fallback_endpoint,
            "published",
            false,
            Some(1),
        );
        let candidates = vec![preferred, fallback];

        assert!(select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::ActivePreferred,
            &[fallback_endpoint],
        )
        .is_none());
    }

    #[test]
    fn missing_preferred_binding_does_not_substitute_an_alternate() {
        let preferred_endpoint = Uuid::new_v4();
        let fallback_endpoint = Uuid::new_v4();
        let candidates = vec![candidate(
            Uuid::new_v4(),
            fallback_endpoint,
            "published",
            false,
            Some(1),
        )];
        assert!(select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::ActivePreferred,
            &[fallback_endpoint],
        )
        .is_none());
    }

    #[test]
    fn in_scope_live_preference_wins_over_other_eligible_bindings() {
        let preferred_endpoint = Uuid::new_v4();
        let fallback_endpoint = Uuid::new_v4();
        let preferred = candidate(
            Uuid::new_v4(),
            preferred_endpoint,
            "published",
            false,
            Some(2),
        );
        let fallback = candidate(
            Uuid::new_v4(),
            fallback_endpoint,
            "published",
            false,
            Some(1),
        );
        let candidates = vec![preferred, fallback];
        let selected = select_materialization_projection(
            &candidates,
            Some(preferred_endpoint),
            MaterializationSelection::ActivePreferred,
            &[preferred_endpoint, fallback_endpoint],
        )
        .expect("preferred binding");
        assert_eq!(selected.host_compute_endpoint_id, preferred_endpoint);
        assert_eq!(selected.connection_generation, Some(2));
    }
}

pub use super::selection::{
    resolve_attachment_availability_selection_tx, resolve_attachment_selection,
    resolve_attachment_selection_tx, select_attachment_authoring_context,
};
