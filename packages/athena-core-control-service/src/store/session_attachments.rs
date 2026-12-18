//! Canonical session-attachment storage. Every attachment resolves through
//! the acting user's selected authoring context and exact materialization
//! binding.

use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

const UNIQUE_SESSION_USER_AUTHORING_CONTEXT_CONSTRAINT: &str =
    "uq_session_attachments_session_user_authoring_context";

fn map_attachment_selected_context_write_error(error: sqlx::Error) -> StoreError {
    let duplicate_context = error.as_database_error().is_some_and(|database| {
        database.is_unique_violation()
            && database.constraint() == Some(UNIQUE_SESSION_USER_AUTHORING_CONTEXT_CONSTRAINT)
    });
    if duplicate_context {
        StoreError::Conflict(
            "session already has an attachment for this repository branch".to_string(),
        )
    } else {
        StoreError::Database(error)
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct SessionAttachmentRow {
    pub id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub workspace_id: Uuid,
    pub position: i32,
    pub seed_branch_name: Option<String>,
    pub seed_commit_sha: Option<String>,
    pub selected_authoring_context_id: Uuid,
    pub preferred_compute_endpoint_id: Option<Uuid>,
    pub version: i32,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

pub async fn get_session_attachment(
    pool: &PgPool,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Option<SessionAttachmentRow>, StoreError> {
    let mut connection = pool.acquire().await?;
    get_session_attachment_on(&mut connection, attachment_id, user_id).await
}

async fn get_session_attachment_on(
    connection: &mut PgConnection,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Option<SessionAttachmentRow>, StoreError> {
    Ok(sqlx::query_as!(
        SessionAttachmentRow,
        "SELECT id, session_id, user_id, workspace_id, position, seed_branch_name, \
                seed_commit_sha, selected_authoring_context_id, \
                preferred_compute_endpoint_id, version, created_at, updated_at \
         FROM session_attachments WHERE id = $1 AND user_id = $2",
        attachment_id,
        user_id,
    )
    .fetch_optional(connection)
    .await?)
}

pub async fn get_session_attachment_for_session(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Option<SessionAttachmentRow>, StoreError> {
    Ok(sqlx::query_as!(
        SessionAttachmentRow,
        "SELECT id, session_id, user_id, workspace_id, position, seed_branch_name, \
                seed_commit_sha, selected_authoring_context_id, \
                preferred_compute_endpoint_id, version, created_at, updated_at \
         FROM session_attachments \
         WHERE id = $1 AND session_id = $2 AND user_id = $3",
        attachment_id,
        session_id,
        user_id,
    )
    .fetch_optional(pool)
    .await?)
}

pub async fn list_session_attachments(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<Vec<SessionAttachmentRow>, StoreError> {
    let mut connection = pool.acquire().await?;
    list_session_attachments_on(&mut connection, session_id, user_id).await
}

pub(crate) async fn list_session_attachments_on(
    connection: &mut PgConnection,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<Vec<SessionAttachmentRow>, StoreError> {
    Ok(sqlx::query_as!(
        SessionAttachmentRow,
        "SELECT id, session_id, user_id, workspace_id, position, seed_branch_name, \
                seed_commit_sha, selected_authoring_context_id, \
                preferred_compute_endpoint_id, version, created_at, updated_at \
         FROM session_attachments WHERE session_id = $1 AND user_id = $2 \
         ORDER BY position ASC, created_at ASC",
        session_id,
        user_id,
    )
    .fetch_all(connection)
    .await?)
}

/// Pin the selected context set before projecting attachments individually.
/// Session and attachment locks freeze membership/selection; shared contexts
/// then follow canonical identity order, never the user's display order.
/// Authorization remains the responsibility of the enclosing operation.
pub async fn lock_session_attachment_contexts_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Uuid,
    attachment_ids: Option<&[Uuid]>,
) -> Result<Vec<SessionAttachmentRow>, StoreError> {
    sqlx::query!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR SHARE",
        session_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let mut attachments = sqlx::query_as!(
        SessionAttachmentRow,
        "SELECT id, session_id, user_id, workspace_id, position, seed_branch_name, \
                seed_commit_sha, selected_authoring_context_id, \
                preferred_compute_endpoint_id, version, created_at, updated_at \
         FROM session_attachments WHERE session_id = $1 AND user_id = $2 \
           AND ($3::uuid[] IS NULL OR id = ANY($3)) \
         ORDER BY id FOR SHARE",
        session_id,
        user_id,
        attachment_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    let workspace_ids = attachments
        .iter()
        .map(|row| row.workspace_id)
        .collect::<Vec<_>>();
    // Workspace topology writes precede context upserts. Keep this order for
    // snapshots too, including the workspace metadata projected by the UI.
    sqlx::query!(
        "SELECT id FROM workspaces WHERE id = ANY($1) ORDER BY id FOR SHARE",
        &workspace_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    let context_ids = attachments
        .iter()
        .map(|row| row.selected_authoring_context_id)
        .collect::<Vec<_>>();
    lock_authoring_contexts_tx(tx, &context_ids).await?;
    attachments.sort_by_key(|row| (row.position, row.created_at));
    Ok(attachments)
}

pub(crate) async fn lock_authoring_contexts_tx(
    tx: &mut Transaction<'_, Postgres>,
    context_ids: &[Uuid],
) -> Result<(), StoreError> {
    sqlx::query!(
        "SELECT id FROM authoring_contexts WHERE id = ANY($1) \
         ORDER BY workspace_id, branch_name COLLATE \"C\" FOR SHARE",
        context_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(())
}

/// The one public discovery source shape available to a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CanonicalSessionSource {
    Attachment {
        workspace_id: Uuid,
        attachment_id: Uuid,
    },
}

impl CanonicalSessionSource {
    pub fn attachment_id(self) -> Uuid {
        match self {
            Self::Attachment { attachment_id, .. } => attachment_id,
        }
    }
}

/// Resolve a public source id through the session's canonical surface model.
pub async fn resolve_canonical_session_source(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
    source_id: &str,
) -> Result<CanonicalSessionSource, StoreError> {
    let source_id = source_id.trim();
    let attachment_id = source_id
        .strip_prefix("attachment:")
        .and_then(|value| Uuid::parse_str(value).ok())
        .ok_or_else(|| {
            StoreError::Validation("source_id must be attachment:<attachment_id>".to_string())
        })?;
    let row = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid),
        "SELECT attachment.id, attachment.workspace_id \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN workspaces workspace ON workspace.id = attachment.workspace_id \
          AND workspace.lab_id = session.lab_id \
         WHERE attachment.id = $1 AND attachment.session_id = $2 \
           AND attachment.user_id = $3 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        attachment_id,
        session_id,
        user_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Attachment source",
        id: attachment_id,
    })?;
    Ok(CanonicalSessionSource::Attachment {
        attachment_id: row.0,
        workspace_id: row.1,
    })
}

/// Durable root-attachment facts needed to admit an attachment-launched run.
/// Keeping this join in the store makes root source identity, lab scope, and
/// the caller's selection fence one indivisible lookup.
#[derive(Debug, Clone)]
pub struct AttachmentRunSourceRow {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub workspace_id: Uuid,
    pub authoring_context_id: Uuid,
    pub selection_version: i32,
    pub state: String,
    pub repo_url: String,
    pub branch_name: Option<String>,
    pub head_sha: Option<String>,
    pub published_head_sha: Option<String>,
    pub is_dirty: bool,
    pub has_live_host: bool,
    pub materialization_binding_id: Option<Uuid>,
    pub host_compute_endpoint_id: Option<Uuid>,
    pub availability: surface_availability::SurfaceAvailabilityDecision,
}

pub async fn resolve_attachment_run_source(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Option<AttachmentRunSourceRow>, StoreError> {
    resolve_attachment_run_source_inner(pool, lab_id, user_id, attachment_id, None, None).await
}

/// Resolve the exact logical attachment context captured by a claimed
/// prepare operation. This does not follow a later branch selection; the
/// context still has to satisfy the attachment's lab/workspace/session
/// geometry.
pub async fn resolve_attachment_run_source_for_context(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<Option<AttachmentRunSourceRow>, StoreError> {
    resolve_attachment_run_source_inner(
        pool,
        lab_id,
        user_id,
        attachment_id,
        Some(authoring_context_id),
        None,
    )
    .await
}

pub async fn resolve_attachment_run_source_for_route(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    route: &athena_core_control::SessionAttachmentRoute,
) -> Result<Option<AttachmentRunSourceRow>, StoreError> {
    resolve_attachment_run_source_inner(
        pool,
        lab_id,
        user_id,
        route.attachment_id,
        Some(route.authoring_context_id),
        Some(route),
    )
    .await
}

async fn resolve_attachment_run_source_inner(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Option<Uuid>,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
) -> Result<Option<AttachmentRunSourceRow>, StoreError> {
    // Resolve selection, provenance, publication, and placement under one
    // short transaction. Run eligibility must never combine one selected
    // context with another context's head or binding.
    let mut tx = pool.begin().await?;
    let locked = match authoring_context_id {
        Some(authoring_context_id) => {
            effective_context::lock_pinned_attachment_context_tx(
                &mut tx,
                attachment_id,
                user_id,
                authoring_context_id,
            )
            .await?
        }
        None => {
            effective_context::lock_effective_attachment_context_tx(&mut tx, attachment_id, user_id)
                .await?
        }
    };
    let Some(locked) = locked else {
        return Ok(None);
    };
    if locked.lab_id != lab_id || locked.actor_user_id != user_id {
        return Ok(None);
    }
    if let Some(route) = pinned_route {
        if locked.selection_version != route.selection_version {
            return Err(StoreError::Conflict(
                "The model-step attachment selection changed before execution".to_string(),
            ));
        }
    }
    let context = &locked.effective_context;
    let projection = match pinned_route {
        Some(route) => match route.materialization_binding_id {
            Some(binding_id) => {
                let projection = effective_context::read_locked_pinned_context_projection_tx(
                    &mut tx, &locked, binding_id,
                )
                .await?
                .ok_or_else(|| {
                    StoreError::Conflict(
                        "The model-step attachment binding is no longer available".to_string(),
                    )
                })?;
                let surface = &projection.surface;
                if surface.materialization_binding_id != Some(binding_id)
                    || surface.host_compute_endpoint_id != route.compute_endpoint_id
                    || surface.connection_generation != route.connection_generation
                    || route.target_kind.as_deref() != Some(surface.target_kind)
                    || surface.worktree_path != route.worktree_path
                {
                    return Err(StoreError::Conflict(
                        "The model-step attachment binding changed before execution".to_string(),
                    ));
                }
                projection
            }
            None => {
                if route.compute_endpoint_id.is_some()
                    || route.connection_generation.is_some()
                    || route.target_kind.is_some()
                    || route.worktree_path.is_some()
                {
                    return Err(StoreError::Conflict(
                        "The model-step attachment route has inconsistent hostless geometry"
                            .to_string(),
                    ));
                }
                effective_context::read_locked_hostless_context_projection_tx(&mut tx, &locked)
                    .await?
            }
        },
        None => effective_context::read_locked_availability_context_projection_tx(&mut tx, &locked)
            .await?
            .ok_or_else(|| {
                StoreError::Conflict(
                    "Session attachment effective authoring surface is unavailable".to_string(),
                )
            })?,
    };
    if let Some(route) = pinned_route {
        if context.repo_id != route.repo_id
            || context.branch_name != route.branch_name
            || projection.published_head_sha != route.published_head_sha
        {
            return Err(StoreError::Conflict(
                "The model-step attachment source changed before execution".to_string(),
            ));
        }
    }
    let repo_url = sqlx::query_scalar!(
        "SELECT COALESCE(context.repo_url, workspace.repo_url, context.repo_id) AS \"repo_url!\" \
         FROM authoring_contexts context \
         JOIN workspaces workspace \
           ON workspace.id = context.workspace_id AND workspace.lab_id = context.lab_id \
         WHERE context.id = $1",
        context.id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| {
        StoreError::Validation(
            "Session attachment authoring context has invalid workspace geometry".to_string(),
        )
    })?;
    let preparation_failure = projection::current_preparation_failure_tx(
        &mut tx,
        locked.attachment.id,
        locked.attachment.user_id,
        locked.selection_version,
    )
    .await?;
    let availability = projection::availability_decision_from_rows(
        &locked.attachment,
        Some(&projection),
        &locked.default_branch,
        preparation_failure.is_some(),
    )?;
    let branch_name = projection.surface.branch_name.clone();
    let has_live_host = if !projection.binding_is_in_current_policy {
        false
    } else {
        match projection.surface.host_compute_endpoint_id {
            Some(compute_endpoint_id) => {
                sqlx::query_scalar!(
                    "SELECT EXISTS(SELECT 1 FROM compute_endpoints \
             WHERE id = $1 AND kind = 'daemon' AND status = 'connected' \
               AND connection_lease_expires_at > now() AND revoked_at IS NULL) AS \"connected!\"",
                    compute_endpoint_id,
                )
                .fetch_one(&mut *tx)
                .await?
            }
            None => false,
        }
    };
    let has_live_observation = projection.surface.connection_generation.is_some();
    let row = AttachmentRunSourceRow {
        attachment_id: locked.attachment.id,
        session_id: locked.attachment.session_id,
        workspace_id: locked.attachment.workspace_id,
        authoring_context_id: context.id,
        selection_version: locked.selection_version,
        state: availability.lifecycle.as_str().to_string(),
        repo_url,
        branch_name,
        head_sha: has_live_observation
            .then_some(projection.head_sha)
            .flatten(),
        published_head_sha: projection.published_head_sha,
        is_dirty: has_live_observation && projection.is_dirty,
        has_live_host,
        materialization_binding_id: projection.surface.materialization_binding_id,
        host_compute_endpoint_id: projection.surface.host_compute_endpoint_id,
        availability,
    };
    tx.commit().await?;
    Ok(Some(row))
}

/// Passive discovery facts for one attachment in an active session.
///
/// The collection loader below returns the explicitly requested attachment
/// subset in one statement so browser reads cannot turn attachment count into
/// serial store round-trips.
#[derive(Debug, Clone)]
pub struct SessionAttachmentDiscoveryProjectionRow {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub workspace_id: Uuid,
    pub seed_branch_name: Option<String>,
    pub state: String,
    pub workspace_name: String,
    pub workspace_repo_url: Option<String>,
    pub effective_authoring_context_id: Uuid,
    pub branch_name: Option<String>,
    pub head_sha: Option<String>,
    pub published_head_sha: Option<String>,
    pub is_dirty: bool,
    pub materialization_binding_id: Option<Uuid>,
    pub host_compute_endpoint_id: Option<Uuid>,
    pub binding_is_in_current_policy: bool,
    pub has_live_host: bool,
    pub live_payload: Option<serde_json::Value>,
    pub live_refresh_due: bool,
    pub published_snapshot_payload: Option<serde_json::Value>,
    pub published_snapshot_sha: Option<String>,
}

impl SessionAttachmentDiscoveryProjectionRow {
    /// Published discovery is the effective view when live discovery is absent
    /// or its host is unavailable. Both passive reads and message admission use
    /// this policy; neither starts discovery as a side effect.
    pub fn uses_published_snapshot(&self, has_live_snapshot: bool) -> bool {
        (!has_live_snapshot || self.state == "host_unavailable")
            && self.published_snapshot_payload.is_some()
    }

    pub(super) fn effective_discovery_payload(&self) -> Option<&serde_json::Value> {
        let live = self
            .materialization_binding_id
            .zip(self.host_compute_endpoint_id)
            .and(self.live_payload.as_ref());
        if self.uses_published_snapshot(live.is_some()) {
            self.published_snapshot_payload.as_ref()
        } else {
            live
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct SessionAttachmentDiscoveryDbRow {
    attachment_id: Uuid,
    session_id: Uuid,
    workspace_id: Uuid,
    seed_branch_name: Option<String>,
    state: String,
    workspace_name: String,
    workspace_repo_url: Option<String>,
    effective_authoring_context_id: Uuid,
    branch_name: Option<String>,
    head_sha: Option<String>,
    published_head_sha: Option<String>,
    is_dirty: bool,
    materialization_binding_id: Option<Uuid>,
    host_compute_endpoint_id: Option<Uuid>,
    has_live_host: bool,
    live_payload: Option<serde_json::Value>,
    live_refresh_due: bool,
    published_snapshot_payload: Option<serde_json::Value>,
    published_snapshot_sha: Option<String>,
}

impl SessionAttachmentDiscoveryDbRow {
    fn into_policy_projection(
        mut self,
        binding_is_in_current_policy: bool,
    ) -> SessionAttachmentDiscoveryProjectionRow {
        if !binding_is_in_current_policy {
            self.state = "pending_initialization".to_string();
            self.has_live_host = false;
            self.live_payload = None;
            self.live_refresh_due = false;
        }
        if !self.has_live_host {
            self.head_sha = None;
            self.is_dirty = false;
        }
        SessionAttachmentDiscoveryProjectionRow {
            attachment_id: self.attachment_id,
            session_id: self.session_id,
            workspace_id: self.workspace_id,
            seed_branch_name: self.seed_branch_name,
            state: self.state,
            workspace_name: self.workspace_name,
            workspace_repo_url: self.workspace_repo_url,
            effective_authoring_context_id: self.effective_authoring_context_id,
            branch_name: self.branch_name,
            head_sha: self.head_sha,
            published_head_sha: self.published_head_sha,
            is_dirty: self.is_dirty,
            materialization_binding_id: self.materialization_binding_id,
            host_compute_endpoint_id: self.host_compute_endpoint_id,
            binding_is_in_current_policy,
            has_live_host: self.has_live_host,
            live_payload: self.live_payload,
            live_refresh_due: self.live_refresh_due,
            published_snapshot_payload: self.published_snapshot_payload,
            published_snapshot_sha: self.published_snapshot_sha,
        }
    }
}

#[cfg(test)]
mod discovery_policy_projection_tests {
    use super::*;

    #[test]
    fn out_of_policy_binding_is_retained_but_cannot_project_live_authority() {
        let binding_id = Uuid::new_v4();
        let host_id = Uuid::new_v4();
        let row = SessionAttachmentDiscoveryDbRow {
            attachment_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            seed_branch_name: Some("main".to_string()),
            state: "dirty".to_string(),
            workspace_name: "workspace".to_string(),
            workspace_repo_url: Some("https://example.test/repo.git".to_string()),
            effective_authoring_context_id: Uuid::new_v4(),
            branch_name: Some("main".to_string()),
            head_sha: Some("a".repeat(40)),
            published_head_sha: Some("b".repeat(40)),
            is_dirty: true,
            materialization_binding_id: Some(binding_id),
            host_compute_endpoint_id: Some(host_id),
            has_live_host: true,
            live_payload: Some(serde_json::json!({"source": "stale-live"})),
            live_refresh_due: true,
            published_snapshot_payload: None,
            published_snapshot_sha: None,
        }
        .into_policy_projection(false);

        assert_eq!(row.state, "pending_initialization");
        assert!(!row.binding_is_in_current_policy);
        assert!(!row.has_live_host);
        assert_eq!(row.head_sha, None);
        assert!(!row.is_dirty);
        assert_eq!(row.live_payload, None);
        assert!(!row.live_refresh_due);
        assert_eq!(row.materialization_binding_id, Some(binding_id));
        assert_eq!(row.host_compute_endpoint_id, Some(host_id));
    }
}

/// Load one explicit attachment subset after proving active session and lab
/// geometry. Every row resolves through the owner's selected authoring
/// context.
pub async fn list_session_attachment_discovery_projections(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_ids: &[Uuid],
) -> Result<Vec<SessionAttachmentDiscoveryProjectionRow>, StoreError> {
    if attachment_ids.is_empty() {
        return Ok(Vec::new());
    }
    crate::store::read_snapshot::retry_read_snapshot(
        || async {
            let mut tx = pool.begin().await?;
            sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *tx)
                .await?;
            let rows = list_session_attachment_discovery_projections_tx(
                &mut tx,
                lab_id,
                session_id,
                user_id,
                attachment_ids,
            )
            .await?;
            tx.commit().await?;
            Ok(rows)
        },
        StoreError::is_retryable_transaction_failure,
    )
    .await
}

/// Reuse the canonical discovery selection inside an already-authorized mutation.
pub(super) async fn list_session_attachment_discovery_projections_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_ids: &[Uuid],
) -> Result<Vec<SessionAttachmentDiscoveryProjectionRow>, StoreError> {
    if attachment_ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut seen = std::collections::HashSet::with_capacity(attachment_ids.len());
    let unique_attachment_ids = attachment_ids
        .iter()
        .copied()
        .filter(|attachment_id| seen.insert(*attachment_id))
        .collect::<Vec<_>>();

    let locked_attachments =
        lock_session_attachment_contexts_tx(tx, session_id, user_id, Some(&unique_attachment_ids))
            .await?;
    let selected_ids = locked_attachments
        .iter()
        .map(|row| row.id)
        .collect::<std::collections::HashSet<_>>();
    let mut chosen_attachment_ids = Vec::with_capacity(unique_attachment_ids.len());
    let mut chosen_authoring_context_ids = Vec::with_capacity(unique_attachment_ids.len());
    let mut chosen_materialization_binding_ids = Vec::with_capacity(unique_attachment_ids.len());
    let mut chosen_connection_generations = Vec::with_capacity(unique_attachment_ids.len());
    let mut binding_policy_by_attachment =
        std::collections::HashMap::with_capacity(unique_attachment_ids.len());
    for attachment_id in unique_attachment_ids {
        if !selected_ids.contains(&attachment_id) {
            continue;
        }
        let Some(locked) =
            effective_context::lock_effective_attachment_context_tx(tx, attachment_id, user_id)
                .await?
        else {
            continue;
        };
        if locked.lab_id != lab_id || locked.attachment.session_id != session_id {
            continue;
        }
        let Some(projection) =
            effective_context::read_locked_availability_context_projection_tx(tx, &locked).await?
        else {
            continue;
        };
        chosen_attachment_ids.push(attachment_id);
        chosen_authoring_context_ids.push(locked.effective_context.id);
        chosen_materialization_binding_ids.push(projection.surface.materialization_binding_id);
        chosen_connection_generations.push(projection.surface.connection_generation);
        binding_policy_by_attachment.insert(attachment_id, projection.binding_is_in_current_policy);
    }

    let rows = sqlx::query_as!(
        SessionAttachmentDiscoveryDbRow,
        r#"
WITH chosen AS (
    SELECT attachment_id,
           resolved_authoring_context_id,
           resolved_materialization_binding_id,
           resolved_connection_generation,
           ordinality
    FROM unnest(
        $4::uuid[],
        $5::uuid[],
        $6::uuid[],
        $7::bigint[]
    ) WITH ORDINALITY AS chosen(
        attachment_id,
        resolved_authoring_context_id,
        resolved_materialization_binding_id,
        resolved_connection_generation,
        ordinality
    )
),
bound AS (
    SELECT attachment.id AS attachment_id,
           attachment.session_id,
           attachment.workspace_id,
           attachment.seed_branch_name,
           attachment.seed_commit_sha AS initial_seed_commit_sha,
           workspace.name AS workspace_name,
           workspace.repo_url AS workspace_repo_url,
           chosen.resolved_authoring_context_id,
           chosen.resolved_materialization_binding_id,
           chosen.resolved_connection_generation,
           chosen.ordinality
    FROM chosen
    JOIN session_attachments attachment
      ON attachment.id = chosen.attachment_id
     AND attachment.user_id = $3
    JOIN athena_sessions session
      ON session.id = attachment.session_id
     AND session.lab_id = $1
     AND session.archived_at IS NULL AND session.archive_operation_id IS NULL
    JOIN effective_lab_members member
      ON member.lab_id = session.lab_id AND member.user_id = $3
    JOIN workspaces workspace
      ON workspace.id = attachment.workspace_id
     AND workspace.lab_id = session.lab_id
    WHERE attachment.session_id = $2
),
projected AS (
    SELECT bound.*,
           effective.id AS effective_authoring_context_id,
           effective.repo_id AS effective_repo_id,
           effective.branch_name,
           observation.observed_head_sha AS head_sha,
           published.commit_sha AS published_head_sha,
           COALESCE(observation.observed_is_dirty, false) AS is_dirty,
           binding.id AS materialization_binding_id,
           binding.compute_endpoint_id AS host_compute_endpoint_id,
           (
               bound.resolved_connection_generation IS NOT NULL
               AND binding.id IS NOT NULL
           ) AS has_live_host,
           bound.resolved_connection_generation AS connection_generation
    FROM bound
    JOIN authoring_contexts effective
  ON effective.id = bound.resolved_authoring_context_id
 AND effective.workspace_id = bound.workspace_id
 AND effective.lab_id = $1
    LEFT JOIN published_branch_heads published
  ON published.lab_id = $1
 AND published.repo_id = effective.repo_id
 AND published.branch_name = effective.branch_name
    LEFT JOIN context_materialization_bindings binding
      ON binding.id = bound.resolved_materialization_binding_id
     AND binding.authoring_context_id = effective.id
     AND binding.workspace_id = bound.workspace_id
     AND binding.binding_state = 'active'
     AND binding.released_at IS NULL
    LEFT JOIN context_materialization_observations observation
      ON observation.materialization_binding_id = binding.id
     AND observation.authoring_context_id = effective.id
),
with_live AS (
    SELECT projected.*,
           live.payload AS candidate_live_payload,
           live.observed_is_dirty AS live_observed_is_dirty,
           live.updated_at AS live_updated_at,
           (
               projected.has_live_host
               AND live.materialization_binding_id IS NOT NULL
               AND live.observed_head_sha IS NOT DISTINCT FROM projected.head_sha
               AND live.observed_is_dirty = projected.is_dirty
               AND NOT EXISTS (
                   SELECT 1
                   FROM attachment_mutation_checkouts mutation
                   WHERE mutation.materialization_binding_id = projected.materialization_binding_id
                     AND mutation.created_at >= live.updated_at
               )
           ) AS live_is_current
    FROM projected
    LEFT JOIN live_discovery_payloads live
      ON live.materialization_binding_id = projected.materialization_binding_id
     AND live.authoring_context_id = projected.effective_authoring_context_id
     AND live.compute_endpoint_id = projected.host_compute_endpoint_id
     AND live.connection_generation = projected.connection_generation
)
SELECT with_live.attachment_id,
       with_live.session_id,
       with_live.workspace_id,
       with_live.seed_branch_name,
       CASE
           WHEN with_live.materialization_binding_id IS NULL
           THEN 'pending_initialization'
           WHEN NOT COALESCE(with_live.has_live_host, false)
           THEN 'host_unavailable'
           WHEN with_live.is_dirty
           THEN 'dirty'
           WHEN with_live.head_sha IS NOT NULL
                AND with_live.head_sha IS DISTINCT FROM with_live.published_head_sha
           THEN 'unpublished'
           ELSE 'ready'
        END AS "state!",
       with_live.workspace_name,
       with_live.workspace_repo_url,
       with_live.effective_authoring_context_id,
       with_live.branch_name,
       with_live.head_sha,
       with_live.published_head_sha AS "published_head_sha?",
       COALESCE(with_live.is_dirty, false) AS "is_dirty!",
       with_live.materialization_binding_id AS "materialization_binding_id?",
       with_live.host_compute_endpoint_id AS "host_compute_endpoint_id?",
       COALESCE(with_live.has_live_host, false) AS "has_live_host!",
       CASE
           WHEN with_live.live_is_current
           THEN with_live.candidate_live_payload
       END AS live_payload,
       COALESCE(
           with_live.live_is_current
           AND with_live.live_observed_is_dirty
           AND with_live.live_updated_at <=
               now() - ($8::bigint * interval '1 second'),
           false
       ) AS "live_refresh_due!",
       snapshot.discovery_payload AS "published_snapshot_payload?",
       snapshot.commit_sha AS "published_snapshot_sha?"
FROM with_live
LEFT JOIN LATERAL (
    SELECT published_snapshot.discovery_payload,
           published_snapshot.commit_sha
    FROM published_snapshots published_snapshot
    WHERE published_snapshot.lab_id = $1
      AND published_snapshot.repo_id = with_live.effective_repo_id
      AND published_snapshot.commit_sha = COALESCE(
            with_live.published_head_sha,
            with_live.initial_seed_commit_sha
      )
    ORDER BY published_snapshot.created_at DESC,
             published_snapshot.commit_sha DESC
    LIMIT 1
) snapshot ON true
ORDER BY with_live.ordinality
"#,
        lab_id,
        session_id,
        user_id,
        &chosen_attachment_ids,
        &chosen_authoring_context_ids,
        &chosen_materialization_binding_ids as _,
        &chosen_connection_generations as _,
        crate::store::discovery_projection::DISCOVERY_DIRTY_REFRESH_INTERVAL_SECONDS
    )
    .fetch_all(&mut **tx)
    .await?;
    let rows = rows
        .into_iter()
        .map(|row| {
            let binding_is_in_current_policy = binding_policy_by_attachment
                .get(&row.attachment_id)
                .copied()
                .ok_or_else(|| {
                    StoreError::Conflict(
                        "attachment discovery projection lost its authoring-pool policy"
                            .to_string(),
                    )
                })?;
            Ok(row.into_policy_projection(binding_is_in_current_policy))
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok(rows)
}

/// The access target: the attachment joined to its session and workspace,
/// lab-consistency enforced (the Python _access_target_for_attachment rule).
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct SessionAttachmentAccessTarget {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub workspace_id: Uuid,
    pub lab_id: Uuid,
    pub user_id: Uuid,
    pub repo_url: Option<String>,
}

pub async fn resolve_access_target(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Option<SessionAttachmentAccessTarget>, StoreError> {
    resolve_access_target_connection(
        &mut *pool.acquire().await?,
        session_id,
        user_id,
        attachment_id,
    )
    .await
}

pub async fn resolve_access_target_connection(
    connection: &mut sqlx::PgConnection,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Option<SessionAttachmentAccessTarget>, StoreError> {
    Ok(sqlx::query_as!(
        SessionAttachmentAccessTarget,
        "SELECT a.id AS attachment_id, a.session_id, a.workspace_id, \
                s.lab_id, a.user_id, w.repo_url \
         FROM session_attachments a \
         JOIN athena_sessions s ON s.id = a.session_id \
         JOIN effective_lab_members member \
           ON member.lab_id = s.lab_id AND member.user_id = $3 \
         JOIN workspaces w ON w.id = a.workspace_id \
         WHERE a.id = $1 AND a.session_id = $2 AND a.user_id = $3 \
           AND s.lab_id = w.lab_id \
           AND s.archived_at IS NULL AND s.archive_operation_id IS NULL",
        attachment_id,
        session_id,
        user_id
    )
    .fetch_optional(connection)
    .await?)
}

/// Persist a compute endpoint-confirmed commit on the exact binding used for
/// the claimed mutation. Canonical contexts are shared logical identities;
/// their mutable Git observations never move between endpoint bindings.
pub async fn record_local_attachment_head_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: super::session_attachment_mutations::AttachmentMutationClaim,
    materialization_binding_id: Uuid,
    head_sha: &str,
) -> Result<(), StoreError> {
    let head_sha = head_sha.trim();
    if head_sha.is_empty() {
        return Err(StoreError::Validation(
            "attachment head_sha is required".to_string(),
        ));
    }
    let locked =
        super::session_lifecycle::lock_active_session_attachment(tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment mutation claim",
            id: claim.id,
        });
    }
    super::session_attachment_mutations::validate_attachment_authoring_context_id_tx(
        tx,
        locked,
        claim.authoring_context_id,
    )
    .await?;
    live_observation::require_active_claim_tx(tx, claim).await?;
    let updated = sqlx::query!(
        "UPDATE context_materialization_observations observation \
         SET observed_head_sha = $4, observed_is_dirty = false, \
             last_seen_at = now(), updated_at = now() \
         FROM context_materialization_bindings binding \
         WHERE observation.materialization_binding_id = $1 \
           AND observation.authoring_context_id = $2 \
           AND binding.id = observation.materialization_binding_id \
           AND binding.authoring_context_id = observation.authoring_context_id \
           AND binding.workspace_id = $3 \
           AND binding.binding_state = 'active' AND binding.released_at IS NULL",
        materialization_binding_id,
        claim.authoring_context_id,
        locked.workspace_id,
        head_sha
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "claimed attachment binding observation changed before commit".to_string(),
        ));
    }
    Ok(())
}

/// Upsert one binding-local materialization observation. An authoring context
/// may be materialized on multiple endpoints concurrently; only the exact
/// context+endpoint binding is reused. The binding identity is allocated
/// before dispatch, carried by the typed endpoint fence, and inserted
/// unchanged with the observed path.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_materialization_binding_observation_tx(
    tx: &mut Transaction<'_, Postgres>,
    materialization_binding_id: Uuid,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
    compute_endpoint_id: Uuid,
    workspace_id: Uuid,
    binding_kind: &str,
    materialized_path: &str,
    connection_generation: Option<i64>,
    head_sha: &str,
    is_dirty: bool,
) -> Result<Uuid, StoreError> {
    if !matches!(binding_kind, "repository_root" | "managed_worktree") {
        return Err(StoreError::Validation(
            "materialization binding kind must be repository_root or managed_worktree".to_string(),
        ));
    }
    let materialized_path = materialized_path.trim();
    let head_sha = head_sha.trim();
    if materialized_path.is_empty() || head_sha.is_empty() {
        return Err(StoreError::Validation(
            "materialized attachment requires path and head_sha".to_string(),
        ));
    }
    if connection_generation.is_some_and(|generation| generation <= 0) {
        return Err(StoreError::Validation(
            "materialization connection generation must be positive".to_string(),
        ));
    }
    let locked =
        super::session_lifecycle::lock_active_session_attachment(tx, attachment_id).await?;
    if locked.workspace_id != workspace_id || locked.user_id != actor_user_id {
        return Err(StoreError::Conflict(
            "materialized attachment workspace mismatch".to_string(),
        ));
    }
    effective_context::validate_pinned_authoring_context_tx(
        tx,
        attachment_id,
        actor_user_id,
        authoring_context_id,
    )
    .await?;
    let endpoint = athena_core_control_service::query_as_checked!(
        (Option<i64>, String),
        "SELECT endpoint.connection_generation, mount.local_path \
         FROM compute_endpoints endpoint \
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id \
         JOIN athena_sessions session ON session.id = $4 \
         JOIN compute_endpoint_repository_mounts mount \
           ON mount.compute_endpoint_id = endpoint.id AND mount.workspace_id = $2 \
         WHERE endpoint.id = $1 AND session.lab_id = pool.lab_id \
           AND pool.retired_at IS NULL \
           AND (pool.scope = 'lab' OR \
                (pool.scope = 'personal' AND pool.owner_user_id = $3)) \
           AND endpoint.kind = 'daemon' AND endpoint.status = 'connected' \
           AND endpoint.revoked_at IS NULL \
           AND endpoint.connection_lease_expires_at > now() \
         FOR SHARE OF endpoint, pool, mount",
        compute_endpoint_id,
        workspace_id,
        actor_user_id,
        locked.session_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some((current_generation, repository_mount_path)) = endpoint else {
        return Err(StoreError::Conflict(
            "materialization compute_endpoint is not bound to the attachment workspace".to_string(),
        ));
    };
    if connection_generation.is_some() && current_generation != connection_generation {
        return Err(StoreError::Conflict(
            "materialization compute endpoint generation changed".to_string(),
        ));
    }
    if binding_kind == "repository_root" && materialized_path != repository_mount_path {
        return Err(StoreError::Conflict(
            "repository root binding path does not match the endpoint mount".to_string(),
        ));
    }
    let require_exact_binding = |(
        binding_id,
        existing_workspace_id,
        existing_kind,
        existing_path,
    ): (Uuid, Uuid, String, String)| {
        if binding_id != materialization_binding_id
            || existing_workspace_id != workspace_id
            || existing_kind != binding_kind
            || existing_path != materialized_path
        {
            return Err(StoreError::Conflict(
                "existing context endpoint binding has different geometry".to_string(),
            ));
        }
        Ok(binding_id)
    };
    let existing = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, String, String),
        "SELECT id, workspace_id, binding_kind, materialized_path \
         FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
           AND binding_state = 'active' AND released_at IS NULL FOR UPDATE",
        authoring_context_id,
        compute_endpoint_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let binding_id = match existing {
        Some(existing) => require_exact_binding(existing)?,
        None => {
            let inserted = sqlx::query!(
                "INSERT INTO context_materialization_bindings \
                     (id, authoring_context_id, compute_endpoint_id, workspace_id, \
                      binding_kind, binding_state, materialized_path, bound_at) \
                 VALUES ($1, $2, $3, $4, $5, 'active', $6, now()) \
                 ON CONFLICT DO NOTHING",
                materialization_binding_id,
                authoring_context_id,
                compute_endpoint_id,
                workspace_id,
                binding_kind,
                materialized_path
            )
            .execute(&mut **tx)
            .await?;
            if inserted.rows_affected() == 1 {
                materialization_binding_id
            } else {
                let concurrent = athena_core_control_service::query_as_checked!(
                    (Uuid, Uuid, String, String),
                    "SELECT id, workspace_id, binding_kind, materialized_path \
                     FROM context_materialization_bindings \
                     WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
                       AND binding_state = 'active' AND released_at IS NULL FOR UPDATE",
                    authoring_context_id,
                    compute_endpoint_id
                )
                .fetch_optional(&mut **tx)
                .await?
                .ok_or_else(|| {
                    StoreError::Conflict(
                        "materialization binding conflicted with another active path".to_string(),
                    )
                })?;
                require_exact_binding(concurrent)?
            }
        }
    };
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now(), now(), now()) \
         ON CONFLICT (materialization_binding_id) DO UPDATE SET \
           authoring_context_id = EXCLUDED.authoring_context_id, \
           connection_generation = EXCLUDED.connection_generation, \
           observed_head_sha = EXCLUDED.observed_head_sha, \
           observed_is_dirty = EXCLUDED.observed_is_dirty, \
           last_seen_at = EXCLUDED.last_seen_at, updated_at = EXCLUDED.updated_at",
        binding_id,
        authoring_context_id,
        connection_generation,
        head_sha,
        is_dirty
    )
    .execute(&mut **tx)
    .await?;
    Ok(binding_id)
}

pub async fn set_attachment_preferred_compute_endpoint_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
    actor_user_id: Uuid,
    authoring_context_id: Uuid,
    expected_selection_version: i32,
    compute_endpoint_id: Uuid,
) -> Result<(), StoreError> {
    if expected_selection_version < 1 {
        return Err(StoreError::Validation(
            "attachment expected selection version must be at least 1".to_string(),
        ));
    }
    let locked =
        effective_context::lock_effective_attachment_context_tx(tx, attachment_id, actor_user_id)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Session attachment",
                id: attachment_id,
            })?;
    if locked.effective_context.id != authoring_context_id {
        return Err(StoreError::Conflict(
            "attachment selection changed before materialization completed".to_string(),
        ));
    }
    if locked.selection_version != expected_selection_version {
        return Err(StoreError::Conflict(
            "attachment selection changed before materialization completed".to_string(),
        ));
    }
    sqlx::query!(
        "UPDATE session_attachments \
         SET preferred_compute_endpoint_id = $5, version = version + 1, \
             updated_at = now() \
         WHERE id = $1 AND user_id = $2 \
           AND selected_authoring_context_id = $3 AND version = $4 \
           AND preferred_compute_endpoint_id IS DISTINCT FROM $5",
        attachment_id,
        actor_user_id,
        authoring_context_id,
        expected_selection_version,
        compute_endpoint_id
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Window 3: the attachment projection — the 23-field payload the commands
// return and the sessions routes serve.
// ---------------------------------------------------------------------------

mod admission;
mod daemon_recovery;
mod discovery;
pub(crate) mod effective_context;
mod initialization;
pub(crate) mod live_observation;
pub mod placement;
mod projection;
pub mod publication;
pub(crate) mod selection;
pub mod surface_availability;
pub use admission::*;
pub use daemon_recovery::{
    finalize_daemon_recovery_observation, finalize_daemon_recovery_repair,
    prepare_claimed_daemon_recovery, prepare_daemon_recovery_probe,
    resolve_daemon_recovery_candidate, ClaimedDaemonRecovery, DaemonRecoveryCandidate,
    DaemonRecoveryObservation, DaemonRecoveryProbe, FinalizedDaemonRecovery,
};
pub use discovery::*;
pub use effective_context::resolve_authoring_context_binding_surface_tx;
pub use effective_context::{
    effective_authoring_context_id, read_claimed_attachment_source_tx,
    resolve_attachment_availability_selection_tx, resolve_attachment_inspector_surface,
    resolve_attachment_runtime_surface, resolve_attachment_selection,
    resolve_attachment_selection_tx, resolve_authoring_context_binding_surface,
    resolve_authoring_context_durable_preferred_surface, resolve_authoring_context_runtime_surface,
    resolve_authoring_context_runtime_surface_tx, select_attachment_authoring_context,
    AttachmentRuntimeSurface, AttachmentSelectionMutation, AttachmentSelectionProjection,
    ClaimedAttachmentSource, SelectAttachmentAuthoringContext,
};
pub use initialization::{
    abort_attachment_initialization, completed_attachment_initialization_binding,
    finalize_attachment_initialization, load_attachment_initialization_plan,
    prepare_attachment_initialization_tx, AttachmentInitializationObservation,
    AttachmentInitializationPlan,
};
pub use live_observation::{
    persist_claimed_host_unavailable, persist_claimed_materialization_observation,
    ClaimedHostUnavailableSurface, ClaimedLiveObservationSurface, ObservedMaterializationSurface,
    PersistedLiveObservation,
};
pub use placement::*;
pub(crate) use projection::attachment_context_snapshot_tx;
use projection::record_attachment_preparation_outcome_tx;
pub use projection::{
    attachment_availability_decision, attachment_preparation_failure_tx,
    attachment_projection_payload, fail_attachment_preparation_claim, tool_attachment_snapshot,
    AttachmentContextPin,
};
pub use publication::*;

/// Resolve a session visible to one lab member. Creation attribution is not
/// an authorization boundary.
pub async fn visible_session(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    include_archived: bool,
) -> Result<Option<Uuid>, StoreError> {
    Ok(if include_archived {
        sqlx::query_scalar!(
            "SELECT session.id FROM athena_sessions session \
             JOIN effective_lab_members member \
               ON member.lab_id = session.lab_id AND member.user_id = $3 \
             WHERE session.id = $1 AND session.lab_id = $2",
            session_id,
            lab_id,
            user_id
        )
        .fetch_optional(pool)
        .await?
    } else {
        sqlx::query_scalar!(
            "SELECT session.id FROM athena_sessions session \
             JOIN effective_lab_members member \
               ON member.lab_id = session.lab_id AND member.user_id = $3 \
             WHERE session.id = $1 AND session.lab_id = $2 \
               AND session.archived_at IS NULL \
               AND session.archive_operation_id IS NULL",
            session_id,
            lab_id,
            user_id
        )
        .fetch_optional(pool)
        .await?
    })
}

pub async fn retarget_live_materialization_intents_tx(
    tx: &mut Transaction<'_, Postgres>,
    command_id: Uuid,
    compute_endpoint_id: Uuid,
    previous_generation: i64,
    current_generation: i64,
) -> Result<(), StoreError> {
    // Journal recovery advances the same dispatched operation to a replacement
    // connection. Carry its existing checkout fence with the intent atomically;
    // do not acquire a new checkout or retarget unrelated operations.
    sqlx::query!(
        "UPDATE attachment_mutation_checkouts checkout SET connection_generation = $4 \
         FROM session_attachment_mutation_claims claim \
         WHERE checkout.claim_id = claim.id AND claim.status = 'active' \
           AND claim.lease_expires_at > now() \
           AND checkout.compute_endpoint_id = $2 AND checkout.connection_generation = $3 \
           AND (EXISTS (SELECT 1 FROM session_attachment_initialization_intents intent \
                WHERE intent.id = claim.id AND intent.command_id = $1 \
                  AND intent.target_compute_endpoint_id = $2 \
                  AND intent.connection_generation = $3 AND intent.status = 'dispatching') \
             OR EXISTS (SELECT 1 FROM session_attachment_placement_intents intent \
                WHERE intent.attachment_id = claim.attachment_id \
                  AND intent.user_id = claim.user_id \
                  AND intent.authoring_context_id = claim.authoring_context_id \
                  AND claim.operation_kind = 'attachment_placement' \
                  AND intent.operation_id = $1 AND intent.ensure_request_id = $5 \
                  AND intent.target_compute_endpoint_id = $2 \
                  AND intent.connection_generation = $3 AND intent.status = 'dispatching'))",
        command_id,
        compute_endpoint_id,
        previous_generation,
        current_generation,
        command_id.to_string(),
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "UPDATE session_attachment_initialization_intents \
         SET connection_generation = $4 \
         WHERE command_id = $1 AND target_compute_endpoint_id = $2 \
           AND connection_generation = $3 AND status = 'dispatching'",
        command_id,
        compute_endpoint_id,
        previous_generation,
        current_generation,
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET connection_generation = $4, updated_at = now() \
         WHERE operation_id = $1 AND ensure_request_id = $5 \
           AND target_compute_endpoint_id = $2 \
           AND connection_generation = $3 AND status = 'dispatching'",
        command_id,
        compute_endpoint_id,
        previous_generation,
        current_generation,
        command_id.to_string(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
