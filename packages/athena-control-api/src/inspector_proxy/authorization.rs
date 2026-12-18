use super::*;

#[derive(Debug, Clone, Copy)]
pub(super) struct AttachmentInspectorAccess {
    pub(super) lab_id: Uuid,
}

/// Resolve an active attachment only for its authenticated owner.
pub(super) async fn resolve_attachment_inspector_access(
    pool: &sqlx::PgPool,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Option<AttachmentInspectorAccess>, StoreError> {
    let row = sqlx::query!(
        "SELECT session.lab_id AS \"lab_id!\" \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN workspaces workspace \
           ON workspace.id = attachment.workspace_id \
          AND workspace.lab_id = session.lab_id \
         JOIN effective_lab_members member \
           ON member.lab_id = session.lab_id \
          AND member.user_id = $2 \
         WHERE attachment.id = $1 \
           AND attachment.user_id = $2 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        attachment_id,
        user_id,
    )
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| AttachmentInspectorAccess { lab_id: row.lab_id }))
}

pub(super) fn store_response(error: StoreError) -> Response {
    // These are reads: the inspector owner may retry a transient failure without
    // replaying a mutation. Keep the store's typed classification intact.
    if athena_core_control_service::store::is_transient_infrastructure_error(&error) {
        return ApplicationError::known_unavailable(
            "inspector_storage_unavailable",
            "Inspector storage is temporarily unavailable",
        )
        .into_response();
    }
    ApplicationError::known_from_store_error(error).into_response()
}

pub(super) async fn require_inspector_lab_action(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    action: athena_core_control::LabAction,
) -> Result<(), Response> {
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        action,
    )
    .await
    .map(|_| ())
    .map_err(store_response)
}

pub(super) async fn require_attachment_inspector_asset_access(
    store: &PgCoreControlStore,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<AttachmentInspectorAccess, Response> {
    let access = resolve_attachment_inspector_access(store.pool(), attachment_id, user_id)
        .await
        .map_err(store_response)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "attachment not found").into_response())?;
    require_inspector_lab_action(
        store,
        access.lab_id,
        user_id,
        athena_core_control::LabAction::ViewOverlayInspectors,
    )
    .await?;
    require_inspector_lab_action(
        store,
        access.lab_id,
        user_id,
        athena_core_control::LabAction::ViewAttachments,
    )
    .await?;
    Ok(access)
}

/// Whether the runs a query targets are all within the session's admitted
/// run set. An empty target selects no runs.
pub fn query_run_scope_allowed(session_run_ids: &[Uuid], target_run_ids: &[Uuid]) -> bool {
    if target_run_ids.is_empty() {
        return true;
    }
    let session: std::collections::HashSet<Uuid> = session_run_ids.iter().copied().collect();
    target_run_ids.iter().all(|run_id| session.contains(run_id))
}

/// The exact underlying data permission for each admitted inspector query.
pub fn inspector_query_action(query_name: &str) -> Option<athena_core_control::LabAction> {
    match query_name {
        "get_run_profile" => Some(athena_core_control::LabAction::ViewRuns),
        "query_events" | "list_metric_series" | "read_metric_points" => {
            Some(athena_core_control::LabAction::ViewRuns)
        }
        "search_artifacts" | "get_artifact_meta" => {
            Some(athena_core_control::LabAction::ViewArtifacts)
        }
        _ => None,
    }
}

pub fn is_canonical_inspector_query(query_name: &str) -> bool {
    inspector_query_action(query_name).is_some()
}
