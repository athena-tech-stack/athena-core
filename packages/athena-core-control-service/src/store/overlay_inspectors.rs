//! Durable overlay-inspector CRUD keyed by the canonical session attachment.

use chrono::{DateTime, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use super::StoreError;

mod diagnostics;
pub use diagnostics::{
    append_diagnostic, inspect_overlay_inspector, list_session_inspectors, InspectorDiagnostic,
    InspectorDiagnosticInput, InspectorDiagnosticKind, OverlayInspectorInspection,
    OverlayInspectorSummary,
};

#[derive(Debug, Clone, serde::Serialize)]
pub struct OverlayInspectorRow {
    pub id: Uuid,
    pub package_name: String,
    pub source_id: String,
    pub source_kind: String,
    pub workspace_id: Uuid,
    pub attachment_id: Uuid,
    pub display_name: Option<String>,
    pub inputs: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct OverlaySurfaceTarget {
    pub lab_id: Uuid,
    pub attachment_id: Uuid,
    pub user_id: Uuid,
}

/// The resolved owner: owner_key plus the workspace/attachment ids the
/// created row records.
#[derive(Debug, Clone)]
struct ResolvedOwner {
    workspace_id: Uuid,
    attachment_id: Uuid,
    source_id: String,
}

async fn resolve_owner<'e, E>(
    executor: E,
    target: &OverlaySurfaceTarget,
) -> Result<ResolvedOwner, StoreError>
where
    E: sqlx::PgExecutor<'e>,
{
    let row = sqlx::query!(
        "SELECT attachment.id, attachment.workspace_id \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN workspaces workspace \
           ON workspace.id = attachment.workspace_id \
          AND workspace.lab_id = session.lab_id \
         JOIN effective_lab_members member \
           ON member.lab_id = session.lab_id \
          AND member.user_id = $3 \
         WHERE attachment.id = $1 \
           AND attachment.user_id = $3 \
           AND session.lab_id = $2 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        target.attachment_id,
        target.lab_id,
        target.user_id,
    )
    .fetch_optional(executor)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "Session attachment",
            id: target.attachment_id,
        });
    };
    Ok(ResolvedOwner {
        workspace_id: row.workspace_id,
        attachment_id: row.id,
        source_id: format!("attachment:{}", row.id),
    })
}

fn row_from_tuple(
    row: (
        Uuid,
        String,
        String,
        String,
        Uuid,
        Uuid,
        Option<String>,
        serde_json::Value,
        DateTime<Utc>,
        Option<DateTime<Utc>>,
    ),
) -> OverlayInspectorRow {
    OverlayInspectorRow {
        id: row.0,
        package_name: row.1,
        source_id: row.2,
        source_kind: row.3,
        workspace_id: row.4,
        attachment_id: row.5,
        display_name: row.6,
        inputs: row.7,
        created_at: row.8,
        updated_at: row.9,
    }
}

pub async fn list_overlay_inspectors(
    pool: &PgPool,
    target: OverlaySurfaceTarget,
) -> Result<Vec<OverlayInspectorRow>, StoreError> {
    let owner = resolve_owner(pool, &target).await?;
    let rows = sqlx::query!(
        "SELECT id, package_name, source_id, source_kind, workspace_id, \
                attachment_id, display_name, inputs, created_at, updated_at \
         FROM overlay_inspectors \
         WHERE attachment_id = $1 \
         ORDER BY created_at ASC, id ASC",
        owner.attachment_id,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row_from_tuple((
                row.id,
                row.package_name,
                row.source_id,
                row.source_kind,
                row.workspace_id,
                row.attachment_id,
                row.display_name,
                row.inputs,
                row.created_at,
                row.updated_at,
            ))
        })
        .collect())
}

pub struct CreateOverlayInspector {
    pub target: OverlaySurfaceTarget,
    pub package_name: String,
    pub display_name: Option<String>,
    pub inputs: serde_json::Value,
}

pub async fn create_overlay_inspector(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: CreateOverlayInspector,
) -> Result<OverlayInspectorRow, StoreError> {
    let package_name = command.package_name.trim().to_string();
    if package_name.is_empty() || package_name.len() > 255 {
        return Err(StoreError::Validation(
            "package_name must be 1-255 characters".to_string(),
        ));
    }
    if let Some(display_name) = &command.display_name {
        if display_name.len() > 255 {
            return Err(StoreError::Validation(
                "display_name must be at most 255 characters".to_string(),
            ));
        }
    }
    let mut tx = pool.begin().await?;
    super::lab_access::require_lab_access_tx(
        &mut tx,
        authorization,
        command.target.lab_id,
        command.target.user_id,
        athena_core_control::LabAction::ManageOverlayInspectors,
    )
    .await?;
    let owner = resolve_owner(&mut *tx, &command.target).await?;
    let id = Uuid::new_v4();
    let now = Utc::now();
    let row = sqlx::query!(
        "INSERT INTO overlay_inspectors \
             (id, created_by, package_name, source_id, source_kind, workspace_id, attachment_id, \
              display_name, inputs, created_at) \
         VALUES ($1, $2, $3, $4, 'attachment', $5, $6, $7, $8, $9) \
         RETURNING id, package_name, source_id, source_kind, workspace_id, \
                   attachment_id, display_name, inputs, created_at, updated_at",
        id,
        command.target.user_id,
        &package_name,
        &owner.source_id,
        owner.workspace_id,
        owner.attachment_id,
        command.display_name,
        command.inputs,
        now,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(row_from_tuple((
        row.id,
        row.package_name,
        row.source_id,
        row.source_kind,
        row.workspace_id,
        row.attachment_id,
        row.display_name,
        row.inputs,
        row.created_at,
        row.updated_at,
    )))
}

pub async fn delete_overlay_inspector(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    target: OverlaySurfaceTarget,
    inspector_id: Uuid,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    super::lab_access::require_lab_access_tx(
        &mut tx,
        authorization,
        target.lab_id,
        target.user_id,
        athena_core_control::LabAction::ManageOverlayInspectors,
    )
    .await?;
    let owner = resolve_owner(&mut *tx, &target).await?;
    let deleted = sqlx::query!(
        "DELETE FROM overlay_inspectors \
         WHERE id = $1 AND attachment_id = $2",
        inspector_id,
        owner.attachment_id,
    )
    .execute(&mut *tx)
    .await?;
    if deleted.rows_affected() == 0 {
        return Err(StoreError::NotFound {
            entity: "Overlay inspector",
            id: inspector_id,
        });
    }
    tx.commit().await?;
    Ok(())
}
