//! Shared Session rename and private authoring settings.

use sqlx::PgPool;
use uuid::Uuid;

use super::{session_lifecycle, StoreError};

#[derive(Debug, Clone)]
pub struct RenameSessionCommand {
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub title: String,
}

#[derive(Debug, thiserror::Error)]
pub enum PatchSessionError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    InvalidTitle(#[from] athena_core_control::SessionTitleError),
}

impl From<sqlx::Error> for PatchSessionError {
    fn from(error: sqlx::Error) -> Self {
        Self::Store(StoreError::Database(error))
    }
}

/// Rename shared session metadata without touching caller-private runtime
/// preferences.
pub async fn rename_session(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: RenameSessionCommand,
) -> Result<bool, PatchSessionError> {
    let mut tx = pool.begin().await?;
    session_lifecycle::lock_visible_active_session(&mut tx, command.lab_id, command.session_id)
        .await?;
    super::authorization::authorize_lab_action_after_resource_lock_tx(
        &mut tx,
        authorization,
        command.lab_id,
        command.user_id,
        athena_core_control::LabAction::ManageSessions,
    )
    .await?;

    let title = athena_core_control::normalize_session_title(&command.title)?;
    let visible = sqlx::query_scalar!(
        "UPDATE athena_sessions SET title = $2, last_activity = now() WHERE id = $1 \
         RETURNING visible",
        command.session_id,
        title
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(visible)
}

/// Caller-private settings shared by Session resources and model-step context.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct SessionUserSettings {
    pub authoring_compute_pool_id: Option<Uuid>,
    pub authoring_pool_version: i32,
}

/// The caller owns authorization and its surrounding projection snapshot.
pub async fn session_user_settings_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<SessionUserSettings, StoreError> {
    Ok(sqlx::query_as!(
        SessionUserSettings,
        "SELECT authoring_compute_pool_id, authoring_pool_version \
         FROM session_user_states WHERE session_id = $1 AND user_id = $2",
        session_id,
        user_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .unwrap_or_default())
}
