//! Canonical active Session collection selection, shared by browser and tools.

use crate::run_api::RunCaller;
use crate::ApplicationError;
use athena_core_control_service::store::{
    session_collection::SessionSummary, PgCoreControlStore, SessionControllerProvenance,
};
use chrono::{DateTime, Utc};
use uuid::Uuid;

impl super::SessionApplication {
    pub(crate) async fn list_sessions_for_caller(
        &self,
        caller: &RunCaller,
        requested_lab_id: Option<Uuid>,
        include_archived: bool,
        include_unlisted: bool,
    ) -> Result<(Uuid, Vec<SessionSummary>), ApplicationError> {
        let principal = super::reads::principal(caller);
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(super::application::store_error)?;
        let lab_id =
            super::reads::requested_or_action_lab(&mut tx, &principal, requested_lab_id).await?;
        let rows = self
            .store
            .list_session_summaries_tx(
                &mut tx,
                &principal,
                lab_id,
                include_archived,
                include_unlisted,
            )
            .await
            .map_err(super::application::application_store_error)?;
        tx.commit().await.map_err(super::application::store_error)?;
        Ok((lab_id, rows))
    }

    pub(crate) async fn list_sessions(
        &self,
        user_id: Uuid,
        lab_id: Uuid,
        limit: i64,
        offset: i64,
        run_id: Option<Uuid>,
        node_id: Option<String>,
    ) -> Result<serde_json::Value, ApplicationError> {
        if !(1..=100).contains(&limit) || offset < 0 {
            return Err(ApplicationError::known_invalid(
                "invalid_page",
                "page",
                "limit must be between 1 and 100; offset must be nonnegative",
            ));
        }
        let controller = match (run_id, node_id) {
            (None, None) => None,
            (Some(run_id), Some(node_id)) => Some(
                SessionControllerProvenance::new(run_id, node_id)
                    .map_err(super::lifecycle_store_error)?,
            ),
            _ => {
                return Err(ApplicationError::known_invalid(
                    "invalid_controller_filter",
                    "run_id",
                    "run_id and node_id must be supplied together",
                ))
            }
        };
        let mut rows = list_session_rows_for_user(
            &self.store,
            lab_id,
            user_id,
            Some(limit + 1),
            offset,
            controller.as_ref(),
        )
        .await?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let sessions: Vec<_> = rows.into_iter().map(|row| serde_json::json!({
            "id": row.id,
            "title": row.title.unwrap_or_else(|| athena_core_control::default_session_title(row.id)),
            "created_at": row.created_at, "last_activity": row.last_activity,
            "authoring_compute_pool_id": row.authoring_compute_pool_id,
            "authoring_pool_version": row.authoring_pool_version,
        })).collect();
        Ok(
            serde_json::json!({"sessions": sessions, "next_offset": has_more.then(|| offset.saturating_add(limit))}),
        )
    }
}

#[derive(sqlx::FromRow)]
pub(crate) struct SessionRow {
    pub(crate) id: Uuid,
    pub(crate) title: Option<String>,
    pub(crate) created_by_user_id: Option<Uuid>,
    pub(crate) authoring_compute_pool_id: Option<Uuid>,
    pub(crate) authoring_pool_version: i32,
    pub(crate) archived_at: Option<DateTime<Utc>>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) last_activity: DateTime<Utc>,
}

pub(crate) async fn list_session_rows_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    limit: Option<i64>,
    offset: i64,
    controller: Option<&SessionControllerProvenance>,
) -> Result<Vec<SessionRow>, ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewSessions,
    )
    .await
    .map_err(super::lifecycle_store_error)?;
    if limit.is_some_and(|limit| limit < 1) || offset < 0 {
        return Err(ApplicationError::known_invalid(
            "invalid_page",
            "page",
            "limit must be positive and offset nonnegative",
        ));
    }
    if let Some(controller) = controller {
        let grants = athena_core_control_service::store::lab_access::require_runs_access(
            store.pool(),
            store.authorization(),
            &[controller.run_id()],
            user_id,
            athena_core_control::LabAction::ViewRuns,
        )
        .await
        .map_err(super::lifecycle_store_error)?;
        if grants[0].lab_id != lab_id {
            return Err(ApplicationError::known_invalid(
                "run_lab_mismatch",
                "run_id",
                "Run does not belong to the requested lab",
            ));
        }
    }
    let run_id = controller.map(SessionControllerProvenance::run_id);
    let node_id = controller.map(SessionControllerProvenance::node_id);
    let rows = sqlx::query_as!(
        SessionRow,
        "SELECT session.id, session.title, session.created_by_user_id, \
                actor.authoring_compute_pool_id, \
                COALESCE(actor.authoring_pool_version, 0) AS \"authoring_pool_version!\", \
                session.archived_at, session.created_at, session.last_activity \
         FROM athena_sessions session \
         LEFT JOIN session_user_states actor \
           ON actor.session_id = session.id AND actor.user_id = $2 \
         WHERE session.lab_id = $1 AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL \
           AND (($5::uuid IS NULL AND session.visible) \
                OR (session.controller_run_id = $5 AND session.controller_node_id = $6)) \
         ORDER BY session.last_activity DESC, session.created_at DESC, session.id DESC LIMIT $3 OFFSET $4",
        lab_id,
        user_id, limit, offset, run_id, node_id
    )
    .fetch_all(store.pool())
    .await
    .map_err(super::application::store_error)?;
    Ok(rows)
}

pub(crate) async fn active_session_row_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<SessionRow, ApplicationError> {
    let row = sqlx::query_as!(
        SessionRow,
        "SELECT session.id, session.title, session.created_by_user_id, \
                actor.authoring_compute_pool_id, \
                COALESCE(actor.authoring_pool_version, 0) AS \"authoring_pool_version!\", \
                session.archived_at, session.created_at, session.last_activity \
         FROM athena_sessions session \
         LEFT JOIN session_user_states actor \
           ON actor.session_id = session.id AND actor.user_id = $3 \
         WHERE session.id = $1 AND session.lab_id = $2 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL",
        session_id,
        lab_id,
        user_id
    )
    .fetch_optional(store.pool())
    .await
    .map_err(|error| ApplicationError::known_internal(error.to_string()))?;
    row.ok_or_else(|| {
        ApplicationError::known_from_status(axum::http::StatusCode::NOT_FOUND, "Session not found")
    })
}
