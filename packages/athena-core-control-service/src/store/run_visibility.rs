//! Browser run-list visibility for shared lab sessions.
//!
//! Lab membership controls visibility, while `launch_session_id` groups the
//! collaborative session run view.

use athena_core_control::LabAction;
use sqlx::PgPool;
use uuid::Uuid;

use super::{authorization::AuthorizationService, lab_access::require_lab_access, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BrowserRunListScope {
    Session,
    All,
}

impl BrowserRunListScope {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "session" => Some(Self::Session),
            "all" => Some(Self::All),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BrowserRunVisibilityRequest {
    pub lab_id: Uuid,
    pub viewer_user_id: Uuid,
    pub scope: BrowserRunListScope,
    pub session_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserRunVisibility {
    pub launch_session_id: Option<Uuid>,
}

/// Resolve the collaborative grouping filter for a browser run list.
///
/// The enclosing lab filter is the authorization boundary. Session scope
/// narrows by launch provenance; all scope includes every run in the lab.
pub async fn resolve_browser_run_visibility(
    pool: &PgPool,
    authorization: &AuthorizationService,
    request: BrowserRunVisibilityRequest,
) -> Result<BrowserRunVisibility, StoreError> {
    require_lab_access(
        pool,
        authorization,
        request.lab_id,
        request.viewer_user_id,
        LabAction::ViewRuns,
    )
    .await?;

    if request.scope == BrowserRunListScope::Session {
        let session_id = request.session_id.ok_or_else(|| {
            StoreError::Validation("session_id is required when scope=session".to_string())
        })?;
        let visible_session = sqlx::query_scalar!(
            "SELECT id FROM athena_sessions \
             WHERE id = $1 AND lab_id = $2 AND archived_at IS NULL \
               AND archive_operation_id IS NULL",
            session_id,
            request.lab_id
        )
        .fetch_optional(pool)
        .await?;
        if visible_session.is_none() {
            return Err(StoreError::NotFound {
                entity: "Session",
                id: session_id,
            });
        }
    } else if request.session_id.is_some() {
        return Err(StoreError::Validation(
            "session_id is only valid when scope=session".to_string(),
        ));
    }

    Ok(BrowserRunVisibility {
        launch_session_id: if request.scope == BrowserRunListScope::Session {
            request.session_id
        } else {
            None
        },
    })
}
