//! Lab-scoped Session summaries for the public collection.
use super::{
    session_api_authority::{authorize_lab_read_tx, SessionApiPrincipal},
    PgCoreControlStore, StoreError,
};
use chrono::{DateTime, Utc};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

pub struct SessionSummary {
    pub id: Uuid,
    pub title: Option<String>,
    pub visible: bool,
    pub archived_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub last_activity: DateTime<Utc>,
    pub run_count: i64,
}

impl PgCoreControlStore {
    pub async fn list_session_summaries_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        principal: &SessionApiPrincipal,
        lab_id: Uuid,
        include_archived: bool,
        include_unlisted: bool,
    ) -> Result<Vec<SessionSummary>, StoreError> {
        authorize_lab_read_tx(tx, self.authorization(), principal, lab_id).await?;
        // A delegated kernel has an exact active Session, even when unlisted.
        let pinned = match principal {
            SessionApiPrincipal::McpRepl(scope) => Some(scope.session_id),
            _ => None,
        };
        let rows = sqlx::query_as!(
            SessionSummary,
            r#"SELECT s.id, s.title, s.visible, s.archived_at, s.created_at, s.last_activity,
                      (SELECT count(*) FROM runs r
                       WHERE r.lab_id = s.lab_id AND r.launch_session_id = s.id) AS "run_count!"
               FROM athena_sessions s
               WHERE s.lab_id = $1
                 AND ((s.archived_at IS NULL AND s.archive_operation_id IS NULL)
                      OR ($2 AND $4::uuid IS NULL AND s.archived_at IS NOT NULL))
                 AND (s.visible OR $3 OR $4 IS NOT NULL)
                 AND ($4 IS NULL OR s.id = $4)
               ORDER BY s.last_activity DESC, s.created_at DESC, s.id DESC"#,
            lab_id,
            include_archived,
            include_unlisted,
            pinned,
        )
        .fetch_all(&mut **tx)
        .await?;
        if let Some(id) = pinned {
            if rows.is_empty() {
                return Err(StoreError::NotFound {
                    entity: "Session",
                    id,
                });
            }
        }
        Ok(rows)
    }
}
