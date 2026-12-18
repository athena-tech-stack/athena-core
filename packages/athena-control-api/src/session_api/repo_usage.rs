//! Caller-owned branch usage is a database read, independent of checkout placement.

use athena_core_control::repo_identity::canonicalize_branch_name;
use athena_core_control_service::store::{session_api_authority, StoreError};
use serde::Serialize;
use uuid::Uuid;

use super::{
    application::application_store_error, reads, resources, GetRepoCommand, RepoApplication,
};
use crate::run_api::{ApplicationError, RunCaller};

#[derive(Debug, Serialize)]
pub(crate) struct RepoAttachment {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub session_title: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct RepoAttachmentPage {
    pub attachments: Vec<RepoAttachment>,
    pub next_after: Option<Uuid>,
}

impl RepoApplication {
    pub(crate) async fn list_repo_attachments(
        &self,
        caller: &RunCaller,
        command: GetRepoCommand,
        branch_name: &str,
        limit: i64,
        after: Option<Uuid>,
    ) -> Result<RepoAttachmentPage, ApplicationError> {
        if !(1..=100).contains(&limit) {
            return Err(ApplicationError::known_invalid(
                "invalid_page",
                "limit",
                "limit must be between 1 and 100",
            ));
        }
        let branch_name =
            canonicalize_branch_name(branch_name, Some("origin")).map_err(|error| {
                ApplicationError::known_invalid("invalid_branch", "branch_name", error.to_string())
            })?;
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        let principal = reads::principal(caller);
        let lab_id =
            reads::requested_or_action_lab(&mut tx, &principal, command.requested_lab_id).await?;
        let authority = session_api_authority::authorize_lab_read_tx(
            &mut tx,
            self.store.authorization(),
            &principal,
            lab_id,
        )
        .await
        .map_err(application_store_error)?;
        let (workspace_id, _) =
            resources::workspace_id_for_repo_tx(&mut tx, lab_id, &command.canonical_ref).await?;
        let pinned_session = match caller {
            RunCaller::McpRepl(scope) => Some(scope.session_id),
            _ => None,
        };
        let mut attachments = sqlx::query_as!(
            RepoAttachment,
            "SELECT attachment.id AS attachment_id, session.id AS session_id, session.title AS session_title
             FROM session_attachments attachment
             JOIN authoring_contexts context ON context.id = attachment.selected_authoring_context_id
             JOIN athena_sessions session ON session.id = attachment.session_id
             WHERE context.workspace_id = $1 AND context.branch_name = $2
               AND attachment.user_id = $3 AND session.lab_id = $4
               AND session.archived_at IS NULL
               AND ($5::uuid IS NULL OR attachment.id > $5)
               AND ($7::uuid IS NULL OR session.id = $7)
             ORDER BY attachment.id LIMIT $6",
            workspace_id, branch_name, authority.principal_user_id, lab_id, after, limit + 1, pinned_session,
        ).fetch_all(&mut *tx).await.map_err(StoreError::from).map_err(application_store_error)?;
        let has_more = attachments.len() > limit as usize;
        attachments.truncate(limit as usize);
        let next_after = if has_more {
            attachments.last().map(|row| row.attachment_id)
        } else {
            None
        };
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        Ok(RepoAttachmentPage {
            attachments,
            next_after,
        })
    }
}
