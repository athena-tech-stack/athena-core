//! Shared Session lifecycle operations used by browser and model clients.

use crate::{run_api::RunCaller, ApplicationError};
use athena_core_control_service::store::PgCoreControlStore;
use athena_core_control_service::store::{
    session_lifecycle::{
        archive_session, prepare_archive_session, ArchiveSessionError, PrepareArchiveSessionOutcome,
    },
    session_patch::{rename_session, PatchSessionError, RenameSessionCommand},
    StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use serde_json::{json, Value};
use uuid::Uuid;

impl super::SessionApplication {
    pub(crate) async fn session_lab_for_user(
        &self,
        user_id: Uuid,
        session_id: Uuid,
    ) -> Result<Uuid, ApplicationError> {
        let authorized = athena_core_control_service::store::session_api_authority::authorize_session_read(
            self.store.pool(), self.store.authorization(),
            &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human { user_id },
            session_id,
        ).await.map_err(super::application::application_store_error)?;
        Ok(authorized.authority.lab_id)
    }

    pub(crate) async fn rename_session(
        &self,
        user_id: Uuid,
        session_id: Uuid,
        title: String,
    ) -> Result<(), ApplicationError> {
        let lab_id = self.session_lab_for_user(user_id, session_id).await?;
        let visible = rename_session(
            self.store.pool(),
            self.store.authorization(),
            RenameSessionCommand {
                lab_id,
                session_id,
                user_id,
                title,
            },
        )
        .await
        .map_err(|error| match error {
            PatchSessionError::Store(error) => lifecycle_store_error(error),
            error => ApplicationError::known_from_status(
                axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                error.to_string(),
            ),
        })?;
        if visible {
            crate::session_notifications::publish_session_collection_invalidated(
                &self.runtime,
                lab_id,
                session_id,
            );
        }
        Ok(())
    }

    pub(crate) async fn archive_session(
        &self,
        caller: &RunCaller,
        requested_lab_id: Option<Uuid>,
        session_id: Uuid,
        operation_id: Uuid,
    ) -> Result<Value, ApplicationError> {
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(lifecycle_store_error)?;
        let lab_id = super::reads::requested_or_action_lab(
            &mut tx,
            &super::reads::principal(caller),
            requested_lab_id,
        )
        .await?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(lifecycle_store_error)?;
        // Do not require an active Session read here: the archive operation
        // owns replay admission for an already archived Session.
        archive_session_for_caller(
            &self.store,
            &self.runtime,
            &self.gateway,
            caller,
            lab_id,
            session_id,
            operation_id,
        )
        .await
    }

    pub(crate) async fn remove_repo(
        &self,
        caller: &RunCaller,
        session_id: Uuid,
        attachment_id: Uuid,
        operation_id: Uuid,
    ) -> Result<Value, ApplicationError> {
        crate::session_attachments::delete_session_attachment_for_caller(
            &self.store,
            &self.runtime,
            caller,
            crate::session_attachments::DeleteSessionAttachmentCommand {
                lab_id: None,
                session_id,
                attachment_id,
                operation_id,
            },
        )
        .await
    }

    pub(crate) async fn select_repo_branch(
        &self,
        user_id: Uuid,
        session_id: Uuid,
        attachment_id: Uuid,
        branch_name: String,
        expected_version: i32,
    ) -> Result<Value, ApplicationError> {
        let lab_id = self.session_lab_for_user(user_id, session_id).await?;
        crate::session_attachments::select_attachment_branch_for_user(
            &self.store,
            &self.runtime,
            &self.response_waiters,
            user_id,
            crate::session_attachments::SelectAttachmentBranchCommand {
                lab_id,
                session_id,
                attachment_id,
                branch_name,
                expected_version,
            },
        )
        .await
    }
}

fn archive_error(error: ArchiveSessionError) -> ApplicationError {
    match error {
        ArchiveSessionError::Store(
            error @ (StoreError::Conflict(_)
            | StoreError::Validation(_)
            | StoreError::InterruptPending),
        ) => {
            tracing::warn!(%error, "session archive is temporarily unavailable");
            ApplicationError::known_conflict(
                "session_archive_unavailable",
                "Session cannot be archived right now.",
            )
        }
        ArchiveSessionError::Store(error @ (StoreError::Internal(_) | StoreError::Database(_))) => {
            lifecycle_store_error(error)
                .with_certainty(athena_core_control::FailureCertainty::Unknown)
        }
        ArchiveSessionError::Store(error) => lifecycle_store_error(error),
        error @ (ArchiveSessionError::AttachmentOperations(_)
        | ArchiveSessionError::MaterializationIntents(_)
        | ArchiveSessionError::ActiveAgentWork) => {
            tracing::warn!(%error, "session archive is temporarily unavailable");
            ApplicationError::known_conflict(
                "session_archive_unavailable",
                "Session cannot be archived right now.",
            )
        }
    }
}

pub(crate) async fn archive_session_for_caller(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    gateway: &crate::runtime::RuntimeWorkerGateway,
    caller: &RunCaller,
    lab_id: Uuid,
    session_id: Uuid,
    operation_id: Uuid,
) -> Result<Value, ApplicationError> {
    let preparation = prepare_archive_session(
        store.pool(),
        store.authorization(),
        operation_id,
        lab_id,
        session_id,
        &super::reads::principal(caller),
    )
    .await
    .map_err(archive_error)?;
    let outcome = match preparation {
        PrepareArchiveSessionOutcome::Completed(outcome) => outcome,
        PrepareArchiveSessionOutcome::Fenced(fence) => {
            runtime
                .transcript_runtimes
                .cancel_and_wait(&fence.open_transcript_ids)
                .await;
            archive_session(store.pool(), &fence)
                .await
                .map_err(archive_error)?
        }
    };

    if !outcome.idempotent_replay {
        for transcript_id in &outcome.open_transcript_ids {
            match athena_runtime_plane::session_stream_payload_from_value(json!({
                "deleted": {"agentId": transcript_id},
            })) {
                Ok(payload) => {
                    gateway
                        .publish_session_payload(*transcript_id, payload)
                        .await
                }
                Err(error) => tracing::error!(
                    %transcript_id,
                    %error,
                    "canonical session-archive stream payload was rejected"
                ),
            }
        }
        if outcome.visible {
            crate::session_notifications::publish_session_collection_invalidated(
                &runtime, lab_id, session_id,
            );
        }
    }

    Ok(json!({
        "session_id": outcome.session_id,
        "archived_session": true,
    }))
}

pub(crate) fn lifecycle_store_error(error: StoreError) -> ApplicationError {
    if error.conflict_kind().is_some() {
        return ApplicationError::known_from_store_error(error);
    }
    let message = error.to_string();
    match error {
        StoreError::NotFound {
            entity: "Session", ..
        } => ApplicationError::known_from_status(
            StatusCode::NOT_FOUND,
            "Session not found".to_string(),
        ),
        StoreError::NotFound { .. } => {
            ApplicationError::known_from_status(StatusCode::NOT_FOUND, message)
        }
        StoreError::Validation(_) => {
            ApplicationError::known_from_status(StatusCode::BAD_REQUEST, message)
        }
        StoreError::Conflict(_)
        | StoreError::RunSchedulerLeaseLost
        | StoreError::TranscriptRuntimeClaimLost
        | StoreError::TurnModelSnapshotChanged
        | StoreError::InterruptPending => {
            ApplicationError::known_from_status(StatusCode::CONFLICT, message)
        }
        StoreError::Forbidden(_) | StoreError::LimitExceeded { .. } => {
            ApplicationError::known_from_status(StatusCode::FORBIDDEN, message)
        }
        StoreError::CredentialDecryption | StoreError::Internal(_) | StoreError::Database(_) => {
            ApplicationError::known_from_status(StatusCode::INTERNAL_SERVER_ERROR, message)
        }
    }
}
