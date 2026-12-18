use crate::run_api::{ApplicationError, RunCaller};
use athena_core_control_service::store::{
    session_api_authority::authorize_session_publication_tx,
    session_attachments::PublicationOperation,
};

use super::{
    reads, PublishSessionRepoCommand, ReconcileSessionRepoCommand, SessionApplication,
    SessionRepoAuthoring, SessionRepoAuthoringState, SessionRepoResource,
};

impl SessionApplication {
    async fn ensure_prepared_session_repo(
        &self,
        caller: &RunCaller,
        session_id: uuid::Uuid,
        attachment_id: uuid::Uuid,
        expected_selection_version: i32,
        operation: PublicationOperation,
    ) -> Result<(SessionRepoResource, i32), ApplicationError> {
        let mut session = self.get_session(caller, session_id).await?;
        let mut repo = session
            .repos
            .into_iter()
            .find(|repo| repo.id == attachment_id)
            .ok_or_else(|| ApplicationError::known_not_found("SessionRepo", attachment_id))?;
        if repo.selection_version != expected_selection_version as u64 {
            return Err(ApplicationError::known_conflict(
                "attachment_selection_changed",
                "attachment selection changed before mutation",
            ));
        }
        let mut effective_selection_version = expected_selection_version;
        if repo.authoring.state != SessionRepoAuthoringState::Available {
            if operation == PublicationOperation::Publish {
                let mut tx = self
                    .store
                    .pool()
                    .begin()
                    .await
                    .map_err(super::application::store_error)?;
                authorize_session_publication_tx(
                    &mut tx,
                    self.store.authorization(),
                    &reads::principal(caller),
                    session_id,
                )
                .await
                .map_err(ApplicationError::known_from_store_error)?;
                tx.commit().await.map_err(super::application::store_error)?;
            }
            session = self
                .prepare_session(
                    caller,
                    super::PrepareSessionCommand {
                        session_id,
                        target: super::SessionPreparationTarget::Repo {
                            attachment_id,
                            expected_selection_version,
                        },
                    },
                )
                .await?;
            repo = session
                .repos
                .into_iter()
                .find(|repo| repo.id == attachment_id)
                .ok_or_else(|| ApplicationError::known_not_found("SessionRepo", attachment_id))?;
            effective_selection_version = i32::try_from(repo.selection_version).map_err(|_| {
                ApplicationError::known_internal("SessionRepo selection_version out of range")
            })?;
        }
        Ok((repo, effective_selection_version))
    }

    pub(crate) async fn reconcile_session_repo(
        &self,
        caller: &RunCaller,
        command: ReconcileSessionRepoCommand,
    ) -> Result<(SessionRepoResource, serde_json::Value), ApplicationError> {
        if command.expected_selection_version < 1 {
            return Err(ApplicationError::known_invalid(
                "invalid_selection_version",
                "expected_selection_version",
                "expected_selection_version must be at least 1",
            ));
        }
        if command
            .expected_remote_head_sha
            .as_deref()
            .is_some_and(|sha| !crate::endpoint_transport::is_canonical_git_commit_id(sha))
        {
            return Err(ApplicationError::known_invalid(
                "invalid_commit_sha",
                "expected_remote_head_sha",
                "expected_remote_head_sha must be a canonical Git commit SHA",
            ));
        }
        let (mut repo, effective_selection_version) = self
            .ensure_prepared_session_repo(
                caller,
                command.session_id,
                command.attachment_id,
                command.expected_selection_version,
                PublicationOperation::Reconcile,
            )
            .await?;
        let application = crate::session_attachments::attachment_repo_application(
            self.store.clone(),
            self.runtime.clone(),
            self.response_waiters.clone(),
        );
        let (head_sha, payload) = crate::session_attachments::reconcile_session_repo_for_principal(
            &application,
            &reads::principal(caller),
            command.session_id,
            command.attachment_id,
            effective_selection_version,
            command.mode.as_str(),
            command.expected_remote_head_sha,
        )
        .await?;
        // Return the exact selection acted on, even if another caller changes
        // the attachment after the completed claim is released.
        repo.authoring = SessionRepoAuthoring {
            state: SessionRepoAuthoringState::Available,
            head_sha: Some(head_sha),
            dirty: Some(false),
            preparation_failure: None,
        };
        Ok((repo, payload))
    }

    pub(crate) async fn publish_session_repo(
        &self,
        caller: &RunCaller,
        command: PublishSessionRepoCommand,
    ) -> Result<(SessionRepoResource, serde_json::Value), ApplicationError> {
        if command.expected_selection_version < 1 {
            return Err(ApplicationError::known_invalid(
                "invalid_selection_version",
                "expected_selection_version",
                "expected_selection_version must be at least 1",
            ));
        }
        if command
            .expected_published_head_sha
            .as_deref()
            .is_some_and(|sha| !crate::endpoint_transport::is_canonical_git_commit_id(sha))
        {
            return Err(ApplicationError::known_invalid(
                "invalid_commit_sha",
                "expected_published_head_sha",
                "expected_published_head_sha must be a canonical Git commit SHA",
            ));
        }
        let (mut repo, effective_selection_version) = self
            .ensure_prepared_session_repo(
                caller,
                command.session_id,
                command.attachment_id,
                command.expected_selection_version,
                PublicationOperation::Publish,
            )
            .await?;
        let application = crate::session_attachments::attachment_repo_application(
            self.store.clone(),
            self.runtime.clone(),
            self.response_waiters.clone(),
        );
        let (head_sha, payload) = crate::session_attachments::publish_session_repo_for_principal(
            &application,
            &reads::principal(caller),
            command.session_id,
            command.attachment_id,
            effective_selection_version,
            command.expected_published_head_sha,
            command.upload_code_bundle,
        )
        .await?;
        repo.authoring = SessionRepoAuthoring {
            state: SessionRepoAuthoringState::Available,
            head_sha: Some(head_sha),
            dirty: Some(false),
            preparation_failure: None,
        };
        Ok((repo, payload))
    }
}
