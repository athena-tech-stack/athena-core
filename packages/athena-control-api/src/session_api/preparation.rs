//! Awaitable preparation of caller-private repository selections. Checkout
//! work and exclusion remain owned by the existing attachment lifecycle.

use std::{collections::HashSet, time::Duration};

use athena_core_control_service::store::{
    lab_access, session_api_authority,
    session_attachment_mutations::attachment_mutation_in_progress_tx,
    session_attachments::{self, AttachmentSelectionProjection},
    StoreConflictKind,
};
use futures_util::future::try_join_all;
use uuid::Uuid;

use crate::run_api::{ApplicationError, RunCaller};

use super::{
    application::application_store_error, reads, resources, SessionApplication,
    SessionRepoAuthoringState, SessionResource,
};

const PREPARE_MAX_DURATION: Duration = Duration::from_secs(4 * 60 * 60);
const PREPARE_RECHECK_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy)]
pub(crate) enum SessionPreparationTarget {
    All,
    Repo {
        attachment_id: Uuid,
        expected_selection_version: i32,
    },
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PrepareSessionCommand {
    pub session_id: Uuid,
    pub target: SessionPreparationTarget,
}

struct PreparationState {
    selection: AttachmentSelectionProjection,
    busy: bool,
    failure: Option<athena_core_control::Failure>,
}

struct PreparationSnapshot {
    session: SessionResource,
    authority: session_api_authority::SessionApiAuthority,
    repos: Vec<PreparationState>,
}

impl SessionApplication {
    pub(crate) async fn prepare_session(
        &self,
        caller: &RunCaller,
        command: PrepareSessionCommand,
    ) -> Result<SessionResource, ApplicationError> {
        let initial = self.preparation_snapshot(caller, command).await?;
        if let SessionPreparationTarget::Repo {
            expected_selection_version,
            ..
        } = command.target
        {
            if expected_selection_version < 1
                || initial.repos[0].selection.selection_version != expected_selection_version
            {
                return Err(selection_changed());
            }
        }
        if initial.repos.is_empty() {
            return Ok(initial.session);
        }
        let pins: Vec<_> = initial
            .repos
            .iter()
            .map(|repo| {
                (
                    repo.selection.attachment_id,
                    repo.selection.selected_authoring_context_id,
                )
            })
            .collect();
        // Admission can outlive the operation already observed here. Retain
        // that join so its committed failure remains visible after admission.
        let joined = initial
            .repos
            .iter()
            .filter(|repo| repo.busy)
            .map(|repo| repo.selection.attachment_id)
            .collect();
        let team_id = lab_access::lab_team_id(self.store.pool(), initial.authority.lab_id)
            .await
            .map_err(application_store_error)?;
        let admission = crate::interactive_guard::acquire_connection(
            self.store.pool(),
            self.runtime.process_id,
            team_id,
            initial.authority.principal_user_id,
            "session_prepare",
            &format!("session:{}", command.session_id),
            self.interactive_connection_capacity,
        )
        .await
        .map_err(super::application::store_error)?;
        let lease_id = admission.lease_id.ok_or_else(|| {
            ApplicationError::known_resource_exhausted(
                "interactive_connection_capacity",
                "Interactive wait capacity is temporarily full",
            )
        })?;
        let mut guard = crate::interactive_guard::InteractiveConnectionGuard::new(
            self.store.pool().clone(),
            lease_id,
            self.runtime.process_id,
        );
        let lease_lost = guard.lease_lost();
        let result = tokio::select! {
            result = self.prepare_selected_repos(caller, command, &pins, joined) => result,
            _ = tokio::time::sleep(PREPARE_MAX_DURATION) => Err(ApplicationError::known_unavailable(
                "session_prepare_deadline", "Session preparation reached its maximum wait lifetime",
            )),
            _ = lease_lost.cancelled() => Err(ApplicationError::known_unavailable(
                "interactive_lease_lost", "Session preparation wait lease is no longer current",
            )),
            _ = self.runtime.shutdown.cancelled() => Err(ApplicationError::known_unavailable(
                "process_stopping", "Process is shutting down",
            )),
        };
        guard.close().await;
        result
    }

    async fn prepare_selected_repos(
        &self,
        caller: &RunCaller,
        command: PrepareSessionCommand,
        pins: &[(Uuid, Uuid)],
        mut joined: HashSet<Uuid>,
    ) -> Result<SessionResource, ApplicationError> {
        let principal = reads::principal(caller);
        loop {
            let snapshot = self.preparation_snapshot(caller, command).await?;
            let current: Vec<_> = snapshot
                .repos
                .iter()
                .map(|repo| {
                    (
                        repo.selection.attachment_id,
                        repo.selection.selected_authoring_context_id,
                    )
                })
                .collect();
            if current != pins {
                return Err(selection_changed());
            }
            let mut pending = Vec::new();
            for repo in &snapshot.repos {
                let id = repo.selection.attachment_id;
                if repo.busy {
                    joined.insert(id);
                    continue;
                }
                if joined.contains(&id) {
                    if let Some(failure) = &repo.failure {
                        return Err(ApplicationError::from_failure(failure.clone()));
                    }
                }
                if !self.prepared_repo(repo)? {
                    pending.push(repo);
                }
            }
            if pending.is_empty() && snapshot.repos.iter().all(|repo| !repo.busy) {
                return Ok(snapshot.session);
            }
            // Different contexts can prepare concurrently. Each actual checkout
            // mutation retains the existing attachment/context claim and exact
            // selection fence; no second preparation job or queue is introduced.
            let outcomes = try_join_all(pending.into_iter().map(|repo| {
                let principal = &principal;
                let authority = &snapshot.authority;
                async move {
                    let result =
                        crate::session_attachments::prepare_session_attachment_for_principal(
                            &self.store,
                            &self.runtime,
                            &self.response_waiters,
                            principal,
                            authority.lab_id,
                            command.session_id,
                            authority.principal_user_id,
                            repo.selection.attachment_id,
                            repo.selection.selection_version,
                        )
                        .await;
                    match result {
                        Err(error)
                            if error.failure.code
                                == StoreConflictKind::AttachmentMutationBusy.code() =>
                        {
                            Ok(Some(repo.selection.attachment_id))
                        }
                        Err(error)
                            if error.failure.code
                                == StoreConflictKind::AttachmentSelectionChanged.code() =>
                        {
                            // Preparation can advance endpoint preference/version.
                            // Re-read the pinned context before retrying; a branch
                            // change still fails at the top of the loop.
                            Ok(None)
                        }
                        result => result.map(|()| None),
                    }
                }
            }))
            .await?;
            joined.extend(outcomes.into_iter().flatten());
            tokio::time::sleep(PREPARE_RECHECK_INTERVAL).await;
        }
    }

    fn prepared_repo(&self, repo: &PreparationState) -> Result<bool, ApplicationError> {
        let projection =
            resources::session_repo_authoring_projection(&repo.selection, repo.failure.clone());
        if repo.failure.is_some()
            || projection.state != SessionRepoAuthoringState::Available
            || projection.head_sha.is_none()
            || repo.selection.surface.worktree_path.is_none()
        {
            return Ok(false);
        }
        let surface = &repo.selection.surface;
        let registry = self
            .runtime
            .endpoints
            .snapshot()
            .map_err(|_| ApplicationError::known_internal("Endpoint registry poisoned"))?;
        Ok(surface
            .host_compute_endpoint_id
            .and_then(|id| registry.snapshot(id))
            .is_some_and(|endpoint| {
                i64::try_from(endpoint.connection_generation.get()).ok()
                    == surface.connection_generation
            }))
    }

    async fn preparation_snapshot(
        &self,
        caller: &RunCaller,
        command: PrepareSessionCommand,
    ) -> Result<PreparationSnapshot, ApplicationError> {
        resources::retry_session_projection(|| async {
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let authorized = session_api_authority::authorize_session_attachment_mutation_tx(
                &mut tx,
                self.store.authorization(),
                &reads::principal(caller),
                command.session_id,
            )
            .await
            .map_err(application_store_error)?;
            let authority = authorized.authority;
            let session = resources::project_session_tx(
                &mut tx,
                command.session_id,
                Some(authority.principal_user_id),
                false,
            )
            .await?;
            let mut repos = Vec::new();
            for repo in &session.repos {
                if matches!(command.target, SessionPreparationTarget::Repo { attachment_id, .. } if repo.id != attachment_id)
                {
                    continue;
                }
                let selection = session_attachments::resolve_attachment_availability_selection_tx(
                    &mut tx,
                    authority.lab_id,
                    command.session_id,
                    authority.principal_user_id,
                    repo.id,
                )
                .await
                .map_err(application_store_error)?
                .ok_or_else(selection_changed)?;
                let busy = attachment_mutation_in_progress_tx(
                    &mut tx,
                    repo.id,
                )
                .await
                .map_err(application_store_error)?;
                let failure = session_attachments::attachment_preparation_failure_tx(
                    &mut tx,
                    repo.id,
                    authority.principal_user_id,
                    selection.selection_version,
                )
                .await
                .map_err(application_store_error)?;
                repos.push(PreparationState {
                    selection,
                    busy,
                    failure,
                });
            }
            if let SessionPreparationTarget::Repo { attachment_id, .. } = command.target {
                if repos.is_empty() {
                    return Err(ApplicationError::known_not_found(
                        "SessionRepo",
                        attachment_id,
                    ));
                }
            }
            tx.commit().await.map_err(super::application::store_error)?;
            Ok(PreparationSnapshot {
                session,
                authority,
                repos,
            })
        })
        .await
    }
}

fn selection_changed() -> ApplicationError {
    ApplicationError::known_conflict(
        StoreConflictKind::AttachmentSelectionChanged.code(),
        "Session repository selection changed during preparation",
    )
}
