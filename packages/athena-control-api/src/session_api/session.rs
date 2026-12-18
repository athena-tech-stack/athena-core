//! Shared Session creation and caller-private SessionRepo admission.
//!
//! Request normalization and idempotency preflight happen before workspace or
//! daemon reads. The store then reacquires authority and holds the human
//! membership or exact action-attempt fence through the atomic mutation.

use athena_core_control::default_session_title;
use athena_core_control_service::store::compute_pools;
use athena_core_control_service::store::session_api_authority;
use athena_core_control_service::store::session_attachments::{
    self, AddPublicSessionRepos, CreatePublicSession, SessionAttachmentAdmissionInput,
};
use uuid::Uuid;

use crate::run_api::{ApplicationError, RunCaller};

use super::{
    application::{
        application_store_error, canonical_digest, session_mutation_error,
        unresolved_session_mutation_error, validate_idempotency_key,
    },
    reads::principal,
    resources, AddSessionReposCommand, CreateSessionCommand, RequestedRepo, SessionApplication,
    SessionResource,
};

impl SessionApplication {
    pub(crate) async fn create_session(
        &self,
        caller: &RunCaller,
        mut command: CreateSessionCommand,
    ) -> Result<SessionResource, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        if matches!(caller, RunCaller::Human { .. }) && command.requested_lab_id.is_none() {
            return Err(ApplicationError::known_invalid(
                "required",
                "lab_id",
                "lab_id is required for human callers",
            ));
        }
        command.title = normalize_title(command.title)?;
        command.repos = normalize_repos(command.repos)?;
        command.authoring_pool = normalize_authoring_pool_ref(command.authoring_pool)?;
        let request_digest = session_request_digest(
            command.title.as_deref(),
            &command.repos,
            command.visible,
            command.authoring_pool.as_ref(),
        )?;
        let visible = command.visible;
        let principal = principal(caller);

        let preflight = session_attachments::preflight_create_public_session(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            command.requested_lab_id,
            &command.idempotency_key,
            &request_digest,
        )
        .await
        .map_err(application_store_error)?;
        if let Some(replay) = preflight.replay {
            return self
                .project_session_replay(caller, replay.session_id, true)
                .await;
        }

        let session_id = Uuid::new_v4();
        let authoring_compute_pool_id = match command.authoring_pool.as_ref() {
            Some((scope, name)) => Some(
                compute_pools::resolve_compute_pool_by_ref(
                    self.store.pool(),
                    preflight.authority.lab_id,
                    scope,
                    name,
                    preflight.authority.principal_user_id,
                )
                .await
                .map_err(application_store_error)?
                .id,
            ),
            None => None,
        };
        let title = command
            .title
            .unwrap_or_else(|| default_session_title(session_id));
        let attachments = self
            .compile_session_repos(preflight.authority.lab_id, &command.repos)
            .await?;
        let outcome = session_attachments::create_public_session(
            self.store.pool(),
            self.store.authorization(),
            CreatePublicSession {
                principal,
                lab_id: preflight.authority.lab_id,
                session_id,
                title,
                visible: command.visible,
                idempotency_key: command.idempotency_key,
                request_digest,
                authoring_compute_pool_id,
                attachments,
            },
        )
        .await
        .map_err(session_mutation_error)?;

        if should_publish_collection_invalidation(visible, outcome.idempotent_replay) {
            crate::session_notifications::publish_session_collection_invalidated(
                &self.runtime,
                preflight.authority.lab_id,
                outcome.session_id,
            );
        }
        if outcome.idempotent_replay {
            self.project_session_replay(caller, outcome.session_id, true)
                .await
        } else {
            resources::project_session(&self.store, outcome.session_id, outcome.principal_user_id)
                .await
                .map_err(unresolved_session_mutation_error)
        }
    }

    pub(crate) async fn add_session_repos(
        &self,
        caller: &RunCaller,
        mut command: AddSessionReposCommand,
    ) -> Result<SessionResource, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        command.repos = normalize_repos(command.repos)?;
        let request_digest = session_request_digest(None, &command.repos, false, None)?;
        let principal = principal(caller);

        let preflight = session_attachments::preflight_add_public_session_repos(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            command.session_id,
            &command.idempotency_key,
            &request_digest,
        )
        .await
        .map_err(application_store_error)?;
        if let Some(replay) = preflight.replay {
            return self
                .project_session_replay(caller, replay.session_id, false)
                .await;
        }
        if command.repos.is_empty() {
            return Err(ApplicationError::known_invalid(
                "required",
                "repos",
                "repos must contain at least one repository selection",
            ));
        }

        let attachments = self
            .compile_session_repos(preflight.authority.lab_id, &command.repos)
            .await?;
        let outcome = session_attachments::add_public_session_repos(
            self.store.pool(),
            self.store.authorization(),
            AddPublicSessionRepos {
                principal,
                session_id: command.session_id,
                idempotency_key: command.idempotency_key,
                request_digest,
                attachments,
            },
        )
        .await
        .map_err(session_mutation_error)?;

        if !outcome.idempotent_replay {
            crate::session_notifications::publish_user_session_collection_invalidated(
                &self.runtime,
                outcome.principal_user_id,
                preflight.authority.lab_id,
                outcome.session_id,
            );
        }
        if outcome.idempotent_replay {
            self.project_session_replay(caller, outcome.session_id, false)
                .await
        } else {
            resources::project_session(&self.store, outcome.session_id, outcome.principal_user_id)
                .await
                .map_err(unresolved_session_mutation_error)
        }
    }

    /// Re-authorize an accepted command replay and hydrate its historical
    /// caller-private projection under the same transaction. Replays bypass
    /// moving lifecycle admission, never current authority.
    pub(super) async fn project_session_replay(
        &self,
        caller: &RunCaller,
        session_id: Uuid,
        shared_mutation: bool,
    ) -> Result<SessionResource, ApplicationError> {
        resources::retry_session_projection(|| async {
            let principal = principal(caller);
            let mut tx = resources::begin_session_projection(self.store.pool())
                .await
                .map_err(unresolved_session_mutation_error)?;
            let authorized = if shared_mutation && principal.managed_agent_id().is_none() {
                session_api_authority::authorize_session_shared_mutation_tx(
                    &mut tx,
                    self.store.authorization(),
                    &principal,
                    session_id,
                )
                .await
            } else {
                session_api_authority::authorize_session_private_mutation_tx(
                    &mut tx,
                    self.store.authorization(),
                    &principal,
                    session_id,
                )
                .await
            }
            .map_err(application_store_error)
            .map_err(unresolved_session_mutation_error)?;
            let session = resources::project_session_tx(
                &mut tx,
                authorized.session_id,
                Some(authorized.authority.principal_user_id),
                true,
            )
            .await
            .map_err(unresolved_session_mutation_error)?;
            tx.commit()
                .await
                .map_err(super::application::store_error)
                .map_err(unresolved_session_mutation_error)?;
            Ok(session)
        })
        .await
    }

    async fn compile_session_repos(
        &self,
        lab_id: Uuid,
        repos: &[RequestedRepo],
    ) -> Result<Vec<SessionAttachmentAdmissionInput>, ApplicationError> {
        let mut inputs = Vec::with_capacity(repos.len());
        for repo in repos {
            let (workspace_id, resolved) =
                resources::workspace_id_for_repo(self.store.pool(), lab_id, &repo.canonical_ref)
                    .await?;
            if resolved.canonical_ref != repo.canonical_ref {
                return Err(ApplicationError::known_conflict(
                    "repo_identity_changed",
                    "Repository identity changed during Session admission",
                ));
            }
            inputs.push(SessionAttachmentAdmissionInput {
                attachment_id: Uuid::new_v4(),
                workspace_id,
                expected_repo_id: repo.canonical_ref.clone(),
                seed_branch_name: repo.branch_name.clone(),
                seed_commit_sha: None,
                branch_name: repo.branch_name.clone(),
            });
        }
        Ok(inputs)
    }
}

fn should_publish_collection_invalidation(visible: bool, idempotent_replay: bool) -> bool {
    visible && !idempotent_replay
}

fn normalize_title(title: Option<String>) -> Result<Option<String>, ApplicationError> {
    let Some(title) = title else {
        return Ok(None);
    };
    athena_core_control::normalize_session_title(&title)
        .map(Some)
        .map_err(|error| {
            ApplicationError::known_invalid("invalid_title", "title", error.to_string())
        })
}

fn normalize_repos(repos: Vec<RequestedRepo>) -> Result<Vec<RequestedRepo>, ApplicationError> {
    repos
        .into_iter()
        .enumerate()
        .map(|(index, repo)| {
            let canonical_ref = athena_core_control::normalize_repo_identity(&repo.canonical_ref);
            if canonical_ref.is_empty() {
                return Err(ApplicationError::known_invalid(
                    "invalid_repo_ref",
                    format!("repos[{index}].canonical_ref"),
                    "canonical_ref must identify a repository",
                ));
            }
            let branch_name = athena_core_control::repo_identity::canonicalize_branch_name(
                &repo.branch_name,
                Some("origin"),
            )
            .map_err(|error| {
                ApplicationError::known_invalid(
                    "invalid_branch",
                    format!("repos[{index}].branch_name"),
                    error.to_string(),
                )
            })?;
            Ok(RequestedRepo {
                canonical_ref,
                branch_name,
            })
        })
        .collect()
}

fn session_request_digest(
    title: Option<&str>,
    repos: &[RequestedRepo],
    visible: bool,
    authoring_pool: Option<&(String, String)>,
) -> Result<String, ApplicationError> {
    canonical_digest(serde_json::json!({
        "title": title,
        "visible": visible,
        "authoring_pool": authoring_pool.map(|(scope, name)| serde_json::json!({
            "scope": scope,
            "name": name,
        })),
        "repos": repos.iter().map(|repo| serde_json::json!({
            "canonical_ref": repo.canonical_ref,
            "branch_name": repo.branch_name,
        })).collect::<Vec<_>>(),
    }))
}

pub(super) fn normalize_authoring_pool_ref(
    authoring_pool: Option<(String, String)>,
) -> Result<Option<(String, String)>, ApplicationError> {
    let Some((scope, name)) = authoring_pool else {
        return Ok(None);
    };
    if !matches!(scope.as_str(), "personal" | "lab") {
        return Err(ApplicationError::known_invalid(
            "invalid_authoring_pool_scope",
            "authoring_pool.scope",
            "authoring_pool.scope must select personal or lab",
        ));
    }
    let name = name.trim();
    if name.is_empty() {
        return Err(ApplicationError::known_invalid(
            "invalid_authoring_pool_name",
            "authoring_pool.name",
            "authoring_pool.name must not be empty",
        ));
    }
    Ok(Some((scope, name.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hidden_or_replayed_session_creation_does_not_invalidate_visible_collection() {
        assert!(should_publish_collection_invalidation(true, false));
        assert!(!should_publish_collection_invalidation(false, false));
        assert!(!should_publish_collection_invalidation(true, true));
        assert!(!should_publish_collection_invalidation(false, true));
    }

    #[test]
    fn title_preserves_explicit_case_and_only_absence_selects_default() {
        assert_eq!(
            normalize_title(Some("  Candidate Search  ".to_string())).unwrap(),
            Some("Candidate Search".to_string()),
        );
        assert!(normalize_title(Some(" \n ".to_string())).is_err());
        assert_eq!(normalize_title(None).unwrap(), None);
    }

    #[test]
    fn repo_normalization_is_canonical_and_ordered() {
        let repos = normalize_repos(vec![
            RequestedRepo {
                canonical_ref: "HTTPS://github.com/acme/repo.git/".to_string(),
                branch_name: "origin/candidate".to_string(),
            },
            RequestedRepo {
                canonical_ref: "git@github.com:acme/repo.git".to_string(),
                branch_name: "main".to_string(),
            },
        ])
        .expect("normalized repos");
        assert_eq!(repos[0].canonical_ref, repos[1].canonical_ref);
        assert_eq!(repos[0].branch_name, "candidate");
        assert_eq!(repos[1].branch_name, "main");
    }

    #[test]
    fn digest_preserves_order_title_and_branch_intent() {
        let first = vec![
            RequestedRepo {
                canonical_ref: "github.com/acme/repo".to_string(),
                branch_name: "main".to_string(),
            },
            RequestedRepo {
                canonical_ref: "github.com/acme/repo".to_string(),
                branch_name: "candidate".to_string(),
            },
        ];
        let mut reversed = first.clone();
        reversed.reverse();
        assert_ne!(
            session_request_digest(Some("Search"), &first, true, None).unwrap(),
            session_request_digest(Some("Search"), &reversed, true, None).unwrap(),
        );
        assert_ne!(
            session_request_digest(Some("Search"), &first, true, None).unwrap(),
            session_request_digest(Some("search"), &first, true, None).unwrap(),
        );
        let mut changed_intent = first.clone();
        changed_intent[0].branch_name = "other".into();
        assert_ne!(
            session_request_digest(None, &first, true, None).unwrap(),
            session_request_digest(None, &changed_intent, true, None).unwrap(),
        );
        assert_ne!(
            session_request_digest(None, &first, true, None).unwrap(),
            session_request_digest(None, &first, false, None).unwrap(),
        );
        assert_ne!(
            session_request_digest(None, &first, true, None).unwrap(),
            session_request_digest(
                None,
                &first,
                true,
                Some(&("personal".to_string(), "default".to_string())),
            )
            .unwrap(),
        );
    }
}
