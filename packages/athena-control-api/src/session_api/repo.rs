//! Exact-commit branch creation composes the existing authority and replay boundary.

use athena_core_control::{normalize_repo_identity, repo_identity::canonicalize_branch_name};
use athena_core_control_service::store::{
    authoring_context, session_api_authority,
    session_idempotency::{self, LedgerIdentity},
    PgCoreControlStore, StoreError,
};

use super::{
    application::{
        application_store_error, canonical_digest, session_mutation_error, store_error,
        validate_idempotency_key,
    },
    reads::{principal, requested_or_action_lab},
    resources,
};
use crate::run_api::{ApplicationError, RunCaller};

use athena_runtime_plane_service::state::RuntimePlaneState;
use uuid::Uuid;

#[derive(Clone)]
pub struct RepoApplication {
    pub(super) store: PgCoreControlStore,
    pub(super) runtime: RuntimePlaneState,
    pub(super) response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
}

impl RepoApplication {
    pub fn new(
        store: PgCoreControlStore,
        runtime: RuntimePlaneState,
        response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    ) -> Self {
        Self {
            store,
            runtime,
            response_waiters,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct RepoResource {
    pub canonical_ref: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RequestedRepo {
    pub canonical_ref: String,
    pub branch_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GetRepoCommand {
    pub requested_lab_id: Option<Uuid>,
    pub canonical_ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreateRepoBranchCommand {
    pub requested_lab_id: Option<Uuid>,
    pub canonical_ref: String,
    pub name: String,
    pub from_commit: String,
    pub from_branch: Option<String>,
    pub idempotency_key: String,
}

impl RepoApplication {
    pub(crate) async fn create_repo_branch(
        &self,
        caller: &RunCaller,
        command: CreateRepoBranchCommand,
    ) -> Result<RequestedRepo, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let canonical_ref = normalize_repo_identity(&command.canonical_ref);
        if canonical_ref.is_empty() {
            return Err(ApplicationError::known_invalid(
                "invalid_repo_ref",
                "canonical_ref",
                "Repository identity is required",
            ));
        }
        // Match existing session selection normalization so the returned branch selects itself.
        let branch_name =
            canonicalize_branch_name(&command.name, Some("origin")).map_err(|error| {
                ApplicationError::known_invalid("invalid_branch", "name", error.to_string())
            })?;
        if branch_name.len() > 255 {
            return Err(ApplicationError::known_invalid(
                "invalid_branch",
                "name",
                "Branch name exceeds 255 bytes",
            ));
        }
        let commit = command.from_commit.as_str();
        let from_branch = command
            .from_branch
            .as_deref()
            .map(|branch| {
                canonicalize_branch_name(branch, Some("origin")).map_err(|error| {
                    ApplicationError::known_invalid(
                        "invalid_branch",
                        "from_branch",
                        error.to_string(),
                    )
                })
            })
            .transpose()?;
        if commit.is_empty() == from_branch.is_none() {
            return Err(ApplicationError::known_invalid(
                "invalid_branch_source",
                "source",
                "Supply exactly one of from_commit or from_branch",
            ));
        }
        if from_branch.is_none()
            && (commit.len() != 40
                || !commit
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        {
            return Err(ApplicationError::known_invalid(
                "invalid_commit",
                "from_commit",
                "from_commit must be an exact 40-character lowercase commit id",
            ));
        }
        let digest = canonical_digest(serde_json::json!({
            "canonical_ref": canonical_ref, "name": branch_name, "from_commit": commit, "from_branch": from_branch,
        }))?;
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        let authority = session_api_authority::authorize_requested_lab_shared_mutation_tx(
            &mut tx,
            self.store.authorization(),
            &principal(caller),
            command.requested_lab_id,
        )
        .await
        .map_err(application_store_error)?;
        let scope =
            session_idempotency::mutation_scope(&authority, format!("lab:{}", authority.lab_id));
        let identity = LedgerIdentity {
            key: &command.idempotency_key,
            command_kind: "repo.create_branch",
            command_scope: &scope,
            lab_id: authority.lab_id,
            principal_user_id: authority.principal_user_id,
            request_digest: &digest,
        };
        if let Some(replay) = session_idempotency::lock_and_replay_tx(&mut tx, &identity)
            .await
            .map_err(application_store_error)?
        {
            tx.commit()
                .await
                .map_err(StoreError::from)
                .map_err(application_store_error)?;
            return Ok(replay);
        }
        let (workspace_id, _) =
            resources::workspace_id_for_repo_tx(&mut tx, authority.lab_id, &canonical_ref).await?;
        let commit = if let Some(source_branch) = from_branch.as_deref() {
            sqlx::query_scalar!(
                "SELECT commit_sha FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
                authority.lab_id, canonical_ref, source_branch
            ).fetch_optional(&mut *tx).await.map_err(StoreError::from).map_err(application_store_error)?
                .ok_or_else(|| ApplicationError::known_missing("published_branch_not_found", format!("Published branch {source_branch} was not found")))?
        } else {
            commit.to_owned()
        };
        authoring_context::create_published_branch_tx(
            &mut tx,
            workspace_id,
            authority.lab_id,
            &canonical_ref,
            &branch_name,
            &commit,
            from_branch.as_deref(),
        )
        .await
        .map_err(application_store_error)?;
        let selection = RequestedRepo {
            canonical_ref,
            branch_name,
        };
        session_idempotency::record_tx(&mut tx, &identity, &selection)
            .await
            .map_err(application_store_error)?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(session_mutation_error)?;
        Ok(selection)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RepoBranchSource {
    Published,
    Origin,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct RepoBranch {
    pub name: String,
    pub commit_sha: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct RepoBranches {
    pub source: RepoBranchSource,
    pub branches: Vec<RepoBranch>,
}

impl RepoApplication {
    pub(crate) async fn list_repo_branches(
        &self,
        caller: &RunCaller,
        command: super::GetRepoCommand,
        source: RepoBranchSource,
    ) -> Result<RepoBranches, ApplicationError> {
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        let principal = principal(caller);
        let lab_id =
            super::reads::requested_or_action_lab(&mut tx, &principal, command.requested_lab_id)
                .await?;
        let authority = session_api_authority::authorize_lab_read_tx(
            &mut tx,
            self.store.authorization(),
            &principal,
            lab_id,
        )
        .await
        .map_err(application_store_error)?;
        let (workspace_id, repo) =
            resources::workspace_id_for_repo_tx(&mut tx, lab_id, &command.canonical_ref).await?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(application_store_error)?;
        let heads = match source {
            RepoBranchSource::Published => {
                crate::workspaces_control::published_repo_branches(
                    &self.store,
                    lab_id,
                    Some(&repo.canonical_ref),
                )
                .await?
            }
            RepoBranchSource::Origin => {
                let endpoint =
                    crate::workspaces_control::connected_repository_endpoint_for_user_application(
                        &self.store,
                        &self.runtime,
                        lab_id,
                        workspace_id,
                        authority.principal_user_id,
                    )
                    .await?;
                crate::workspaces_control::origin_repo_branches(
                    &self.runtime,
                    &self.response_waiters,
                    endpoint,
                    workspace_id,
                )
                .await?
            }
        };
        Ok(RepoBranches {
            source,
            branches: heads
                .into_iter()
                .map(|(name, commit_sha)| RepoBranch { name, commit_sha })
                .collect(),
        })
    }
}

impl RepoApplication {
    pub(crate) async fn list_repos(
        &self,
        caller: &RunCaller,
        requested_lab_id: Option<Uuid>,
    ) -> Result<Vec<RepoResource>, ApplicationError> {
        let principal = principal(caller);
        let mut tx = self.store.pool().begin().await.map_err(store_error)?;
        let lab_id = requested_or_action_lab(&mut tx, &principal, requested_lab_id).await?;
        session_api_authority::authorize_lab_tx(
            &mut tx,
            self.store.authorization(),
            &principal,
            lab_id,
            athena_core_control::LabAction::ViewWorkspaces,
        )
        .await
        .map_err(application_store_error)?;
        let repos = resources::repos_in_lab_tx(&mut tx, lab_id).await?;
        tx.commit().await.map_err(store_error)?;
        Ok(repos)
    }

    pub(crate) async fn get_repo(
        &self,
        caller: &RunCaller,
        command: GetRepoCommand,
    ) -> Result<RepoResource, ApplicationError> {
        let principal = principal(caller);
        let mut tx = self.store.pool().begin().await.map_err(store_error)?;
        let lab_id = requested_or_action_lab(&mut tx, &principal, command.requested_lab_id).await?;
        session_api_authority::authorize_lab_read_tx(
            &mut tx,
            self.store.authorization(),
            &principal,
            lab_id,
        )
        .await
        .map_err(application_store_error)?;
        let repo = resources::repo_in_lab_tx(&mut tx, lab_id, &command.canonical_ref).await?;
        tx.commit().await.map_err(store_error)?;
        Ok(repo)
    }
}
