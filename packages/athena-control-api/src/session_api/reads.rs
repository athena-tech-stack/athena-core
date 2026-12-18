use athena_core_control_service::store::{
    session_api_authority::{self, SessionApiPrincipal},
    StoreError,
};

use crate::run_api::{ApplicationError, RunCaller};

use super::application::normalized_page_size;
use super::{
    page_token, resources, ListAgentsCommand, ListAgentsPage, SessionApplication, SessionOrigin,
    SessionResource,
};

pub(super) struct AgentContext {
    pub current: super::AgentResource,
    pub family: Vec<athena_core_control_service::store::agent_tree::Relative>,
}

impl SessionApplication {
    pub(super) async fn agent_context(
        &self,
        caller: &RunCaller,
    ) -> Result<AgentContext, ApplicationError> {
        let RunCaller::ManagedAgent(agent) = caller else {
            return Err(ApplicationError::known_forbidden(
                "Current Agent requires managed Agent execution",
            ));
        };
        resources::retry_session_projection(|| async {
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let authorized = session_api_authority::authorize_agent_read_tx(
                &mut tx,
                self.store.authorization(),
                &principal(caller),
                agent.agent_id,
            )
            .await
            .map_err(application_store_error)?;
            let current = resources::project_authorized_agent_tx(&mut tx, &authorized).await?;
            let family =
                athena_core_control_service::store::agent_tree::family_tx(&mut tx, agent.agent_id)
                    .await
                    .map_err(application_store_error)?;
            tx.commit().await.map_err(store_error)?;
            Ok(AgentContext { current, family })
        })
        .await
    }

    pub(crate) async fn list_direct_processes(
        &self,
        user_id: uuid::Uuid,
        session_id: uuid::Uuid,
        limit: i64,
        offset: i64,
    ) -> Result<super::application::SessionProcessPage, ApplicationError> {
        resources::retry_session_projection(|| async {
            if !(1..=100).contains(&limit) || offset < 0 {
                return Err(ApplicationError::known_invalid(
                    "invalid_page",
                    "page",
                    "limit must be between 1 and 100; offset must be nonnegative",
                ));
            }
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let authorized = session_api_authority::authorize_session_read_tx(
                &mut tx,
                self.store.authorization(),
                &SessionApiPrincipal::Human { user_id },
                session_id,
            )
            .await
            .map_err(application_store_error)?;
            let mut processes =
            athena_core_control_service::store::session_process_sessions::list_direct_for_actor_tx(
                &mut tx,
                authorized.session_id,
                authorized.authority.principal_user_id,
                limit + 1,
                offset,
            )
            .await
            .map_err(application_store_error)?;
            let has_more = processes.len() > limit as usize;
            processes.truncate(limit as usize);
            tx.commit().await.map_err(store_error)?;
            Ok(super::application::SessionProcessPage {
                processes,
                next_offset: has_more.then(|| offset.saturating_add(limit)),
            })
        })
        .await
    }

    pub(crate) async fn get_session(
        &self,
        caller: &RunCaller,
        session_id: uuid::Uuid,
    ) -> Result<SessionResource, ApplicationError> {
        resources::retry_session_projection(|| async {
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let authorized = session_api_authority::authorize_session_read_tx(
                &mut tx,
                self.store.authorization(),
                &principal(caller),
                session_id,
            )
            .await
            .map_err(application_store_error)?;
            let session = resources::project_session_tx(
                &mut tx,
                authorized.session_id,
                authorized
                    .can_view_private_state
                    .then_some(authorized.authority.principal_user_id),
                false,
            )
            .await?;
            tx.commit().await.map_err(store_error)?;
            Ok(session)
        })
        .await
    }

    pub(crate) async fn get_agent(
        &self,
        caller: &RunCaller,
        agent_id: uuid::Uuid,
    ) -> Result<super::AgentResource, ApplicationError> {
        resources::retry_session_projection(|| async {
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let authorized = session_api_authority::authorize_agent_historical_read_tx(
                &mut tx,
                self.store.authorization(),
                &principal(caller),
                agent_id,
            )
            .await
            .map_err(application_store_error)?;
            let agent = resources::project_authorized_agent_tx(&mut tx, &authorized).await?;
            tx.commit().await.map_err(store_error)?;
            Ok(agent)
        })
        .await
    }

    pub(crate) async fn get_origin_session(
        &self,
        caller: &RunCaller,
    ) -> Result<SessionOrigin, ApplicationError> {
        resources::retry_session_projection(|| async {
            let RunCaller::Action { action_match } = caller else {
                return Err(ApplicationError::known_forbidden(
                    "Origin Session is available only to attempt-scoped action callers",
                ));
            };
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let scope = session_api_authority::lock_action_scope_tx(&mut tx, action_match)
                .await
                .map_err(application_store_error)?;
            let session_id = scope.launch_session_id.ok_or_else(|| {
                ApplicationError::known_conflict(
                    "run_has_no_origin_session",
                    "The originating Run has no launch Session",
                )
            })?;
            let agent_id = scope.launch_transcript_id.ok_or_else(|| {
                ApplicationError::known_conflict(
                    "run_has_no_origin_agent",
                    "The originating Run has no launch Agent",
                )
            })?;
            let authorized = session_api_authority::authorize_action_origin_agent_historical_tx(
                &mut tx,
                self.store.authorization(),
                scope,
                session_id,
                agent_id,
            )
            .await
            .map_err(application_store_error)?;
            // A Session may be archived while one of its admitted Runs is still
            // executing. Exact immutable Run provenance remains authoritative in
            // that state; hydrate the historical Session with live authoring facts
            // deliberately unavailable rather than losing the origin.
            let session = resources::project_session_tx(
                &mut tx,
                authorized.session_id,
                Some(authorized.authority.principal_user_id),
                true,
            )
            .await?;
            let agent = resources::project_authorized_agent_tx(&mut tx, &authorized).await?;
            tx.commit().await.map_err(store_error)?;
            Ok(SessionOrigin { session, agent })
        })
        .await
    }

    pub(crate) async fn list_agents(
        &self,
        caller: &RunCaller,
        command: ListAgentsCommand,
    ) -> Result<ListAgentsPage, ApplicationError> {
        resources::retry_session_projection(|| async {
            let page_size = normalized_page_size(command.page_size)?;
            let principal = principal(caller);
            let mut tx = resources::begin_session_projection(self.store.pool()).await?;
            let authorized = session_api_authority::authorize_session_read_tx(
                &mut tx,
                self.store.authorization(),
                &principal,
                command.session_id,
            )
            .await
            .map_err(application_store_error)?;
            if command.include_unlisted {
                session_api_authority::authorize_lab_tx(
                    &mut tx,
                    self.store.authorization(),
                    &principal,
                    authorized.authority.lab_id,
                    athena_core_control::LabAction::ViewRuns,
                )
                .await
                .map_err(application_store_error)?;
            }
            let token_scope = match caller {
                RunCaller::Human { .. } | RunCaller::McpRepl(_) | RunCaller::ApiCredential(_) => {
                    page_token::AuthorityScope::Human
                }
                RunCaller::ManagedAgent(agent) => page_token::AuthorityScope::ManagedAgent {
                    agent_id: agent.agent_id,
                },
                RunCaller::Action { .. } => page_token::AuthorityScope::Action,
            };
            let before = page_token::decode(
                &command.page_token,
                &self.page_token_secret,
                command.session_id,
                authorized.authority.principal_user_id,
                &token_scope,
                command.include_unlisted,
            )?;
            let limit_plus_one = i64::try_from(page_size.saturating_add(1))
                .map_err(|_| ApplicationError::known_internal("Agent page size overflow"))?;
            let mut agents = resources::list_agents_before_tx(
                &mut tx,
                command.session_id,
                authorized.authority.principal_user_id,
                before,
                limit_plus_one,
                command.include_unlisted,
                principal.managed_agent_id(),
            )
            .await?;
            let has_more = agents.len() > page_size;
            if has_more {
                agents.truncate(page_size);
            }
            let next_page_token = if has_more {
                let last = agents
                    .last()
                    .expect("a page with another row has a last emitted Agent");
                page_token::encode(
                    &self.page_token_secret,
                    command.session_id,
                    authorized.authority.principal_user_id,
                    token_scope,
                    command.include_unlisted,
                    (last.created_at, last.id),
                )
            } else {
                String::new()
            };
            tx.commit().await.map_err(store_error)?;
            Ok(ListAgentsPage {
                agents,
                next_page_token,
            })
        })
        .await
    }
}

pub(crate) fn principal(caller: &RunCaller) -> SessionApiPrincipal {
    match caller {
        RunCaller::McpRepl(scope) => SessionApiPrincipal::McpRepl(scope.clone()),
        RunCaller::Human { user_id } => SessionApiPrincipal::Human { user_id: *user_id },
        RunCaller::ApiCredential(cred) => SessionApiPrincipal::ApiCredential(cred.clone()),
        RunCaller::Action { action_match } => SessionApiPrincipal::Action {
            action_match: action_match.clone(),
        },
        RunCaller::ManagedAgent(agent) => SessionApiPrincipal::ManagedAgent {
            agent_id: agent.agent_id,
            owner_user_id: agent.owner_user_id,
            lab_id: agent.lab_id,
            session_id: agent.session_id,
        },
    }
}

pub(crate) async fn requested_or_action_lab(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    principal: &SessionApiPrincipal,
    requested_lab_id: Option<uuid::Uuid>,
) -> Result<uuid::Uuid, ApplicationError> {
    match (principal, requested_lab_id) {
        (SessionApiPrincipal::McpRepl(scope), requested) => {
            scope
                .require_lab(requested.unwrap_or(scope.lab_id))
                .map_err(application_store_error)?;
            Ok(scope.lab_id)
        }
        (SessionApiPrincipal::Human { .. }, Some(lab_id)) => Ok(lab_id),
        (SessionApiPrincipal::Human { .. }, None) => Err(ApplicationError::known_invalid(
            "required",
            "lab_id",
            "lab_id is required for human callers",
        )),
        (SessionApiPrincipal::ApiCredential(cred), requested) => {
            let lab_id = requested.or(cred.lab_id).ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    "lab_id",
                    "lab_id is required for API key callers",
                )
            })?;
            if let Some(bound_lab) = cred.lab_id {
                if lab_id != bound_lab {
                    return Err(ApplicationError::known_forbidden(
                        "Lab API key cannot access a different lab",
                    ));
                }
            }
            Ok(lab_id)
        }
        (SessionApiPrincipal::Action { action_match }, requested) => {
            let scope = session_api_authority::lock_action_scope_tx(tx, action_match)
                .await
                .map_err(application_store_error)?;
            if requested.is_some_and(|lab_id| lab_id != scope.lab_id) {
                return Err(ApplicationError::known_forbidden(
                    "Action attempt cannot access a different lab",
                ));
            }
            Ok(scope.lab_id)
        }
        (SessionApiPrincipal::ManagedAgent { lab_id, .. }, requested) => {
            if requested.is_some_and(|req| req != *lab_id) {
                return Err(ApplicationError::known_forbidden(
                    "Managed agent cannot access a different lab",
                ));
            }
            Ok(*lab_id)
        }
    }
}

pub(super) fn application_store_error(error: StoreError) -> ApplicationError {
    super::application::application_store_error(error)
}

fn store_error(error: sqlx::Error) -> ApplicationError {
    super::application::store_error(error)
}
