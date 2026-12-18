// Request fingerprints retain their original `chat_id` byte label so a retry
// after the Agent cutover matches the durable idempotency ledger. This is not wire JSON.
//! Agent lifecycle and configuration application decisions.
//!
//! Idempotency preflight intentionally precedes moving model-access state.
//! The store then reacquires and retains exact human/action authority through
//! the durable mutation and ledger commit.

use athena_core_control_service::store::{
    lab_access,
    session_agent_config::{
        self, SetPublicAgentApprovalMode, SetPublicAgentMemoryNamespaces, SetPublicAgentModel,
        SetPublicAgentRole,
    },
    session_api_authority,
    session_lifecycle::{self, CreatePublicAgent, PublicAgentLifecycleCommand},
};

use crate::{
    run_api::{ApplicationError, RunCaller},
    turn_driver::model_access::{
        ConstructibleSessionModelScan, ConstructibleSessionModelSelectorScan,
    },
};

use super::{
    application::{
        application_store_error, canonical_digest, session_mutation_error,
        unresolved_session_mutation_error, validate_idempotency_key,
    },
    reads::principal,
    resources, AgentLifecycleReceipt, AgentModelSelection, AgentModelSelector, AgentResource,
    CloseAgentCommand, CreateAgentCommand, ResumeAgentCommand, SessionApplication,
    SetAgentApprovalModeCommand, SetAgentMemoryNamespacesCommand, SetAgentModelCommand,
    SetAgentRoleCommand,
};

const MAX_MODEL_SELECTOR_BYTES: usize = 255;

impl SessionApplication {
    pub(crate) async fn create_agent(
        &self,
        caller: &RunCaller,
        command: CreateAgentCommand,
    ) -> Result<AgentResource, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let model_selection = command
            .model_selection
            .map(normalize_model_selection)
            .transpose()?;
        let approval_mode = match caller {
            RunCaller::ManagedAgent(_) => command.approval_mode,
            _ => Some(command.approval_mode.unwrap_or_default()),
        };
        let memory_namespaces = command
            .memory_namespaces
            .map(athena_core_control::notes::normalize_memory_namespaces)
            .transpose()
            .map_err(|message| {
                ApplicationError::known_invalid(
                    "invalid_memory_namespaces",
                    "memory_namespaces",
                    message,
                )
            })?;
        let title =
            athena_core_control_service::store::session_agent_config::normalize_agent_title(
                command.title.as_deref(),
            )
            .map_err(|message| {
                ApplicationError::known_invalid("invalid_title", "title", message)
            })?;
        let controller_visible = match caller {
            RunCaller::Human { .. }
            | RunCaller::McpRepl(_)
            | RunCaller::ApiCredential(_)
            | RunCaller::ManagedAgent(_) => false,
            RunCaller::Action { .. } => command.controller_visible,
        };
        let mut payload = serde_json::json!({
            "session_id": command.session_id,
            "model_selection": model_selection_digest(model_selection.as_ref()),
            "approval_mode": approval_mode.map(|mode| mode.as_str()),
            "controller_visible": controller_visible,
        });
        if let Some(thinking) = &command.thinking {
            payload["thinking"] = serde_json::json!(thinking);
        }
        if let Some(authority) = &command.authority {
            payload["authority"] = serde_json::json!(authority);
        }
        if memory_namespaces.is_some() {
            payload["memory_namespaces"] = serde_json::json!(memory_namespaces);
        }
        if let Some(title) = &title {
            payload["title"] = serde_json::json!(title);
        }
        let request_digest = canonical_digest(payload)?;
        let principal = principal(caller);

        if let Some(replay) = session_lifecycle::preflight_create_public_agent(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            command.session_id,
            &command.idempotency_key,
            &request_digest,
        )
        .await
        .map_err(application_store_error)?
        {
            return resources::project_created_agent(replay)
                .map_err(unresolved_session_mutation_error);
        }

        let authorized = session_api_authority::authorize_session_read(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            command.session_id,
        )
        .await
        .map_err(application_store_error)?;
        let team_id = lab_access::lab_team_id(self.store.pool(), authorized.authority.lab_id)
            .await
            .map_err(application_store_error)?;
        let model_route_id = if principal.managed_agent_id().is_some() && model_selection.is_none()
        {
            None
        } else {
            Some(
                self.resolve_agent_model_route(
                    team_id,
                    authorized.authority.lab_id,
                    model_selection.as_ref(),
                )
                .await?,
            )
        };
        let outcome = session_lifecycle::create_public_agent(
            self.store.pool(),
            self.store.authorization(),
            CreatePublicAgent {
                principal,
                session_id: command.session_id,
                model_route_id,
                thinking: command.thinking,
                approval_mode,
                requested_authority: command.authority,
                memory_namespaces,
                title,
                controller_visible,
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                command.session_id,
                outcome.transcript.id,
            )
            .await;
            if let RunCaller::ManagedAgent(parent) = caller {
                crate::sessions_read::publish_session_state(
                    &self.store,
                    &self.gateway,
                    parent.session_id,
                    parent.agent_id,
                )
                .await;
            }
        }
        resources::project_created_agent(outcome).map_err(unresolved_session_mutation_error)
    }

    pub(crate) async fn set_agent_model(
        &self,
        caller: &RunCaller,
        command: SetAgentModelCommand,
    ) -> Result<AgentResource, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let model_selection = command
            .model_selection
            .map(normalize_model_selection)
            .transpose()?;
        if model_selection.is_none() && command.thinking.is_none() {
            return Err(ApplicationError::known_invalid(
                "required",
                "model_selection",
                "supply a model selection or thinking",
            ));
        }
        let mut payload = serde_json::json!({
            "chat_id": command.agent_id,
            "model_selection": model_selection.as_ref().map(|s| model_selection_digest(Some(s))),
        });
        if let Some(thinking) = &command.thinking {
            payload["thinking"] = serde_json::json!(thinking);
        }
        let request_digest = canonical_digest(payload)?;
        let principal = principal(caller);
        let model_route_id = if let Some(selection) = model_selection {
            if let Some(replay) = session_agent_config::preflight_public_agent_config(
                self.store.pool(),
                self.store.authorization(),
                &principal,
                command.agent_id,
                "set_agent_model",
                &command.idempotency_key,
                &request_digest,
            )
            .await
            .map_err(application_store_error)?
            {
                debug_assert!(replay.idempotent_replay);
                return self.project_agent_mutation(caller, command.agent_id).await;
            }

            // The preflight above owns lifecycle admission. This second read is
            // authority-only so a concurrent close is classified by the final
            // mutation fence instead of being collapsed into NotFound here.
            let authorized = session_api_authority::authorize_agent_historical_read(
                self.store.pool(),
                self.store.authorization(),
                &principal,
                command.agent_id,
            )
            .await
            .map_err(application_store_error)?;
            let team_id = lab_access::lab_team_id(self.store.pool(), authorized.authority.lab_id)
                .await
                .map_err(application_store_error)?;
            Some(
                self.resolve_agent_model_route(
                    team_id,
                    authorized.authority.lab_id,
                    Some(&selection),
                )
                .await?,
            )
        } else {
            None
        };
        let outcome = session_agent_config::set_public_agent_model(
            self.store.pool(),
            self.store.authorization(),
            SetPublicAgentModel {
                principal,
                agent_id: command.agent_id,
                model_route_id,
                thinking: command.thinking,
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                outcome.session_id,
                command.agent_id,
            )
            .await;
        }
        self.project_agent_mutation(caller, command.agent_id).await
    }

    pub(crate) async fn rename_agent(
        &self,
        caller: &RunCaller,
        command: super::RenameAgentCommand,
    ) -> Result<(), ApplicationError> {
        session_agent_config::rename_public_agent(
            self.store.pool(),
            self.store.authorization(),
            session_agent_config::RenamePublicAgent {
                principal: principal(caller),
                lab_id: command.lab_id,
                session_id: command.session_id,
                agent_id: command.agent_id,
                title: command.title,
            },
        )
        .await
        .map_err(session_mutation_error)
    }

    pub(crate) async fn set_agent_approval_mode(
        &self,
        caller: &RunCaller,
        command: SetAgentApprovalModeCommand,
    ) -> Result<AgentResource, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
            "approval_mode": command.approval_mode.as_str(),
        }))?;
        let principal = principal(caller);
        let outcome = session_agent_config::set_public_agent_approval_mode(
            self.store.pool(),
            self.store.authorization(),
            SetPublicAgentApprovalMode {
                principal,
                agent_id: command.agent_id,
                approval_mode: command.approval_mode.as_str().to_string(),
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                outcome.session_id,
                command.agent_id,
            )
            .await;
        }
        self.project_agent_mutation(caller, command.agent_id).await
    }

    pub(crate) async fn set_agent_role(
        &self,
        caller: &RunCaller,
        command: SetAgentRoleCommand,
    ) -> Result<AgentResource, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
            "authority": command.authority,
        }))?;
        let principal = principal(caller);
        let outcome = session_agent_config::set_public_agent_role(
            self.store.pool(),
            self.store.authorization(),
            SetPublicAgentRole {
                principal,
                agent_id: command.agent_id,
                authority: command.authority,
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                outcome.session_id,
                command.agent_id,
            )
            .await;
        }
        self.project_agent_mutation(caller, command.agent_id).await
    }

    pub(crate) async fn set_agent_memory_namespaces(
        &self,
        caller: &RunCaller,
        command: SetAgentMemoryNamespacesCommand,
    ) -> Result<AgentResource, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let memory_namespaces = command
            .memory_namespaces
            .map(athena_core_control::notes::normalize_memory_namespaces)
            .transpose()
            .map_err(|message| {
                ApplicationError::known_invalid(
                    "invalid_memory_namespaces",
                    "memory_namespaces",
                    message,
                )
            })?;
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
            "memory_namespaces": memory_namespaces,
        }))?;
        let principal = principal(caller);
        let outcome = session_agent_config::set_public_agent_memory_namespaces(
            self.store.pool(),
            self.store.authorization(),
            SetPublicAgentMemoryNamespaces {
                principal,
                agent_id: command.agent_id,
                memory_namespaces,
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                outcome.session_id,
                command.agent_id,
            )
            .await;
        }
        self.project_agent_mutation(caller, command.agent_id).await
    }

    pub(crate) async fn close_agent(
        &self,
        caller: &RunCaller,
        command: CloseAgentCommand,
    ) -> Result<AgentLifecycleReceipt, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
        }))?;
        let outcome = session_lifecycle::close_public_agent(
            self.store.pool(),
            self.store.authorization(),
            PublicAgentLifecycleCommand {
                principal: principal(caller),
                agent_id: command.agent_id,
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_error)?;
        if !outcome.idempotent_replay {
            for closed_id in &outcome.closed_agent_ids {
                match athena_runtime_plane::session_stream_payload_from_value(serde_json::json!({
                    "deleted": {"agentId": closed_id.to_string()},
                })) {
                    Ok(payload) => {
                        self.gateway
                            .publish_session_payload(*closed_id, payload)
                            .await
                    }
                    Err(error) => tracing::error!(
                        agent_id = %closed_id,
                        %error,
                        "canonical Agent-close stream payload was rejected"
                    ),
                }
            }
            if let Some((parent_session_id, parent_id)) = outcome.parent {
                crate::sessions_read::publish_session_state(
                    &self.store,
                    &self.gateway,
                    parent_session_id,
                    parent_id,
                )
                .await;
            }
        }
        Ok(AgentLifecycleReceipt {
            agent_id: outcome.agent_id,
        })
    }

    pub(crate) async fn resume_agent(
        &self,
        caller: &RunCaller,
        command: ResumeAgentCommand,
    ) -> Result<AgentLifecycleReceipt, ApplicationError> {
        validate_idempotency_key(&command.idempotency_key)?;
        let request_digest = canonical_digest(serde_json::json!({
            "chat_id": command.agent_id,
        }))?;
        let outcome = session_lifecycle::resume_public_agent(
            self.store.pool(),
            self.store.authorization(),
            PublicAgentLifecycleCommand {
                principal: principal(caller),
                agent_id: command.agent_id,
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_error)?;
        if outcome.changed && !outcome.idempotent_replay {
            crate::sessions_read::publish_session_state(
                &self.store,
                &self.gateway,
                outcome.session_id,
                command.agent_id,
            )
            .await;
            if let Some((parent_session_id, parent_id)) = outcome.parent {
                crate::sessions_read::publish_session_state(
                    &self.store,
                    &self.gateway,
                    parent_session_id,
                    parent_id,
                )
                .await;
            }
            crate::turn_driver::notify_transcript_scheduler(&self.runtime);
        }
        Ok(AgentLifecycleReceipt {
            agent_id: outcome.agent_id,
        })
    }

    /// Hydrate an accepted mutation or replay while holding current caller
    /// authority. Ended Agents and archived Sessions remain replayable, but
    /// membership removal or action-attempt turnover fails closed.
    async fn project_agent_mutation(
        &self,
        caller: &RunCaller,
        agent_id: uuid::Uuid,
    ) -> Result<AgentResource, ApplicationError> {
        resources::retry_session_projection(|| async {
            let principal = principal(caller);
            let mut tx = resources::begin_session_projection(self.store.pool())
                .await
                .map_err(unresolved_session_mutation_error)?;
            let authorized = session_api_authority::authorize_agent_mutation_tx(
                &mut tx,
                self.store.authorization(),
                &principal,
                agent_id,
            )
            .await
            .map_err(application_store_error)
            .map_err(unresolved_session_mutation_error)?;
            let agent = resources::project_authorized_agent_tx(&mut tx, &authorized)
                .await
                .map_err(unresolved_session_mutation_error)?;
            tx.commit()
                .await
                .map_err(super::application::store_error)
                .map_err(unresolved_session_mutation_error)?;
            Ok(agent)
        })
        .await
    }

    async fn resolve_agent_model_route(
        &self,
        team_id: uuid::Uuid,
        lab_id: uuid::Uuid,
        selection: Option<&AgentModelSelection>,
    ) -> Result<uuid::Uuid, ApplicationError> {
        match selection {
            Some(AgentModelSelection::ExactRoute(model_route_id)) => {
                let model_route_id = *model_route_id;
                self.require_model_route(team_id, lab_id, model_route_id).await?;
                Ok(model_route_id)
            }
            Some(AgentModelSelection::Selector(selector)) => {
                match crate::turn_driver::model_access::select_constructible_session_model_by_selector(
                    self.store.pool(),
                    self.credential_cipher.as_deref(),
                    &self.inference,
                    team_id,
                    &selector.model_key,
                    selector.connection_name.as_deref(),
                )
                .await
                .map_err(super::application::store_error)?
                {
                    ConstructibleSessionModelSelectorScan::Selected(selection) => {
                        Ok(selection.model_route_id)
                    }
                    ConstructibleSessionModelSelectorScan::NoMatchingRoute => {
                        let connection = selector
                            .connection_name
                            .as_deref()
                            .map(|name| format!("connection {name:?}"))
                            .unwrap_or_else(|| "the platform connection".to_string());
                        return Err(ApplicationError::known_invalid(
                            "model_unavailable",
                            "model_selector",
                            format!(
                                "Model {:?} is not exposed by {connection}",
                                selector.model_key
                            ),
                        ))
                    }
                    ConstructibleSessionModelSelectorScan::RouteUnavailable => {
                        Err(ApplicationError::known_invalid(
                            "model_unavailable",
                            "model_selector",
                            format!(
                                "Model {:?} is not configured for Agent execution",
                                selector.model_key
                            ),
                        ))
                    }
                }
            }
            None => match crate::turn_driver::model_access::select_constructible_session_model(
                self.store.pool(),
                self.credential_cipher.as_deref(),
                &self.inference,
                team_id,
            )
            .await
            .map_err(super::application::store_error)?
            {
                ConstructibleSessionModelScan::Selected(selection) => Ok(selection.model_route_id),
                ConstructibleSessionModelScan::NoActiveCandidates => {
                    Err(ApplicationError::known_invalid(
                        "no_active_models",
                        "model_route_id",
                        "No active Agent models are available",
                    ))
                }
                ConstructibleSessionModelScan::NoConstructibleCandidates => {
                    Err(ApplicationError::known_invalid(
                        "no_configured_models",
                        "model_route_id",
                        "No configured Agent model is available",
                    ))
                }
            },
        }
    }

    async fn require_model_route(
        &self,
        team_id: uuid::Uuid,
        lab_id: uuid::Uuid,
        model_route_id: uuid::Uuid,
    ) -> Result<(), ApplicationError> {
        let constructible = crate::turn_driver::model_access::model_route_is_constructible(
            self.store.pool(),
            self.credential_cipher.as_deref(),
            &self.inference,
            team_id,
            Some(lab_id),
            model_route_id,
        )
        .await
        .map_err(super::application::store_error)?;
        if !constructible {
            return Err(ApplicationError::known_invalid(
                "model_unavailable",
                "model_route_id",
                format!("Agent model route {model_route_id} is not configured for execution"),
            ));
        }
        Ok(())
    }
}

fn normalize_model_selection(
    selection: AgentModelSelection,
) -> Result<AgentModelSelection, ApplicationError> {
    let AgentModelSelection::Selector(selector) = selection else {
        return Ok(selection);
    };
    let model_key = normalize_selector_text("model_selector.model_key", selector.model_key)?;
    let connection_name = selector
        .connection_name
        .map(|value| normalize_selector_text("model_selector.connection_name", value))
        .transpose()?;
    Ok(AgentModelSelection::Selector(AgentModelSelector {
        model_key,
        connection_name,
    }))
}

fn normalize_selector_text(field: &'static str, value: String) -> Result<String, ApplicationError> {
    let value = value.trim();
    if value.is_empty() || value.len() > MAX_MODEL_SELECTOR_BYTES || value.as_bytes().contains(&0) {
        return Err(ApplicationError::known_invalid(
            "invalid_model_selector",
            field,
            format!("{field} must be non-empty, NUL-free, and at most 255 bytes"),
        ));
    }
    Ok(value.to_string())
}

fn model_selection_digest(selection: Option<&AgentModelSelection>) -> serde_json::Value {
    match selection {
        None => serde_json::json!({"kind": "default"}),
        Some(AgentModelSelection::ExactRoute(model_route_id)) => serde_json::json!({
            "kind": "route",
            "model_route_id": model_route_id,
        }),
        Some(AgentModelSelection::Selector(selector)) => serde_json::json!({
            "kind": "selector",
            "model_key": selector.model_key,
            "connection_name": selector.connection_name.as_ref().map(|name| name.to_lowercase()),
        }),
    }
}
