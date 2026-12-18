//! Transport-neutral resource tool execution. Managed turns and external calls
//! share dispatch, output contracts, operation guards, and execution capacity.

use crate::{
    config::WebSearchConfig, edition::EditionExtension,
    endpoint_transport::EndpointResponseWaiters, run_api::launch::RunLaunchServices,
    ApplicationError,
};
use athena_core_control::{
    tool_call_required_lab_action, FailureKind, SessionAttachmentRoute, ToolInvocationMeta,
    ToolMutationTier, ToolSurface,
};
use athena_core_control_service::store::PgCoreControlStore;
use athena_runtime_plane_service::state::RuntimePlaneState;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) const REPO_TOOL_NAMES: &[&str] = &[
    "apply_patch",
    "athena_attachment_git",
    "athena_place_session_attachment",
];

pub(crate) const CONTROL_TOOL_NAMES: &[&str] = &[
    "athena_note",
    "athena_link",
    "athena_people",
    "athena_assignable_roles",
    "athena_inspector",
    "athena_skill",
    "athena_compute",
    "athena_compute_pool",
    "athena_credential",
    "athena_list_model_routes",
    "athena_run_profile",
    "athena_run_get",
    "athena_get_discovery",
    "athena_web",
    "athena_run_plan",
    "athena_list_image_specs",
    "athena_image_build",
    "athena_code_bundle",
    "athena_publish_commit",
    "athena_run_control",
    "athena_node_control",
    "athena_artifact",
    "athena_observe",
    "athena_gate_get",
    "athena_create_gate",
    "athena_gate_control",
];

/// Resolved by an authenticated adapter; user input never supplies lab facts
/// for a Session independently of the authorized Session resource.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ToolScope {
    Global,
    Lab { lab_id: Uuid },
    Session { lab_id: Uuid, session_id: Uuid },
}

impl ToolScope {
    pub(crate) fn lab(self) -> Result<Uuid, ApplicationError> {
        match self {
            Self::Lab { lab_id } | Self::Session { lab_id, .. } => Ok(lab_id),
            Self::Global => Err(ApplicationError::known_invalid(
                "missing_tool_scope",
                "lab_id",
                "This operation requires a lab or Session",
            )),
        }
    }
    pub(crate) fn session(self) -> Result<Uuid, ApplicationError> {
        self.session_id().ok_or_else(|| {
            ApplicationError::known_invalid(
                "missing_tool_scope",
                "session_id",
                "This operation requires a Session",
            )
        })
    }
    pub(crate) fn session_id(self) -> Option<Uuid> {
        match self {
            Self::Session { session_id, .. } => Some(session_id),
            _ => None,
        }
    }
}

/// Typed execution principal carried into `ToolApplication`.
///
/// Distinguishes human callers, managed Agents, and non-human `LabCredential`
/// service principals so human-private operations fail closed for credentials.
#[derive(Debug, Clone)]
pub(crate) enum ToolPrincipal {
    Human {
        user_id: Uuid,
        grant: Option<crate::auth::mcp_repl::McpGrant>,
    },
    Agent {
        user_id: Uuid,
        agent_id: Uuid,
    },
    LabCredential(Box<athena_core_control_service::store::rbac::AuthenticatedApiCredential>),
}

impl ToolPrincipal {
    /// The same live grant gates both approval admission and execution.
    pub(crate) async fn authorize_tool(
        &self,
        store: &PgCoreControlStore,
        scope: ToolScope,
        name: &str,
        input: &Value,
    ) -> Result<(), ApplicationError> {
        if let (Some(_), Some(action)) =
            (self.agent_id(), tool_call_required_lab_action(name, input))
        {
            self.require_lab_action(store, scope.lab()?, action).await?;
        }
        if name == "athena_run_plan"
            && input["action"] == "prepare_and_start"
            && crate::code_publication::PublicationOptions::from_input(input)?.upload_code_bundle
        {
            self.require_lab_action(
                store,
                scope.lab()?,
                athena_core_control::LabAction::PublishCode,
            )
            .await?;
        }
        Ok(())
    }

    async fn require_lab_action(
        &self,
        store: &PgCoreControlStore,
        lab_id: Uuid,
        action: athena_core_control::LabAction,
    ) -> Result<(), ApplicationError> {
        use athena_core_control_service::store::{rbac, StoreError};
        match self {
            Self::Human { user_id, .. } => {
                store
                    .authorize_lab_action(lab_id, *user_id, action)
                    .await
                    .map_err(ApplicationError::known_from_store_error)?;
            }
            Self::Agent { agent_id, .. } => {
                store
                    .authorize_agent_action(lab_id, *agent_id, action)
                    .await
                    .map_err(ApplicationError::known_from_store_error)?;
            }
            Self::LabCredential(credential) => {
                let mut tx = store
                    .pool()
                    .begin()
                    .await
                    .map_err(StoreError::from)
                    .map_err(ApplicationError::known_from_store_error)?;
                rbac::authorize_credential_lab_action_tx(
                    &mut tx,
                    store.authorization(),
                    credential.id,
                    lab_id,
                    action,
                )
                .await
                .map_err(ApplicationError::known_from_store_error)?;
                tx.commit()
                    .await
                    .map_err(StoreError::from)
                    .map_err(ApplicationError::known_from_store_error)?;
            }
        }
        Ok(())
    }

    pub(crate) fn require_human_user_id(&self) -> Result<Uuid, ApplicationError> {
        match self {
            Self::Human { user_id, .. } | Self::Agent { user_id, .. } => Ok(*user_id),
            Self::LabCredential(_) => Err(ApplicationError::known_forbidden(
                "This operation requires a human principal",
            )),
        }
    }

    pub(crate) fn human_user_id(&self) -> Option<Uuid> {
        match self {
            Self::Human { user_id, .. } | Self::Agent { user_id, .. } => Some(*user_id),
            Self::LabCredential(_) => None,
        }
    }

    /// Returns the human user ID or, for an already-authorized non-human
    /// `LabCredential`, its creator attribution UUID for downstream lab
    /// adapters that have already passed credential-role authorization and
    /// strict lab pinning.
    pub(crate) fn lab_scoped_actor_user_id(&self) -> Uuid {
        match self {
            Self::Human { user_id, .. } | Self::Agent { user_id, .. } => *user_id,
            Self::LabCredential(credential) => credential.created_by_user_id,
        }
    }

    pub(crate) fn agent_id(&self) -> Option<Uuid> {
        match self {
            Self::Agent { agent_id, .. } => Some(*agent_id),
            Self::Human { .. } | Self::LabCredential(_) => None,
        }
    }

    pub(crate) fn pinned_lab_id(&self) -> Option<Uuid> {
        match self {
            Self::LabCredential(credential) => credential.lab_id,
            Self::Human { .. } | Self::Agent { .. } => None,
        }
    }
}

pub(crate) struct ResourceToolRequest {
    pub command_id: Uuid,
    pub principal: ToolPrincipal,
    pub scope: ToolScope,
    pub transcript_id: Option<Uuid>,
    pub surface: ToolSurface,
    pub tool_name: String,
    pub tool_input: Value,
    pub invocation_meta: ToolInvocationMeta,
    pub attachment_route: Option<SessionAttachmentRoute>,
    pub attachment_snapshot: Vec<SessionAttachmentRoute>,
    pub cancellation: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct ToolApplication {
    pub(crate) store: PgCoreControlStore,
    pub(crate) auth: crate::auth::AuthConfig,
    event_cursor_secret: Arc<str>,
    pub(crate) runtime: RuntimePlaneState,
    pub(crate) waiters: EndpointResponseWaiters,
    pub(super) edition: EditionExtension,
    pub(crate) launch_services: RunLaunchServices,
    web_search: WebSearchConfig,
    pub(crate) permits: Arc<Semaphore>,
    managed_upload_url_expiry: std::time::Duration,
    data_plane: crate::data_plane::DataPlaneState,
    pub(crate) sessions: crate::session_api::SessionApplication,
    repos: crate::session_api::RepoApplication,
    pub(crate) references: crate::references::ReferenceService,
}

impl ToolApplication {
    pub(crate) fn new(
        launch_services: RunLaunchServices,
        auth: crate::auth::AuthConfig,
        event_cursor_secret: Arc<str>,
        sessions: crate::session_api::SessionApplication,
        web_search: WebSearchConfig,
        capacity: usize,
        managed_upload_url_expiry: std::time::Duration,
        data_plane: crate::data_plane::DataPlaneState,
        urls: athena_core_control::references::ReferenceUrls,
    ) -> Result<Self, String> {
        if capacity == 0 {
            return Err("session tool execution capacity must be positive".to_string());
        }
        Ok(Self {
            references: crate::references::ReferenceService::new(
                launch_services.store.clone(),
                urls,
            ),
            store: launch_services.store.clone(),
            auth,
            event_cursor_secret,
            runtime: launch_services.runtime.clone(),
            sessions,
            repos: crate::session_api::RepoApplication::new(
                launch_services.store.clone(),
                launch_services.runtime.clone(),
                launch_services.response_waiters.clone(),
            ),
            waiters: launch_services.response_waiters.clone(),
            edition: launch_services.edition.clone(),
            launch_services,
            web_search,
            permits: Arc::new(Semaphore::new(capacity)),
            managed_upload_url_expiry,
            data_plane,
        })
    }

    #[cfg(test)]
    pub(crate) fn event_cursor_secret(&self) -> &str {
        &self.event_cursor_secret
    }

    pub(crate) async fn acquire(&self) -> Result<OwnedSemaphorePermit, ApplicationError> {
        let permits = self.permits.clone();
        match permits.clone().try_acquire_owned() {
            Ok(permit) => Ok(permit),
            Err(TryAcquireError::NoPermits) => {
                let waiting = crate::edge::middleware::metrics::waiting_tool_execution();
                let permit = permits.acquire_owned().await;
                drop(waiting);
                permit.map_err(|_| executor_closed())
            }
            Err(TryAcquireError::Closed) => Err(executor_closed()),
        }
    }

    pub(crate) async fn execute_resource(
        &self,
        request: ResourceToolRequest,
    ) -> Result<Value, ApplicationError> {
        let ResourceToolRequest {
            command_id,
            principal,
            scope,
            transcript_id,
            surface,
            tool_name,
            tool_input,
            invocation_meta,
            mut attachment_route,
            mut attachment_snapshot,
            cancellation,
        } = request;
        super::require_not_cancelled(&cancellation)?;
        if let Some(pinned_lab) = principal.pinned_lab_id() {
            if let Ok(resolved_lab) = scope.lab() {
                if resolved_lab != pinned_lab {
                    return Err(ApplicationError::known_forbidden(
                        "Lab credential cannot target a different lab",
                    ));
                }
            }
            if let Some(explicit) = tool_input
                .get("lab_id")
                .and_then(Value::as_str)
                .and_then(|id| Uuid::parse_str(id).ok())
            {
                if explicit != pinned_lab {
                    return Err(ApplicationError::known_forbidden(
                        "Lab credential cannot target a different lab",
                    ));
                }
            }
        }
        principal
            .authorize_tool(&self.store, scope, &tool_name, &tool_input)
            .await?;
        if let Some(sampled) = attachment_route.as_ref().filter(|route| {
            invocation_meta.requires_daemon() && route.materialization_binding_id.is_none()
        }) {
            let lab_id = scope.lab()?;
            let session_id = scope.session()?;
            let user_id = principal.require_human_user_id()?;
            if let (ToolPrincipal::Human { .. }, Some(action)) = (
                &principal,
                tool_call_required_lab_action(&tool_name, &tool_input),
            ) {
                self.store
                    .authorize_lab_action(lab_id, user_id, action)
                    .await
                    .map_err(ApplicationError::known_from_store_error)?;
            }
            crate::session_attachments::prepare_hostless_tool_route(
                &self.store,
                &self.runtime,
                &self.waiters,
                lab_id,
                session_id,
                user_id,
                principal.agent_id(),
                sampled,
            )
            .await?;
            if principal.agent_id().is_some() {
                return Err(ApplicationError::known_conflict(
                    "attachment_step_refresh_required",
                    "This step sampled an unprepared checkout. Inspect the attachment in a new model step before reissuing the tool call.",
                ));
            }
            // Direct MCP calls have no sampled provider step. Resolve their
            // newly placed checkout before dispatch, retaining the requested revision.
            let (_, current) =
                athena_core_control_service::store::session_attachments::tool_attachment_snapshot(
                    &self.store,
                    session_id,
                    user_id,
                )
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            let bound = current
                .iter()
                .find(|route| {
                    route.attachment_id == sampled.attachment_id
                        && route.authoring_context_id == sampled.authoring_context_id
                        && route.published_head_sha == sampled.published_head_sha
                        && route.materialization_binding_id.is_some()
                })
                .ok_or_else(|| {
                    ApplicationError::known_conflict(
                        "attachment_selection_changed",
                        "The selected checkout changed during preparation.",
                    )
                })?;
            attachment_route = Some(bound.clone());
            attachment_snapshot = current;
        }
        let action = tool_input
            .get("action")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let explicit_lab = tool_input
            .get("lab_id")
            .and_then(Value::as_str)
            .and_then(|id| Uuid::parse_str(id).ok());
        let explicit_session = tool_input
            .get("session_id")
            .and_then(Value::as_str)
            .and_then(|id| Uuid::parse_str(id).ok());
        let lab_actor_user_id = principal.lab_scoped_actor_user_id();
        let mut output = match tool_name.as_str() {
            "athena_lab" => {
                let user_id = principal.require_human_user_id()?;
                super::labs::execute(self, user_id, &tool_input, self.managed_upload_url_expiry)
                    .await
            }
            "athena_lab_role" => super::lab_roles::execute(self, &principal, &tool_input).await,
            "athena_assignable_roles" => {
                super::lab_roles::execute_assignable(self, scope.lab()?, &principal).await
            }
            "athena_people" => Ok(serde_json::json!(
                crate::labs_read::list_people_for_user(
                    &self.store,
                    scope.lab()?,
                    lab_actor_user_id,
                    super::decode(&tool_input)?
                )
                .await?
            )),
            "athena_context" => {
                let user_id = principal.require_human_user_id()?;
                self.context(user_id, &tool_input).await
            }
            "athena_link" => {
                let request: crate::references::BuildReference = super::decode(&tool_input)?;
                if request.target.kind == athena_core_control::references::ReferenceType::Note {
                    if let Some(user_id) = principal.human_user_id() {
                        crate::notes::require_agent_memory_access(
                            &self.store,
                            scope.lab()?,
                            user_id,
                        )
                        .await?;
                    }
                    if principal.agent_id().is_some() {
                        principal
                            .require_lab_action(
                                &self.store,
                                scope.lab()?,
                                athena_core_control::LabAction::ViewNotes,
                            )
                            .await?;
                    }
                }
                super::project(
                    self.references
                        .resolve_in_scope(
                            scope.lab()?,
                            lab_actor_user_id,
                            principal.agent_id(),
                            crate::references::ReferenceRequest::Target(request),
                        )
                        .await?,
                )
            }
            "athena_inspector" => {
                let user_id = principal.require_human_user_id()?;
                super::inspectors::execute(self, user_id, scope.session()?, &tool_input).await
            }
            "athena_compute_identity" => {
                super::compute_identity::execute(self, lab_actor_user_id, &tool_input).await
            }
            "athena_compute_pool" => {
                super::compute_pool::execute(
                    self,
                    scope.lab()?,
                    lab_actor_user_id,
                    &tool_input,
                    &cancellation,
                )
                .await
            }
            "athena_skill" => match tool_input["action"].as_str() {
                Some("list") => Ok(super::skills::list_skills(surface)),
                Some("load") => super::skills::load_skill(surface, &tool_input),
                _ => Err(ApplicationError::known_invalid(
                    "invalid_skill_action",
                    "action",
                    "action must be list or load",
                )),
            },
            "athena_model" | "athena_model_connection" => {
                let user_id = principal.require_human_user_id()?;
                let models = crate::models_catalog::ModelCatalogApplication::new(
                    self.store.clone(),
                    self.launch_services.inference.clone(),
                    self.launch_services.credential_cipher.clone(),
                );
                super::models::execute(&models, user_id, &tool_name, &tool_input).await
            }
            "athena_repo" => {
                super::repos::execute(&self.repos, lab_actor_user_id, &tool_name, &tool_input).await
            }
            "athena_session"
            | "athena_session_repo"
            | "athena_agent_get"
            | "athena_agent_control" => {
                let user_id = principal.require_human_user_id()?;
                super::sessions::execute(&self.sessions, user_id, &tool_name, &tool_input).await
            }
            "exec_command" => {
                let user_id = principal.require_human_user_id()?;
                let route = attachment_route.as_ref().ok_or_else(|| {
                    ApplicationError::known(
                        FailureKind::Internal,
                        "missing_tool_route",
                        "exec_command requires its admitted attachment route",
                    )
                })?;
                crate::session_process_tools::start(
                    &self.store,
                    &self.runtime,
                    &self.waiters,
                    command_id,
                    scope.lab()?,
                    scope.session()?,
                    transcript_id,
                    user_id,
                    &tool_input,
                    route,
                    &cancellation,
                )
                .await
            }
            "athena_python" => {
                let route = attachment_route.as_ref().ok_or_else(|| {
                    ApplicationError::known(
                        FailureKind::Internal,
                        "missing_tool_route",
                        "athena_python requires its admitted attachment route",
                    )
                })?;
                crate::session_python_tools::execute(
                    &self.store,
                    &self.auth,
                    &self.runtime,
                    &self.waiters,
                    command_id,
                    scope.lab()?,
                    scope.session()?,
                    &principal,
                    &tool_input,
                    route,
                    &cancellation,
                )
                .await
            }
            "write_stdin" => {
                let user_id = principal.require_human_user_id()?;
                crate::session_process_tools::interact(
                    &self.store,
                    &self.runtime,
                    &self.waiters,
                    command_id,
                    scope.session()?,
                    transcript_id,
                    user_id,
                    &tool_input,
                    &cancellation,
                )
                .await
            }
            name if REPO_TOOL_NAMES.contains(&name) => {
                let user_id = principal.require_human_user_id()?;
                crate::session_attachments::execute_session_repo_tool_for_user(
                    &self.store,
                    &self.runtime,
                    &self.waiters,
                    scope.lab()?,
                    scope.session()?,
                    user_id,
                    principal.agent_id(),
                    name,
                    tool_input,
                    &invocation_meta,
                    attachment_route,
                    attachment_snapshot,
                    &cancellation,
                )
                .await
            }
            name if CONTROL_TOOL_NAMES.contains(&name) => {
                super::operations::execute_control_tool_for_user(
                    &self.launch_services,
                    &self.data_plane,
                    &self.event_cursor_secret,
                    &self.web_search,
                    &self.references.urls,
                    command_id,
                    scope.lab()?,
                    scope.session_id(),
                    transcript_id,
                    &principal,
                    name,
                    tool_input,
                    attachment_route,
                    &cancellation,
                )
                .await
            }
            _ => Err(ApplicationError::known(
                FailureKind::InvalidArgument,
                "unknown_tool",
                format!("Unknown resource tool '{tool_name}'"),
            )),
        }?;
        self.project_reference_urls(
            &tool_name,
            action.as_deref(),
            scope,
            explicit_lab,
            explicit_session,
            lab_actor_user_id,
            &mut output,
        )
        .await?;
        Ok(output)
    }
}

fn executor_closed() -> ApplicationError {
    ApplicationError::known_unavailable(
        "session_tool_executor_closed",
        "Tool execution is shutting down",
    )
}

/// A cell can finish with an exception and still return valid structured output.
pub(crate) fn output_is_error(tool_name: &str, value: &Value) -> bool {
    tool_name == "athena_python" && value["error"].is_string()
}

pub(crate) fn validate_output(
    tool_name: &str,
    mutation_tier: ToolMutationTier,
    value: &Value,
) -> Result<(), ApplicationError> {
    athena_core_control::validate_session_tool_output(tool_name, value).map_err(|error| {
        tracing::error!(%tool_name, %error, "tool output contract violation");
        let message = format!("session tool output contract violation: {error}");
        match mutation_tier {
            ToolMutationTier::ReadOnly => ApplicationError::known(
                FailureKind::Internal,
                "session_tool_output_contract_violation",
                message,
            ),
            ToolMutationTier::Mutating | ToolMutationTier::Destructive => {
                ApplicationError::outcome_unknown(
                    FailureKind::Internal,
                    "session_tool_output_contract_violation",
                    message,
                )
            }
        }
    })
}

#[cfg(test)]
pub(crate) fn test_application(
    pool: sqlx::PgPool,
    capacity: usize,
) -> Result<ToolApplication, String> {
    test_application_with_inference(pool, capacity, Default::default())
}

#[cfg(test)]
pub(crate) fn test_application_with_inference(
    pool: sqlx::PgPool,
    capacity: usize,
    inference: Arc<crate::config::InferenceConfig>,
) -> Result<ToolApplication, String> {
    test_application_with_store(PgCoreControlStore::new(pool), capacity, inference)
}

#[cfg(test)]
pub(crate) fn test_application_with_store(
    store: PgCoreControlStore,
    capacity: usize,
    inference: Arc<crate::config::InferenceConfig>,
) -> Result<ToolApplication, String> {
    let runtime = RuntimePlaneState::default();
    let waiters = crate::endpoint_transport::new_response_waiters();
    let edition = crate::edition::core_edition();
    let launch_services = RunLaunchServices {
        store: store.clone(),
        runtime: runtime.clone(),
        edition,
        credential_cipher: None,
        inference: inference.clone(),
        response_waiters: waiters.clone(),
        attachment_claim_lease_ttl_seconds: 60,
        expansion_safety: crate::config::ExpansionSafetyLimits::default(),
    };
    let sessions = crate::session_api::SessionApplication::new(
        store.clone(),
        runtime.clone(),
        crate::runtime::RuntimeWorkerGateway::new(None, std::time::Duration::from_secs(30)),
        None,
        inference.clone(),
        waiters.clone(),
        "test-event-cursor-secret".to_owned(),
        256,
    );
    ToolApplication::new(
        launch_services,
        crate::auth::AuthConfig::default(),
        Arc::from("test-event-cursor-secret"),
        sessions,
        WebSearchConfig::default(),
        capacity,
        std::time::Duration::from_secs(900),
        crate::data_plane::DataPlaneState::default(),
        athena_core_control::references::ReferenceUrls::new("https://athena.example").unwrap(),
    )
}
