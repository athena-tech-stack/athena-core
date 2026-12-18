//! Admission for authenticated, independent tool calls. No transcript, model
//! frontier, or Agent permission state is manufactured for a direct operation.

use athena_core_control::{
    resolve_tool_attachment_route, tool_accepts_explicit_lab_id, tool_call_required_lab_action,
    tool_catalog_records, tool_supports_lab_credential, validate_and_classify_tool,
    ExternalToolScope, FailureKind, PrincipalRef, ToolDispatchTarget, ToolSurface,
};
use athena_core_control_service::store::authorization::authorize_lab_principal_action;
use athena_core_control_service::store::rbac::AuthenticatedApiCredential;
use futures_util::FutureExt;
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::execution::{
    validate_output, ResourceToolRequest, ToolApplication, ToolPrincipal, ToolScope,
};
use crate::ApplicationError;

/// Authenticated caller for direct external tool admission.
///
/// Human callers act with their personal membership and private surfaces.
/// `LabCredential` callers are non-human service principals strictly pinned to
/// one lab and authorized solely by their `EffectiveLabRole`.
#[derive(Debug, Clone)]
pub(crate) enum ExternalToolCaller {
    Human {
        user_id: Uuid,
        grant: Option<crate::auth::mcp_repl::McpGrant>,
    },
    LabCredential(Box<AuthenticatedApiCredential>),
}

impl ExternalToolCaller {
    fn caller_surface(&self) -> &'static str {
        match self {
            Self::Human { .. } => "human",
            Self::LabCredential(_) => "lab_credential",
        }
    }
}

impl From<Uuid> for ExternalToolCaller {
    fn from(user_id: Uuid) -> Self {
        Self::Human {
            user_id,
            grant: None,
        }
    }
}

impl ToolApplication {
    /// Transport cancellation can prevent admission. Once capacity is acquired
    /// and cancellation checked, the application owns execution and cleanup.
    pub(crate) async fn execute_external(
        &self,
        caller: impl Into<ExternalToolCaller>,
        tool_name: String,
        input: Value,
        cancellation: CancellationToken,
    ) -> Result<Value, ApplicationError> {
        let started_at = std::time::Instant::now();
        let caller = caller.into();
        let caller_surface = caller.caller_surface();
        let observed_tool_name = tool_name.clone();
        let result = self
            .execute_external_inner(caller, tool_name, input, cancellation)
            .await;
        let duration_ms = started_at.elapsed().as_millis() as u64;
        match &result {
            Ok(_) => {
                tracing::info!(
                    tool_name = %observed_tool_name,
                    caller_surface,
                    duration_ms,
                    outcome = "ok",
                    "external tool call completed",
                );
            }
            Err(error) => {
                tracing::warn!(
                    tool_name = %observed_tool_name,
                    caller_surface,
                    duration_ms,
                    outcome = "error",
                    failure_kind = ?error.failure.kind,
                    failure_code = %error.failure.code,
                    "external tool call completed",
                );
            }
        }
        result
    }

    async fn execute_external_inner(
        &self,
        caller: ExternalToolCaller,
        tool_name: String,
        mut input: Value,
        cancellation: CancellationToken,
    ) -> Result<Value, ApplicationError> {
        if let ExternalToolCaller::LabCredential(credential) = &caller {
            let (Some(bound_lab_id), Some(effective_role)) =
                (credential.lab_id, credential.effective_lab_role.as_ref())
            else {
                return Err(ApplicationError::known_forbidden(
                    "Missing Lab credential scope",
                ));
            };
            if credential.kind != athena_core_control::ApiCredentialKind::LabMcp {
                return Err(ApplicationError::known_forbidden(
                    "Expected a Lab MCP credential",
                ));
            }
            if !tool_supports_lab_credential(&tool_name) {
                return Err(ApplicationError::known_forbidden(
                    "This tool is not available on Lab-scoped credential connections",
                ));
            }
            if let Some(arguments) = input.as_object_mut() {
                if arguments.contains_key("session_id") {
                    return Err(ApplicationError::known_forbidden(
                        "Lab credentials cannot target human sessions",
                    ));
                }
                if let Some(provided) = arguments.get("lab_id") {
                    let parsed = provided
                        .as_str()
                        .and_then(|value| Uuid::parse_str(value).ok());
                    if parsed != Some(bound_lab_id) {
                        return Err(ApplicationError::known_forbidden(
                            "Lab credential cannot target a different lab",
                        ));
                    }
                } else if tool_accepts_explicit_lab_id(&tool_name) {
                    arguments.insert("lab_id".to_owned(), Value::String(bound_lab_id.to_string()));
                }
            }
            let meta = validate_and_classify_tool(ToolSurface::Mcp, &tool_name, &input).map_err(
                |error| {
                    ApplicationError::known(
                        FailureKind::InvalidArgument,
                        "invalid_tool_input",
                        error.to_string(),
                    )
                },
            )?;
            let required_action =
                tool_call_required_lab_action(&tool_name, &input).ok_or_else(|| {
                    ApplicationError::known_forbidden(
                        "This tool is not available on Lab-scoped credential connections",
                    )
                })?;
            if !effective_role.grants(required_action) {
                return Err(ApplicationError::known_forbidden(format!(
                    "Lab credential role does not grant {}",
                    required_action.id()
                )));
            }
            let mut conn = self.store.pool().acquire().await.map_err(|error| {
                ApplicationError::known_unavailable("db_unavailable", error.to_string())
            })?;
            authorize_lab_principal_action(
                &mut conn,
                self.store.authorization(),
                PrincipalRef::LabCredential(credential.id),
                bound_lab_id,
                credential.team_id,
                effective_role,
                required_action,
            )
            .await
            .map_err(|error| ApplicationError::known_forbidden(error.to_string()))?;
            drop(conn);
            return self
                .admit_and_execute_external(caller, tool_name, input, meta, cancellation)
                .await;
        }

        let meta =
            validate_and_classify_tool(ToolSurface::Mcp, &tool_name, &input).map_err(|error| {
                ApplicationError::known(
                    FailureKind::InvalidArgument,
                    "invalid_tool_input",
                    error.to_string(),
                )
            })?;
        self.admit_and_execute_external(caller, tool_name, input, meta, cancellation)
            .await
    }

    async fn admit_and_execute_external(
        &self,
        caller: ExternalToolCaller,
        tool_name: String,
        input: Value,
        meta: athena_core_control::ToolInvocationMeta,
        cancellation: CancellationToken,
    ) -> Result<Value, ApplicationError> {
        let record = tool_catalog_records(ToolSurface::Mcp)
            .into_iter()
            .find(|record| record.name == tool_name)
            .expect("validated catalog member");
        let permit = tokio::select! {
            biased;
            _ = self.runtime.shutdown.cancelled() => return Err(process_stopping()),
            _ = cancellation.cancelled() => return Err(super::interrupted_error()),
            permit = self.acquire() => permit?,
        };
        super::require_not_cancelled(&cancellation)?;
        let cancellation = self.runtime.shutdown.child_token();
        let application = self.clone();
        let (completed, execution) = tokio::sync::oneshot::channel();
        let admitted = self.runtime.spawn_owned(async move {
            let result = std::panic::AssertUnwindSafe(async move {
            let _permit = permit;
            let _active = crate::edge::middleware::metrics::active_tool_execution();
            let mut input = input;
            let (principal, scope, attachment_snapshot) = match caller {
                ExternalToolCaller::Human { user_id, grant } => {
                    let (scope, attachment_snapshot) = if matches!(record.external_scope, ExternalToolScope::None {}) {
                        (ToolScope::Global, Vec::new())
                    } else {
                        let arguments = input.as_object_mut().expect("validated tool object");
                        let session_id = arguments
                            .remove("session_id")
                            .map(|value| super::decode::<Uuid>(&value))
                            .transpose()?;
                        let lab_id = arguments
                            .remove("lab_id")
                            .map(|value| super::decode::<Uuid>(&value))
                            .transpose()?;
                        if let Some(session_id) = session_id {
                            // Route-bearing operations get one coherent snapshot; other
                            // Session operations only need the authorized Session scope.
                            if meta.dispatch_target != ToolDispatchTarget::None {
                                let (lab_id, routes) = athena_core_control_service::store::session_attachments::tool_attachment_snapshot(
                                    &application.store, session_id, user_id,
                                ).await.map_err(store_error)?;
                                (ToolScope::Session { lab_id, session_id }, routes)
                            } else {
                                let lab_id = application
                                    .sessions
                                    .session_lab_for_user(user_id, session_id)
                                    .await?;
                                (ToolScope::Session { lab_id, session_id }, Vec::new())
                            }
                        } else {
                            let lab_id = lab_id.expect("catalog requires lab or Session");
                            athena_core_control_service::store::lab_access::require_lab_access(
                                application.store.pool(),
                                application.store.authorization(),
                                lab_id,
                                user_id,
                                athena_core_control::LabAction::View,
                            )
                            .await
                            .map_err(store_error)?;
                            (ToolScope::Lab { lab_id }, Vec::new())
                        }
                    };
                    (ToolPrincipal::Human { user_id, grant }, scope, attachment_snapshot)
                }
                ExternalToolCaller::LabCredential(credential) => {
                    let bound_lab_id = credential.lab_id.ok_or_else(|| {
                        ApplicationError::known_forbidden("Missing Lab credential scope")
                    })?;
                    let scope = if matches!(record.external_scope, ExternalToolScope::None {}) {
                        ToolScope::Global
                    } else {
                        let arguments = input.as_object_mut().expect("validated tool object");
                        arguments.remove("session_id");
                        let lab_id = arguments
                            .remove("lab_id")
                            .map(|value| super::decode::<Uuid>(&value))
                            .transpose()?
                            .unwrap_or(bound_lab_id);
                        if lab_id != bound_lab_id {
                            return Err(ApplicationError::known_forbidden(
                                "Lab credential cannot target a different lab",
                            ));
                        }
                        ToolScope::Lab { lab_id: bound_lab_id }
                    };
                    (ToolPrincipal::LabCredential(credential), scope, Vec::new())
                }
            };
            let attachment_route =
                resolve_tool_attachment_route(&meta, &input, &attachment_snapshot).map_err(
                    |message| {
                        ApplicationError::known(
                            FailureKind::InvalidArgument,
                            "invalid_tool_target",
                            message,
                        )
                    },
                )?;
            let mutation_tier = meta.mutation_tier;
            let output = application
                .execute_resource(ResourceToolRequest {
                    command_id: Uuid::new_v4(),
                    principal,
                    scope,
                    transcript_id: None,
                    surface: ToolSurface::Mcp,
                    tool_name: tool_name.clone(),
                    tool_input: input,
                    invocation_meta: meta,
                    attachment_route,
                    attachment_snapshot,
                    cancellation,
                })
                .await?;
            validate_output(&tool_name, mutation_tier, &output)?;
            Ok(output)
            }).catch_unwind().await;
            let _ = completed.send(result);
        });
        if !admitted {
            return Err(process_stopping());
        }
        match execution.await {
            Ok(Ok(result)) => result,
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            Err(error) => Err(ApplicationError::outcome_unknown(
                FailureKind::Unavailable,
                "tool_execution_task_cancelled",
                error.to_string(),
            )),
        }
    }
}

fn process_stopping() -> ApplicationError {
    ApplicationError::known_unavailable("process_stopping", "Process is shutting down")
}

fn store_error(error: athena_core_control_service::store::StoreError) -> ApplicationError {
    crate::session_api::lifecycle_store_error(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn application() -> ToolApplication {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/unused")
            .unwrap();
        super::super::execution::test_application(pool, 1).unwrap()
    }

    #[tokio::test]
    async fn mcp_skill_catalog_lists_and_loads_injected_guidance() {
        let app = application();
        let user_id = Uuid::new_v4();
        let listed = app
            .execute_external(
                user_id,
                "athena_skill".into(),
                serde_json::json!({"action":"list"}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(listed["skills"].as_array().unwrap().iter().any(|skill| {
            skill["skill_id"] == "athena:operating-guide" && skill["visibility"] == "injected"
        }));
        let loaded = app
            .execute_external(
                user_id,
                "athena_skill".into(),
                serde_json::json!({"action":"load", "skill_id":"athena:operating-guide"}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(loaded["content"]
            .as_str()
            .unwrap()
            .contains("# Athena Operating Guide"));
    }

    #[tokio::test]
    async fn direct_admission_needs_no_agent_and_rejects_managed_tools_before_dispatch() {
        let app = application();
        let user_id = Uuid::new_v4();
        let loaded = app
            .execute_external(
                user_id,
                "athena_skill".into(),
                serde_json::json!({"action":"load", "skill_id":"athena:external-documentation"}),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(loaded["content"]
            .as_str()
            .unwrap()
            .contains("# Athena External Documentation"));
        let denied = app
            .execute_external(
                user_id,
                "request_user_input".into(),
                serde_json::json!({}),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(denied.failure.code, "invalid_tool_input");
        let missing_context = app
            .execute_external(
                user_id,
                "exec_command".into(),
                serde_json::json!({"cmd":"pwd"}),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(missing_context.failure.code, "invalid_tool_input");
    }

    #[tokio::test]
    async fn session_dependent_lab_calls_are_rejected_before_admission() {
        let app = application();
        let _capacity = app.acquire().await.unwrap();
        let id = Uuid::new_v4();
        let source = format!("attachment:{id}");
        for (tool, input) in [
            (
                "athena_compute",
                serde_json::json!({"lab_id": id, "action": "daemons"}),
            ),
            (
                "athena_get_discovery",
                serde_json::json!({"lab_id": id, "source_id": source}),
            ),
            (
                "athena_list_image_specs",
                serde_json::json!({"lab_id": id, "source_id": source, "scanner": "python"}),
            ),
            (
                "athena_image_build",
                serde_json::json!({
                    "lab_id": id, "action": "start", "source_id": source,
                    "scanner": "python", "image_uri": "registry.test/team/image:latest",
                }),
            ),
            (
                "athena_run_plan",
                serde_json::json!({
                    "lab_id": id, "action": "preview",
                    "workflow": {"source_id": source, "workflow_key": "pipelines/train.py:train"},
                }),
            ),
        ] {
            let error = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                app.execute_external(id, tool.into(), input, CancellationToken::new()),
            )
            .await
            .expect("scope rejection must not wait for capacity or access the store")
            .unwrap_err();
            assert_eq!(error.failure.code, "invalid_tool_input", "{tool}");
        }
    }

    #[tokio::test]
    async fn admitted_call_ignores_transport_cancellation() {
        let app = application();
        let cancellation = CancellationToken::new();
        let call = app.execute_external(
            Uuid::new_v4(),
            "athena_skill".into(),
            serde_json::json!({"action":"load", "skill_id":"athena:external-documentation"}),
            cancellation.clone(),
        );
        tokio::pin!(call);
        // The first poll acquires capacity and spawns owned execution. This
        // current-thread test cancels before that task gets its first poll.
        assert!(futures_util::poll!(&mut call).is_pending());
        cancellation.cancel();
        call.await
            .expect("admitted work survives client cancellation");
        drop(app.acquire().await.expect("execution releases capacity"));
    }

    #[tokio::test]
    async fn admitted_call_survives_dropping_the_client_future() {
        let app = application();
        let mut call = Box::pin(app.execute_external(
            Uuid::new_v4(),
            "athena_skill".into(),
            serde_json::json!({"action":"list"}),
            CancellationToken::new(),
        ));
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(app.permits.available_permits(), 0);
        drop(call);
        assert_eq!(
            app.permits.available_permits(),
            0,
            "execution retains admission"
        );
        drop(app.acquire().await.expect("detached execution completed"));
    }

    #[tokio::test]
    async fn process_shutdown_cancels_admitted_work_and_closes_admission() {
        let app = application();
        let mut call = Box::pin(app.execute_external(
            Uuid::new_v4(),
            "athena_skill".into(),
            serde_json::json!({"action":"list"}),
            CancellationToken::new(),
        ));
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(
            app.runtime
                .drain_owned_tasks(std::time::Duration::from_secs(1))
                .await,
            1
        );
        let error = call
            .await
            .expect_err("process cancellation reaches execution");
        assert_eq!(error.failure.code, "session_tool_interrupted");
        assert_eq!(app.permits.available_permits(), 1);
        let error = app
            .execute_external(
                Uuid::new_v4(),
                "athena_skill".into(),
                serde_json::json!({"action":"list"}),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.failure.code, "process_stopping");
        assert_eq!(
            error.failure.certainty,
            athena_core_control::FailureCertainty::Known
        );
    }

    #[tokio::test]
    async fn direct_calls_use_shared_capacity_and_cancel_before_dispatch() {
        let app = application();
        let held = app.acquire().await.unwrap();
        let cancellation = CancellationToken::new();
        let cancelled = cancellation.clone();
        let pending = tokio::spawn(async move {
            app.execute_external(
                Uuid::new_v4(),
                "athena_skill".into(),
                serde_json::json!({"action":"list"}),
                cancellation,
            )
            .await
        });
        tokio::task::yield_now().await;
        assert!(!pending.is_finished());
        cancelled.cancel();
        let error = tokio::time::timeout(std::time::Duration::from_secs(1), pending)
            .await
            .expect("cancelled capacity wait completes before capacity is released")
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.failure.certainty,
            athena_core_control::FailureCertainty::Known
        );
        assert_eq!(error.failure.code, "session_tool_interrupted");
        drop(held);
    }

    fn lab_credential(lab_id: Uuid, role: athena_core_control::LabRole) -> ExternalToolCaller {
        ExternalToolCaller::LabCredential(Box::new(AuthenticatedApiCredential {
            id: Uuid::new_v4(),
            kind: athena_core_control::ApiCredentialKind::LabMcp,
            name: "Lab MCP".into(),
            team_id: Uuid::new_v4(),
            lab_id: Some(lab_id),
            effective_lab_role: Some(athena_core_control::EffectiveLabRole::BuiltIn(role)),
            effective_team_role: None,
            created_by_user_id: Uuid::new_v4(),
        }))
    }

    #[tokio::test]
    async fn lab_credential_rejects_human_private_and_team_tools_before_admission() {
        let app = application();
        let _capacity = app.acquire().await.unwrap();
        let lab_id = Uuid::new_v4();
        let caller = lab_credential(lab_id, athena_core_control::LabRole::Admin);
        for (tool, input) in [
            ("athena_context", serde_json::json!({"action": "identity"})),
            ("athena_lab", serde_json::json!({"action": "list"})),
            (
                "athena_session",
                serde_json::json!({"action": "list", "lab_id": lab_id}),
            ),
            (
                "athena_session_repo",
                serde_json::json!({"action": "list", "session_id": Uuid::new_v4()}),
            ),
            (
                "athena_agent_get",
                serde_json::json!({"action": "get", "agent_id": Uuid::new_v4()}),
            ),
            (
                "athena_agent_control",
                serde_json::json!({"action": "stop", "agent_id": Uuid::new_v4()}),
            ),
            (
                "athena_inspector",
                serde_json::json!({"action": "list", "session_id": Uuid::new_v4()}),
            ),
            (
                "exec_command",
                serde_json::json!({"session_id": Uuid::new_v4(), "cmd": "pwd"}),
            ),
        ] {
            let error = app
                .execute_external(caller.clone(), tool.into(), input, CancellationToken::new())
                .await
                .unwrap_err();
            assert_eq!(error.failure.kind, FailureKind::PermissionDenied, "{tool}");
        }
    }

    #[tokio::test]
    async fn lab_credential_rejects_session_scope_and_cross_lab_targets_before_admission() {
        let app = application();
        let _capacity = app.acquire().await.unwrap();
        let bound_lab = Uuid::new_v4();
        let other_lab = Uuid::new_v4();
        let caller = lab_credential(bound_lab, athena_core_control::LabRole::Admin);

        let session_error = app
            .execute_external(
                caller.clone(),
                "athena_run_get".into(),
                serde_json::json!({"action": "list", "session_id": Uuid::new_v4()}),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(session_error.failure.kind, FailureKind::PermissionDenied);

        for (tool, input) in [
            (
                "athena_run_get",
                serde_json::json!({"action": "list", "lab_id": other_lab}),
            ),
            (
                "athena_repo",
                serde_json::json!({"action": "get", "lab_id": other_lab, "canonical_ref": "github.com/org/repo"}),
            ),
            (
                "athena_compute_identity",
                serde_json::json!({"action": "list", "lab_id": other_lab}),
            ),
        ] {
            let error = app
                .execute_external(caller.clone(), tool.into(), input, CancellationToken::new())
                .await
                .unwrap_err();
            assert_eq!(error.failure.kind, FailureKind::PermissionDenied, "{tool}");
        }
    }

    #[tokio::test]
    async fn lab_credential_viewer_cannot_invoke_mutating_sub_actions() {
        let app = application();
        let _capacity = app.acquire().await.unwrap();
        let bound_lab = Uuid::new_v4();
        let viewer = lab_credential(bound_lab, athena_core_control::LabRole::Viewer);

        for (tool, input) in [
            (
                "athena_note",
                serde_json::json!({"action": "save", "title": "t", "body": "b"}),
            ),
            (
                "athena_run_plan",
                serde_json::json!({
                    "action": "create",
                    "workflow": {
                        "repo_url": "https://github.com/org/repo.git",
                        "branch_name": "main",
                        "workflow_key": "pipelines/train.py:train"
                    }
                }),
            ),
            (
                "athena_repo",
                serde_json::json!({
                    "action": "create_branch",
                    "canonical_ref": "github.com/org/repo",
                    "name": "exp-1",
                    "from_branch": "main",
                    "idempotency_key": "k1"
                }),
            ),
        ] {
            let error = app
                .execute_external(viewer.clone(), tool.into(), input, CancellationToken::new())
                .await
                .unwrap_err();
            assert_eq!(error.failure.kind, FailureKind::PermissionDenied, "{tool}");
        }
    }

    #[tokio::test]
    async fn execute_external_emits_structured_completion_record_on_validation_failure() {
        use std::sync::{Arc, Mutex};
        use tracing::field::{Field, Visit};
        use tracing::{Event, Subscriber};
        use tracing_subscriber::layer::{Context, SubscriberExt};
        use tracing_subscriber::Layer;

        #[derive(Default)]
        struct FieldRecorder(std::collections::BTreeMap<String, String>);
        impl Visit for FieldRecorder {
            fn record_u64(&mut self, field: &Field, value: u64) {
                self.0.insert(field.name().to_owned(), value.to_string());
            }
            fn record_str(&mut self, field: &Field, value: &str) {
                self.0.insert(field.name().to_owned(), value.to_owned());
            }
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().to_owned(), format!("{value:?}"));
            }
        }

        struct CaptureLayer(Arc<Mutex<Vec<std::collections::BTreeMap<String, String>>>>);
        impl<S: Subscriber> Layer<S> for CaptureLayer {
            fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
                let mut recorder = FieldRecorder::default();
                event.record(&mut recorder);
                self.0.lock().unwrap().push(recorder.0);
            }
        }

        use tracing::instrument::WithSubscriber;

        let captured = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(CaptureLayer(captured.clone()));

        let app = application();
        let secret_marker = "do-not-log-this-argument-value";
        let error = app
            .execute_external(
                Uuid::new_v4(),
                "athena_note".into(),
                serde_json::json!({"action": "nonexistent_action", "body": secret_marker}),
                CancellationToken::new(),
            )
            .with_subscriber(subscriber)
            .await
            .unwrap_err();
        assert_eq!(error.failure.kind, FailureKind::InvalidArgument);

        let events = captured.lock().unwrap();
        let completion = events
            .iter()
            .find(|fields| {
                fields.get("message").map(String::as_str) == Some("external tool call completed")
            })
            .unwrap_or_else(|| panic!("completion event not emitted; captured={events:?}"));
        assert_eq!(
            completion.get("tool_name").map(String::as_str),
            Some("athena_note")
        );
        assert_eq!(
            completion.get("caller_surface").map(String::as_str),
            Some("human")
        );
        assert_eq!(completion.get("outcome").map(String::as_str), Some("error"));
        assert_eq!(
            completion.get("failure_code").map(String::as_str),
            Some("invalid_tool_input")
        );
        assert!(completion.contains_key("duration_ms"));
        for value in completion.values() {
            assert!(
                !value.contains(secret_marker),
                "completion log must not leak tool arguments: {completion:?}"
            );
        }
    }
}
