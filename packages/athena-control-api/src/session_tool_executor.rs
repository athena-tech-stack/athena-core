//! Rust-owned execution for the canonical session-tool catalog.
//!
//! Provider workers return tool calls as model output.  The control plane
//! validates, authorizes, routes, executes, and persists those calls locally;
//! tool execution never crosses the runtime-worker gRPC boundary.

use athena_core_control::{
    search_deferred_session_tools, validate_and_classify_session_tool,
    validate_stored_session_question, FailureKind, StoredSessionQuestionItem,
    StoredSessionQuestionOption, StoredSessionQuestionPayload, ToolInvocationMeta,
    ToolMutationTier, ToolRoutingFacts,
};
use athena_core_control_service::store::PgCoreControlStore;
use serde_json::{json, Map, Value};
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{session_fanout::SessionStreamFanout, ApplicationError};

/// Per-replica concurrency protection for direct session-tool execution.

const LOCAL_TOOL_NAMES: &[&str] = &["tool_search", "request_user_input", "current_time", "sleep"];

#[cfg(test)]
const PROCESS_TOOL_NAMES: &[&str] = &["exec_command", "write_stdin", "athena_python"];

#[cfg(test)]
use crate::tool_application::execution::{CONTROL_TOOL_NAMES, REPO_TOOL_NAMES};

#[cfg(test)]
fn session_tool_executor_names() -> impl Iterator<Item = &'static str> {
    LOCAL_TOOL_NAMES
        .iter()
        .chain(PROCESS_TOOL_NAMES)
        .chain(REPO_TOOL_NAMES)
        .chain(CONTROL_TOOL_NAMES)
        .copied()
}

#[derive(Debug, Clone)]
pub struct SessionToolRequest {
    /// Durable session_turn_calls identity. Mutating tool adapters derive
    /// their retry-stable application command key from this owner.
    pub command_id: Uuid,
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub user_id: Uuid,
    pub tool_name: String,
    pub tool_input: Value,
    /// Complete Rust-authored route compiled with the provider-visible model
    /// step. Executor adapters must not resolve a newer attachment selection.
    pub routing_facts: ToolRoutingFacts,
    /// Trusted, input-sensitive classification compiled before permission
    /// resolution. The executor re-derives it before using it for mutation
    /// fencing.
    pub invocation_meta: ToolInvocationMeta,
    /// Cancels this admitted operation without withdrawing ownership of its
    /// in-flight future. Operation adapters use it to stop before dispatch or
    /// settle an already-dispatched command under their exact claim.
    pub cancellation: CancellationToken,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionToolOutput {
    pub value: Value,
    pub is_error: bool,
    pub deferred_question: Option<StoredSessionQuestionPayload>,
}

impl SessionToolOutput {
    fn success(value: Value) -> Self {
        Self {
            value,
            is_error: false,
            deferred_question: None,
        }
    }

    fn deferred(value: Value, question: StoredSessionQuestionPayload) -> Self {
        Self {
            value,
            is_error: false,
            deferred_question: Some(question),
        }
    }

    fn error(error: ApplicationError) -> Self {
        error.report_terminal_failure();
        Self {
            value: json!(error),
            is_error: true,
            deferred_question: None,
        }
    }
}

async fn await_owned_execution(
    execution: impl std::future::Future<Output = SessionToolOutput> + Send + 'static,
) -> SessionToolOutput {
    match tokio::spawn(execution).await {
        Ok(output) => output,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => SessionToolOutput::error(ApplicationError::known_unavailable(
            "session_tool_execution_task_cancelled",
            format!("owned session tool execution task was cancelled: {error}"),
        )),
    }
}

#[derive(Clone)]
pub struct SessionToolExecutor {
    application: crate::tool_application::ToolApplication,
    session_fanout: SessionStreamFanout,
}

impl SessionToolExecutor {
    pub(crate) fn new(
        application: crate::tool_application::ToolApplication,
        session_fanout: SessionStreamFanout,
    ) -> Self {
        Self {
            application,
            session_fanout,
        }
    }

    pub(crate) fn store(&self) -> &PgCoreControlStore {
        &self.application.store
    }

    pub(crate) async fn reserve(&self) -> Result<OwnedSemaphorePermit, SessionToolOutput> {
        self.application
            .acquire()
            .await
            .map_err(SessionToolOutput::error)
    }

    #[cfg(test)]
    pub async fn execute(&self, request: SessionToolRequest) -> SessionToolOutput {
        match self.reserve().await {
            Ok(permit) => self.execute_reserved(request, permit).await,
            Err(output) => output,
        }
    }

    /// An admitted operation retains its task and permit through settlement.
    pub(crate) async fn execute_reserved(
        &self,
        request: SessionToolRequest,
        permit: OwnedSemaphorePermit,
    ) -> SessionToolOutput {
        let executor = self.clone();
        await_owned_execution(async move {
            let _active = crate::edge::middleware::metrics::active_tool_execution();
            // Keep the tool dispatch future off the turn driver's stack while
            // the owned task is moved into the Tokio scheduler.
            Box::pin(executor.execute_with_permit(request, permit)).await
        })
        .await
    }

    pub(crate) async fn terminate_interrupted_call(
        &self,
        interrupted_call_id: Uuid,
        session_id: Uuid,
        transcript_id: Uuid,
        user_id: Uuid,
        tool_name: &str,
        tool_input: &Value,
    ) -> Result<(), String> {
        match crate::session_process_tools::terminate_for_interrupt(
            &self.application.store,
            &self.application.runtime,
            &self.application.waiters,
            interrupted_call_id,
            session_id,
            transcript_id,
            user_id,
            tool_name,
            tool_input,
        )
        .await
        {
            Ok(()) => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }

    async fn execute_with_permit(
        &self,
        request: SessionToolRequest,
        _permit: OwnedSemaphorePermit,
    ) -> SessionToolOutput {
        let tool_name = request.tool_name.clone();
        let mutation_tier = request.invocation_meta.mutation_tier;
        match self.execute_admitted(request).await {
            Ok(output) => validated_success_output(&tool_name, mutation_tier, output),
            Err(error) => SessionToolOutput::error(error),
        }
    }

    async fn execute_admitted(
        &self,
        request: SessionToolRequest,
    ) -> Result<SessionToolOutput, ApplicationError> {
        let SessionToolRequest {
            command_id,
            lab_id,
            session_id,
            transcript_id,
            user_id,
            tool_name,
            tool_input,
            routing_facts,
            invocation_meta,
            cancellation,
        } = request;
        require_not_cancelled(&cancellation)?;
        if routing_facts.actor.session_id != session_id
            || routing_facts.actor.transcript_id != transcript_id
            || routing_facts.actor.user_id != user_id
        {
            return Err(ApplicationError::known(
                FailureKind::Internal,
                "invalid_tool_route",
                "durable tool actor route does not match the execution request".to_string(),
            ));
        }
        let expected_invocation_meta = validate_and_classify_session_tool(&tool_name, &tool_input)
            .map_err(|error| {
                ApplicationError::known(
                    FailureKind::Internal,
                    "invalid_tool_classification",
                    format!(
                        "durable tool input no longer has a valid trusted classification: {error}"
                    ),
                )
            })?;
        if invocation_meta != expected_invocation_meta {
            return Err(ApplicationError::known(
                FailureKind::Internal,
                "invalid_tool_classification",
                "durable tool invocation metadata does not match its canonical classification"
                    .to_string(),
            ));
        }
        let attachment_route = routing_facts.attachment_route().map_err(|message| {
            ApplicationError::known(FailureKind::Internal, "invalid_tool_route", message)
        })?;
        let attachment_snapshot = routing_facts.attachment_snapshot.clone();
        match tool_name.as_str() {
            name if LOCAL_TOOL_NAMES.contains(&name) => match name {
                "tool_search" => Ok(SessionToolOutput::success(tool_search(&tool_input))),
                "request_user_input" => request_user_input(&tool_input),
                "current_time" => Ok(SessionToolOutput::success(clock::current_time())),
                "sleep" => {
                    let sleeping = clock::sleep(
                        &self.application.store,
                        &self.session_fanout,
                        transcript_id,
                        &tool_input,
                    );
                    tokio::pin!(sleeping);
                    let value = tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => return Err(interrupted_error()),
                        value = &mut sleeping => value.map_err(|message| {
                        ApplicationError::known(
                            FailureKind::Internal,
                            "session_tool_execution_failed",
                            message,
                        )
                        })?,
                    };
                    Ok(SessionToolOutput::success(value))
                }
                _ => unreachable!("local session-tool catalog and dispatcher diverged"),
            },

            _ => {
                let value = self
                    .application
                    .execute_resource(crate::tool_application::execution::ResourceToolRequest {
                        command_id,
                        principal: crate::tool_application::ToolPrincipal::Agent {
                            user_id,
                            agent_id: transcript_id,
                        },
                        scope: crate::tool_application::execution::ToolScope::Session {
                            lab_id,
                            session_id,
                        },
                        transcript_id: Some(transcript_id),
                        surface: athena_core_control::ToolSurface::SessionAgent,
                        tool_name,
                        tool_input,
                        invocation_meta,
                        attachment_route,
                        attachment_snapshot,
                        cancellation,
                    })
                    .await?;
                Ok(SessionToolOutput::success(value))
            }
        }
    }
}

fn validated_success_output(
    tool_name: &str,
    mutation_tier: ToolMutationTier,
    output: SessionToolOutput,
) -> SessionToolOutput {
    if output.is_error {
        return output;
    }
    match crate::tool_application::execution::validate_output(
        tool_name,
        mutation_tier,
        &output.value,
    ) {
        Ok(()) => SessionToolOutput {
            is_error: crate::tool_application::execution::output_is_error(tool_name, &output.value),
            ..output
        },
        Err(error) => SessionToolOutput::error(error),
    }
}

fn tool_search(input: &Value) -> Value {
    let query = input
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let limit = input
        .get("limit")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(5)
        .min(20);
    let activated_tools = search_deferred_session_tools(query, limit);
    json!({
        "query": query,
        "activated_tools": activated_tools,
        "activation_scope": "agent",
        "activation_effect": "next_model_sample",
    })
}

mod clock;
#[cfg(test)]
use crate::tool_application::skills::list_skills;
use crate::tool_application::{interrupted_error, require_not_cancelled};

fn request_user_input(input: &Value) -> Result<SessionToolOutput, ApplicationError> {
    let questions = input
        .get("questions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            ApplicationError::known(
                FailureKind::InvalidArgument,
                "invalid_user_input_questions",
                "questions must be an array",
            )
        })?;
    let payload = StoredSessionQuestionPayload {
        request_id: Uuid::new_v4().to_string(),
        questions: questions
            .iter()
            .enumerate()
            .map(|(index, question)| {
                let question_text = question
                    .get("question")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string();
                let header = question
                    .get("header")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .unwrap_or(&question_text)
                    .to_string();
                let generated_id = header
                    .to_lowercase()
                    .chars()
                    .map(|character| {
                        if character.is_ascii_lowercase() || character.is_ascii_digit() {
                            character
                        } else {
                            '_'
                        }
                    })
                    .collect::<String>()
                    .split('_')
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join("_");
                let options = question
                    .get("options")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                StoredSessionQuestionItem {
                    id: question
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| {
                            if generated_id.is_empty() {
                                format!("question_{}", index + 1)
                            } else {
                                generated_id
                            }
                        }),
                    question: question_text,
                    header,
                    options: options
                        .into_iter()
                        .map(|option| StoredSessionQuestionOption {
                            label: option
                                .get("label")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .trim()
                                .to_string(),
                            description: option
                                .get("description")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .trim()
                                .to_string(),
                        })
                        .collect(),
                    multi_select: question
                        .get("multi_select")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    allow_other: question
                        .get("allow_other")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    secret: question
                        .get("secret")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                }
            })
            .collect(),
    };
    validate_stored_session_question(&payload).map_err(|error| {
        ApplicationError::known(
            FailureKind::InvalidArgument,
            "invalid_user_input_questions",
            error.to_string(),
        )
    })?;
    let mut result = Map::new();
    result.insert("request_id".to_string(), json!(payload.request_id));
    let summary = input
        .get("summary")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("Session needs user input");
    result.insert("summary".to_string(), json!(summary));
    result.insert("waiting_for_user".to_string(), json!(true));
    Ok(SessionToolOutput::deferred(Value::Object(result), payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::{Failure, FailureCertainty};
    use athena_runtime_plane_service::state::RuntimePlaneState;
    use axum::{body::Body, http::StatusCode, routing::get, Json, Router};
    use sqlx::postgres::PgPoolOptions;
    use std::sync::Arc;
    use tower::ServiceExt;

    async fn assert_error_boundaries(
        error: ApplicationError,
        expected_status: StatusCode,
        expected_body: Value,
    ) {
        let tool = SessionToolOutput::error(error.clone());
        assert!(tool.is_error);
        assert_eq!(tool.value, expected_body);
        assert_eq!(
            validated_success_output("athena_run_plan", ToolMutationTier::ReadOnly, tool.clone()),
            tool
        );

        // Axum owns the HTTP conversion; the application still returns a typed error.
        let app = Router::new().route(
            "/operation",
            get(move || {
                let error = error.clone();
                async move { Err::<Json<Value>, ApplicationError>(error) }
            }),
        );
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/operation")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected_status);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            expected_body
        );
    }

    #[tokio::test]
    async fn typed_application_failures_reach_http_and_tools_unchanged() {
        for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
            for retryable in [false, true] {
                let failure = Failure {
                    kind: FailureKind::PermissionDenied,
                    code: "approval_denied".to_owned(),
                    message: "exact diagnostic\nwith detail".to_owned(),
                    retryable,
                    certainty,
                };
                let error = ApplicationError::from_protocol_failure(
                    crate::application_error::encode_protocol_failure(failure.clone()),
                    FailureCertainty::Unknown,
                )
                .with_http_status(StatusCode::GATEWAY_TIMEOUT);
                assert_error_boundaries(
                    error,
                    StatusCode::GATEWAY_TIMEOUT,
                    json!({"failure": failure}),
                )
                .await;
            }
        }
    }

    #[test]
    fn interrupted_tool_failure_is_known_and_canonical() {
        let error = interrupted_error();
        assert_eq!(error.failure.kind, FailureKind::Unavailable);
        assert_eq!(error.failure.code, "session_tool_interrupted");
        assert_eq!(error.failure.certainty, FailureCertainty::Known);
        assert!(!error.failure.retryable);
    }

    #[tokio::test]
    async fn admitted_execution_outlives_a_dropped_caller() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let completed_by_execution = completed.clone();
        let caller = tokio::spawn(await_owned_execution(async move {
            let _ = started_tx.send(());
            let _ = finish_rx.await;
            completed_by_execution.store(true, std::sync::atomic::Ordering::SeqCst);
            SessionToolOutput::success(json!({"settled": true}))
        }));

        started_rx.await.expect("owned execution started");
        caller.abort();
        assert!(caller
            .await
            .expect_err("caller should be cancelled")
            .is_cancelled());
        assert!(!completed.load(std::sync::atomic::Ordering::SeqCst));

        let _ = finish_tx.send(());
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !completed.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("owned execution should settle after caller cancellation");
    }

    #[tokio::test]
    async fn typed_diagnostics_reach_http_and_tools_unchanged() {
        let error =
            ApplicationError::known_invalid("invalid_workflow", "workflow", "Choose a workflow");
        let expected = json!({
            "failure": error.failure,
            "field_violations": [{"field": "workflow", "description": "Choose a workflow"}],
        });
        assert_error_boundaries(error, StatusCode::BAD_REQUEST, expected).await;

        let issue = crate::run_api::launch::readiness::ReadinessIssue {
            code: "missing_image",
            blocking: true,
            node_id: "train".into(),
            file_path: Some("blocks/train.py".into()),
            message: "Container image is missing".into(),
            hint: "Build the image before starting this Run".into(),
        };
        let error = crate::run_api::launch::compiler::RunLaunchCompileError::readiness(
            "Run is not ready to start",
            vec![issue],
        )
        .into_application_error();
        let expected = json!({
            "failure": error.failure,
            "issues": [{
                "code": "missing_image", "node_id": "train", "file_path": "blocks/train.py",
                "blocking": true,
                "message": "Container image is missing",
                "hint": "Build the image before starting this Run",
            }],
        });
        assert_error_boundaries(error, StatusCode::CONFLICT, expected).await;
    }

    #[tokio::test]
    async fn process_validation_error_reaches_both_boundaries_without_reconstruction() {
        let executor = executor(1);
        let error = crate::session_process_tools::interact(
            &executor.application.store,
            &executor.application.runtime,
            &executor.application.waiters,
            Uuid::new_v4(),
            Uuid::new_v4(),
            None,
            Uuid::new_v4(),
            &json!({"process_session_id": "not-a-uuid", "action": "poll"}),
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
        assert_error_boundaries(error, StatusCode::UNPROCESSABLE_ENTITY, json!({
            "failure": {
                "kind": "invalid_argument", "code": "invalid_argument",
                "message": "process_session_id must be a UUID", "retryable": false, "certainty": "known",
            },
        })).await;
    }

    fn executor(capacity: usize) -> SessionToolExecutor {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/athena")
            .expect("lazy test pool");
        let runtime = RuntimePlaneState::default();
        SessionToolExecutor::new(
            crate::tool_application::execution::test_application(pool.clone(), capacity)
                .expect("test executor"),
            SessionStreamFanout::new(pool, runtime),
        )
    }

    fn request(tool_name: &str) -> SessionToolRequest {
        let session_id = Uuid::new_v4();
        let transcript_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let tool_input = match tool_name {
            "athena_skill" => json!({"action": "list"}),
            "sleep" => json!({"duration_ms": 1}),
            _ => json!({}),
        };
        SessionToolRequest {
            command_id: Uuid::new_v4(),
            lab_id: Uuid::new_v4(),
            session_id,
            transcript_id,
            user_id,
            tool_name: tool_name.to_string(),
            tool_input: tool_input.clone(),
            routing_facts: ToolRoutingFacts {
                actor: athena_core_control::ToolActorRoute {
                    session_id,
                    transcript_id,
                    user_id,
                },
                target_attachment_id: None,
                attachment_snapshot: Vec::new(),
                routing_error: None,
                input_error: None,
                model_tool_format: "function".to_string(),
            },
            invocation_meta: validate_and_classify_session_tool(tool_name, &tool_input)
                .expect("test tool classification"),
            cancellation: CancellationToken::new(),
        }
    }

    #[test]
    fn executor_implements_the_complete_release_catalog_once() {
        let catalog_names = athena_core_control::session_tool_catalog_names();
        let catalog = catalog_names
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        let implemented_names = session_tool_executor_names().collect::<Vec<_>>();
        let implemented = implemented_names
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(catalog_names.len(), catalog.len());
        assert_eq!(implemented_names.len(), implemented.len());
        assert_eq!(implemented, catalog);
    }

    #[tokio::test]
    async fn executor_owns_the_configured_event_cursor_secret() {
        let executor = executor(1);
        assert_eq!(
            executor.application.event_cursor_secret(),
            "test-event-cursor-secret"
        );
    }

    #[tokio::test]
    async fn capacity_must_be_positive() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/athena")
            .expect("lazy test pool");
        assert!(crate::tool_application::execution::test_application(pool, 0).is_err());
    }

    #[tokio::test]
    async fn current_time_executes_through_the_canonical_local_dispatch() {
        let output = executor(1).execute(request("current_time")).await;
        assert!(!output.is_error);
        let current_time = output.value["current_time"]
            .as_str()
            .expect("UTC time string");
        assert!(current_time.ends_with('Z'));
        assert!(chrono::DateTime::parse_from_rfc3339(current_time).is_ok());
    }

    #[test]
    fn local_tool_projectors_satisfy_their_output_contracts() {
        let searched = tool_search(&json!({"query": "run status", "limit": 1}));
        athena_core_control::validate_session_tool_output("tool_search", &searched)
            .expect("tool-search result contract");

        let skills = list_skills(athena_core_control::ToolSurface::SessionAgent);
        athena_core_control::validate_session_tool_output("athena_skill", &skills)
            .expect("skill-list result contract");

        let question = request_user_input(&json!({
            "summary": "Choose a target",
            "questions": [{
                "question": "Which target?",
                "header": "Target",
                "options": [{"label": "Production", "description": "Deploy live"}]
            }]
        }))
        .expect("canonical question");
        athena_core_control::validate_session_tool_output("request_user_input", &question.value)
            .expect("user-input result contract");
    }

    #[test]
    fn tool_search_defaults_to_five_matches() {
        let searched = tool_search(&json!({"query": "athena"}));
        assert_eq!(
            searched["activated_tools"]
                .as_array()
                .expect("activated tool matches")
                .len(),
            5
        );
    }

    #[test]
    fn python_exceptions_preserve_the_cell_output_and_fail_the_call() {
        for error in [None, Some("ValueError: invalid value")] {
            let cell = json!({"stdout":"before", "stderr":"warning", "error":error,
                              "result":null, "display_outputs_truncated":false});
            let output = validated_success_output(
                "athena_python",
                ToolMutationTier::Mutating,
                SessionToolOutput::success(cell.clone()),
            );
            assert_eq!(output.value, cell);
            assert_eq!(output.is_error, error.is_some());
        }
    }

    #[test]
    fn central_output_gate_rejects_only_invalid_success_values() {
        let patch = validated_success_output(
            "apply_patch",
            ToolMutationTier::Mutating,
            SessionToolOutput::success(json!("Applied patch to files:\nupdate src/lib.rs")),
        );
        assert!(!patch.is_error);

        let invalid_patch = validated_success_output(
            "apply_patch",
            ToolMutationTier::Mutating,
            SessionToolOutput::success(json!({"operation": "apply_patch"})),
        );
        assert!(invalid_patch.is_error);
        assert_eq!(invalid_patch.value["failure"]["certainty"], "unknown");
        assert_eq!(
            invalid_patch.value["failure"]["code"],
            "session_tool_output_contract_violation"
        );
        assert_eq!(invalid_patch.value["failure"]["retryable"], false);

        let invalid = validated_success_output(
            "current_time",
            ToolMutationTier::ReadOnly,
            SessionToolOutput::success(json!({"unexpected": true})),
        );
        assert!(invalid.is_error);
        assert_eq!(invalid.value["failure"]["certainty"], "known");
        assert!(invalid.value["failure"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("output contract violation")));

        let existing_error = SessionToolOutput::error(ApplicationError::known(
            FailureKind::Unavailable,
            "upstream_failure",
            "upstream failure",
        ));
        assert_eq!(
            validated_success_output(
                "current_time",
                ToolMutationTier::ReadOnly,
                existing_error.clone(),
            ),
            existing_error
        );
    }

    #[tokio::test]
    async fn queue_wait_is_unbounded() {
        let executor = executor(1);
        let held = executor
            .application
            .permits
            .clone()
            .acquire_owned()
            .await
            .expect("capacity permit");
        let mut waiting = Vec::new();
        for _ in 0..100 {
            let executor = executor.clone();
            waiting.push(tokio::spawn(async move {
                executor.execute(request("current_time")).await
            }));
        }
        tokio::task::yield_now().await;
        assert!(waiting.iter().all(|task| !task.is_finished()));
        drop(held);
        for task in waiting {
            let output = task.await.expect("queued call joins");
            assert!(!output.is_error, "queued call failed: {}", output.value);
        }
    }

    #[test]
    fn request_user_input_is_normalized_directly_in_rust() {
        let output = request_user_input(&json!({
            "summary": "Choose a target",
            "questions": [{
                "question": "Which target?",
                "header": "Target",
                "options": [{"label": "Production", "description": "Deploy live"}],
                "allow_other": true
            }]
        }))
        .expect("canonical question");
        let output =
            validated_success_output("request_user_input", ToolMutationTier::ReadOnly, output);
        assert!(!output.is_error);
        let question = output.deferred_question.expect("deferred question");
        assert_eq!(question.questions[0].id, "target");
        assert_eq!(question.questions[0].options[0].label, "Production");
        assert_eq!(output.value["summary"], "Choose a target");
        assert_eq!(output.value["waiting_for_user"], true);
    }
}
