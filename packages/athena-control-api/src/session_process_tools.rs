//! Typed control-plane adapter for endpoint-memory process sessions.
//!
//! The daemon owns live process handles. The control plane owns the durable
//! route needed to address a handle again without silently retargeting it to a
//! newer attachment selection or endpoint generation.

use crate::ApplicationError;

use std::time::Duration;

use athena_core_control::{FailureCertainty, SessionAttachmentRoute};
use athena_core_control_service::store::{
    session_attachments::resolve_attachment_selection,
    session_process_sessions::{self, CreateProcessSessionRoute, ProcessSessionRoute},
    PgCoreControlStore, StoreError,
};
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, CancelCommand, InteractProcessSessionCommand,
    MaterializationFence, ProcessSessionPhase, ProcessSessionResult, StartProcessSessionCommand,
    TerminateProcessSessionCommand,
};
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::endpoint_transport::EndpointResponseWaiters;

const MODEL_OUTPUT_CAP_BYTES: usize = 40_000;
const ENDPOINT_COLLECTION_CAP_BYTES: usize = 1024 * 1024;

fn error(status: StatusCode, detail: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn store_error(error_value: StoreError, certainty: FailureCertainty) -> ApplicationError {
    match certainty {
        FailureCertainty::Known => ApplicationError::known_from_store_error(error_value),
        FailureCertainty::Unknown => {
            ApplicationError::outcome_unknown_from_store_error(error_value)
        }
    }
}

fn observation_store_error(effect: ProcessCommandEffect, error: StoreError) -> ApplicationError {
    // The endpoint has already returned a result. Losing its observation cannot
    // establish that a dispatched mutation had no effect, even for a conflict.
    let certainty = match effect {
        ProcessCommandEffect::ReadOnly => FailureCertainty::Known,
        ProcessCommandEffect::Mutating => FailureCertainty::Unknown,
    };
    store_error(error, certainty)
}

fn required_text(input: &Value, field: &str) -> Result<String, ApplicationError> {
    input
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            error(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("{field} is required"),
            )
        })
}

fn process_session_id(input: &Value) -> Result<Uuid, ApplicationError> {
    let raw = required_text(input, "process_session_id")?;
    Uuid::parse_str(&raw).map_err(|_| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "process_session_id must be a UUID",
        )
    })
}

fn interrupted_exec_process_session_id(tool_name: &str, turn_call_id: Uuid) -> Option<Uuid> {
    (tool_name == "exec_command").then_some(turn_call_id)
}

fn interaction_command_scope(
    action: &str,
    process_session_id: Uuid,
    command_id: Uuid,
) -> Option<String> {
    let operation = match action {
        "poll" => "poll",
        "write" => "write",
        "terminate" => "terminate",
        _ => return None,
    };
    Some(format!(
        "process-{operation}:{process_session_id}:{command_id}"
    ))
}

fn exact_generation(value: i64) -> Result<ComputeEndpointConnectionGeneration, ApplicationError> {
    let value = u64::try_from(value).map_err(|_| {
        error(
            StatusCode::CONFLICT,
            "process session route has an invalid endpoint generation",
        )
    })?;
    ComputeEndpointConnectionGeneration::new(value)
        .map_err(|error_value| error(StatusCode::CONFLICT, error_value.to_string()))
}

fn route_geometry(
    route: &SessionAttachmentRoute,
) -> Result<(Uuid, Uuid, i64, &str, &str), ApplicationError> {
    let materialization_binding_id = route.materialization_binding_id.ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "exec_command requires a materialized session attachment",
        )
    })?;
    let compute_endpoint_id = route.compute_endpoint_id.ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "exec_command requires a connected attachment host",
        )
    })?;
    let connection_generation = route.connection_generation.ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "exec_command route has no endpoint generation",
        )
    })?;
    let target_kind = route.target_kind.as_deref().ok_or_else(|| {
        error(
            StatusCode::CONFLICT,
            "exec_command route has no materialization target kind",
        )
    })?;
    let worktree_path = route.worktree_path.as_deref().ok_or_else(|| {
        error(
            StatusCode::CONFLICT,
            "exec_command route has no materialized path",
        )
    })?;
    Ok((
        materialization_binding_id,
        compute_endpoint_id,
        connection_generation,
        target_kind,
        worktree_path,
    ))
}

async fn verify_sampled_route(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &SessionAttachmentRoute,
) -> Result<(Uuid, Uuid, i64), ApplicationError> {
    let (binding_id, endpoint_id, generation, target_kind, worktree_path) = route_geometry(route)?;
    let selection = resolve_attachment_selection(
        store.pool(),
        lab_id,
        session_id,
        user_id,
        route.attachment_id,
    )
    .await
    .map_err(|error| store_error(error, FailureCertainty::Known))?
    .ok_or_else(|| error(StatusCode::NOT_FOUND, "session attachment was not found"))?;
    let current = &selection.surface;
    let unchanged = selection.workspace_id == route.workspace_id
        && selection.selection_version == route.selection_version
        && selection.selected_authoring_context_id == route.authoring_context_id
        && selection.branch_name == route.branch_name
        && selection.published_head_sha == route.published_head_sha
        && current.materialization_binding_id == Some(binding_id)
        && current.host_compute_endpoint_id == Some(endpoint_id)
        && current.connection_generation == Some(generation)
        && current.target_kind == target_kind
        && current.worktree_path.as_deref() == Some(worktree_path);
    if !unchanged {
        return Err(error(
            StatusCode::CONFLICT,
            "sampled attachment route changed before process execution",
        ));
    }
    Ok((binding_id, endpoint_id, generation))
}

fn materialization(route: &SessionAttachmentRoute, binding_id: Uuid) -> MaterializationFence {
    MaterializationFence {
        workspace_id: route.workspace_id.to_string(),
        authoring_context_id: route.authoring_context_id.to_string(),
        context_materialization_binding_id: binding_id.to_string(),
        branch_name: route.branch_name.clone(),
    }
}

fn phase_state(result: &ProcessSessionResult) -> Result<(&'static str, bool), &'static str> {
    match ProcessSessionPhase::try_from(result.phase) {
        Ok(ProcessSessionPhase::Running) => Ok(("running", true)),
        Ok(ProcessSessionPhase::Exited) => Ok(("exited", false)),
        Ok(ProcessSessionPhase::Terminated) => Ok(("terminated", false)),
        Ok(ProcessSessionPhase::Lost) => Ok(("lost", false)),
        Ok(ProcessSessionPhase::Unspecified) | Err(_) => {
            Err("endpoint returned an invalid process session phase")
        }
    }
}

fn utf8_prefix_boundary(value: &str, mut limit: usize) -> usize {
    limit = limit.min(value.len());
    while limit > 0 && !value.is_char_boundary(limit) {
        limit -= 1;
    }
    limit
}

fn utf8_suffix_boundary(value: &str, mut start: usize) -> usize {
    start = start.min(value.len());
    while start < value.len() && !value.is_char_boundary(start) {
        start += 1;
    }
    start
}

fn model_output_projection(output: &[u8]) -> (String, usize, usize, bool) {
    let output = String::from_utf8_lossy(output);
    let original_bytes = output.len();
    if original_bytes <= MODEL_OUTPUT_CAP_BYTES {
        return (output.into_owned(), original_bytes, 0, false);
    }
    const MARKER: &str = "\n...[model output truncated; middle omitted]...\n";
    let available = MODEL_OUTPUT_CAP_BYTES.saturating_sub(MARKER.len());
    let head_budget = available / 2;
    let tail_budget = available.saturating_sub(head_budget);
    let head_end = utf8_prefix_boundary(&output, head_budget);
    let tail_start = utf8_suffix_boundary(&output, output.len().saturating_sub(tail_budget));
    let mut projected = String::with_capacity(MODEL_OUTPUT_CAP_BYTES);
    projected.push_str(&output[..head_end]);
    projected.push_str(MARKER);
    projected.push_str(&output[tail_start..]);
    let omitted = original_bytes.saturating_sub(head_end + output.len().saturating_sub(tail_start));
    (projected, original_bytes, omitted, true)
}

fn project_result(result: &ProcessSessionResult) -> Result<(Value, &'static str), &'static str> {
    let (state, running) = phase_state(result)?;
    let (output, model_original_bytes, model_omitted_bytes, model_truncated) =
        model_output_projection(&result.output);
    Ok((
        json!({
            "process_session_id": result.process_session_id,
            "phase": state,
            "running": running,
            "exit_code": result.exit_code,
            "tty": result.tty,
            "output": output,
            "output_truncation": {
                "strategy": "head_tail",
                "collection_cap_bytes": ENDPOINT_COLLECTION_CAP_BYTES,
                "collection_original_bytes": result.original_output_bytes,
                "collection_omitted_bytes": result.omitted_output_bytes,
                "collection_truncated": result.truncated,
                "model_cap_bytes": MODEL_OUTPUT_CAP_BYTES,
                "model_original_bytes": model_original_bytes,
                "model_omitted_bytes": model_omitted_bytes,
                "model_truncated": model_truncated,
            },
        }),
        state,
    ))
}

enum ProcessRoundTripFailure {
    /// Read-only failures and rejected mutations do not require marking the
    /// route ambiguous. Producer certainty is preserved in the response.
    Confirmed {
        response: ApplicationError,
        failure: athena_core_control::Failure,
    },
    /// The command may have crossed the durable dispatch boundary. Keep the
    /// exact route uncertain and require explicit reconciliation.
    Ambiguous(ApplicationError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProcessCommandEffect {
    ReadOnly,
    Mutating,
}

impl ProcessRoundTripFailure {
    fn confirmed(response: ApplicationError, failure: athena_core_control::Failure) -> Self {
        Self::Confirmed { response, failure }
    }

    fn into_error(self) -> ApplicationError {
        match self {
            Self::Confirmed { response, .. } | Self::Ambiguous(response) => response,
        }
    }
}

fn transport_failure(
    effect: ProcessCommandEffect,
    failure: crate::endpoint_transport::EndpointCommandRoundTripFailure,
) -> ProcessRoundTripFailure {
    if effect == ProcessCommandEffect::ReadOnly {
        let message = match &failure {
            crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(message)
            | crate::endpoint_transport::EndpointCommandRoundTripFailure::Indeterminate(message) => {
                message.clone()
            }
            crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut => {
                "endpoint process-session probe timed out".to_owned()
            }
        };
        return ProcessRoundTripFailure::confirmed(
            crate::workspaces_control::endpoint_read_round_trip_failure_error(failure),
            athena_core_control::Failure::known(
                athena_core_control::FailureKind::FailedPrecondition,
                "process_session_probe_failed",
                message,
            ),
        );
    }
    match failure {
        crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(message) => {
            ProcessRoundTripFailure::confirmed(
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                    crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(
                        message.clone(),
                    ),
                ),
                athena_core_control::Failure::known(
                    athena_core_control::FailureKind::FailedPrecondition,
                    "endpoint_command_not_persisted",
                    message,
                ),
            )
        }
        crate::endpoint_transport::EndpointCommandRoundTripFailure::Indeterminate(message) => {
            ProcessRoundTripFailure::Ambiguous(
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                    crate::endpoint_transport::EndpointCommandRoundTripFailure::Indeterminate(
                        message,
                    ),
                ),
            )
        }
        crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut => {
            ProcessRoundTripFailure::Ambiguous(
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                    crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut,
                ),
            )
        }
    }
}

fn process_protocol_failure(
    effect: ProcessCommandEffect,
    message: &'static str,
) -> ProcessRoundTripFailure {
    let response = if effect == ProcessCommandEffect::Mutating {
        ApplicationError::outcome_unknown_from_status(StatusCode::BAD_GATEWAY, message)
    } else {
        ApplicationError::known_from_status(StatusCode::BAD_GATEWAY, message)
    };
    if effect == ProcessCommandEffect::Mutating {
        ProcessRoundTripFailure::Ambiguous(response)
    } else {
        ProcessRoundTripFailure::confirmed(
            response,
            athena_core_control::Failure::known(
                athena_core_control::FailureKind::FailedPrecondition,
                "invalid_process_session_result",
                message,
            ),
        )
    }
}

fn process_result(
    result: athena_proto::runtime::endpoint::v1::CommandResult,
    expected_process_session_id: Uuid,
    effect: ProcessCommandEffect,
) -> Result<ProcessSessionResult, ProcessRoundTripFailure> {
    match result.outcome {
        Some(command_result::Outcome::ProcessSession(result))
            if result.process_session_id == expected_process_session_id.to_string() =>
        {
            Ok(result)
        }
        Some(command_result::Outcome::ProcessSession(_)) => Err(process_protocol_failure(
            effect,
            "endpoint returned a different process session identity",
        )),
        Some(command_result::Outcome::Failure(failure))
            if effect == ProcessCommandEffect::Mutating
                && crate::endpoint_transport::failure_outcome_is_unknown(&failure) =>
        {
            Err(ProcessRoundTripFailure::Ambiguous(
                ApplicationError::from_protocol_failure(
                    failure,
                    athena_core_control::FailureCertainty::Unknown,
                )
                .with_http_status(StatusCode::CONFLICT),
            ))
        }
        Some(command_result::Outcome::Failure(failure)) => {
            let invalid_certainty = match effect {
                ProcessCommandEffect::ReadOnly => FailureCertainty::Known,
                ProcessCommandEffect::Mutating => FailureCertainty::Unknown,
            };
            let error = ApplicationError::from_protocol_failure(failure, invalid_certainty)
                .with_http_status(StatusCode::CONFLICT);
            let failure = error.failure.clone();
            Err(ProcessRoundTripFailure::confirmed(error, failure))
        }
        _ => Err(process_protocol_failure(
            effect,
            "endpoint returned an invalid process session result",
        )),
    }
}

fn lost_projection(
    process_session_id: Uuid,
    tty: bool,
    failure: athena_core_control::Failure,
) -> Value {
    json!({
        "process_session_id": process_session_id,
        "phase": "lost",
        "running": false,
        "exit_code": null,
        "tty": tty,
        "output": "",
        "output_truncation": {
            "strategy": "head_tail",
            "collection_cap_bytes": ENDPOINT_COLLECTION_CAP_BYTES,
            "collection_original_bytes": 0,
            "collection_omitted_bytes": 0,
            "collection_truncated": false,
            "model_cap_bytes": MODEL_OUTPUT_CAP_BYTES,
            "model_original_bytes": 0,
            "model_omitted_bytes": 0,
            "model_truncated": false,
        },
        "failure": failure,
    })
}

async fn round_trip(
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    route: &ProcessSessionRoute,
    command_id: Uuid,
    payload: endpoint_command::Payload,
    timeout: Duration,
    effect: ProcessCommandEffect,
) -> Result<(Value, &'static str, Option<i32>), ProcessRoundTripFailure> {
    let generation = exact_generation(route.connection_generation).map_err(|response| {
        ProcessRoundTripFailure::confirmed(
            response,
            athena_core_control::Failure::known(
                athena_core_control::FailureKind::FailedPrecondition,
                "invalid_endpoint_generation",
                "process session route has an invalid endpoint generation",
            ),
        )
    })?;
    let result = crate::workspaces_control::endpoint_round_trip_outcome_on_generation_with_id(
        runtime,
        waiters,
        route.compute_endpoint_id,
        generation,
        command_id,
        payload,
        timeout,
    )
    .await
    .map_err(|failure| transport_failure(effect, failure))?;
    let result = process_result(result, route.id, effect)?;
    if result.tty != route.tty
        && !matches!(
            ProcessSessionPhase::try_from(result.phase),
            Ok(ProcessSessionPhase::Lost)
        )
    {
        return Err(process_protocol_failure(
            effect,
            "endpoint returned mismatched process session metadata",
        ));
    }
    let exit_code = result.exit_code;
    let (projected, state) =
        project_result(&result).map_err(|message| process_protocol_failure(effect, message))?;
    Ok((projected, state, exit_code))
}

async fn cancel_interrupted_interaction(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    interrupted_call_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    user_id: Uuid,
    input: &Value,
) -> Result<(), ApplicationError> {
    let process_session_id = process_session_id(input)?;
    let Some(route) = session_process_sessions::load_for_actor(
        store.pool(),
        process_session_id,
        session_id,
        Some(transcript_id),
        user_id,
    )
    .await
    .map_err(|error| store_error(error, FailureCertainty::Known))?
    else {
        return Ok(());
    };
    let action = required_text(input, "action")?;
    let Some(target_scope) =
        interaction_command_scope(&action, process_session_id, interrupted_call_id)
    else {
        // Validation fails before an endpoint command exists for an unknown
        // action, so there is no remote interaction to cancel.
        return Ok(());
    };
    cancel_endpoint_command(
        runtime,
        waiters,
        &route,
        &target_scope,
        "session interrupt cancelled the active process interaction",
    )
    .await
}

async fn cancel_endpoint_command(
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    route: &ProcessSessionRoute,
    target_scope: &str,
    reason: &str,
) -> Result<(), ApplicationError> {
    let target_command_id =
        crate::endpoint_transport::endpoint_command_id(route.compute_endpoint_id, target_scope);
    let cancel_command_id = crate::endpoint_transport::endpoint_command_id(
        route.compute_endpoint_id,
        &format!("process-cancel:{target_command_id}"),
    );
    let result = crate::workspaces_control::endpoint_round_trip_outcome_on_generation_with_id(
        runtime,
        waiters,
        route.compute_endpoint_id,
        exact_generation(route.connection_generation)?,
        cancel_command_id,
        endpoint_command::Payload::Cancel(CancelCommand {
            target_command_id: target_command_id.to_string(),
            reason: reason.to_string(),
        }),
        Duration::from_secs(10),
    )
    .await
    .map_err(crate::workspaces_control::endpoint_mutation_round_trip_failure_error)?;
    match result.outcome {
        Some(command_result::Outcome::Completed(_)) => Ok(()),
        Some(command_result::Outcome::Failure(failure)) => {
            Err(ApplicationError::from_protocol_failure(
                failure,
                athena_core_control::FailureCertainty::Unknown,
            )
            .with_http_status(StatusCode::CONFLICT))
        }
        _ => Err(ApplicationError::outcome_unknown_from_status(
            StatusCode::BAD_GATEWAY,
            "endpoint returned an invalid process interaction cancellation result",
        )),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn start(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    command_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    transcript_id: Option<Uuid>,
    user_id: Uuid,
    input: &Value,
    sampled_route: &SessionAttachmentRoute,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    let cmd = required_text(input, "cmd")?;
    let (binding_id, endpoint_id, generation) =
        verify_sampled_route(store, lab_id, session_id, user_id, sampled_route).await?;
    store
        .authorization()
        .check_lab_action(
            &mut *store
                .pool()
                .acquire()
                .await
                .map_err(StoreError::from)
                .map_err(|error| store_error(error, FailureCertainty::Known))?,
            lab_id,
            athena_core_control::LabAction::ManageAttachments,
        )
        .await
        .map_err(|error| store_error(error, FailureCertainty::Known))?;
    crate::tool_application::require_not_cancelled(cancellation)?;
    let tty = input.get("tty").and_then(Value::as_bool).unwrap_or(false);
    let process_route = session_process_sessions::create_starting(
        store.pool(),
        CreateProcessSessionRoute {
            id: command_id,
            session_id,
            transcript_id,
            user_id,
            attachment_id: sampled_route.attachment_id,
            start_turn_call_id: transcript_id.map(|_| command_id),
            compute_endpoint_id: endpoint_id,
            connection_generation: generation,
            materialization_binding_id: binding_id,
            tty,
        },
    )
    .await
    .map_err(|error| store_error(error, FailureCertainty::Known))?;
    if process_route.attachment_id != sampled_route.attachment_id
        || process_route.compute_endpoint_id != endpoint_id
        || process_route.connection_generation != generation
        || process_route.materialization_binding_id != binding_id
        || process_route.tty != tty
    {
        return Err(error(
            StatusCode::CONFLICT,
            "process session identity was already bound to a different route",
        ));
    }
    if let Some(projection) = process_route
        .terminal_projection()
        .map_err(|error| store_error(error, FailureCertainty::Known))?
    {
        return Ok(projection.clone());
    }
    let workdir = input
        .get("workdir")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let yield_time_ms = input
        .get("yield_time_ms")
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or(10_000)
        .clamp(250, 30_000);
    let payload = endpoint_command::Payload::StartProcessSession(StartProcessSessionCommand {
        materialization: Some(materialization(sampled_route, binding_id)),
        process_session_id: command_id.to_string(),
        cmd,
        workdir,
        tty,
        yield_time_ms,
    });
    let endpoint_command_id = crate::endpoint_transport::endpoint_command_id(
        process_route.compute_endpoint_id,
        &format!("process-start:{command_id}"),
    );
    if cancellation.is_cancelled() {
        let interrupted = crate::tool_application::interrupted_error();
        let projection = lost_projection(
            process_route.id,
            process_route.tty,
            interrupted.failure.clone(),
        );
        session_process_sessions::record_observation(
            store.pool(),
            &process_route,
            endpoint_command_id,
            "lost",
            None,
            &projection,
        )
        .await
        .map_err(|error| store_error(error, FailureCertainty::Known))?;
        return Err(interrupted);
    }
    let observed = round_trip(
        runtime,
        waiters,
        &process_route,
        endpoint_command_id,
        payload,
        Duration::from_millis(u64::from(yield_time_ms) + 5_000),
        ProcessCommandEffect::Mutating,
    )
    .await;
    let (value, state, exit_code) = match observed {
        Ok(observed) => observed,
        Err(ProcessRoundTripFailure::Confirmed {
            failure,
            response: _,
        }) => {
            let projection = lost_projection(process_route.id, process_route.tty, failure);
            return session_process_sessions::record_observation(
                store.pool(),
                &process_route,
                endpoint_command_id,
                "lost",
                None,
                &projection,
            )
            .await
            .map_err(|error| store_error(error, FailureCertainty::Known));
        }
        Err(failure) => {
            if let Err(store_error) = session_process_sessions::record_outcome_unknown(
                store.pool(),
                &process_route,
                endpoint_command_id,
            )
            .await
            {
                tracing::warn!(
                    process_session_id = %process_route.id,
                    %store_error,
                    "failed to preserve ambiguous process start outcome"
                );
            }
            return Err(failure
                .into_error()
                .with_process_session_id(process_route.id));
        }
    };
    session_process_sessions::record_observation(
        store.pool(),
        &process_route,
        endpoint_command_id,
        state,
        exit_code,
        &value,
    )
    .await
    .map_err(|error| {
        observation_store_error(ProcessCommandEffect::Mutating, error)
            .with_process_session_id(process_route.id)
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn interact(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    command_id: Uuid,
    session_id: Uuid,
    transcript_id: Option<Uuid>,
    user_id: Uuid,
    input: &Value,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    crate::tool_application::require_not_cancelled(cancellation)?;
    let process_session_id = process_session_id(input)?;
    let route = session_process_sessions::load_for_actor(
        store.pool(),
        process_session_id,
        session_id,
        transcript_id,
        user_id,
    )
    .await
    .map_err(|error| store_error(error, FailureCertainty::Known))?
    .ok_or_else(|| error(StatusCode::NOT_FOUND, "process session was not found"))?;
    let action = required_text(input, "action")?;
    let (payload, command_scope, timeout, effect) = match action.as_str() {
        "poll" => {
            let yield_time_ms = input
                .get("yield_time_ms")
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())
                .unwrap_or(5_000)
                .clamp(250, 30_000);
            (
                endpoint_command::Payload::InteractProcessSession(InteractProcessSessionCommand {
                    process_session_id: process_session_id.to_string(),
                    chars: None,
                    yield_time_ms,
                }),
                interaction_command_scope("poll", process_session_id, command_id)
                    .expect("poll is a valid process interaction action"),
                Duration::from_millis(u64::from(yield_time_ms) + 5_000),
                ProcessCommandEffect::ReadOnly,
            )
        }
        "write" => {
            let chars = input
                .get("chars")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "write_stdin action=write requires chars",
                    )
                })?
                .as_bytes()
                .to_vec();
            let yield_time_ms = input
                .get("yield_time_ms")
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())
                .unwrap_or(5_000)
                .clamp(250, 30_000);
            (
                endpoint_command::Payload::InteractProcessSession(InteractProcessSessionCommand {
                    process_session_id: process_session_id.to_string(),
                    chars: Some(chars),
                    yield_time_ms,
                }),
                interaction_command_scope("write", process_session_id, command_id)
                    .expect("write is a valid process interaction action"),
                Duration::from_millis(u64::from(yield_time_ms) + 5_000),
                ProcessCommandEffect::Mutating,
            )
        }
        "terminate" => {
            let reason = input
                .get("reason")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or("explicit write_stdin termination")
                .to_string();
            (
                endpoint_command::Payload::TerminateProcessSession(
                    TerminateProcessSessionCommand {
                        process_session_id: process_session_id.to_string(),
                        reason,
                    },
                ),
                interaction_command_scope("terminate", process_session_id, command_id)
                    .expect("terminate is a valid process interaction action"),
                Duration::from_secs(10),
                ProcessCommandEffect::Mutating,
            )
        }
        _ => {
            return Err(error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "write_stdin action must be poll, write, or terminate",
            ))
        }
    };
    if let Some(projection) = route
        .terminal_projection()
        .map_err(|error| store_error(error, FailureCertainty::Known))?
    {
        return Ok(projection.clone());
    }
    if matches!(effect, ProcessCommandEffect::Mutating) {
        let mut connection = store
            .pool()
            .acquire()
            .await
            .map_err(StoreError::from)
            .map_err(|error| store_error(error, FailureCertainty::Known))?;
        let lab_id = sqlx::query_scalar!(
            "SELECT lab_id FROM athena_sessions WHERE id = $1",
            session_id
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(StoreError::from)
        .map_err(|error| store_error(error, FailureCertainty::Known))?;
        store
            .authorization()
            .check_lab_action(
                &mut connection,
                lab_id,
                athena_core_control::LabAction::ManageAttachments,
            )
            .await
            .map_err(|error| store_error(error, FailureCertainty::Known))?;
    }
    let endpoint_command_id =
        crate::endpoint_transport::endpoint_command_id(route.compute_endpoint_id, &command_scope);
    crate::tool_application::require_not_cancelled(cancellation)?;
    let observed = round_trip(
        runtime,
        waiters,
        &route,
        endpoint_command_id,
        payload,
        timeout,
        effect,
    )
    .await;
    let (value, state, exit_code) = match observed {
        Ok(observed) => observed,
        Err(ProcessRoundTripFailure::Confirmed { response, .. }) => {
            // A read-only probe or a rejected mutation leaves the existing
            // process route valid, regardless of a read producer's certainty.
            return Err(response);
        }
        Err(ProcessRoundTripFailure::Ambiguous(response)) => {
            if let Err(store_error) = session_process_sessions::record_outcome_unknown(
                store.pool(),
                &route,
                endpoint_command_id,
            )
            .await
            {
                tracing::warn!(
                    %process_session_id,
                    %store_error,
                    "failed to preserve ambiguous process interaction outcome"
                );
            }
            return Err(response);
        }
    };
    session_process_sessions::record_observation(
        store.pool(),
        &route,
        endpoint_command_id,
        state,
        exit_code,
        &value,
    )
    .await
    .map_err(|error| observation_store_error(effect, error))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn terminate_for_interrupt(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    interrupted_call_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    user_id: Uuid,
    tool_name: &str,
    input: &Value,
) -> Result<(), ApplicationError> {
    // Once exec_command has returned a running process_session_id, the child
    // is explicitly handed off. Interrupting a later poll/write cancels only
    // that interaction and must never kill the handed-off process.
    if tool_name == "write_stdin" {
        return cancel_interrupted_interaction(
            store,
            runtime,
            waiters,
            interrupted_call_id,
            session_id,
            transcript_id,
            user_id,
            input,
        )
        .await;
    }
    let Some(process_session_id) =
        interrupted_exec_process_session_id(tool_name, interrupted_call_id)
    else {
        return Ok(());
    };
    let Some(route) = session_process_sessions::load_for_actor(
        store.pool(),
        process_session_id,
        session_id,
        Some(transcript_id),
        user_id,
    )
    .await
    .map_err(|error| store_error(error, FailureCertainty::Known))?
    else {
        return Ok(());
    };
    if route.state != "starting" && route.state != "running" {
        return Ok(());
    }
    if let Err(error) = cancel_endpoint_command(
        runtime,
        waiters,
        &route,
        &format!("process-start:{interrupted_call_id}"),
        "session interrupt cancelled the queued process start",
    )
    .await
    {
        tracing::warn!(
            %process_session_id,
            "failed to cancel queued process start before explicit termination: {error:?}"
        );
    }
    let payload =
        endpoint_command::Payload::TerminateProcessSession(TerminateProcessSessionCommand {
            process_session_id: process_session_id.to_string(),
            reason: "session interrupt".to_string(),
        });
    let endpoint_command_id = crate::endpoint_transport::endpoint_command_id(
        route.compute_endpoint_id,
        &format!("process-interrupt:{process_session_id}:{interrupted_call_id}"),
    );
    let observed = round_trip(
        runtime,
        waiters,
        &route,
        endpoint_command_id,
        payload,
        Duration::from_secs(10),
        ProcessCommandEffect::Mutating,
    )
    .await;
    let (value, state, exit_code) = match observed {
        Ok(observed) => observed,
        Err(ProcessRoundTripFailure::Confirmed { response, .. }) => {
            // A definitely unpersisted interrupt cannot change the process
            // route, so do not overwrite its last observed state as unknown.
            return Err(response);
        }
        Err(ProcessRoundTripFailure::Ambiguous(response)) => {
            if let Err(store_error) = session_process_sessions::record_outcome_unknown(
                store.pool(),
                &route,
                endpoint_command_id,
            )
            .await
            {
                tracing::warn!(
                    %process_session_id,
                    %store_error,
                    "failed to preserve ambiguous interrupted exec outcome"
                );
            }
            return Err(response);
        }
    };
    session_process_sessions::record_observation(
        store.pool(),
        &route,
        endpoint_command_id,
        state,
        exit_code,
        &value,
    )
    .await
    .map_err(|error| observation_store_error(ProcessCommandEffect::Mutating, error))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed_process_result(code: &str) -> athena_proto::runtime::endpoint::v1::CommandResult {
        athena_proto::runtime::endpoint::v1::CommandResult {
            outcome: Some(command_result::Outcome::Failure(
                athena_proto::common::v1::Failure {
                    code: code.to_string(),
                    message: "start failed".to_string(),
                    retryable: false,
                    kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
                    certainty: if code == "spawn_failed" {
                        athena_proto::common::v1::FailureCertainty::Known as i32
                    } else {
                        athena_proto::common::v1::FailureCertainty::Unknown as i32
                    },
                },
            )),
            ..Default::default()
        }
    }

    #[test]
    fn model_projection_keeps_both_edges_within_the_cap() {
        let input = vec![b'a'; MODEL_OUTPUT_CAP_BYTES * 2];
        let (output, original, omitted, truncated) = model_output_projection(&input);
        assert!(truncated);
        assert_eq!(original, input.len());
        assert!(omitted > 0);
        assert!(output.len() <= MODEL_OUTPUT_CAP_BYTES);
        assert!(output.starts_with("aaaa"));
        assert!(output.ends_with("aaaa"));
        assert!(output.contains("middle omitted"));
    }

    #[test]
    fn stop_only_terminates_an_inflight_exec_start() {
        let turn_call_id = Uuid::new_v4();
        assert_eq!(
            interrupted_exec_process_session_id("exec_command", turn_call_id),
            Some(turn_call_id)
        );
        assert_eq!(
            interrupted_exec_process_session_id("write_stdin", turn_call_id),
            None
        );
    }

    #[test]
    fn process_start_failure_classification_preserves_ambiguity() {
        let process_id = Uuid::new_v4();
        for code in [
            "request_timeout",
            athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
            "",
            "process_session_interaction_cancelled",
            "process_session_identity_failed",
            "process_session_io_failed",
            "process_session_journal_failed",
        ] {
            assert!(matches!(
                process_result(
                    failed_process_result(code),
                    process_id,
                    ProcessCommandEffect::Mutating,
                ),
                Err(ProcessRoundTripFailure::Ambiguous(_))
            ));
        }
        assert!(matches!(
            process_result(
                failed_process_result("spawn_failed"),
                process_id,
                ProcessCommandEffect::Mutating,
            ),
            Err(ProcessRoundTripFailure::Confirmed { .. })
        ));
    }

    #[test]
    fn observation_persistence_uses_the_dispatched_effect_not_the_store_error_kind() {
        for conflict in [false, true] {
            let make_error = || {
                if conflict {
                    StoreError::Conflict("process route changed after dispatch".to_owned())
                } else {
                    StoreError::Database(sqlx::Error::PoolTimedOut)
                }
            };
            let known = store_error(make_error(), FailureCertainty::Known);
            for (effect, certainty) in [
                (ProcessCommandEffect::ReadOnly, FailureCertainty::Known),
                (ProcessCommandEffect::Mutating, FailureCertainty::Unknown),
            ] {
                let actual = observation_store_error(effect, make_error());
                let mut expected = known.failure.clone();
                expected.certainty = certainty;
                assert_eq!(actual.status(), known.status());
                assert_eq!(actual.failure, expected);
            }
        }
    }

    #[test]
    fn process_failure_projection_preserves_certainty_and_retryability_independently() {
        use athena_core_control::{Failure, FailureCertainty, FailureKind};
        for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
            for retryable in [false, true] {
                let failure = Failure {
                    kind: FailureKind::Unavailable,
                    code: "process_failure".to_owned(),
                    message: "start failed".to_owned(),
                    retryable,
                    certainty,
                };
                let result = athena_proto::runtime::endpoint::v1::CommandResult {
                    outcome: Some(command_result::Outcome::Failure(
                        crate::application_error::encode_protocol_failure(failure.clone()),
                    )),
                    ..Default::default()
                };
                for effect in [
                    ProcessCommandEffect::ReadOnly,
                    ProcessCommandEffect::Mutating,
                ] {
                    let response = match process_result(result.clone(), Uuid::new_v4(), effect) {
                        Err(ProcessRoundTripFailure::Ambiguous(response)) => {
                            assert_eq!(effect, ProcessCommandEffect::Mutating);
                            assert_eq!(certainty, FailureCertainty::Unknown);
                            response
                        }
                        Err(ProcessRoundTripFailure::Confirmed {
                            response,
                            failure: replayed,
                        }) => {
                            if effect == ProcessCommandEffect::Mutating {
                                assert_eq!(certainty, FailureCertainty::Known);
                            }
                            assert_eq!(replayed, failure);
                            response
                        }
                        Ok(_) => panic!("failed command"),
                    };
                    assert_eq!(response.status(), StatusCode::CONFLICT);
                    assert_eq!(response.failure, failure);
                }
            }
        }
        let failure = process_protocol_failure(ProcessCommandEffect::Mutating, "invalid result");
        assert!(matches!(failure, ProcessRoundTripFailure::Ambiguous(_)));
        assert_eq!(
            failure.into_error().failure.certainty,
            FailureCertainty::Unknown
        );
    }

    #[test]
    fn process_poll_failures_never_invalidate_the_existing_route() {
        let process_id = Uuid::new_v4();
        for code in [
            "request_timeout",
            athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
            "process_session_interaction_cancelled",
            "process_session_identity_failed",
            "process_session_journal_failed",
            "process_session_io_failed",
        ] {
            assert!(matches!(
                process_result(
                    failed_process_result(code),
                    process_id,
                    ProcessCommandEffect::ReadOnly,
                ),
                Err(ProcessRoundTripFailure::Confirmed { .. })
            ));
        }
    }

    #[test]
    fn transport_absence_is_confirmed_but_ack_loss_is_ambiguous() {
        assert!(matches!(
            transport_failure(
                ProcessCommandEffect::Mutating,
                crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(
                    "absent".to_owned()
                )
            ),
            ProcessRoundTripFailure::Confirmed { .. }
        ));
        assert!(matches!(
            transport_failure(
                ProcessCommandEffect::Mutating,
                crate::endpoint_transport::EndpointCommandRoundTripFailure::Indeterminate(
                    "unknown".to_owned()
                )
            ),
            ProcessRoundTripFailure::Ambiguous(_)
        ));
        assert!(matches!(
            transport_failure(
                ProcessCommandEffect::Mutating,
                crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut,
            ),
            ProcessRoundTripFailure::Ambiguous(_)
        ));
        assert!(matches!(
            transport_failure(
                ProcessCommandEffect::ReadOnly,
                crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut,
            ),
            ProcessRoundTripFailure::Confirmed { .. }
        ));
    }

    #[test]
    fn confirmed_start_failure_has_a_replayable_terminal_projection() {
        let process_id = Uuid::new_v4();
        let failure = athena_core_control::Failure::known(
            athena_core_control::FailureKind::Unavailable,
            "spawn_failed",
            "start failed",
        )
        .retryable(true);
        let projection = lost_projection(process_id, true, failure.clone());
        assert_eq!(projection["process_session_id"], process_id.to_string());
        assert_eq!(projection["phase"], "lost");
        assert_eq!(projection["running"], false);
        assert_eq!(projection["tty"], true);
        assert_eq!(projection["failure"]["code"], "spawn_failed");
        assert_eq!(
            projection["failure"],
            serde_json::to_value(failure).unwrap()
        );
        for tool_name in ["exec_command", "write_stdin"] {
            athena_core_control::validate_session_tool_output(tool_name, &projection)
                .expect("process result contract");
        }
    }
}
