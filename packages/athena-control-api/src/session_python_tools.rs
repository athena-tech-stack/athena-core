//! Typed control-plane adapter for the persistent daemon-side CPython REPL (`athena_python`).
//!
//! Dispatches `RunPythonCellCommand` over the existing generation-fenced
//! endpoint gRPC stream, minting a fresh short-lived Agent-scoped JWT on every
//! managed Agent call so the kernel never holds long-lived credentials or lab secrets.

use std::time::Duration;

use athena_core_control::{FailureCertainty, SessionAttachmentRoute};
use athena_core_control_service::store::{
    session_attachments::resolve_attachment_selection, PgCoreControlStore, StoreError,
};
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, MaterializationFence, PythonCellResult, RunPythonCellCommand,
};
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{auth::AuthConfig, endpoint_transport::EndpointResponseWaiters, ApplicationError};

const DEFAULT_TIMEOUT_S: u32 = 60;
const MAX_TIMEOUT_S: u32 = 300;
const REPL_JWT_TTL_S: i64 = 1200; // 20 minutes, refreshed on every cell
                                  // Bound durable inline display frames so Agent.items history responses stay
                                  // well under the 4 MiB default gRPC receive limit even when projected as both
                                  // content and structured output.
const DURABLE_DISPLAY_OUTPUTS_MAX_BYTES: usize = 1024 * 1024;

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

fn route_geometry(
    route: &SessionAttachmentRoute,
) -> Result<(Uuid, Uuid, i64, &str, &str), ApplicationError> {
    let binding_id = route.materialization_binding_id.ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "athena_python requires a materialized session attachment",
        )
    })?;
    let endpoint_id = route.compute_endpoint_id.ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "athena_python requires a connected attachment host",
        )
    })?;
    let generation = route.connection_generation.ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "athena_python route has no endpoint generation",
        )
    })?;
    let target_kind = route.target_kind.as_deref().ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "athena_python route has no materialization target kind",
        )
    })?;
    let worktree_path = route.worktree_path.as_deref().ok_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "athena_python route has no materialized path",
        )
    })?;
    Ok((
        binding_id,
        endpoint_id,
        generation,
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
    .map_err(|err| store_error(err, FailureCertainty::Known))?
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
            "sampled attachment route changed before python execution",
        ));
    }
    Ok((binding_id, endpoint_id, generation))
}

fn exact_generation(value: i64) -> Result<ComputeEndpointConnectionGeneration, ApplicationError> {
    let value = u64::try_from(value).map_err(|_| {
        error(
            StatusCode::CONFLICT,
            "python REPL route has an invalid endpoint generation",
        )
    })?;
    ComputeEndpointConnectionGeneration::new(value)
        .map_err(|err| error(StatusCode::CONFLICT, err.to_string()))
}

fn sanitize_nul(value: String) -> String {
    if value.contains('\0') {
        value.replace('\0', "\u{FFFD}")
    } else {
        value
    }
}

async fn project_cell_result(
    store: &PgCoreControlStore,
    parent: Option<Uuid>,
    result: PythonCellResult,
) -> Result<Value, ApplicationError> {
    let mut display_outputs_truncated = result.display_outputs_truncated;
    let mut display_outputs = Vec::new();
    let mut display_bytes = 0usize;
    for frame in result.display_outputs {
        let sanitized = sanitize_nul(frame.data_json);
        let next_bytes = display_bytes.saturating_add(sanitized.len());
        if next_bytes > DURABLE_DISPLAY_OUTPUTS_MAX_BYTES {
            display_outputs_truncated = true;
            break;
        }
        display_bytes = next_bytes;
        display_outputs.push(sanitized);
    }
    let mut payload = json!({
        "display_outputs_truncated": display_outputs_truncated,
        "stdout": sanitize_nul(result.stdout),
        "stderr": sanitize_nul(result.stderr),
        "result": result.result.map(sanitize_nul),
        "error": result.error.as_ref().map(|err| sanitize_nul(err.clone())),
    });
    if let Some(reason) = result.reset_reason {
        payload["reset_reason"] = json!(sanitize_nul(reason));
    }
    if !display_outputs.is_empty() {
        payload["display_outputs"] = json!(display_outputs);
    }
    if let Some(parent) =
        parent.filter(|_| result.error.is_none() && !result.waited_receipt_ids.is_empty())
    {
        let ids = result
            .waited_receipt_ids
            .iter()
            .map(|id| Uuid::parse_str(id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ApplicationError::known_internal("Invalid waited receipt identity"))?;
        let results =
            athena_core_control_service::store::session_receipts::pending_assignment_results(
                store.pool(),
                parent,
                &ids,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
        include_waited_turns(&mut payload, results);
    }
    Ok(payload)
}

// Only delivered results consume their queued wakes. Count the serialized
// envelope too so truncation cannot hide a result from the waiting parent.
fn include_waited_turns(payload: &mut Value, results: Vec<Value>) {
    let mut remaining = crate::turn_driver::MODEL_TOOL_RESULT_BYTE_LIMIT
        .saturating_sub(payload.to_string().len() + r#","waited_turns":[]"#.len());
    let mut delivered = Vec::new();
    for turn in results {
        let bytes = turn.to_string().len() + usize::from(!delivered.is_empty());
        let Some(rest) = remaining.checked_sub(bytes) else {
            break;
        };
        remaining = rest;
        delivered.push(turn);
    }
    if !delivered.is_empty() {
        payload["waited_turns"] = Value::Array(delivered);
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute(
    store: &PgCoreControlStore,
    auth: &AuthConfig,
    runtime: &RuntimePlaneState,
    waiters: &EndpointResponseWaiters,
    command_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    principal: &crate::tool_application::ToolPrincipal,
    input: &Value,
    sampled_route: &SessionAttachmentRoute,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    let reset = input.get("reset").and_then(Value::as_bool).unwrap_or(false);
    let code = input
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if code.trim().is_empty() && !reset {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "code is required unless reset is true",
        ));
    }
    let timeout_s = input
        .get("timeout_s")
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or(DEFAULT_TIMEOUT_S)
        .clamp(1, MAX_TIMEOUT_S);

    let user_id = principal.require_human_user_id()?;
    let transcript_id = principal.agent_id();
    let (binding_id, endpoint_id, generation) =
        verify_sampled_route(store, lab_id, session_id, user_id, sampled_route).await?;
    let exact_gen = exact_generation(generation)?;

    let (owner_key, auth_token) = match transcript_id {
        Some(agent_id) => {
            let jwt = crate::auth::issue_agent_repl_jwt(
                auth,
                agent_id,
                user_id,
                lab_id,
                session_id,
                Some(REPL_JWT_TTL_S),
            )?;
            (format!("agent:{agent_id}"), Some(jwt))
        }
        None => {
            let crate::tool_application::ToolPrincipal::Human {
                grant: Some(grant), ..
            } = principal
            else {
                return Err(ApplicationError::known_forbidden(
                    "Python requires an authenticated MCP grant",
                ));
            };
            let scope = athena_core_control_service::store::session_api_authority::McpReplScope {
                grant_id: grant.grant_id,
                resource: grant.resource.clone(),
                user_id,
                lab_id,
                session_id,
            };
            let jwt = crate::auth::mcp_repl::issue(auth, scope, REPL_JWT_TTL_S)?;
            (format!("mcp:{}:{session_id}", grant.grant_id), Some(jwt))
        }
    };

    if cancellation.is_cancelled() {
        return Err(crate::tool_application::interrupted_error());
    }

    let payload = endpoint_command::Payload::RunPythonCell(RunPythonCellCommand {
        materialization: Some(MaterializationFence {
            workspace_id: sampled_route.workspace_id.to_string(),
            authoring_context_id: sampled_route.authoring_context_id.to_string(),
            context_materialization_binding_id: binding_id.to_string(),
            branch_name: sampled_route.branch_name.clone(),
        }),
        owner_key,
        attachment_id: sampled_route.attachment_id.to_string(),
        code,
        timeout_s,
        reset,
        lab_id: Some(lab_id.to_string()),
        auth_token,
    });

    let endpoint_command_id = crate::endpoint_transport::endpoint_command_id(
        endpoint_id,
        &format!("python-cell:{command_id}"),
    );
    use athena_proto::transport::{REPL_HANDSHAKE_TIMEOUT, REPL_PROVISION_TIMEOUT};
    let timeout = crate::workspaces_control::endpoint_round_trip_timeout(
        REPL_PROVISION_TIMEOUT
            + 2 * REPL_HANDSHAKE_TIMEOUT
            + Duration::from_secs(u64::from(timeout_s) + 15),
    );
    let command = crate::endpoint_transport::build_endpoint_command(
        endpoint_command_id,
        exact_gen,
        timeout,
        payload,
    );
    let outcome = crate::endpoint_transport::endpoint_command_round_trip(
        runtime,
        waiters,
        endpoint_id,
        exact_gen,
        command,
        timeout,
        Some(cancellation),
    )
    .await
    .map_err(crate::workspaces_control::endpoint_mutation_round_trip_failure_error)?;

    match outcome.outcome {
        Some(command_result::Outcome::PythonCell(cell)) => {
            project_cell_result(store, transcript_id, cell).await
        }
        Some(command_result::Outcome::Failure(failure)) => Err(
            ApplicationError::from_protocol_failure(failure, FailureCertainty::Unknown),
        ),
        _ => Err(ApplicationError::outcome_unknown(
            athena_core_control::FailureKind::Internal,
            "python_repl_protocol_mismatch",
            "endpoint returned an unexpected command result for athena_python",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn truncated_displays_preserve_the_tool_result_contract() {
        let store = PgCoreControlStore::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap(),
        );
        let payload = project_cell_result(
            &store,
            None,
            PythonCellResult {
                display_outputs_truncated: true,
                result: Some("42".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        athena_core_control::validate_session_tool_output("athena_python", &payload).unwrap();
        assert_eq!(payload["display_outputs_truncated"], true);
        assert_eq!(payload["result"], "42");
    }

    #[test]
    fn only_whole_assignment_results_fit_the_model_budget() {
        let mut payload = json!({"stdout": "", "stderr": "", "result": null, "error": null});
        let answer = json!({"receipt_id": Uuid::new_v4(), "final_text": "done"});
        let overflow = json!({"receipt_id": Uuid::new_v4(), "final_text": "🟢".repeat(2048)});
        let limit = crate::turn_driver::MODEL_TOOL_RESULT_BYTE_LIMIT;
        let mut exact = payload.clone();
        exact["waited_turns"] = json!([answer]);
        payload["stdout"] = json!("x".repeat(limit - exact.to_string().len()));
        include_waited_turns(&mut payload, vec![answer.clone(), overflow.clone()]);
        assert_eq!(payload.to_string().len(), limit);
        assert_eq!(payload["waited_turns"], json!([answer]));
        let mut full = json!({"stdout": "x".repeat(limit)});
        include_waited_turns(&mut full, vec![overflow]);
        assert!(full.get("waited_turns").is_none());
    }

    #[tokio::test]
    async fn project_cell_result_replaces_nul_characters_and_validates_schemas() {
        let store = PgCoreControlStore::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/unused").unwrap(),
        );
        let mut payload = project_cell_result(
            &store,
            None,
            PythonCellResult {
                stdout: "a\0b".into(),
                stderr: "e\0f".into(),
                result: Some("r\0s".into()),
                error: Some("err\0x".into()),
                reset_reason: Some("reset\0y".into()),
                display_outputs: vec![
                    athena_proto::runtime::endpoint::v1::PythonCellDisplayOutput {
                        data_json: "{\"text/plain\":\"d\\u0000e\"}".replace("\\u0000", "\0"),
                    },
                ],
                display_outputs_truncated: false,
                waited_receipt_ids: vec![],
            },
        )
        .await
        .unwrap();
        assert!(!payload.to_string().contains("\\u0000"));
        assert_eq!(payload["stdout"], "a\u{FFFD}b");
        assert_eq!(payload["stderr"], "e\u{FFFD}f");
        assert_eq!(payload["result"], "r\u{FFFD}s");
        assert_eq!(payload["error"], "err\u{FFFD}x");
        assert_eq!(payload["reset_reason"], "reset\u{FFFD}y");
        assert_eq!(
            payload["display_outputs"][0],
            "{\"text/plain\":\"d\u{FFFD}e\"}"
        );

        let oversized = project_cell_result(
            &store,
            None,
            PythonCellResult {
                display_outputs: vec![
                    athena_proto::runtime::endpoint::v1::PythonCellDisplayOutput {
                        data_json: "x".repeat(DURABLE_DISPLAY_OUTPUTS_MAX_BYTES + 1),
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(oversized["display_outputs_truncated"], true);
        assert!(oversized.get("display_outputs").is_none());

        payload["waited_turns"] = json!([{
            "receipt_id": Uuid::new_v4(),
            "agent_id": Uuid::new_v4(),
            "session_id": Uuid::new_v4(),
            "turn_id": null,
            "outcome": "failed",
            "final_text": null,
            "failure": {
                "kind": "internal",
                "code": "child_failed",
                "message": "boom",
                "retryable": false,
                "certainty": "known"
            }
        }]);
        athena_core_control::validate_session_tool_output("athena_python", &payload).unwrap();
        athena_core_control::validate_session_tool_output(
            "athena_assignable_roles",
            &json!({
                "caller_role_name": "Effective (unnamed)",
                "caller_role": null,
                "roles": []
            }),
        )
        .unwrap();
    }
}
