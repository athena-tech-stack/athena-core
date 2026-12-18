//! Authenticated application entry points used by the Rust session-tool
//! executor. HTTP handlers and tool calls converge on the same attachment and
//! daemon operations; this module only adapts canonical tool JSON.

use crate::ApplicationError;

use super::*;

fn text(input: &Value, key: &str) -> String {
    input
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn nonempty_text(input: &Value, key: &str) -> Option<String> {
    input
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_session_repo_tool_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    agent_id: Option<Uuid>,
    tool_name: &str,
    input: Value,
    _invocation_meta: &athena_core_control::ToolInvocationMeta,
    pinned_route: Option<athena_core_control::SessionAttachmentRoute>,
    _attachment_snapshot: Vec<athena_core_control::SessionAttachmentRoute>,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<Value, ApplicationError> {
    let route = pinned_route.as_ref().ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Session attachment tool omitted its durable route.".to_string(),
        )
    })?;
    if let Some(input_attachment_id) = input
        .get("attachment_id")
        .and_then(Value::as_str)
        .and_then(|value| Uuid::parse_str(value.trim()).ok())
    {
        if input_attachment_id != route.attachment_id {
            return Err(app_error(
                StatusCode::CONFLICT,
                "Tool input attachment does not match its durable route.".to_string(),
            ));
        }
    }
    let attachment_id = route.attachment_id;
    let application = attachment_repo_application(store.clone(), runtime.clone(), waiters.clone());
    match tool_name {
        "athena_attachment_git" => match input.get("action").and_then(Value::as_str) {
            Some("commit") => {
                commit_attachment_for_route(
                    &application,
                    lab_id,
                    session_id,
                    user_id,
                    route,
                    nonempty_text(&input, "message").as_deref(),
                    cancellation,
                )
                .await
            }
            Some("publish") => {
                let upload_code_bundle =
                    crate::code_publication::PublicationOptions::from_input(&input)?
                        .upload_code_bundle;
                run_claimed_publication_operation_for_route(
                    &application,
                    session_id,
                    user_id,
                    agent_id,
                    route,
                    store::PublicationOperation::Publish,
                    None,
                    None,
                    upload_code_bundle,
                    cancellation,
                )
                .await
            }
            Some("reconcile") => {
                let mode = nonempty_text(&input, "mode").unwrap_or_default();
                if !matches!(mode.as_str(), "ff_only" | "rebase" | "merge") {
                    return Err(app_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "mode must be one of: ff_only, rebase, merge".into(),
                    ));
                }
                run_claimed_publication_operation_for_route(
                    &application,
                    session_id,
                    user_id,
                    agent_id,
                    route,
                    store::PublicationOperation::Reconcile,
                    input
                        .get("expected_remote_head_sha")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    Some(mode),
                    false,
                    cancellation,
                )
                .await
            }
            _ => Err(app_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "athena_attachment_git action must be commit, publish, or reconcile".into(),
            )),
        },
        "apply_patch" => {
            apply_attachment_patch_for_user(
                &application,
                lab_id,
                session_id,
                user_id,
                route,
                text(&input, "patch"),
                nonempty_text(&input, "workdir"),
                cancellation,
            )
            .await
        }
        "athena_place_session_attachment" => {
            let compute_endpoint_id = input
                .get("compute_endpoint_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value.trim()).ok())
                .ok_or_else(|| {
                    app_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "compute_endpoint_id must be a UUID".to_string(),
                    )
                })?;
            let strategy = match input.get("strategy").and_then(Value::as_str) {
                Some("adopt") => store::AttachmentPlacementPolicy::Adopt,
                Some("reuse_existing") => store::AttachmentPlacementPolicy::ReuseExisting,
                Some("portable") => store::AttachmentPlacementPolicy::Portable,
                Some("published_head") => store::AttachmentPlacementPolicy::PublishedHead,
                _ => {
                    return Err(app_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "strategy must be adopt, reuse_existing, portable, or published_head"
                            .to_string(),
                    ))
                }
            };
            let state = CommandsState {
                store: store.clone(),
                runtime: runtime.clone(),
                waiters: waiters.clone(),
            };
            place_attachment_for_user(
                &state,
                lab_id,
                session_id,
                attachment_id,
                user_id,
                compute_endpoint_id,
                strategy,
                PlacementSelectionFence::ModelStep(
                    pinned_route
                        .as_ref()
                        .expect("attachment placement tool requires a compiled route"),
                ),
                cancellation,
                None,
            )
            .await
            .map(|Json(value)| value)
        }
        _ => Err(app_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("unsupported session repo tool: {tool_name}"),
        )),
    }
}
