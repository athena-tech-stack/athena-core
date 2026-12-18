//! Browser and session-tool launch adapters. Shared launch semantics live in the Run application.
use crate::run_api::launch::{self, compiler::RunLaunchAdmissionMode, RunLaunchServices};
use crate::run_api::{
    LaunchAuthority, LaunchProvenance, RequestedRunSource, RunCaller, RuntimeInput,
};
use crate::tool_application::ToolPrincipal;
use crate::{
    auth::{authenticate_api_caller, authorize_api_lab_action, AuthConfig},
    ApplicationError,
};
use aide::UseApi;
use athena_core_control::LabAction;
use athena_core_control_service::store::PgCoreControlStore;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json, Router,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
pub(crate) mod preview;
pub(crate) mod request;
pub(crate) mod runtime_inputs;
use request::decode_launch_request;

#[derive(Clone)]
struct BrowserLaunchState {
    auth: AuthConfig,
    services: RunLaunchServices,
}

pub fn public_create_api_routes(
    auth: AuthConfig,
    services: RunLaunchServices,
) -> aide::axum::ApiRouter {
    let state = BrowserLaunchState { auth, services };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs/:lab_id/runs/preview",
            aide::axum::routing::post_with(preview_run, |op| {
                op.id("preview_run")
                    .tag("Runs")
                    .summary("Preview a run launch")
                    .description("Validate workflow discovery, placement, and inputs for a candidate run without creating it.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/runs",
            aide::axum::routing::post_with(create_run, |op| {
                op.id("create_run")
                    .tag("Runs")
                    .summary("Create a run")
                    .description("Create a new workflow run in a lab from a published commit or branch.")
                    .response::<201, Json<super::projections::BrowserRunDetailBaseResponse>>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/runs/prepare-and-start",
            aide::axum::routing::post_with(prepare_and_start_run, |op| {
                op.id("prepare_and_start_run")
                    .tag("Runs")
                    .summary("Prepare and start a run")
                    .description("Prepare, compile, and immediately start a workflow run in a lab.")
                    .response::<201, Json<super::projections::BrowserRunDetailBaseResponse>>()
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(state)
}

pub fn create_routes(auth: AuthConfig, services: RunLaunchServices) -> Router {
    public_create_api_routes(auth, services).into()
}

async fn authenticate_launch_caller(
    state: &BrowserLaunchState,
    headers: &HeaderMap,
    lab_id: Uuid,
    upload_code_bundle: bool,
) -> Result<RunCaller, ApplicationError> {
    let principal =
        authenticate_api_caller(state.services.store.pool(), &state.auth, headers).await?;
    authorize_api_lab_action(
        &state.services.store,
        &principal,
        lab_id,
        LabAction::ManageRuns,
    )
    .await?;
    if upload_code_bundle {
        authorize_api_lab_action(
            &state.services.store,
            &principal,
            lab_id,
            LabAction::PublishCode,
        )
        .await?;
    }
    Ok(RunCaller::from_authenticated_principal(principal))
}

async fn preview_run(
    State(state): State<BrowserLaunchState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    UseApi(crate::ApiJson(body), _): UseApi<
        crate::ApiJson<Value>,
        Json<request::BrowserLaunchRequestBody>,
    >,
) -> Result<Json<preview::BrowserRunPreviewResponse>, ApplicationError> {
    let caller = authenticate_launch_caller(&state, &headers, lab_id, false).await?;
    let _ = request::BrowserLaunchRequestBody::from_json_value(&body)?;
    let request = decode_launch_request(
        &body,
        runtime_inputs::decode_run_inputs(&body)?,
        Some(lab_id),
        request::browser_provenance(&body)?,
        None,
    )?;
    let authority = launch::launch_authority(&state.services.store, &caller, Some(lab_id)).await?;
    let result = launch::preparation::preview_launch(
        &state.services,
        &authority,
        &request,
        &CancellationToken::new(),
    )
    .await?;
    preview::project_preview(&state.services.store, lab_id, result)
        .await
        .map(Json)
}

async fn create_run(
    State(state): State<BrowserLaunchState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    UseApi(crate::ApiJson(body), _): UseApi<
        crate::ApiJson<Value>,
        Json<request::BrowserCreateRunRequestBody>,
    >,
) -> Result<
    (
        StatusCode,
        Json<super::projections::BrowserRunDetailBaseResponse>,
    ),
    ApplicationError,
> {
    let caller = authenticate_launch_caller(&state, &headers, lab_id, false).await?;
    let _ = request::BrowserLaunchRequestBody::from_json_value(&body)?;
    let request = decode_launch_request(
        &body,
        runtime_inputs::decode_run_inputs(&body)?,
        Some(lab_id),
        request::browser_provenance(&body)?,
        None,
    )?;
    let authority = launch::launch_authority(&state.services.store, &caller, Some(lab_id)).await?;
    let run_id = launch::preparation::create_launch(
        &state.services,
        &authority,
        &request,
        RunLaunchAdmissionMode::CreateOnly,
        &CancellationToken::new(),
    )
    .await?;
    browser_created_run_response(&state.services.store, run_id).await
}

async fn prepare_and_start_run(
    State(state): State<BrowserLaunchState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    UseApi(crate::ApiJson(body), _): UseApi<
        crate::ApiJson<Value>,
        Json<request::BrowserPrepareRunRequestBody>,
    >,
) -> Result<
    (
        StatusCode,
        Json<super::projections::BrowserRunDetailBaseResponse>,
    ),
    ApplicationError,
> {
    let parsed: request::BrowserPrepareRunRequestBody = serde::Deserialize::deserialize(&body)
        .map_err(|error: serde_json::Error| {
            ApplicationError::known_invalid("invalid_launch", "launch", error.to_string())
        })?;
    let caller = authenticate_launch_caller(
        &state,
        &headers,
        lab_id,
        parsed.publication.upload_code_bundle,
    )
    .await?;
    let request = decode_launch_request(
        &body,
        runtime_inputs::decode_run_inputs(&body)?,
        Some(lab_id),
        request::browser_provenance(&body)?,
        None,
    )?;
    let authority = launch::launch_authority(&state.services.store, &caller, Some(lab_id)).await?;
    let run_id = launch::preparation::prepare_and_start_launch(
        &state.services,
        &authority,
        &request,
        parsed.publication.upload_code_bundle,
        &CancellationToken::new(),
    )
    .await?;
    browser_created_run_response(&state.services.store, run_id).await
}

async fn browser_created_run_response(
    store: &PgCoreControlStore,
    run_id: Uuid,
) -> Result<
    (
        StatusCode,
        Json<super::projections::BrowserRunDetailBaseResponse>,
    ),
    ApplicationError,
> {
    let response = super::projections::browser_run_detail_base_response(
        store
            .get_run_detail_base(run_id)
            .await
            .map_err(crate::run_api::unresolved_launch_store_error)?,
    );
    Ok((StatusCode::CREATED, Json(response)))
}

pub(crate) async fn tool_launch_authority(
    store: &PgCoreControlStore,
    principal: &ToolPrincipal,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    transcript_id: Option<Uuid>,
) -> Result<LaunchAuthority, ApplicationError> {
    match principal {
        ToolPrincipal::Agent { user_id, agent_id } => {
            let session_id = session_id
                .filter(|_| transcript_id == Some(*agent_id))
                .ok_or_else(|| {
                    ApplicationError::known_forbidden(
                        "Agent launch requires its operating Session and transcript",
                    )
                })?;
            launch::managed_launch_authority(store, lab_id, session_id, *agent_id, *user_id).await
        }
        ToolPrincipal::Human { user_id, .. } => {
            launch::launch_authority(store, &RunCaller::Human { user_id: *user_id }, Some(lab_id))
                .await
        }
        ToolPrincipal::LabCredential(credential) => {
            let role = credential
                .effective_lab_role
                .as_ref()
                .ok_or_else(|| ApplicationError::known_forbidden("Missing Lab credential role"))?;
            let mut launch = launch::launch_authority(
                store,
                &RunCaller::Human {
                    user_id: credential.created_by_user_id,
                },
                Some(lab_id),
            )
            .await?;
            launch.principal_credential_id = Some(credential.id);
            launch.authority = athena_core_control::AgentAuthority::LabRole {
                role: role.role_ref(),
            };
            Ok(launch)
        }
    }
}

pub(crate) async fn execute_run_launch_tool(
    services: &RunLaunchServices,
    command_id: Uuid,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    transcript_id: Option<Uuid>,
    principal: &ToolPrincipal,
    operation: &str,
    input: &Value,
    pinned_attachment_route: Option<athena_core_control::SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    let authority = tool_launch_authority(
        &services.store,
        principal,
        lab_id,
        session_id,
        transcript_id,
    )
    .await?;
    let user_id = authority.principal_user_id;
    let request = decode_launch_request(
        input,
        runtime_inputs::decode_run_inputs(input)?,
        Some(lab_id),
        LaunchProvenance {
            session_id,
            transcript_id,
            attachment_route: pinned_attachment_route.clone(),
        },
        Some(format!("session-tool:{command_id}")),
    )?;
    let source_id = match &request.source {
        RequestedRunSource::Attachment { source_id, .. } => Some(source_id.as_str()),
        _ => None,
    };
    if let Some(source_id) = source_id {
        let session_id = session_id.ok_or_else(|| {
            app_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Attachment run launch requires session_id.".to_string(),
            )
        })?;
        let pinned_attachment_route = pinned_attachment_route.as_ref().ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Attachment run launch requires its durable attachment route.".to_string(),
            )
        })?;
        let source =
            athena_core_control_service::store::session_attachments::resolve_canonical_session_source(
                services.store.pool(),
                session_id,
                user_id,
                source_id,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
        if source.attachment_id() != pinned_attachment_route.attachment_id {
            return Err(app_error(
                StatusCode::CONFLICT,
                "Run source does not match its durable attachment route.".to_string(),
            ));
        }
    } else if pinned_attachment_route.is_some() {
        return Err(app_error(
            StatusCode::CONFLICT,
            "Published run launch must not carry an attachment route.".to_string(),
        ));
    }
    match operation {
        "preview" => {
            let preview =
                launch::preparation::preview_launch(services, &authority, &request, cancellation)
                    .await?;
            super::inspection::inspect_preview(
                serde_json::to_value(
                    preview::project_preview(&services.store, lab_id, preview).await?,
                )
                .map_err(|error| ApplicationError::known_internal(error.to_string()))?,
                input,
            )
        }
        "create" | "prepare_and_start" => {
            let projection = if operation == "create" {
                launch::preparation::create_launch(
                    services,
                    &authority,
                    &request,
                    RunLaunchAdmissionMode::CreateOnly,
                    cancellation,
                )
                .await?
            } else {
                launch::preparation::prepare_and_start_launch(
                    services,
                    &authority,
                    &request,
                    crate::code_publication::PublicationOptions::from_input(input)?
                        .upload_code_bundle,
                    cancellation,
                )
                .await?
            };
            Ok(super::projections::session_run_receipt(
                services
                    .store
                    .get_run_receipt(projection)
                    .await
                    .map_err(crate::run_api::unresolved_launch_store_error)?,
            ))
        }
        _ => Err(app_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("unsupported run-launch operation: {operation}"),
        )),
    }
}

fn app_error(status: StatusCode, message: String) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}
