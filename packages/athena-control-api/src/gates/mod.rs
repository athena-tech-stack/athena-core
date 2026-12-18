mod admission;
mod errors;
mod mutations;
pub(crate) use mutations::GateMutationApplication;
mod payloads;
mod types;
mod wire;

#[cfg(test)]
mod tests;

use crate::ApplicationError;
use athena_core_control_service::store::session_api_authority::SessionApiPrincipal;

pub(crate) use self::admission::browser_gate_for_run;
pub(crate) use self::payloads::{
    decode_gate_budget, gate_create_from_request, gate_firing_page, gate_request_digest,
    validate_idempotency_key,
};
pub(crate) use self::types::GateRouteState;
pub(crate) use self::wire::{gate_firing_list_response, gate_list_response, gate_response};
use athena_core_control_service::store::PgCoreControlStore;
use athena_proto::{json::ProtoJson, run::v1 as pb};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json, Router,
};
use serde_json::json;
use std::sync::Arc;

use crate::auth::AuthConfig;

use self::{
    admission::{authenticate, verify_run_read_access_for_principal},
    errors::{app_error, sql_error_response, store_error},
    payloads::{gate_budget_from_request, parse_uuid},
    types::{
        CreateGateRequest, GateHttpState, ListGateFiringsQuery, ListGatesQuery, RetireGateRequest,
        SetGateBudgetRequest,
    },
};

pub const MODULE_OWNER: &str = "immutable gate policy and gate action routing";

pub fn public_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    credential_cipher: Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
    inference: Arc<crate::config::InferenceConfig>,
) -> aide::axum::ApiRouter {
    let state = GateRouteState {
        store,
        credential_cipher,
        inference,
    };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/runs/:run_id/overlay",
            aide::axum::routing::get_with(get_run_overlay, |op| {
                op.id("get_run_overlay")
                    .tag("Gates")
                    .summary("Get run overlay and gates")
                    .description(
                        "Retrieve the active overlay state and all gates attached to a run.",
                    )
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/overlay/gates",
            aide::axum::routing::post_with(create_gate, |op| {
                op.id("create_run_gate")
                    .tag("Gates")
                    .summary("Create a gate on a run")
                    .description("Attach an idempotent metric or event gate policy to a run.")
                    .response::<201, crate::openapi::OpenApiJson<ProtoJson<pb::Gate>>>()
                    .security_requirement("bearerAuth")
            })
            .get_with(list_gates, |op| {
                op.id("list_run_gates")
                    .tag("Gates")
                    .summary("List gates on a run")
                    .description("List all or active-only gates attached to a run.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/overlay/gates/:gate_id",
            aide::axum::routing::get_with(get_gate, |op| {
                op.id("get_run_gate")
                    .tag("Gates")
                    .summary("Get a run gate")
                    .description("Retrieve a single gate attached to a run.")
                    .security_requirement("bearerAuth")
            })
            .delete_with(retire_gate, |op| {
                op.id("retire_run_gate")
                    .tag("Gates")
                    .summary("Retire a run gate")
                    .description("Idempotently retire an active gate on a run.")
                    .response::<204, ()>()
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/overlay/gates/:gate_id/budget",
            aide::axum::routing::put_with(set_gate_budget, |op| {
                op.id("set_run_gate_budget")
                    .tag("Gates")
                    .summary("Update a gate firing budget")
                    .description("Update the remaining firing budget on an active run gate.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/overlay/gates/:gate_id/firings",
            aide::axum::routing::get_with(list_gate_firings, |op| {
                op.id("list_run_gate_firings")
                    .tag("Gates")
                    .summary("List gate firing history")
                    .description("Retrieve paginated firing records for a gate on a run.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/overlay/gates/:gate_id/inspect",
            aide::axum::routing::get_with(inspect_gate, |op| {
                op.id("inspect_run_gate")
                    .tag("Gates")
                    .summary("Inspect a run gate")
                    .description("Retrieve detailed evaluation state for a gate on a run.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(GateHttpState { auth, route: state })
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    credential_cipher: Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
    inference: Arc<crate::config::InferenceConfig>,
) -> Router {
    public_api_routes(store, auth, credential_cipher, inference).into()
}

async fn create_gate(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath(run_id): crate::ApiPath<String>,
    aide::UseApi(crate::ApiJson(raw), _): aide::UseApi<
        crate::ApiJson<serde_json::Value>,
        Json<CreateGateRequest>,
    >,
) -> Result<(StatusCode, crate::openapi::OpenApiJson<ProtoJson<pb::Gate>>), ApplicationError> {
    let request: CreateGateRequest = serde_json::from_value(raw)
        .map_err(|error| app_error(StatusCode::UNPROCESSABLE_ENTITY, error.to_string()))?;
    let run_id = parse_uuid(&run_id, "run_id")?;
    validate_idempotency_key(&request.idempotency_key)?;
    let principal = authenticate(&state, &auth, &headers).await?;
    let caller = crate::session_api::principal(
        &crate::run_api::RunCaller::from_authenticated_principal(principal),
    );
    let gate = GateMutationApplication {
        state: &state,
        principal: &caller,
        run_id,
        command_id: &request.idempotency_key,
        cancellation: None,
    }
    .create(request.gate)
    .await?;
    Ok((
        StatusCode::CREATED,
        crate::openapi::OpenApiJson(ProtoJson(gate_response(gate)?)),
    ))
}

async fn list_gates(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath(run_id): crate::ApiPath<String>,
    crate::ApiQuery(query): crate::ApiQuery<ListGatesQuery>,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::GateList>>, ApplicationError> {
    let run_id = parse_uuid(&run_id, "run_id")?;
    let principal = authenticate(&state, &auth, &headers).await?;
    verify_run_read_access_for_principal(
        &state,
        run_id,
        &principal,
        athena_core_control::LabAction::ViewGates,
    )
    .await?;
    let filter = if query.active_only {
        athena_core_control_service::store::GateListFilter::ActiveOnly
    } else {
        athena_core_control_service::store::GateListFilter::All
    };
    let gates = state
        .store
        .list_gates(run_id, filter)
        .await
        .map_err(store_error)?;
    Ok(crate::openapi::OpenApiJson(ProtoJson(gate_list_response(
        gates,
    )?)))
}

async fn get_gate(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath((run_id, gate_id)): crate::ApiPath<(String, String)>,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::Gate>>, ApplicationError> {
    let run_id = parse_uuid(&run_id, "run_id")?;
    let gate_id = parse_uuid(&gate_id, "gate_id")?;
    let principal = authenticate(&state, &auth, &headers).await?;
    verify_run_read_access_for_principal(
        &state,
        run_id,
        &principal,
        athena_core_control::LabAction::ViewGates,
    )
    .await?;
    let gate = browser_gate_for_run(&state, run_id, gate_id).await?;
    Ok(crate::openapi::OpenApiJson(ProtoJson(gate_response(gate)?)))
}

async fn inspect_gate(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath((run_id, gate_id)): crate::ApiPath<(String, String)>,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::Gate>>, ApplicationError> {
    let run_id = parse_uuid(&run_id, "run_id")?;
    let gate_id = parse_uuid(&gate_id, "gate_id")?;
    let principal = authenticate(&state, &auth, &headers).await?;
    verify_run_read_access_for_principal(
        &state,
        run_id,
        &principal,
        athena_core_control::LabAction::ViewGates,
    )
    .await?;
    let gate = browser_gate_for_run(&state, run_id, gate_id).await?;
    Ok(crate::openapi::OpenApiJson(ProtoJson(gate_response(gate)?)))
}

async fn set_gate_budget(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath((run_id, gate_id)): crate::ApiPath<(String, String)>,
    aide::UseApi(crate::ApiJson(raw), _): aide::UseApi<
        crate::ApiJson<serde_json::Value>,
        Json<SetGateBudgetRequest>,
    >,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::Gate>>, ApplicationError> {
    let request: SetGateBudgetRequest = serde_json::from_value(raw)
        .map_err(|error| app_error(StatusCode::UNPROCESSABLE_ENTITY, error.to_string()))?;
    let run_id = parse_uuid(&run_id, "run_id")?;
    let gate_id = parse_uuid(&gate_id, "gate_id")?;
    validate_idempotency_key(&request.idempotency_key)?;
    let request_id = request.idempotency_key.clone();
    let principal = authenticate(&state, &auth, &headers).await?;
    let caller = crate::session_api::principal(
        &crate::run_api::RunCaller::from_authenticated_principal(principal),
    );
    let gate = GateMutationApplication {
        state: &state,
        principal: &caller,
        run_id,
        command_id: &request_id,
        cancellation: None,
    }
    .set_budget(gate_id, gate_budget_from_request(request)?)
    .await?;
    Ok(crate::openapi::OpenApiJson(ProtoJson(gate_response(gate)?)))
}

async fn list_gate_firings(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath((run_id, gate_id)): crate::ApiPath<(String, String)>,
    crate::ApiQuery(query): crate::ApiQuery<ListGateFiringsQuery>,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::GateFiringList>>, ApplicationError> {
    let run_id = parse_uuid(&run_id, "run_id")?;
    let gate_id = parse_uuid(&gate_id, "gate_id")?;
    let (before_sequence, limit) = gate_firing_page(query.before_sequence, query.limit)?;
    let principal = authenticate(&state, &auth, &headers).await?;
    verify_run_read_access_for_principal(
        &state,
        run_id,
        &principal,
        athena_core_control::LabAction::ViewGates,
    )
    .await?;
    browser_gate_for_run(&state, run_id, gate_id).await?;
    let page = state
        .store
        .list_gate_firings(gate_id, before_sequence, limit)
        .await
        .map_err(store_error)?;
    Ok(crate::openapi::OpenApiJson(ProtoJson(
        gate_firing_list_response(page)?,
    )))
}

async fn retire_gate(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath((run_id, gate_id)): crate::ApiPath<(String, String)>,
    crate::ApiJson(request): crate::ApiJson<RetireGateRequest>,
) -> Result<StatusCode, ApplicationError> {
    let run_id = parse_uuid(&run_id, "run_id")?;
    let gate_id = parse_uuid(&gate_id, "gate_id")?;
    validate_idempotency_key(&request.idempotency_key)?;
    let principal = authenticate(&state, &auth, &headers).await?;
    let caller = crate::session_api::principal(
        &crate::run_api::RunCaller::from_authenticated_principal(principal),
    );
    GateMutationApplication {
        state: &state,
        principal: &caller,
        run_id,
        command_id: &request.idempotency_key,
        cancellation: None,
    }
    .retire(gate_id)
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_run_overlay(
    State(GateHttpState { auth, route: state }): State<GateHttpState>,
    headers: HeaderMap,
    crate::ApiPath(run_id): crate::ApiPath<String>,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::RunOverlay>>, ApplicationError> {
    let run_id = parse_uuid(&run_id, "run_id")?;
    let principal = authenticate(&state, &auth, &headers).await?;
    verify_run_read_access_for_principal(
        &state,
        run_id,
        &principal,
        athena_core_control::LabAction::ViewGates,
    )
    .await?;
    let gates = state
        .store
        .list_gates(
            run_id,
            athena_core_control_service::store::GateListFilter::All,
        )
        .await
        .map_err(store_error)?;
    Ok(crate::openapi::OpenApiJson(ProtoJson(pb::RunOverlay {
        run_id: run_id.to_string(),
        gates: gate_list_response(gates)?.gates,
    })))
}

pub(crate) fn require_wake_gate_principal(
    actor_user_id: uuid::Uuid,
    run_principal_user_id: uuid::Uuid,
    actions: &[athena_core_control::GateActionDefinition],
) -> Result<(), ApplicationError> {
    let has_wake = actions.iter().any(|action| {
        matches!(
            action,
            athena_core_control::GateActionDefinition::Wake { .. }
        )
    });
    if has_wake && actor_user_id != run_principal_user_id {
        return Err(app_error(
            StatusCode::FORBIDDEN,
            "Only the run principal may create or mutate a wake-bearing gate",
        ));
    }
    Ok(())
}

pub(crate) async fn populate_lazy_wake_seed(
    state: &GateRouteState,
    lab_id: uuid::Uuid,
    run_id: uuid::Uuid,
    principal_user_id: uuid::Uuid,
    launch_session_id: Option<uuid::Uuid>,
    gate: &mut athena_core_control_service::store::GateCreate,
) -> Result<(), ApplicationError> {
    let lazy_wake = gate.actions.iter().find(|action| {
        matches!(
            action.wake_agent_mode(),
            Some(
                athena_core_control::WakeAgentMode::NewOnce
                    | athena_core_control::WakeAgentMode::NewEach
            )
        )
    });
    let (Some(lazy_wake), Some(_)) = (lazy_wake, launch_session_id) else {
        return Ok(());
    };
    if let Some(authority) = lazy_wake.wake_authority() {
        state
            .store
            .validate_wake_authorities_for_run(lab_id, run_id, principal_user_id, &[authority])
            .await
            .map_err(store_error)?;
    }
    let team_id =
        athena_core_control_service::store::lab_access::lab_team_id(state.store.pool(), lab_id)
            .await
            .map_err(store_error)?;
    let model_route_id = match lazy_wake.wake_model_selector() {
        Some(selector) => {
            match crate::turn_driver::model_access::select_constructible_session_model_by_selector(
                state.store.pool(),
                state.credential_cipher.as_deref(),
                &state.inference,
                team_id,
                &selector.model_key,
                selector.connection.as_deref(),
            )
            .await
            .map_err(sql_error_response)?
            {
                crate::turn_driver::model_access::ConstructibleSessionModelSelectorScan::Selected(selection) => selection.model_route_id,
                crate::turn_driver::model_access::ConstructibleSessionModelSelectorScan::NoMatchingRoute => {
                    let connection = selector
                        .connection
                        .as_deref()
                        .map(|name| format!("connection {name:?}"))
                        .unwrap_or_else(|| "the platform connection".to_string());
                    return Err(app_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        format!("Model {:?} is not exposed by {connection}", selector.model_key),
                    ));
                }
                crate::turn_driver::model_access::ConstructibleSessionModelSelectorScan::RouteUnavailable => {
                    return Err(app_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        format!("Model {:?} is not configured for Agent execution", selector.model_key),
                    ));
                }
            }
        }
        None => match crate::turn_driver::model_access::select_constructible_session_model(
            state.store.pool(),
            state.credential_cipher.as_deref(),
            &state.inference,
            team_id,
        )
        .await
        .map_err(sql_error_response)?
        {
            crate::turn_driver::model_access::ConstructibleSessionModelScan::Selected(selection) => {
                selection.model_route_id
            }
            crate::turn_driver::model_access::ConstructibleSessionModelScan::NoActiveCandidates => {
                return Err(app_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "No active Agent models are available".to_string(),
                ));
            }
            crate::turn_driver::model_access::ConstructibleSessionModelScan::NoConstructibleCandidates => {
                return Err(app_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "No configured Agent model is available".to_string(),
                ));
            }
        },
    };
    gate.lazy_wake_model_route_id = Some(model_route_id);
    gate.wake_transcript_seed =
        Some(athena_core_control_service::store::RunWakeTranscriptSeed { controller: None });
    Ok(())
}

pub(crate) async fn execute_session_gate_tool(
    store: &PgCoreControlStore,
    credential_cipher: Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
    inference: Arc<crate::config::InferenceConfig>,
    command_id: uuid::Uuid,
    principal: &SessionApiPrincipal,
    run_id: uuid::Uuid,
    tool_name: &str,
    input: &serde_json::Value,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<serde_json::Value, ApplicationError> {
    let state = GateRouteState {
        store: store.clone(),
        credential_cipher,
        inference,
    };
    if matches!(tool_name, "gate.list" | "gate.inspect" | "gate.firings") {
        store
            .authorize_run_gate_action(run_id, principal, athena_core_control::LabAction::ViewGates)
            .await
            .map_err(store_error)?;
    }
    let command_id = command_id.to_string();
    let mutations = GateMutationApplication {
        state: &state,
        run_id,
        principal,
        command_id: &command_id,
        cancellation: Some(cancellation),
    };
    match tool_name {
        "gate.list" => {
            let active_only = input
                .get("active_only")
                .map(|value| {
                    value
                        .as_bool()
                        .ok_or_else(|| errors::bad_request_error("active_only must be a boolean"))
                })
                .transpose()?
                .unwrap_or(false);
            let filter = if active_only {
                athena_core_control_service::store::GateListFilter::ActiveOnly
            } else {
                athena_core_control_service::store::GateListFilter::All
            };
            let gates = state
                .store
                .list_gates(run_id, filter)
                .await
                .map_err(store_error)?;
            athena_proto::json::to_value(&gate_list_response(gates)?)
                .map_err(|error| errors::bad_request_error(error.to_string()))
        }
        "gate.inspect" => {
            let gate_id = tool_gate_id(input)?;
            let gate = browser_gate_for_run(&state, run_id, gate_id).await?;
            athena_proto::json::to_value(&gate_response(gate)?)
                .map_err(|error| errors::bad_request_error(error.to_string()))
        }
        "gate.firings" => {
            let gate_id = tool_gate_id(input)?;
            browser_gate_for_run(&state, run_id, gate_id).await?;
            let before_sequence = input
                .get("before_sequence")
                .map(|value| {
                    value
                        .as_str()
                        .and_then(|value| value.parse::<i64>().ok())
                        .ok_or_else(|| {
                            errors::bad_request_error(
                                "before_sequence must be a positive decimal string",
                            )
                        })
                })
                .transpose()?;
            let limit = input
                .get("limit")
                .map(|value| {
                    value
                        .as_i64()
                        .ok_or_else(|| errors::bad_request_error("limit must be an integer"))
                })
                .transpose()?;
            let (before_sequence, limit) = gate_firing_page(before_sequence, limit)?;
            let page = state
                .store
                .list_gate_firings(gate_id, before_sequence, limit)
                .await
                .map_err(store_error)?;
            athena_proto::json::to_value(&gate_firing_list_response(page)?)
                .map_err(|error| errors::bad_request_error(error.to_string()))
        }
        "athena_create_gate" => {
            let mut request = input.clone();
            if let Some(object) = request.as_object_mut() {
                object.remove("run_id");
                object.remove("run_number");
            }
            let request: pb::GateDefinition = athena_proto::json::from_value(request)
                .map_err(|error| errors::bad_request_error(error.to_string()))?;
            let gate = mutations.create(request).await?;
            athena_proto::json::to_value(&gate_response(gate)?)
                .map_err(|error| errors::bad_request_error(error.to_string()))
        }
        "gate.set_budget" => {
            let gate_id = tool_gate_id(input)?;
            let mut request = input.clone();
            if let Some(object) = request.as_object_mut() {
                object.remove("run_id");
                object.remove("run_number");
                object.remove("gate_id");
            }
            let request: types::GateBudgetBody = serde_json::from_value(request)
                .map_err(|error| errors::bad_request_error(error.to_string()))?;
            let budget = payloads::decode_gate_budget(request.budget.0)?;
            let gate = mutations.set_budget(gate_id, budget).await?;
            athena_proto::json::to_value(&gate_response(gate)?)
                .map_err(|error| errors::bad_request_error(error.to_string()))
        }
        "gate.retire" => {
            let gate_id = tool_gate_id(input)?;
            let outcome = mutations.retire(gate_id).await?;
            Ok(json!({
                "retired": outcome.retired,
                "gate_id": outcome.gate_id,
                "retired_from_sequence": outcome
                    .retired_from_sequence
                    .map(|sequence| sequence.to_string()),
            }))
        }
        _ => Err(errors::bad_request_error(format!(
            "unsupported gate session tool: {tool_name}"
        ))),
    }
}

fn tool_gate_id(input: &serde_json::Value) -> Result<uuid::Uuid, ApplicationError> {
    input
        .get("gate_id")
        .and_then(serde_json::Value::as_str)
        .and_then(|value| uuid::Uuid::parse_str(value.trim()).ok())
        .ok_or_else(|| errors::bad_request_error("gate_id must be a UUID"))
}
