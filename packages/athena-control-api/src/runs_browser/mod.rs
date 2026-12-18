//! Native browser run lifecycle: start/pause/resume/release-nodes/fail
//! plus the control-state read — auth at the edge, then the same public
//! core-control decision/store/projection functions the Rust edge calls
//! directly. Durable authorization, mutation, idempotency, and audit are one
//! application/store transaction; the adapter only publishes committed wakes.

use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control::RunStatus;
use athena_core_control_service::store::{PgCoreControlStore, ReviewDecision, StoreError};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use projections::{browser_run_control_state_response, browser_run_route_admission};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::AuthConfig;
use crate::run_api::{ApplicationError, HeldNodeReleaseSource, RunCaller, RunMutationApplication};

pub mod create;
mod inspection;
#[cfg(test)]
mod list_tests;
pub(crate) mod projections;
use crate::run_api::launch::readiness;
mod session_surfaces;

pub const MODULE_OWNER: &str = "browser run lifecycle";

#[derive(Clone)]
struct RunsBrowserState {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
}

#[derive(Clone)]
struct RunsBrowserHttpState {
    auth: AuthConfig,
    runs: RunsBrowserState,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct NodeIdsBody {
    node_ids: Vec<String>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct ReleaseNodesBody {
    expected_review_ids: std::collections::BTreeMap<String, String>,
    node_ids: Vec<String>,
    #[serde(default)]
    input: Option<serde_json::Value>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct ResumeRunBody {
    expected_review_id: String,
    #[serde(default)]
    input: Option<serde_json::Value>,
}

// Each exact review can be resolved once. Include the actor and surface so
// competing submissions never recover another caller's receipt.
fn review_command_id(surface: &str, user_id: Uuid, expected: &impl serde::Serialize) -> String {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(expected).expect("review identifiers serialize");
    format!("{surface}:{user_id}:{:x}", Sha256::digest(bytes))
}

fn require_node_ids(body: NodeIdsBody) -> Result<Vec<String>, ApplicationError> {
    if body.node_ids.is_empty() {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "node_ids must be a non-empty list of strings".to_string(),
        ));
    }
    Ok(body.node_ids)
}

pub fn public_lifecycle_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> aide::axum::ApiRouter {
    let state = RunsBrowserState { store, runtime };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/runs/:run_id/start",
            aide::axum::routing::post_with(start_run, |op| {
                op.id("start_run")
                    .tag("Runs")
                    .summary("Start a created run")
                    .description("Start a workflow run that is in the created state.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/pause",
            aide::axum::routing::post_with(pause_run, |op| {
                op.id("pause_run")
                    .tag("Runs")
                    .summary("Pause a running workflow")
                    .description("Pause dispatch of new attempts for an active run.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/resume",
            aide::axum::routing::post_with(resume_run, |op| {
                op.id("resume_run")
                    .tag("Runs")
                    .summary("Resume a paused run")
                    .description("Resume scheduling and execution for a paused run.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/kill-nodes",
            aide::axum::routing::post_with(kill_nodes, |op| {
                op.id("kill_run_nodes")
                    .tag("Runs")
                    .summary("Kill active nodes in a run")
                    .description("Terminate one or more running nodes in a workflow run.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id/release-nodes",
            aide::axum::routing::post_with(release_nodes, |op| {
                op.id("release_run_nodes")
                    .tag("Runs")
                    .summary("Release gated or held nodes in a run")
                    .description("Release held nodes so the run scheduler can dispatch them.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(RunsBrowserHttpState { auth, runs: state })
}

pub fn lifecycle_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> Router {
    public_lifecycle_api_routes(store, auth, runtime).into()
}

fn app_error(status: StatusCode, detail: String) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

fn run_mutations(state: &RunsBrowserState) -> RunMutationApplication {
    RunMutationApplication::new(state.store.clone(), state.runtime.clone())
}

fn readiness_error(
    error: readiness::RequireRunnableError,
    message: &'static str,
) -> ApplicationError {
    match error {
        readiness::RequireRunnableError::Store(error) => store_error(error),
        readiness::RequireRunnableError::Blocked(issues) => {
            ApplicationError::known_failed_precondition("run_not_ready", message)
                .with_readiness_issues(issues)
        }
    }
}

async fn authenticate(
    state: &RunsBrowserState,
    auth: &AuthConfig,
    headers: &HeaderMap,
) -> Result<crate::auth::AuthenticatedPrincipal, ApplicationError> {
    crate::auth::authenticate_api_caller(state.store.pool(), auth, headers)
        .await
        .map_err(ApplicationError::from)
}

/// Admit the path parameter, load the run's lab, and enforce `ManageRuns` for
/// the authenticated principal (human JWT or scoped API credential).
async fn admitted_run_for_caller(
    state: &RunsBrowserState,
    raw_run_id: &str,
    principal: &crate::auth::AuthenticatedPrincipal,
) -> Result<(Uuid, Uuid, Uuid), ApplicationError> {
    admitted_run_for_caller_with_action(
        state,
        raw_run_id,
        principal,
        athena_core_control::LabAction::ManageRuns,
    )
    .await
}

/// Admit the path parameter, load the run's lab, and verify `ManageRuns` for
/// a trusted internal human `user_id` (used by session-tool execution).
async fn admitted_run_for_user(
    state: &RunsBrowserState,
    raw_run_id: &str,
    user_id: Uuid,
) -> Result<(Uuid, Uuid), ApplicationError> {
    let principal =
        crate::auth::AuthenticatedPrincipal::HumanUser(crate::auth::AuthenticatedUser { user_id });
    let (run_id, lab_id, _) = admitted_run_for_caller(state, raw_run_id, &principal).await?;
    Ok((run_id, lab_id))
}

fn wake(state: &RunsBrowserState) {
    crate::run_engine::wake_scheduler(&state.runtime);
}

async fn control_receipt(
    state: &RunsBrowserState,
    run_id: Uuid,
) -> Result<athena_core_control_service::store::RunReceiptRow, ApplicationError> {
    // Every caller has already completed its mutation. A failed reply cannot
    // establish that the requested control action did not take effect.
    state
        .store
        .get_run_receipt(run_id)
        .await
        .map_err(ApplicationError::outcome_unknown_from_store_error)
}

async fn control_state(
    state: &RunsBrowserState,
    run_id: Uuid,
) -> Result<Json<projections::BrowserRunControlStateResponse>, ApplicationError> {
    let response = browser_run_control_state_response(
        state
            .store
            .get_run_control_state(run_id)
            .await
            .map_err(ApplicationError::outcome_unknown_from_store_error)?,
    );
    Ok(Json(response))
}

async fn start_created_run(
    state: &RunsBrowserState,
    lab_id: Uuid,
    user_id: Uuid,
    run_id: Uuid,
    request_source: &'static str,
    cancellation: Option<&tokio_util::sync::CancellationToken>,
) -> Result<(), ApplicationError> {
    match state
        .store
        .get_run_status(run_id)
        .await
        .map_err(store_error)?
    {
        RunStatus::Running => return Ok(()),
        RunStatus::Created => {}
        status => {
            return Err(ApplicationError::known_conflict(
                "invalid_run_transition",
                format!("Cannot start a {status:?} Run"),
            ))
        }
    }
    let projection = state
        .store
        .get_run_execution_read(run_id)
        .await
        .map_err(store_error)?;
    readiness::require_runnable(&state.store, lab_id, &projection.compiled_plan)
        .await
        .map_err(|error| readiness_error(error, "Run is not ready to start"))?;
    if let Some(cancellation) = cancellation {
        crate::tool_application::require_not_cancelled(cancellation)?;
    }
    let request_id = format!("{request_source}:start:{}", Uuid::new_v4());
    if run_mutations(state)
        .transition_run(
            user_id,
            run_id,
            RunStatus::Created,
            RunStatus::Running,
            &request_id,
            "run.start",
        )
        .await?
    {
        wake(state);
    }
    Ok(())
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
struct KillNodesResponse {
    run_id: Uuid,
    killed_nodes: Vec<String>,
}

async fn start_run(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
) -> Result<Json<projections::BrowserRunControlStateResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, lab_id, user_id) =
        admitted_run_for_caller(&state, &raw_run_id, &principal).await?;
    start_created_run(&state, lab_id, user_id, run_id, "browser", None).await?;
    control_state(&state, run_id).await
}

async fn pause_run(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
) -> Result<Json<projections::BrowserRunControlStateResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _, _) = admitted_run_for_caller(&state, &raw_run_id, &principal).await?;
    let caller = RunCaller::from_authenticated_principal(principal);
    let request_id = format!("browser:pause:{}", Uuid::new_v4());
    run_mutations(&state)
        .pause_run(&caller, run_id, &request_id, None)
        .await?;
    control_state(&state, run_id).await
}

async fn resume_run(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
    crate::ApiJson(body): crate::ApiJson<ResumeRunBody>,
) -> Result<Json<projections::BrowserRunControlStateResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _, user_id) = admitted_run_for_caller(&state, &raw_run_id, &principal).await?;
    let caller = RunCaller::from_authenticated_principal(principal);
    let request_id = review_command_id("browser:resume", user_id, &body.expected_review_id);
    let decision = ReviewDecision {
        expected: body.expected_review_id,
        input: body.input,
    };
    run_mutations(&state)
        .resume_run(&caller, run_id, &request_id, decision)
        .await?;
    control_state(&state, run_id).await
}

async fn kill_nodes(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
    crate::ApiJson(body): crate::ApiJson<NodeIdsBody>,
) -> Result<Json<KillNodesResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _, _) = admitted_run_for_caller(&state, &raw_run_id, &principal).await?;
    let caller = RunCaller::from_authenticated_principal(principal);
    let node_ids = require_node_ids(body)?;
    let request_id = format!("browser:kill-nodes:{}", Uuid::new_v4());
    run_mutations(&state)
        .kill_nodes(&caller, run_id, node_ids.clone(), &request_id)
        .await?;
    Ok(Json(KillNodesResponse {
        run_id,
        killed_nodes: node_ids,
    }))
}

async fn release_nodes(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
    crate::ApiJson(body): crate::ApiJson<ReleaseNodesBody>,
) -> Result<Json<projections::BrowserRunControlStateResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _, user_id) = admitted_run_for_caller(&state, &raw_run_id, &principal).await?;
    let caller = RunCaller::from_authenticated_principal(principal);
    let node_ids = require_node_ids(NodeIdsBody {
        node_ids: body.node_ids,
    })?;
    let request_id = review_command_id("browser:release", user_id, &body.expected_review_ids);
    run_mutations(&state)
        .release_held_nodes(
            &caller,
            run_id,
            node_ids,
            &request_id,
            HeldNodeReleaseSource::UserInterface,
            ReviewDecision {
                expected: body.expected_review_ids,
                input: body.input,
            },
        )
        .await?;
    control_state(&state, run_id).await
}

// ---------------------------------------------------------------------------
// Reads: get (detail base + graph + attempts) and attempts.
// ---------------------------------------------------------------------------

#[cfg(test)]
use projections::browser_run_detail_base_response;
use projections::{browser_run_attempts_response, browser_run_inspect_base_response};

pub fn public_read_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> aide::axum::ApiRouter {
    let state = RunsBrowserState { store, runtime };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/runs/:run_id",
            aide::axum::routing::get_with(get_run, |op| {
                op.id("get_run")
                    .tag("Runs")
                    .summary("Get a run by ID")
                    .description(
                        "Retrieve durable status, DAG structure, and node summary for a run.",
                    )
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(RunsBrowserHttpState { auth, runs: state })
}

pub fn internal_read_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> Router {
    let state = RunsBrowserState { store, runtime };
    Router::new()
        .route(
            "/api/runs/:run_id/node-sessions",
            axum::routing::get(session_surfaces::get_run_node_sessions),
        )
        .route(
            "/api/runs/:run_id/launch-surface",
            axum::routing::get(session_surfaces::get_run_launch_surface),
        )
        .with_state(RunsBrowserHttpState { auth, runs: state })
}

pub fn read_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> Router {
    internal_read_routes(store.clone(), auth.clone(), runtime.clone())
        .merge(public_read_api_routes(store, auth, runtime))
}

/// The durable compiler stores the graph that it projected directly from the
/// admitted native Workflow IR. Read adapters never reparse WorkflowSpec JSON.
fn graph_from_plan(compiled_plan: Option<&ExecutableWorkflow>) -> Result<Value, ApplicationError> {
    let graph = compiled_plan
        .and_then(|plan| plan.workflow_graph.as_ref())
        .cloned()
        .unwrap_or(Value::Null);
    projections::browser_workflow_graph(graph)
        .map_err(|error| app_error(StatusCode::CONFLICT, error.to_string()))
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
struct BrowserRunDetailResponse {
    #[serde(flatten)]
    base: projections::BrowserRunDetailBaseResponse,
    graph: Value,
    attempts: Vec<projections::BrowserRunNodeProjectionResponse>,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
struct BrowserRunInspectResponse {
    #[serde(flatten)]
    base: projections::BrowserRunInspectBaseResponse,
    graph: Value,
    attempts: Vec<projections::BrowserRunNodeProjectionResponse>,
}

fn run_inspect_response(
    projection: athena_core_control_service::store::RunBrowserProjectionRow,
    graph: Value,
    source_branch_seed_name: Option<String>,
) -> Result<BrowserRunInspectResponse, ApplicationError> {
    let attempts =
        browser_run_attempts_response(projection.clone().try_into().map_err(store_error)?);
    let base = browser_run_inspect_base_response(projection, source_branch_seed_name)
        .map_err(|error| app_error(StatusCode::CONFLICT, error.to_string()))?;
    Ok(BrowserRunInspectResponse {
        base,
        graph,
        attempts,
    })
}

#[cfg(test)]
fn run_inspect_payload(
    projection: athena_core_control_service::store::RunBrowserProjectionRow,
    graph: Value,
    source_branch_seed_name: Option<String>,
) -> Result<Value, ApplicationError> {
    serde_json::to_value(run_inspect_response(
        projection,
        graph,
        source_branch_seed_name,
    )?)
    .map_err(|error| app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

async fn get_run(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
) -> Result<Json<BrowserRunDetailResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _lab_id, _) = admitted_run_for_caller_with_action(
        &state,
        &raw_run_id,
        &principal,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    let detail = state
        .store
        .get_run_browser_detail(run_id)
        .await
        .map_err(store_error)?;
    let graph = graph_from_plan(detail.plan.compiled_plan.as_ref())?;
    let attempts = browser_run_attempts_response(detail.attempts);
    let base = projections::browser_run_detail_base_response(
        athena_core_control_service::store::RunDetailBaseRead::from_plan(
            detail.overview,
            detail.plan.compiled_plan.as_ref(),
        ),
    );
    Ok(Json(BrowserRunDetailResponse {
        base,
        graph,
        attempts,
    }))
}

/// Admit the path parameter, load the run's lab, and enforce `action` for any
/// canonical API caller (human JWT or scoped API credential).
async fn admitted_run_for_caller_with_action(
    state: &RunsBrowserState,
    raw_run_id: &str,
    principal: &crate::auth::AuthenticatedPrincipal,
    action: athena_core_control::LabAction,
) -> Result<(Uuid, Uuid, Uuid), ApplicationError> {
    let admission = browser_run_route_admission(json!({ "run_id": raw_run_id }))
        .map_err(|error| app_error(StatusCode::BAD_REQUEST, error.to_string()))?;
    let run_id = Uuid::parse_str(&admission.run_id)
        .map_err(|_| app_error(StatusCode::BAD_REQUEST, "invalid run id".to_string()))?;
    let lab_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id,)
            .fetch_optional(state.store.pool())
            .await
            .map_err(|error| store_error(StoreError::from(error)))?;
    let Some(lab_id) = lab_id else {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            format!("Run {run_id} not found"),
        ));
    };
    let user_id =
        crate::auth::authorize_api_lab_action(&state.store, principal, lab_id, action).await?;
    Ok((run_id, lab_id, user_id))
}

/// admitted_run_for_user with a caller-chosen typed read action.
async fn admitted_run_for_user_with_action(
    state: &RunsBrowserState,
    raw_run_id: &str,
    user_id: Uuid,
    action: athena_core_control::LabAction,
) -> Result<(Uuid, Uuid), ApplicationError> {
    let principal =
        crate::auth::AuthenticatedPrincipal::HumanUser(crate::auth::AuthenticatedUser { user_id });
    let (run_id, lab_id, _) =
        admitted_run_for_caller_with_action(state, raw_run_id, &principal, action).await?;
    Ok((run_id, lab_id))
}

// ---------------------------------------------------------------------------
// fail + delete: the remaining pattern commands.
// ---------------------------------------------------------------------------

pub fn public_command_tail_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> aide::axum::ApiRouter {
    let state = RunsBrowserState { store, runtime };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/runs/:run_id/fail",
            aide::axum::routing::post_with(fail_run, |op| {
                op.id("fail_run")
                    .tag("Runs")
                    .summary("Mark a run as failed")
                    .description(
                        "Abort an active run and transition it to the failed terminal state.",
                    )
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/runs/:run_id",
            aide::axum::routing::delete_with(delete_run, |op| {
                op.id("delete_run")
                    .tag("Runs")
                    .summary("Delete a run")
                    .description("Delete a completed or failed run and its owned metadata.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(RunsBrowserHttpState { auth, runs: state })
}

pub fn command_tail_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> Router {
    public_command_tail_api_routes(store, auth, runtime).into()
}

#[derive(Debug, Default, serde::Deserialize, schemars::JsonSchema)]
struct FailRunBody {
    #[serde(default)]
    error_message: Option<String>,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
struct DeleteRunResponse {
    deleted_runs: u32,
    deleted_events: u32,
    deleted_artifacts: u32,
    deleted_execution_attempts: u32,
    deleted_gates: u32,
}

async fn fail_run(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
    crate::OptionalApiJson(body): crate::OptionalApiJson<FailRunBody>,
) -> Result<Json<projections::BrowserRunControlStateResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _, _) = admitted_run_for_caller(&state, &raw_run_id, &principal).await?;
    let message = body
        .error_message
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("Run failed by user request")
        .to_string();
    let request_id = format!("browser:fail:{}", Uuid::new_v4());
    run_mutations(&state)
        .fail_run(
            &RunCaller::from_authenticated_principal(principal),
            run_id,
            athena_core_control::Failure::known(
                athena_core_control::FailureKind::Internal,
                "run_failed",
                message,
            ),
            &request_id,
        )
        .await?;
    control_state(&state, run_id).await
}

async fn delete_run(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
) -> Result<Json<DeleteRunResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, lab_id, _) = admitted_run_for_caller(&state, &raw_run_id, &principal).await?;
    let request_id = format!("browser:delete:{}", Uuid::new_v4());
    delete_run_response(
        &state,
        &request_id,
        &RunCaller::from_authenticated_principal(principal),
        lab_id,
        athena_core_control_service::store::RunDeletionSelector::Id(run_id),
    )
    .await
    .map(Json)
}

async fn delete_run_response(
    state: &RunsBrowserState,
    request_id: &str,
    caller: &RunCaller,
    lab_id: Uuid,
    selector: athena_core_control_service::store::RunDeletionSelector,
) -> Result<DeleteRunResponse, ApplicationError> {
    let outcome = run_mutations(state)
        .delete_run(caller, lab_id, selector, request_id)
        .await?;
    Ok(DeleteRunResponse {
        deleted_runs: outcome.deleted_runs,
        deleted_events: outcome.deleted_events,
        deleted_artifacts: outcome.deleted_artifacts,
        deleted_execution_attempts: outcome.deleted_execution_attempts,
        deleted_gates: outcome.deleted_gates,
    })
}

async fn delete_run_for_caller(
    state: &RunsBrowserState,
    request_id: &str,
    caller: &RunCaller,
    lab_id: Uuid,
    selector: athena_core_control_service::store::RunDeletionSelector,
) -> Result<Value, ApplicationError> {
    Ok(json!(
        delete_run_response(state, request_id, caller, lab_id, selector).await?
    ))
}

// ---------------------------------------------------------------------------
// list: filter resolution + the Rust ids query + per-run summaries.
// ---------------------------------------------------------------------------

use athena_core_control_service::store::run_visibility::{
    resolve_browser_run_visibility, BrowserRunVisibilityRequest,
};
use athena_core_control_service::store::RunListFilter;
use projections::{
    browser_run_list_admission, browser_run_list_response, browser_run_summary_response,
    BrowserRunListResponse,
};

pub fn public_list_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> aide::axum::ApiRouter {
    let state = RunsBrowserState { store, runtime };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs/:lab_id/runs",
            aide::axum::routing::get_with(list_runs, |op| {
                op.id("list_runs")
                    .tag("Runs")
                    .summary("List runs in a lab")
                    .description("List workflow runs in a lab with optional status, scope, and pagination filters.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(RunsBrowserHttpState { auth, runs: state })
}

pub fn list_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> Router {
    public_list_api_routes(store, auth, runtime).into()
}

async fn list_runs(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(mut params): crate::ApiQuery<std::collections::HashMap<String, String>>,
) -> Result<Json<BrowserRunListResponse>, ApplicationError> {
    let principal =
        crate::auth::authenticate_api_caller(state.store.pool(), &auth, &headers).await?;
    let user_id = crate::auth::authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    params.insert("lab_id".to_string(), lab_id.to_string());
    let admission = browser_run_list_admission(json!(params))
        .map_err(|error| app_error(StatusCode::BAD_REQUEST, error.to_string()))?;
    let visibility = resolve_browser_run_visibility(
        state.store.pool(),
        state.store.authorization(),
        BrowserRunVisibilityRequest {
            lab_id: admission.lab_id,
            viewer_user_id: user_id,
            scope: admission.scope,
            session_id: admission.session_id,
        },
    )
    .await
    .map_err(store_error)?;
    let outcome = state
        .store
        .list_run_summaries(RunListFilter {
            principal_user_id: admission.principal_user_id,
            lab_id: admission.lab_id,
            experiment_id: None,
            launch_session_id: visibility.launch_session_id,
            statuses: admission.statuses,
            limit: admission.limit,
            offset: admission.offset,
        })
        .await
        .map_err(store_error)?;

    let runs = outcome
        .runs
        .into_iter()
        .map(browser_run_summary_response)
        .collect();
    browser_run_list_response(runs, outcome.total, admission.offset)
        .map(Json)
        .map_err(|error| app_error(StatusCode::BAD_REQUEST, error.to_string()))
}

// ---------------------------------------------------------------------------
// bulk-delete: validate, authorize per lab, delete, audit.
// ---------------------------------------------------------------------------

pub fn bulk_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> Router {
    let state = RunsBrowserState { store, runtime };
    Router::new()
        .route("/api/runs/bulk-delete", post(bulk_delete_runs))
        .with_state(RunsBrowserHttpState { auth, runs: state })
}

async fn bulk_delete_runs(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let run_ids = parse_bulk_run_ids(&body)
        .map_err(|message| app_error(StatusCode::UNPROCESSABLE_ENTITY, message.to_string()))?;
    let user_id = match &principal {
        crate::auth::AuthenticatedPrincipal::HumanUser(user) => user.user_id,
        crate::auth::AuthenticatedPrincipal::ApiCredential(_) => {
            crate::auth::authorize_api_runs_action(
                &state.store,
                &principal,
                &run_ids,
                athena_core_control::LabAction::ManageRuns,
            )
            .await?
            .1
        }
    };
    let request_id = format!("browser:bulk-delete:{}", Uuid::new_v4());
    let outcome = state
        .store
        .bulk_delete_runs_as_user(&request_id, user_id, run_ids)
        .await
        .map_err(store_error)?;
    crate::run_notifications::publish_run_notifications(
        &state.runtime,
        outcome.notifications.iter(),
    );
    Ok(Json(json!({
        "deleted_runs": outcome.deleted_runs,
        "deleted_events": outcome.deleted_events,
        "deleted_artifacts": outcome.deleted_artifacts,
        "deleted_execution_attempts": outcome.deleted_execution_attempts,
        "deleted_gates": outcome.deleted_gates,
    })))
}

fn parse_bulk_run_ids(body: &Value) -> Result<Vec<Uuid>, &'static str> {
    let raw_run_ids = body
        .get("run_ids")
        .and_then(Value::as_array)
        .ok_or("run_ids must be an array of 1 to 100 UUID strings")?;
    if !(1..=100).contains(&raw_run_ids.len()) {
        return Err("run_ids must contain between 1 and 100 entries");
    }
    raw_run_ids
        .iter()
        .map(|item| {
            item.as_str()
                .and_then(|id| Uuid::parse_str(id).ok())
                .ok_or("every run_id must be a valid UUID string")
        })
        .collect()
}

// ---------------------------------------------------------------------------
// inspect: the get body with every attempt (not just latest per node).
// ---------------------------------------------------------------------------

pub fn public_inspect_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> aide::axum::ApiRouter {
    let state = RunsBrowserState { store, runtime };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/runs/:run_id/inspect",
            aide::axum::routing::get_with(inspect_run, |op| {
                op.id("inspect_run")
                    .tag("Runs")
                    .summary("Inspect a run in detail")
                    .description(
                        "Retrieve full node status, attempts, diagnostics, and outputs for a run.",
                    )
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(RunsBrowserHttpState { auth, runs: state })
}

pub fn inspect_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
) -> Router {
    public_inspect_api_routes(store, auth, runtime).into()
}

async fn inspect_run(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
) -> Result<Json<BrowserRunInspectResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _lab_id, _) = admitted_run_for_caller_with_action(
        &state,
        &raw_run_id,
        &principal,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    let projection = state
        .store
        .get_run_browser_inspection(run_id)
        .await
        .map_err(store_error)?;
    let source_branch_seed_name = match &projection.overview.summary.launch_source {
        athena_core_control::RunLaunchSource::Attachment {
            authoring_context_id,
            workspace_id,
            repo_id,
            branch_name,
            ..
        } => state
            .store
            .get_authoring_context_seed_branch(
                *authoring_context_id,
                projection.overview.summary.lab_id,
                *workspace_id,
                repo_id,
                branch_name,
            )
            .await
            .map_err(store_error)?,
        athena_core_control::RunLaunchSource::PublishedRef { .. } => None,
    };
    let graph = graph_from_plan(projection.plan.compiled_plan.as_ref())?;
    Ok(Json(run_inspect_response(
        projection,
        graph,
        source_branch_seed_name,
    )?))
}

async fn session_tool_run_id(
    state: &RunsBrowserState,
    lab_id: Uuid,
    input: &Value,
) -> Result<String, ApplicationError> {
    let raw_id = input
        .get("run_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let number = input.get("run_number").and_then(Value::as_i64);
    if raw_id.is_some() == number.is_some() {
        return Err(app_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Provide exactly one of run_id or run_number.".to_string(),
        ));
    }
    if let Some(raw_id) = raw_id {
        return Ok(raw_id.to_string());
    }
    let number = i32::try_from(number.unwrap_or_default()).map_err(|_| {
        app_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "run_number must be positive".to_string(),
        )
    })?;
    if number < 1 {
        return Err(app_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "run_number must be positive".to_string(),
        ));
    }
    let run_id: Option<Uuid> = sqlx::query_scalar!(
        "SELECT id FROM runs WHERE lab_id = $1 AND run_number = $2",
        lab_id,
        number
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    run_id.map(|id| id.to_string()).ok_or_else(|| {
        app_error(
            StatusCode::NOT_FOUND,
            format!("Run number {number} was not found in this lab."),
        )
    })
}

async fn session_tool_list_runs(
    state: &RunsBrowserState,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    user_id: Uuid,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let scope = session_tool_list_scope(input, session_id);
    let mut params = serde_json::Map::new();
    params.insert("lab_id".to_string(), json!(lab_id));
    params.insert("scope".to_string(), json!(scope));
    if scope == "session" {
        params.insert("session_id".to_string(), json!(session_id));
    }
    if let Some(statuses) = input.get("statuses").and_then(Value::as_array) {
        params.insert(
            "status".to_string(),
            json!(statuses
                .iter()
                .map(|value| value.as_str().expect("catalog validates run statuses"))
                .collect::<Vec<_>>()
                .join(",")),
        );
    }
    for key in ["offset", "limit", "principal_user_id"] {
        if let Some(value) = input.get(key).filter(|value| !value.is_null()) {
            params.insert(key.to_string(), value.clone());
        }
    }
    let admission = browser_run_list_admission(Value::Object(params))
        .map_err(|error| app_error(StatusCode::BAD_REQUEST, error.to_string()))?;
    let visibility = resolve_browser_run_visibility(
        state.store.pool(),
        state.store.authorization(),
        BrowserRunVisibilityRequest {
            lab_id: admission.lab_id,
            viewer_user_id: user_id,
            scope: admission.scope,
            session_id: admission.session_id,
        },
    )
    .await
    .map_err(store_error)?;
    let outcome = state
        .store
        .list_run_summaries(RunListFilter {
            principal_user_id: admission.principal_user_id,
            lab_id: admission.lab_id,
            experiment_id: None,
            launch_session_id: visibility.launch_session_id,
            statuses: admission.statuses,
            limit: admission.limit,
            offset: admission.offset,
        })
        .await
        .map_err(store_error)?;
    let mut rows = Vec::with_capacity(outcome.runs.len());
    for projection in outcome.runs {
        let row = serde_json::to_value(browser_run_summary_response(projection))
            .map_err(|error| app_error(StatusCode::CONFLICT, error.to_string()))?;
        if !inspection::append_list_row(&mut rows, row, outcome.total, admission.offset) {
            break;
        }
    }
    Ok(inspection::list_payload(
        &rows,
        outcome.total,
        admission.offset,
    ))
}

fn session_tool_list_scope(input: &Value, session_id: Option<Uuid>) -> &str {
    input
        .get("scope")
        .and_then(Value::as_str)
        .unwrap_or(if session_id.is_some() {
            "session"
        } else {
            "all"
        })
}

/// Rust application operation for run reads and lifecycle tools. The caller
/// supplies the actor and shared session context; every run is still admitted
/// against its lab before reads or mutations.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_session_run_tool_for_user(
    command_id: Uuid,
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    user_id: Uuid,
    caller: &RunCaller,
    operation: &str,
    input: &Value,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<Value, ApplicationError> {
    let state = RunsBrowserState {
        store: store.clone(),
        runtime: runtime.clone(),
    };
    if operation == "list" {
        return session_tool_list_runs(&state, lab_id, session_id, user_id, input).await;
    }
    if operation == "delete" {
        use athena_core_control_service::store::RunDeletionSelector;
        let selector =
            if let Some(id) = input.get("run_id").and_then(Value::as_str) {
                RunDeletionSelector::Id(Uuid::parse_str(id).map_err(|error| {
                    app_error(StatusCode::UNPROCESSABLE_ENTITY, error.to_string())
                })?)
            } else {
                let number = input
                    .get("run_number")
                    .and_then(Value::as_i64)
                    .and_then(|number| i32::try_from(number).ok())
                    .filter(|number| *number > 0)
                    .ok_or_else(|| {
                        app_error(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "run_number must be a positive 32-bit integer".into(),
                        )
                    })?;
                RunDeletionSelector::Number(number)
            };
        crate::tool_application::require_not_cancelled(cancellation)?;
        return delete_run_for_caller(
            &state,
            &format!("session-tool:delete:{command_id}"),
            caller,
            lab_id,
            selector,
        )
        .await;
    }
    let raw_run_id = session_tool_run_id(&state, lab_id, input).await?;
    let viewer_read = operation == "inspect";
    let (run_id, admitted_lab_id) = if viewer_read {
        admitted_run_for_user_with_action(
            &state,
            &raw_run_id,
            user_id,
            athena_core_control::LabAction::ViewRuns,
        )
        .await?
    } else {
        admitted_run_for_user(&state, &raw_run_id, user_id).await?
    };
    if admitted_lab_id != lab_id {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Run not found".to_string(),
        ));
    }
    match operation {
        "inspect" => inspection::inspect_run_from_store(&state.store, run_id, input).await,
        "start" => {
            start_created_run(
                &state,
                lab_id,
                user_id,
                run_id,
                "session-tool",
                Some(cancellation),
            )
            .await?;
            control_receipt(&state, run_id)
                .await
                .map(projections::session_run_receipt)
        }
        "pause" => {
            let request_id = format!("session-tool:pause:{}", Uuid::new_v4());
            crate::tool_application::require_not_cancelled(cancellation)?;
            run_mutations(&state)
                .pause_run(caller, run_id, &request_id, None)
                .await?;
            control_receipt(&state, run_id)
                .await
                .map(projections::session_run_receipt)
        }
        "resume" => {
            let expected: String = serde_json::from_value(input["expected_review_id"].clone())
                .map_err(|_| {
                    app_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Missing or invalid expected_review_id".into(),
                    )
                })?;
            let request_id = review_command_id("session-tool:resume", user_id, &expected);
            crate::tool_application::require_not_cancelled(cancellation)?;
            let resolution_input = input.get("input").filter(|value| !value.is_null()).cloned();
            run_mutations(&state)
                .resume_run(
                    caller,
                    run_id,
                    &request_id,
                    ReviewDecision {
                        expected,
                        input: resolution_input,
                    },
                )
                .await?;
            wake(&state);
            control_receipt(&state, run_id)
                .await
                .map(projections::session_run_receipt)
        }
        "kill" => {
            let request_id = format!("session-tool:kill:{}", Uuid::new_v4());
            crate::tool_application::require_not_cancelled(cancellation)?;
            run_mutations(&state)
                .kill_run(caller, run_id, &request_id)
                .await?;
            control_receipt(&state, run_id)
                .await
                .map(projections::session_run_receipt)
        }
        "kill_nodes" => {
            let node_ids: Vec<String> =
                serde_json::from_value(input.get("node_ids").cloned().unwrap_or_else(|| json!([])))
                    .map_err(|_| {
                        app_error(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "node_ids must be strings".to_string(),
                        )
                    })?;
            let node_ids = require_node_ids(NodeIdsBody { node_ids })?;
            let request_id = format!("session-tool:kill-nodes:{}", Uuid::new_v4());
            crate::tool_application::require_not_cancelled(cancellation)?;
            run_mutations(&state)
                .kill_nodes(caller, run_id, node_ids.clone(), &request_id)
                .await?;
            Ok(json!({"run_id": run_id, "killed_nodes": node_ids}))
        }
        "release_nodes" => {
            let node_ids: Vec<String> =
                serde_json::from_value(input.get("node_ids").cloned().unwrap_or_else(|| json!([])))
                    .map_err(|_| {
                        app_error(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "node_ids must be strings".to_string(),
                        )
                    })?;
            let node_ids = require_node_ids(NodeIdsBody { node_ids })?;
            let expected: std::collections::BTreeMap<String, String> =
                serde_json::from_value(input["expected_review_ids"].clone()).map_err(|_| {
                    app_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Missing or invalid expected_review_ids".into(),
                    )
                })?;
            let request_id = review_command_id("session-tool:release", user_id, &expected);
            crate::tool_application::require_not_cancelled(cancellation)?;
            let resolution_input = input.get("input").filter(|value| !value.is_null()).cloned();
            run_mutations(&state)
                .release_held_nodes(
                    caller,
                    run_id,
                    node_ids,
                    &request_id,
                    HeldNodeReleaseSource::Agent,
                    ReviewDecision {
                        expected,
                        input: resolution_input,
                    },
                )
                .await?;
            let Json(value) = control_state(&state, run_id).await?;
            serde_json::to_value(value)
                .map_err(|error| app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
        }
        _ => Err(app_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("unsupported run operation: {operation}"),
        )),
    }
}

#[cfg(test)]
mod tests;
