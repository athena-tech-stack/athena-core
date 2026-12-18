mod recovery;
mod reviews;
pub(super) use recovery::{browser_run_node_state, browser_run_node_states_response};
use reviews::{empty_json_as_none, held_reviews};

use athena_core_control::workflow_model::executable::{
    ExecutableExpander, ExecutableNode, ExecutableWorkflow,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

use athena_core_control::runtime_attempt_graph::{
    runtime_attempt_graph_projection, runtime_attempt_graph_scope_inputs, RuntimeAttemptGraphNode,
};
use athena_core_control::{
    attempt_status_wire, display_status_wire, display_tone_wire, parse_run_status,
    project_run_status, run_status_wire, RunLaunchSource, RunStatus,
};

use athena_core_control_service::store::attempt_recovery::{
    project_attempt_recovery, AttemptRecoveryProjection,
};
use athena_core_control_service::store::{
    run_visibility::BrowserRunListScope, AttemptProjectionRow, ExecutionOutputOwner,
    ExecutionOutputProjectionRow, RunBrowserProjectionRow, RunPlacementSummaryRow,
    RunSummaryProjectionRow,
};

#[derive(Debug)]
pub(crate) struct ProjectionError(String);

impl ProjectionError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self(message.into())
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for ProjectionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct RunLifecycleResponse {
    run_id: String,
    status: String,
    display_status: String,
    display_label: String,
    display_tone: String,
    capabilities: RunCapabilitiesResponse,
    blocked_reason: Option<String>,
    is_terminal: bool,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct RunCapabilitiesResponse {
    can_start: bool,
    can_pause: bool,
    can_resume: bool,
    can_kill: bool,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct RunPlacementSummaryResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    compute_pool_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compute_endpoint_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_backend: Option<String>,
    mixed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserRunListAdmissionRequest {
    principal_user_id: Option<String>,
    lab_id: String,
    scope: Option<String>,
    session_id: Option<String>,
    status: Option<String>,
    limit: Option<Value>,
    offset: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct BrowserRunRouteAdmissionRequest {
    run_id: String,
}

#[derive(Debug, Serialize)]
pub struct BrowserRunRouteAdmissionResponse {
    pub run_id: String,
}

#[derive(Debug, Serialize)]
pub struct BrowserRunListAdmissionResponse {
    pub principal_user_id: Option<Uuid>,
    pub lab_id: Uuid,
    pub scope: BrowserRunListScope,
    pub session_id: Option<Uuid>,
    pub statuses: Vec<RunStatus>,
    pub limit: i64,
    pub offset: i64,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct BrowserRunSummaryResponse {
    id: String,
    lab_id: String,
    launch_source: RunLaunchSource,
    launch_session_id: Option<String>,
    principal_user_id: Option<String>,
    principal_display_name: Option<String>,
    name: Option<String>,
    run_number: i32,
    workflow_key: String,
    node_count: Option<usize>,
    preparation_failed: bool,
    status: String,
    is_terminal: bool,
    started_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
    failure: Option<athena_core_control::Failure>,
    created_at: DateTime<Utc>,
    lifecycle: RunLifecycleResponse,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct BrowserRunListResponse {
    runs: Vec<BrowserRunSummaryResponse>,
    total: i64,
    has_more: bool,
    next_offset: Option<i64>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct RunOverviewResponse {
    #[serde(flatten)]
    summary: BrowserRunSummaryResponse,
    placement: Option<RunPlacementSummaryResponse>,
    held_nodes: Option<Value>,
    pause_gate: Option<Value>,
    pause_review_id: Option<uuid::Uuid>,
    pause_input_schema_json: Option<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct BrowserRunDetailBaseResponse {
    #[serde(flatten)]
    overview: RunOverviewResponse,
    run_profile: Option<Value>,
    run_profile_yaml: Option<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct BrowserRunInspectBaseResponse {
    #[serde(flatten)]
    detail: BrowserRunDetailBaseResponse,
    execution_plan_id: Option<String>,
    execution_plan_payload: Option<Value>,
    effective_policies_yaml: Option<String>,
    source_branch_seed_name: Option<String>,
    runtime_child_projections: BTreeMap<String, BrowserRunRuntimeChildProjectionResponse>,
    execution_attempts: Vec<BrowserRunNodeStateResponse>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub struct BrowserRunControlStateResponse {
    run_id: String,
    status: String,
    is_terminal: bool,
    held_nodes: Option<Value>,
    pause_gate: Option<Value>,
    pause_review_id: Option<uuid::Uuid>,
    pause_input_schema_json: Option<String>,
    lifecycle: RunLifecycleResponse,
    started_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
    failure: Option<athena_core_control::Failure>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct BrowserDeletedExecutionOutputResponse {
    id: String,
    output_name: String,
    delivery_kind: String,
    name: Option<String>,
    size_bytes: Option<i64>,
    deleted_at: DateTime<Utc>,
    deleted_reason: Option<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct BrowserRunNodeProjectionResponse {
    id: String,
    node_id: String,
    parent_node_id: Option<String>,
    attempt_number: u32,
    recovery: AttemptRecoveryProjection,
    status: String,
    started_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
    error_message: Option<String>,
    created_at: DateTime<Utc>,
    resolution: String,
    source_run_id: Option<String>,
    deleted_outputs: Option<BTreeMap<String, BrowserDeletedExecutionOutputResponse>>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(super) struct BrowserRunNodeStateResponse {
    id: String,
    node_id: String,
    parent_node_id: Option<String>,
    attempt_number: u32,
    recovery: AttemptRecoveryProjection,
    status: String,
    execution_node: Option<Value>,
    workspace_id: Option<String>,
    compute_pool_id: Option<String>,
    started_at: Option<DateTime<Utc>>,
    completed_at: Option<DateTime<Utc>>,
    error_message: Option<String>,
    created_at: DateTime<Utc>,
    resolution: String,
    source_run_id: Option<String>,
    deleted_outputs: Option<BTreeMap<String, BrowserDeletedExecutionOutputResponse>>,
    placement_failure_count: usize,
    last_placement_failure: Option<Value>,
    execution_backend: Option<String>,
    compute_endpoint_id: Option<String>,
    compute_endpoint_backend_id: Option<String>,
    claimed_connection_generation: Option<i64>,
    compute_pool_name: Option<String>,
    compute_endpoint_name: Option<String>,
}

/// Diagnostics owns every field shared with the debug response. The remaining
/// fields are declared explicitly so serialization never relies on JSON merge order.
#[derive(Debug, Serialize)]
pub(super) struct RunAttemptInspectionResponse {
    #[serde(flatten)]
    diagnostics: crate::runs::BrowserRunDebugAttemptResponse,
    parent_node_id: Option<String>,
    recovery: AttemptRecoveryProjection,
    execution_node: Option<Value>,
    source_run_id: Option<String>,
    deleted_outputs: Option<BTreeMap<String, BrowserDeletedExecutionOutputResponse>>,
    placement_failure_count: usize,
    last_placement_failure: Option<Value>,
    compute_pool_name: Option<String>,
    compute_endpoint_name: Option<String>,
    parent_attempt_id: Option<Uuid>,
    runtime_call_id: Option<Uuid>,
    child_count: usize,
}

pub(super) fn run_attempt_inspection_response(
    row: athena_core_control_service::store::RunAttemptInspection,
) -> Result<RunAttemptInspectionResponse, crate::ApplicationError> {
    let diagnostics = crate::runs::attempt_diagnostics(row.attempt.clone())?;
    let state = browser_run_node_state(
        &row.attempt,
        &row.outputs,
        row.compute_pool_name.as_ref(),
        row.compute_endpoint_name.as_ref(),
    )
    .map_err(|error| super::app_error(axum::http::StatusCode::CONFLICT, error.to_string()))?;
    Ok(RunAttemptInspectionResponse {
        diagnostics,
        parent_node_id: state.parent_node_id,
        recovery: state.recovery,
        execution_node: state.execution_node,
        source_run_id: state.source_run_id,
        deleted_outputs: state.deleted_outputs,
        placement_failure_count: state.placement_failure_count,
        last_placement_failure: state.last_placement_failure,
        compute_pool_name: state.compute_pool_name,
        compute_endpoint_name: state.compute_endpoint_name,
        parent_attempt_id: row.attempt.parent_attempt_id,
        runtime_call_id: row.attempt.runtime_call_id,
        child_count: row.child_count,
    })
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
struct BrowserRunRuntimeChildNodeResponse {
    attempt_id: String,
    recovery: AttemptRecoveryProjection,
    node_id: String,
    role: String,
    status: String,
    label: String,
    execution_node: Value,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(super) struct BrowserRunRuntimeChildProjectionResponse {
    pub(super) graph: Value,
    children: Vec<BrowserRunRuntimeChildNodeResponse>,
}

pub fn browser_run_route_admission(
    payload: Value,
) -> Result<BrowserRunRouteAdmissionResponse, ProjectionError> {
    let request: BrowserRunRouteAdmissionRequest = serde_json::from_value(payload)
        .map_err(|error| ProjectionError::bad_request(error.to_string()))?;
    let run_id = parse_uuid(&request.run_id, "run_id")?;

    Ok(BrowserRunRouteAdmissionResponse {
        run_id: run_id.to_string(),
    })
}

pub fn browser_run_list_admission(
    payload: Value,
) -> Result<BrowserRunListAdmissionResponse, ProjectionError> {
    let request: BrowserRunListAdmissionRequest = serde_json::from_value(payload)
        .map_err(|error| ProjectionError::bad_request(error.to_string()))?;
    let lab_id = parse_uuid(&request.lab_id, "lab_id")?;
    let scope = match request.scope {
        None => BrowserRunListScope::All,
        Some(scope) => {
            let scope = scope.trim();
            BrowserRunListScope::parse(scope)
                .ok_or_else(|| ProjectionError::bad_request("scope must be one of session, all"))?
        }
    };
    let session_id = match clean_optional_string(request.session_id) {
        Some(session_id) => Some(parse_uuid(&session_id, "session_id")?),
        None => None,
    };
    if scope == BrowserRunListScope::Session {
        if session_id.is_none() {
            return Err(ProjectionError::bad_request(
                "session_id is required when scope=session",
            ));
        }
    } else if session_id.is_some() {
        return Err(ProjectionError::bad_request(
            "session_id is only valid when scope=session",
        ));
    }
    let limit = parse_browser_i64_with_default(request.limit, "limit", 50)?;
    if limit < 1 {
        return Err(ProjectionError::bad_request("limit must be at least 1"));
    }
    if limit > 100 {
        return Err(ProjectionError::bad_request("limit must be at most 100"));
    }
    let offset = parse_browser_i64_with_default(request.offset, "offset", 0)?;
    if offset < 0 {
        return Err(ProjectionError::bad_request("offset cannot be negative"));
    }
    let statuses = clean_optional_string(request.status)
        .map(|value| {
            value
                .split(',')
                .map(|status| {
                    parse_run_status(status).ok_or_else(|| {
                        ProjectionError::bad_request(
                            "status must contain only preparing, created, running, paused, killing, succeeded, failed, or killed",
                        )
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();

    Ok(BrowserRunListAdmissionResponse {
        principal_user_id: request
            .principal_user_id
            .as_deref()
            .map(|value| parse_uuid(value, "principal_user_id"))
            .transpose()?,
        lab_id,
        scope,
        session_id,
        statuses,
        limit,
        offset,
    })
}

pub fn browser_run_summary_response(
    projection: impl Into<RunSummaryProjectionRow>,
) -> BrowserRunSummaryResponse {
    let projection = projection.into();
    let lifecycle = run_lifecycle_response(
        projection.run_id,
        projection.status,
        projection.has_held_nodes,
        projection.has_pause_gate,
        &projection.latest_attempt_statuses,
    );
    let preparation_failed = projection.node_count.is_none()
        && projection.status == RunStatus::Failed
        && projection.started_at.is_none();
    BrowserRunSummaryResponse {
        id: projection.run_id.to_string(),
        lab_id: projection.lab_id.to_string(),
        launch_source: projection.launch_source,
        launch_session_id: projection.launch_session_id.map(|id| id.to_string()),
        principal_user_id: projection.principal_user_id.map(|id| id.to_string()),
        principal_display_name: projection.principal_display_name,
        name: projection.name,
        run_number: projection.run_number,
        workflow_key: projection.workflow_key,
        node_count: projection.node_count,
        preparation_failed,
        status: lifecycle.status.clone(),
        is_terminal: lifecycle.is_terminal,
        started_at: projection.started_at,
        completed_at: projection.completed_at,
        failure: projection.failure,
        created_at: projection.created_at,
        lifecycle,
    }
}

pub fn browser_run_list_response(
    runs: Vec<BrowserRunSummaryResponse>,
    total: i64,
    offset: i64,
) -> Result<BrowserRunListResponse, ProjectionError> {
    let count = i64::try_from(runs.len()).map_err(|_| {
        ProjectionError::bad_request("browser run list count exceeds response range")
    })?;
    let displayed_until = offset.checked_add(count).ok_or_else(|| {
        ProjectionError::bad_request("browser run list offset exceeds response range")
    })?;
    let has_more = displayed_until < total;
    Ok(BrowserRunListResponse {
        runs,
        total,
        has_more,
        next_offset: has_more.then_some(displayed_until),
    })
}

pub fn browser_run_detail_base_response(
    read: impl Into<athena_core_control_service::store::RunDetailBaseRead>,
) -> BrowserRunDetailBaseResponse {
    let read = read.into();
    let row = read.overview;
    let run_profile = read.run_profile;
    let run_profile_yaml = profile_yaml(run_profile.as_ref());
    BrowserRunDetailBaseResponse {
        overview: run_overview_response(row),
        run_profile,
        run_profile_yaml,
    }
}

pub(super) fn run_overview_response(
    row: athena_core_control_service::store::RunOverviewProjectionRow,
) -> RunOverviewResponse {
    RunOverviewResponse {
        summary: browser_run_summary_response(row.summary),
        placement: row.placement.map(run_placement_summary_response),
        held_nodes: held_reviews(row.held_nodes),
        pause_gate: empty_json_as_none(row.pause_gate),
        pause_review_id: row.pause_review_id,
        pause_input_schema_json: row.pause_input_schema.map(|schema| schema.to_string()),
    }
}

pub(super) fn profile_yaml(profile: Option<&Value>) -> Option<String> {
    profile.and_then(|profile| crate::json_yaml::json_value_to_yaml(profile).ok())
}

pub(super) trait AttemptTreeNode {
    fn execution_attempt_id(&self) -> Uuid;
    fn node_id(&self) -> &str;
    fn parent_node_id(&self) -> &Option<String>;
    fn parent_attempt_id(&self) -> Option<Uuid>;
    fn attempt_number(&self) -> u32;
}

impl AttemptTreeNode for AttemptProjectionRow {
    fn execution_attempt_id(&self) -> Uuid {
        self.execution_attempt_id
    }
    fn node_id(&self) -> &str {
        &self.node_id
    }
    fn parent_node_id(&self) -> &Option<String> {
        &self.parent_node_id
    }
    fn parent_attempt_id(&self) -> Option<Uuid> {
        self.parent_attempt_id
    }
    fn attempt_number(&self) -> u32 {
        self.attempt_number
    }
}

impl AttemptTreeNode for athena_core_control_service::store::RunOverviewAttemptRow {
    fn execution_attempt_id(&self) -> Uuid {
        self.execution_attempt_id
    }
    fn node_id(&self) -> &str {
        &self.node_id
    }
    fn parent_node_id(&self) -> &Option<String> {
        &self.parent_node_id
    }
    fn parent_attempt_id(&self) -> Option<Uuid> {
        self.parent_attempt_id
    }
    fn attempt_number(&self) -> u32 {
        self.attempt_number
    }
}

fn attempt_is_newer<A: AttemptTreeNode>(candidate: &A, current: &A) -> bool {
    candidate.attempt_number() > current.attempt_number()
        || (candidate.attempt_number() == current.attempt_number()
            && candidate.execution_attempt_id() > current.execution_attempt_id())
}

pub(super) fn latest_attempts_by_node<'a, A: AttemptTreeNode + 'a>(
    attempts: impl IntoIterator<Item = &'a A>,
) -> BTreeMap<String, &'a A> {
    let mut latest: BTreeMap<String, &'a A> = BTreeMap::new();
    for attempt in attempts {
        let node_id = attempt.node_id().trim();
        if node_id.is_empty() {
            continue;
        }
        match latest.get(node_id) {
            Some(current) if !attempt_is_newer(attempt, *current) => {}
            _ => {
                latest.insert(node_id.to_string(), attempt);
            }
        }
    }
    latest
}

pub(super) fn selected_runtime_attempt_tree<'a, A: AttemptTreeNode + 'a>(
    attempts: &'a [A],
) -> (
    BTreeMap<String, &'a A>,
    BTreeMap<String, BTreeMap<String, &'a A>>,
) {
    let mut selected_by_node = latest_attempts_by_node(attempts.iter().filter(|attempt| {
        attempt.parent_node_id().is_none() && attempt.parent_attempt_id().is_none()
    }));
    let mut pending_parents = selected_by_node.values().copied().collect::<Vec<_>>();
    let mut candidates_by_parent_attempt = BTreeMap::<Uuid, Vec<&A>>::new();
    for attempt in attempts {
        let (Some(parent_node_id), Some(parent_attempt_id)) = (
            attempt.parent_node_id().as_deref(),
            attempt.parent_attempt_id(),
        ) else {
            continue;
        };
        if parent_node_id.trim().is_empty() || attempt.node_id().trim().is_empty() {
            continue;
        }
        candidates_by_parent_attempt
            .entry(parent_attempt_id)
            .or_default()
            .push(attempt);
    }

    let mut children_by_parent = BTreeMap::<String, BTreeMap<String, &A>>::new();
    while let Some(parent) = pending_parents.pop() {
        let parent_node_id = parent.node_id().trim();
        if parent_node_id.is_empty() {
            continue;
        }
        let Some(candidates) = candidates_by_parent_attempt.get(&parent.execution_attempt_id())
        else {
            continue;
        };
        let children = latest_attempts_by_node(candidates.iter().copied().filter(|attempt| {
            attempt
                .parent_node_id()
                .as_deref()
                .is_some_and(|node_id| node_id.trim() == parent_node_id)
        }));
        if children.is_empty() {
            continue;
        }
        for (node_id, child) in &children {
            match selected_by_node.get(node_id) {
                Some(current) if current.execution_attempt_id() == child.execution_attempt_id() => {
                }
                _ => {
                    selected_by_node.insert(node_id.clone(), child);
                    pending_parents.push(child);
                }
            }
        }
        children_by_parent.insert(parent_node_id.to_string(), children);
    }
    (selected_by_node, children_by_parent)
}

fn runtime_child_materialized_node(
    attempt: &AttemptProjectionRow,
) -> Result<&ExecutableNode, ProjectionError> {
    attempt.materialized_node.as_ref().ok_or_else(|| {
        ProjectionError::conflict(format!(
            "runtime child attempt {} is missing a materialized node",
            attempt.execution_attempt_id
        ))
    })
}

fn browser_execution_node(
    attempt: &AttemptProjectionRow,
) -> Result<Option<Value>, ProjectionError> {
    attempt
        .materialized_node
        .as_ref()
        .map(browser_execution_node_value)
        .transpose()
}

fn browser_kind_payload(expander: &ExecutableExpander) -> Value {
    use athena_core_control::workflow_model::executable::{stored_expression, stored_expressions};
    match expander {
        ExecutableExpander::Call { workflow_key } => {
            json!({"type": "call", "source": {"kind": "graph_static", "workflow_key": workflow_key}})
        }
        ExecutableExpander::Branch {
            condition,
            then_ir,
            else_ir,
        } => {
            json!({"type": "branch", "condition": stored_expression::to_value(condition), "then_ir": then_ir, "else_ir": else_ir})
        }
        ExecutableExpander::Map {
            collection,
            item_arg,
            body_ir,
            max_items,
            min_success_ratio,
        } => {
            json!({"type": "map", "collection": stored_expression::to_value(collection), "item_arg": item_arg, "body_ir": body_ir, "limits": {"max_items": max_items}, "min_success_ratio": min_success_ratio})
        }
        ExecutableExpander::Loop {
            state,
            continue_condition,
            body_ir,
            next_state,
            max_iterations,
        } => {
            json!({"type": "loop", "state": stored_expressions::to_value(state), "continue_condition": stored_expression::to_value(continue_condition), "body_ir": body_ir, "next_state": next_state, "limits": {"max_iterations": max_iterations}})
        }
    }
}

fn browser_execution_node_value(node: &ExecutableNode) -> Result<Value, ProjectionError> {
    let policy = crate::run_api::encode_node_launch_policy(
        serde_json::to_value(&node.policy)
            .map_err(|error| ProjectionError::conflict(error.to_string()))?
            .as_object()
            .expect("native policy is an object"),
    )
    .map_err(|error| ProjectionError::conflict(error.to_string()))?;
    let selector = node
        .authored_code_selector
        .as_ref()
        .map(athena_core_control::workflow_graph_native::authored_code_selector_projection);
    let mut projection = json!({"plan_node_id": node.plan_node_id, "label": node.label, "code_ref": node.code_ref,
        "policy": athena_proto::json::ProtoJson(policy), "expansion_ancestry": node.expansion_ancestry, "input_names": node.input_exprs.keys().collect::<Vec<_>>()});
    if let Some(selector) = selector {
        projection["authored_code_selector"] = selector;
    }
    if let Some(leaf) = node.leaf() {
        let object = projection.as_object_mut().expect("object");
        object.extend(json!({"role": "leaf", "block_key": leaf.block_key, "file_path": leaf.path_and_entrypoint().0, "entrypoint": leaf.path_and_entrypoint().1, "language": leaf.language,
            "environment": athena_core_control::workflow_compile_native::project_environment(&leaf.environment), "config": leaf.config,
            "config_ref": leaf.config_ref, "secrets": leaf.secrets, "output_names": leaf.output_names}).as_object().expect("object").clone());
    } else if let Some(expander) = node.expander() {
        let object = projection.as_object_mut().expect("object");
        object.extend(json!({"role": "expander", "kind": expander.kind_name(), "kind_payload": browser_kind_payload(expander), "environment": Value::Null, "config": {}, "secrets": []}).as_object().expect("object").clone());
    }
    Ok(projection)
}

fn browser_execution_input_names(
    input_exprs: Option<&Value>,
) -> Result<Option<Value>, ProjectionError> {
    let Some(input_exprs) = input_exprs else {
        return Ok(None);
    };
    let input_exprs = input_exprs
        .as_object()
        .ok_or_else(|| ProjectionError::conflict("execution node has invalid input_exprs"))?;
    let mut input_names = input_exprs.keys().cloned().collect::<Vec<_>>();
    input_names.sort();
    Ok(Some(Value::Array(
        input_names.into_iter().map(Value::String).collect(),
    )))
}

fn browser_workflow_input_names(
    input_exprs: Option<&Value>,
) -> Result<Option<Value>, ProjectionError> {
    let Some(input_exprs) = input_exprs else {
        return Ok(None);
    };
    let input_exprs = input_exprs
        .as_array()
        .ok_or_else(|| ProjectionError::conflict("workflow graph node has invalid input_exprs"))?;
    let input_names = input_exprs
        .iter()
        .map(|input| {
            input
                .get("name")
                .and_then(Value::as_str)
                .map(|name| Value::String(name.to_string()))
                .ok_or_else(|| {
                    ProjectionError::conflict("workflow graph node has invalid input_exprs")
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(Value::Array(input_names)))
}

fn browser_graph_with_input_names(
    mut graph: Value,
    project_input_names: fn(Option<&Value>) -> Result<Option<Value>, ProjectionError>,
) -> Result<Value, ProjectionError> {
    if let Some(nodes) = graph.get_mut("nodes").and_then(Value::as_array_mut) {
        for node in nodes {
            if let Some(node) = node.as_object_mut() {
                if let Some(input_names) = project_input_names(node.get("input_exprs"))? {
                    node.insert("input_names".to_string(), input_names);
                }
                node.remove("input_exprs");
            }
        }
    }
    Ok(graph)
}

pub(super) fn browser_workflow_graph(graph: Value) -> Result<Value, ProjectionError> {
    browser_graph_with_input_names(graph, browser_workflow_input_names)
}

fn browser_runtime_attempt_graph(graph: Value) -> Result<Value, ProjectionError> {
    browser_graph_with_input_names(graph, browser_execution_input_names)
}

pub(super) fn browser_execution_plan_payload(
    plan: ExecutableWorkflow,
) -> Result<Value, ProjectionError> {
    let execution = plan
        .execution
        .iter()
        .map(|(id, node)| browser_execution_node_value(node).map(|node| (id.clone(), node)))
        .collect::<Result<serde_json::Map<_, _>, _>>()?;
    let input_values =
        crate::runs::io::browser_root_input_values(&Value::Object(plan.input_values))
            .map_err(ProjectionError::conflict)?;
    let policies = crate::run_api::encode_workflow_launch_policy(
        serde_json::to_value(&plan.execution_policies)
            .map_err(|error| ProjectionError::conflict(error.to_string()))?
            .as_object()
            .expect("native execution policies are an object"),
    )
    .map_err(|error| ProjectionError::conflict(error.to_string()))?;
    Ok(
        json!({"root_code_ref": plan.root_code_ref, "input_values": input_values, "execution_policies": athena_proto::json::ProtoJson(policies), "execution": execution}),
    )
}

fn effective_policies_yaml(plan: &ExecutableWorkflow) -> Result<String, ProjectionError> {
    let policies = plan
        .execution
        .iter()
        .map(|(node_id, node)| (node_id, &node.policy))
        .collect::<BTreeMap<_, _>>();
    let rules = &plan.execution_policies;
    crate::json_yaml::json_value_to_yaml(
        &json!({"defaults": rules.defaults, "overrides": rules.overrides, "nodes": policies}),
    )
    .map_err(|error| ProjectionError::conflict(error.to_string()))
}

#[cfg(test)]
pub(super) fn runtime_child_counts(attempts: &[AttemptProjectionRow]) -> BTreeMap<Uuid, usize> {
    let parents: BTreeMap<_, _> = attempts
        .iter()
        .map(|attempt| (attempt.execution_attempt_id, attempt.node_id.as_str()))
        .collect();
    let mut nodes = BTreeMap::<Uuid, std::collections::BTreeSet<&str>>::new();
    for attempt in attempts {
        if let Some(parent) = attempt.parent_attempt_id {
            let node_id = attempt.node_id.trim();
            if !node_id.is_empty()
                && parents
                    .get(&parent)
                    .is_some_and(|node_id| Some(*node_id) == attempt.parent_node_id.as_deref())
            {
                nodes.entry(parent).or_default().insert(node_id);
            }
        }
    }
    nodes
        .into_iter()
        .map(|(id, nodes)| (id, nodes.len()))
        .collect()
}

pub(super) fn runtime_child_projection(
    parent: &AttemptProjectionRow,
    child_attempts: &BTreeMap<String, &AttemptProjectionRow>,
    child_counts: &BTreeMap<Uuid, usize>,
) -> Result<BrowserRunRuntimeChildProjectionResponse, ProjectionError> {
    let parent_kind = parent
        .materialized_node
        .as_ref()
        .and_then(ExecutableNode::expander);
    let scope_inputs = runtime_attempt_graph_scope_inputs(parent_kind);
    let mut graph_nodes = Vec::with_capacity(child_attempts.len());
    let mut children = Vec::with_capacity(child_attempts.len());

    for (node_id, attempt) in child_attempts {
        let materialized_node = runtime_child_materialized_node(attempt)?;
        let role = if materialized_node.leaf().is_some() {
            "leaf"
        } else {
            "expander"
        };
        let label = materialized_node
            .label
            .clone()
            .unwrap_or_else(|| node_id.clone());
        let child_count = child_counts
            .get(&attempt.execution_attempt_id)
            .copied()
            .or_else(|| (role == "expander").then_some(0));
        graph_nodes.push(RuntimeAttemptGraphNode {
            id: node_id.clone(),
            executable: materialized_node.clone(),
            child_count,
        });
        children.push(BrowserRunRuntimeChildNodeResponse {
            attempt_id: attempt.execution_attempt_id.to_string(),
            recovery: project_attempt_recovery(
                attempt.system_retry_count,
                attempt.block_retry_count,
                attempt.placement_failures.as_ref(),
            )
            .map_err(|error| ProjectionError::conflict(error.to_string()))?,
            node_id: node_id.to_string(),
            role: role.to_string(),
            status: attempt_status_wire(attempt.status).to_string(),
            label,
            execution_node: browser_execution_node(attempt)?.ok_or_else(|| {
                ProjectionError::conflict(format!(
                    "runtime child attempt {} is missing an execution node",
                    attempt.execution_attempt_id
                ))
            })?,
        });
    }
    Ok(BrowserRunRuntimeChildProjectionResponse {
        graph: browser_runtime_attempt_graph(runtime_attempt_graph_projection(
            &scope_inputs,
            &graph_nodes,
        ))?,
        children,
    })
}

fn browser_run_runtime_child_projections(
    attempts: &[AttemptProjectionRow],
) -> Result<BTreeMap<String, BrowserRunRuntimeChildProjectionResponse>, ProjectionError> {
    let (selected_by_node, children_by_parent) = selected_runtime_attempt_tree(attempts);
    let child_counts = children_by_parent
        .iter()
        .map(|(node_id, children)| {
            (
                selected_by_node[node_id].execution_attempt_id,
                children.len(),
            )
        })
        .collect();
    children_by_parent
        .iter()
        .map(|(node_id, children)| {
            let parent = selected_by_node[node_id];
            Ok((
                node_id.clone(),
                runtime_child_projection(parent, children, &child_counts)?,
            ))
        })
        .collect()
}

pub fn browser_run_inspect_base_response(
    projection: RunBrowserProjectionRow,
    source_branch_seed_name: Option<String>,
) -> Result<BrowserRunInspectBaseResponse, ProjectionError> {
    let runtime_child_projections = browser_run_runtime_child_projections(&projection.attempts)?;
    let execution_attempts = browser_run_node_states_response(&projection)?;
    let detail = browser_run_detail_base_response(
        athena_core_control_service::store::RunDetailBaseRead::from_plan(
            projection.overview,
            projection.plan.compiled_plan.as_ref(),
        ),
    );
    let execution_plan_id = projection.plan.execution_plan_id.map(|id| id.to_string());
    let effective_policies_yaml = projection
        .plan
        .compiled_plan
        .as_ref()
        .map(effective_policies_yaml)
        .transpose()?;
    let execution_plan_payload = projection
        .plan
        .compiled_plan
        .map(browser_execution_plan_payload)
        .transpose()?;
    Ok(BrowserRunInspectBaseResponse {
        detail,
        execution_plan_id,
        execution_plan_payload,
        effective_policies_yaml,
        source_branch_seed_name,
        runtime_child_projections,
        execution_attempts,
    })
}

pub fn browser_run_control_state_response(
    projection: athena_core_control_service::store::RunControlStateRead,
) -> BrowserRunControlStateResponse {
    let lifecycle = run_lifecycle_response(
        projection.run_id,
        projection.status,
        projection.has_held_nodes,
        projection.has_pause_gate,
        &projection.latest_attempt_statuses,
    );
    BrowserRunControlStateResponse {
        run_id: projection.run_id.to_string(),
        status: run_status_wire(projection.status).to_string(),
        is_terminal: lifecycle.is_terminal,
        held_nodes: held_reviews(projection.held_nodes),
        pause_gate: empty_json_as_none(projection.pause_gate),
        pause_review_id: projection.pause_review_id,
        pause_input_schema_json: projection
            .pause_input_schema
            .map(|schema| schema.to_string()),
        lifecycle,
        started_at: projection.started_at,
        completed_at: projection.completed_at,
        failure: projection.failure,
    }
}

/// Successful session mutations acknowledge the observed run and its source.
pub(crate) fn session_run_receipt(
    projection: athena_core_control_service::store::RunReceiptRow,
) -> Value {
    serde_json::json!({
        "run_id": projection.run_id,
        "run_number": projection.run_number,
        "status": run_status_wire(projection.status),
        "launch_source": projection.launch_source,
    })
}

pub(crate) fn browser_run_attempts_response(
    projection: athena_core_control_service::store::RunAttemptsProjectionRow,
) -> Vec<BrowserRunNodeProjectionResponse> {
    projection
        .attempts
        .iter()
        .map(|attempt| browser_run_node_projection_response(attempt, &projection.outputs))
        .collect()
}

fn browser_deleted_outputs_for_attempt(
    attempt_id: Uuid,
    outputs: &[ExecutionOutputProjectionRow],
) -> BTreeMap<String, BrowserDeletedExecutionOutputResponse> {
    let mut deleted_outputs = BTreeMap::new();
    for output in outputs {
        if output.owner != ExecutionOutputOwner::Attempt(attempt_id) {
            continue;
        }
        let Some(deleted_at) = output.deleted_at else {
            continue;
        };
        deleted_outputs.insert(
            output.output_name.clone(),
            BrowserDeletedExecutionOutputResponse {
                id: output.execution_output_id.to_string(),
                output_name: output.output_name.clone(),
                delivery_kind: match &output.value {
                    athena_core_control::logical_value::LogicalValue::ArtifactRef(_) => {
                        "artifact_ref"
                    }
                    athena_core_control::logical_value::LogicalValue::List(_)
                    | athena_core_control::logical_value::LogicalValue::Object(_) => "structured",
                    _ => "data",
                }
                .to_owned(),
                name: output.name.clone(),
                size_bytes: match &output.value {
                    athena_core_control::logical_value::LogicalValue::BlobRef(blob) => {
                        i64::try_from(blob.size_bytes).ok()
                    }
                    athena_core_control::logical_value::LogicalValue::InlineBytes(bytes) => {
                        i64::try_from(bytes.data.len()).ok()
                    }
                    athena_core_control::logical_value::LogicalValue::Encoded(encoded) => {
                        match &encoded.body {
                            athena_core_control::logical_value::EncodedValueBody::Blob(blob) => {
                                i64::try_from(blob.size_bytes).ok()
                            }
                            athena_core_control::logical_value::EncodedValueBody::InlineBytes(
                                bytes,
                            ) => i64::try_from(bytes.len()).ok(),
                        }
                    }
                    _ => None,
                },
                deleted_at,
                deleted_reason: output.deleted_reason.clone(),
            },
        );
    }
    deleted_outputs
}

fn browser_run_node_projection_response(
    attempt: &athena_core_control_service::store::AttemptStepRow,
    outputs: &[ExecutionOutputProjectionRow],
) -> BrowserRunNodeProjectionResponse {
    let deleted_outputs =
        browser_deleted_outputs_for_attempt(attempt.execution_attempt_id, outputs);
    BrowserRunNodeProjectionResponse {
        id: attempt.execution_attempt_id.to_string(),
        node_id: attempt.node_id.clone(),
        parent_node_id: attempt.parent_node_id.clone(),
        attempt_number: attempt.attempt_number,
        recovery: attempt.recovery.clone(),
        status: attempt_status_wire(attempt.status).to_string(),
        started_at: attempt.started_at,
        completed_at: attempt.completed_at,
        error_message: attempt.error_message.clone(),
        created_at: attempt.created_at,
        resolution: attempt.resolution.clone(),
        source_run_id: attempt.source_run_id.map(|id| id.to_string()),
        deleted_outputs: if deleted_outputs.is_empty() {
            None
        } else {
            Some(deleted_outputs)
        },
    }
}

fn parse_uuid(value: &str, field: &'static str) -> Result<Uuid, ProjectionError> {
    Uuid::parse_str(value)
        .map_err(|_| ProjectionError::bad_request(format!("{field} must be a UUID")))
}

fn clean_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn parse_browser_i64_with_default(
    value: Option<Value>,
    field: &'static str,
    default: i64,
) -> Result<i64, ProjectionError> {
    match value {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Number(number)) => number
            .as_i64()
            .ok_or_else(|| ProjectionError::bad_request(format!("{field} must be an integer"))),
        Some(Value::String(value)) => value
            .trim()
            .parse::<i64>()
            .map_err(|_| ProjectionError::bad_request(format!("{field} must be an integer"))),
        Some(_) => Err(ProjectionError::bad_request(format!(
            "{field} must be an integer"
        ))),
    }
}

fn run_lifecycle_response(
    run_id: Uuid,
    status: RunStatus,
    has_held_nodes: bool,
    has_pause_gate: bool,
    attempt_statuses: &[athena_core_control::AttemptStatus],
) -> RunLifecycleResponse {
    let lifecycle = project_run_status(status, has_held_nodes, has_pause_gate, attempt_statuses);
    RunLifecycleResponse {
        run_id: run_id.to_string(),
        status: run_status_wire(status).to_string(),
        display_status: display_status_wire(lifecycle.lifecycle.display_status).to_string(),
        display_label: lifecycle.lifecycle.display_label,
        display_tone: display_tone_wire(lifecycle.lifecycle.display_tone).to_string(),
        capabilities: RunCapabilitiesResponse {
            can_start: lifecycle.lifecycle.capabilities.can_start,
            can_pause: lifecycle.lifecycle.capabilities.can_pause,
            can_resume: lifecycle.lifecycle.capabilities.can_resume,
            can_kill: lifecycle.lifecycle.capabilities.can_kill,
        },
        blocked_reason: lifecycle.lifecycle.blocked_reason,
        is_terminal: lifecycle.is_terminal,
    }
}

fn run_placement_summary_response(
    placement: RunPlacementSummaryRow,
) -> RunPlacementSummaryResponse {
    RunPlacementSummaryResponse {
        compute_pool_name: placement.compute_pool_name,
        compute_endpoint_name: placement.compute_endpoint_name,
        execution_backend: placement
            .execution_backend
            .map(|backend| backend.as_str().to_owned()),
        mixed: placement.mixed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::workflow_model::{
        executable::ExecutableNodeKind, executable_test_support as xt,
    };

    #[test]
    fn browser_run_route_admission_is_strictly_uuid_typed() {
        let admitted = browser_run_route_admission(serde_json::json!({
            "run_id": "11111111-2222-3333-4444-555555555555"
        }))
        .expect("run route admission");
        assert_eq!(admitted.run_id, "11111111-2222-3333-4444-555555555555");

        for payload in [
            serde_json::json!({"run_id": "not-a-uuid"}),
            serde_json::json!({}),
            serde_json::json!({"run_id": 7}),
        ] {
            browser_run_route_admission(payload).expect_err("invalid run route");
        }
    }

    #[test]
    fn run_list_principal_filter_is_uuid_typed() {
        let lab = "11111111-2222-3333-4444-555555555555";
        let user = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
        let admission =
            browser_run_list_admission(serde_json::json!({"lab_id":lab, "principal_user_id":user}))
                .unwrap();
        assert_eq!(
            admission.principal_user_id,
            Some(Uuid::parse_str(user).unwrap())
        );
        assert!(browser_run_list_admission(
            serde_json::json!({"lab_id":lab, "principal_user_id":"JJ"})
        )
        .is_err());
    }

    #[test]
    fn browser_run_list_admission_keeps_scope_and_pagination_invariants() {
        let admitted = browser_run_list_admission(serde_json::json!({
            "lab_id": "11111111-2222-3333-4444-555555555555",
            "scope": "session",
            "session_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            "status": "running",
            "limit": "25",
            "offset": 5
        }))
        .expect("run list admission");
        assert_eq!(admitted.scope, BrowserRunListScope::Session);
        assert_eq!(admitted.statuses, vec![RunStatus::Running]);
        assert_eq!(admitted.limit, 25);
        assert_eq!(admitted.offset, 5);

        for payload in [
            serde_json::json!({
                "lab_id": "11111111-2222-3333-4444-555555555555",
                "scope": "session"
            }),
            serde_json::json!({
                "lab_id": "11111111-2222-3333-4444-555555555555",
                "scope": "all",
                "session_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            }),
            serde_json::json!({
                "lab_id": "11111111-2222-3333-4444-555555555555",
                "limit": 101
            }),
            serde_json::json!({
                "lab_id": "11111111-2222-3333-4444-555555555555",
                "offset": -1
            }),
            serde_json::json!({
                "lab_id": "11111111-2222-3333-4444-555555555555",
                "status": "running,unknown"
            }),
        ] {
            browser_run_list_admission(payload).expect_err("invalid run list query");
        }
    }

    #[test]
    fn browser_workflow_graph_keeps_ordered_input_names_but_removes_private_expressions() {
        let graph = browser_workflow_graph(serde_json::json!({
            "nodes": [{
                "id": "train",
                "input_exprs": [{
                    "name": "dataset",
                    "value": {"type": "input_ref", "name": "dataset"}
                }, {
                    "name": "count",
                    "value": {
                        "type": "literal",
                        "value": {
                            "__data_ref__": true,
                            "storage_key": "must-not-leak",
                            "content_hash": "ab".repeat(32),
                            "size_bytes": 2,
                            "format": "json",
                        }
                    }
                }]
            }],
            "edges": [{"from_node": "__inputs__", "to_node": "train"}],
        }))
        .expect("browser graph");
        assert!(graph["nodes"][0].get("input_exprs").is_none());
        assert_eq!(
            graph["nodes"][0]["input_names"],
            serde_json::json!(["dataset", "count"])
        );
        assert_eq!(graph["edges"].as_array().map(Vec::len), Some(1));
        let encoded = graph.to_string();
        assert!(!encoded.contains("must-not-leak"));
        assert!(!encoded.contains("content_hash"));
    }

    #[test]
    fn browser_runtime_attempt_graph_projects_name_addressed_inputs() {
        let graph = browser_runtime_attempt_graph(serde_json::json!({
            "nodes": [{
                "id": "evaluate",
                "input_exprs": {
                    "candidate": {"type": "input_ref", "name": "candidate"},
                    "score": {"type": "input_ref", "name": "score"}
                }
            }],
            "edges": [],
        }))
        .expect("browser runtime attempt graph");
        assert!(graph["nodes"][0].get("input_exprs").is_none());
        assert_eq!(
            graph["nodes"][0]["input_names"],
            serde_json::json!(["candidate", "score"])
        );
    }

    #[test]
    fn browser_execution_provenance_distinguishes_null_leaf_from_expander() {
        let leaf = browser_execution_node_value(&xt::leaf("train")).unwrap();
        assert_eq!(leaf["role"], "leaf");
        assert_eq!(leaf.get("config_ref"), Some(&Value::Null));

        let expander = xt::expander(
            "nested",
            athena_core_control::workflow_model::executable::ExecutableExpander::Call {
                workflow_key: "workflows/nested.py:run".into(),
            },
        );
        let projected = browser_execution_node_value(&expander).unwrap();
        assert_eq!(projected["role"], "expander");
        assert!(!projected.as_object().unwrap().contains_key("config_ref"));
    }

    #[test]
    fn browser_runtime_leaf_keeps_config_ref_and_omits_private_inputs() {
        let materialized = {
            let mut node = xt::leaf("runtime-child");
            node.input_exprs = std::collections::BTreeMap::from([(
                "candidate".into(),
                athena_core_control::workflow_model::ValueExpression::InputReference(
                    "candidate".into(),
                ),
            )]);
            if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                leaf.config_ref = serde_json::from_value(serde_json::json!({
                                    "search_path": "configs",
                    "config_name": "score",
                    "overrides": ["profile=test"]
                }))
                .unwrap();
            }
            node
        };
        let projected =
            browser_execution_node_value(&materialized).expect("browser execution node");

        assert_eq!(
            projected["config_ref"],
            serde_json::to_value(&materialized.leaf().unwrap().config_ref).unwrap()
        );
        assert_eq!(projected["input_names"], serde_json::json!(["candidate"]));
        assert!(projected.get("input_exprs").is_none());
    }

    #[test]
    fn inspect_plan_projects_root_values_and_omits_executor_inputs() {
        let plan = browser_execution_plan_payload({
            let mut plan = xt::workflow(std::collections::BTreeMap::from([("train".into(), {
                let mut node = {
                    let mut node = xt::leaf("train");
                    node.input_exprs = std::collections::BTreeMap::from([
                        (
                            "dataset".into(),
                            athena_core_control::workflow_model::ValueExpression::InputReference(
                                "dataset".into(),
                            ),
                        ),
                        (
                            "count".into(),
                            athena_core_control::workflow_model::ValueExpression::InputReference(
                                "count".into(),
                            ),
                        ),
                    ]);
                    if let ExecutableNodeKind::Leaf(leaf) = &mut node.kind {
                        leaf.config = serde_json::json!({
                            "model": {
                                "__artifact_ref__": true,
                                "artifact_id": Uuid::nil(),
                                "uri": "ordinary config value",
                            }
                        })
                        .as_object()
                        .unwrap()
                        .clone();
                        leaf.config_ref = serde_json::from_value(serde_json::json!({
                                                    "search_path": "configs",
                            "config_name": "train",
                            "overrides": []
                        }))
                        .unwrap();
                        leaf.output_names =
                            serde_json::from_value(serde_json::json!(["model", "report"])).unwrap();
                    }
                    node
                };
                node.plan_node_id = "train".into();
                node
            })]));
            plan.input_values = serde_json::json!({
                "count": athena_core_control::logical_value::LogicalValue::Integer("26".into()),
                "checkpoint": athena_core_control::logical_value::LogicalValue::BlobRef(
                    athena_core_control::logical_value::BlobRef {
                        blob_id: format!("sha256:{}", "cd".repeat(32)),
                        content_digest: "cd".repeat(32), size_bytes: 4096,
                        codec: Some("pickle".into()), media_type: None,
                    }
                ),
            })
            .as_object()
            .unwrap()
            .clone();
            plan.launch_snapshot = serde_json::json!({"private": "must-not-leak"})
                .as_object()
                .unwrap()
                .clone();
            plan.workflow_graph = Some(serde_json::json!({"nodes": []}));
            plan
        })
        .expect("browser plan");
        assert_eq!(plan["input_values"]["count"]["kind"], "json");
        assert_eq!(
            plan["input_values"]["count"]["value"],
            serde_json::json!({"kind": "integer", "decimal": "26"})
        );
        assert_eq!(plan["input_values"]["checkpoint"]["kind"], "data");
        assert_eq!(
            plan["execution"]["train"]["config"]["model"],
            serde_json::json!({"__artifact_ref__":true, "artifact_id":Uuid::nil(), "uri":"ordinary config value"})
        );
        assert!(plan["execution"]["train"].get("input_exprs").is_none());
        assert_eq!(
            plan["execution"]["train"]["input_names"],
            serde_json::json!(["count", "dataset"])
        );
        assert_eq!(
            plan["execution"]["train"]["output_names"],
            serde_json::json!(["model", "report"])
        );
        assert_eq!(
            plan["execution"]["train"]["config_ref"],
            serde_json::json!({
                                "search_path": "configs",
                "config_name": "train",
                "overrides": []
            })
        );
        for private in [
            "workflow_spec",
            "workflow_graph",
            "launch_snapshot",
            "__data_ref__",
            "storage_key",
            "content_hash",
            "must-not-leak",
        ] {
            assert!(!plan.to_string().contains(private), "leaked {private}");
        }
    }

    #[test]
    fn effective_policies_use_the_compiled_node_policies() {
        let mut train = xt::leaf("train");
        train.policy = xt::policy(json!({
            "placement": {"system_retry_limit": 0}
        }));
        let mut compiled = xt::workflow(BTreeMap::from([
            ("train".to_string(), train),
            ("eval".to_string(), xt::leaf("eval")),
        ]));
        compiled.execution_policies = athena_core_control::launch_policy::ExecutionPolicies::compile(Some(&json!({
            "overrides": [{"block":{"repo_url":"example.test/repo", "block_key":"future.py:evaluate"}, "pool_ref":{"scope":"lab", "name":"evaluation"}}]
        }))).unwrap();
        let yaml = effective_policies_yaml(&compiled).expect("effective policies");
        let wire = browser_execution_plan_payload(compiled).expect("browser plan");
        let policies: athena_proto::execution::v1::WorkflowLaunchPolicy =
            athena_proto::json::from_value(wire["execution_policies"].clone()).unwrap();
        assert_eq!(policies.overrides.len(), 1);
        let policy: athena_proto::execution::v1::NodeLaunchPolicy =
            athena_proto::json::from_value(wire["execution"]["train"]["policy"].clone()).unwrap();
        assert_eq!(policy.placement.unwrap().system_retry_limit, Some(0));
        let projected: Value = serde_yaml::from_str(&yaml).expect("policy YAML");

        assert_eq!(projected["defaults"]["placement"]["system_retry_limit"], 2);
        assert_eq!(
            projected["overrides"][0]["block"]["block_key"],
            "future.py:evaluate"
        );
        assert_eq!(projected["overrides"][0]["pool_ref"]["name"], "evaluation");
        assert!(projected["overrides"][0].get("placement").is_none());
        assert_eq!(
            projected["nodes"].as_object().unwrap().len(),
            2,
            "future block rules are visible without inventing child executions"
        );
        assert_eq!(
            projected["nodes"]["train"]["placement"]["system_retry_limit"],
            0
        );
        assert_eq!(
            projected["nodes"]["eval"]["placement"]["system_retry_limit"],
            2
        );
        assert_eq!(
            projected["nodes"]["train"]["placement"]["queue_timeout_s"],
            86400
        );
    }
}
