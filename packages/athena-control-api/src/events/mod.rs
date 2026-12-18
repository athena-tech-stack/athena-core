mod admission;
mod cursor;
mod errors;
mod metric_cursor;
pub(crate) mod metrics;
mod payloads;
pub(crate) mod query;
mod responses;
mod types;

#[cfg(test)]
mod tests;

use crate::ApplicationError;

use athena_core_control_service::store::PgCoreControlStore;
use axum::{extract::State, http::HeaderMap, Json, Router};
use serde_json::Value;
use uuid::Uuid;

use crate::auth::AuthConfig;

pub(crate) use self::types::EventRouteState;

use self::{
    admission::{authenticate, verify_runs_access, verify_runs_access_for_principal},
    errors::{bad_request_error, conflict_error, gone_error, store_error},
    payloads::{clean_optional_string, parse_uuid},
    query::{query_run_events, RunEventQuery, RunEventQueryDirection, RunEventQueryError},
    responses::{event_projection_response, latest_progress_response},
    types::{LatestProgressQuery, LatestProgressResponse, SessionEventQueryResponse},
};

pub const MODULE_OWNER: &str = "durable event sequencing and API event query surfaces";

fn session_query_direction(input: &Value) -> Result<RunEventQueryDirection, ApplicationError> {
    match input.get("direction").and_then(Value::as_str) {
        Some("forward") => Ok(RunEventQueryDirection::Forward),
        None | Some("backward") => Ok(RunEventQueryDirection::Backward),
        Some(_) => Err(bad_request_error("direction must be forward or backward")),
    }
}

/// Public metric-series and progress projections. Canonical durable
/// event history is served by `athena.run.v1.RunEventService` and the metric
/// point adapter reuses that exact snapshot cursor.
pub fn public_api_routes(store: PgCoreControlStore, auth: AuthConfig) -> aide::axum::ApiRouter {
    let state = EventRouteState { store, auth };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/metrics/series",
            aide::axum::routing::post_with(list_metric_series, |op| {
                op.id("list_metric_series")
                    .tag("Events")
                    .summary("List metric series across runs")
                    .description("Discover available scalar metric series across one or more runs.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/metrics/points",
            aide::axum::routing::post_with(read_metric_points, |op| {
                op.id("read_metric_points")
                    .tag("Events")
                    .summary("Read metric data points")
                    .description("Read paginated scalar metric points for a selected run/node/metric series.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/events/progress/latest",
            aide::axum::routing::get_with(latest_progress, |op| {
                op.id("get_latest_run_progress")
                    .tag("Events")
                    .summary("Get latest progress events for a run")
                    .description("Retrieve the latest per-node progress snapshot for a run.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(state)
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig) -> Router {
    public_api_routes(store, auth).into()
}

fn event_query_error(error: RunEventQueryError) -> ApplicationError {
    match error {
        RunEventQueryError::InvalidCursor => bad_request_error("invalid event cursor"),
        RunEventQueryError::CursorScopeMismatch => {
            conflict_error("event cursor does not match the requested scope")
        }
        RunEventQueryError::InvalidCursorState => {
            conflict_error("event cursor state is no longer valid")
        }
        RunEventQueryError::RetentionGap => {
            gone_error("event cursor is older than the retained run history")
        }
        RunEventQueryError::Store(error) => store_error(error),
    }
}

async fn list_metric_series(
    State(state): State<EventRouteState>,
    headers: HeaderMap,
    aide::UseApi(crate::ApiJson(raw), _): aide::UseApi<
        crate::ApiJson<Value>,
        Json<metrics::ListMetricSeriesRequest>,
    >,
) -> Result<crate::openapi::OpenApiJson<metrics::MetricSeriesListResult>, ApplicationError> {
    let request: metrics::ListMetricSeriesRequest =
        serde_json::from_value(raw).map_err(|error| bad_request_error(error.to_string()))?;
    let principal = authenticate(&state, &headers).await?;
    metrics::list_metric_series_for_principal(
        &state.store,
        &state.auth.secret_key,
        &principal,
        request,
    )
    .await
    .map(crate::openapi::OpenApiJson)
}

async fn read_metric_points(
    State(state): State<EventRouteState>,
    headers: HeaderMap,
    aide::UseApi(crate::ApiJson(raw), _): aide::UseApi<
        crate::ApiJson<Value>,
        Json<metrics::ReadMetricPointsRequest>,
    >,
) -> Result<crate::openapi::OpenApiJson<metrics::MetricPointPage>, ApplicationError> {
    let request: metrics::ReadMetricPointsRequest =
        serde_json::from_value(raw).map_err(|error| bad_request_error(error.to_string()))?;
    let principal = authenticate(&state, &headers).await?;
    metrics::read_metric_points_for_principal(
        &state.store,
        &state.auth.secret_key,
        &principal,
        request,
    )
    .await
    .map(crate::openapi::OpenApiJson)
}

async fn latest_progress(
    State(state): State<EventRouteState>,
    headers: HeaderMap,
    crate::ApiQuery(query): crate::ApiQuery<LatestProgressQuery>,
) -> Result<crate::openapi::OpenApiJson<LatestProgressResponse>, ApplicationError> {
    let run_id = parse_uuid(&query.run_id, "run_id")?;
    let principal = authenticate(&state, &headers).await?;
    verify_runs_access_for_principal(
        &state.store,
        &[run_id],
        &principal,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    let progress = state
        .store
        .latest_progress(run_id)
        .await
        .map_err(store_error)?;
    Ok(crate::openapi::OpenApiJson(LatestProgressResponse {
        progress: progress
            .into_iter()
            .map(|progress| (progress.node_id.clone(), latest_progress_response(progress)))
            .collect(),
    }))
}

pub(crate) async fn execute_session_event_tool_for_user(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    user_id: Uuid,
    operation: &str,
    input: &Value,
    run_ids: Vec<Uuid>,
) -> Result<Value, ApplicationError> {
    match operation {
        "events" => {
            verify_runs_access(
                store,
                &run_ids,
                user_id,
                athena_core_control::LabAction::ViewRuns,
            )
            .await?;
            let event_type = clean_optional_string(
                input
                    .get("event_type")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            );
            let event_name = input
                .get("event_name")
                .and_then(Value::as_str)
                .map(str::to_string);
            let event_name = if event_type.as_deref() == Some("metric") {
                event_name
            } else {
                clean_optional_string(event_name)
            };
            let node_id = clean_optional_string(
                input
                    .get("node_id")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            );
            let limit = input.get("limit").and_then(Value::as_i64).unwrap_or(1_000);
            let direction = session_query_direction(input)?;
            let page = query_run_events(
                store,
                cursor_secret,
                RunEventQuery {
                    run_ids: run_ids.clone(),
                    event_types: event_type.into_iter().collect(),
                    event_name,
                    node_id,
                    node_id_exact: false,
                    metric_steps: Default::default(),
                    direction,
                    limit: usize::try_from(limit.max(0)).unwrap_or(usize::MAX),
                    cursor: input
                        .get("cursor")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                },
            )
            .await
            .map_err(event_query_error)?;
            serde_json::to_value(SessionEventQueryResponse {
                events: page
                    .events
                    .into_iter()
                    .map(event_projection_response)
                    .collect(),
                total: None,
                has_more: page.has_more,
                next_cursor: page.next_cursor,
                run_ids: run_ids.iter().map(Uuid::to_string).collect(),
            })
            .map_err(|error| bad_request_error(error.to_string()))
        }
        "list_series" => {
            let metric_names = input
                .get("metric_names")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect();
            let response = metrics::list_metric_series_for_user(
                store,
                cursor_secret,
                user_id,
                metrics::ListMetricSeriesRequest {
                    target: None,
                    run_ids: run_ids.iter().map(Uuid::to_string).collect(),
                    metric_names: Some(metric_names),
                    node_id: input
                        .get("node_id")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    limit: input
                        .get("limit")
                        .and_then(Value::as_u64)
                        .and_then(|value| usize::try_from(value).ok()),
                    cursor: input
                        .get("cursor")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                },
            )
            .await?;
            serde_json::to_value(response).map_err(|error| bad_request_error(error.to_string()))
        }
        "read_points" => {
            let [run_id] = run_ids.as_slice() else {
                return Err(bad_request_error(
                    "read_points requires exactly one metric series run",
                ));
            };
            let series = input
                .get("series")
                .and_then(Value::as_object)
                .ok_or_else(|| bad_request_error("series is required"))?;
            let series_run_id = series
                .get("run_id")
                .and_then(Value::as_str)
                .ok_or_else(|| bad_request_error("series.run_id is required"))?;
            let parsed_series_run_id = Uuid::parse_str(series_run_id.trim())
                .map_err(|_| bad_request_error("series.run_id must be a UUID"))?;
            if parsed_series_run_id != *run_id {
                return Err(bad_request_error(
                    "series.run_id does not match the resolved run scope",
                ));
            }
            let name = series
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let node_id = series
                .get("node_id")
                .and_then(Value::as_str)
                .map(str::to_string);
            let mode = match input.get("mode").and_then(Value::as_str) {
                Some("sampled") => metrics::MetricPointReadMode::Sampled {
                    max_points: input
                        .get("max_points")
                        .and_then(Value::as_u64)
                        .and_then(|value| usize::try_from(value).ok()),
                },
                Some("raw") => metrics::MetricPointReadMode::Raw {
                    step: input
                        .get("step")
                        .map(|value| serde_json::from_value(value.clone()))
                        .transpose()
                        .map_err(|_| bad_request_error("step must be a number"))?,
                    limit: input
                        .get("limit")
                        .and_then(Value::as_u64)
                        .and_then(|value| usize::try_from(value).ok()),
                    cursor: input
                        .get("cursor")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    direction: session_query_direction(input)?,
                },
                _ => return Err(bad_request_error("mode must be sampled or raw")),
            };
            let response = metrics::read_metric_points_for_user(
                store,
                cursor_secret,
                user_id,
                metrics::ReadMetricPointsRequest {
                    series: metrics::MetricSeriesRequestKey {
                        run_id: series_run_id.to_string(),
                        node_id,
                        name,
                    },
                    mode,
                },
            )
            .await?;
            serde_json::to_value(response).map_err(|error| bad_request_error(error.to_string()))
        }
        _ => Err(bad_request_error(format!(
            "unsupported observe operation: {operation}"
        ))),
    }
}
