use crate::ApplicationError;

use std::collections::BTreeMap;

use athena_core_control_service::store::{
    EventCountFilter, EventProjectionRow, MetricPointProjectionRow, MetricSeriesKey,
    MetricSeriesListFilter, MetricSeriesProjectionRow, MetricStepRange, PgCoreControlStore,
};
use serde::Deserialize;
use serde_json::{Number, Value};
use uuid::Uuid;

use athena_core_control::run_events::{
    validate_metric_name, MetricEventPayload, ValidatedRunEventPayload,
};
use athena_json_contracts::inspector::{
    MetricPoint, MetricSeriesKey as ResponseSeriesKey, MetricSeriesSummary, RequiredNullable,
};
pub(crate) use athena_json_contracts::inspector::{MetricPointPage, MetricSeriesListResult};

use super::{
    admission::verify_runs_access_for_principal,
    errors::{bad_request_error, conflict_error, store_error},
    metric_cursor::{
        decode_metric_series_cursor, encode_metric_series_cursor, metric_series_scope_digest,
        MetricCursorError,
    },
    payloads::{clean_optional_string, parse_uuid_list},
    query::{query_run_events, RunEventQuery, RunEventQueryDirection},
};

pub(crate) const MAX_METRIC_SERIES_RUN_IDS: usize = 1_000;
const DEFAULT_SERIES_LIMIT: usize = 100;
const MAX_SERIES_LIMIT: usize = 1_000;
const DEFAULT_POINT_LIMIT: usize = 1_000;
const MAX_POINT_LIMIT: usize = 1_000;

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListMetricSeriesRequest {
    #[serde(default, deserialize_with = "crate::run_api::deserialize_node_target")]
    pub(crate) target: Option<athena_core_control::node_target::NodeTarget>,
    #[serde(default)]
    pub(crate) run_ids: Vec<String>,
    pub(crate) metric_names: Option<Vec<String>>,
    pub(crate) node_id: Option<String>,
    pub(crate) limit: Option<usize>,
    pub(crate) cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct MetricSeriesRequestKey {
    pub(crate) run_id: String,
    pub(crate) node_id: Option<String>,
    pub(crate) name: String,
}

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum MetricPointReadMode {
    Sampled {
        max_points: Option<usize>,
    },
    Raw {
        // Number preserves decimals through Serde's internally tagged enum buffer.
        #[schemars(with = "Option<f64>")]
        step: Option<Number>,
        limit: Option<usize>,
        cursor: Option<String>,
        #[serde(default)]
        direction: RunEventQueryDirection,
    },
}

#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReadMetricPointsRequest {
    pub(crate) series: MetricSeriesRequestKey,
    pub(crate) mode: MetricPointReadMode,
}

pub(crate) async fn list_metric_series_for_user(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    user_id: Uuid,
    request: ListMetricSeriesRequest,
) -> Result<MetricSeriesListResult, ApplicationError> {
    let principal =
        crate::auth::AuthenticatedPrincipal::HumanUser(crate::auth::AuthenticatedUser { user_id });
    list_metric_series_for_principal(store, cursor_secret, &principal, request).await
}

pub(crate) async fn list_metric_series_for_principal(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    principal: &crate::auth::AuthenticatedPrincipal,
    request: ListMetricSeriesRequest,
) -> Result<MetricSeriesListResult, ApplicationError> {
    if request.run_ids.len() > MAX_METRIC_SERIES_RUN_IDS {
        return Err(bad_request_error(format!(
            "run_ids must contain at most {MAX_METRIC_SERIES_RUN_IDS} runs"
        )));
    }
    let run_ids = parse_uuid_list(&request.run_ids, "run_id")?;
    if run_ids.is_empty() {
        return Err(bad_request_error("run_ids must contain at least one run"));
    }
    let mut run_ids = run_ids;
    run_ids.sort();
    run_ids.dedup();
    verify_runs_access_for_principal(
        store,
        &run_ids,
        principal,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    if request.node_id.is_some() && request.target.is_some() {
        return Err(bad_request_error("use either node_id or target"));
    }
    let node_targets = match request.target.as_ref() {
        Some(target) => Some(
            store
                .resolve_node_target(&run_ids, target)
                .await
                .map_err(store_error)?,
        ),
        None => None,
    };
    let mut metric_names = request.metric_names.unwrap_or_default();
    for name in &metric_names {
        validate_metric_name(name).map_err(bad_request_error)?;
    }
    metric_names.sort();
    metric_names.dedup();
    let node_id = clean_optional_string(request.node_id);
    let limit = bounded_limit(
        request.limit,
        DEFAULT_SERIES_LIMIT,
        MAX_SERIES_LIMIT,
        "limit",
    )?;
    let scope = metric_series_scope_digest(
        &run_ids,
        &metric_names,
        node_id.as_deref(),
        request.target.as_ref(),
    );
    let after = match request.cursor {
        Some(cursor) => Some(
            decode_metric_series_cursor(&cursor, cursor_secret, &scope).map_err(
                |error| match error {
                    MetricCursorError::Invalid => bad_request_error("invalid metric series cursor"),
                    MetricCursorError::ScopeMismatch => {
                        conflict_error("metric series cursor does not match the requested scope")
                    }
                },
            )?,
        ),
        None => None,
    };
    let query_limit = limit
        .checked_add(1)
        .ok_or_else(|| bad_request_error("limit is too large"))?;
    let mut rows = store
        .list_metric_series(MetricSeriesListFilter {
            node_targets,
            run_ids,
            metric_names,
            node_id,
            after,
            limit: i64::try_from(query_limit)
                .map_err(|_| bad_request_error("limit is too large"))?,
        })
        .await
        .map_err(store_error)?;
    let has_more = rows.len() > limit;
    if has_more {
        rows.truncate(limit);
    }
    let next_cursor = has_more
        .then(|| rows.last())
        .flatten()
        .map(|row| encode_metric_series_cursor(cursor_secret, &scope, &row.key));
    Ok(MetricSeriesListResult {
        series: rows
            .into_iter()
            .map(series_summary_response)
            .collect::<Result<_, _>>()?,
        next_cursor: RequiredNullable(next_cursor),
    })
}

pub(crate) async fn read_metric_points_for_user(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    user_id: Uuid,
    request: ReadMetricPointsRequest,
) -> Result<MetricPointPage, ApplicationError> {
    let principal =
        crate::auth::AuthenticatedPrincipal::HumanUser(crate::auth::AuthenticatedUser { user_id });
    read_metric_points_for_principal(store, cursor_secret, &principal, request).await
}

pub(crate) async fn read_metric_points_for_principal(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    principal: &crate::auth::AuthenticatedPrincipal,
    request: ReadMetricPointsRequest,
) -> Result<MetricPointPage, ApplicationError> {
    let run_id = Uuid::parse_str(request.series.run_id.trim())
        .map_err(|_| bad_request_error("series.run_id must be a UUID"))?;
    verify_runs_access_for_principal(
        store,
        &[run_id],
        principal,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    validate_metric_name(&request.series.name).map_err(bad_request_error)?;
    let series = MetricSeriesKey {
        run_id,
        node_id: clean_optional_string(request.series.node_id),
        name: request.series.name,
    };
    match request.mode {
        MetricPointReadMode::Sampled { max_points } => {
            read_sampled_points(store, series, max_points).await
        }
        MetricPointReadMode::Raw {
            step,
            limit,
            cursor,
            direction,
        } => read_raw_points(store, cursor_secret, series, step, limit, cursor, direction).await,
    }
}

async fn read_sampled_points(
    store: &PgCoreControlStore,
    series: MetricSeriesKey,
    max_points: Option<usize>,
) -> Result<MetricPointPage, ApplicationError> {
    let max_points = bounded_limit(
        max_points,
        DEFAULT_POINT_LIMIT,
        MAX_POINT_LIMIT,
        "max_points",
    )?;
    if max_points < 2 {
        return Err(bad_request_error("max_points must be at least 2"));
    }
    let high_waters = store
        .get_run_event_high_waters(&[series.run_id])
        .await
        .map_err(store_error)?;
    let snapshot_upper = high_waters
        .first()
        .map(|high_water| high_water.available_sequence)
        .ok_or_else(|| bad_request_error("run has no event journal"))?;
    let sampled = store
        .sample_metric_points(
            series.clone(),
            snapshot_upper,
            i64::try_from(max_points).map_err(|_| bad_request_error("max_points is too large"))?,
        )
        .await
        .map_err(store_error)?;
    Ok(MetricPointPage {
        series: series_key_response(series),
        points: sampled
            .points
            .into_iter()
            .map(point_response)
            .collect::<Result<_, _>>()?,
        snapshot_upper_sequence: snapshot_upper.to_string(),
        source_point_count: nonnegative_count(sampled.source_point_count),
        sampled: true,
        has_more: false,
        next_cursor: RequiredNullable(None),
    })
}

async fn read_raw_points(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    series: MetricSeriesKey,
    step: Option<Number>,
    limit: Option<usize>,
    cursor: Option<String>,
    direction: RunEventQueryDirection,
) -> Result<MetricPointPage, ApplicationError> {
    let step = match step {
        Some(step) => Some(
            step.as_f64()
                .filter(|step| step.is_finite())
                .ok_or_else(|| bad_request_error("step must be a finite number"))?,
        ),
        None => None,
    };
    let limit = bounded_limit(limit, DEFAULT_POINT_LIMIT, MAX_POINT_LIMIT, "limit")?;
    let page = query_run_events(
        store,
        cursor_secret,
        RunEventQuery {
            run_ids: vec![series.run_id],
            event_types: vec!["metric".to_string()],
            event_name: Some(series.name.clone()),
            node_id: series.node_id.clone(),
            node_id_exact: true,
            metric_steps: MetricStepRange {
                min: step,
                max: step,
            },
            direction,
            limit,
            cursor,
        },
    )
    .await
    .map_err(super::event_query_error)?;
    let snapshot_upper = page
        .snapshot_uppers
        .get(&series.run_id)
        .copied()
        .ok_or_else(|| bad_request_error("metric snapshot is missing its run boundary"))?;
    let source_point_count = store
        .count_events(EventCountFilter {
            run_ids: vec![series.run_id],
            event_types: vec!["metric".to_string()],
            event_name: Some(series.name.clone()),
            node_id: series.node_id.clone(),
            node_id_exact: true,
            metric_step: step,
            snapshot_upper: BTreeMap::from([(series.run_id, snapshot_upper)]),
        })
        .await
        .map_err(store_error)?;
    Ok(MetricPointPage {
        series: series_key_response(series),
        points: page
            .events
            .into_iter()
            .map(event_point_response)
            .collect::<Result<_, _>>()?,
        snapshot_upper_sequence: snapshot_upper.to_string(),
        source_point_count: nonnegative_count(source_point_count),
        sampled: false,
        has_more: page.has_more,
        next_cursor: RequiredNullable(page.next_cursor),
    })
}

fn bounded_limit(
    value: Option<usize>,
    default: usize,
    maximum: usize,
    field: &'static str,
) -> Result<usize, ApplicationError> {
    let value = value.unwrap_or(default);
    if value == 0 {
        return Err(bad_request_error(format!("{field} must be at least 1")));
    }
    if value > maximum {
        return Err(bad_request_error(format!(
            "{field} must be at most {maximum}"
        )));
    }
    Ok(value)
}

fn nonnegative_count(value: i64) -> u64 {
    u64::try_from(value.max(0)).unwrap_or(u64::MAX)
}

fn series_key_response(key: MetricSeriesKey) -> ResponseSeriesKey {
    ResponseSeriesKey {
        run_id: key.run_id.to_string(),
        node_id: RequiredNullable(key.node_id),
        name: key.name,
    }
}

fn series_summary_response(
    row: MetricSeriesProjectionRow,
) -> Result<MetricSeriesSummary, ApplicationError> {
    Ok(MetricSeriesSummary {
        key: series_key_response(row.key),
        point_count: nonnegative_count(row.point_count),
        first: point_response(row.first)?,
        latest: point_response(row.latest)?,
    })
}

pub(crate) fn metric_payload(payload: &Value) -> Result<MetricEventPayload, ApplicationError> {
    match ValidatedRunEventPayload::parse("metric", payload)
        .map_err(ApplicationError::known_internal)?
    {
        ValidatedRunEventPayload::Metric(metric) => Ok(metric),
        _ => unreachable!("metric payload parser returns the metric variant"),
    }
}

fn point_response(point: MetricPointProjectionRow) -> Result<MetricPoint, ApplicationError> {
    let metric = metric_payload(&serde_json::json!({"value": point.value, "step": point.step}))?;
    Ok(MetricPoint {
        event_id: point.event_id.to_string(),
        run_sequence: point.run_sequence.to_string(),
        execution_attempt_id: RequiredNullable(point.execution_attempt_id.map(|id| id.to_string())),
        value: metric.value,
        step: RequiredNullable(metric.step),
        created_at: point
            .created_at
            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
    })
}

fn event_point_response(event: EventProjectionRow) -> Result<MetricPoint, ApplicationError> {
    let metric = metric_payload(&event.payload)?;
    Ok(MetricPoint {
        event_id: event.id.to_string(),
        run_sequence: event.run_sequence.to_string(),
        execution_attempt_id: RequiredNullable(event.execution_attempt_id.map(|id| id.to_string())),
        value: metric.value,
        step: RequiredNullable(metric.step),
        created_at: event
            .created_at
            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use sqlx::postgres::PgPoolOptions;

    #[tokio::test]
    async fn metric_series_run_set_is_bounded_before_store_work() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/athena")
            .expect("lazy test pool");
        let store = PgCoreControlStore::new(pool);
        let response = list_metric_series_for_user(
            &store,
            "test-cursor-secret",
            Uuid::new_v4(),
            ListMetricSeriesRequest {
                target: None,
                run_ids: (0..=MAX_METRIC_SERIES_RUN_IDS)
                    .map(|_| Uuid::new_v4().to_string())
                    .collect(),
                metric_names: None,
                node_id: None,
                limit: None,
                cursor: None,
            },
        )
        .await
        .expect_err("oversized Run sets must fail before querying the store");
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    #[test]
    fn point_projections_reject_malformed_durable_numbers() {
        for payload in [
            serde_json::json!({}),
            serde_json::json!({"value": null}),
            serde_json::json!({"value": "0.25"}),
            serde_json::json!({"value": true}),
            serde_json::json!({"value": 0.25, "step": "2.5"}),
            serde_json::from_str(r#"{"value":1e400}"#).unwrap(),
        ] {
            let event = EventProjectionRow {
                id: 12,
                run_id: Uuid::new_v4(),
                run_sequence: 9,
                execution_attempt_id: Some(Uuid::new_v4()),
                event_type: "metric".into(),
                event_name: Some("loss".into()),
                node_id: Some("train".into()),
                payload,
                created_at: Utc::now(),
            };
            let point = MetricPointProjectionRow {
                event_id: event.id,
                run_id: event.run_id,
                run_sequence: event.run_sequence,
                execution_attempt_id: event.execution_attempt_id,
                node_id: event.node_id.clone(),
                metric_name: "loss".into(),
                value: event.payload["value"].clone(),
                step: event.payload["step"].clone(),
                created_at: event.created_at,
            };
            assert!(point_response(point).is_err());
            assert!(event_point_response(event).is_err());
        }
    }

    #[test]
    fn point_projection_preserves_attempt_and_step() {
        let attempt_id = Uuid::new_v4();
        let created_at = Utc::now();
        let response = event_point_response(EventProjectionRow {
            id: 12,
            run_id: Uuid::new_v4(),
            run_sequence: 9,
            execution_attempt_id: Some(attempt_id),
            event_type: "metric".to_string(),
            event_name: Some("loss".to_string()),
            node_id: Some("train".to_string()),
            payload: serde_json::json!({
                "value": 0.25,
                "step": 4,
            }),
            created_at,
        })
        .expect("valid metric point");
        assert_eq!(response.event_id, "12");
        assert_eq!(response.run_sequence, "9");
        assert_eq!(
            response.execution_attempt_id.0,
            Some(attempt_id.to_string())
        );
        assert_eq!(response.value, 0.25);
        assert_eq!(response.step.0, Some(4.0));
        assert_eq!(
            serde_json::to_value(response).unwrap()["created_at"],
            serde_json::json!(created_at)
        );
    }
}
