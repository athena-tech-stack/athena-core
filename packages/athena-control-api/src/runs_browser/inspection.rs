//! Bounded agent reads of the canonical run projections. This module does not
//! change the browser document, execution state, or transcript replay policy.

use std::collections::BTreeMap;

use athena_core_control::attempt_status_wire;
#[cfg(test)]
use athena_core_control_service::store::{AttemptProjectionRow, RunBrowserProjectionRow};
use athena_core_control_service::store::{PgCoreControlStore, RunAttemptSummaryFilter};
use axum::http::StatusCode;
use serde::Serialize;
use serde_json::{json, Value};
use uuid::Uuid;

use super::{app_error, graph_from_plan, projections};
use crate::tool_inspection::{fits, inspect_document};
use crate::ApplicationError;

fn serialized(value: impl Serialize) -> Result<Value, ApplicationError> {
    serde_json::to_value(value).map_err(|error| app_error(StatusCode::CONFLICT, error.to_string()))
}

fn projection_error(error: projections::ProjectionError) -> ApplicationError {
    app_error(StatusCode::CONFLICT, error.to_string())
}

fn inspection_store_error(
    error: athena_core_control_service::store::StoreError,
) -> ApplicationError {
    if matches!(
        error,
        athena_core_control_service::store::StoreError::NotFound {
            entity: "Attempt" | "ExecutionAttempt",
            ..
        }
    ) {
        return app_error(
            StatusCode::NOT_FOUND,
            "Attempt not found in this run".into(),
        );
    }
    super::store_error(error)
}

fn invalid(message: &str) -> ApplicationError {
    app_error(StatusCode::UNPROCESSABLE_ENTITY, message.to_string())
}

fn uuid_field(input: &Value, field: &str) -> Result<Option<Uuid>, ApplicationError> {
    input
        .get(field)
        .map(|value| {
            value
                .as_str()
                .and_then(|value| Uuid::parse_str(value).ok())
                .ok_or_else(|| invalid(&format!("{field} must be a UUID")))
        })
        .transpose()
}

#[cfg(test)]
fn attempt_by_id(
    projection: &RunBrowserProjectionRow,
    id: Uuid,
) -> Result<&AttemptProjectionRow, ApplicationError> {
    projection
        .attempts
        .iter()
        .find(|attempt| attempt.execution_attempt_id == id)
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                "Attempt not found in this run".to_string(),
            )
        })
}

#[cfg(test)]
fn attempt_summary(attempt: &AttemptProjectionRow, child_count: usize) -> Value {
    json!({
        "attempt_id": attempt.execution_attempt_id,
        "node_id": attempt.node_id,
        "parent_node_id": attempt.parent_node_id,
        "parent_attempt_id": attempt.parent_attempt_id,
        "attempt_number": attempt.attempt_number,
        "recovery": athena_core_control_service::store::attempt_recovery::project_attempt_recovery(attempt.system_retry_count, attempt.block_retry_count, attempt.placement_failures.as_ref()).expect("valid attempt recovery"),
        "status": attempt_status_wire(attempt.status),
        "resolution": attempt.resolution,
        "child_count": child_count,
        "started_at": attempt.started_at,
        "completed_at": attempt.completed_at,
        "has_error": attempt.error_message.is_some(),
    })
}

#[derive(Serialize)]
struct RunToolOverviewResponse {
    #[serde(flatten)]
    overview: projections::RunOverviewResponse,
    node_status_counts: BTreeMap<String, usize>,
}

fn overview_document(
    row: athena_core_control_service::store::RunOverviewProjectionRow,
) -> Result<Value, ApplicationError> {
    let (current, _) = projections::selected_runtime_attempt_tree(&row.attempts);
    let mut counts = BTreeMap::new();
    for attempt in current.values() {
        *counts
            .entry(attempt_status_wire(attempt.status).to_owned())
            .or_default() += 1;
    }
    serialized(RunToolOverviewResponse {
        overview: projections::run_overview_response(row),
        node_status_counts: counts,
    })
}

pub(super) async fn inspect_run_from_store(
    store: &PgCoreControlStore,
    run_id: Uuid,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let view = input
        .get("view")
        .and_then(Value::as_str)
        .unwrap_or("overview");
    if matches!(view, "nodes" | "attempts") {
        let parent_attempt_id = uuid_field(input, "parent_attempt_id")?;
        uuid_field(input, "attempt_id")?;
        let selection = crate::tool_inspection::ArrayInspection::new(input)?;
        let page = store
            .list_run_attempt_summaries(RunAttemptSummaryFilter {
                run_id,
                latest_per_node: view == "nodes",
                node_id: input
                    .get("node_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                parent_attempt_id,
                status: input
                    .get("attempt_status")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                offset: selection.offset,
                limit: selection.limit,
            })
            .await
            .map_err(inspection_store_error)?;
        let rows: Vec<Value> = page.rows.into_iter().map(|row| json!({
            "attempt_id": row.attempt_id, "node_id": row.node_id,
            "parent_node_id": row.parent_node_id, "parent_attempt_id": row.parent_attempt_id,
            "attempt_number": row.attempt_number, "status": attempt_status_wire(row.status),
            "recovery": row.recovery,
            "resolution": row.resolution, "child_count": row.child_count,
            "started_at": row.started_at, "completed_at": row.completed_at, "has_error": row.has_error,
        })).collect();
        return selection.inspect(
            "athena_run_get",
            view,
            json!({"run_id":run_id}),
            rows,
            page.total,
        );
    }

    if view == "graph" {
        uuid_field(input, "attempt_id")?;
        if let Some(parent) = uuid_field(input, "parent_attempt_id")? {
            let row = store
                .get_run_child_graph(run_id, parent)
                .await
                .map_err(inspection_store_error)?;
            let children = projections::latest_attempts_by_node(&row.children);
            let graph =
                projections::runtime_child_projection(&row.parent, &children, &row.child_counts)
                    .map_err(projection_error)?
                    .graph;
            return inspect_document(
                "athena_run_get",
                view,
                json!({"run_id":run_id}),
                &graph,
                input,
            );
        }
    }
    if view == "attempt" {
        if let Some(parent) = uuid_field(input, "parent_attempt_id")? {
            store
                .get_run_attempt_node_id(run_id, parent)
                .await
                .map_err(inspection_store_error)?;
        }
        let attempt_id = uuid_field(input, "attempt_id")?
            .ok_or_else(|| invalid("attempt view requires attempt_id"))?;
        let row = store
            .get_run_attempt_inspection(run_id, attempt_id)
            .await
            .map_err(inspection_store_error)?;
        let document = attempt_document(row)?;
        return inspect_document(
            "athena_run_get",
            view,
            json!({"run_id":run_id}),
            &document,
            input,
        );
    }
    if matches!(view, "plan" | "profile")
        || (view == "graph" && uuid_field(input, "parent_attempt_id")?.is_none())
    {
        uuid_field(input, "attempt_id")?;
        if let Some(parent) = uuid_field(input, "parent_attempt_id")? {
            store
                .get_run_attempt_node_id(run_id, parent)
                .await
                .map_err(inspection_store_error)?;
        }
        let document = if view == "profile" {
            let profile = store
                .get_run_inspection_profile(run_id)
                .await
                .map_err(inspection_store_error)?;
            let yaml = projections::profile_yaml(profile.as_ref());
            json!({"run_profile":profile,"run_profile_yaml":yaml})
        } else {
            let plan = store
                .get_run_inspection_plan(run_id)
                .await
                .map_err(inspection_store_error)?;
            if view == "graph" {
                graph_from_plan(plan.compiled_plan.as_ref())?
            } else {
                json!({"execution_plan_id":plan.execution_plan_id,
                    "execution_plan_payload":plan.compiled_plan.map(projections::browser_execution_plan_payload).transpose().map_err(projection_error)?})
            }
        };
        return inspect_document(
            "athena_run_get",
            view,
            json!({"run_id":run_id}),
            &document,
            input,
        );
    }
    if view == "overview" {
        uuid_field(input, "attempt_id")?;
        if let Some(parent) = uuid_field(input, "parent_attempt_id")? {
            store
                .get_run_attempt_node_id(run_id, parent)
                .await
                .map_err(inspection_store_error)?;
        }
        let row = store
            .get_run_overview(run_id)
            .await
            .map_err(inspection_store_error)?;
        let document = overview_document(row)?;
        return inspect_document(
            "athena_run_get",
            view,
            json!({"run_id":run_id}),
            &document,
            input,
        );
    }
    Err(invalid("unsupported inspection view"))
}

fn attempt_document(
    row: athena_core_control_service::store::RunAttemptInspection,
) -> Result<Value, ApplicationError> {
    serialized(projections::run_attempt_inspection_response(row)?)
}

/// Full-projection oracle for read-cutover equivalence tests. Production reads
/// select their typed view directly through inspect_run_from_store.
#[cfg(test)]
pub(super) fn inspect_run(
    projection: RunBrowserProjectionRow,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let run_id = projection.overview.summary.run_id;
    let view = input
        .get("view")
        .and_then(Value::as_str)
        .unwrap_or("overview");
    let parent_id = uuid_field(input, "parent_attempt_id")?;
    let attempt_id = uuid_field(input, "attempt_id")?;
    let node_id = input.get("node_id").and_then(Value::as_str);
    let parent = parent_id
        .map(|id| attempt_by_id(&projection, id))
        .transpose()?;
    let child_counts = projections::runtime_child_counts(&projection.attempts);
    let document = match view {
        "overview" => overview_document(projection.into())?,
        "graph" => match parent {
            None => graph_from_plan(projection.plan.compiled_plan.as_ref())?,
            Some(parent) => {
                let children = projections::latest_attempts_by_node(
                    projection.attempts.iter().filter(|attempt| {
                        attempt.parent_attempt_id == Some(parent.execution_attempt_id)
                            && attempt.parent_node_id.as_deref() == Some(parent.node_id.as_str())
                    }),
                );
                projections::runtime_child_projection(parent, &children, &child_counts)
                    .map_err(projection_error)?
                    .graph
            }
        },
        "nodes" | "attempts" => {
            let candidates = projection.attempts.iter().filter(|attempt| {
                if view == "nodes" {
                    attempt.parent_attempt_id == parent_id
                        && node_id.is_none_or(|id| id == attempt.node_id.as_str())
                        && match parent {
                            Some(parent) => {
                                attempt.parent_node_id.as_deref() == Some(parent.node_id.as_str())
                            }
                            None => attempt.parent_node_id.is_none(),
                        }
                } else {
                    node_id == Some(attempt.node_id.as_str())
                        && parent_id.is_none_or(|id| attempt.parent_attempt_id == Some(id))
                }
            });
            let mut attempts: Vec<_> = if view == "nodes" {
                projections::latest_attempts_by_node(candidates)
                    .into_values()
                    .collect()
            } else {
                candidates.collect()
            };
            // Filter after selecting the latest attempt: an old failed retry is
            // not evidence that the current node is failed.
            if let Some(status) = input.get("attempt_status").and_then(Value::as_str) {
                attempts.retain(|attempt| attempt_status_wire(attempt.status) == status);
            }
            attempts.sort_by(|left, right| {
                (
                    &left.node_id,
                    left.attempt_number,
                    left.execution_attempt_id,
                )
                    .cmp(&(
                        &right.node_id,
                        right.attempt_number,
                        right.execution_attempt_id,
                    ))
            });
            Value::Array(
                attempts
                    .into_iter()
                    .map(|attempt| {
                        attempt_summary(
                            attempt,
                            child_counts
                                .get(&attempt.execution_attempt_id)
                                .copied()
                                .unwrap_or(0),
                        )
                    })
                    .collect(),
            )
        }
        "attempt" => {
            let id = attempt_id.ok_or_else(|| invalid("attempt view requires attempt_id"))?;
            let attempt = attempt_by_id(&projection, id)?.clone();
            attempt_document(athena_core_control_service::store::RunAttemptInspection {
                compute_pool_name: attempt
                    .compute_pool_id
                    .and_then(|id| projection.compute_pool_names_by_id.get(&id))
                    .cloned(),
                compute_endpoint_name: attempt
                    .compute_endpoint_id
                    .and_then(|id| projection.compute_endpoint_names_by_id.get(&id))
                    .cloned(),
                attempt,
                outputs: projection.outputs,
                child_count: child_counts.get(&id).copied().unwrap_or(0),
            })?
        }
        "plan" => json!({
            "execution_plan_id": projection.plan.execution_plan_id,
            "execution_plan_payload": projection.plan.compiled_plan
                .map(projections::browser_execution_plan_payload).transpose().map_err(projection_error)?,
        }),
        "profile" => {
            let mut detail = serialized(projections::browser_run_detail_base_response(projection))?;
            json!({"run_profile": detail["run_profile"].take(),
                "run_profile_yaml": detail["run_profile_yaml"].take()})
        }
        _ => return Err(invalid("unsupported inspection view")),
    };
    inspect_document(
        "athena_run_get",
        view,
        json!({"run_id": run_id}),
        &document,
        input,
    )
}

/// Preview remains advisory and is evaluated by the existing launch operation.
/// Only its presentation is selected here; no preview is stored or replayed.
pub(super) fn inspect_preview(
    mut preview: Value,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let view = input
        .get("view")
        .and_then(Value::as_str)
        .unwrap_or("overview");
    let document = match view {
        "overview" => {
            let nodes = preview["nodes"]
                .as_array()
                .expect("preview nodes are an array");
            let mut counts = BTreeMap::<String, usize>::new();
            for step in nodes {
                *counts
                    .entry(
                        step["resolution"]
                            .as_str()
                            .expect("preview resolution")
                            .to_owned(),
                    )
                    .or_default() += 1;
            }
            let node_count = nodes.len();
            let counts = json!(counts);
            let fields = preview.as_object_mut().expect("preview is an object");
            fields.remove("nodes");
            fields.remove("execution_plan_preview");
            fields.insert("node_count".to_string(), json!(node_count));
            fields.insert("resolution_counts".to_string(), counts);
            preview
        }
        "nodes" => preview["nodes"].take(),
        "graph" => preview["execution_plan_preview"]["payload"]["workflow_graph"].take(),
        "plan" => preview["execution_plan_preview"]["payload"].take(),
        _ => return Err(invalid("unsupported preview view")),
    };
    inspect_document(
        "athena_run_plan",
        view,
        json!({"workflow": input["workflow"]}),
        &document,
        input,
    )
}

pub(super) fn list_payload(rows: &[Value], total: i64, offset: i64) -> Value {
    let end = offset + rows.len() as i64;
    let has_more = !rows.is_empty() && end < total;
    let next_offset = has_more.then_some(end);
    json!({"runs": rows, "total": total, "has_more": has_more, "next_offset": next_offset})
}

pub(super) fn append_list_row(rows: &mut Vec<Value>, row: Value, total: i64, offset: i64) -> bool {
    let reference = json!({"id": row["id"], "run_number": row["run_number"], "status": row["status"],
        "inspect": {"action": "inspect", "run_id": row["id"]}});
    // A list row is an overview. A single unbounded failure/name is exposed
    // through an explicit run read, rather than consuming the entire page.
    let row = if fits(&list_payload(std::slice::from_ref(&row), total, offset)) {
        row
    } else {
        reference
    };
    rows.push(row);
    if fits(&list_payload(rows, total, offset)) {
        true
    } else {
        rows.pop();
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn database_attempt_pages_match_full_projection_inspection() {
        let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
            return;
        };
        let store = &fixture.store;
        let run = fixture.run_id;
        let original = fixture.attempt("producer").await;
        let retry = Uuid::new_v4();
        for (id, node, number, parent, parent_node, status) in [
            (retry, "producer", 2, None, None, "running"),
            (
                Uuid::new_v4(),
                "producer/child",
                1,
                Some(retry),
                Some("producer"),
                "failed",
            ),
            (
                Uuid::new_v4(),
                "producer/child",
                2,
                Some(retry),
                Some("producer"),
                "pending",
            ),
        ] {
            sqlx::query!(
                "INSERT INTO execution_attempts (id, execution_plan_id, run_id, node_id, attempt_number, parent_attempt_id, parent_node_id, status, resolution, materialized_node, execution_backend, queue_timeout_s, priority, system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures) SELECT $2, execution_plan_id, run_id, $3, $4, $5, $6, $7, resolution, materialized_node, execution_backend, queue_timeout_s, priority, system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures FROM execution_attempts WHERE id = $1",
                original.execution_attempt_id, id, node, number, parent, parent_node, status,
            ).execute(store.pool()).await.unwrap();
        }
        let projection = store.get_run_browser_inspection(run).await.unwrap();
        let diagnostics = store.get_run_diagnostics(run).await.unwrap();
        let expected = projection
            .attempts
            .iter()
            .cloned()
            .map(|attempt| {
                athena_core_control_service::store::AttemptDiagnosticsRow::try_from(attempt)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(diagnostics.attempts, expected);
        // Freeze the pre-cutover wire composition as an oracle. Production must
        // serialize the explicit response, with diagnostics owning shared fields.
        for attempt in &projection.attempts {
            let row = store
                .get_run_attempt_inspection(run, attempt.execution_attempt_id)
                .await
                .unwrap();
            let mut expected = serialized(
                projections::browser_run_node_state(
                    &row.attempt,
                    &row.outputs,
                    row.compute_pool_name.as_ref(),
                    row.compute_endpoint_name.as_ref(),
                )
                .unwrap(),
            )
            .unwrap();
            let diagnostics =
                serialized(crate::runs::attempt_diagnostics(row.attempt.clone()).unwrap()).unwrap();
            expected
                .as_object_mut()
                .unwrap()
                .extend(diagnostics.as_object().unwrap().clone());
            expected["parent_attempt_id"] = json!(row.attempt.parent_attempt_id);
            expected["runtime_call_id"] = json!(row.attempt.runtime_call_id);
            expected["child_count"] = json!(row.child_count);
            let actual = attempt_document(row).unwrap();
            assert_eq!(actual, expected);
            athena_core_control::validate_tool_inspection_document(
                "athena_run_get",
                "attempt",
                &actual,
            )
            .unwrap();
        }
        for selectors in [
            json!({"view":"overview"}),
            json!({"view":"attempt", "attempt_id":retry}),
            json!({"view":"plan"}),
            json!({"view":"profile"}),
            json!({"view":"graph"}),
            json!({"view":"graph", "parent_attempt_id":retry}),
            json!({"view":"nodes"}),
            json!({"view":"nodes", "attempt_status":"failed"}),
            json!({"view":"nodes", "parent_attempt_id":retry}),
            json!({"view":"attempts", "node_id":"producer"}),
            json!({"view":"attempts", "node_id":"producer/child", "parent_attempt_id":retry}),
        ] {
            for page in [
                json!({}),
                json!({"limit":1}),
                json!({"offset":1,"limit":1}),
                json!({"path":"/0/status"}),
                json!({"path":"/9223372036854775808/status"}),
                json!({"read_mode":"text"}),
                json!({"path":"/0/status", "read_mode":"text"}),
            ] {
                let mut input = selectors.clone();
                input
                    .as_object_mut()
                    .unwrap()
                    .extend(page.as_object().unwrap().clone());
                let old = inspect_run(projection.clone(), &input);
                let new = inspect_run_from_store(store, run, &input).await;
                if matches!(input["view"].as_str(), Some("nodes" | "attempts"))
                    && input["read_mode"] == "text"
                    && input.get("path").is_none()
                {
                    // The bounded database collection deliberately rejects a full-array text read.
                    assert!(
                        new.is_err(),
                        "whole collection text must fail before loading rows"
                    );
                    continue;
                }
                if page.as_object().unwrap().is_empty() {
                    assert!(new.is_ok(), "default view must succeed: {input}: {new:?}");
                }
                match (old, new) {
                    (Ok(old), Ok(new)) => assert_eq!(new, old, "{input}"),
                    (Err(old), Err(new)) => {
                        assert_eq!(format!("{new:?}"), format!("{old:?}"), "{input}")
                    }
                    (old, new) => panic!("{input}: old={old:?}, new={new:?}"),
                }
            }
        }
    }

    #[test]
    fn preview_defaults_to_summary_and_retains_exact_details_in_scoped_views() {
        let workflow = json!({"source_id": format!("attachment:{}", Uuid::nil()), "workflow_key": "main.py:main"});
        let graph = json!({"nodes": [], "edges": [], "scope_inputs": [], "interface_inputs": [], "interface_outputs": []});
        let preview = json!({
            "execution_plan_preview": {"payload": {"workflow_graph": graph, "config": {"scale": 2}}},
            "nodes": [{"node_id": "a", "resolution": "execute"}, {"node_id": "b", "resolution": "cached", "source": {"effective_cache_key": "key"}}],
            "readiness": {"issues": [{"code": "missing_image"}]},
            "pinning": {}, "compile_source": {}, "preparation": {}, "warnings": ["scan warning"],
        });
        let page = inspect_preview(preview.clone(), &json!({"workflow": workflow})).unwrap();
        athena_core_control::validate_session_tool_output("athena_run_plan", &page).unwrap();
        assert_eq!(
            page["data"]["resolution_counts"],
            json!({"execute": 1, "cached": 1})
        );
        assert_eq!(page["data"]["readiness"], preview["readiness"]);
        assert_eq!(page["data"]["warnings"], preview["warnings"]);
        assert!(page["data"].get("nodes").is_none());
        assert!(page["data"].get("execution_plan_preview").is_none());
        for (view, path, expected) in [
            ("nodes", "", preview["nodes"].clone()),
            ("graph", "/edges", graph["edges"].clone()),
            ("plan", "/config", json!({"scale": 2})),
        ] {
            let page = inspect_preview(
                preview.clone(),
                &json!({"workflow": workflow, "view": view, "path": path}),
            )
            .unwrap();
            athena_core_control::validate_session_tool_output("athena_run_plan", &page).unwrap();
            assert_eq!(page["data"], expected);
            assert!(page.get("run_id").is_none());
        }
        let mut malformed = preview;
        malformed["nodes"][0]
            .as_object_mut()
            .unwrap()
            .remove("resolution");
        assert!(inspect_preview(
            malformed,
            &json!({"workflow": workflow, "view": "nodes", "path": "/0/node_id"})
        )
        .is_err());
    }

    #[test]
    fn oversized_list_entries_preserve_an_explicit_run_read_and_continuation() {
        let mut rows = Vec::new();
        let row = json!({"id": Uuid::nil(), "run_number": 1, "status": "failed", "name": "x".repeat(20_000)});
        assert!(append_list_row(&mut rows, row, 2, 0));
        let result = list_payload(&rows, 2, 0);
        assert!(fits(&result));
        assert_eq!(result["next_offset"], 1);
        assert_eq!(result["runs"][0]["inspect"]["action"], "inspect");
        athena_core_control::validate_session_tool_output("athena_run_get", &result).unwrap();
    }
}
