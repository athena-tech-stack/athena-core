//! Shared bounded reads of tool-owned presentation documents.
//! Callers own authorization, source selection and projection; this module only
//! validates and navigates the selected document and budgets its full response.

use axum::http::StatusCode;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::ApplicationError;

// Below the ordinary 12,000-byte model-result limit, including JSON framing.
// Measure pretty JSON too, so presentation whitespace cannot exhaust the cap.
const PAGE_BYTES: usize = 10_000;
const INLINE_BYTES: usize = 800;
const MAX_PATH_CHARS: usize = 1_024;

fn app_error(status: StatusCode, message: String) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}

fn invalid(message: &str) -> ApplicationError {
    app_error(StatusCode::UNPROCESSABLE_ENTITY, message.to_string())
}

pub(crate) fn inspect_document(
    tool_name: &str,
    view: &str,
    identity: Value,
    document: &Value,
    input: &Value,
) -> Result<Value, ApplicationError> {
    athena_core_control::validate_tool_inspection_document(tool_name, view, document).map_err(
        |error| {
            tracing::error!(%tool_name, %view, %error, "inspection document contract violation");
            ApplicationError::known(
                athena_core_control::FailureKind::Internal,
                "session_tool_output_contract_violation",
                error.to_string(),
            )
        },
    )?;
    // A graph starts with immediate nodes; absent run graphs still return null.
    let default_path = if view == "graph" && document.get("nodes").is_some() {
        "/nodes"
    } else {
        ""
    };
    let path = input
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or(default_path);
    let value = document.pointer(path).ok_or_else(|| {
        app_error(
            StatusCode::NOT_FOUND,
            "Inspection path does not exist in this view".to_string(),
        )
    })?;
    inspection_page(identity, view, path, value, input)
}

/// Selection of an array document, shared by database pushdown and presentation.
/// Collection reads are always bounded. Text reads must select an individual item.
pub(crate) struct ArrayInspection<'a> {
    input: &'a Value,
    pub offset: i64,
    pub limit: i64,
    selection: ArraySelection<'a>,
}

enum ArraySelection<'a> {
    Window,
    Item(&'a str),
    Document,
}

fn page_offset(input: &Value) -> u64 {
    input.get("offset").and_then(Value::as_u64).unwrap_or(0)
}

fn page_limit(input: &Value, is_object: bool) -> u64 {
    input
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(if is_object { 100 } else { 25 })
}

impl<'a> ArrayInspection<'a> {
    pub fn new(input: &'a Value) -> Result<Self, ApplicationError> {
        let path = input.get("path").and_then(Value::as_str).unwrap_or("");
        if path.is_empty() {
            if input.get("read_mode").and_then(Value::as_str) == Some("text") {
                return Err(invalid(
                    "Select an individual collection item for text reads",
                ));
            }
            return Ok(Self {
                input,
                offset: i64::try_from(page_offset(input))
                    .map_err(|_| invalid("offset exceeds the selected value"))?,
                limit: i64::try_from(page_limit(input, false))
                    .map_err(|_| invalid("limit is too large"))?,
                selection: ArraySelection::Window,
            });
        }
        let item = path.strip_prefix('/').and_then(|tail| {
            let index = tail.split('/').next()?;
            let parsed = index.parse::<u64>().ok()?;
            (parsed.to_string() == index).then_some((parsed, &tail[index.len()..]))
        });
        if let Some((index, suffix)) = item {
            // An unrepresentable array index is a missing path, not a bad page offset.
            let index = i64::try_from(index).ok();
            return Ok(Self {
                input,
                offset: index.unwrap_or(0),
                limit: if index.is_some() { 1 } else { 0 },
                selection: ArraySelection::Item(suffix),
            });
        }
        // A non-index path cannot select anything in an array. Preserve the
        // ordinary document reader's path error without loading array entries.
        Ok(Self {
            input,
            offset: 0,
            limit: 0,
            selection: ArraySelection::Document,
        })
    }

    pub fn inspect(
        self,
        tool_name: &str,
        view: &str,
        identity: Value,
        mut rows: Vec<Value>,
        total: usize,
    ) -> Result<Value, ApplicationError> {
        let input = self.input;
        match self.selection {
            ArraySelection::Window => {
                inspect_array_window(tool_name, view, identity, rows, total, input)
            }
            ArraySelection::Item(suffix) => {
                inspect_array_item(tool_name, view, identity, rows.pop(), suffix, input)
            }
            ArraySelection::Document => {
                inspect_document(tool_name, view, identity, &Value::Array(rows), input)
            }
        }
    }
}

/// Present a database-selected window using the same paths, byte budget and
/// continuation rules as an in-memory array. Text reads need the complete
/// selected value for their content hash and do not use this entry point.
fn inspect_array_window(
    tool_name: &str,
    view: &str,
    identity: Value,
    rows: Vec<Value>,
    total: usize,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let offset = page_offset(input) as usize;
    let document = Value::Array(rows);
    athena_core_control::validate_tool_inspection_document(tool_name, view, &document).map_err(
        |error| {
            ApplicationError::known(
                athena_core_control::FailureKind::Internal,
                "session_tool_output_contract_violation",
                error.to_string(),
            )
        },
    )?;
    inspection_page_window(identity, view, "", &document, input, Some((offset, total)))
}

/// Inspect one array element selected by its document index in the database.
/// Keep the original global path for references and continuation metadata.
fn inspect_array_item(
    tool_name: &str,
    view: &str,
    identity: Value,
    row: Option<Value>,
    suffix: &str,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let path = input
        .get("path")
        .and_then(Value::as_str)
        .expect("array item path");
    let document = Value::Array(row.into_iter().collect());
    athena_core_control::validate_tool_inspection_document(tool_name, view, &document).map_err(
        |error| {
            ApplicationError::known(
                athena_core_control::FailureKind::Internal,
                "session_tool_output_contract_violation",
                error.to_string(),
            )
        },
    )?;
    let selected = document
        .as_array()
        .unwrap()
        .first()
        .and_then(|row| row.pointer(suffix))
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                "Inspection path does not exist in this view".into(),
            )
        })?;
    inspection_page(identity, view, path, selected, input)
}

pub(crate) fn fits(value: &Value) -> bool {
    serde_json::to_vec_pretty(value).is_ok_and(|bytes| bytes.len() <= PAGE_BYTES)
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Object(_) => "object",
        Value::Array(_) => "array",
        Value::String(_) => "string",
        Value::Number(_) => "number",
        Value::Bool(_) => "boolean",
        Value::Null => "null",
    }
}

fn child_path(path: &str, name: &str) -> String {
    format!("{path}/{}", name.replace('~', "~0").replace('/', "~1"))
}

fn reference(value: &Value, path: &str) -> Value {
    json!({"path": path, "kind": kind(value), "json_bytes": value.to_string().len()})
}

// A small per-item preview keeps node IDs/statuses visible even when a node
// contains a large config. Every omitted value has its original document path.
fn preview(value: &Value, path: &str, details: &mut Vec<Value>, depth: usize) -> Value {
    if let Value::Object(fields) = value {
        if depth < 2 {
            let mut projected = Map::new();
            for (key, child) in fields {
                let child_path = child_path(path, key);
                if child_path.chars().count() > MAX_PATH_CHARS {
                    details.push(reference(value, path));
                    return Value::Null;
                }
                if matches!(key.as_str(), "inline_bodies" | "graph") && !child.is_null() {
                    details.push(reference(child, &child_path));
                } else {
                    projected.insert(key.clone(), preview(child, &child_path, details, depth + 1));
                }
            }
            return Value::Object(projected);
        }
    }
    if value.to_string().len() > INLINE_BYTES {
        details.push(reference(value, path));
        Value::Null
    } else {
        value.clone()
    }
}

fn inspection_page(
    identity: Value,
    view: &str,
    path: &str,
    value: &Value,
    input: &Value,
) -> Result<Value, ApplicationError> {
    inspection_page_window(identity, view, path, value, input, None)
}

fn inspection_page_window(
    identity: Value,
    view: &str,
    path: &str,
    value: &Value,
    input: &Value,
    window: Option<(usize, usize)>,
) -> Result<Value, ApplicationError> {
    let offset = page_offset(input) as usize;
    let limit = page_limit(input, value.is_object()) as usize;
    let mut page = identity;
    page.as_object_mut()
        .expect("inspection identity is an object")
        .extend(
            json!({
                "view": view, "path": path, "kind": kind(value),
                "data": null, "details": [], "offset": offset, "total": 0,
                "next_offset": null, "value_sha256": null,
            })
            .as_object()
            .expect("page fields are an object")
            .clone(),
        );
    if input.get("read_mode").and_then(Value::as_str) == Some("text") {
        let text = athena_core_control::canonical_json_string(value)
            .map_err(|error| app_error(StatusCode::CONFLICT, error.to_string()))?;
        let hash = format!("{:x}", Sha256::digest(text.as_bytes()));
        let supplied_hash = input.get("value_sha256").and_then(Value::as_str);
        if offset > 0 && supplied_hash.is_none() {
            return Err(invalid(
                "Continuing a text read requires the returned value_sha256",
            ));
        }
        if supplied_hash.is_some_and(|expected| expected != hash) {
            return Err(app_error(
                StatusCode::CONFLICT,
                "The value changed during text pagination; restart at offset 0".to_string(),
            ));
        }
        let total = text.chars().count();
        if offset > total {
            return Err(invalid("offset exceeds the selected value"));
        }
        page["kind"] = json!("json_text");
        page["total"] = json!(total);
        page["value_sha256"] = json!(hash);
        let chars: Vec<char> = text.chars().skip(offset).take(PAGE_BYTES).collect();
        let mut low = 0;
        let mut high = chars.len();
        // Fit the escaped content and its continuation metadata together.
        while low < high {
            let mid = (low + high + 1) / 2;
            page["data"] = json!(chars[..mid].iter().collect::<String>());
            page["next_offset"] = json!((offset + mid < total).then_some(offset + mid));
            if fits(&page) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        page["data"] = json!(chars[..low].iter().collect::<String>());
        page["next_offset"] = json!((offset + low < total).then_some(offset + low));
        if !fits(&page) || (low == 0 && offset < total) {
            return Err(invalid(
                "Inspection path is too large; read text at an ancestor path",
            ));
        }
        return Ok(page);
    }
    let start = window.map_or(0, |(start, _)| start);
    let entries: Vec<(String, &Value)> = match value {
        Value::Object(fields) => {
            let mut entries: Vec<_> = fields
                .iter()
                .map(|(key, value)| (key.clone(), value))
                .collect();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            entries
        }
        Value::Array(values) => values
            .iter()
            .enumerate()
            .map(|(index, value)| ((start + index).to_string(), value))
            .collect(),
        _ => vec![(String::new(), value)],
    };
    let total = window.map_or(entries.len(), |(_, total)| total);
    if offset > total {
        return Err(invalid("offset exceeds the selected value"));
    }
    page["total"] = json!(total);
    page["data"] = match value {
        Value::Object(_) => json!({}),
        Value::Array(_) => json!([]),
        _ => Value::Null,
    };
    for (local_position, (key, item)) in entries.iter().enumerate().skip(offset - start).take(limit)
    {
        let position = start + local_position;
        let item_path = if value.is_object() || value.is_array() {
            child_path(path, key)
        } else {
            path.to_string()
        };
        let mut candidate = page.clone();
        let mut details = candidate["details"]
            .as_array()
            .expect("details array")
            .clone();
        let projected = if item_path.chars().count() <= MAX_PATH_CHARS {
            preview(item, &item_path, &mut details, 0)
        } else {
            // Arbitrarily long object keys are still recoverable by reading
            // the containing value as text; never emit an unusable reference.
            details.push(reference(value, path));
            Value::Null
        };
        match &mut candidate["data"] {
            Value::Object(fields) if value.is_object() => {
                fields.insert(key.clone(), projected);
            }
            Value::Array(values) if value.is_array() => values.push(projected),
            data => *data = projected,
        }
        candidate["details"] = json!(details);
        candidate["next_offset"] = json!((position + 1 < total).then_some(position + 1));
        if !fits(&candidate) {
            if position > offset {
                break;
            }
            // Even one item may exceed a page. Its exact value is fetched with
            // the same view/selectors and this path, using read_mode=text.
            let (deferred, deferred_path) = if item_path.chars().count() <= MAX_PATH_CHARS {
                (*item, item_path.as_str())
            } else {
                (value, path)
            };
            page["details"] = json!([reference(deferred, deferred_path)]);
            page["next_offset"] = json!((position + 1 < total).then_some(position + 1));
            break;
        }
        page = candidate;
    }
    if !fits(&page) {
        return Err(invalid(
            "Inspection path is too large; read text at an ancestor path",
        ));
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn page(value: &Value, input: &Value) -> Value {
        let output =
            inspection_page(json!({"run_id": Uuid::nil()}), "plan", "", value, input).unwrap();
        assert!(fits(&output));
        athena_core_control::validate_session_tool_output("athena_run_get", &output)
            .expect("bounded inspection output contract");
        output
    }

    #[test]
    fn database_collection_text_requires_an_item() {
        assert!(ArrayInspection::new(&json!({"read_mode":"text"})).is_err());
        assert!(ArrayInspection::new(&json!({"path":"", "read_mode":"text", "limit":1})).is_err());
        let input = json!({"path":"/27/last_error", "read_mode":"text"});
        let selected = ArrayInspection::new(&input).unwrap();
        assert_eq!((selected.offset, selected.limit), (27, 1));
    }

    #[test]
    fn array_selection_preserves_document_reads_and_errors() {
        let rows: Vec<_> = (0..3).map(|i| json!({
            "attempt_id": Uuid::nil(), "node_id": format!("node-{i}"),
            "parent_node_id": null, "parent_attempt_id": null,
            "attempt_number": 1, "status": "pending", "resolution": "executed",
            "child_count": 0, "started_at": null, "completed_at": null, "has_error": false,
            "recovery": {"retry_count": 1, "system_retry_count": 1, "block_retry_count": 0, "history_complete": true,
                "retries": [{"number":1,"category":"system","at":"2026-10-13T16:28:00Z","reason":"界".repeat(900),"backend":null,"details":null}]}
        })).collect();
        let document = Value::Array(rows.clone());
        athena_core_control::validate_tool_inspection_document(
            "athena_run_get",
            "nodes",
            &document,
        )
        .unwrap();
        for input in [
            json!({}),
            json!({"offset":1,"limit":1}),
            json!({"offset":3}),
            json!({"offset":4}),
            json!({"limit":0}),
            json!({"path":"/1"}),
            json!({"path":"/1/node_id"}),
            json!({"path":"/1/recovery/retries/0/reason","read_mode":"text","offset":1,"limit":7}),
            json!({"path":"/3"}),
            json!({"path":"/01"}),
            json!({"path":"/-"}),
            json!({"path":"/9223372036854775808/status"}),
            json!({"path":"/18446744073709551616"}),
            json!({"path":"/0/missing"}),
        ] {
            let identity = json!({"run_id":Uuid::nil()});
            let expected = inspect_document(
                "athena_run_get",
                "nodes",
                identity.clone(),
                &document,
                &input,
            );
            let selection = ArrayInspection::new(&input).unwrap();
            let selected = rows
                .iter()
                .skip(selection.offset as usize)
                .take(selection.limit as usize)
                .cloned()
                .collect();
            let actual =
                selection.inspect("athena_run_get", "nodes", identity, selected, rows.len());
            match (actual, expected) {
                (Ok(actual), Ok(expected)) => assert_eq!(actual, expected, "{input}"),
                (Err(actual), Err(expected)) => {
                    assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{input}")
                }
                (actual, expected) => panic!("{input}: {actual:?} vs {expected:?}"),
            }
        }
        assert!(ArrayInspection::new(&json!({"offset":u64::MAX})).is_err());
        assert!(ArrayInspection::new(&json!({"limit":u64::MAX})).is_err());
    }

    #[test]
    fn database_windows_preserve_global_paths_byte_limits_and_empty_pages() {
        let rows: Vec<Value> = (0..80).map(|i| json!({"id":i, "description":"界".repeat(400), "nested":{"long":"x".repeat(900)}})).collect();
        let document = Value::Array(rows.clone());
        for offset in [0, 1, 24, 79, 80, 81] {
            for limit in [0, 1, 25, 100] {
                let input = json!({"offset":offset,"limit":limit});
                let identity = json!({"run_id":Uuid::nil()});
                let expected = inspection_page(identity.clone(), "nodes", "", &document, &input);
                let slice = Value::Array(rows.iter().skip(offset).take(limit).cloned().collect());
                let actual = inspection_page_window(
                    identity,
                    "nodes",
                    "",
                    &slice,
                    &input,
                    Some((offset, rows.len())),
                );
                match (expected, actual) {
                    (Ok(expected), Ok(actual)) => assert_eq!(actual, expected),
                    (Err(expected), Err(actual)) => {
                        assert_eq!(format!("{actual:?}"), format!("{expected:?}"))
                    }
                    (expected, actual) => {
                        panic!("offset={offset}, limit={limit}: {expected:?} vs {actual:?}")
                    }
                }
            }
        }
    }

    #[test]
    fn compute_waiting_details_are_typed_bounded_and_fully_retrievable() {
        let id = Uuid::nil();
        let attempts: Vec<_> = (0..137)
            .map(|index| {
                json!({
                    "run_id": id, "run_number": index, "run_name": "candidate",
                    "node_id": format!("node-{index}"), "pool_id": id,
                    "pool_ref": {"scope": "lab", "name": "research"},
                    "wanted_backends": ["process"], "unmet_backend": null,
                    "diagnosis": "at_capacity", "queue_position": index,
                    "offline_endpoint": null, "enqueued_at": null,
                })
            })
            .collect();
        let document = json!({
            "pools": [], "waiting_runs": attempts, "waiting_runs_total": 137,
            "waiting_runs_truncated": false,
            "freshness": {"live_threshold_seconds": 60, "offline_retention_seconds": 600, "computed_at": "now"},
        });
        let root = inspect_document(
            "athena_compute",
            "summary",
            json!({"lab_id":id}),
            &document,
            &json!({}),
        )
        .unwrap();
        assert!(fits(&root));
        assert_eq!(root["data"]["waiting_runs_total"], 137);
        assert!(root["details"]
            .as_array()
            .unwrap()
            .iter()
            .any(|detail| detail["path"] == "/waiting_runs"
                && detail["json_bytes"].as_u64().unwrap() > 800));
        let mut recovered = Vec::new();
        let mut offset = 0;
        loop {
            let page = inspect_document(
                "athena_compute",
                "summary",
                json!({"lab_id":id}),
                &document,
                &json!({"path":"/waiting_runs", "offset":offset, "limit":100}),
            )
            .unwrap();
            assert!(fits(&page));
            athena_core_control::validate_session_tool_output("athena_compute", &page).unwrap();
            recovered.extend(page["data"].as_array().unwrap().iter().cloned());
            let Some(next) = page["next_offset"].as_u64() else {
                break;
            };
            assert!(next > offset);
            offset = next;
        }
        assert_eq!(recovered, attempts);
        let mut invalid = document;
        invalid["waiting_runs"][0]["pool_id"] = json!(false);
        assert!(inspect_document(
            "athena_compute",
            "summary",
            json!({"lab_id":id}),
            &invalid,
            &json!({})
        )
        .is_err());
    }

    #[test]
    fn every_collection_item_is_reachable_even_when_bytes_limit_a_page() {
        let original = json!((0..1000)
            .map(|id| json!({"id": id, "label": "x".repeat(200)}))
            .collect::<Vec<_>>());
        let mut recovered = Vec::new();
        let mut offset = 0;
        loop {
            let result = page(&original, &json!({"offset": offset, "limit": 100}));
            recovered.extend(result["data"].as_array().unwrap().iter().cloned());
            let Some(next) = result["next_offset"].as_u64() else {
                break;
            };
            assert!(next > offset);
            offset = next;
        }
        assert_eq!(json!(recovered), original);
    }

    #[test]
    fn large_unicode_values_round_trip_without_mixing_changed_versions() {
        let original = json!({"diagnostic": "\"\n雪🦀".repeat(12_000)});
        let mut input = json!({"read_mode": "text"});
        let mut reconstructed = String::new();
        loop {
            let result = page(&original, &input);
            reconstructed.push_str(result["data"].as_str().unwrap());
            let Some(next) = result["next_offset"].as_u64() else {
                break;
            };
            assert!(next > input["offset"].as_u64().unwrap_or(0));
            input["offset"] = json!(next);
            input["value_sha256"] = result["value_sha256"].clone();
        }
        assert_eq!(
            serde_json::from_str::<Value>(&reconstructed).unwrap(),
            original
        );
        assert!(inspection_page(
            json!({"run_id": Uuid::nil()}),
            "plan",
            "",
            &json!({"diagnostic": "changed"}),
            &input
        )
        .is_err());
    }

    #[test]
    fn nested_graphs_and_oversized_items_have_usable_detail_paths() {
        let original = json!([{"id": "loop", "inline_bodies": [{"label": "body", "graph": {"nodes": [{"id": "work"}]}}]}, "x".repeat(30_000)]);
        let result = page(&original, &json!({}));
        assert!(result["data"][0].get("inline_bodies").is_none());
        for reference in result["details"].as_array().unwrap() {
            let path = reference["path"].as_str().unwrap();
            assert!(original.pointer(path).is_some());
        }
        assert_eq!(result["details"][0]["path"], "/0/inline_bodies");
        assert_eq!(result["details"][1]["path"], "/1");
    }

    #[test]
    fn byte_budget_includes_tool_specific_identity() {
        let identity =
            json!({"workflow": {"source_id": "s".repeat(7000), "workflow_key": "main.py:main"}});
        let original = json!("雪".repeat(12000));
        let result = inspection_page(
            identity.clone(),
            "plan",
            "",
            &original,
            &json!({"read_mode": "text"}),
        )
        .unwrap();
        assert!(fits(&result));
        assert_eq!(result["workflow"], identity["workflow"]);
        assert!(result["next_offset"].as_u64().unwrap() > 0);
    }
}
