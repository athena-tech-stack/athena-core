//! Lazy, viewer-authorized presentation of one exact execution attempt's I/O.
//!
//! Inputs resolve through the canonical RuntimeInput owner. This module previews
//! small JSON payloads and projects other logical values as typed metadata.

use crate::ApplicationError;

use std::collections::BTreeMap;

use athena_core_control::logical_value::{BlobRef, EncodedValueBody, LogicalValue};
use athena_core_control_service::store::{
    AttemptProjectionRow, ExecutionOutputOwner, ExecutionOutputProjectionRow, RunAttemptIoRead,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::Serialize;
use serde_json::{Map, Value};
use uuid::Uuid;

use super::{
    admission::admit_run_read,
    errors::{app_error, bad_request_error},
    types::RunDiagnosticRouteState,
};

const RUN_IO_JSON_PREVIEW_MAX_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct BrowserRunAttemptIoResponse {
    run_id: String,
    attempt_id: String,
    inputs: Vec<BrowserRunIoEntry>,
    outputs: Vec<BrowserRunIoEntry>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum BrowserRunIoEntry {
    Resolved {
        name: String,
        value: BrowserRunIoValue,
    },
    Unresolved {
        name: String,
    },
    Unavailable {
        name: String,
        reason: BrowserRunIoUnavailableReason,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum BrowserRunIoUnavailableReason {
    NotReadable,
    NotProduced,
    Deleted,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum BrowserRunIoValue {
    Json {
        value: Value,
    },
    Data {
        codec: String,
        media_type: Option<String>,
        size_bytes: u64,
    },
    Artifact {
        artifact_id: String,
        name: Option<String>,
        media_type: Option<String>,
        size_bytes: Option<u64>,
    },
    StoredList {
        item_count: String,
    },
    List {
        items: Vec<BrowserRunIoValue>,
    },
    Object {
        fields: Vec<BrowserRunIoObjectField>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct BrowserRunIoObjectField {
    name: String,
    value: BrowserRunIoValue,
}

fn browser_json_value(value: &Value) -> Result<Value, String> {
    let logical = LogicalValue::from_exact_json(value)?;
    crate::discovery::browser_value_projection(&logical)
}

/// Project typed metadata without loading any payload or exposing storage identity.
fn project_value_metadata(value: &LogicalValue) -> Result<BrowserRunIoValue, String> {
    match value {
        LogicalValue::ArtifactRef(reference) => Ok(BrowserRunIoValue::Artifact {
            artifact_id: reference.artifact_id.clone(),
            name: reference.name.clone(),
            media_type: reference
                .content
                .as_ref()
                .and_then(|blob| blob.media_type.clone()),
            size_bytes: reference.content.as_ref().map(|blob| blob.size_bytes),
        }),
        LogicalValue::BlobRef(blob) => Ok(blob_metadata(
            blob,
            blob.codec.as_deref().unwrap_or("bytes"),
        )),
        LogicalValue::ListRef(reference) => Ok(BrowserRunIoValue::StoredList {
            item_count: reference.item_count.to_string(),
        }),
        LogicalValue::List(items) => items
            .iter()
            .map(project_value_metadata)
            .collect::<Result<Vec<_>, _>>()
            .map(|items| BrowserRunIoValue::List { items }),
        LogicalValue::Object(fields) => fields
            .iter()
            .map(|field| {
                Ok(BrowserRunIoObjectField {
                    name: field.name.clone(),
                    value: project_value_metadata(&field.value)?,
                })
            })
            .collect::<Result<Vec<_>, String>>()
            .map(|fields| BrowserRunIoValue::Object { fields }),
        LogicalValue::InlineBytes(bytes) => Ok(BrowserRunIoValue::Data {
            codec: "bytes".into(),
            media_type: bytes.media_type.clone(),
            size_bytes: bytes.data.len() as u64,
        }),
        LogicalValue::Encoded(encoded) => match &encoded.body {
            EncodedValueBody::Blob(blob) => Ok(blob_metadata(blob, &encoded.codec)),
            EncodedValueBody::InlineBytes(bytes) => Ok(BrowserRunIoValue::Data {
                codec: encoded.codec.clone(),
                media_type: encoded.media_type.clone(),
                size_bytes: bytes.len() as u64,
            }),
        },
        _ => Ok(BrowserRunIoValue::Json {
            value: crate::discovery::browser_value_projection(value)?,
        }),
    }
}

fn blob_metadata(blob: &BlobRef, codec: &str) -> BrowserRunIoValue {
    BrowserRunIoValue::Data {
        codec: codec.to_owned(),
        media_type: blob.media_type.clone(),
        size_bytes: blob.size_bytes,
    }
}

/// Root workflow inputs use the same safe value contract as attempt I/O, but
/// remain in their name-keyed map for the synthetic Inputs node.
pub(crate) fn browser_root_input_values(value: &Value) -> Result<Value, String> {
    let fields = value
        .as_object()
        .ok_or_else(|| "compiled run input_values must be an object".to_string())?;
    fields
        .iter()
        .map(|(name, value)| {
            let value: LogicalValue = serde_json::from_value(value.clone())
                .map_err(|error| format!("invalid compiled input {name}: {error}"))?;
            serde_json::to_value(project_value_metadata(&value)?)
                .map(|value| (name.clone(), value))
                .map_err(|error| error.to_string())
        })
        .collect::<Result<Map<_, _>, String>>()
        .map(Value::Object)
}

fn unresolved_input_names(attempt: &AttemptProjectionRow) -> Vec<String> {
    let mut names = attempt
        .materialized_node
        .as_ref()
        .map(|node| node.input_exprs.keys().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    names.sort();
    names
}

fn declared_output_names(attempt: &AttemptProjectionRow) -> Result<Vec<String>, String> {
    if attempt
        .materialized_node
        .as_ref()
        .is_none_or(|node| node.leaf().is_none())
    {
        return Ok(Vec::new());
    }
    athena_core_control::materialized_leaf_declared_output_names(
        attempt.materialized_node.as_ref(),
        &format!("attempt {}", attempt.execution_attempt_id),
    )
    .map(|names| names.into_iter().collect())
}

async fn input_entries(
    state: &RunDiagnosticRouteState,
    lab_id: Uuid,
    attempt: &AttemptProjectionRow,
) -> Result<Vec<BrowserRunIoEntry>, String> {
    let declared_names = unresolved_input_names(attempt);
    let Some(inputs) = attempt.node_inputs.as_ref() else {
        return Ok(declared_names
            .into_iter()
            .map(|name| BrowserRunIoEntry::Unresolved { name })
            .collect());
    };
    let inputs = athena_core_control_service::store::execution_inputs::decode_inputs(inputs)
        .map_err(|error| error.to_string())?;
    let mut names = declared_names;
    names.extend(inputs.keys().cloned());
    names.sort();
    names.dedup();
    let mut entries = Vec::with_capacity(names.len());
    for name in names {
        let Some(value) = inputs.get(&name) else {
            entries.push(BrowserRunIoEntry::Unresolved { name });
            continue;
        };
        // Resolve each named input independently so an unavailable historical input
        // does not hide the other entries. Release metadata locks before reading bytes.
        let mut tx = state
            .store
            .pool()
            .begin()
            .await
            .map_err(|error| error.to_string())?;
        let resolved = athena_core_control_service::store::execution_inputs::resolve_inputs_tx(
            &mut tx,
            lab_id,
            &BTreeMap::from([(name.clone(), value.clone())]),
        )
        .await;
        tx.rollback().await.map_err(|error| error.to_string())?;
        let projected = match resolved {
            Ok(mut values) => {
                project_logical_value(
                    &state.data_plane,
                    lab_id,
                    &values.remove(&name).expect("resolved named input"),
                    RUN_IO_JSON_PREVIEW_MAX_BYTES,
                )
                .await
            }
            Err(error) => Err(error.to_string()),
        };
        match projected {
            Ok(value) => entries.push(BrowserRunIoEntry::Resolved { name, value }),
            Err(_) => entries.push(BrowserRunIoEntry::Unavailable {
                name,
                reason: BrowserRunIoUnavailableReason::NotReadable,
            }),
        }
    }
    Ok(entries)
}

async fn project_blob(
    data_plane: &crate::data_plane::DataPlaneState,
    lab_id: Uuid,
    blob: &BlobRef,
    codec: &str,
    max_json_bytes: usize,
) -> Result<BrowserRunIoValue, String> {
    if codec != "json" || blob.size_bytes > max_json_bytes as u64 {
        return Ok(blob_metadata(blob, codec));
    }
    let value = crate::managed_blob_read::read_managed_json_bounded(
        data_plane,
        lab_id,
        &blob.content_digest,
        Some(blob.size_bytes),
        max_json_bytes,
    )
    .await
    .map_err(|error| format!("JSON preview could not be read: {error:?}"))?;
    Ok(BrowserRunIoValue::Json {
        value: browser_json_value(&value)?,
    })
}

async fn project_logical_value(
    data_plane: &crate::data_plane::DataPlaneState,
    lab_id: Uuid,
    value: &LogicalValue,
    max_json_bytes: usize,
) -> Result<BrowserRunIoValue, String> {
    match value {
        LogicalValue::BlobRef(blob) => {
            project_blob(
                data_plane,
                lab_id,
                blob,
                blob.codec.as_deref().unwrap_or("bytes"),
                max_json_bytes,
            )
            .await
        }
        LogicalValue::List(items) => {
            let mut projected = Vec::with_capacity(items.len());
            for item in items {
                projected.push(
                    Box::pin(project_logical_value(
                        data_plane,
                        lab_id,
                        item,
                        max_json_bytes,
                    ))
                    .await?,
                );
            }
            Ok(BrowserRunIoValue::List { items: projected })
        }
        LogicalValue::Object(fields) => {
            let mut projected = Vec::with_capacity(fields.len());
            for field in fields {
                projected.push(BrowserRunIoObjectField {
                    name: field.name.clone(),
                    value: Box::pin(project_logical_value(
                        data_plane,
                        lab_id,
                        &field.value,
                        max_json_bytes,
                    ))
                    .await?,
                });
            }
            Ok(BrowserRunIoValue::Object { fields: projected })
        }
        LogicalValue::Encoded(encoded) => match &encoded.body {
            EncodedValueBody::Blob(blob) => {
                project_blob(data_plane, lab_id, blob, &encoded.codec, max_json_bytes).await
            }
            EncodedValueBody::InlineBytes(_) => project_value_metadata(value),
        },
        _ => project_value_metadata(value),
    }
}

async fn output_value(
    data_plane: &crate::data_plane::DataPlaneState,
    max_json_value_bytes: usize,
    output: &ExecutionOutputProjectionRow,
) -> Result<BrowserRunIoValue, String> {
    project_logical_value(
        data_plane,
        output.lab_id,
        &output.value,
        max_json_value_bytes,
    )
    .await
}

async fn output_entries(
    data_plane: &crate::data_plane::DataPlaneState,
    max_json_value_bytes: usize,
    attempt_id: Uuid,
    attempt_is_terminal: bool,
    outputs: &[ExecutionOutputProjectionRow],
    expected_names: Vec<String>,
) -> Result<Vec<BrowserRunIoEntry>, String> {
    let mut exact = BTreeMap::new();
    for output in outputs {
        if output.owner != ExecutionOutputOwner::Attempt(attempt_id) {
            continue;
        }
        if exact.insert(output.output_name.clone(), output).is_some() {
            return Err(format!(
                "attempt {} has duplicate output '{}'",
                attempt_id, output.output_name
            ));
        }
    }

    let mut names = expected_names;
    names.extend(exact.keys().cloned());
    names.sort();
    names.dedup();

    let mut entries = Vec::with_capacity(names.len());
    for name in names {
        let Some(output) = exact.get(&name) else {
            entries.push(if attempt_is_terminal {
                BrowserRunIoEntry::Unavailable {
                    name,
                    reason: BrowserRunIoUnavailableReason::NotProduced,
                }
            } else {
                BrowserRunIoEntry::Unresolved { name }
            });
            continue;
        };
        if output.deleted_at.is_some() {
            entries.push(BrowserRunIoEntry::Unavailable {
                name,
                reason: BrowserRunIoUnavailableReason::Deleted,
            });
            continue;
        }
        match output_value(data_plane, max_json_value_bytes, output).await {
            Ok(value) => entries.push(BrowserRunIoEntry::Resolved { name, value }),
            Err(_) => entries.push(BrowserRunIoEntry::Unavailable {
                name,
                reason: BrowserRunIoUnavailableReason::NotReadable,
            }),
        }
    }
    Ok(entries)
}

async fn attempt_io_response(
    state: &RunDiagnosticRouteState,
    projection: RunAttemptIoRead,
) -> Result<BrowserRunAttemptIoResponse, ApplicationError> {
    let attempt = &projection.attempt;
    let mut expected_outputs = projection.required_output_names;
    expected_outputs.extend(
        declared_output_names(attempt).map_err(|error| app_error(StatusCode::CONFLICT, error))?,
    );
    let inputs = input_entries(state, projection.lab_id, attempt)
        .await
        .map_err(|error| app_error(StatusCode::CONFLICT, error))?;
    let outputs = output_entries(
        &state.data_plane,
        RUN_IO_JSON_PREVIEW_MAX_BYTES,
        attempt.execution_attempt_id,
        attempt.status.is_terminal(),
        &projection.outputs,
        expected_outputs,
    )
    .await
    .map_err(|error| app_error(StatusCode::CONFLICT, error))?;
    Ok(BrowserRunAttemptIoResponse {
        run_id: projection.run_id.to_string(),
        attempt_id: attempt.execution_attempt_id.to_string(),
        inputs,
        outputs,
    })
}

pub(super) async fn get_attempt_io(
    State(state): State<RunDiagnosticRouteState>,
    headers: HeaderMap,
    crate::ApiPath((run_id, raw_attempt_id)): crate::ApiPath<(String, String)>,
) -> Result<Json<BrowserRunAttemptIoResponse>, ApplicationError> {
    let attempt_id = Uuid::parse_str(&raw_attempt_id)
        .map_err(|_| bad_request_error("attempt_id must be a UUID"))?;
    let run_id = admit_run_read(&state, &headers, &run_id).await?;
    let projection = state
        .store
        .get_run_attempt_io(run_id, attempt_id)
        .await
        .map_err(|error| {
            if matches!(
                error,
                athena_core_control_service::store::StoreError::NotFound {
                    entity: "Attempt",
                    ..
                }
            ) {
                app_error(StatusCode::NOT_FOUND, "Execution attempt not found")
            } else {
                super::errors::store_error(error)
            }
        })?;
    Ok(Json(attempt_io_response(&state, projection).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;

    fn output(attempt_id: Uuid, name: &str, _delivery_kind: &str) -> ExecutionOutputProjectionRow {
        ExecutionOutputProjectionRow {
            execution_output_id: Uuid::new_v4(),
            owner: ExecutionOutputOwner::Attempt(attempt_id),
            lab_id: Uuid::new_v4(),
            run_id: Uuid::new_v4(),
            node_id: "train".to_string(),
            output_name: name.to_string(),
            resolution_origin: "computed".to_string(),
            effective_cache_key: None,
            output_generation_id: Uuid::new_v4(),
            value: LogicalValue::Null,
            references: vec![],
            name: None,
            tags: json!([]),
            metadata: json!({}),
            source_execution_output_id: None,
            code_sha: None,
            deleted_at: None,
            deleted_reason: None,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn structured_references_project_only_safe_io_metadata() {
        use athena_core_control::logical_value::{ArtifactRef, ObjectField};
        let artifact_id = Uuid::new_v4();
        let value = LogicalValue::Object(vec![ObjectField {
            name: "nested".into(),
            value: LogicalValue::List(vec![
                LogicalValue::BlobRef(BlobRef {
                    blob_id: format!("sha256:{}", "ab".repeat(32)),
                    content_digest: "ab".repeat(32),
                    size_bytes: 19,
                    codec: Some("pickle".into()),
                    media_type: Some("application/python-pickle".into()),
                }),
                LogicalValue::ArtifactRef(ArtifactRef {
                    artifact_id: artifact_id.to_string(),
                    name: Some("model.pkl".into()),
                    external_uri: Some("s3://must-not-leak".into()),
                    content: None,
                }),
            ]),
        }]);
        let projected = serde_json::to_value(project_value_metadata(&value).unwrap()).unwrap();
        for private in [
            "blob_id",
            "content_digest",
            "must-not-leak",
            "ab".repeat(32).as_str(),
        ] {
            assert!(!projected.to_string().contains(private), "leaked {private}");
        }
        let items = &projected["fields"][0]["value"]["items"];
        assert_eq!(
            items[0],
            json!({"kind":"data", "codec":"pickle", "media_type":"application/python-pickle", "size_bytes":19})
        );
        assert_eq!(items[1]["artifact_id"], artifact_id.to_string());
    }

    #[tokio::test]
    async fn stored_lists_remain_readable_without_loading_pages_or_exposing_identity() {
        let reference = athena_core_control::logical_value::ListRef {
            execution_output_id: Uuid::new_v4(),
            item_count: u64::MAX,
        };
        let value = LogicalValue::ListRef(reference.clone());
        let expected = json!({"kind":"stored_list", "item_count":u64::MAX.to_string()});
        let root = browser_root_input_values(&json!({"items": value})).unwrap();
        assert_eq!(root["items"], expected);
        assert!(!root
            .to_string()
            .contains(&reference.execution_output_id.to_string()));

        let attempt_id = Uuid::new_v4();
        let mut stored = output(attempt_id, "items", "data");
        stored.value = value;
        let entries = output_entries(
            &crate::data_plane::DataPlaneState::default(),
            RUN_IO_JSON_PREVIEW_MAX_BYTES,
            attempt_id,
            true,
            &[stored],
            vec!["items".into()],
        )
        .await
        .unwrap();
        assert_eq!(
            serde_json::to_value(entries).unwrap(),
            json!([
                {"state":"resolved", "name":"items", "value":expected}
            ])
        );
    }

    #[test]
    fn literal_objects_keep_exact_integers_and_marker_keys() {
        let value = LogicalValue::from_exact_json(&json!({
            "count": 9007199254740993_u64, "__data_ref__": true,
        }))
        .unwrap();
        let projected = serde_json::to_value(project_value_metadata(&value).unwrap()).unwrap();
        assert_eq!(projected["kind"], "object");
        let fields = projected["fields"].as_array().unwrap();
        assert_eq!(
            fields.iter().find(|f| f["name"] == "count").unwrap()["value"],
            json!({"kind":"json", "value":{"kind":"integer", "decimal":"9007199254740993"}})
        );
        assert_eq!(
            fields.iter().find(|f| f["name"] == "__data_ref__").unwrap()["value"],
            json!({"kind":"json", "value":true})
        );
    }

    #[tokio::test]
    async fn outputs_are_exactly_attempt_owned_and_keep_terminal_availability() {
        let attempt_id = Uuid::new_v4();
        let artifact_id = Uuid::new_v4();
        let mut pickle = output(attempt_id, "checkpoint", "data");
        pickle.value = LogicalValue::BlobRef(BlobRef {
            blob_id: format!("sha256:{}", "cd".repeat(32)),
            content_digest: "cd".repeat(32),
            codec: Some("pickle".into()),
            media_type: Some("application/python-pickle".into()),
            size_bytes: 4096,
        });
        let mut artifact = output(attempt_id, "report", "artifact_ref");
        artifact.value =
            LogicalValue::ArtifactRef(athena_core_control::logical_value::ArtifactRef {
                artifact_id: artifact_id.to_string(),
                name: Some("report.html".into()),
                external_uri: None,
                content: None,
            });
        let mut deleted = output(attempt_id, "old", "data");
        deleted.deleted_at = Some(Utc::now());
        deleted.deleted_reason = Some("retention".to_string());
        let foreign = output(Uuid::new_v4(), "foreign", "artifact_ref");

        let entries = output_entries(
            &crate::data_plane::DataPlaneState::default(),
            RUN_IO_JSON_PREVIEW_MAX_BYTES,
            attempt_id,
            true,
            &[pickle, artifact, deleted, foreign],
            vec!["missing".to_string()],
        )
        .await
        .expect("output projection");
        let value = serde_json::to_value(entries).expect("serialized entries");
        assert_eq!(
            value,
            json!([
                {
                    "state": "resolved",
                    "name": "checkpoint",
                    "value": {
                        "kind": "data",
                        "codec": "pickle",
                        "media_type": "application/python-pickle",
                        "size_bytes": 4096,
                    },
                },
                {"state": "unavailable", "name": "missing", "reason": "not_produced"},
                {"state": "unavailable", "name": "old", "reason": "deleted"},
                {
                    "state": "resolved",
                    "name": "report",
                    "value": {
                        "kind": "artifact",
                        "artifact_id": artifact_id,
                        "name": "report.html",
                        "media_type": null,
                        "size_bytes": null,
                    },
                },
            ])
        );
        assert!(!value.to_string().contains("foreign"));
    }
}
