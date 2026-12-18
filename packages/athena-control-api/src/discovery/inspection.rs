//! Agent views over one freshly admitted discovery snapshot.

use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use axum::http::StatusCode;
use serde_json::{json, Value};
use uuid::Uuid;

use super::response;
use crate::{tool_inspection::inspect_document, ApplicationError};

pub(super) fn inspect_discovery(
    workspace: &str,
    source: &Value,
    snapshot: &NativeDiscoverySnapshot,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let source_id = source["source_id"]
        .as_str()
        .expect("canonical discovery source");
    let view = input
        .get("view")
        .and_then(Value::as_str)
        .unwrap_or("overview");
    let mut identity = json!({"source_id": source_id});
    let document = match view {
        "overview" => json!({
            "source": source,
            "registry": {
                "version": "3.0",
                "workspace": workspace,
                "language": response::registry_language(
                    snapshot.registry.blocks.iter().map(|block| block.language.as_str())
                        .chain(snapshot.registry.workflows.iter().map(|workflow| workflow.language.as_str()))
                ),
            },
            "counts": {
                "workflows": snapshot.registry.workflows.len(),
                "blocks": snapshot.registry.blocks.len(),
                "configs": snapshot.block_configs.len(),
                "inspectors": snapshot.inspectors.iter().filter(|inspector| {
                    inspector.entry.is_some()
                        && inspector.build_status
                            != Some(athena_core_control::discovery_model::InspectorBuildStatus::Failed)
                }).count(),
                "errors": snapshot.issues.len(),
            },
        }),
        "workflows" => json!(snapshot
            .registry
            .workflows
            .iter()
            .map(|workflow| response::workflow_summary(workflow, source_id))
            .collect::<Vec<_>>()),
        "graph" => {
            let key = input
                .get("workflow_key")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ApplicationError::known_from_status(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "graph view requires workflow_key".to_string(),
                    )
                })?;
            let workflow = snapshot.registry.workflow(key).ok_or_else(|| {
                ApplicationError::known_from_status(
                    StatusCode::NOT_FOUND,
                    "Workflow not found in this discovery source".to_string(),
                )
            })?;
            identity["workflow_key"] = json!(key);
            response::workflow_graph(workflow, response::default_code_ref(source).as_ref())
        }
        "blocks" => json!(snapshot
            .registry
            .blocks
            .iter()
            .map(|block| response::block_projection(block, source_id))
            .collect::<Vec<_>>()),
        "configs" => json!(snapshot
            .block_configs
            .iter()
            .map(|entry| response::block_config_projection(entry, snapshot, source_id))
            .collect::<Vec<_>>()),
        "inspectors" => return inspect_inspectors(source, &snapshot.inspectors, input),
        "errors" => json!(snapshot
            .issues
            .iter()
            .map(|issue| response::issue_projection(issue, source_id))
            .collect::<Vec<_>>()),
        _ => {
            return Err(ApplicationError::known_from_status(
                StatusCode::UNPROCESSABLE_ENTITY,
                "unsupported discovery view".to_string(),
            ))
        }
    };
    inspect_document("athena_get_discovery", view, identity, &document, input)
}

/// Inspector-only inspection has no dependency on a block/workflow snapshot.
pub(super) fn inspect_inspectors(
    source: &Value,
    inspectors: &[athena_core_control::discovery_model::InspectorDescriptor],
    input: &Value,
) -> Result<Value, ApplicationError> {
    if let Some(error) = source.get("inspector_error").and_then(Value::as_str) {
        return Err(ApplicationError::known_from_status(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("inspector preparation failed: {error}"),
        ));
    }
    let source_id = source["source_id"]
        .as_str()
        .expect("canonical discovery source");
    let attachment_id = source
        .get("attachment_id")
        .and_then(Value::as_str)
        .and_then(|id| Uuid::parse_str(id).ok());
    let document = json!(inspectors
        .iter()
        .map(|inspector| response::inspector_projection(inspector, attachment_id, source_id))
        .collect::<Vec<_>>());
    inspect_document(
        "athena_get_discovery",
        "inspectors",
        json!({"source_id": source_id}),
        &document,
        input,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inspector_catalog_failure_is_not_an_empty_success() {
        let result = inspect_inspectors(
            &json!({"source_id": "attachment:test", "inspector_error": "invalid configuration"}),
            &[],
            &json!({"view": "inspectors"}),
        );
        assert!(result.is_err());
    }
}
