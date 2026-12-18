//! Thin browser discovery projection over admitted native snapshots.
//!
//! This adapter may emit JSON for presentation, but it never parses registry
//! or Workflow IR JSON. All recursive workflow semantics remain owned by the
//! native core.

use athena_core_control::{
    cross_repo::CodeRef,
    discovery_model::{
        BlockConfigEntry, DiscoveredBlock, DiscoveredWorkflow, DiscoveryIssue,
        DiscoveryIssueSeverity, DiscoveryIssueStage, ImageFingerprintMode, InspectorBuildStatus,
        InspectorDescriptor, NativeDiscoverySnapshot,
    },
    logical_value::{EncodedValueBody, LogicalValue},
    workflow_graph_native::workflow_graph_projection,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

use super::SourceRow;

/// Merge every source into the browser-owned registry/config/inspector/issue
/// projection. A source without a snapshot may still contribute an
/// availability issue, but never a fabricated semantic registry.
pub fn build_discovery_response(registry_workspace: &str, rows: &[SourceRow]) -> Value {
    let mut blocks = Vec::new();
    let mut workflows = Vec::new();
    let mut block_configs = Vec::new();
    let mut inspectors = Vec::new();
    let mut errors = Vec::new();

    for row in rows {
        let source_id = row
            .source
            .get("source_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let attachment_id = row
            .source
            .get("attachment_id")
            .and_then(Value::as_str)
            .and_then(|value| uuid::Uuid::parse_str(value).ok());
        let default_code_ref = default_code_ref(&row.source);

        if let Some(snapshot) = &row.snapshot {
            project_snapshot(
                snapshot,
                source_id,
                default_code_ref.as_ref(),
                &mut blocks,
                &mut workflows,
                &mut block_configs,
                &mut errors,
            );
        }
        inspectors.extend(
            row.inspectors
                .iter()
                .map(|inspector| inspector_projection(inspector, attachment_id, source_id)),
        );
        errors.extend(row.presentation_issues.iter().map(|issue| {
            json!({
                "stage": issue.stage,
                "severity": "error",
                "message": issue.message,
                "error_code": Value::Null,
                "hint": Value::Null,
                "recoverable": true,
                "language": Value::Null,
                "interpreter": Value::Null,
                "file": Value::Null,
                "function": Value::Null,
                "functions": Value::Null,
                "traceback": Value::Null,
                "source_id": source_id,
            })
        }));
    }

    let language = registry_language(
        blocks
            .iter()
            .chain(workflows.iter())
            .filter_map(|entry| entry.get("language").and_then(Value::as_str)),
    );
    json!({
        "sources": rows.iter().map(|row| row.source.clone()).collect::<Vec<_>>(),
        "registry": {
            "version": "3.0",
            "workspace": registry_workspace,
            "language": language,
            "blocks": blocks,
            "workflows": workflows,
        },
        "block_configs": block_configs,
        "inspectors": inspectors,
        "errors": errors,
    })
}

pub(super) fn default_code_ref(source: &Value) -> Option<CodeRef> {
    match (
        source.get("repo_url").and_then(Value::as_str),
        source.get("commit_sha").and_then(Value::as_str),
    ) {
        (Some(repo_url), Some(commit_sha)) => CodeRef::try_new(repo_url, commit_sha).ok(),
        _ => None,
    }
}

pub(super) fn registry_language<'a>(languages: impl Iterator<Item = &'a str>) -> String {
    let languages = languages.collect::<BTreeSet<_>>();
    if languages.len() == 1 {
        languages
            .into_iter()
            .next()
            .expect("one language")
            .to_owned()
    } else {
        "merged".to_owned()
    }
}

#[allow(clippy::too_many_arguments)]
fn project_snapshot(
    snapshot: &NativeDiscoverySnapshot,
    source_id: &str,
    default_code_ref: Option<&CodeRef>,
    blocks: &mut Vec<Value>,
    workflows: &mut Vec<Value>,
    block_configs: &mut Vec<Value>,
    errors: &mut Vec<Value>,
) {
    blocks.extend(
        snapshot
            .registry
            .blocks
            .iter()
            .map(|block| block_projection(block, source_id)),
    );
    workflows.extend(snapshot.registry.workflows.iter().map(|workflow| {
        let mut summary = workflow_summary(workflow, source_id);
        summary["graph"] = workflow_graph(workflow, default_code_ref);
        summary
    }));
    block_configs.extend(
        snapshot
            .block_configs
            .iter()
            .map(|entry| block_config_projection(entry, snapshot, source_id)),
    );
    errors.extend(
        snapshot
            .issues
            .iter()
            .map(|issue| issue_projection(issue, source_id)),
    );
}

pub(super) fn block_projection(block: &DiscoveredBlock, source_id: &str) -> Value {
    let (file_path, entrypoint) = block.path_and_entrypoint();
    json!({
        "name": block.name,
        "block_key": block.block_key,
        "file_path": file_path,
        "entrypoint": entrypoint,
        "inputs": block.inputs.iter().map(|input| json!({
            "name": input.name,
            "type": input.source_type,
            "required": input.required,
        })).collect::<Vec<_>>(),
        "outputs": block.outputs,
        "config": block.config_ref.as_ref().map(config_ref_projection),
        "secrets": block.secrets,
        "environment": environment_projection(&block.environment),
        "description": block.description,
        "language": block.language,
        "source_id": source_id,
    })
}

pub(super) fn workflow_summary(workflow: &DiscoveredWorkflow, source_id: &str) -> Value {
    let (file_path, _) = workflow
        .workflow_key
        .rsplit_once(':')
        .expect("admitted workflow key");
    json!({
        "name": workflow.name,
        "file_path": file_path,
        "workflow_key": workflow.workflow_key,
        "description": workflow.description,
        "language": workflow.language,
        "source_id": source_id,
    })
}

pub(super) fn workflow_graph(
    workflow: &DiscoveredWorkflow,
    default_code_ref: Option<&CodeRef>,
) -> Value {
    workflow_graph_projection(
        &workflow.spec,
        default_code_ref,
        &|_| None,
        &browser_value_projection,
    )
    .expect("admitted native workflow has a total browser projection")
}

pub(super) fn block_config_projection(
    entry: &BlockConfigEntry,
    snapshot: &NativeDiscoverySnapshot,
    source_id: &str,
) -> Value {
    let config: Value = match &entry.config.body {
        EncodedValueBody::InlineBytes(bytes) => serde_json::from_slice(bytes)
            .expect("native discovery admission validates block config JSON"),
        EncodedValueBody::Blob(_) => {
            unreachable!("native discovery admission requires inline block config JSON")
        }
    };
    json!({
        "block_key": entry.block_key,
        "config": config,
        "config_ref": snapshot.block(&entry.block_key).and_then(|block| block.config_ref.as_ref()).map(config_ref_projection),
        "is_composed": entry.is_composed,
        "source_id": source_id,
    })
}

pub(super) fn inspector_projection(
    inspector: &InspectorDescriptor,
    _attachment_id: Option<uuid::Uuid>,
    source_id: &str,
) -> Value {
    json!({
        "name": inspector.name,
        "display_name": inspector.display_name,
        "description": inspector.description,
        "path": inspector.path,
        "url": Value::Null,
        "entry": inspector.entry,
        "multi_run": inspector.multi_run,
        "build_status": inspector.build_status.map(inspector_status_name),
        "build_error": inspector.build_error,
        "build_log": inspector.build_log,
        "bundle_revision": inspector.bundle_revision,
        "source_id": source_id,
    })
}

pub(super) fn issue_projection(issue: &DiscoveryIssue, source_id: &str) -> Value {
    json!({
        "stage": issue_stage_name(issue.stage),
        "severity": issue_severity_name(issue.severity),
        "message": issue.message,
        "error_code": issue.error_code,
        "hint": issue.hint,
        "recoverable": issue.recoverable,
        "language": issue.language,
        "interpreter": issue.interpreter,
        "file": issue.file,
        "function": issue.function,
        "functions": issue.functions,
        "traceback": issue.traceback,
        "source_id": source_id,
    })
}

fn config_ref_projection(reference: &athena_core_control::discovery_model::ConfigRef) -> Value {
    json!({
        "search_path": reference.search_path,
        "config_name": reference.config_name,
        "overrides": reference.overrides,
    })
}

fn environment_projection(
    environment: &athena_core_control::discovery_model::BlockEnvironment,
) -> Value {
    json!({
        "image": environment.image,
        "image_spec": environment.image_spec.as_ref().map(|spec| json!({
            "kind": "dockerfile",
            "dockerfile": spec.dockerfile,
            "context": spec.context,
            "target": spec.target,
            "platform": spec.platform,
            "build_args": spec.build_arguments.iter().map(|item| (item.name.clone(), Value::String(item.value.clone()))).collect::<Map<_, _>>(),
            "fingerprint_mode": match spec.fingerprint_mode {
                ImageFingerprintMode::ContextDigest => "context_digest",
                ImageFingerprintMode::Commit => "commit",
            },
            "context_digest": spec.context_digest,
        })),
        "executable": environment.executable,
        "resources": {
            "cpu": environment.resources.cpu,
            "memory": environment.resources.memory,
            "shared_memory": environment.resources.shared_memory,
            "ephemeral_storage": environment.resources.ephemeral_storage,
            "gpu": environment.resources.gpu,
            "gpu_memory": environment.resources.gpu_memory,
            "accelerator_class": environment.resources.accelerator_class,
        },
        "backends": environment.backends.iter().map(|backend| backend.as_str()).collect::<Vec<_>>(),
        "env": environment.environment_variables.iter().map(|item| (item.name.clone(), Value::String(item.value.clone()))).collect::<Map<_, _>>(),
    })
}

/// Presentation-only projection for logical values embedded in browser graph
/// responses. This is shared by discovery and durable Run graph adapters so
/// neither transport reinterprets Workflow IR JSON.
pub(crate) fn browser_value_projection(value: &LogicalValue) -> Result<Value, String> {
    match value {
        LogicalValue::Integer(decimal) => Ok(json!({
            "kind": "integer",
            "decimal": decimal,
        })),
        LogicalValue::InlineBytes(bytes) => Ok(json!({
            "kind": "inline_bytes",
            "data_base64": STANDARD.encode(&bytes.data),
            "media_type": bytes.media_type,
        })),
        LogicalValue::BlobRef(reference) => Ok(json!({
            "kind": "blob_ref",
            "blob_id": reference.blob_id,
            "content_digest": reference.content_digest,
            "size_bytes": reference.size_bytes,
            "media_type": reference.media_type,
            "codec": reference.codec,
        })),
        LogicalValue::ArtifactRef(reference) => Ok(json!({
            "kind": "artifact_ref",
            "artifact_id": reference.artifact_id,
            "name": reference.name,
            "external_uri": reference.external_uri,
            "content": reference.content.as_ref().map(|content| json!({
                "blob_id": content.blob_id,
                "content_digest": content.content_digest,
                "size_bytes": content.size_bytes,
                "media_type": content.media_type,
                "codec": content.codec,
            })),
        })),
        LogicalValue::ListRef(reference) => Ok(json!({
            "kind": "stored_list",
            "item_count": reference.item_count.to_string(),
        })),
        LogicalValue::Encoded(encoded) => Ok(json!({
            "kind": "encoded",
            "codec": encoded.codec,
            "media_type": encoded.media_type,
            "schema_uri": encoded.schema_uri,
        })),
        LogicalValue::List(items) => items
            .iter()
            .map(browser_value_projection)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        LogicalValue::Object(fields) => {
            let fields = fields
                .iter()
                .map(|field| {
                    Ok(json!({
                        "name": field.name,
                        "value": browser_value_projection(&field.value)?,
                    }))
                })
                .collect::<Result<Vec<_>, String>>()?;
            Ok(json!({"kind": "object", "fields": fields}))
        }
        _ => value.to_exact_json(),
    }
}

fn inspector_status_name(status: InspectorBuildStatus) -> &'static str {
    match status {
        InspectorBuildStatus::Building => "building",
        InspectorBuildStatus::Succeeded => "succeeded",
        InspectorBuildStatus::Failed => "failed",
        InspectorBuildStatus::Skipped => "skipped",
    }
}

fn issue_stage_name(stage: DiscoveryIssueStage) -> &'static str {
    match stage {
        DiscoveryIssueStage::Scanner => "scanner",
        DiscoveryIssueStage::Config => "config",
        DiscoveryIssueStage::AthenaYaml => "athena_yaml",
    }
}

fn issue_severity_name(severity: DiscoveryIssueSeverity) -> &'static str {
    match severity {
        DiscoveryIssueSeverity::Warning => "warning",
        DiscoveryIssueSeverity::Error => "error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::{
        attachment_source_projection, availability_label, availability_tone,
        published_source_projection,
    };
    use athena_core_control::discovery_model::{
        BlockRegistry, DiscoveryIssue, DiscoveryIssueSeverity, DiscoveryIssueStage,
        REGISTRY_REVISION_V2,
    };
    use std::collections::BTreeMap;

    fn empty_snapshot() -> NativeDiscoverySnapshot {
        NativeDiscoverySnapshot::try_new(
            BlockRegistry::try_new(REGISTRY_REVISION_V2, Vec::new(), Vec::new()).unwrap(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
        )
        .unwrap()
    }

    #[test]
    fn sources_without_snapshots_do_not_invent_registry_payloads() {
        let response = build_discovery_response(
            "lab-1",
            &[
                SourceRow {
                    inspectors: Vec::new(),
                    source: json!({"source_id": "attachment:a"}),
                    snapshot: Some(empty_snapshot()),
                    presentation_issues: Vec::new(),
                },
                SourceRow {
                    inspectors: Vec::new(),
                    source: json!({"source_id": "attachment:b"}),
                    snapshot: None,
                    presentation_issues: vec![super::super::SourcePresentationIssue {
                        stage: "session_attachment",
                        message: "unavailable".to_string(),
                    }],
                },
            ],
        );
        assert_eq!(response["registry"]["blocks"], json!([]));
        assert_eq!(response["errors"][0]["source_id"], "attachment:b");
        assert_eq!(response["sources"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn discovery_views_preserve_the_browser_data_and_validate_their_own_contract() {
        let source = attachment_source_projection(
            uuid::Uuid::new_v4(),
            uuid::Uuid::new_v4(),
            Some("workspace"),
            Some("https://example.test/repo.git"),
            Some("main"),
            Some("0123456789abcdef"),
            false,
            "ready",
            Some(&BTreeMap::from([(
                "python".to_string(),
                "1.2.3".to_string(),
            )])),
        );
        let snapshot = empty_snapshot();
        let browser = build_discovery_response(
            "workspace",
            &[SourceRow {
                inspectors: Vec::new(),
                source: source.clone(),
                snapshot: Some(snapshot.clone()),
                presentation_issues: Vec::new(),
            }],
        );
        for (view, browser_path) in [
            ("workflows", "/registry/workflows"),
            ("blocks", "/registry/blocks"),
            ("configs", "/block_configs"),
            ("inspectors", "/inspectors"),
            ("errors", "/errors"),
        ] {
            let page = super::super::inspection::inspect_discovery(
                "workspace",
                &source,
                &snapshot,
                &json!({"view": view}),
            )
            .unwrap();
            athena_core_control::validate_session_tool_output("athena_get_discovery", &page)
                .unwrap();
            assert_eq!(&page["data"], browser.pointer(browser_path).unwrap());
        }
        let overview = super::super::inspection::inspect_discovery(
            "workspace",
            &source,
            &snapshot,
            &json!({}),
        )
        .unwrap();
        athena_core_control::validate_session_tool_output("athena_get_discovery", &overview)
            .unwrap();
        assert_eq!(overview["data"]["source"], source);
        assert_eq!(overview["data"]["counts"]["workflows"], 0);
        assert!(athena_core_control::validate_session_tool_output(
            "athena_get_discovery",
            &browser
        )
        .is_err());
        assert!(super::super::inspection::inspect_discovery(
            "workspace",
            &source,
            &snapshot,
            &json!({"view": "graph", "workflow_key": "missing.py:missing"}),
        )
        .is_err());
    }

    #[test]
    fn published_discovery_uses_an_exact_structural_source_projection() {
        let mut snapshot = empty_snapshot();
        snapshot.issues.push(DiscoveryIssue {
            stage: DiscoveryIssueStage::Scanner,
            severity: DiscoveryIssueSeverity::Error,
            message: "one module could not be imported".to_owned(),
            error_code: Some("module_import_failed".to_owned()),
            hint: None,
            recoverable: true,
            language: Some("python".to_owned()),
            interpreter: None,
            file: Some("blocks/broken.py".to_owned()),
            function: None,
            functions: Vec::new(),
            traceback: None,
            block_key: None,
        });
        let source = published_source_projection(
            "github.com/athena/pipelines",
            Some("main"),
            "0123456789abcdef",
            &snapshot.sdk_versions,
        );
        let overview = super::super::inspection::inspect_discovery(
            "github.com/athena/pipelines",
            &source,
            &snapshot,
            &json!({}),
        )
        .unwrap();
        athena_core_control::validate_session_tool_output("athena_get_discovery", &overview)
            .unwrap();
        assert_eq!(overview["data"]["source"]["source_kind"], "published_ref");
        assert_eq!(overview["data"]["source"]["commit_sha"], "0123456789abcdef");
        assert_eq!(overview["data"]["source"]["is_dirty"], false);
        assert_eq!(overview["data"]["counts"]["errors"], 1);
        assert_eq!(
            overview["source_id"],
            "published:github.com/athena/pipelines@0123456789abcdef"
        );
        let errors = super::super::inspection::inspect_discovery(
            "github.com/athena/pipelines",
            &source,
            &snapshot,
            &json!({"view": "errors"}),
        )
        .unwrap();
        athena_core_control::validate_session_tool_output("athena_get_discovery", &errors).unwrap();
        assert_eq!(errors["data"][0]["error_code"], "module_import_failed");
        assert_eq!(errors["data"][0]["source_id"], overview["source_id"]);
    }

    #[test]
    fn discovery_overview_counts_only_usable_inspectors() {
        let source = attachment_source_projection(
            uuid::Uuid::new_v4(),
            uuid::Uuid::new_v4(),
            Some("workspace"),
            Some("https://example.test/repo.git"),
            Some("main"),
            Some("0123456789abcdef"),
            false,
            "ready",
            None,
        );
        let mut snapshot = empty_snapshot();
        snapshot.inspectors = vec![
            InspectorDescriptor {
                name: "ready".to_owned(),
                display_name: None,
                description: None,
                path: Some("athenalabs/inspectors/ready".to_owned()),
                entry: Some("dist/index.html".to_owned()),
                multi_run: None,
                build_status: Some(InspectorBuildStatus::Succeeded),
                build_error: None,
                build_log: None,
                bundle_revision: None,
            },
            InspectorDescriptor {
                name: "broken".to_owned(),
                display_name: None,
                description: None,
                path: Some("athenalabs/inspectors/broken".to_owned()),
                entry: None,
                multi_run: None,
                build_status: Some(InspectorBuildStatus::Failed),
                build_error: Some("missing src/index.html".to_owned()),
                build_log: None,
                bundle_revision: None,
            },
        ];

        let overview = super::super::inspection::inspect_discovery(
            "workspace",
            &source,
            &snapshot,
            &json!({}),
        )
        .unwrap();
        let inspectors = super::super::inspection::inspect_discovery(
            "workspace",
            &source,
            &snapshot,
            &json!({"view": "inspectors"}),
        )
        .unwrap();

        assert_eq!(overview["data"]["counts"]["inspectors"], 1);
        assert_eq!(inspectors["total"], 2);
        assert_eq!(inspectors["data"][1]["build_status"], "failed");
    }

    #[test]
    fn workflow_inventory_omits_graphs_and_exact_graph_reads_preserve_interfaces() {
        use athena_core_control::workflow_model::{
            WorkflowInput, WorkflowInterface, WorkflowIr, WorkflowSpec, WorkflowValueType,
        };
        let workflows = ["first", "second"]
            .into_iter()
            .map(|name| DiscoveredWorkflow {
                workflow_key: format!("workflows.py:{name}"),
                name: name.to_string(),
                description: None,
                language: "python".to_string(),
                spec: WorkflowSpec {
                    interface: WorkflowInterface {
                        inputs: vec![WorkflowInput {
                            name: name.to_string(),
                            value_type: WorkflowValueType::Any,
                            required: true,
                            default_value: None,
                            description: None,
                            validation_schema: None,
                        }],
                        outputs: vec![],
                    },
                    ir: WorkflowIr {
                        nodes: vec![],
                        outputs: vec![],
                    },
                },
            })
            .collect();
        let mut snapshot = empty_snapshot();
        snapshot.registry =
            BlockRegistry::try_new(REGISTRY_REVISION_V2, vec![], workflows).unwrap();
        let source = attachment_source_projection(
            uuid::Uuid::new_v4(),
            uuid::Uuid::new_v4(),
            None,
            Some("https://example.test/repo.git"),
            Some("main"),
            Some("abc123"),
            false,
            "ready",
            None,
        );
        let inventory = super::super::inspection::inspect_discovery(
            "workspace",
            &source,
            &snapshot,
            &json!({"view": "workflows"}),
        )
        .unwrap();
        assert_eq!(inventory["total"], 2);
        assert!(inventory["data"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row.get("graph").is_none()));
        let selected = super::super::inspection::inspect_discovery("workspace", &source, &snapshot,
            &json!({"view": "graph", "workflow_key": "workflows.py:second", "path": "/interface_inputs"})).unwrap();
        athena_core_control::validate_session_tool_output("athena_get_discovery", &selected)
            .unwrap();
        assert_eq!(selected["workflow_key"], "workflows.py:second");
        assert_eq!(selected["data"][0]["name"], "second");
        let browser = build_discovery_response(
            "workspace",
            &[SourceRow {
                inspectors: Vec::new(),
                source,
                snapshot: Some(snapshot),
                presentation_issues: vec![],
            }],
        );
        assert_eq!(
            selected["data"],
            browser["registry"]["workflows"][1]["graph"]["interface_inputs"]
        );
    }

    #[test]
    fn availability_labels_remain_presentation_owned() {
        assert_eq!(
            availability_label("effective_published"),
            "published snapshot"
        );
        assert_eq!(availability_tone("ready"), "active");
        assert_eq!(availability_tone("unpublished"), "attention");
    }

    #[test]
    fn stored_lists_have_bounded_exact_browser_metadata() {
        let value = LogicalValue::List(vec![LogicalValue::ListRef(
            athena_core_control::logical_value::ListRef {
                execution_output_id: uuid::Uuid::new_v4(),
                item_count: u64::MAX,
            },
        )]);
        assert_eq!(
            browser_value_projection(&value).unwrap(),
            json!([
                {"kind":"stored_list", "item_count":u64::MAX.to_string()}
            ])
        );
    }

    #[test]
    fn logical_object_order_and_arbitrary_integer_precision_survive_browser_projection() {
        let value = LogicalValue::Object(vec![
            athena_core_control::logical_value::ObjectField {
                name: "z".into(),
                value: LogicalValue::Integer("100000000000000000000000000000000000000001".into()),
            },
            athena_core_control::logical_value::ObjectField {
                name: "a".into(),
                value: LogicalValue::Bool(true),
            },
        ]);
        let projected = browser_value_projection(&value).expect("browser projection");
        assert_eq!(projected.pointer("/fields/0/name"), Some(&json!("z")));
        assert_eq!(projected.pointer("/fields/1/name"), Some(&json!("a")));
        assert_eq!(
            projected.pointer("/fields/0/value"),
            Some(&json!({
                "kind": "integer",
                "decimal": "100000000000000000000000000000000000000001",
            }))
        );
    }
}
