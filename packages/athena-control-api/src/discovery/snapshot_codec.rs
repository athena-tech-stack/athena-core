//! Generated discovery contracts admitted into the transport-neutral core.
//!
//! This is a mechanical transport adapter. All cross-field and recursive
//! Workflow semantics are validated by `athena-core-control` before the
//! snapshot can enter the application or persistence layers.

use std::collections::BTreeMap;

use athena_core_control::{discovery_model as domain, workflow_model::WorkflowValidationMode};
use athena_proto::{discovery::v1 as discovery_pb, execution::v1 as execution_pb};

use super::DiscoveryRefreshFailure;
use crate::workflow_contract;

fn invalid(detail: impl Into<String>) -> DiscoveryRefreshFailure {
    DiscoveryRefreshFailure::invalid_response(detail)
}

fn required<T>(value: Option<T>, field: &str) -> Result<T, DiscoveryRefreshFailure> {
    value.ok_or_else(|| invalid(format!("attachment host discovery omitted {field}")))
}

fn config_ref(value: discovery_pb::ConfigRef) -> domain::ConfigRef {
    domain::ConfigRef {
        search_path: value.search_path,
        config_name: value.config_name,
        overrides: value.overrides,
    }
}

fn execution_backend(
    value: i32,
    field: &str,
) -> Result<domain::ExecutionBackend, DiscoveryRefreshFailure> {
    match execution_pb::ExecutionBackend::try_from(value).ok() {
        Some(execution_pb::ExecutionBackend::Process) => Ok(domain::ExecutionBackend::Process),
        Some(execution_pb::ExecutionBackend::Docker) => Ok(domain::ExecutionBackend::Docker),
        Some(execution_pb::ExecutionBackend::Kubernetes) => {
            Ok(domain::ExecutionBackend::Kubernetes)
        }
        _ => Err(invalid(format!("{field} is unspecified or unknown"))),
    }
}

pub(crate) fn image_spec(
    value: discovery_pb::DockerfileImageSpec,
    field: &str,
) -> Result<domain::DockerfileImageSpec, DiscoveryRefreshFailure> {
    let defaults = domain::DockerfileImageSpec::default();
    let fingerprint_mode = match value
        .fingerprint_mode
        .map(discovery_pb::ImageFingerprintMode::try_from)
    {
        None => defaults.fingerprint_mode,
        Some(Ok(discovery_pb::ImageFingerprintMode::ContextDigest)) => {
            domain::ImageFingerprintMode::ContextDigest
        }
        Some(Ok(discovery_pb::ImageFingerprintMode::Commit)) => {
            domain::ImageFingerprintMode::Commit
        }
        _ => {
            return Err(invalid(format!(
                "{field}.fingerprint_mode is unspecified or unknown"
            )))
        }
    };
    Ok(domain::DockerfileImageSpec {
        dockerfile: value.dockerfile.unwrap_or(defaults.dockerfile),
        context: value.context.unwrap_or(defaults.context),
        target: value.target,
        platform: value.platform.unwrap_or(defaults.platform),
        build_arguments: value
            .build_arguments
            .into_iter()
            .map(|value| domain::NamedString {
                name: value.name,
                value: value.value,
            })
            .collect(),
        fingerprint_mode,
        context_digest: value.context_digest,
    })
}

fn block_environment(
    value: discovery_pb::BlockEnvironment,
    field: &str,
) -> Result<domain::BlockEnvironment, DiscoveryRefreshFailure> {
    let resources = required(value.resources, &format!("{field}.resources"))?;
    Ok(domain::BlockEnvironment {
        image: value.image,
        image_spec: value
            .image_spec
            .map(|value| image_spec(value, &format!("{field}.image_spec")))
            .transpose()?,
        executable: value.executable,
        resources: domain::AuthoredResourceSpec {
            cpu: resources.cpu,
            memory: resources.memory,
            shared_memory: resources.shared_memory,
            ephemeral_storage: resources.ephemeral_storage,
            gpu: resources.gpu,
            gpu_memory: resources.gpu_memory,
            accelerator_class: resources.accelerator_class,
        },
        backends: value
            .backends
            .map(|backends| {
                backends
                    .values
                    .into_iter()
                    .enumerate()
                    .map(|(index, value)| {
                        execution_backend(value, &format!("{field}.backends[{index}]"))
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?
            .unwrap_or_else(domain::BlockEnvironment::default_backends),
        environment_variables: value
            .environment_variables
            .into_iter()
            .map(|value| domain::NamedString {
                name: value.name,
                value: value.value,
            })
            .collect(),
    })
}

fn registry(
    value: discovery_pb::BlockRegistry,
) -> Result<domain::BlockRegistry, DiscoveryRefreshFailure> {
    let blocks = value
        .blocks
        .into_iter()
        .enumerate()
        .map(|(index, block)| {
            let field = format!("registry.blocks[{index}]");
            Ok(domain::DiscoveredBlock {
                block_key: block.block_key,
                name: block.name,
                inputs: block
                    .inputs
                    .into_iter()
                    .enumerate()
                    .map(|(input_index, input)| {
                        Ok(domain::BlockInput {
                            name: input.name,
                            source_type: input.source_type,
                            value_type: workflow_contract::workflow_value_type(
                                input.value_type,
                                &format!("{field}.inputs[{input_index}].value_type"),
                            )
                            .map_err(invalid)?,
                            required: input.required.unwrap_or(true),
                        })
                    })
                    .collect::<Result<_, DiscoveryRefreshFailure>>()?,
                outputs: block.outputs,
                config_ref: block.config_ref.map(config_ref),
                secrets: block.secrets,
                environment: block_environment(
                    required(block.environment, &format!("{field}.environment"))?,
                    &format!("{field}.environment"),
                )?,
                description: block.description,
                language: block.language,
            })
        })
        .collect::<Result<_, DiscoveryRefreshFailure>>()?;
    let workflows = value
        .workflows
        .into_iter()
        .enumerate()
        .map(|(index, workflow)| {
            let field = format!("registry.workflows[{index}]");
            Ok(domain::DiscoveredWorkflow {
                workflow_key: workflow.workflow_key,
                name: workflow.name,
                spec: workflow_contract::workflow_spec(
                    required(workflow.spec, &format!("{field}.spec"))?,
                    &format!("{field}.spec"),
                    WorkflowValidationMode::Complete,
                )
                .map_err(invalid)?,
                description: workflow.description,
                language: workflow.language,
            })
        })
        .collect::<Result<_, DiscoveryRefreshFailure>>()?;
    domain::BlockRegistry::try_new(value.registry_revision, blocks, workflows).map_err(invalid)
}

fn inspector_status(
    value: i32,
    field: &str,
) -> Result<Option<domain::InspectorBuildStatus>, DiscoveryRefreshFailure> {
    match discovery_pb::InspectorBuildStatus::try_from(value).ok() {
        Some(discovery_pb::InspectorBuildStatus::Unspecified) => Ok(None),
        Some(discovery_pb::InspectorBuildStatus::Building) => {
            Ok(Some(domain::InspectorBuildStatus::Building))
        }
        Some(discovery_pb::InspectorBuildStatus::Succeeded) => {
            Ok(Some(domain::InspectorBuildStatus::Succeeded))
        }
        Some(discovery_pb::InspectorBuildStatus::Failed) => {
            Ok(Some(domain::InspectorBuildStatus::Failed))
        }
        Some(discovery_pb::InspectorBuildStatus::Skipped) => {
            Ok(Some(domain::InspectorBuildStatus::Skipped))
        }
        None => Err(invalid(format!("{field} is unknown"))),
    }
}

fn issue_stage(
    value: i32,
    field: &str,
) -> Result<domain::DiscoveryIssueStage, DiscoveryRefreshFailure> {
    match discovery_pb::DiscoveryIssueStage::try_from(value).ok() {
        Some(discovery_pb::DiscoveryIssueStage::Scanner) => {
            Ok(domain::DiscoveryIssueStage::Scanner)
        }
        Some(discovery_pb::DiscoveryIssueStage::Config) => Ok(domain::DiscoveryIssueStage::Config),
        Some(discovery_pb::DiscoveryIssueStage::AthenaYaml) => {
            Ok(domain::DiscoveryIssueStage::AthenaYaml)
        }
        _ => Err(invalid(format!("{field} is unspecified or unknown"))),
    }
}

fn issue_severity(
    value: i32,
    field: &str,
) -> Result<domain::DiscoveryIssueSeverity, DiscoveryRefreshFailure> {
    match discovery_pb::DiscoveryIssueSeverity::try_from(value).ok() {
        Some(discovery_pb::DiscoveryIssueSeverity::Warning) => {
            Ok(domain::DiscoveryIssueSeverity::Warning)
        }
        Some(discovery_pb::DiscoveryIssueSeverity::Error) => {
            Ok(domain::DiscoveryIssueSeverity::Error)
        }
        _ => Err(invalid(format!("{field} is unspecified or unknown"))),
    }
}

pub(crate) fn typed_discovery_snapshot(
    snapshot: Option<discovery_pb::DiscoverySnapshot>,
) -> Result<domain::NativeDiscoverySnapshot, DiscoveryRefreshFailure> {
    let snapshot = required(snapshot, "its canonical snapshot")?;
    let registry = registry(required(snapshot.block_registry, "its block_registry")?)?;
    let block_configs = snapshot
        .block_configs
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            Ok(domain::BlockConfigEntry {
                block_key: entry.block_key,
                config: workflow_contract::encoded_value(
                    required(entry.config, &format!("block_configs[{index}].config"))?,
                    &format!("block_configs[{index}].config"),
                )
                .map_err(invalid)?,
                is_composed: entry.is_composed,
            })
        })
        .collect::<Result<_, DiscoveryRefreshFailure>>()?;
    let inspectors = snapshot
        .inspectors
        .into_iter()
        .enumerate()
        .map(|(index, inspector)| typed_inspector_descriptor(index, inspector))
        .collect::<Result<_, DiscoveryRefreshFailure>>()?;
    let issues = snapshot
        .issues
        .into_iter()
        .enumerate()
        .map(|(index, issue)| {
            Ok(domain::DiscoveryIssue {
                stage: issue_stage(issue.stage, &format!("issues[{index}].stage"))?,
                severity: issue_severity(issue.severity, &format!("issues[{index}].severity"))?,
                message: issue.message,
                error_code: issue.error_code,
                hint: issue.hint,
                recoverable: issue.recoverable,
                language: issue.language,
                interpreter: issue.interpreter,
                file: issue.file,
                function: issue.function,
                functions: issue.functions,
                traceback: issue.traceback,
                block_key: issue.block_key,
            })
        })
        .collect::<Result<_, DiscoveryRefreshFailure>>()?;
    domain::NativeDiscoverySnapshot::try_new(
        registry,
        block_configs,
        inspectors,
        issues,
        snapshot
            .sdk_versions
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
    )
    .map_err(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn authored_registry() -> discovery_pb::BlockRegistry {
        discovery_pb::BlockRegistry {
            registry_revision: domain::REGISTRY_REVISION_V2,
            blocks: vec![discovery_pb::DiscoveredBlock {
                block_key: "blocks.py:train".into(),
                name: "Train".into(),
                language: "python".into(),
                inputs: vec![discovery_pb::BlockInput {
                    name: "value".into(),
                    source_type: "str".into(),
                    value_type: athena_proto::workflow::v1::WorkflowValueType::ControlValue.into(),
                    required: None,
                }],
                outputs: vec!["result".into()],
                environment: Some(discovery_pb::BlockEnvironment {
                    executable: vec!["python".into()],
                    resources: Some(discovery_pb::AuthoredResourceSpec::default()),
                    backends: None,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            workflows: vec![],
        }
    }

    #[test]
    fn block_admission_preserves_presence_and_explicit_optional_inputs() {
        let mut value = authored_registry();
        let admitted = registry(value.clone()).unwrap();
        assert!(admitted.blocks[0].inputs[0].required);
        assert!(admitted.blocks[0].config_ref.is_none());
        assert!(admitted.blocks[0].environment.resources.memory.is_none());

        value.blocks[0].inputs[0].required = Some(false);
        value.blocks[0]
            .environment
            .as_mut()
            .unwrap()
            .resources
            .as_mut()
            .unwrap()
            .shared_memory = Some("8Gi".into());
        let admitted = registry(value).unwrap();
        assert!(!admitted.blocks[0].inputs[0].required);
        assert!(admitted.blocks[0].environment.resources.memory.is_none());
        assert_eq!(
            admitted.blocks[0]
                .environment
                .resources
                .shared_memory
                .as_deref(),
            Some("8Gi")
        );
    }

    #[test]
    fn block_admission_resolves_omission_and_rejects_explicit_invalid_choices() {
        let mut value = authored_registry();
        value.blocks[0].environment.as_mut().unwrap().image_spec = Some(Default::default());
        let admitted = registry(value.clone()).unwrap();
        assert_eq!(
            admitted.blocks[0].environment.backends,
            vec![domain::ExecutionBackend::Process]
        );
        assert_eq!(
            admitted.blocks[0].environment.image_spec,
            Some(domain::DockerfileImageSpec::default())
        );
        value.blocks[0].environment.as_mut().unwrap().backends = Some(Default::default());
        assert!(registry(value).is_err());
        for field in ["dockerfile", "context", "platform", "fingerprint_mode"] {
            let mut spec = discovery_pb::DockerfileImageSpec::default();
            match field {
                "dockerfile" => spec.dockerfile = Some(String::new()),
                "context" => spec.context = Some(String::new()),
                "platform" => spec.platform = Some(String::new()),
                _ => spec.fingerprint_mode = Some(0),
            }
            let mut value = authored_registry();
            value.blocks[0].environment.as_mut().unwrap().image_spec = Some(spec);
            assert!(registry(value).is_err(), "{field}");
        }
    }

    #[test]
    fn block_admission_preserves_resource_quantity_boundaries() {
        for cpu in ["0.001", "1.000"] {
            let mut value = authored_registry();
            let resources = value.blocks[0]
                .environment
                .as_mut()
                .unwrap()
                .resources
                .as_mut()
                .unwrap();
            resources.cpu = Some(cpu.into());
            resources.gpu = u32::MAX;
            let admitted = registry(value).unwrap();
            assert_eq!(
                admitted.blocks[0].environment.resources.cpu.as_deref(),
                Some(cpu)
            );
            assert_eq!(admitted.blocks[0].environment.resources.gpu, u32::MAX);
        }
        for cpu in ["0.0", "0.00", "0.000"] {
            let mut value = authored_registry();
            value.blocks[0]
                .environment
                .as_mut()
                .unwrap()
                .resources
                .as_mut()
                .unwrap()
                .cpu = Some(cpu.into());
            assert!(registry(value).unwrap_err().failure.message.contains("cpu"));
        }
    }

    #[test]
    fn block_admission_rejects_invalid_authored_resources_in_rust() {
        for (resources, field) in [
            (
                discovery_pb::AuthoredResourceSpec {
                    cpu: Some("banana".into()),
                    ..Default::default()
                },
                "cpu",
            ),
            (
                discovery_pb::AuthoredResourceSpec {
                    memory: Some("banana".into()),
                    ..Default::default()
                },
                "memory",
            ),
            (
                discovery_pb::AuthoredResourceSpec {
                    memory: Some(String::new()),
                    ..Default::default()
                },
                "memory",
            ),
            (
                discovery_pb::AuthoredResourceSpec {
                    shared_memory: Some("0Gi".into()),
                    ..Default::default()
                },
                "shared_memory",
            ),
            (
                discovery_pb::AuthoredResourceSpec {
                    ephemeral_storage: Some("-1Gi".into()),
                    ..Default::default()
                },
                "ephemeral_storage",
            ),
            (
                discovery_pb::AuthoredResourceSpec {
                    gpu_memory: Some("8Gi".into()),
                    ..Default::default()
                },
                "gpu > 0",
            ),
            (
                discovery_pb::AuthoredResourceSpec {
                    gpu: 1,
                    gpu_memory: Some("8Gi".into()),
                    ..Default::default()
                },
                "accelerator_class",
            ),
        ] {
            let mut value = authored_registry();
            value.blocks[0].environment.as_mut().unwrap().resources = Some(resources);
            let failure = registry(value).unwrap_err().failure;
            assert!(
                failure.message.contains("registry.blocks[0].environment"),
                "{failure:?}"
            );
            assert!(failure.message.contains(field), "{failure:?}");
        }
    }

    #[test]
    fn block_admission_never_repairs_missing_or_invalid_declarations() {
        for field in [
            "name",
            "executable",
            "backends",
            "resources",
            "image",
            "config_name",
        ] {
            let mut value = authored_registry();
            let block = &mut value.blocks[0];
            match field {
                "name" => block.name.clear(),
                "executable" => block.environment.as_mut().unwrap().executable.clear(),
                "backends" => {
                    block.environment.as_mut().unwrap().backends = Some(Default::default())
                }
                "resources" => block.environment.as_mut().unwrap().resources = None,
                "image" => block.environment.as_mut().unwrap().image = Some(String::new()),
                "config_name" => {
                    block.config_ref = Some(discovery_pb::ConfigRef {
                        search_path: "conf".into(),
                        config_name: String::new(),
                        overrides: vec![],
                    })
                }
                _ => unreachable!(),
            }
            let failure = registry(value).unwrap_err().failure;
            assert!(failure.message.contains(field), "{failure:?}");
        }
    }

    #[test]
    fn admits_partial_snapshot_when_one_scanner_failed_before_reporting_a_version() {
        let snapshot = discovery_pb::DiscoverySnapshot {
            block_registry: Some(discovery_pb::BlockRegistry {
                registry_revision: domain::REGISTRY_REVISION_V2,
                blocks: Vec::new(),
                workflows: Vec::new(),
            }),
            issues: vec![discovery_pb::DiscoveryIssue {
                stage: discovery_pb::DiscoveryIssueStage::Scanner.into(),
                severity: discovery_pb::DiscoveryIssueSeverity::Error.into(),
                message: "Python scanner exited before its result".to_string(),
                error_code: Some("scanner_failed".to_string()),
                hint: None,
                recoverable: true,
                language: Some("python".to_string()),
                interpreter: None,
                file: None,
                function: None,
                functions: Vec::new(),
                traceback: None,
                block_key: None,
            }],
            sdk_versions: HashMap::new(),
            ..Default::default()
        };

        let admitted = typed_discovery_snapshot(Some(snapshot))
            .expect("a failed scanner diagnostic is not a discovered resource");
        assert!(admitted.sdk_versions.is_empty());
        assert_eq!(admitted.issues[0].language.as_deref(), Some("python"));
    }
}

fn typed_inspector_descriptor(
    index: usize,
    inspector: discovery_pb::InspectorDescriptor,
) -> Result<domain::InspectorDescriptor, DiscoveryRefreshFailure> {
    Ok(domain::InspectorDescriptor {
        name: inspector.name,
        display_name: inspector.display_name,
        description: inspector.description,
        path: inspector.path,
        entry: inspector.entry,
        multi_run: inspector.multi_run,
        build_status: inspector_status(
            inspector.build_status,
            &format!("inspectors[{index}].build_status"),
        )?,
        build_error: inspector.build_error,
        build_log: inspector.build_log,
        bundle_revision: inspector.bundle_revision,
    })
}

pub(crate) fn typed_inspector_catalog(
    value: discovery_pb::InspectorCatalogObservation,
) -> Result<domain::InspectorCatalog, DiscoveryRefreshFailure> {
    let catalog = domain::InspectorCatalog {
        sequence: value.sequence,
        inspectors: value
            .inspectors
            .into_iter()
            .enumerate()
            .map(|(index, inspector)| typed_inspector_descriptor(index, inspector))
            .collect::<Result<_, _>>()?,
        error: value.error,
    };
    catalog.validate().map_err(invalid)?;
    Ok(catalog)
}
