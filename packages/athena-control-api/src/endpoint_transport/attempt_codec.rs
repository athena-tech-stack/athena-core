//! Canonical conversion between durable Run/placement state and the generated
//! endpoint attempt contract.
//!
//! Domain execution identity and policy stay typed through dispatch. Persisted
//! environment and bundle documents are projected at this boundary.

use std::collections::BTreeMap;

use athena_core_control::discovery_model::ExecutionBackend as CoreExecutionBackend;
use athena_core_control::{
    resource_request_from_environment, BlockCompletion,
    ResourceAllocation as CoreResourceAllocation, RunnerCapabilities,
};
use athena_core_control_service::store::compute_endpoints::ComputeEndpointBackendRow;
use athena_proto::execution::v1::ExecutionBackend as ProtoExecutionBackend;
use athena_proto::runtime::block::v1::{block_completion, BlockCompletion as ProtoBlockCompletion};
use athena_proto::runtime::endpoint::v1::{
    attempt_launch, resource_allocation, AttemptAssignment, AttemptFence, AttemptLaunch,
    BackendCapability, CodeBundleRef, ContainerLaunch, DockerResourceAllocation,
    ExecutionEnvironmentVariable, ExecutionExecutable, KubernetesLaunch,
    KubernetesResourceAllocation, ProcessLaunch, ProcessResourceAllocation, ResourceAllocation,
    ResourceRequest, WorkAssignments,
};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::compute::{ClaimedAttemptAction, ClaimedComputeWork};

use super::EndpointSessionIdentity;

pub(super) fn decode_resource_identity(
    report: athena_proto::runtime::endpoint::v1::AttemptResourceCreated,
) -> Result<athena_core_control::BackendHandle, tonic::Status> {
    use athena_core_control::BackendHandle;
    use athena_proto::runtime::endpoint::v1::attempt_resource_created::Resource;
    let handle = match report.resource {
        Some(Resource::Process(resource)) => BackendHandle::Process {
            pid: resource.pid,
            process_start_id: resource.process_start_id,
            process_group_id: resource.process_group_id,
        },
        Some(Resource::Docker(resource)) => BackendHandle::DockerContainer {
            docker_host: resource.docker_host,
            container_id: resource.container_id,
        },
        Some(Resource::Kubernetes(resource)) => BackendHandle::KubernetesJob {
            cluster: resource.cluster,
            namespace: resource.namespace,
            name: resource.name,
            uid: resource.uid,
        },
        None => {
            return Err(tonic::Status::invalid_argument(
                "resource identity is required",
            ))
        }
    };
    handle.validate().map_err(tonic::Status::invalid_argument)?;
    Ok(handle)
}

pub(super) fn claim_declarations(
    identity: &EndpointSessionIdentity,
    persisted: &[ComputeEndpointBackendRow],
    requested_id: Option<&str>,
) -> Result<Vec<(ComputeEndpointBackendRow, RunnerCapabilities)>, tonic::Status> {
    let Some(value) = requested_id else {
        return Ok(Vec::new());
    };
    let id = parse_uuid(value, "compute_endpoint_backend_id")?;
    let row = persisted
        .iter()
        .find(|row| {
            row.id == id
                && row.compute_endpoint_id == identity.compute_endpoint_id
                && row.status == "connected"
        })
        .cloned()
        .ok_or_else(|| {
            tonic::Status::failed_precondition(format!(
                "backend {id} is not connected to this endpoint"
            ))
        })?;
    let capability = identity
        .capabilities
        .iter()
        .find(|capability| capability.compute_endpoint_backend_id == id.to_string())
        .ok_or_else(|| {
            tonic::Status::failed_precondition(format!(
                "backend {id} was not advertised by the admitted endpoint session"
            ))
        })?;
    let runner = runner_capabilities(&row, capability)?;
    Ok(vec![(row, runner)])
}

pub(super) fn runner_capabilities(
    persisted: &ComputeEndpointBackendRow,
    capability: &BackendCapability,
) -> Result<RunnerCapabilities, tonic::Status> {
    let backend = match ProtoExecutionBackend::try_from(capability.backend) {
        Ok(ProtoExecutionBackend::Process) => CoreExecutionBackend::Process,
        Ok(ProtoExecutionBackend::Docker) => CoreExecutionBackend::Docker,
        Ok(ProtoExecutionBackend::Kubernetes) => CoreExecutionBackend::Kubernetes,
        _ => {
            return Err(tonic::Status::failed_precondition(
                "unsupported execution backend",
            ))
        }
    };
    if backend != persisted.backend {
        return Err(tonic::Status::failed_precondition(
            "admitted backend capability does not match durable backend kind",
        ));
    }
    super::resource_validation::validate_resource_inventory(backend, capability.resources.as_ref())
}

pub(super) struct WorkAssignmentProjection {
    pub response: WorkAssignments,
    pub rejected: Vec<(ClaimedAttemptAction, tonic::Status)>,
}

pub(super) fn work_assignments(
    identity: &EndpointSessionIdentity,
    claimed: ClaimedComputeWork,
    mut stale_dispatch_ids: Vec<String>,
    kubernetes_materializer_image: Option<&str>,
) -> WorkAssignmentProjection {
    let mut assignments = Vec::with_capacity(claimed.actions.len());
    let mut rejected = Vec::new();
    for action in claimed.actions {
        match assignment_from_action(identity, action.clone(), kubernetes_materializer_image) {
            Ok(assignment) => assignments.push(assignment),
            Err(error) => rejected.push((action, error)),
        }
    }
    stale_dispatch_ids.extend(claimed.cancel);
    stale_dispatch_ids.sort();
    stale_dispatch_ids.dedup();
    WorkAssignmentProjection {
        response: WorkAssignments {
            assignments,
            cancel_dispatch_ids: stale_dispatch_ids,
            lease_ttl_seconds: claimed.lease_ttl_seconds,
            kubernetes_dispatches: Vec::new(),
            kubernetes_next_dispatch_id: None,
        },
        rejected,
    }
}

pub(super) fn assignment_from_action(
    identity: &EndpointSessionIdentity,
    action: ClaimedAttemptAction,
    kubernetes_materializer_image: Option<&str>,
) -> Result<AttemptAssignment, tonic::Status> {
    if action.compute_endpoint_id != identity.compute_endpoint_id
        || action.connection_generation != identity.connection_generation
    {
        return Err(tonic::Status::failed_precondition(
            "claimed attempt does not belong to the admitted endpoint generation",
        ));
    }
    let backend = proto_execution_backend(action.execution_backend);
    let code_ref = athena_proto::workflow::v1::CodeRef {
        repo_url: nonempty(action.code_ref.repo_url, "code_ref.repo_url")?,
        commit_sha: nonempty(action.code_ref.commit_sha, "code_ref.commit_sha")?,
    };
    let environment_value = &action.environment;
    let environment = object(environment_value, "environment")?;
    let request = resource_request_from_environment(environment_value).map_err(invalid)?;
    let resource_request = ResourceRequest {
        cpu_millis: request.cpu_millicores,
        memory_bytes: request.memory_bytes,
        shared_memory_bytes: request.shared_memory_bytes,
        ephemeral_storage_bytes: request.ephemeral_storage_bytes,
        gpu_count: request.gpu,
        gpu_memory_bytes: request.gpu_memory_bytes,
        accelerator_class: request.accelerator_class,
    };
    let resource_allocation = resource_allocation(
        action.execution_backend,
        action.resource_allocation.as_ref(),
        &resource_request,
    )?;
    let executable_prefix = executable_argv(environment)?;
    let executable = ExecutionExecutable {
        kind: nonempty(action.executable.kind, "executable.kind")?,
        file_path: nonempty(action.executable.file_path, "executable.file_path")?,
        entrypoint: nonempty(action.executable.entrypoint, "executable.entrypoint")?,
        language: nonempty(action.executable.language, "executable.language")?,
    };
    let launch = match backend {
        ProtoExecutionBackend::Process => {
            action
                .workspace_id
                .ok_or_else(|| invalid("process assignment requires workspace_id"))?;
            AttemptLaunch {
                backend: Some(attempt_launch::Backend::Process(ProcessLaunch {
                    executable_prefix,
                })),
            }
        }
        ProtoExecutionBackend::Docker => {
            let image = required_text(environment, "image")?;
            let (image, image_digest) = split_image_digest(image);
            AttemptLaunch {
                backend: Some(attempt_launch::Backend::Docker(ContainerLaunch {
                    image,
                    image_digest,
                    executable_prefix,
                })),
            }
        }
        ProtoExecutionBackend::Kubernetes => {
            let image = required_text(environment, "image")?;
            let (image, image_digest) = split_image_digest(image);
            let materializer_image = kubernetes_materializer_image.ok_or_else(|| {
                invalid("Kubernetes assignment requires the control-plane materializer image")
            })?;
            AttemptLaunch {
                backend: Some(attempt_launch::Backend::Kubernetes(KubernetesLaunch {
                    worker: Some(ContainerLaunch {
                        image,
                        image_digest,
                        executable_prefix,
                    }),
                    materializer_image: materializer_image.to_owned(),
                })),
            }
        }
        _ => return Err(invalid("execution backend is required")),
    };
    let environment = environment
        .get("env")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(name, value)| {
            let value = value
                .as_str()
                .ok_or_else(|| invalid(format!("environment variable {name:?} is not a string")))?;
            Ok(ExecutionEnvironmentVariable {
                name: name.clone(),
                value: value.to_owned(),
                sensitive: false,
            })
        })
        .collect::<Result<Vec<_>, tonic::Status>>()?;
    let code_bundle = action
        .code_bundle
        .as_ref()
        .map(code_bundle_ref)
        .transpose()?;
    Ok(AttemptAssignment {
        attempt: Some(AttemptFence {
            execution_attempt_id: action.execution_attempt_id.to_string(),
            dispatch_id: action.dispatch_id,
            dispatch_token: action.dispatch_token,
            compute_endpoint_backend_id: action.compute_endpoint_backend_id.to_string(),
        }),
        run_id: action.run_id.to_string(),
        node_id: action.node_id,
        workspace_id: action.workspace_id.map(|id| id.to_string()),
        backend: backend.into(),
        code_ref: Some(code_ref),
        compute_pool_name: action.compute_pool_name,
        compute_pool_id: Some(action.compute_pool_id.to_string()),
        resource_request: Some(resource_request),
        resource_allocation: Some(resource_allocation),
        executable: Some(executable),
        environment,
        launch: Some(launch),
        code_bundle,
        input_artifact_ids: action.input_artifact_ids,
        secret_names: action.secret_names,
        effective_cache_key: action.effective_cache_key,
        runner_reconnect_grace_seconds: Some(action.runner_reconnect_grace_seconds),
        max_execution_seconds: checked_optional_u32(action.max_execution_s, "max_execution_s")?,
        unschedulable_timeout_seconds: checked_optional_u32(
            action.unschedulable_timeout_s,
            "unschedulable_timeout_s",
        )?,
    })
}

fn resource_allocation(
    backend: CoreExecutionBackend,
    allocation: Option<&CoreResourceAllocation>,
    request: &ResourceRequest,
) -> Result<ResourceAllocation, tonic::Status> {
    if allocation.is_some_and(|allocation| allocation.backend() != backend) {
        return Err(invalid(
            "resource allocation backend does not match the claimed execution backend",
        ));
    }
    let cpu_millis = allocation
        .and_then(CoreResourceAllocation::cpu_millicores)
        .or(request.cpu_millis);
    let memory_bytes = allocation
        .and_then(CoreResourceAllocation::memory_bytes)
        .or(request.memory_bytes);
    let shared_memory_bytes = allocation
        .and_then(CoreResourceAllocation::shared_memory_bytes)
        .or(request.shared_memory_bytes);
    let ephemeral_storage_bytes = allocation
        .and_then(CoreResourceAllocation::ephemeral_storage_bytes)
        .or(request.ephemeral_storage_bytes);
    let gpu_count = allocation
        .map(CoreResourceAllocation::gpu)
        .unwrap_or(request.gpu_count);
    let backend = match backend {
        CoreExecutionBackend::Process => {
            resource_allocation::Backend::Process(ProcessResourceAllocation {})
        }
        CoreExecutionBackend::Docker => {
            let gpu_device_ids = allocation
                .map(CoreResourceAllocation::docker_gpu_ids)
                .unwrap_or_default()
                .to_vec();
            if u32::try_from(gpu_device_ids.len()).unwrap_or(u32::MAX) != gpu_count {
                return Err(invalid(
                    "Docker allocation must name exactly the matched number of GPU devices",
                ));
            }
            resource_allocation::Backend::Docker(DockerResourceAllocation { gpu_device_ids })
        }
        CoreExecutionBackend::Kubernetes => {
            resource_allocation::Backend::Kubernetes(KubernetesResourceAllocation {
                accelerator_profile: allocation
                    .and_then(CoreResourceAllocation::kubernetes_profile)
                    .map(str::to_owned),
            })
        }
    };
    Ok(ResourceAllocation {
        cpu_millis,
        memory_bytes,
        shared_memory_bytes,
        ephemeral_storage_bytes,
        gpu_count,
        backend: Some(backend),
    })
}

fn code_bundle_ref(value: &Value) -> Result<CodeBundleRef, tonic::Status> {
    let value = object(value, "code_bundle")?;
    let size_bytes = value
        .get("size_bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid("code_bundle.size_bytes must be an unsigned integer"))?;
    Ok(CodeBundleRef {
        bundle_id: required_text(value, "bundle_id")?.to_owned(),
        storage_key: required_text(value, "storage_key")?.to_owned(),
        content_hash: required_text(value, "content_hash")?.to_owned(),
        size_bytes: Some(size_bytes),
        download_url: required_text(value, "download_url")?.to_owned(),
        archive_format: required_text(value, "archive_format")?.to_owned(),
    })
}

fn proto_execution_backend(value: CoreExecutionBackend) -> ProtoExecutionBackend {
    match value {
        CoreExecutionBackend::Process => ProtoExecutionBackend::Process,
        CoreExecutionBackend::Docker => ProtoExecutionBackend::Docker,
        CoreExecutionBackend::Kubernetes => ProtoExecutionBackend::Kubernetes,
    }
}

fn split_image_digest(value: &str) -> (String, Option<String>) {
    match value.rsplit_once('@') {
        Some((image, digest)) if digest.starts_with("sha256:") => {
            (image.to_owned(), Some(digest.to_owned()))
        }
        _ => (value.to_owned(), None),
    }
}

pub(crate) fn decode_block_completion(
    completion: ProtoBlockCompletion,
) -> Result<BlockCompletion, tonic::Status> {
    match completion.kind {
        Some(block_completion::Kind::Outputs(outputs)) => {
            let mut decoded = BTreeMap::new();
            for output in outputs.outputs {
                let name = nonempty(output.name, "output name")?;
                let value = output
                    .value
                    .ok_or_else(|| invalid(format!("output {name:?} is missing its value")))?;
                let value =
                    crate::workflow_contract::logical_value(value, &format!("outputs.{name}"))
                        .map_err(invalid)?;
                if decoded.insert(name.clone(), value).is_some() {
                    return Err(invalid(format!("duplicate output {name:?}")));
                }
            }
            Ok(BlockCompletion::Outputs { outputs: decoded })
        }
        Some(block_completion::Kind::Expansion(expansion)) => {
            let ir = crate::workflow_contract::workflow_ir(
                expansion
                    .ir
                    .ok_or_else(|| invalid("expansion.ir is required"))?,
                "expansion.ir",
            )
            .map_err(invalid)?;
            let completion = BlockCompletion::Expansion { ir };
            completion
                .validate()
                .map_err(|error| invalid(error.to_string()))?;
            Ok(completion)
        }
        None => Err(invalid("block completion variant is required")),
    }
}

fn object<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, tonic::Status> {
    value
        .as_object()
        .ok_or_else(|| invalid(format!("{field} must be an object")))
}

fn required_text<'a>(value: &'a Map<String, Value>, field: &str) -> Result<&'a str, tonic::Status> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("{field} must be a non-empty string")))
}

fn string_array(value: &Map<String, Value>, field: &str) -> Result<Vec<String>, tonic::Status> {
    value
        .get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid(format!("{field} must contain strings")))
        })
        .collect()
}

fn executable_argv(environment: &Map<String, Value>) -> Result<Vec<String>, tonic::Status> {
    let argv = string_array(environment, "executable")?;
    if argv.is_empty() {
        return Err(invalid(
            "environment.executable must contain at least one argv string",
        ));
    }
    for part in &argv {
        nonempty(part.clone(), "environment.executable argv")?;
        if part.contains('\0') {
            return Err(invalid(
                "environment.executable argv must not contain NUL bytes",
            ));
        }
    }
    Ok(argv)
}

fn checked_optional_u32(value: Option<u64>, field: &str) -> Result<Option<u32>, tonic::Status> {
    value
        .map(|value| u32::try_from(value).map_err(|_| invalid(format!("{field} must fit in u32"))))
        .transpose()
}

fn nonempty(value: String, field: &str) -> Result<String, tonic::Status> {
    if value.trim().is_empty() || value.trim() != value {
        Err(invalid(format!(
            "{field} must be non-empty without surrounding whitespace"
        )))
    } else {
        Ok(value)
    }
}

fn parse_uuid(value: &str, field: &str) -> Result<Uuid, tonic::Status> {
    Uuid::parse_str(value.trim()).map_err(|_| invalid(format!("{field} must be a UUID")))
}

fn invalid(message: impl Into<String>) -> tonic::Status {
    tonic::Status::failed_precondition(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::value::v1 as value_pb;
    use serde_json::json;

    #[test]
    fn executable_argv_preserves_the_canonical_order() {
        let environment =
            Map::from_iter([("executable".to_owned(), json!(["uv", "run", "python"]))]);
        assert_eq!(
            executable_argv(&environment).expect("executable argv"),
            ["uv", "run", "python"]
        );
    }

    #[test]
    fn executable_argv_must_be_explicit_and_normalized() {
        for value in [json!([]), json!([""]), json!([" python"])] {
            let environment = Map::from_iter([("executable".to_owned(), value)]);
            assert!(executable_argv(&environment).is_err());
        }
    }

    #[test]
    fn code_bundle_projection_carries_its_exact_size() {
        let reference = code_bundle_ref(&json!({
            "bundle_id": Uuid::new_v4(),
            "storage_key": "bundles/source.tar.gz",
            "content_hash": "a".repeat(64),
            "size_bytes": 42,
            "download_url": "https://storage.example/source.tar.gz?signature=one",
            "archive_format": "tar.gz",
        }))
        .expect("code bundle reference");

        assert_eq!(reference.size_bytes, Some(42));
    }

    #[test]
    fn one_unprojectable_assignment_is_isolated_from_the_endpoint_stream() {
        let endpoint_id = Uuid::new_v4();
        let attempt_id = Uuid::new_v4();
        let identity = EndpointSessionIdentity {
            compute_endpoint_id: endpoint_id,
            compute_pool_id: Uuid::new_v4(),
            connection_generation: 7,
            transport_session_id: Uuid::new_v4(),
            role: athena_proto::runtime::endpoint::v1::EndpointRole::Runner,
            cancellation: tokio_util::sync::CancellationToken::new(),
            credential_expires_unix_ms: u64::MAX,
            capabilities: Vec::new(),
            worker_limit: Some(50),
            backends: Vec::new(),
            telemetry: json!({}),
        };
        let claimed = ClaimedComputeWork {
            actions: vec![ClaimedAttemptAction {
                run_id: Uuid::new_v4(),
                node_id: "broken-candidate".to_owned(),
                dispatch_id: Uuid::new_v4().to_string(),
                dispatch_token: "dispatch-capability".to_owned(),
                execution_attempt_id: attempt_id,
                compute_endpoint_id: endpoint_id,
                compute_endpoint_backend_id: Uuid::new_v4(),
                connection_generation: 7,
                workspace_id: None,
                compute_pool_name: None,
                compute_pool_id: Uuid::new_v4(),
                code_ref: athena_core_control::cross_repo::CodeRef {
                    repo_url: String::new(),
                    commit_sha: String::new(),
                },
                execution_backend: CoreExecutionBackend::Process,
                environment: json!({}),
                code_bundle: None,
                resource_allocation: None,
                executable: athena_core_control::MaterializedExecutableSpec {
                    kind: "block".into(),
                    file_path: "block.py".into(),
                    entrypoint: "run".into(),
                    language: "python".into(),
                },
                input_artifact_ids: Vec::new(),
                secret_names: Vec::new(),
                effective_cache_key: None,
                runner_reconnect_grace_seconds: 3600,
                max_execution_s: None,
                unschedulable_timeout_s: None,
            }],
            cancel: vec!["server-cancel".to_owned()],
            lease_ttl_seconds: 60,
        };

        let projection =
            work_assignments(&identity, claimed, vec!["stale-renewal".to_owned()], None);

        assert!(projection.response.assignments.is_empty());
        assert_eq!(
            projection.response.cancel_dispatch_ids,
            ["server-cancel", "stale-renewal"]
        );
        assert_eq!(projection.response.lease_ttl_seconds, 60);
        assert_eq!(projection.rejected.len(), 1);
        assert_eq!(projection.rejected[0].0.execution_attempt_id, attempt_id);
        assert_eq!(
            projection.rejected[0].1.code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[test]
    fn process_assignment_is_addressed_by_workspace_and_exact_commit() {
        let endpoint_id = Uuid::new_v4();
        let workspace_id = Uuid::new_v4();
        let commit_sha = "ab".repeat(20);
        let identity = EndpointSessionIdentity {
            compute_endpoint_id: endpoint_id,
            compute_pool_id: Uuid::new_v4(),
            connection_generation: 7,
            transport_session_id: Uuid::new_v4(),
            role: athena_proto::runtime::endpoint::v1::EndpointRole::Sync,
            cancellation: tokio_util::sync::CancellationToken::new(),
            credential_expires_unix_ms: u64::MAX,
            capabilities: Vec::new(),
            worker_limit: Some(1),
            backends: Vec::new(),
            telemetry: json!({}),
        };
        let action = ClaimedAttemptAction {
            run_id: Uuid::new_v4(),
            node_id: "evaluate".to_owned(),
            dispatch_id: Uuid::new_v4().to_string(),
            dispatch_token: "dispatch-capability".to_owned(),
            execution_attempt_id: Uuid::new_v4(),
            compute_endpoint_id: endpoint_id,
            compute_endpoint_backend_id: Uuid::new_v4(),
            connection_generation: 7,
            workspace_id: Some(workspace_id),
            compute_pool_name: None,
            compute_pool_id: Uuid::new_v4(),
            code_ref: athena_core_control::cross_repo::CodeRef {
                repo_url: "https://github.com/athena/example.git".into(),
                commit_sha: commit_sha.clone(),
            },
            execution_backend: CoreExecutionBackend::Process,
            environment: json!({"executable": ["python"], "env": {}}),
            code_bundle: None,
            resource_allocation: None,
            executable: athena_core_control::MaterializedExecutableSpec {
                kind: "block".into(),
                file_path: "workflows/evaluate.py".into(),
                entrypoint: "evaluate".into(),
                language: "python".into(),
            },
            input_artifact_ids: Vec::new(),
            secret_names: Vec::new(),
            effective_cache_key: None,
            runner_reconnect_grace_seconds: 3600,
            max_execution_s: None,
            unschedulable_timeout_s: None,
        };

        let assignment =
            assignment_from_action(&identity, action, None).expect("process assignment");
        assert_eq!(assignment.runner_reconnect_grace_seconds, Some(3600));
        let expected_workspace_id = workspace_id.to_string();

        assert_eq!(
            assignment.workspace_id.as_deref(),
            Some(expected_workspace_id.as_str())
        );
        assert_eq!(
            assignment
                .code_ref
                .as_ref()
                .map(|source| source.commit_sha.as_str()),
            Some(commit_sha.as_str())
        );
        let Some(attempt_launch::Backend::Process(process)) =
            assignment.launch.and_then(|launch| launch.backend)
        else {
            panic!("process launch");
        };
        assert_eq!(process.executable_prefix, ["python"]);
    }

    #[test]
    fn kubernetes_assignment_carries_the_platform_materializer_separately() {
        let endpoint_id = Uuid::new_v4();
        let identity = EndpointSessionIdentity {
            compute_endpoint_id: endpoint_id,
            compute_pool_id: Uuid::new_v4(),
            connection_generation: 7,
            transport_session_id: Uuid::new_v4(),
            role: athena_proto::runtime::endpoint::v1::EndpointRole::Runner,
            cancellation: tokio_util::sync::CancellationToken::new(),
            credential_expires_unix_ms: u64::MAX,
            capabilities: Vec::new(),
            worker_limit: Some(1),
            backends: Vec::new(),
            telemetry: json!({}),
        };
        let action = |backend: CoreExecutionBackend| ClaimedAttemptAction {
            run_id: Uuid::new_v4(),
            node_id: "train".to_owned(),
            dispatch_id: Uuid::new_v4().to_string(),
            dispatch_token: "dispatch-capability".to_owned(),
            execution_attempt_id: Uuid::new_v4(),
            compute_endpoint_id: endpoint_id,
            compute_endpoint_backend_id: Uuid::new_v4(),
            connection_generation: 7,
            workspace_id: None,
            compute_pool_name: None,
            compute_pool_id: Uuid::new_v4(),
            code_ref: athena_core_control::cross_repo::CodeRef {
                repo_url: "https://github.com/athena/example.git".into(),
                commit_sha: "ab".repeat(20),
            },
            execution_backend: backend,
            environment: json!({
                "image": format!("ghcr.io/athena/example@sha256:{}", "b".repeat(64)),
                "executable": ["uv", "run", "python"],
                "env": {},
            }),
            code_bundle: None,
            resource_allocation: None,
            executable: athena_core_control::MaterializedExecutableSpec {
                kind: "block".into(),
                file_path: "workflows/train.py".into(),
                entrypoint: "train".into(),
                language: "python".into(),
            },
            input_artifact_ids: Vec::new(),
            secret_names: Vec::new(),
            effective_cache_key: None,
            runner_reconnect_grace_seconds: 3600,
            max_execution_s: None,
            unschedulable_timeout_s: None,
        };
        let materializer = format!(
            "ghcr.io/athena-tech-stack/athena-compute@sha256:{}",
            "a".repeat(64)
        );

        let assignment = assignment_from_action(
            &identity,
            action(CoreExecutionBackend::Kubernetes),
            Some(materializer.as_str()),
        )
        .expect("Kubernetes assignment");
        let Some(attempt_launch::Backend::Kubernetes(kubernetes)) =
            assignment.launch.and_then(|launch| launch.backend)
        else {
            panic!("Kubernetes launch");
        };
        assert_eq!(kubernetes.materializer_image, materializer);
        let worker = kubernetes.worker.expect("worker launch");
        assert_eq!(worker.image, "ghcr.io/athena/example");
        assert_eq!(
            worker.image_digest.as_deref(),
            Some(concat!(
                "sha256:",
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
            ))
        );

        let docker = assignment_from_action(&identity, action(CoreExecutionBackend::Docker), None)
            .expect("Docker does not require the Kubernetes materializer");
        assert!(matches!(
            docker.launch.and_then(|launch| launch.backend),
            Some(attempt_launch::Backend::Docker(_))
        ));

        let error =
            assignment_from_action(&identity, action(CoreExecutionBackend::Kubernetes), None)
                .expect_err("Kubernetes assignment must have the platform materializer");
        assert_eq!(
            error.message(),
            "Kubernetes assignment requires the control-plane materializer image"
        );
    }

    #[test]
    fn completion_decodes_a_committed_upload_as_a_canonical_data_reference() {
        let upload_id = Uuid::new_v4();
        let completion = ProtoBlockCompletion {
            kind: Some(block_completion::Kind::Outputs(
                athena_proto::runtime::block::v1::BlockOutputs {
                    outputs: vec![athena_proto::runtime::block::v1::NamedBlockOutput {
                        name: "done".to_owned(),
                        value: Some(value_pb::Value {
                            kind: Some(value_pb::value::Kind::BlobRef(value_pb::BlobRef {
                                blob_id: upload_id.to_string(),
                                content_digest: "ab".repeat(32),
                                size_bytes: 4,
                                media_type: Some("application/json".to_owned()),
                                codec: Some("json".to_owned()),
                            })),
                        }),
                    }],
                },
            )),
        };

        let BlockCompletion::Outputs { outputs } =
            decode_block_completion(completion).expect("canonical completion")
        else {
            panic!("expected output completion");
        };
        assert_eq!(
            outputs["done"],
            athena_core_control::logical_value::LogicalValue::BlobRef(
                athena_core_control::logical_value::BlobRef {
                    blob_id: upload_id.to_string(),
                    content_digest: "ab".repeat(32),
                    size_bytes: 4,
                    media_type: Some("application/json".into()),
                    codec: Some("json".into()),
                }
            )
        );
    }

    #[test]
    fn expansion_decodes_directly_into_the_native_workflow_ir() {
        let completion = ProtoBlockCompletion {
            kind: Some(block_completion::Kind::Expansion(
                athena_proto::runtime::block::v1::BlockExpansion {
                    ir: Some(athena_proto::workflow::v1::WorkflowIr {
                        nodes: Vec::new(),
                        outputs: Vec::new(),
                    }),
                },
            )),
        };

        let BlockCompletion::Expansion { ir } =
            decode_block_completion(completion).expect("canonical expansion")
        else {
            panic!("expected expansion completion");
        };
        assert!(ir.nodes.is_empty());
        assert!(ir.outputs.is_empty());

        let missing_ir = ProtoBlockCompletion {
            kind: Some(block_completion::Kind::Expansion(
                athena_proto::runtime::block::v1::BlockExpansion { ir: None },
            )),
        };
        assert!(decode_block_completion(missing_ir).is_err());
    }

    #[test]
    fn assignment_allocation_preserves_attempt_storage_requirements() {
        let request = ResourceRequest {
            shared_memory_bytes: Some(4_294_967_296),
            ephemeral_storage_bytes: Some(8_589_934_592),
            ..ResourceRequest::default()
        };

        let allocation = resource_allocation(CoreExecutionBackend::Kubernetes, None, &request)
            .expect("resource allocation");

        assert_eq!(allocation.shared_memory_bytes, Some(4_294_967_296));
        assert_eq!(allocation.ephemeral_storage_bytes, Some(8_589_934_592));
    }

    #[test]
    fn assignment_projects_the_typed_durable_allocation() {
        let durable = CoreResourceAllocation::from_value(json!({
            "version": 1,
            "backend": "docker",
            "cpu_millicores": 1_500,
            "gpu": 1,
            "docker_gpu_ids": ["GPU-a"]
        }))
        .expect("durable allocation");
        let allocation = resource_allocation(
            CoreExecutionBackend::Docker,
            Some(&durable),
            &ResourceRequest::default(),
        )
        .expect("wire allocation");

        assert_eq!(allocation.cpu_millis, Some(1_500));
        assert_eq!(allocation.gpu_count, 1);
        assert!(matches!(
            allocation.backend,
            Some(resource_allocation::Backend::Docker(DockerResourceAllocation {
                gpu_device_ids
            })) if gpu_device_ids == ["GPU-a"]
        ));
        assert!(resource_allocation(
            CoreExecutionBackend::Kubernetes,
            Some(&durable),
            &ResourceRequest::default(),
        )
        .is_err());
        assert!(resource_allocation(
            CoreExecutionBackend::Docker,
            None,
            &ResourceRequest {
                gpu_count: 1,
                ..ResourceRequest::default()
            },
        )
        .is_err());
    }

    #[test]
    fn expansion_rejects_byte_backed_literals_at_transport_admission() {
        use athena_proto::workflow::v1 as workflow_pb;

        for value in [
            value_pb::Value {
                kind: Some(value_pb::value::Kind::InlineBytes(value_pb::InlineBytes {
                    data: vec![1, 2, 3],
                    media_type: None,
                })),
            },
            value_pb::Value {
                kind: Some(value_pb::value::Kind::EncodedValue(
                    value_pb::EncodedValue {
                        codec: "custom".to_string(),
                        body: Some(value_pb::encoded_value::Body::InlineBytes(vec![1, 2, 3])),
                        media_type: None,
                        schema_uri: None,
                    },
                )),
            },
        ] {
            let completion = ProtoBlockCompletion {
                kind: Some(block_completion::Kind::Expansion(
                    athena_proto::runtime::block::v1::BlockExpansion {
                        ir: Some(workflow_pb::WorkflowIr {
                            nodes: Vec::new(),
                            outputs: vec![workflow_pb::NamedValueExpression {
                                name: "result".to_string(),
                                value: Some(workflow_pb::ValueExpression {
                                    expression: Some(
                                        workflow_pb::value_expression::Expression::Literal(value),
                                    ),
                                }),
                            }],
                        }),
                    },
                )),
            };
            let error = decode_block_completion(completion)
                .expect_err("byte-backed adaptive literal must fail FinishAttempt admission");
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
            assert!(error
                .message()
                .contains("adaptive expansion indirect values must reference a durable output"));
        }
    }
}
