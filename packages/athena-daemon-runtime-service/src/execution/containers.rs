mod diagnostics;
mod kubernetes;
mod kubernetes_monitor;
use super::worker_loss;
pub(super) use kubernetes::{
    observe_installation_jobs, observe_job, reconcile_launch, JobObservation,
};

use crate::attempt_diagnostics::AttemptDiagnostics;

use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use athena_proto::runtime::endpoint::v1::{
    attempt_launch, resource_allocation, AttemptAssignment, ContainerLaunch, KubernetesLaunch,
    ResourceAllocation,
};
use serde_json::{json, Map, Value};
use tokio::{io::AsyncWriteExt, process::Command};
use tokio_util::sync::CancellationToken;

use crate::{
    endpoint_runtime::EndpointApplicationError,
    execution::bundle::{materialize_code_bundle, validate_bundle_ref},
    journal::{ManagedResource, ManagedResourceIdentity, ManagedResourceKind, PendingLaunch},
    lifecycle::{AttemptIdentity, ResourceSupervisor, OWNERSHIP_LABEL},
    runner_capabilities::{verify_docker_allocation, DockerAllocation},
};

#[cfg(test)]
use super::ATHENA_WORKSPACE_ENV;

const CONTAINER_WORKSPACE: &str = "/athena/workspace";
const MONITOR_INTERVAL: Duration = Duration::from_secs(1);
const BACKEND_LAUNCH_TIMEOUT: Duration = Duration::from_secs(60);

// Callers first verify Pod ownership. Only the platform-owned materializer can
// supply a Failure here; workload container messages are not a failure contract.
fn materializer_failure(pod: &Value) -> Option<EndpointApplicationError> {
    let terminated = pod
        .pointer("/status/initContainerStatuses")?
        .as_array()?
        .iter()
        .find(|container| container["name"] == "materialize-code")?
        .pointer("/state/terminated")?;
    if terminated["exitCode"].as_i64()? == 0 {
        return None;
    }
    let failure: athena_core_control::Failure =
        serde_json::from_str(terminated["message"].as_str()?).ok()?;
    failure.validate().ok()?;
    Some(failure.into())
}

#[derive(Debug)]
struct DockerAttemptWorkspace {
    attempt_root: PathBuf,
    immutable_input: PathBuf,
    writable_workspace: PathBuf,
}

#[derive(Debug, Clone)]
pub(super) struct ContainerExecutionConfig {
    pub worker_endpoint: String,
    pub endpoint_version: String,
    pub connection_generation: u64,
    pub compute_endpoint_id: String,
    pub docker_host: Option<String>,
    pub kubernetes_namespace: String,
}

pub(super) async fn launch_docker(
    config: &ContainerExecutionConfig,
    supervisor: &ResourceSupervisor,
    assignment: &AttemptAssignment,
    cancellation: CancellationToken,
) -> Result<ManagedResource, EndpointApplicationError> {
    super::validation::require_worker_endpoint(&config.worker_endpoint)?;
    let attempt = assignment.attempt.as_ref().expect("validated assignment");
    let launch = docker_launch(assignment)?;
    let allocation = docker_allocation(assignment)?;
    verify_docker_allocation(&allocation)
        .await
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "docker_allocation_unavailable",
                error.to_string(),
            )
        })?;
    let image = exact_image(launch)?;
    let worker_command = worker_command(assignment, launch)?;
    let resource_id = attempt.dispatch_id.clone();
    let container_name = athena_core_control::kubernetes::dispatch_job_name(&attempt.dispatch_id);
    let environment = super::worker_environment::worker_environment(
        &config.worker_endpoint,
        &config.compute_endpoint_id,
        &config.endpoint_version,
        CONTAINER_WORKSPACE,
        assignment,
    );
    let docker_host = config.docker_host.as_deref().ok_or_else(|| {
        EndpointApplicationError::known_failed_precondition(
            "docker_host_missing",
            "Docker execution omitted its resolved local host",
        )
    })?;
    let attempt_root = supervisor
        .docker_dispatch_root(&attempt.dispatch_id)
        .map_err(|error| {
            EndpointApplicationError::known_invalid_argument("invalid_dispatch", error.to_string())
        })?;
    if cancellation.is_cancelled() {
        return Err(cancelled_before_launch());
    }
    // The same durable owner covers workspace preparation, the ambiguous
    // create/start interval, execution, and complete physical cleanup.
    reserve_docker_directory(&attempt_root)?;
    let pending = supervisor
        .begin_launch(
            &attempt_identity(config, assignment),
            ManagedResourceKind::Docker,
            Some(container_name.clone()),
        )
        .await
        .map_err(|error| {
            let _ = std::fs::remove_dir(&attempt_root);
            EndpointApplicationError::known_unavailable(
                "docker_launch_intent_failed",
                error.to_string(),
            )
        })?;
    let result = async {
        let workspace = prepare_code_bundle(assignment, attempt_root, &cancellation).await?;
        let mut command = vec![
            supervisor.docker_program().to_string_lossy().into_owned(),
            "--host".to_owned(),
            docker_host.to_owned(),
            "create".to_owned(),
            "--name".to_owned(),
            container_name,
            "--label".to_owned(),
            format!("{OWNERSHIP_LABEL}={resource_id}"),
        ];
        append_docker_workspace_mounts(&mut command, &workspace);
        for name in environment.keys() {
            command.extend(["--env".to_owned(), name.clone()]);
        }
        append_docker_resource_flags(
            &mut command,
            assignment
                .resource_allocation
                .as_ref()
                .expect("validated allocation"),
        );
        if !allocation.device_ids.is_empty() {
            command.extend([
                "--gpus".to_owned(),
                format!("device={}", allocation.device_ids.join(",")),
            ]);
        } else if allocation.gpu_count > 0 {
            command.extend(["--gpus".to_owned(), allocation.gpu_count.to_string()]);
        }
        append_docker_worker_command(&mut command, image, &worker_command);
        let output = run_launch_output(
            &command,
            Some(&workspace.writable_workspace),
            &environment,
            None,
            &cancellation,
            &super::worker_environment::diagnostic_secrets(assignment),
        )
        .await?;
        let container_id = String::from_utf8_lossy(&output).trim().to_owned();
        if container_id.is_empty() {
            return Err(EndpointApplicationError::known_unavailable(
                "docker_create_failed",
                "docker create returned no container ID",
            ));
        }
        let resource = docker_resource(
            config,
            assignment,
            resource_id.clone(),
            container_id.clone(),
        );
        supervisor
            .register_resource(&resource)
            .await
            .map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "docker_journal_failed",
                    error.to_string(),
                )
            })?;
        run_launch_output(
            &[
                supervisor.docker_program().to_string_lossy().into_owned(),
                "--host".to_owned(),
                docker_host.to_owned(),
                "start".to_owned(),
                container_id,
            ],
            None,
            &BTreeMap::new(),
            None,
            &cancellation,
            &super::worker_environment::diagnostic_secrets(assignment),
        )
        .await?;
        supervisor
            .mark_launch_running(&resource.resource_id)
            .await
            .map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "docker_launch_commit_failed",
                    error.to_string(),
                )
            })?;
        Ok(resource)
    }
    .await;
    match result {
        Ok(resource) => Ok(resource),
        Err(error) => {
            cleanup_pending_launch(supervisor, &pending, "docker")
                .await
                .map_err(|mut cleanup| {
                    cleanup.message =
                        format!("{}; launch failed: {}", cleanup.message, error.message);
                    cleanup
                })?;
            Err(error)
        }
    }
}

fn append_docker_worker_command(command: &mut Vec<String>, image: String, worker: &[String]) {
    // Match Kubernetes command/args: the declared executable replaces the
    // image ENTRYPOINT, and its arguments replace CMD.
    command.extend(["--entrypoint".to_owned(), worker[0].clone(), image]);
    command.extend_from_slice(&worker[1..]);
}

fn append_docker_resource_flags(command: &mut Vec<String>, allocation: &ResourceAllocation) {
    if let Some(cpu_millis) = allocation.cpu_millis {
        command.extend(["--cpus".to_owned(), format_cpu_millis(cpu_millis)]);
    }
    if let Some(memory_bytes) = allocation.memory_bytes {
        command.extend(["--memory".to_owned(), memory_bytes.to_string()]);
    }
    if let Some(shared_memory_bytes) = allocation.shared_memory_bytes {
        command.extend(["--shm-size".to_owned(), shared_memory_bytes.to_string()]);
    }
}

fn docker_resource(
    config: &ContainerExecutionConfig,
    assignment: &AttemptAssignment,
    resource_id: String,
    container_id: String,
) -> ManagedResource {
    let attempt = assignment.attempt.as_ref().expect("validated assignment");
    ManagedResource {
        resource_id: resource_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: assignment.run_id.clone(),
                node_id: assignment.node_id.clone(),
                attempt_id: attempt.execution_attempt_id.clone(),
                dispatch_id: attempt.dispatch_id.clone(),
                compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.clone(),
            },
        },
        execution_generation: config.connection_generation,
        identity: ManagedResourceIdentity::Docker {
            docker_host: config
                .docker_host
                .clone()
                .expect("validated Docker execution host"),
            container_id,
            ownership_label: format!("{OWNERSHIP_LABEL}={resource_id}"),
        },
    }
}

async fn cleanup_pending_launch(
    supervisor: &ResourceSupervisor,
    intent: &crate::journal::LaunchIntent,
    backend: &str,
) -> Result<(), EndpointApplicationError> {
    supervisor
        .cleanup_pending_launch(&PendingLaunch {
            intent: intent.clone(),
            resource: None,
        })
        .await
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                format!("{backend}_ambiguous_launch_cleanup_failed"),
                error.to_string(),
            )
        })
}

pub(super) async fn monitor_container(
    resource: &ManagedResource,
    docker_host: Option<&str>,
    unschedulable_timeout: Option<Duration>,
    secrets: &[String],
) -> EndpointApplicationError {
    let mut evidence =
        AttemptDiagnostics::new(diagnostics::resource_description(resource), secrets);
    let error = observe_container(
        resource,
        docker_host,
        unschedulable_timeout,
        &mut evidence,
        secrets,
    )
    .await
    .err()
    .unwrap_or_else(|| worker_exited_before_completion(resource));
    diagnostics::enrich(error, resource, docker_host, secrets, evidence).await
}

async fn observe_container(
    resource: &ManagedResource,
    docker_host: Option<&str>,
    unschedulable_timeout: Option<Duration>,
    evidence: &mut AttemptDiagnostics,
    secrets: &[String],
) -> Result<(), EndpointApplicationError> {
    match &resource.identity {
        ManagedResourceIdentity::Docker { container_id, .. } => {
            let docker_host = docker_host.ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "docker_host_missing",
                    "Docker monitoring omitted its resolved local host",
                )
            })?;
            observe_docker(
                container_id,
                &resource.resource_id,
                docker_host,
                "docker",
                evidence,
                secrets,
            )
            .await
        }
        ManagedResourceIdentity::Kubernetes { .. } => {
            kubernetes_monitor::observe(resource, unschedulable_timeout, evidence, secrets).await
        }
        ManagedResourceIdentity::Process { .. } => {
            Err(EndpointApplicationError::known_invalid_argument(
                "invalid_resource",
                "process resource cannot be monitored as a container",
            ))
        }
    }
}

async fn observe_docker(
    container_id: &str,
    resource_id: &str,
    docker_host: &str,
    program: &str,
    evidence: &mut AttemptDiagnostics,
    secrets: &[String],
) -> Result<(), EndpointApplicationError> {
    let mut retry = MONITOR_INTERVAL;
    let mut last_unavailable: Option<String> = None;
    loop {
        let output = run_output(
            &[
                program.into(),
                "--host".into(),
                docker_host.into(),
                "wait".into(),
                container_id.into(),
            ],
            None,
            &BTreeMap::new(),
            None,
            secrets,
        )
        .await;
        let result = output.and_then(|data| {
            String::from_utf8_lossy(&data)
                .trim()
                .parse::<u8>()
                .map_err(|_| {
                    EndpointApplicationError::known_unavailable(
                        "docker_wait_failed",
                        "docker wait returned an invalid exit code",
                    )
                })
        });
        match result {
            Ok(code) => {
                if let Some(reason) = last_unavailable {
                    evidence.unavailable(&reason, secrets);
                }
                return if code == 0 {
                    Ok(())
                } else {
                    Err(worker_loss(
                        "docker_worker_failed",
                        format!(
                            "Docker worker exited with code {code} before reporting FinishAttempt"
                        ),
                    ))
                };
            }
            Err(error) => {
                // A failed wait alone establishes no workload outcome. Use the
                // lifecycle observer's authoritative enumeration to confirm absence.
                if matches!(
                    crate::lifecycle::observe_docker(
                        Path::new(program),
                        docker_host,
                        container_id,
                        resource_id,
                    )
                    .await,
                    Ok(None)
                ) {
                    evidence.unavailable(&error.message, secrets);
                    return Err(worker_loss(
                        "docker_resource_missing",
                        format!("Docker worker {container_id} disappeared before reporting FinishAttempt"),
                    ));
                }
                last_unavailable = Some(error.message);
                tracing::warn!(
                    container_id,
                    retry_seconds = retry.as_secs(),
                    "Docker status unavailable; retaining attempt ownership"
                );
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(Duration::from_secs(30));
            }
        }
    }
}

pub(super) fn worker_exited_before_completion(
    resource: &ManagedResource,
) -> EndpointApplicationError {
    let worker = match &resource.identity {
        ManagedResourceIdentity::Docker { .. } => "Docker worker",
        ManagedResourceIdentity::Kubernetes {
            namespace, name, ..
        } => {
            return worker_loss(
                "worker_exited_before_completion",
                format!(
                    "Kubernetes worker {namespace}/{name} exited successfully before reporting FinishAttempt"
                ),
            );
        }
        ManagedResourceIdentity::Process { .. } => "process worker",
    };
    worker_loss(
        "worker_exited_before_completion",
        format!("{worker} exited successfully before reporting FinishAttempt"),
    )
}

fn kubernetes_has_scheduled_pod(
    resource: &ManagedResource,
    pods: &Value,
) -> Result<bool, EndpointApplicationError> {
    let ManagedResourceIdentity::Kubernetes { .. } = &resource.identity else {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_resource",
            "non-Kubernetes resource cannot validate Kubernetes Pods",
        ));
    };
    let items = pods.get("items").and_then(Value::as_array).ok_or_else(|| {
        EndpointApplicationError::known_unavailable(
            "kubernetes_status_failed",
            "kubectl Pod list omitted items",
        )
    })?;
    Ok(items.iter().any(|pod| {
        owned_pod(resource, pod)
            && pod
                .pointer("/status/conditions")
                .and_then(Value::as_array)
                .is_some_and(|conditions| {
                    conditions.iter().any(|condition| {
                        condition.get("type").and_then(Value::as_str) == Some("PodScheduled")
                            && condition.get("status").and_then(Value::as_str) == Some("True")
                    })
                })
    }))
}

fn owned_pod(resource: &ManagedResource, pod: &Value) -> bool {
    let ManagedResourceIdentity::Kubernetes { uid, .. } = &resource.identity else {
        return false;
    };
    pod.pointer("/metadata/labels")
        .and_then(|v| v.get(OWNERSHIP_LABEL))
        .and_then(Value::as_str)
        == Some(resource.resource_id.as_str())
        && pod
            .pointer("/metadata/ownerReferences")
            .and_then(Value::as_array)
            .is_some_and(|owners| {
                owners.iter().any(|owner| {
                    owner["kind"] == "Job" && owner["uid"] == *uid && owner["controller"] == true
                })
            })
}

fn validate_kubernetes_job_identity(
    resource: &ManagedResource,
    job: &Value,
) -> Result<(), EndpointApplicationError> {
    let ManagedResourceIdentity::Kubernetes {
        namespace,
        name,
        uid,
        ..
    } = &resource.identity
    else {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_resource",
            "non-Kubernetes resource cannot validate a Kubernetes Job",
        ));
    };
    crate::kubernetes::validate_job_identity(job, namespace, name, Some(uid), &resource.resource_id)
        .map(|_| ())
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "kubernetes_resource_replaced",
                error.to_string(),
            )
        })
}

// Reserve the directory exclusively before recording a launch that may clean it.
// A crash in between leaves an empty directory for fresh-process reconciliation.
fn reserve_docker_directory(attempt_root: &Path) -> Result<(), EndpointApplicationError> {
    std::fs::create_dir_all(
        attempt_root
            .parent()
            .expect("attempt root has state parent"),
    )
    .map_err(|error| {
        EndpointApplicationError::known_unavailable("code_bundle_failed", error.to_string())
    })?;
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(attempt_root)
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "code_bundle_failed",
                if error.kind() == io::ErrorKind::AlreadyExists {
                    "attempt bundle workspace already exists".to_owned()
                } else {
                    error.to_string()
                },
            )
        })
}

async fn prepare_code_bundle(
    assignment: &AttemptAssignment,
    attempt_root: PathBuf,
    cancellation: &CancellationToken,
) -> Result<DockerAttemptWorkspace, EndpointApplicationError> {
    let bundle = assignment.code_bundle.as_ref().ok_or_else(|| {
        EndpointApplicationError::known_failed_precondition(
            "code_bundle_missing",
            "Docker assignment requires an immutable code bundle",
        )
    })?;
    validate_bundle_ref(bundle)?;
    let archive_path = attempt_root.join("bundle.tar.gz");
    let immutable_input = attempt_root.join("input");
    let writable_workspace = attempt_root.join("workspace");
    materialize_code_bundle(bundle, &archive_path, &immutable_input, cancellation).await?;
    copy_bundle_for_attempt(&immutable_input, &writable_workspace, cancellation).await?;
    Ok(DockerAttemptWorkspace {
        attempt_root,
        immutable_input,
        writable_workspace,
    })
}

fn append_docker_workspace_mounts(command: &mut Vec<String>, workspace: &DockerAttemptWorkspace) {
    debug_assert_eq!(
        workspace.immutable_input.parent(),
        Some(workspace.attempt_root.as_path())
    );
    debug_assert_eq!(
        workspace.writable_workspace.parent(),
        Some(workspace.attempt_root.as_path())
    );
    command.extend([
        "--mount".to_owned(),
        format!(
            "type=bind,src={},dst={CONTAINER_WORKSPACE}",
            workspace.writable_workspace.display()
        ),
        "--workdir".to_owned(),
        CONTAINER_WORKSPACE.to_owned(),
    ]);
}

async fn copy_bundle_for_attempt(
    immutable_input: &Path,
    writable_workspace: &Path,
    cancellation: &CancellationToken,
) -> Result<(), EndpointApplicationError> {
    let immutable_input = immutable_input.to_owned();
    let writable_workspace = writable_workspace.to_owned();
    let cancellation = cancellation.clone();
    tokio::task::spawn_blocking(move || {
        copy_bundle_tree(&immutable_input, &writable_workspace, &cancellation)
    })
    .await
    .map_err(|error| {
        EndpointApplicationError::known_unavailable("code_bundle_failed", error.to_string())
    })?
}

fn copy_bundle_tree(
    immutable_input: &Path,
    writable_workspace: &Path,
    cancellation: &CancellationToken,
) -> Result<(), EndpointApplicationError> {
    fs::create_dir(writable_workspace).map_err(|error| {
        EndpointApplicationError::known_unavailable("code_bundle_copy_failed", error.to_string())
    })?;
    make_container_writable(writable_workspace, true, 0)?;

    let mut pending = vec![(immutable_input.to_owned(), writable_workspace.to_owned())];
    while let Some((source_directory, destination_directory)) = pending.pop() {
        if cancellation.is_cancelled() {
            return Err(cancelled_before_launch());
        }
        let entries = fs::read_dir(&source_directory).map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "code_bundle_copy_failed",
                error.to_string(),
            )
        })?;
        for entry in entries {
            if cancellation.is_cancelled() {
                return Err(cancelled_before_launch());
            }
            let entry = entry.map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "code_bundle_copy_failed",
                    error.to_string(),
                )
            })?;
            let metadata = fs::symlink_metadata(entry.path()).map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "code_bundle_copy_failed",
                    error.to_string(),
                )
            })?;
            let destination = destination_directory.join(entry.file_name());
            if metadata.is_dir() {
                fs::create_dir(&destination).map_err(|error| {
                    EndpointApplicationError::known_unavailable(
                        "code_bundle_copy_failed",
                        error.to_string(),
                    )
                })?;
                make_container_writable(&destination, true, 0)?;
                pending.push((entry.path(), destination));
            } else if metadata.is_file() {
                fs::copy(entry.path(), &destination).map_err(|error| {
                    EndpointApplicationError::known_unavailable(
                        "code_bundle_copy_failed",
                        error.to_string(),
                    )
                })?;
                make_container_writable(&destination, false, metadata.permissions().mode())?;
            } else {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "code_bundle_copy_failed",
                    "materialized code bundle contains an unsupported filesystem entry",
                ));
            }
        }
    }
    Ok(())
}

fn make_container_writable(
    path: &Path,
    directory: bool,
    source_mode: u32,
) -> Result<(), EndpointApplicationError> {
    // The attempt root is private (0700), while the bind-mounted workspace
    // must be writable by the possibly non-root USER declared by the exact
    // runtime image. Preserve only executable bits from source files.
    let mode = if directory {
        0o777
    } else {
        0o666 | (source_mode & 0o111)
    };
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).map_err(|error| {
        EndpointApplicationError::known_unavailable("code_bundle_copy_failed", error.to_string())
    })
}

fn kubernetes_manifest(
    config: &ContainerExecutionConfig,
    assignment: &AttemptAssignment,
    launch: &ContainerLaunch,
    materializer_image: &str,
    bundle: &athena_proto::runtime::endpoint::v1::CodeBundleRef,
    resource_id: &str,
    name: &str,
    environment: &BTreeMap<String, String>,
) -> Result<Value, EndpointApplicationError> {
    let bundle_size = validate_bundle_ref(bundle)?;
    let allocation = assignment
        .resource_allocation
        .as_ref()
        .expect("validated allocation");
    let mut requests = Map::new();
    let mut limits = Map::new();
    if let Some(cpu) = allocation.cpu_millis {
        requests.insert("cpu".to_owned(), Value::String(format!("{cpu}m")));
        limits.insert("cpu".to_owned(), Value::String(format!("{cpu}m")));
    }
    if let Some(memory) = allocation.memory_bytes {
        requests.insert("memory".to_owned(), Value::String(memory.to_string()));
        limits.insert("memory".to_owned(), Value::String(memory.to_string()));
    }
    if let Some(ephemeral_storage) = allocation.ephemeral_storage_bytes {
        requests.insert(
            "ephemeral-storage".to_owned(),
            Value::String(ephemeral_storage.to_string()),
        );
        limits.insert(
            "ephemeral-storage".to_owned(),
            Value::String(ephemeral_storage.to_string()),
        );
    }
    if allocation.gpu_count > 0 {
        requests.insert(
            "nvidia.com/gpu".to_owned(),
            Value::String(allocation.gpu_count.to_string()),
        );
        limits.insert(
            "nvidia.com/gpu".to_owned(),
            Value::String(allocation.gpu_count.to_string()),
        );
    }
    let env = environment
        .iter()
        .map(|(name, value)| json!({"name": name, "value": value}))
        .collect::<Vec<_>>();
    let mut worker_command = worker_command(assignment, launch)?;
    let worker_program = worker_command.remove(0);
    let materializer_env = vec![
        json!({"name": "ATHENA_CODE_BUNDLE_URL", "value": bundle.download_url}),
        json!({"name": "ATHENA_CODE_BUNDLE_SHA256", "value": bundle.content_hash}),
        json!({"name": "ATHENA_CODE_BUNDLE_ARCHIVE_FORMAT", "value": bundle.archive_format}),
        json!({"name": "ATHENA_CODE_BUNDLE_SIZE_BYTES", "value": bundle_size.to_string()}),
    ];
    let labels = json!({
        "app.kubernetes.io/name": "athena-block-worker",
        OWNERSHIP_LABEL: resource_id,
        "dev.athena/execution-attempt-id": assignment
            .attempt
            .as_ref()
            .expect("validated assignment")
            .execution_attempt_id,
    });
    let mut worker_volume_mounts =
        vec![json!({"name": "workspace", "mountPath": CONTAINER_WORKSPACE})];
    let mut volumes = vec![
        json!({"name": "workspace", "emptyDir": {}}),
        json!({"name": "materializer-tmp", "emptyDir": {}}),
    ];
    if let Some(shared_memory) = allocation.shared_memory_bytes {
        worker_volume_mounts.push(json!({
            "name": "shared-memory",
            "mountPath": "/dev/shm",
        }));
        volumes.push(json!({
            "name": "shared-memory",
            "emptyDir": {
                "medium": "Memory",
                "sizeLimit": shared_memory.to_string(),
            },
        }));
    }
    Ok(json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": name,
            "namespace": config.kubernetes_namespace,
            "labels": labels.clone(),
        },
        "spec": {
            "backoffLimit": 0,
            "template": {
                "metadata": {"labels": labels},
                "spec": {
                    "automountServiceAccountToken": false,
                    "restartPolicy": "Never",
                    "securityContext": {
                        "fsGroup": 10001,
                        "fsGroupChangePolicy": "OnRootMismatch",
                    },
                    "initContainers": [{
                        "name": "materialize-code",
                        "image": materializer_image,
                        "imagePullPolicy": "IfNotPresent",
                        "command": ["athena"],
                        "args": ["materialize-bundle", "--destination", CONTAINER_WORKSPACE,
                            "--failure-message-path", "/tmp/athena-materializer-failure"],
                        "terminationMessagePath": "/tmp/athena-materializer-failure",
                        "terminationMessagePolicy": "File",
                        "env": materializer_env,
                        "securityContext": {
                            "allowPrivilegeEscalation": false,
                            "capabilities": {"drop": ["ALL"]},
                            "readOnlyRootFilesystem": true,
                            "runAsNonRoot": true,
                            "runAsUser": 10001,
                            "runAsGroup": 10001,
                        },
                        "volumeMounts": [
                            {"name": "workspace", "mountPath": CONTAINER_WORKSPACE},
                            {"name": "materializer-tmp", "mountPath": "/tmp"},
                        ],
                    }],
                    "containers": [{
                        "name": "worker",
                        "image": exact_image(launch)?,
                        "command": [worker_program],
                        "args": worker_command,
                        "workingDir": CONTAINER_WORKSPACE,
                        "env": env,
                        "volumeMounts": worker_volume_mounts,
                        "resources": {
                            "requests": Value::Object(requests),
                            "limits": Value::Object(limits),
                        },
                    }],
                    "volumes": volumes,
                },
            },
        },
    }))
}

fn worker_command(
    assignment: &AttemptAssignment,
    launch: &ContainerLaunch,
) -> Result<Vec<String>, EndpointApplicationError> {
    let language = assignment
        .executable
        .as_ref()
        .map(|executable| executable.language.as_str())
        .unwrap_or_default();
    let (executable, arguments) = super::worker_command(language, &launch.executable_prefix)?;
    let mut command = Vec::with_capacity(arguments.len() + 1);
    command.push(executable);
    command.extend(arguments);
    Ok(command)
}

fn exact_image(launch: &ContainerLaunch) -> Result<String, EndpointApplicationError> {
    if launch.image.is_empty() || launch.image.trim() != launch.image {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "container image must be explicit and normalized",
        ));
    }
    match launch.image_digest.as_deref() {
        Some(digest)
            if digest.len() == 71
                && digest.starts_with("sha256:")
                && digest[7..].bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            Ok(format!("{}@{}", launch.image, digest.to_ascii_lowercase()))
        }
        Some(_) => Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "container image digest must be one SHA-256 digest",
        )),
        None => Ok(launch.image.clone()),
    }
}

fn is_exact_image_reference(image: &str) -> bool {
    let Some((repository, digest)) = image.rsplit_once("@sha256:") else {
        return false;
    };
    !repository.is_empty()
        && repository.trim() == repository
        && !repository.contains('@')
        && !repository.contains(char::is_whitespace)
        && digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn docker_launch(
    assignment: &AttemptAssignment,
) -> Result<&ContainerLaunch, EndpointApplicationError> {
    let launch = assignment
        .launch
        .as_ref()
        .and_then(|launch| launch.backend.as_ref());
    match launch {
        Some(attempt_launch::Backend::Docker(launch)) => Ok(launch),
        _ => Err(EndpointApplicationError::known_failed_precondition(
            "backend_mismatch",
            "Docker launch does not match its backend",
        )),
    }
}

fn kubernetes_launch(
    assignment: &AttemptAssignment,
) -> Result<(&ContainerLaunch, &str), EndpointApplicationError> {
    let Some(attempt_launch::Backend::Kubernetes(KubernetesLaunch {
        worker,
        materializer_image,
    })) = assignment
        .launch
        .as_ref()
        .and_then(|launch| launch.backend.as_ref())
    else {
        return Err(EndpointApplicationError::known_failed_precondition(
            "backend_mismatch",
            "Kubernetes launch does not match its backend",
        ));
    };
    let worker = worker.as_ref().ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "Kubernetes launch omitted its worker container",
        )
    })?;
    if !is_exact_image_reference(materializer_image) {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "Kubernetes materializer image must be an immutable image digest",
        ));
    }
    Ok((worker, materializer_image))
}

fn docker_allocation(
    assignment: &AttemptAssignment,
) -> Result<DockerAllocation, EndpointApplicationError> {
    let allocation = assignment
        .resource_allocation
        .as_ref()
        .expect("validated allocation");
    let resource_allocation::Backend::Docker(docker) =
        allocation.backend.as_ref().expect("validated allocation")
    else {
        unreachable!("validated Docker allocation")
    };
    Ok(DockerAllocation {
        gpu_count: allocation.gpu_count,
        device_ids: docker.gpu_device_ids.clone(),
    })
}

async fn run_launch_output(
    command: &[String],
    working_directory: Option<&Path>,
    environment: &BTreeMap<String, String>,
    stdin: Option<Vec<u8>>,
    cancellation: &CancellationToken,
    secrets: &[String],
) -> Result<Vec<u8>, EndpointApplicationError> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(cancelled_before_launch()),
        result = tokio::time::timeout(
            BACKEND_LAUNCH_TIMEOUT,
            run_output(command, working_directory, environment, stdin, secrets),
        ) => {
            result.map_err(|_| {
                EndpointApplicationError::known_unavailable(
                    "backend_command_timeout",
                    "backend launch command timed out",
                )
            })?
        }
    }
}

// Full Kubernetes Job responses include pod configuration and environment values.
// Keep this protocol bound independent of the 64 KiB diagnostic excerpt budget.
const BACKEND_RESPONSE_LIMIT: usize = 4 * 1024 * 1024;

async fn run_output(
    command: &[String],
    working_directory: Option<&Path>,
    environment: &BTreeMap<String, String>,
    stdin: Option<Vec<u8>>,
    secrets: &[String],
) -> Result<Vec<u8>, EndpointApplicationError> {
    let (program, arguments) = command.split_first().ok_or_else(|| {
        EndpointApplicationError::known_failed_precondition(
            "backend_command_failed",
            "backend command is empty",
        )
    })?;
    let mut process = Command::new(program);
    process
        .args(arguments)
        .env_clear()
        .envs(crate::process_environment::host_tool_environment())
        .envs(environment)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(directory) = working_directory {
        process.current_dir(directory);
    }
    let mut child = process.spawn().map_err(|error| {
        EndpointApplicationError::known_unavailable(
            "backend_command_failed",
            format!("{program} could not start: {error}"),
        )
    })?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let mut input = child.stdin.take();
    let write = async move {
        if let (Some(input), Some(bytes)) = (input.as_mut(), stdin) {
            input.write_all(&bytes).await?;
        }
        drop(input);
        Ok::<_, io::Error>(())
    };
    let (stdout, stderr, status, ()) = tokio::try_join!(
        diagnostics::read_bounded(
            stdout,
            diagnostics::Capture::Structured(BACKEND_RESPONSE_LIMIT),
            secrets
        ),
        diagnostics::read_bounded(stderr, diagnostics::Capture::LogTail, secrets),
        child.wait(),
        write,
    )
    .map_err(|error| {
        EndpointApplicationError::known_unavailable("backend_command_failed", error.to_string())
    })?;
    if !status.success() {
        let mut evidence = AttemptDiagnostics::new(program, secrets);
        evidence.record("stderr", &String::from_utf8_lossy(&stderr), secrets);
        return Err(evidence.project(
            EndpointApplicationError::known_unavailable(
                "backend_command_failed",
                format!("{program} failed ({status})"),
            ),
            secrets,
        ));
    }
    Ok(stdout)
}

fn attempt_identity(
    config: &ContainerExecutionConfig,
    assignment: &AttemptAssignment,
) -> AttemptIdentity {
    let attempt = assignment.attempt.as_ref().expect("validated assignment");
    AttemptIdentity {
        run_id: assignment.run_id.clone(),
        node_id: assignment.node_id.clone(),
        attempt_id: attempt.execution_attempt_id.clone(),
        dispatch_id: attempt.dispatch_id.clone(),
        compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.clone(),
        execution_generation: config.connection_generation,
    }
}

fn format_cpu_millis(value: u64) -> String {
    let whole = value / 1000;
    let remainder = value % 1000;
    if remainder == 0 {
        whole.to_string()
    } else {
        format!("{whole}.{remainder:03}")
            .trim_end_matches('0')
            .to_owned()
    }
}

fn cancelled_before_launch() -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "attempt_cancelled",
        "attempt was cancelled before backend launch completed",
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "containers/docker_lifecycle_tests.rs"]
mod docker_lifecycle_tests;
