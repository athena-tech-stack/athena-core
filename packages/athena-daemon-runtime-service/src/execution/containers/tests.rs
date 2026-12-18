use athena_proto::runtime::{
    block::v1::BlockWorkerProtocolRevision,
    endpoint::v1::{
        resource_allocation, AttemptFence, CodeBundleRef, ExecutionExecutable,
        KubernetesResourceAllocation, ResourceAllocation,
    },
};
use tempfile::TempDir;
use uuid::Uuid;

use super::*;

#[tokio::test]
async fn failed_launch_without_stderr_remains_replayable() {
    use athena_proto::runtime::endpoint::v1::{attempt_event, AttemptEvent};
    use prost::Message;

    for script in [
        "exit 7",
        "printf '\\t\\n ' >&2; exit 7",
        "printf ' detail\\n  second line\\n' >&2; exit 7",
    ] {
        let failure = run_launch_output(
            &["/bin/sh".into(), "-c".into(), script.into()],
            None,
            &BTreeMap::new(),
            None,
            &CancellationToken::new(),
            &[],
        )
        .await
        .unwrap_err();
        assert!(failure
            .message
            .starts_with("/bin/sh failed (exit status: 7)"));
        if script.contains("detail") {
            assert!(failure.message.ends_with("stderr: detail\n  second line"));
        }
        let event = AttemptEvent {
            event_id: Uuid::new_v4().to_string(),
            event: Some(attempt_event::Event::Failed(
                crate::failure_projection::attempt_application_failure(failure),
            )),
            ..Default::default()
        };
        let directory = TempDir::new().unwrap();
        {
            let journal = crate::journal::EndpointJournal::open(directory.path()).unwrap();
            journal
                .enqueue_event(
                    &event.event_id,
                    "digest",
                    "attempt_failed",
                    "attempt-1",
                    event.encode_to_vec(),
                )
                .await
                .unwrap();
        }
        let journal = crate::journal::EndpointJournal::open(directory.path()).unwrap();
        let recovered = journal.recover().await.unwrap();
        let replayed = AttemptEvent::decode(recovered.events[0].event_bytes.as_slice()).unwrap();
        assert_eq!(replayed, event);
        let Some(attempt_event::Event::Failed(failed)) = replayed.event else {
            panic!("expected terminal failure");
        };
        crate::failure_projection::decode_failure(failed.failure.unwrap()).unwrap();
    }
}

fn assignment() -> AttemptAssignment {
    AttemptAssignment {
        attempt: Some(AttemptFence {
            execution_attempt_id: Uuid::new_v4().to_string(),
            dispatch_id: Uuid::new_v4().to_string(),
            dispatch_token: "dispatch-token".to_owned(),
            compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        }),
        resource_allocation: Some(ResourceAllocation {
            backend: Some(resource_allocation::Backend::Kubernetes(
                KubernetesResourceAllocation {
                    accelerator_profile: None,
                },
            )),
            ..ResourceAllocation::default()
        }),
        executable: Some(ExecutionExecutable {
            kind: "sdk_block".to_owned(),
            file_path: "train.py".to_owned(),
            entrypoint: "train".to_owned(),
            language: "python".to_owned(),
        }),
        ..AttemptAssignment::default()
    }
}

fn launch(executable_prefix: &[&str]) -> ContainerLaunch {
    ContainerLaunch {
        image: "registry.example/user-runtime".to_owned(),
        image_digest: Some(format!("sha256:{}", "a".repeat(64))),
        executable_prefix: executable_prefix
            .iter()
            .map(|part| (*part).to_owned())
            .collect(),
    }
}

fn kubernetes_assignment(
    executable_prefix: &[&str],
    materializer_image: impl Into<String>,
) -> AttemptAssignment {
    let mut assignment = assignment();
    assignment.launch = Some(athena_proto::runtime::endpoint::v1::AttemptLaunch {
        backend: Some(attempt_launch::Backend::Kubernetes(KubernetesLaunch {
            worker: Some(launch(executable_prefix)),
            materializer_image: materializer_image.into(),
        })),
    });
    assignment
}

fn bundle() -> CodeBundleRef {
    CodeBundleRef {
        bundle_id: Uuid::new_v4().to_string(),
        storage_key: "bundles/code.tar.gz".to_owned(),
        content_hash: "b".repeat(64),
        size_bytes: Some(128),
        download_url: "https://storage.example/code.tar.gz?signature=one".to_owned(),
        archive_format: "tar.gz".to_owned(),
    }
}

#[test]
fn container_worker_uses_the_canonical_runtime_environment() {
    let config = ContainerExecutionConfig {
        worker_endpoint: "https://api.example".to_owned(),
        endpoint_version: "1.2.3".to_owned(),
        connection_generation: 1,
        compute_endpoint_id: Uuid::new_v4().to_string(),
        docker_host: None,
        kubernetes_namespace: "compute".to_owned(),
    };

    assert_eq!(
        crate::execution::worker_environment::worker_environment(
            &config.worker_endpoint,
            &config.compute_endpoint_id,
            &config.endpoint_version,
            CONTAINER_WORKSPACE,
            &assignment()
        )
        .get("ATHENA_BLOCK_WORKER_PROTOCOL_REVISION"),
        Some(&(BlockWorkerProtocolRevision::ExactV18 as i32).to_string()),
    );
    assert_eq!(
        crate::execution::worker_environment::worker_environment(
            &config.worker_endpoint,
            &config.compute_endpoint_id,
            &config.endpoint_version,
            CONTAINER_WORKSPACE,
            &assignment()
        )
        .get(ATHENA_WORKSPACE_ENV),
        Some(&CONTAINER_WORKSPACE.to_owned()),
    );
}

#[test]
fn kubernetes_uses_rust_materializer_and_direct_worker_argv() {
    let materializer_image = format!("registry.example/athena-endpoint@sha256:{}", "c".repeat(64));
    let assignment = kubernetes_assignment(&["uv", "run", "python"], materializer_image.clone());
    let (launch, assigned_materializer_image) =
        kubernetes_launch(&assignment).expect("Kubernetes launch");
    let config = ContainerExecutionConfig {
        worker_endpoint: "https://api.example".to_owned(),
        endpoint_version: "1.2.3".to_owned(),
        connection_generation: 1,
        compute_endpoint_id: Uuid::new_v4().to_string(),
        docker_host: None,
        kubernetes_namespace: "compute".to_owned(),
    };
    let manifest = kubernetes_manifest(
        &config,
        &assignment,
        launch,
        assigned_materializer_image,
        &bundle(),
        &Uuid::new_v4().to_string(),
        "athena-attempt",
        &crate::execution::worker_environment::worker_environment(
            &config.worker_endpoint,
            &config.compute_endpoint_id,
            &config.endpoint_version,
            CONTAINER_WORKSPACE,
            &assignment,
        ),
    )
    .expect("manifest");

    assert_eq!(
        manifest.pointer("/spec/template/spec/initContainers/0/image"),
        Some(&json!(materializer_image))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/initContainers/0/command/0"),
        Some(&json!("athena"))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/initContainers/0/args"),
        Some(&json!([
            "materialize-bundle",
            "--destination",
            "/athena/workspace",
            "--failure-message-path",
            "/tmp/athena-materializer-failure"
        ]))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/initContainers/0/terminationMessagePath"),
        Some(&json!("/tmp/athena-materializer-failure"))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/initContainers/0/terminationMessagePolicy"),
        Some(&json!("File"))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/initContainers/0/env"),
        Some(&json!([
            {
                "name": "ATHENA_CODE_BUNDLE_URL",
                "value": "https://storage.example/code.tar.gz?signature=one"
            },
            {"name": "ATHENA_CODE_BUNDLE_SHA256", "value": "b".repeat(64)},
            {"name": "ATHENA_CODE_BUNDLE_ARCHIVE_FORMAT", "value": "tar.gz"},
            {"name": "ATHENA_CODE_BUNDLE_SIZE_BYTES", "value": "128"},
        ]))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/automountServiceAccountToken"),
        Some(&json!(false))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/containers/0/command"),
        Some(&json!(["uv"]))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/containers/0/args"),
        Some(&json!(["run", "python", "-m", "athena.harness"]))
    );
    let mut docker_command = vec!["docker".to_owned(), "create".to_owned()];
    append_docker_worker_command(
        &mut docker_command,
        exact_image(launch).expect("image"),
        &worker_command(&assignment, launch).expect("worker command"),
    );
    assert_eq!(
        &docker_command[..4],
        &["docker", "create", "--entrypoint", "uv"],
    );
    assert_eq!(
        docker_command[4],
        manifest["spec"]["template"]["spec"]["containers"][0]["image"]
            .as_str()
            .expect("worker image"),
    );
    assert_eq!(
        json!(&docker_command[5..]),
        manifest["spec"]["template"]["spec"]["containers"][0]["args"],
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/containers/0/workingDir"),
        Some(&json!("/athena/workspace"))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/initContainers/0/volumeMounts/0/mountPath"),
        Some(&json!("/athena/workspace"))
    );
    assert_eq!(
        manifest.pointer("/spec/template/spec/containers/0/volumeMounts/0/mountPath"),
        Some(&json!("/athena/workspace"))
    );
    assert!(manifest
        .pointer("/spec/template/spec/containers/0/env")
        .and_then(Value::as_array)
        .is_some_and(|environment| environment.iter().any(|entry| {
            entry
                == &json!({
                    "name": "ATHENA_WORKSPACE",
                    "value": "/athena/workspace",
                })
        })));
    assert!(manifest.to_string().find("/bin/sh").is_none());
    assert!(manifest
        .pointer("/spec/template/spec/containers/0/env")
        .and_then(Value::as_array)
        .is_some_and(|environment| environment.iter().all(|entry| {
            entry.get("name").and_then(Value::as_str) != Some("ATHENA_CODE_BUNDLE_URL")
        })));
    assert_eq!(
        manifest.pointer("/spec/template/spec/containers/0/resources/requests/ephemeral-storage"),
        None
    );
    assert!(manifest
        .pointer("/spec/template/spec/volumes")
        .and_then(Value::as_array)
        .is_some_and(|volumes| volumes
            .iter()
            .all(|volume| volume.get("name") != Some(&json!("shared-memory")))));
}

#[test]
fn docker_keeps_memory_and_larger_shared_memory_independent() {
    let allocation = ResourceAllocation {
        cpu_millis: Some(1_500),
        memory_bytes: Some(4_294_967_296),
        shared_memory_bytes: Some(8_589_934_592),
        ..ResourceAllocation::default()
    };
    let mut command = Vec::new();

    append_docker_resource_flags(&mut command, &allocation);

    assert_eq!(
        command,
        [
            "--cpus",
            "1.5",
            "--memory",
            "4294967296",
            "--shm-size",
            "8589934592",
        ]
    );
}

#[test]
fn docker_projects_standalone_shared_memory_without_a_memory_limit() {
    let allocation = ResourceAllocation {
        shared_memory_bytes: Some(8_589_934_592),
        ..ResourceAllocation::default()
    };
    let mut command = Vec::new();

    append_docker_resource_flags(&mut command, &allocation);

    assert_eq!(command, ["--shm-size", "8589934592"]);
}

#[test]
fn kubernetes_projects_portable_resource_limits() {
    let mut full_assignment = kubernetes_assignment(
        &["python"],
        format!("registry.example/athena-endpoint@sha256:{}", "c".repeat(64)),
    );
    let allocation = full_assignment
        .resource_allocation
        .as_mut()
        .expect("resource allocation");
    allocation.cpu_millis = Some(1_500);
    allocation.memory_bytes = Some(4_294_967_296);
    allocation.shared_memory_bytes = Some(8_589_934_592);
    allocation.ephemeral_storage_bytes = Some(17_179_869_184);
    allocation.gpu_count = 2;
    let config = ContainerExecutionConfig {
        worker_endpoint: "https://api.example".to_owned(),
        endpoint_version: "1.2.3".to_owned(),
        connection_generation: 1,
        compute_endpoint_id: Uuid::new_v4().to_string(),
        docker_host: None,
        kubernetes_namespace: "compute".to_owned(),
    };

    let (full_launch, full_materializer_image) =
        kubernetes_launch(&full_assignment).expect("Kubernetes launch");

    let manifest = kubernetes_manifest(
        &config,
        &full_assignment,
        full_launch,
        full_materializer_image,
        &bundle(),
        &Uuid::new_v4().to_string(),
        "athena-attempt",
        &BTreeMap::new(),
    )
    .expect("manifest");

    for class in ["requests", "limits"] {
        assert_eq!(
            manifest.pointer(&format!(
                "/spec/template/spec/containers/0/resources/{class}/cpu"
            )),
            Some(&json!("1500m"))
        );
        assert_eq!(
            manifest.pointer(&format!(
                "/spec/template/spec/containers/0/resources/{class}/memory"
            )),
            Some(&json!("4294967296"))
        );
        assert_eq!(
            manifest.pointer(&format!(
                "/spec/template/spec/containers/0/resources/{class}/ephemeral-storage"
            )),
            Some(&json!("17179869184"))
        );
        assert_eq!(
            manifest.pointer(&format!(
                "/spec/template/spec/containers/0/resources/{class}/nvidia.com~1gpu"
            )),
            Some(&json!("2"))
        );
    }

    let mut shared_only_assignment = kubernetes_assignment(
        &["python"],
        format!("registry.example/athena-endpoint@sha256:{}", "c".repeat(64)),
    );
    shared_only_assignment
        .resource_allocation
        .as_mut()
        .expect("resource allocation")
        .shared_memory_bytes = Some(8_589_934_592);
    let (shared_only_launch, shared_only_materializer_image) =
        kubernetes_launch(&shared_only_assignment).expect("Kubernetes launch");
    let shared_only_manifest = kubernetes_manifest(
        &config,
        &shared_only_assignment,
        shared_only_launch,
        shared_only_materializer_image,
        &bundle(),
        &Uuid::new_v4().to_string(),
        "athena-attempt-shared-only",
        &BTreeMap::new(),
    )
    .expect("shared-memory-only manifest");
    for class in ["requests", "limits"] {
        assert_eq!(
            shared_only_manifest.pointer(&format!(
                "/spec/template/spec/containers/0/resources/{class}/memory"
            )),
            None
        );
    }
    assert!(shared_only_manifest
        .pointer("/spec/template/spec/containers/0/volumeMounts")
        .and_then(Value::as_array)
        .is_some_and(|mounts| mounts
            .iter()
            .any(|mount| { mount == &json!({"name": "shared-memory", "mountPath": "/dev/shm"}) })));
    assert!(shared_only_manifest
        .pointer("/spec/template/spec/volumes")
        .and_then(Value::as_array)
        .is_some_and(|volumes| volumes.iter().any(|volume| {
            volume
                == &json!({
                    "name": "shared-memory",
                    "emptyDir": {
                        "medium": "Memory",
                        "sizeLimit": "8589934592",
                    },
                })
        })));
}

#[test]
fn executable_without_a_typed_worker_is_not_launched() {
    let mut assignment = assignment();
    assignment.executable = Some(ExecutionExecutable {
        kind: "sdk_block".to_owned(),
        file_path: "train.other".to_owned(),
        entrypoint: "train".to_owned(),
        language: "other".to_owned(),
    });
    let error = worker_command(&assignment, &launch(&["node"]))
        .expect_err("an unsupported worker is unavailable");
    assert_eq!(error.code, "block_worker_unavailable");
}

#[test]
fn materializer_image_is_an_exact_digest() {
    assert!(is_exact_image_reference(&format!(
        "registry.example/athena@sha256:{}",
        "d".repeat(64)
    )));
    assert!(!is_exact_image_reference("registry.example/athena:latest"));
}

#[test]
fn kubernetes_assignment_requires_an_exact_materializer_image() {
    for materializer_image in [
        "registry.example/athena:latest".to_owned(),
        " registry.example/athena@sha256:".to_owned() + &"d".repeat(64),
        "registry.example/athena@sha256:short".to_owned(),
        format!("registry.example/athena@sha256:{}", "D".repeat(64)),
        format!("registry.example/athena@other@sha256:{}", "d".repeat(64)),
    ] {
        let assignment = kubernetes_assignment(&["python"], materializer_image);
        let error = kubernetes_launch(&assignment).expect_err("inexact materializer image");
        assert_eq!(error.code, "invalid_assignment");
    }
}

#[test]
fn kubernetes_assignment_requires_its_worker_container() {
    let mut assignment = kubernetes_assignment(
        &["python"],
        format!("registry.example/athena@sha256:{}", "d".repeat(64)),
    );
    let Some(attempt_launch::Backend::Kubernetes(launch)) = assignment
        .launch
        .as_mut()
        .and_then(|launch| launch.backend.as_mut())
    else {
        panic!("Kubernetes launch");
    };
    launch.worker = None;

    let error = kubernetes_launch(&assignment).expect_err("missing worker container");
    assert_eq!(error.code, "invalid_assignment");
}

#[test]
fn kubernetes_monitor_rejects_replacement_before_status() {
    let resource_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: resource_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: Uuid::new_v4().to_string(),
                dispatch_id: resource_id.clone(),
                compute_endpoint_backend_id: Uuid::new_v4().to_string(),
            },
        },
        execution_generation: 7,
        identity: ManagedResourceIdentity::Kubernetes {
            target: crate::kubernetes::KubernetesTarget {
                server: "https://cluster.example".into(),
                certificate_authority_data: None,
                tls_server_name: None,
                insecure_skip_tls_verify: false,
            },
            namespace: "compute".to_owned(),
            name: "athena-attempt".to_owned(),
            uid: "durable-uid".to_owned(),
        },
    };
    let replacement = json!({
        "kind": "Job",
        "metadata": {
            "namespace": "compute", "name": "athena-attempt",
            "uid": "replacement-uid",
            "labels": {OWNERSHIP_LABEL: resource_id},
        },
        "status": {"succeeded": 1},
    });
    let error = validate_kubernetes_job_identity(&resource, &replacement)
        .expect_err("replacement status must never be interpreted");
    assert_eq!(error.code, "kubernetes_resource_replaced");

    let wrong_owner = json!({
        "kind": "Job",
        "metadata": {
            "namespace": "compute", "name": "athena-attempt",
            "uid": "durable-uid",
            "labels": {OWNERSHIP_LABEL: "another-dispatch"},
        },
        "status": {"succeeded": 1},
    });
    assert_eq!(
        validate_kubernetes_job_identity(&resource, &wrong_owner)
            .expect_err("foreign ownership must never be interpreted")
            .code,
        "kubernetes_resource_replaced"
    );

    let owned = json!({
        "kind": "Job",
        "metadata": {
            "namespace": "compute", "name": "athena-attempt",
            "uid": "durable-uid",
            "labels": {OWNERSHIP_LABEL: resource.resource_id},
        },
        "status": {"succeeded": 1},
    });
    validate_kubernetes_job_identity(&resource, &owned).expect("exact durable identity");
}

#[test]
fn kubernetes_scheduling_uses_only_an_owned_scheduled_pod() {
    let resource_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: resource_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: Uuid::new_v4().to_string(),
                dispatch_id: resource_id.clone(),
                compute_endpoint_backend_id: Uuid::new_v4().to_string(),
            },
        },
        execution_generation: 7,
        identity: ManagedResourceIdentity::Kubernetes {
            target: crate::kubernetes::KubernetesTarget {
                server: "https://cluster.example".into(),
                certificate_authority_data: None,
                tls_server_name: None,
                insecure_skip_tls_verify: false,
            },
            namespace: "compute".to_owned(),
            name: "athena-attempt".to_owned(),
            uid: "job-uid".to_owned(),
        },
    };
    let pod = |owner: &str, status: &str| {
        json!({
            "metadata": {
                "labels": {OWNERSHIP_LABEL: resource_id},
                "ownerReferences": [{
                    "kind": "Job",
                    "uid": owner,
                    "controller": true,
                }],
            },
            "status": {
                "conditions": [{"type": "PodScheduled", "status": status}],
            },
        })
    };

    assert!(
        !kubernetes_has_scheduled_pod(&resource, &json!({"items": [pod("job-uid", "False")]}),)
            .expect("unscheduled Pod list")
    );
    assert!(!kubernetes_has_scheduled_pod(
        &resource,
        &json!({"items": [pod("foreign-job", "True")]}),
    )
    .expect("foreign Pod list"));
    assert!(
        kubernetes_has_scheduled_pod(&resource, &json!({"items": [pod("job-uid", "True")]}),)
            .expect("scheduled Pod list")
    );
}

#[test]
fn successful_container_exit_without_finish_is_retryable_worker_loss() {
    let resource_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: resource_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: Uuid::new_v4().to_string(),
                dispatch_id: resource_id,
                compute_endpoint_backend_id: Uuid::new_v4().to_string(),
            },
        },
        execution_generation: 7,
        identity: ManagedResourceIdentity::Docker {
            docker_host: "unix:///tmp/docker.sock".to_owned(),
            container_id: "container-a".to_owned(),
            ownership_label: "dev.athena/resource-id=container-a".to_owned(),
        },
    };

    let error = worker_exited_before_completion(&resource);

    assert_eq!(error.code, "worker_exited_before_completion");
    assert_eq!(error.kind, athena_core_control::FailureKind::Unavailable);
    assert!(error.retryable);
    assert_eq!(
        error.certainty,
        athena_core_control::FailureCertainty::Unknown
    );
}

#[test]
fn docker_attempt_preserves_input_and_exposes_writable_relative_outputs() {
    let root = TempDir::new().expect("attempt root");
    let attempt_root = root.path().join("attempt");
    let immutable_input = attempt_root.join("input");
    let writable_workspace = attempt_root.join("workspace");
    fs::create_dir_all(immutable_input.join("src")).expect("immutable input");
    fs::write(
        immutable_input.join("src/block.py"),
        "def block():\n    return 1\n",
    )
    .expect("source");

    copy_bundle_tree(
        &immutable_input,
        &writable_workspace,
        &CancellationToken::new(),
    )
    .expect("private writable copy");

    let relative_output = Path::new("artifacts/result.json");
    let host_output = writable_workspace.join(relative_output);
    fs::create_dir_all(host_output.parent().expect("output parent")).expect("output directory");
    fs::write(&host_output, br#"{"result":1}"#).expect("relative output");

    assert_eq!(
        fs::read_to_string(immutable_input.join("src/block.py")).expect("immutable source"),
        "def block():\n    return 1\n"
    );
    assert!(!immutable_input.join(relative_output).exists());
    assert_eq!(
        fs::read(&host_output).expect("publication-visible output"),
        br#"{"result":1}"#
    );
    assert_eq!(
        Path::new(CONTAINER_WORKSPACE).join(relative_output),
        PathBuf::from("/athena/workspace/artifacts/result.json")
    );
    assert_eq!(
        fs::metadata(&writable_workspace)
            .expect("workspace metadata")
            .permissions()
            .mode()
            & 0o777,
        0o777
    );

    let workspace = DockerAttemptWorkspace {
        attempt_root: attempt_root.clone(),
        immutable_input: immutable_input.clone(),
        writable_workspace: writable_workspace.clone(),
    };
    let mut command = Vec::new();
    append_docker_workspace_mounts(&mut command, &workspace);
    assert_eq!(
        command,
        vec![
            "--mount".to_owned(),
            format!(
                "type=bind,src={},dst={CONTAINER_WORKSPACE}",
                writable_workspace.display()
            ),
            "--workdir".to_owned(),
            CONTAINER_WORKSPACE.to_owned(),
        ]
    );
    assert!(!command
        .iter()
        .any(|argument| argument.contains("/athena-attempt")));
}

#[tokio::test]
async fn docker_observation_retries_unavailable_and_invalid_reads_until_authoritative_exit() {
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("docker");
    fs::write(
        &program,
        r#"#!/usr/bin/env python3
import sys
from pathlib import Path
if sys.argv[3] != 'wait':
    sys.exit(1)
counter = Path(__file__).with_name('count')
n = int(counter.read_text()) + 1 if counter.exists() else 1
counter.write_text(str(n))
if n == 1:
    print('daemon unavailable', file=sys.stderr)
    sys.exit(1)
print('invalid' if n == 2 else '137')
"#,
    )
    .unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
    let mut evidence = AttemptDiagnostics::default();
    let error = observe_docker(
        "container",
        "resource",
        "unix:///docker.sock",
        program.to_str().unwrap(),
        &mut evidence,
        &[],
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "docker_worker_failed");
    assert!(error.message.contains("137"));
    assert!(error.retryable);
    assert_eq!(
        error.certainty,
        athena_core_control::FailureCertainty::Unknown
    );
    assert_eq!(fs::read_to_string(dir.path().join("count")).unwrap(), "3");
    assert!(evidence
        .project(error, &[])
        .message
        .contains("invalid exit code"));
}

#[tokio::test]
async fn docker_missing_container_ends_attempt_after_authoritative_enumeration() {
    let dir = tempfile::tempdir().unwrap();
    let program = dir.path().join("docker");
    fs::write(
        &program,
        r#"#!/usr/bin/env python3
import sys
if sys.argv[3:] == ['container', 'ls', '--all', '--no-trunc', '--format', '{{json .}}']:
    sys.exit(0)
print('No such container', file=sys.stderr)
sys.exit(1)
"#,
    )
    .unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
    let mut evidence = AttemptDiagnostics::default();
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        observe_docker(
            "container",
            "resource",
            "unix:///docker.sock",
            program.to_str().unwrap(),
            &mut evidence,
            &[],
        ),
    )
    .await
    .expect("missing container must terminate")
    .unwrap_err();
    assert_eq!(error.code, "docker_resource_missing");
    assert!(error.retryable);
    assert_eq!(
        error.certainty,
        athena_core_control::FailureCertainty::Unknown
    );
}

#[tokio::test]
async fn docker_unavailable_observation_remains_cancellable_without_workload_failure() {
    let mut evidence = AttemptDiagnostics::default();
    let monitor = observe_docker(
        "container",
        "resource",
        "unix:///docker.sock",
        "/usr/bin/false",
        &mut evidence,
        &[],
    );
    assert!(tokio::time::timeout(Duration::from_millis(100), monitor)
        .await
        .is_err());
}

#[tokio::test]
async fn launch_response_accepts_large_job_json_and_enforces_protocol_bound() {
    let response = serde_json::to_vec(&serde_json::json!({
        "kind": "Job",
        "metadata": {"uid": "job-uid"},
        "spec": {"environment": "x".repeat(128 * 1024)}
    }))
    .unwrap();
    let output = run_launch_output(
        &["/bin/cat".into()],
        None,
        &BTreeMap::new(),
        Some(response.clone()),
        &CancellationToken::new(),
        &[],
    )
    .await
    .expect("large Job response must not fail a successful launch");
    assert_eq!(output, response);
    let error = run_launch_output(
        &["/bin/cat".into()],
        None,
        &BTreeMap::new(),
        Some(vec![b'x'; BACKEND_RESPONSE_LIMIT + 1]),
        &CancellationToken::new(),
        &[],
    )
    .await
    .expect_err("protocol responses remain bounded");
    assert_eq!(error.code, "backend_command_failed");
}
