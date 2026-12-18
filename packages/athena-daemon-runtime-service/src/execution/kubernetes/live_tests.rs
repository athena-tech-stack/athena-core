//! Real Kubernetes, separate supervisor processes, fresh state on every boot.
//! Run through scripts/test-kubernetes-supervision.sh on an isolated cluster.
use super::*;
use athena_proto::runtime::endpoint::v1::{
    attempt_launch, resource_allocation, AttemptLaunch, CodeBundleRef, ContainerLaunch,
    ExecutionExecutable, KubernetesLaunch, KubernetesPlacement, KubernetesResourceAllocation,
    ResourceAllocation,
};
use prost::Message;
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
};

const CHILD: &str = "execution::kubernetes::live_tests::supervisor_child";

#[test]
fn supervisor_child() {
    let Some(plan_path) = std::env::var_os("ATHENA_K8S_TEST_PLAN") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let plan = KubernetesDispatchPlan::decode(fs::read(plan_path).unwrap().as_slice()).unwrap();
        let state = PathBuf::from(std::env::var_os("ATHENA_K8S_TEST_STATE").unwrap());
        let journal = EndpointJournal::open(&state).unwrap();
        let target = crate::kubernetes::KubernetesTarget::resolve(Path::new("kubectl"))
            .await
            .unwrap();
        let supervisor =
            ResourceSupervisor::new(journal.clone(), None).with_kubernetes_target(Some(target));
        let (events, _receiver) = watch::channel(Ok(()));
        let application = RustEndpointApplication::new(
            EndpointExecutionConfig {
                compute_endpoint_id: std::env::var("ATHENA_K8S_TEST_ENDPOINT").unwrap(),
                connection_generation: std::env::var("ATHENA_K8S_TEST_GENERATION")
                    .unwrap()
                    .parse()
                    .unwrap(),
                endpoint_version: "test".into(),
                server_endpoint: "https://control.example".into(),
                state_dir: state,
                max_inflight_attempts: 1,
                backends: [(
                    plan.attempt
                        .as_ref()
                        .unwrap()
                        .compute_endpoint_backend_id
                        .clone(),
                    BackendExecutionConfig {
                        backend: ExecutionBackend::Kubernetes,
                        lane_limit: 1,
                    },
                )]
                .into(),
                docker_host: None,
                kubernetes_namespace: plan.namespace.clone(),
            },
            None,
            journal.clone(),
            supervisor,
            EndpointRuntimeSnapshot::default(),
            events,
        )
        .unwrap();
        application
            .reconcile_kubernetes_plans(vec![plan.clone()])
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let recovered = journal.recover().await.unwrap();
                let expected = recovered.events.iter().any(|event| {
                    let event = athena_proto::runtime::endpoint::v1::AttemptEvent::decode(
                        event.event_bytes.as_slice(),
                    )
                    .unwrap();
                    if plan.cleanup {
                        matches!(
                            event.event,
                            Some(attempt_event::Event::KubernetesResourceCleaned(_))
                        )
                    } else {
                        matches!(event.event, Some(attempt_event::Event::ResourceCreated(_)))
                    }
                });
                if expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("supervisor produced a durable resource observation");
        fs::write(std::env::var_os("ATHENA_K8S_TEST_READY").unwrap(), b"ready").unwrap();
        loop {
            if plan
                .workers
                .as_ref()
                .is_some_and(|workers| !workers.block_secrets.is_empty())
            {
                let failure_path =
                    PathBuf::from(std::env::var_os("ATHENA_K8S_TEST_READY").unwrap())
                        .with_extension("failure.pb");
                if !failure_path.exists() {
                    for event in journal.recover().await.unwrap().events {
                        let event = athena_proto::runtime::endpoint::v1::AttemptEvent::decode(
                            event.event_bytes.as_slice(),
                        )
                        .unwrap();
                        if let Some(attempt_event::Event::Failed(failed)) = event.event {
                            fs::write(&failure_path, failed.failure.unwrap().encode_to_vec())
                                .unwrap();
                        }
                    }
                }
            }
            if Path::new(&std::env::var("ATHENA_K8S_TEST_DRAIN").unwrap()).exists() {
                application
                    .begin_drain(Duration::from_secs(3))
                    .await
                    .unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
}

struct Supervisor {
    child: Child,
    ready: PathBuf,
    drain: PathBuf,
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn supervisor(
    root: &Path,
    plan: &KubernetesDispatchPlan,
    endpoint: &str,
    generation: u32,
    crash: bool,
) -> Supervisor {
    let directory = root.join(generation.to_string());
    fs::create_dir_all(&directory).unwrap();
    let input = directory.join("plan.pb");
    fs::write(&input, plan.encode_to_vec()).unwrap();
    let ready = directory.join("ready");
    let drain = directory.join("drain");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", CHILD, "--nocapture"])
        .env("ATHENA_K8S_TEST_PLAN", input)
        .env("ATHENA_K8S_TEST_STATE", directory.join("state"))
        .env("ATHENA_K8S_TEST_ENDPOINT", endpoint)
        .env("ATHENA_K8S_TEST_GENERATION", generation.to_string())
        .env("ATHENA_K8S_TEST_READY", &ready)
        .env("ATHENA_K8S_TEST_DRAIN", &drain)
        .stdout(Stdio::from(
            fs::File::create(directory.join("stdout.log")).unwrap(),
        ))
        .stderr(Stdio::from(
            fs::File::create(directory.join("stderr.log")).unwrap(),
        ));
    if crash {
        command.env("ATHENA_K8S_TEST_CRASH_AFTER_CREATE", "1");
    }
    Supervisor {
        child: command.spawn().unwrap(),
        ready,
        drain,
    }
}

async fn wait_for(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(90), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("Kubernetes acceptance condition reached");
}

fn kubectl(args: &[&str]) -> std::process::Output {
    Command::new("kubectl")
        .arg("--request-timeout=10s")
        .args(args)
        .output()
        .unwrap()
}

fn object(args: &[&str]) -> Value {
    let output = kubectl(args);
    assert!(
        output.status.success(),
        "kubectl failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn progress(namespace: &str, job: &str) -> u64 {
    let output = kubectl(&[
        "exec",
        "-n",
        namespace,
        &format!("job/{job}"),
        "-c",
        "worker",
        "--",
        "cat",
        "/athena/workspace/progress",
    ]);
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the isolated kind cluster and fixture image from scripts/test-kubernetes-supervision.sh"]
async fn live_kubernetes_survives_create_crash_replacement_and_cancelled_supervisor_outage() {
    let image = std::env::var("ATHENA_K8S_TEST_IMAGE").expect("fixture image by digest");
    let namespace = std::env::var("ATHENA_K8S_TEST_NAMESPACE").expect("isolated namespace");
    let target = crate::kubernetes::KubernetesTarget::resolve(Path::new("kubectl"))
        .await
        .unwrap();
    let directory = match std::env::var_os("ATHENA_K8S_TEST_EVIDENCE") {
        Some(path) => tempfile::tempdir_in(path).unwrap(),
        None => tempfile::tempdir().unwrap(),
    };
    // Preserve child-process logs for CI failure diagnosis when requested.
    let directory_path = if std::env::var_os("ATHENA_K8S_TEST_EVIDENCE").is_some() {
        directory.keep()
    } else {
        directory.path().to_path_buf()
    };
    let endpoint = Uuid::new_v4().to_string();
    let dispatch = Uuid::new_v4().to_string();
    let fence = AttemptFence {
        execution_attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: dispatch.clone(),
        dispatch_token: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
    };
    assert!(kubectl(&[
        "create",
        "secret",
        "generic",
        "database",
        "-n",
        &namespace,
        "--from-literal=password=fixture-password",
        "--from-literal=certificate=fixture-certificate"
    ])
    .status
    .success());
    assert!(kubectl(&[
        "create",
        "configmap",
        "application",
        "-n",
        &namespace,
        "--from-literal=url=https://service.example",
        "--from-literal=settings=fixture-settings"
    ])
    .status
    .success());
    use athena_proto::runtime::endpoint::v1 as pb;
    let workers = pb::KubernetesWorkerConfiguration {
        env: vec![
            pb::KubernetesEnvironmentVariable {
                name: "LOG_LEVEL".into(),
                source: Some(pb::kubernetes_environment_variable::Source::Value(
                    "info".into(),
                )),
            },
            pb::KubernetesEnvironmentVariable {
                name: "REGION".into(),
                source: Some(pb::kubernetes_environment_variable::Source::Value(
                    "east".into(),
                )),
            },
            pb::KubernetesEnvironmentVariable {
                name: "SERVICE_URL".into(),
                source: Some(
                    pb::kubernetes_environment_variable::Source::ConfigMapKeyRef(
                        pb::KubernetesKeyReference {
                            name: "application".into(),
                            key: "url".into(),
                        },
                    ),
                ),
            },
        ],
        block_secrets: vec![
            pb::KubernetesBlockSecret {
                logical_name: "PASSWORD".into(),
                secret_name: "database".into(),
                secret_key: "password".into(),
                as_env: Some("DB_PASSWORD".into()),
                mount_path: None,
            },
            pb::KubernetesBlockSecret {
                logical_name: "CERTIFICATE".into(),
                secret_name: "database".into(),
                secret_key: "certificate".into(),
                as_env: None,
                mount_path: Some("/etc/application/certificate".into()),
            },
        ],
        config_files: vec![pb::KubernetesConfigFile {
            config_map_name: "application".into(),
            config_map_key: "settings".into(),
            mount_path: "/etc/application/settings".into(),
        }],
        service_account_name: None,
        image_pull_secrets: vec![],
    };
    let assignment = AttemptAssignment {
        attempt: Some(fence.clone()), backend: ProtoExecutionBackend::Kubernetes as i32,
        run_id: Uuid::new_v4().to_string(), node_id: "counter".into(),
        code_ref: Some(athena_proto::workflow::v1::CodeRef { repo_url: "https://example.com/fixture.git".into(), commit_sha: "a".repeat(40) }),
        executable: Some(ExecutionExecutable { kind: "block".into(), file_path: "counter.py".into(), entrypoint: "counter".into(), language: "python".into() }),
        resource_allocation: Some(ResourceAllocation {
            cpu_millis: Some(100), memory_bytes: Some(32 * 1024 * 1024),
            backend: Some(resource_allocation::Backend::Kubernetes(KubernetesResourceAllocation::default())), ..Default::default()
        }),
        launch: Some(AttemptLaunch { backend: Some(attempt_launch::Backend::Kubernetes(KubernetesLaunch {
            materializer_image: image.clone(),
            worker: Some(ContainerLaunch { image: image.clone(), image_digest: None,
                executable_prefix: vec!["sh".into(), "-c".into(), r#"set -eu; test "$LOG_LEVEL" = authored; test "$REGION" = east; test "$SERVICE_URL" = https://service.example; test "$DB_PASSWORD" = fixture-password; test "$(cat /etc/application/certificate)" = fixture-certificate; test "$(cat /etc/application/settings)" = fixture-settings; i=0; while true; do i=$((i+1)); echo $i > /athena/workspace/progress; sleep 1; done"#.into()] }),
        })) }),
        code_bundle: Some(CodeBundleRef { bundle_id: Uuid::new_v4().to_string(), storage_key: "fixture".into(), content_hash: "a".repeat(64), size_bytes: Some(1), download_url: "https://bundles.example/fixture".into(), archive_format: "tar.gz".into() }),
        runner_reconnect_grace_seconds: Some(300),
        secret_names: vec!["PASSWORD".into(), "CERTIFICATE".into()],
        environment: vec![pb::ExecutionEnvironmentVariable {name:"LOG_LEVEL".into(),value:"authored".into(),sensitive:false}],
        ..Default::default()
    };
    let mut plan = KubernetesDispatchPlan {
        attempt: Some(fence),
        cluster: target.server.clone(),
        namespace: namespace.clone(),
        job_name: athena_core_control::kubernetes::dispatch_job_name(&dispatch),
        assignment: Some(assignment),
        placement: Some(KubernetesPlacement::default()),
        workers: Some(workers),
        ..Default::default()
    };
    let initial_plan = plan.clone();
    // Crash before the UID/resource acknowledgement is journaled. The next
    // supervisor receives the original launch intent with no observed UID.
    let mut first = supervisor(&directory_path, &plan, &endpoint, 1, true);
    wait_for(|| first.child.try_wait().unwrap().is_some()).await;
    assert_eq!(first.child.wait().unwrap().code(), Some(88));
    let original = object(&["get", "job", &plan.job_name, "-n", &namespace, "-o", "json"]);
    let uid = original["metadata"]["uid"].as_str().unwrap().to_owned();
    let (inventory, _) =
        containers::observe_installation_jobs(&target, &namespace, &endpoint, None)
            .await
            .unwrap();
    assert_eq!(inventory.len(), 1);
    assert_eq!(inventory[0].dispatch_id, dispatch);
    assert_eq!(inventory[0].resource.uid, uid);
    let second = supervisor(&directory_path, &plan, &endpoint, 2, false);
    wait_for(|| second.ready.exists()).await;
    wait_for(|| progress(&namespace, &plan.job_name) > 0).await;
    let before = progress(&namespace, &plan.job_name);
    let pods = object(&[
        "get",
        "pods",
        "-n",
        &namespace,
        "-l",
        &format!("job-name={}", plan.job_name),
        "-o",
        "json",
    ]);
    let pod_uid = pods["items"][0]["metadata"]["uid"].clone();
    drop(second); // SIGKILL, with no shutdown handler and no shared local state.
    wait_for(|| progress(&namespace, &plan.job_name) > before + 1).await;
    plan.job_uid = Some(uid.clone());
    let mut third = supervisor(&directory_path, &plan, &endpoint, 3, false);
    wait_for(|| third.ready.exists()).await;
    let adopted = object(&["get", "job", &plan.job_name, "-n", &namespace, "-o", "json"]);
    assert_eq!(adopted["metadata"]["uid"], uid);
    assert_eq!(adopted["spec"]["template"], original["spec"]["template"]);
    let pods = object(&[
        "get",
        "pods",
        "-n",
        &namespace,
        "-l",
        &format!("job-name={}", plan.job_name),
        "-o",
        "json",
    ]);
    assert_eq!(pods["items"].as_array().unwrap().len(), 1);
    assert_eq!(pods["items"][0]["metadata"]["uid"], pod_uid);
    fs::write(&third.drain, b"drain").unwrap();
    wait_for(|| third.child.try_wait().unwrap().is_some()).await;
    assert!(third.child.wait().unwrap().success());
    let before = progress(&namespace, &plan.job_name);
    wait_for(|| progress(&namespace, &plan.job_name) > before).await;
    // Cancellation is durable while no supervisor exists. Cleanup is repeated
    // after losing its acknowledgement, with a fresh local state directory.
    plan.cleanup = true;
    plan.assignment = None;
    for generation in [4, 5] {
        let cleanup = supervisor(&directory_path, &plan, &endpoint, generation, false);
        wait_for(|| cleanup.ready.exists()).await;
        drop(cleanup);
        let jobs = object(&[
            "get",
            "jobs",
            "-n",
            &namespace,
            "-l",
            &format!("dev.athena/resource-id={dispatch}"),
            "-o",
            "json",
        ]);
        assert!(jobs["items"].as_array().unwrap().is_empty());
    }
    println!("same dispatch {dispatch}, Job UID {uid}, Pod UID {pod_uid}; progress survived create-crash, SIGKILL and graceful shutdown; exact cleanup replayed");

    // Verify both absent objects and absent keys for all native delivery modes.
    for case in 0..8 {
        let mut missing = initial_plan.clone();
        let missing_dispatch = Uuid::new_v4().to_string();
        let fence = missing.attempt.as_mut().unwrap();
        fence.dispatch_id = missing_dispatch.clone();
        fence.execution_attempt_id = Uuid::new_v4().to_string();
        missing.job_name = athena_core_control::kubernetes::dispatch_job_name(&missing_dispatch);
        missing.assignment.as_mut().unwrap().attempt = missing.attempt.clone();
        let workers = missing.workers.as_mut().unwrap();
        let name = format!("missing-{missing_dispatch}");
        match case / 2 {
            0 => {
                let source = &mut workers.block_secrets[0];
                if case % 2 == 0 {
                    source.secret_name = name;
                } else {
                    source.secret_key = name;
                }
            }
            1 => {
                let source = &mut workers.block_secrets[1];
                if case % 2 == 0 {
                    source.secret_name = name;
                } else {
                    source.secret_key = name;
                }
            }
            2 => {
                let Some(pb::kubernetes_environment_variable::Source::ConfigMapKeyRef(source)) =
                    &mut workers.env[2].source
                else {
                    unreachable!()
                };
                if case % 2 == 0 {
                    source.name = name;
                } else {
                    source.key = name;
                }
            }
            _ => {
                let source = &mut workers.config_files[0];
                if case % 2 == 0 {
                    source.config_map_name = name;
                } else {
                    source.config_map_key = name;
                }
            }
        }
        let missing_supervisor =
            supervisor(&directory_path, &missing, &endpoint, 6 + case * 2, false);
        wait_for(|| missing_supervisor.ready.exists()).await;
        let failure_path = missing_supervisor.ready.with_extension("failure.pb");
        wait_for(|| failure_path.exists()).await;
        let failure =
            athena_proto::common::v1::Failure::decode(fs::read(failure_path).unwrap().as_slice())
                .unwrap();
        assert_eq!(failure.code, "kubernetes_worker_configuration_invalid");
        assert!(!failure.retryable);
        assert_eq!(progress(&namespace, &missing.job_name), 0);
        drop(missing_supervisor);
        let job = object(&[
            "get",
            "job",
            &missing.job_name,
            "-n",
            &namespace,
            "-o",
            "json",
        ]);
        missing.job_uid = Some(job["metadata"]["uid"].as_str().unwrap().into());
        missing.cleanup = true;
        missing.assignment = None;
        let cleanup = supervisor(&directory_path, &missing, &endpoint, 7 + case * 2, false);
        wait_for(|| cleanup.ready.exists()).await;
        println!("missing native configuration case {case} failed before execution and retained exact cleanup ownership");
    }
}
