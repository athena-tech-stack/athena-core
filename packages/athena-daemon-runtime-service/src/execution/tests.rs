use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
};

use prost::Message;

use super::*;
use crate::endpoint_application::EndpointWorkspaceRegistration;

mod reporting;

fn test_application(
    directory: &Path,
    journal: EndpointJournal,
    supervisor: ResourceSupervisor,
) -> (
    Arc<RustEndpointApplication>,
    tokio::sync::watch::Receiver<Result<(), EndpointApplicationError>>,
) {
    test_application_with_commands(directory, journal, supervisor, None)
}

fn test_application_with_commands(
    directory: &Path,
    journal: EndpointJournal,
    supervisor: ResourceSupervisor,
    commands: Option<Arc<EndpointCommandHandler>>,
) -> (
    Arc<RustEndpointApplication>,
    tokio::sync::watch::Receiver<Result<(), EndpointApplicationError>>,
) {
    let (terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let application = RustEndpointApplication::new(
        EndpointExecutionConfig {
            compute_endpoint_id: Uuid::new_v4().to_string(),
            connection_generation: 7,
            endpoint_version: "test".to_owned(),
            server_endpoint: "https://127.0.0.1:9".to_owned(),
            state_dir: directory.to_owned(),
            max_inflight_attempts: 8,
            backends: BTreeMap::new(),
            docker_host: None,
            kubernetes_namespace: "default".to_owned(),
        },
        commands,
        journal,
        supervisor,
        EndpointRuntimeSnapshot::default(),
        terminal_tx,
    )
    .expect("endpoint application");
    (application, terminal_rx)
}

async fn persisted_event(journal: &EndpointJournal, kind: &str) -> attempt_event::Event {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = journal.recover().await.unwrap();
            if let Some(event) = snapshot
                .events
                .iter()
                .find(|event| event.event_kind == kind)
            {
                return athena_proto::runtime::endpoint::v1::AttemptEvent::decode(
                    event.event_bytes.as_slice(),
                )
                .unwrap()
                .event
                .unwrap();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("durable attempt outcome")
}

fn git(root: &Path, arguments: &[&str]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(arguments)
        .output()
        .expect("git command");
    assert!(
        output.status.success(),
        "git {:?}: {}",
        arguments,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("UTF-8 git output")
        .trim()
        .to_owned()
}

struct ExecutionWorkspaceFixture {
    commands: Arc<EndpointCommandHandler>,
    workspace_id: String,
    repo_url: String,
    commit: String,
}

fn execution_workspace(directory: &Path, journal: &EndpointJournal) -> ExecutionWorkspaceFixture {
    let workspace = directory.join("workspace");
    fs::create_dir(&workspace).expect("workspace directory");
    git(&workspace, &["init", "-b", "main"]);
    git(&workspace, &["config", "user.name", "Athena Test"]);
    git(&workspace, &["config", "user.email", "athena@example.com"]);
    fs::write(workspace.join("value.txt"), "exact source\n").expect("workspace source");
    git(&workspace, &["add", "value.txt"]);
    git(&workspace, &["commit", "-m", "fixture"]);
    let commit = git(&workspace, &["rev-parse", "HEAD"]);
    let workspace_id = Uuid::new_v4().to_string();
    let remote = directory.join("remote.git");
    git(directory, &["init", "--bare", remote.to_str().unwrap()]);
    git(
        &workspace,
        &["remote", "add", "origin", remote.to_str().unwrap()],
    );
    git(&workspace, &["push", "origin", "main"]);
    let repo_url = athena_core_control::normalize_repo_identity(&remote.to_string_lossy());
    let commands = Arc::new(
        EndpointCommandHandler::new(
            Uuid::new_v4().to_string(),
            [EndpointWorkspaceRegistration {
                workspace_id: workspace_id.clone(),
                local_path: workspace,
                repo_url: Some(repo_url.clone()),
                canonical_remote_name: "origin".to_owned(),
            }],
            crate::control_client::ControlClient::new(
                "http://127.0.0.1:1",
                Some("test".to_owned()),
            )
            .unwrap(),
            CancellationToken::new(),
            crate::lifecycle::ResourceSupervisor::new(journal.clone(), None),
        )
        .expect("endpoint command handler"),
    );
    ExecutionWorkspaceFixture {
        commands,
        workspace_id,
        repo_url,
        commit,
    }
}

fn process_assignment(identity: &AttemptIdentity) -> AttemptAssignment {
    AttemptAssignment {
        runner_reconnect_grace_seconds: Some(3600),
        attempt: Some(AttemptFence {
            execution_attempt_id: identity.attempt_id.clone(),
            dispatch_id: identity.dispatch_id.clone(),
            dispatch_token: "dispatch-capability".to_owned(),
            compute_endpoint_backend_id: identity.compute_endpoint_backend_id.clone(),
        }),
        run_id: identity.run_id.clone(),
        node_id: identity.node_id.clone(),
        backend: ProtoExecutionBackend::Process.into(),
        ..AttemptAssignment::default()
    }
}

fn launchable_process_assignment(
    identity: &AttemptIdentity,
    fixture: &ExecutionWorkspaceFixture,
) -> AttemptAssignment {
    AttemptAssignment {
        workspace_id: Some(fixture.workspace_id.clone()),
        code_ref: Some(athena_proto::workflow::v1::CodeRef {
            repo_url: fixture.repo_url.clone(),
            commit_sha: fixture.commit.clone(),
        }),
        launch: Some(athena_proto::runtime::endpoint::v1::AttemptLaunch {
            backend: Some(attempt_launch::Backend::Process(
                athena_proto::runtime::endpoint::v1::ProcessLaunch {
                    executable_prefix: vec!["python".to_owned()],
                },
            )),
        }),
        ..process_assignment(identity)
    }
}

async fn insert_active(
    application: &RustEndpointApplication,
    assignment: AttemptAssignment,
    backend: ExecutionBackend,
    resource: ManagedResource,
) {
    let dispatch_id = assignment
        .attempt
        .as_ref()
        .expect("attempt")
        .dispatch_id
        .clone();
    let mut active = application.active.lock().await;
    active.insert(
        dispatch_id,
        ActiveExecution {
            assignment,
            backend,
            resource: Some(resource),
            execution_worktree: None,
            cancellation: CancellationToken::new(),
            finishing: false,
            terminal_durable: false,
            teardown_lock: Arc::new(Mutex::new(())),
        },
    );
    application.rebuild_execution_snapshot(&active);
}

async fn wait_until_clean(
    application: &RustEndpointApplication,
    journal: &EndpointJournal,
    dispatch_id: &str,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let active = application.active.lock().await.contains_key(dispatch_id);
            let durable = journal
                .recover()
                .await
                .expect("durable recovery")
                .resources
                .iter()
                .any(|resource| {
                    resource
                        .owner
                        .attempt()
                        .is_some_and(|owner| owner.dispatch_id == dispatch_id)
                });
            if !active && !durable {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("dispatch teardown deadline");
}

async fn spawn_hung_process(
    supervisor: &ResourceSupervisor,
    journal: &EndpointJournal,
    directory: &Path,
) -> (AttemptIdentity, AttemptAssignment, ManagedResource, u32) {
    let identity = AttemptIdentity {
        run_id: Uuid::new_v4().to_string(),
        node_id: "node-a".to_owned(),
        attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        execution_generation: 7,
    };
    let assignment = process_assignment(&identity);
    let spawned = supervisor
        .spawn_process(
            identity.clone(),
            ProcessLaunch {
                executable: PathBuf::from("/bin/sleep"),
                arguments: vec!["30".to_owned()],
                working_directory: directory.to_owned(),
                environment: BTreeMap::new(),
            },
        )
        .await
        .expect("hung process");
    let resource = journal
        .recover()
        .await
        .expect("durable resource")
        .resources
        .into_iter()
        .find(|resource| {
            resource
                .owner
                .attempt()
                .is_some_and(|owner| owner.dispatch_id == identity.dispatch_id)
        })
        .expect("process resource");
    assert_eq!(resource, spawned);
    let ManagedResourceIdentity::Process { pid, .. } = spawned.identity else {
        panic!("spawn_process must return a process identity");
    };
    (identity, assignment, resource, pid)
}

fn process_exists(pid: u32) -> bool {
    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    // SAFETY: signal zero only observes whether the child still exists.
    unsafe { libc::kill(pid, 0) == 0 }
}

// Direct Hosted startup coverage is added alongside resource lifecycle tests.

#[tokio::test]
async fn late_terminal_teardown_preserves_a_redispatched_process_checkout() {
    use athena_proto::runtime::endpoint::v1::{
        resource_allocation, ExecutionExecutable, ResourceAllocation,
    };

    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let fixture = execution_workspace(directory.path(), &journal);
    let identity = AttemptIdentity {
        run_id: Uuid::new_v4().to_string(),
        node_id: "train".into(),
        attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        execution_generation: 7,
    };
    let mut assignment = launchable_process_assignment(&identity, &fixture);
    assignment.executable = Some(ExecutionExecutable {
        language: "python".into(),
        ..Default::default()
    });
    assignment.resource_allocation = Some(ResourceAllocation {
        backend: Some(resource_allocation::Backend::Process(Default::default())),
        ..Default::default()
    });
    let Some(attempt_launch::Backend::Process(process)) =
        assignment.launch.as_mut().unwrap().backend.as_mut()
    else {
        unreachable!()
    };
    process.executable_prefix = vec!["/bin/sh".into(), "-c".into(), "exec sleep 30".into()];

    let (mut application, _terminal_rx) = test_application_with_commands(
        directory.path(),
        journal.clone(),
        ResourceSupervisor::new(journal.clone(), None),
        Some(fixture.commands),
    );
    Arc::get_mut(&mut application)
        .unwrap()
        .config
        .backends
        .insert(
            identity.compute_endpoint_backend_id.clone(),
            BackendExecutionConfig {
                backend: ExecutionBackend::Process,
                lane_limit: 2,
            },
        );
    async fn launched(app: &RustEndpointApplication, dispatch: &str) -> (PathBuf, Arc<Mutex<()>>) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(execution) = app.active.lock().await.get(dispatch) {
                    if execution.resource.is_some() {
                        return (
                            execution.execution_worktree.as_ref().unwrap().path().into(),
                            execution.teardown_lock.clone(),
                        );
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dispatch started")
    }

    application.accept(assignment.clone()).await.unwrap();
    let (old_path, teardown) = launched(&application, &identity.dispatch_id).await;
    let hold_cleanup = teardown.lock().await;
    assert!(application
        .finish_dispatch(
            &identity.dispatch_id,
            attempt_event::Event::Failed(attempt_application_failure(worker_loss(
                "worker_exited",
                "worker exited"
            ),)),
        )
        .await
        .unwrap());
    assert!(matches!(persisted_event(&journal, "attempt_failed").await,
        attempt_event::Event::Failed(failed) if failed.failure.as_ref().is_some_and(|error| error.retryable)));

    let replacement_id = Uuid::new_v4().to_string();
    assignment.attempt.as_mut().unwrap().dispatch_id = replacement_id.clone();
    application.accept(assignment.clone()).await.unwrap();
    application.accept(assignment).await.unwrap();
    let (replacement_path, _) = launched(&application, &replacement_id).await;
    assert_ne!(old_path, replacement_path);
    fs::write(replacement_path.join("sentinel"), "replacement").unwrap();
    assert_eq!(application.snapshot().available_slots, 0);
    drop(hold_cleanup);
    wait_until_clean(&application, &journal, &identity.dispatch_id).await;
    tokio::time::timeout(Duration::from_secs(1), application.capacity_released())
        .await
        .expect("teardown retains a wake until the endpoint offers the freed slot");
    assert_eq!(application.snapshot().available_slots, 1);
    assert!(!old_path.exists());
    assert_eq!(
        fs::read_to_string(replacement_path.join("sentinel")).unwrap(),
        "replacement"
    );
    assert_eq!(
        fs::read_to_string(replacement_path.join("value.txt")).unwrap(),
        "exact source\n"
    );
    application
        .begin_drain(Duration::from_secs(5))
        .await
        .unwrap();
    assert!(!replacement_path.exists());
}

#[tokio::test]
async fn fetch_failure_prevents_process_worker_startup() {
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let fixture = execution_workspace(directory.path(), &journal);
    fs::rename(
        directory.path().join("remote.git"),
        directory.path().join("offline.git"),
    )
    .unwrap();
    let identity = AttemptIdentity {
        run_id: Uuid::new_v4().to_string(),
        node_id: "fetch-failure".to_owned(),
        attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        execution_generation: 7,
    };
    let assignment = launchable_process_assignment(&identity, &fixture);
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let (application, _terminal_rx) = test_application_with_commands(
        directory.path(),
        journal,
        supervisor,
        Some(fixture.commands),
    );
    application.active.lock().await.insert(
        identity.dispatch_id.clone(),
        ActiveExecution {
            assignment: assignment.clone(),
            backend: ExecutionBackend::Process,
            resource: None,
            execution_worktree: None,
            cancellation: CancellationToken::new(),
            finishing: false,
            terminal_durable: false,
            teardown_lock: Arc::new(Mutex::new(())),
        },
    );

    let error = application.launch_process(assignment).await.unwrap_err();
    assert_eq!(error.code, "execution_commit_fetch_failed");
    assert!(error.message.contains(&fixture.commit));
    assert!(
        error
            .message
            .contains("does not appear to be a git repository"),
        "{}",
        error.message
    );
    assert!(!error.message.contains(directory.path().to_str().unwrap()));
    let active = application.active.lock().await;
    let execution = &active[&identity.dispatch_id];
    assert!(execution.resource.is_none());
    assert!(execution.execution_worktree.is_none());
    assert!(
        !_terminal_rx.has_changed().unwrap(),
        "no worker Started event"
    );
    assert!(!directory
        .path()
        .join("execution/worktrees")
        .join(fixture.workspace_id)
        .join(identity.dispatch_id)
        .exists());
}

#[tokio::test]
async fn finishing_attempt_rejects_and_removes_a_late_execution_worktree() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    let journal = EndpointJournal::open(directory.path()).expect("endpoint journal");
    let fixture = execution_workspace(directory.path(), &journal);
    let identity = AttemptIdentity {
        run_id: Uuid::new_v4().to_string(),
        node_id: "node-a".to_owned(),
        attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        execution_generation: 7,
    };
    let assignment = launchable_process_assignment(&identity, &fixture);
    let expected_worktree = directory
        .path()
        .join("execution")
        .join("worktrees")
        .join(&fixture.workspace_id)
        .join(&identity.dispatch_id);
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let (application, _terminal_rx) = test_application_with_commands(
        directory.path(),
        journal,
        supervisor,
        Some(fixture.commands),
    );
    application.active.lock().await.insert(
        identity.dispatch_id.clone(),
        ActiveExecution {
            assignment: assignment.clone(),
            backend: ExecutionBackend::Process,
            resource: None,
            execution_worktree: None,
            cancellation: CancellationToken::new(),
            finishing: true,
            terminal_durable: true,
            teardown_lock: Arc::new(Mutex::new(())),
        },
    );

    let error = application
        .launch_process(assignment)
        .await
        .expect_err("finishing attempt must reject late worktree registration");

    assert_eq!(error.code, "stale_assignment");
    assert!(
        !expected_worktree.exists(),
        "rejected worktree registration must clean its owned checkout"
    );
    assert!(application
        .active
        .lock()
        .await
        .get(&identity.dispatch_id)
        .is_some_and(|execution| execution.execution_worktree.is_none()));
}

#[tokio::test]
async fn cancelled_attempt_rejects_and_reaps_a_late_process_resource() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    let journal = EndpointJournal::open(directory.path()).expect("endpoint journal");
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let (application, _terminal_rx) =
        test_application(directory.path(), journal.clone(), supervisor.clone());
    let (identity, assignment, resource, pid) =
        spawn_hung_process(&supervisor, &journal, directory.path()).await;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    application.active.lock().await.insert(
        identity.dispatch_id.clone(),
        ActiveExecution {
            assignment: assignment.clone(),
            backend: ExecutionBackend::Process,
            resource: None,
            execution_worktree: None,
            cancellation: cancellation.clone(),
            finishing: false,
            terminal_durable: false,
            teardown_lock: Arc::new(Mutex::new(())),
        },
    );

    let error = application
        .resource_created(&assignment, resource, cancellation)
        .await
        .expect_err("cancelled attempt must reject late resource registration");

    assert_eq!(error.code, "stale_assignment");
    assert!(!process_exists(pid), "rejected process must be reaped");
    assert!(journal
        .recover()
        .await
        .expect("clean journal")
        .resources
        .is_empty());
    assert!(application
        .active
        .lock()
        .await
        .get(&identity.dispatch_id)
        .is_some_and(|execution| execution.resource.is_none()));
}

#[tokio::test]
async fn drain_waits_for_process_teardown_and_journal_cleanup() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    let journal = EndpointJournal::open(directory.path()).expect("endpoint journal");
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let (application, _terminal_rx) =
        test_application(directory.path(), journal.clone(), supervisor.clone());
    let (identity, assignment, resource, pid) =
        spawn_hung_process(&supervisor, &journal, directory.path()).await;
    insert_active(
        &application,
        assignment,
        ExecutionBackend::Process,
        resource,
    )
    .await;

    application
        .begin_drain(Duration::from_secs(2))
        .await
        .expect("bounded drain");

    assert!(!process_exists(pid), "drain must reap the worker");
    assert!(!application
        .active
        .lock()
        .await
        .contains_key(&identity.dispatch_id));
    assert!(journal
        .recover()
        .await
        .expect("clean journal")
        .resources
        .is_empty());
    assert!(matches!(
        persisted_event(&journal, "attempt_failed").await,
        attempt_event::Event::Failed(failed)
            if failed.failure.as_ref().is_some_and(|failure|
                failure.code == "endpoint_draining" && failure.retryable)
    ));
}

#[tokio::test]
async fn drain_sigkills_a_sigterm_ignoring_process_without_residue() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    let journal = EndpointJournal::open(directory.path()).expect("endpoint journal");
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let (application, _terminal_rx) =
        test_application(directory.path(), journal.clone(), supervisor.clone());
    let identity = AttemptIdentity {
        run_id: Uuid::new_v4().to_string(),
        node_id: "node-a".to_owned(),
        attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        execution_generation: 7,
    };
    let assignment = process_assignment(&identity);
    let spawned = supervisor
        .spawn_process(
            identity.clone(),
            ProcessLaunch {
                executable: PathBuf::from("/bin/sh"),
                arguments: vec![
                    "-c".to_owned(),
                    "trap '' TERM; while :; do sleep 1; done".to_owned(),
                ],
                working_directory: directory.path().to_owned(),
                environment: BTreeMap::new(),
            },
        )
        .await
        .expect("SIGTERM-ignoring child");
    let resource = journal
        .recover()
        .await
        .expect("durable resource")
        .resources
        .into_iter()
        .next()
        .expect("process resource");
    insert_active(
        &application,
        assignment,
        ExecutionBackend::Process,
        resource,
    )
    .await;

    let started = tokio::time::Instant::now();
    application
        .begin_drain(Duration::from_secs(3))
        .await
        .expect("bounded forced drain");
    assert!(started.elapsed() < Duration::from_secs(3));
    let ManagedResourceIdentity::Process { pid, .. } = spawned.identity else {
        panic!("spawn_process must return a process identity");
    };
    assert!(
        !process_exists(pid),
        "SIGKILL must reap the TERM-ignoring process"
    );
    assert!(application.active.lock().await.is_empty());
    assert!(journal
        .recover()
        .await
        .expect("clean forced drain")
        .resources
        .is_empty());
    assert!(matches!(
        persisted_event(&journal, "attempt_failed").await,
        attempt_event::Event::Failed(failed)
            if failed.failure.as_ref().is_some_and(|failure|
                failure.code == "endpoint_draining" && failure.retryable)
    ));
}

#[tokio::test]
async fn docker_cancel_race_has_one_cleanup_owner_and_one_killed_event() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    let journal = EndpointJournal::open(directory.path()).expect("endpoint journal");
    let dispatch_id = Uuid::new_v4().to_string();
    let docker = directory.path().join("fake-docker");
    let script = format!(
        r#"#!/bin/sh
[ "$1" = --host ] || exit 64
[ "$2" = unix:///tmp/athena-test-docker.sock ] || exit 64
case "$3 $4" in
"container ls") [ -f "$0.removed" ] || printf '%s\n' '{{"ID":"container-a","Names":"athena-test"}}' ;;
"container inspect") printf '%s\n' '{{"Id":"container-a","Config":{{"Labels":{{"dev.athena/resource-id":"{dispatch_id}"}}}}}}' ;;
"rm --force") printf 'rm\n' >> "$0.count"; sleep 0.1; touch "$0.removed" ;;
*) exit 64 ;;
esac
exit 0
"#
    );
    fs::write(&docker, script).expect("fake docker");
    fs::set_permissions(&docker, fs::Permissions::from_mode(0o700)).expect("fake docker mode");
    let supervisor = ResourceSupervisor::with_docker_program(
        journal.clone(),
        docker.clone(),
        Some("tcp://127.0.0.1:2375".to_owned()),
    );
    let (application, _terminal_rx) =
        test_application(directory.path(), journal.clone(), supervisor);
    let identity = AttemptIdentity {
        run_id: Uuid::new_v4().to_string(),
        node_id: "node-a".to_owned(),
        attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: dispatch_id.clone(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        execution_generation: 7,
    };
    let intent = crate::journal::LaunchIntent {
        resource_id: dispatch_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: identity.run_id.clone(),
                node_id: identity.node_id.clone(),
                attempt_id: identity.attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                compute_endpoint_backend_id: identity.compute_endpoint_backend_id.clone(),
            },
        },
        execution_generation: identity.execution_generation,
        resource_kind: ManagedResourceKind::Docker,
        resource_name: Some(format!("athena-{}", dispatch_id.replace('-', ""))),
        docker_host: Some("unix:///tmp/athena-test-docker.sock".to_owned()),
    };
    journal
        .begin_launch(intent)
        .await
        .expect("Docker launch intent");
    let resource = ManagedResource {
        resource_id: dispatch_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: identity.run_id.clone(),
                node_id: identity.node_id.clone(),
                attempt_id: identity.attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                compute_endpoint_backend_id: identity.compute_endpoint_backend_id.clone(),
            },
        },
        execution_generation: identity.execution_generation,
        identity: ManagedResourceIdentity::Docker {
            docker_host: "unix:///tmp/athena-test-docker.sock".to_owned(),
            container_id: "container-a".to_owned(),
            ownership_label: format!("dev.athena/resource-id={dispatch_id}"),
        },
    };
    journal
        .record_resource(resource.clone())
        .await
        .expect("Docker resource");
    journal
        .mark_launch_running(&dispatch_id)
        .await
        .expect("running Docker resource");
    let attempt_root = application
        .supervisor
        .docker_dispatch_root(&identity.dispatch_id)
        .unwrap();
    fs::create_dir_all(attempt_root.join("workspace")).unwrap();
    fs::write(attempt_root.join("workspace/output"), "attempt output").unwrap();
    let mut assignment = process_assignment(&identity);
    assignment.backend = ProtoExecutionBackend::Docker.into();
    insert_active(&application, assignment, ExecutionBackend::Docker, resource).await;

    let (left, right) = tokio::join!(
        application.cancel_one(&dispatch_id, "server_cancelled"),
        application.cancel_one(&dispatch_id, "server_cancelled"),
    );
    left.expect("first cancellation");
    right.expect("second cancellation");
    wait_until_clean(&application, &journal, &dispatch_id).await;

    assert!(
        !attempt_root.exists(),
        "cancellation retires the workspace with its container"
    );
    let removals =
        fs::read_to_string(format!("{}.count", docker.display())).expect("Docker cleanup count");
    assert_eq!(removals.lines().count(), 1, "one physical teardown owner");
    let recovered = journal.recover().await.expect("durable cancellation");
    assert!(recovered.resources.is_empty());
    assert_eq!(recovered.events.len(), 1);
    let event = athena_proto::runtime::endpoint::v1::AttemptEvent::decode(
        recovered.events[0].event_bytes.as_slice(),
    )
    .expect("Killed event");
    assert!(matches!(event.event, Some(attempt_event::Event::Killed(_))));
}

#[tokio::test]
async fn coalesced_notifications_do_not_block_durable_terminal_events() {
    let directory = tempfile::tempdir().expect("temporary state directory");
    let journal = EndpointJournal::open(directory.path()).expect("endpoint journal");
    let (terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let application = RustEndpointApplication::new(
        EndpointExecutionConfig {
            compute_endpoint_id: Uuid::new_v4().to_string(),
            connection_generation: 7,
            endpoint_version: "test".to_owned(),
            server_endpoint: "https://127.0.0.1:9".to_owned(),
            state_dir: directory.path().to_owned(),
            max_inflight_attempts: u32::MAX,
            backends: BTreeMap::new(),
            docker_host: None,
            kubernetes_namespace: "default".to_owned(),
        },
        None,
        journal.clone(),
        ResourceSupervisor::new(journal.clone(), None),
        EndpointRuntimeSnapshot::default(),
        terminal_tx,
    )
    .expect("endpoint application");
    let attempt = AttemptFence {
        execution_attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        dispatch_token: "dispatch-capability".to_owned(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
    };

    let terminal_event = || AttemptEventDraft {
        event_id: Uuid::new_v4().to_string(),
        attempt: attempt.clone(),
        event: attempt_event::Event::Failed(crate::failure_projection::known_attempt_failure(
            athena_core_control::FailureKind::Unavailable,
            "offline",
            "transport unavailable",
            true,
        )),
    };
    application
        .send_attempt_event(terminal_event())
        .await
        .expect("first durable terminal event fills the notification channel");
    tokio::time::timeout(
        Duration::from_secs(10),
        application.send_attempt_event(terminal_event()),
    )
    .await
    .expect("a full notification channel cannot block durable persistence")
    .expect("second terminal event remains durable");

    assert!(
        terminal_rx.has_changed().unwrap(),
        "durable events share one notification"
    );
    assert_eq!(
        journal
            .recover()
            .await
            .expect("durable recovery")
            .events
            .len(),
        2
    );
}

#[tokio::test]
async fn process_launch_uses_hosted_authority_and_reports_only_resource_exit() {
    for exit_code in [0, 1, 7] {
        let directory = tempfile::tempdir().unwrap();
        let journal = EndpointJournal::open(directory.path()).unwrap();
        let fixture = execution_workspace(directory.path(), &journal);
        let supervisor = ResourceSupervisor::new(journal.clone(), None);
        let (application, _events) = test_application_with_commands(
            directory.path(),
            journal.clone(),
            supervisor,
            Some(fixture.commands.clone()),
        );
        let identity = AttemptIdentity {
            run_id: Uuid::new_v4().to_string(),
            node_id: "node".into(),
            attempt_id: Uuid::new_v4().to_string(),
            dispatch_id: Uuid::new_v4().to_string(),
            compute_endpoint_backend_id: Uuid::new_v4().to_string(),
            execution_generation: 7,
        };
        let environment_path = directory.path().join("worker-environment");
        let script = directory.path().join("worker.sh");
        fs::write(
            &script,
            format!("env > \"$CAPTURE_ENV\"\nprintf '%s\\n' \"$CUSTOM_VALUE\" >&2\nprintf 'worker diagnostic' >&2\nexit {exit_code}\n"),
        )
        .unwrap();
        let mut assignment = launchable_process_assignment(&identity, &fixture);
        assignment.executable = Some(athena_proto::runtime::endpoint::v1::ExecutionExecutable {
            kind: "sdk_block".into(),
            language: "python".into(),
            ..Default::default()
        });
        let Some(attempt_launch::Backend::Process(launch)) =
            assignment.launch.as_mut().unwrap().backend.as_mut()
        else {
            unreachable!()
        };
        launch.executable_prefix = vec!["/bin/sh".into(), script.to_string_lossy().into_owned()];
        assignment.environment.push(
            athena_proto::runtime::endpoint::v1::ExecutionEnvironmentVariable {
                name: "CAPTURE_ENV".into(),
                value: environment_path.to_string_lossy().into_owned(),
                sensitive: false,
            },
        );
        let secret = format!("opaque-{}-end", "q".repeat(5000));
        assignment.environment.push(
            athena_proto::runtime::endpoint::v1::ExecutionEnvironmentVariable {
                name: "CUSTOM_VALUE".into(),
                value: secret.clone(),
                sensitive: true,
            },
        );
        application.active.lock().await.insert(
            identity.dispatch_id.clone(),
            ActiveExecution {
                assignment: assignment.clone(),
                backend: ExecutionBackend::Process,
                resource: None,
                execution_worktree: None,
                cancellation: CancellationToken::new(),
                finishing: false,
                terminal_durable: false,
                teardown_lock: Arc::new(Mutex::new(())),
            },
        );
        // No local worker service exists or needs to be bound before launch.
        application.launch_process(assignment).await.unwrap();
        assert!(matches!(
            persisted_event(&journal, "attempt_resource_created").await,
            attempt_event::Event::ResourceCreated(_)
        ));
        let exit = persisted_event(&journal, "attempt_failed").await;
        let attempt_event::Event::Failed(failed) = exit else {
            panic!("process exit must never manufacture worker completion");
        };
        let failure = failed.failure.unwrap();
        assert_eq!(failure.code, "worker_exited");
        assert!(failure.retryable);
        assert_eq!(
            failure.certainty,
            athena_proto::common::v1::FailureCertainty::Unknown as i32
        );
        assert!(failure.message.contains("worker diagnostic"));
        assert!(!failure.message.contains("qqqq"));
        assert!(!failure.message.contains("-end"));
        assert!(failure.message.contains("[REDACTED]"));

        let environment = fs::read_to_string(environment_path).unwrap();
        assert!(environment.lines().any(|line| line
            == format!(
                "ATHENA_BLOCK_WORKER_ENDPOINT={}",
                application.config.server_endpoint
            )));
        assert!(environment
            .lines()
            .any(|line| line == "ATHENA_BLOCK_WORKER_ADMISSION_TOKEN=dispatch-capability"));
        assert!(environment.lines().any(
            |line| line == format!("ATHENA_BLOCK_WORKER_DISPATCH_ID={}", identity.dispatch_id)
        ));
        assert!(!environment.contains("unix://"));
        wait_until_clean(&application, &journal, &identity.dispatch_id).await;
        assert!(journal.recover().await.unwrap().resources.is_empty());
    }
}
