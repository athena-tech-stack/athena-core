use std::os::unix::fs::PermissionsExt;

use super::*;
use uuid::Uuid;

fn fake_kubectl(directory: &Path, mode: &str) -> PathBuf {
    std::fs::write(directory.join("mode"), mode).unwrap();
    write_kube_context(directory, "https://cluster-a.example", "trust-a");
    let program = directory.join("kubectl");
    let script = r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path
root = Path(__DIRECTORY__)
mode = (root / 'mode').read_text()
args = sys.argv[1:]
if args[0] == 'config':
    if mode == 'config_not_found':
        print('credential helper not found (NotFound)', file=sys.stderr)
        sys.exit(1)
    print((root / 'context.json').read_text())
    sys.exit(0)
assert args[0] == '--kubeconfig'
config = json.loads(Path(args[1]).read_text())
cluster = config['clusters'][0]['cluster']
assert cluster['server'] == 'https://cluster-a.example', cluster
assert cluster['certificate-authority-data'] == 'trust-a', cluster
assert config['users'][0]['user']['token'] == 'credential-for-current-context'
args = args[2:]
with (root / 'calls').open('a') as log:
    log.write(json.dumps({'server': cluster['server'], 'arguments': args}) + '\n')
if args[0] == 'delete':
    (root / 'delete-options.json').write_text(sys.stdin.read())
    if mode == 'deleted':
        (root / 'mode').write_text('absent')
    if mode == 'replacement_after_delete':
        (root / 'mode').write_text('replaced')
    if mode == 'delete_failed':
        print('credential helper not found (NotFound)', file=sys.stderr)
        sys.exit(1)
    sys.exit(0)
if args[0] == 'get':
    assert args[1:6] == ['jobs.v1.batch', 'athena-job', '-n', 'compute', '--ignore-not-found'], args
    if mode == 'absent':
        sys.exit(0)
    if mode in ['credential_not_found', 'misleading_notfound']:
        print('credential helper not found (NotFound)', file=sys.stderr)
        sys.exit(1)
    print(json.dumps({'kind': 'Job', 'apiVersion': 'batch/v1', 'metadata': {
        'namespace': 'compute', 'name': 'athena-job',
        'uid': 'replacement-uid' if mode == 'replaced' else 'original-uid',
        'labels': {'dev.athena/resource-id': 'other-owner' if mode == 'owner_replaced' else 'dispatch-a'}
    }}))
    sys.exit(0)
sys.exit(64)
"#.replace("__DIRECTORY__", &serde_json::to_string(directory.to_str().unwrap()).unwrap());
    std::fs::write(&program, script).unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    program
}

fn write_kube_context(directory: &Path, server: &str, ca: &str) {
    std::fs::write(
        directory.join("context.json"),
        serde_json::to_vec(&serde_json::json!({
            "clusters": [{"cluster": {"server": server, "certificate-authority-data": ca}}],
            "users": [{"user": {"token": "credential-for-current-context"}}],
        }))
        .unwrap(),
    )
    .unwrap();
}

fn kube_attempt() -> AttemptIdentity {
    AttemptIdentity {
        run_id: "run-a".into(),
        node_id: "node-a".into(),
        attempt_id: "attempt-a".into(),
        dispatch_id: "dispatch-a".into(),
        compute_endpoint_backend_id: "backend-a".into(),
        execution_generation: 1,
    }
}

#[tokio::test]
async fn kubernetes_cleanup_keeps_unknown_outcomes_on_the_pinned_cluster() {
    for mode in [
        "absent",
        "deleted",
        "config_not_found",
        "credential_not_found",
        "misleading_notfound",
        "owner_replaced",
        "delete_failed",
        "replacement_after_delete",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let program = fake_kubectl(directory.path(), "present");
        let target = crate::kubernetes::KubernetesTarget::resolve(&program)
            .await
            .unwrap();
        write_kube_context(directory.path(), "https://cluster-b.example", "trust-b");
        std::fs::write(directory.path().join("mode"), mode).unwrap();
        let result = cleanup_kubernetes(
            &program,
            &target,
            "compute",
            "athena-job",
            "original-uid",
            "dispatch-a",
        )
        .await;
        assert_eq!(
            result.is_ok(),
            matches!(mode, "absent" | "deleted"),
            "{mode}: {result:?}"
        );
        if directory.path().join("delete-options.json").exists() {
            let options: Value = serde_json::from_slice(
                &std::fs::read(directory.path().join("delete-options.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(options["preconditions"]["uid"], "original-uid");
        }
    }
}

#[tokio::test]
async fn local_journal_cannot_authorize_kubernetes_launch_or_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    assert!(supervisor
        .begin_launch(
            &kube_attempt(),
            ManagedResourceKind::Kubernetes,
            Some("compute/job".into())
        )
        .await
        .is_err());
    let intent = launch_intent(
        &kube_attempt(),
        ManagedResourceKind::Kubernetes,
        Some("compute/job".into()),
        None,
    );
    let program = fake_kubectl(directory.path(), "present");
    let target = crate::kubernetes::KubernetesTarget::resolve(&program)
        .await
        .unwrap();
    assert!(journal.begin_launch(intent.clone()).await.is_err());
    let resource = ManagedResource {
        resource_id: intent.resource_id,
        owner: intent.owner,
        execution_generation: 1,
        identity: ManagedResourceIdentity::Kubernetes {
            target,
            namespace: "compute".into(),
            name: "job".into(),
            uid: "uid".into(),
        },
    };
    assert!(supervisor.register_resource(&resource).await.is_err());
    assert!(supervisor.cleanup_resource(&resource).await.is_err());
    assert!(journal.recover().await.unwrap().pending_launches.is_empty());
}

async fn wait_for_cleanup_poll(directory: &Path) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let calls = std::fs::read_to_string(directory.join("calls")).unwrap_or_default();
            // Initial observation, observation after DELETE, then a later poll.
            if calls
                .lines()
                .filter(|line| line.contains("\"get\""))
                .count()
                >= 3
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cleanup must keep polling after accepted deletion");
}

#[tokio::test]
async fn kubernetes_cleanup_waits_for_absence_and_rejects_late_replacements() {
    for next_mode in ["absent", "replaced"] {
        let directory = tempfile::tempdir().unwrap();
        let program = fake_kubectl(directory.path(), "deletion_accepted");
        let target = crate::kubernetes::KubernetesTarget::resolve(&program)
            .await
            .unwrap();
        let cleanup = cleanup_kubernetes(
            &program,
            &target,
            "compute",
            "athena-job",
            "original-uid",
            "dispatch-a",
        );
        tokio::pin!(cleanup);
        tokio::select! {
            _ = wait_for_cleanup_poll(directory.path()) => {},
            result = &mut cleanup => panic!("cleanup completed before absence: {result:?}"),
        }
        std::fs::write(directory.path().join("mode"), next_mode).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), cleanup)
            .await
            .unwrap();
        if next_mode == "absent" {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(LifecycleError::StaleIdentity(_))));
        }
        let calls = std::fs::read_to_string(directory.path().join("calls")).unwrap();
        assert_eq!(
            calls
                .lines()
                .filter(|line| line.contains("\"delete\""))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn kubernetes_replacement_uid_is_a_conflict_before_any_delete() {
    let directory = tempfile::tempdir().unwrap();
    let program = fake_kubectl(directory.path(), "replaced");
    let target = crate::kubernetes::KubernetesTarget::resolve(&program)
        .await
        .unwrap();
    let result = cleanup_kubernetes(
        &program,
        &target,
        "compute",
        "athena-job",
        "original-uid",
        "dispatch-a",
    )
    .await;
    assert!(matches!(result, Err(LifecycleError::StaleIdentity(_))));
    assert!(!directory.path().join("delete-options.json").exists());
}

#[test]
fn process_launch_requires_owned_working_directory() {
    let launch = ProcessLaunch {
        executable: PathBuf::from("language-runtime"),
        arguments: Vec::new(),
        working_directory: PathBuf::from("."),
        environment: BTreeMap::new(),
    };
    assert!(validate_launch(&launch).is_err());
}

#[test]
fn pending_kubernetes_cleanup_requires_its_ownership_label() {
    let owned = serde_json::json!({
        "kind": "Job",
        "metadata": {
            "namespace": "compute", "name": "athena-attempt",
            "uid": "job-uid",
            "labels": {OWNERSHIP_LABEL: "dispatch-a"},
        }
    });
    crate::kubernetes::validate_job_identity(
        &owned,
        "compute",
        "athena-attempt",
        None,
        "dispatch-a",
    )
    .expect("owned pending Kubernetes job");

    let label_removed = serde_json::json!({
        "kind": "Job",
        "metadata": {
            "namespace": "compute", "name": "athena-attempt",
            "uid": "job-uid",
            "labels": {},
        }
    });
    assert!(matches!(
        crate::kubernetes::validate_job_identity(
            &label_removed,
            "compute",
            "athena-attempt",
            None,
            "dispatch-a",
        ),
        Err(LifecycleError::StaleIdentity(message))
            if message.contains("ownership label changed")
    ));

    let label_reassigned = serde_json::json!({
        "kind": "Job",
        "metadata": {
            "namespace": "compute", "name": "athena-attempt",
            "uid": "job-uid",
            "labels": {OWNERSHIP_LABEL: "dispatch-b"},
        }
    });
    assert!(matches!(
        crate::kubernetes::validate_job_identity(
            &label_reassigned,
            "compute",
            "athena-attempt",
            None,
            "dispatch-a",
        ),
        Err(LifecycleError::StaleIdentity(message))
            if message.contains("ownership label changed")
    ));
}

pub(crate) fn fake_docker(directory: &Path, mode: &str) -> PathBuf {
    std::fs::write(directory.join("docker-mode"), mode).unwrap();
    let program = directory.join("docker");
    let script = r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path
root = Path(__DIRECTORY__)
args = sys.argv[1:]
assert args[:2] == ['--host', 'unix:///tmp/original-docker.sock'], args
with (root / 'docker.calls').open('a') as out: out.write(' '.join(args) + '\n')
args = args[2:]
mode = (root / 'docker-mode').read_text()
identity = json.loads((root / 'docker-identity').read_text())
if mode == 'misleading':
    print('configuration helper: No such container', file=sys.stderr)
    sys.exit(1)
if args[:2] == ['container', 'ls']:
    if mode != 'absent': print(json.dumps({'ID': 'replacement' if mode == 'replacement' else 'container-id', 'Names': identity['name']}))
elif args[:2] == ['container', 'inspect']:
    print(json.dumps({'Id': args[-1], 'Config': {'Labels': {'dev.athena/resource-id': 'other-owner' if mode == 'foreign' else identity['owner']}}}))
elif args[0] == 'rm':
    assert args[1:] == ['--force', 'container-id'], args
    if mode == 'rm_failed': sys.exit(1)
    if mode == 'replace_on_remove': (root / 'docker-mode').write_text('replacement')
    elif mode != 'ack_only': (root / 'docker-mode').write_text('absent')
else: sys.exit(66)
"#;
    std::fs::write(
        &program,
        script.replace(
            "__DIRECTORY__",
            &serde_json::to_string(directory.to_str().unwrap()).unwrap(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    program
}

#[tokio::test]
async fn scanner_cleanup_retains_failed_removal_and_recovers_on_original_engine() {
    for mode in [
        "owned",
        "absent",
        "rm_failed",
        "ack_only",
        "misleading",
        "foreign",
        "replace_on_remove",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let program = fake_docker(directory.path(), mode);
        let command_id = Uuid::new_v4().to_string();
        let intent = {
            let journal = EndpointJournal::open(directory.path()).unwrap();
            let supervisor = ResourceSupervisor::with_docker_program(
                journal.clone(),
                program.clone(),
                Some("unix:///tmp/original-docker.sock".into()),
            );
            let intent = supervisor
                .begin_scanner_launch(&command_id, 7, "unix:///tmp/original-docker.sock".into())
                .await
                .unwrap();
            assert!(
                matches!(&intent.owner, crate::journal::ResourceOwner::Scanner { command_id: owner } if owner == &command_id)
            );
            assert_eq!(intent.execution_generation, 7);
            assert_eq!(
                journal.recover().await.unwrap().pending_launches[0].intent,
                intent
            );
            std::fs::write(
                directory.path().join("docker-identity"),
                serde_json::to_vec(&serde_json::json!({
                    "name": intent.resource_name, "owner": intent.resource_id,
                }))
                .unwrap(),
            )
            .unwrap();
            intent
        };
        let journal = EndpointJournal::open(directory.path()).unwrap();
        let supervisor = ResourceSupervisor::with_docker_program(
            journal.clone(),
            program,
            Some("unix:///tmp/replacement-docker.sock".into()),
        );
        let pending = journal.recover().await.unwrap().pending_launches.remove(0);
        assert_eq!(pending.intent, intent);
        let result = supervisor.cleanup_pending_launch(&pending).await;
        let confirmed = matches!(mode, "owned" | "absent");
        assert_eq!(result.is_ok(), confirmed, "mode {mode}: {result:?}");
        assert_eq!(
            journal.recover().await.unwrap().pending_launches.is_empty(),
            confirmed
        );
        if !confirmed {
            // A later restart/retry can retire the same obligation only after confirmed absence.
            std::fs::write(directory.path().join("docker-mode"), "absent").unwrap();
            supervisor.cleanup_pending_launch(&pending).await.unwrap();
            assert!(journal.recover().await.unwrap().pending_launches.is_empty());
        }
        let calls = std::fs::read_to_string(directory.path().join("docker.calls")).unwrap();
        assert!(calls
            .lines()
            .all(|line| line.starts_with("--host unix:///tmp/original-docker.sock ")));
        if matches!(mode, "foreign" | "misleading") {
            assert!(!calls.contains(" rm "));
        }
    }
}

#[tokio::test]
async fn process_group_is_journaled_and_reaped() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let spawned = supervisor
        .spawn_process(
            AttemptIdentity {
                run_id: "run".to_owned(),
                node_id: "node".to_owned(),
                attempt_id: "attempt".to_owned(),
                dispatch_id: "dispatch".to_owned(),
                compute_endpoint_backend_id: "backend".to_owned(),
                execution_generation: 1,
            },
            ProcessLaunch {
                executable: PathBuf::from("/bin/sleep"),
                arguments: vec!["30".to_owned()],
                working_directory: directory.path().to_owned(),
                environment: BTreeMap::new(),
            },
        )
        .await
        .expect("spawn");
    let snapshot = journal.recover().await.expect("recover");
    let resource = snapshot.resources.first().expect("resource");
    assert_eq!(resource, &spawned);
    supervisor
        .cancel_process(&resource.resource_id, &resource.identity)
        .await
        .expect("cancel");
    assert!(journal
        .recover()
        .await
        .expect("recover clean")
        .resources
        .is_empty());
}

#[tokio::test]
async fn process_exit_is_observed_without_a_heartbeat_timeout() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let spawned = supervisor
        .spawn_process(
            AttemptIdentity {
                run_id: "run".to_owned(),
                node_id: "node".to_owned(),
                attempt_id: "attempt".to_owned(),
                dispatch_id: "dispatch".to_owned(),
                compute_endpoint_backend_id: "backend".to_owned(),
                execution_generation: 1,
            },
            ProcessLaunch {
                executable: PathBuf::from("/bin/sh"),
                arguments: vec!["-c".to_owned(), "exit 23".to_owned()],
                working_directory: directory.path().to_owned(),
                environment: BTreeMap::new(),
            },
        )
        .await
        .expect("spawn crashing worker");
    let resource = journal
        .recover()
        .await
        .expect("recover resource")
        .resources
        .into_iter()
        .next()
        .expect("journaled resource");

    let status = tokio::time::timeout(
        Duration::from_secs(1),
        supervisor.wait_process_exit(&spawned.resource_id, &[]),
    )
    .await
    .expect("process exit is observed promptly")
    .expect("supervised process exit");

    assert_eq!(status.status.code(), Some(23));
    supervisor
        .cleanup_resource(&resource)
        .await
        .expect("retire exited process resource");
    assert!(journal
        .recover()
        .await
        .expect("recover clean")
        .resources
        .is_empty());
}

#[tokio::test]
async fn an_absent_process_group_completes_its_cleanup_obligation() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let dispatch_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: dispatch_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: Uuid::new_v4().to_string(),
                dispatch_id,
                compute_endpoint_backend_id: Uuid::new_v4().to_string(),
            },
        },
        execution_generation: 7,
        identity: ManagedResourceIdentity::Process {
            pid: u32::MAX,
            process_start_id: "already-gone".to_owned(),
            process_group_id: i32::MAX,
        },
    };
    journal
        .begin_launch(LaunchIntent {
            resource_id: resource.resource_id.clone(),
            owner: resource.owner.clone(),
            execution_generation: resource.execution_generation,
            resource_kind: ManagedResourceKind::Process,
            resource_name: None,
            docker_host: None,
        })
        .await
        .expect("record launch intent");
    journal
        .record_resource(resource.clone())
        .await
        .expect("record absent process cleanup obligation");

    ResourceSupervisor::new(journal.clone(), None)
        .cleanup_resource(&resource)
        .await
        .expect("an absent process group is already clean");

    assert!(journal
        .recover()
        .await
        .expect("recover clean")
        .resources
        .is_empty());
}
