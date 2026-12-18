use std::io::Write;

use athena_proto::runtime::endpoint::v1::{
    AttemptFence, AttemptLaunch, CodeBundleRef, DockerResourceAllocation, ExecutionExecutable,
};
use sha2::{Digest, Sha256};
use tokio::{io::AsyncReadExt, net::TcpListener, sync::oneshot};
use uuid::Uuid;

use super::*;
use crate::journal::EndpointJournal;

struct Fixture {
    directory: tempfile::TempDir,
    journal: EndpointJournal,
    supervisor: ResourceSupervisor,
    config: ContainerExecutionConfig,
    assignment: AttemptAssignment,
}

impl Fixture {
    fn new(mode: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let journal = EndpointJournal::open(directory.path()).unwrap();
        let program = directory.path().join("docker");
        fs::write(directory.path().join("mode"), mode).unwrap();
        let script = r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path
root = Path(__DIRECTORY__)
args = sys.argv[1:]
assert args[:2] == ['--host', 'unix:///tmp/test-docker.sock'], args
args = args[2:]
mode = (root / 'mode').read_text()
with (root / 'calls').open('a') as out: out.write(' '.join(args) + '\n')
live = root / 'container'
if args[0] == 'create':
    owner = args[args.index('--label') + 1].split('=', 1)[1]
    name = args[args.index('--name') + 1]
    live.write_text(json.dumps({'owner': owner, 'name': name}))
    if mode in ['create_failed', 'cleanup_failed']: sys.exit(1)
    if mode != 'empty_id': print('container-id')
elif args[0] == 'start':
    if mode == 'start_failed': sys.exit(1)
elif args[:2] == ['container', 'ls']:
    if live.exists(): print(json.dumps({'ID': 'container-id', 'Names': json.loads(live.read_text())['name']}))
elif args[:2] == ['container', 'inspect']:
    print(json.dumps({'Id': 'container-id', 'Config': {'Labels': {'dev.athena/resource-id': json.loads(live.read_text())['owner']}}}))
elif args[0] == 'rm':
    if mode == 'cleanup_failed': sys.exit(1)
    live.unlink(missing_ok=True)
else: sys.exit(64)
"#;
        fs::write(
            &program,
            script.replace(
                "__DIRECTORY__",
                &serde_json::to_string(directory.path().to_str().unwrap()).unwrap(),
            ),
        )
        .unwrap();
        fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
        let host = "unix:///tmp/test-docker.sock".to_owned();
        let supervisor =
            ResourceSupervisor::with_docker_program(journal.clone(), program, Some(host.clone()));
        let config = ContainerExecutionConfig {
            worker_endpoint: "https://worker.example".into(),
            endpoint_version: "test".into(),
            connection_generation: 1,
            compute_endpoint_id: Uuid::new_v4().to_string(),
            docker_host: Some(host),
            kubernetes_namespace: "unused".into(),
        };
        let assignment = AttemptAssignment {
            attempt: Some(AttemptFence {
                execution_attempt_id: Uuid::new_v4().to_string(),
                dispatch_id: Uuid::new_v4().to_string(),
                dispatch_token: "token".into(),
                compute_endpoint_backend_id: Uuid::new_v4().to_string(),
            }),
            run_id: Uuid::new_v4().to_string(),
            node_id: "node".into(),
            executable: Some(ExecutionExecutable {
                language: "python".into(),
                ..Default::default()
            }),
            launch: Some(AttemptLaunch {
                backend: Some(attempt_launch::Backend::Docker(ContainerLaunch {
                    image: format!("image.example/runtime@sha256:{}", "a".repeat(64)),
                    executable_prefix: vec!["python3".into()],
                    ..Default::default()
                })),
            }),
            resource_allocation: Some(ResourceAllocation {
                backend: Some(resource_allocation::Backend::Docker(
                    DockerResourceAllocation::default(),
                )),
                ..Default::default()
            }),
            ..Default::default()
        };
        Self {
            directory,
            journal,
            supervisor,
            config,
            assignment,
        }
    }

    fn path(&self) -> PathBuf {
        self.supervisor
            .docker_dispatch_root(&self.assignment.attempt.as_ref().unwrap().dispatch_id)
            .unwrap()
    }

    async fn assert_clean(&self) {
        let snapshot = self.journal.recover().await.unwrap();
        assert!(snapshot.pending_launches.is_empty());
        assert!(snapshot.resources.is_empty());
        assert!(!self.path().exists());
        assert!(!self.directory.path().join("container").exists());
    }
}

// Pause a real bundle download after the request arrives, exposing the point
// where filesystem preparation must already have a durable launch owner.
async fn bundle_server() -> (
    CodeBundleRef,
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let mut archive = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_size(5);
    header.set_mode(0o644);
    header.set_cksum();
    archive
        .append_data(&mut header, "source.py", &b"pass\n"[..])
        .unwrap();
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(&archive.into_inner().unwrap()).unwrap();
    let body = gzip.finish().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bundle = CodeBundleRef {
        bundle_id: Uuid::new_v4().to_string(),
        storage_key: "bundle".into(),
        content_hash: format!("{:x}", Sha256::digest(&body)),
        size_bytes: Some(body.len() as u64),
        download_url: format!("http://{}/bundle", listener.local_addr().unwrap()),
        archive_format: "tar.gz".into(),
    };
    let (arrived_tx, arrived) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut chunk = [0; 1024];
            let amount = socket.read(&mut chunk).await.unwrap();
            assert!(amount > 0, "bundle request closed before its headers");
            request.extend_from_slice(&chunk[..amount]);
            assert!(request.len() <= 4096, "bundle request headers too large");
        }
        assert!(request.starts_with(b"GET /bundle HTTP/1.1\r\n"));
        let _ = arrived_tx.send(());
        if release_rx.await.is_ok() {
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(&body).await.unwrap();
        }
    });
    (bundle, arrived, release, task)
}

#[tokio::test]
async fn docker_launch_failures_share_durable_container_and_directory_cleanup() {
    for mode in [
        "create_failed",
        "empty_id",
        "start_failed",
        "cleanup_failed",
    ] {
        let mut fixture = Fixture::new(mode);
        let (bundle, _, release, server) = bundle_server().await;
        fixture.assignment.code_bundle = Some(bundle);
        release.send(()).unwrap();
        let failure = launch_docker(
            &fixture.config,
            &fixture.supervisor,
            &fixture.assignment,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
        server.await.unwrap();
        if mode == "cleanup_failed" {
            assert_eq!(failure.code, "docker_ambiguous_launch_cleanup_failed");
            assert!(fixture.path().exists());
            let pending = fixture
                .journal
                .recover()
                .await
                .unwrap()
                .pending_launches
                .remove(0);
            fs::write(fixture.directory.path().join("mode"), "owned").unwrap();
            fixture
                .supervisor
                .cleanup_pending_launch(&pending)
                .await
                .unwrap();
        }
        fixture.assert_clean().await;
    }
}

#[tokio::test]
async fn docker_preparation_failure_uses_the_launch_owner_for_cleanup() {
    let fixture = Fixture::new("owned");
    let failure = launch_docker(
        &fixture.config,
        &fixture.supervisor,
        &fixture.assignment,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(failure.code, "code_bundle_missing");
    fixture.assert_clean().await;
}

#[tokio::test]
async fn failed_directory_reservation_preserves_existing_workspace() {
    let fixture = Fixture::new("owned");
    let path = fixture.path();
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("sentinel"), "existing dispatch").unwrap();
    let failure = launch_docker(
        &fixture.config,
        &fixture.supervisor,
        &fixture.assignment,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(failure.code, "code_bundle_failed");
    assert_eq!(
        fs::read_to_string(path.join("sentinel")).unwrap(),
        "existing dispatch"
    );
    assert!(fixture
        .journal
        .recover()
        .await
        .unwrap()
        .pending_launches
        .is_empty());
}

#[tokio::test]
async fn failed_launch_intent_persistence_cannot_create_a_workspace() {
    let fixture = Fixture::new("owned");
    let connection =
        rusqlite::Connection::open(fixture.directory.path().join("endpoint-journal.sqlite3"))
            .unwrap();
    connection.execute_batch("CREATE TRIGGER fail_launch BEFORE INSERT ON launch_intents BEGIN SELECT RAISE(FAIL, 'injected journal failure'); END;").unwrap();
    let failure = launch_docker(
        &fixture.config,
        &fixture.supervisor,
        &fixture.assignment,
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(failure.code, "docker_launch_intent_failed");
    assert!(!fixture.directory.path().join("calls").exists());
    fixture.assert_clean().await;
}

#[tokio::test]
async fn journal_failures_after_container_creation_use_the_pending_launch_cleanup() {
    for (trigger, code) in [
        ("CREATE TRIGGER fail_resource BEFORE INSERT ON managed_resources BEGIN SELECT RAISE(FAIL, 'injected journal failure'); END;", "docker_journal_failed"),
        ("CREATE TRIGGER fail_running BEFORE UPDATE ON launch_intents WHEN NEW.state = 'running' BEGIN SELECT RAISE(FAIL, 'injected journal failure'); END;", "docker_launch_commit_failed"),
    ] {
        let mut fixture = Fixture::new("owned");
        let connection = rusqlite::Connection::open(fixture.directory.path().join("endpoint-journal.sqlite3")).unwrap();
        connection.execute_batch(trigger).unwrap();
        let (bundle, _, release, server) = bundle_server().await;
        fixture.assignment.code_bundle = Some(bundle);
        release.send(()).unwrap();
        let failure = launch_docker(&fixture.config, &fixture.supervisor, &fixture.assignment, CancellationToken::new()).await.unwrap_err();
        server.await.unwrap();
        assert_eq!(failure.code, code);
        fixture.assert_clean().await;
    }
}

#[tokio::test]
async fn docker_cancel_during_preparation_cleans_the_persisted_owner() {
    let mut fixture = Fixture::new("owned");
    let (bundle, arrived, release, server) = bundle_server().await;
    fixture.assignment.code_bundle = Some(bundle);
    let cancellation = CancellationToken::new();
    let launching = launch_docker(
        &fixture.config,
        &fixture.supervisor,
        &fixture.assignment,
        cancellation.clone(),
    );
    let cancel = async {
        arrived.await.unwrap();
        assert!(fixture.path().exists());
        assert_eq!(
            fixture
                .journal
                .recover()
                .await
                .unwrap()
                .pending_launches
                .len(),
            1
        );
        cancellation.cancel();
        release.send(()).unwrap();
    };
    let (result, _) = tokio::join!(launching, cancel);
    assert_eq!(result.unwrap_err().code, "attempt_cancelled");
    server.await.unwrap();
    fixture.assert_clean().await;
}

#[tokio::test]
async fn docker_success_retains_files_until_resource_teardown() {
    let mut fixture = Fixture::new("owned");
    let (bundle, _, release, server) = bundle_server().await;
    fixture.assignment.code_bundle = Some(bundle);
    release.send(()).unwrap();
    let resource = launch_docker(
        &fixture.config,
        &fixture.supervisor,
        &fixture.assignment,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    server.await.unwrap();
    assert!(fixture.path().join("workspace/source.py").exists());
    assert_eq!(
        fixture.journal.recover().await.unwrap().resources,
        vec![resource.clone()]
    );
    fixture
        .supervisor
        .cleanup_resource(&resource)
        .await
        .unwrap();
    fixture.assert_clean().await;
}

#[tokio::test]
async fn interrupted_preparation_is_recovered_from_the_original_journal() {
    let mut fixture = Fixture::new("owned");
    let (bundle, arrived, release, server) = bundle_server().await;
    fixture.assignment.code_bundle = Some(bundle);
    let config = fixture.config.clone();
    let supervisor = fixture.supervisor.clone();
    let assignment = fixture.assignment.clone();
    let launch = tokio::spawn(async move {
        launch_docker(&config, &supervisor, &assignment, CancellationToken::new()).await
    });
    arrived.await.unwrap();
    assert!(fixture.path().exists());
    assert_eq!(
        fixture
            .journal
            .recover()
            .await
            .unwrap()
            .pending_launches
            .len(),
        1
    );
    launch.abort();
    assert!(launch.await.unwrap_err().is_cancelled());
    drop(release);
    server.await.unwrap();
    let path = fixture.path();
    let Fixture {
        directory,
        supervisor,
        journal,
        ..
    } = fixture;
    drop(supervisor);
    drop(journal);
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let supervisor = ResourceSupervisor::with_docker_program(
        journal.clone(),
        directory.path().join("docker"),
        Some("unix:///tmp/test-docker.sock".into()),
    );
    let pending = journal.recover().await.unwrap().pending_launches.remove(0);
    supervisor.cleanup_pending_launch(&pending).await.unwrap();
    assert!(!path.exists());
    assert!(journal.recover().await.unwrap().pending_launches.is_empty());
}
