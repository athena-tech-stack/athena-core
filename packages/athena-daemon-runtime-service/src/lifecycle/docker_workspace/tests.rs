use std::{fs, path::Path};

use super::*;
use crate::{
    journal::{EndpointJournal, ManagedResource, PendingLaunch},
    lifecycle::{tests::fake_docker, AttemptIdentity},
};

fn supervisor(journal: &EndpointJournal, directory: &Path) -> ResourceSupervisor {
    ResourceSupervisor::with_docker_program(
        journal.clone(),
        directory.join("docker"),
        Some("unix:///tmp/original-docker.sock".into()),
    )
}

async fn record_attempt(
    supervisor: &ResourceSupervisor,
    directory: &Path,
    stage: &str,
) -> (PendingLaunch, PathBuf) {
    let attempt = AttemptIdentity {
        run_id: uuid::Uuid::new_v4().to_string(),
        node_id: "node".into(),
        attempt_id: uuid::Uuid::new_v4().to_string(),
        dispatch_id: uuid::Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: uuid::Uuid::new_v4().to_string(),
        execution_generation: 1,
    };
    let intent = supervisor
        .begin_launch(
            &attempt,
            ManagedResourceKind::Docker,
            Some("test-container".into()),
        )
        .await
        .unwrap();
    fs::write(
        directory.join("docker-identity"),
        serde_json::to_vec(&serde_json::json!({
            "name": "test-container", "owner": attempt.dispatch_id,
        }))
        .unwrap(),
    )
    .unwrap();
    let path = supervisor
        .docker_dispatch_root(&attempt.dispatch_id)
        .unwrap();
    let resource = if stage == "launching" {
        None
    } else {
        let registered = ManagedResource {
            resource_id: intent.resource_id.clone(),
            owner: intent.owner.clone(),
            execution_generation: intent.execution_generation,
            identity: ManagedResourceIdentity::Docker {
                docker_host: intent.docker_host.clone().unwrap(),
                container_id: "container-id".into(),
                ownership_label: format!("dev.athena/resource-id={}", intent.resource_id),
            },
        };
        supervisor.register_resource(&registered).await.unwrap();
        let resource = supervisor
            .journal
            .recover()
            .await
            .unwrap()
            .pending_launches
            .remove(0)
            .resource;
        assert_eq!(resource.as_ref(), Some(&registered));
        if stage == "running" {
            supervisor
                .mark_launch_running(&intent.resource_id)
                .await
                .unwrap();
        }
        resource
    };
    (PendingLaunch { intent, resource }, path)
}

async fn recover_cleanup(supervisor: &ResourceSupervisor) {
    let recovered = supervisor.journal.recover().await.unwrap();
    for launch in recovered.pending_launches {
        supervisor.cleanup_pending_launch(&launch).await.unwrap();
    }
    for resource in recovered.resources {
        supervisor.cleanup_resource(&resource).await.unwrap();
    }
    let recovered = supervisor.journal.recover().await.unwrap();
    assert!(recovered.pending_launches.is_empty());
    assert!(recovered.resources.is_empty());
}

#[tokio::test]
async fn restart_cleans_each_interrupted_workspace_lifecycle_boundary() {
    for stage in ["launching", "created", "running"] {
        for boundary in [
            "before_directory",
            "prepared",
            "container_removed",
            "files_removed",
        ] {
            let directory = tempfile::tempdir().unwrap();
            fake_docker(
                directory.path(),
                if boundary == "before_directory" {
                    "absent"
                } else {
                    "owned"
                },
            );
            let path = {
                let journal = EndpointJournal::open(directory.path()).unwrap();
                let supervisor = supervisor(&journal, directory.path());
                let (pending, path) = record_attempt(&supervisor, directory.path(), stage).await;
                if boundary != "before_directory" {
                    fs::create_dir_all(path.join("workspace")).unwrap();
                    fs::write(path.join("workspace/result"), "partial output").unwrap();
                }
                if matches!(boundary, "container_removed" | "files_removed") {
                    cleanup_docker(
                        &supervisor.docker_program,
                        pending.intent.docker_host.as_deref().unwrap(),
                        pending.intent.resource_name.as_deref().unwrap(),
                        &format!("dev.athena/resource-id={}", pending.intent.resource_id),
                    )
                    .await
                    .unwrap();
                }
                if boundary == "files_removed" {
                    remove_attempt_directory(&path).await.unwrap();
                }
                // Stop before retiring the journal, as a process crash would.
                path
            };
            let journal = EndpointJournal::open(directory.path()).unwrap();
            let supervisor = supervisor(&journal, directory.path());
            recover_cleanup(&supervisor).await;
            assert!(!path.exists(), "{stage}/{boundary}");
            recover_cleanup(&supervisor).await;
        }
    }
}

#[tokio::test]
async fn failed_container_removal_preserves_files_and_obligation_until_retry() {
    for stage in ["launching", "created", "running"] {
        for mode in ["rm_failed", "ack_only"] {
            let directory = tempfile::tempdir().unwrap();
            fake_docker(directory.path(), mode);
            let path = {
                let journal = EndpointJournal::open(directory.path()).unwrap();
                let supervisor = supervisor(&journal, directory.path());
                let (pending, path) = record_attempt(&supervisor, directory.path(), stage).await;
                fs::create_dir_all(&path).unwrap();
                fs::write(path.join("output"), "keep while container is alive").unwrap();
                assert!(supervisor.cleanup_pending_launch(&pending).await.is_err());
                assert!(path.join("output").exists());
                assert!(supervisor.sweep_docker_attempt_workspaces().await.is_err());
                assert!(path.join("output").exists());
                path
            };
            fs::write(directory.path().join("docker-mode"), "owned").unwrap();
            let journal = EndpointJournal::open(directory.path()).unwrap();
            recover_cleanup(&supervisor(&journal, directory.path())).await;
            assert!(!path.exists());
        }
    }
}

#[tokio::test]
async fn failed_directory_removal_remains_durable_after_container_is_gone() {
    for stage in ["launching", "created", "running"] {
        let directory = tempfile::tempdir().unwrap();
        fake_docker(directory.path(), "owned");
        let path = {
            let journal = EndpointJournal::open(directory.path()).unwrap();
            let supervisor = supervisor(&journal, directory.path());
            let (pending, path) = record_attempt(&supervisor, directory.path(), stage).await;
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            // A non-directory at the owned path deterministically injects a
            // remove_dir_all failure, including on privileged test runners.
            fs::write(&path, "injected filesystem failure").unwrap();
            assert!(supervisor.cleanup_pending_launch(&pending).await.is_err());
            assert_eq!(
                fs::read_to_string(directory.path().join("docker-mode")).unwrap(),
                "absent"
            );
            assert!(path.exists());
            path
        };
        let journal = EndpointJournal::open(directory.path()).unwrap();
        let supervisor = supervisor(&journal, directory.path());
        assert!(supervisor.sweep_docker_attempt_workspaces().await.is_err());
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        recover_cleanup(&supervisor).await;
        assert!(!path.exists());
    }
}

#[tokio::test]
async fn failed_cleanup_commit_retries_after_physical_resources_are_gone() {
    for stage in ["launching", "created", "running"] {
        let directory = tempfile::tempdir().unwrap();
        fake_docker(directory.path(), "owned");
        {
            let journal = EndpointJournal::open(directory.path()).unwrap();
            let supervisor = supervisor(&journal, directory.path());
            let (pending, path) = record_attempt(&supervisor, directory.path(), stage).await;
            fs::create_dir_all(&path).unwrap();
            let connection =
                rusqlite::Connection::open(directory.path().join("endpoint-journal.sqlite3"))
                    .unwrap();
            connection
                .execute_batch(
                    "CREATE TRIGGER fail_cleanup BEFORE UPDATE ON launch_intents
                 WHEN NEW.state = 'cleaned'
                 BEGIN SELECT RAISE(FAIL, 'injected cleanup commit failure'); END;",
                )
                .unwrap();
            assert!(supervisor.cleanup_pending_launch(&pending).await.is_err());
            assert!(!path.exists());
            assert_eq!(
                fs::read_to_string(directory.path().join("docker-mode")).unwrap(),
                "absent"
            );
            assert!(supervisor.sweep_docker_attempt_workspaces().await.is_err());
            connection
                .execute_batch("DROP TRIGGER fail_cleanup;")
                .unwrap();
            let replacement = supervisor
                .docker_dispatch_root(&uuid::Uuid::new_v4().to_string())
                .unwrap();
            fs::create_dir_all(&replacement).unwrap();
            fs::write(replacement.join("output"), "replacement").unwrap();
            supervisor.cleanup_pending_launch(&pending).await.unwrap();
            assert_eq!(
                fs::read_to_string(replacement.join("output")).unwrap(),
                "replacement"
            );
        }
        let journal = EndpointJournal::open(directory.path()).unwrap();
        recover_cleanup(&supervisor(&journal, directory.path())).await;
    }
}

#[tokio::test]
async fn fresh_sweep_removes_orphans_preserves_mirrors_and_does_not_follow_symlinks() {
    let directory = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    fs::write(outside.path().join("keep"), "external").unwrap();
    let root = directory.path().join("attempts");
    fs::create_dir_all(root.join("orphan/workspace")).unwrap();
    std::os::unix::fs::symlink(outside.path(), root.join("orphan/link")).unwrap();
    let mirror = directory.path().join("execution/repositories/source.git");
    fs::create_dir_all(&mirror).unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let supervisor = supervisor(&journal, directory.path());
    supervisor.sweep_docker_attempt_workspaces().await.unwrap();
    assert!(!root.exists());
    assert!(mirror.exists());
    assert!(outside.path().join("keep").exists());
    supervisor.sweep_docker_attempt_workspaces().await.unwrap();
}
