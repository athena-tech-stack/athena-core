use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use super::*;

fn repository_observation(root: PathBuf, branch: Option<&str>) -> RepositoryObservation {
    RepositoryObservation {
        root,
        git_remote: "git@github.com:athenalabs/fixture.git".to_owned(),
        canonical_remote_name: "origin".to_owned(),
        name: "fixture".to_owned(),
        last_commit_sha: Some("abc123".to_owned()),
        current_branch: branch.map(str::to_owned),
        is_dirty: false,
    }
}

fn enrolled_workspace(root: &str, repo_url: &str, branch: Option<&str>) -> EnrolledWorkspace {
    EnrolledWorkspace {
        workspace_id: Uuid::new_v4(),
        workspace_name: root.to_owned(),
        repo_url: repo_url.to_owned(),
        root: PathBuf::from(root),
        canonical_remote_name: "origin".to_owned(),
        last_commit_sha: Some("abc123".to_owned()),
        current_branch: branch.map(str::to_owned),
        is_dirty: false,
    }
}

#[test]
fn backend_parser_rejects_process_and_inline_capacity() {
    assert!("process".parse::<RunnerBackend>().is_err());
    assert!("docker=0".parse::<RunnerBackend>().is_err());
    assert!("docker=2".parse::<RunnerBackend>().is_err());
    assert_eq!(
        "docker".parse::<RunnerBackend>().expect("docker backend").0,
        CoreExecutionBackend::Docker
    );
    assert_eq!(
        "kubernetes"
            .parse::<RunnerBackend>()
            .expect("kubernetes backend")
            .0,
        CoreExecutionBackend::Kubernetes
    );
}

#[test]
fn initial_session_rejects_a_detached_checkout_before_lab_creation() {
    let repositories = [repository_observation(PathBuf::from("/fixture"), None)];
    let error = require_initial_session_branches(&repositories).expect_err("detached HEAD");
    assert!(error.to_string().contains("not on a named branch"));
}

#[test]
fn initial_session_attachments_preserve_cli_repository_order() {
    let workspaces = [
        enrolled_workspace(
            "/second",
            "https://github.com/athenalabs/second.git",
            Some("feature/two"),
        ),
        enrolled_workspace(
            "/first",
            "https://github.com/athenalabs/first.git",
            Some("main"),
        ),
    ];
    let repositories = initial_session_repositories(&workspaces).expect("repositories");
    assert_eq!(
        repositories,
        vec![
            SessionRepositorySelection {
                canonical_ref: "https://github.com/athenalabs/second.git".to_owned(),
                branch_name: "feature/two".to_owned(),
            },
            SessionRepositorySelection {
                canonical_ref: "https://github.com/athenalabs/first.git".to_owned(),
                branch_name: "main".to_owned(),
            },
        ]
    );
}

#[tokio::test]
async fn initial_session_bootstrap_runs_once_after_endpoint_activation() {
    let bootstrap_calls = Arc::new(AtomicUsize::new(0));
    let observed_calls = bootstrap_calls.clone();
    let session_polls = Arc::new(AtomicUsize::new(0));
    let observed_polls = session_polls.clone();
    let session = std::future::poll_fn(move |_| {
        observed_polls.fetch_add(1, Ordering::SeqCst);
        std::task::Poll::<Result<(), ()>>::Pending
    });
    tokio::pin!(session);
    let (activation_tx, mut activation_rx) = watch::channel(false);
    let (bootstrap_release, released) = tokio::sync::oneshot::channel();
    let bootstrap = async move {
        observed_calls.fetch_add(1, Ordering::SeqCst);
        released.await.expect("release bootstrap");
        Ok::<(), ()>(())
    };
    let outcome = drive_connected_bootstrap(session.as_mut(), &mut activation_rx, bootstrap);
    tokio::pin!(outcome);

    assert!(
        tokio::time::timeout(Duration::from_millis(10), outcome.as_mut())
            .await
            .is_err()
    );
    assert_eq!(bootstrap_calls.load(Ordering::SeqCst), 0);

    let polls_before_activation = session_polls.load(Ordering::SeqCst);
    activation_tx.send_replace(true);
    activation_tx.send_replace(true);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), outcome.as_mut())
            .await
            .is_err()
    );
    assert_eq!(bootstrap_calls.load(Ordering::SeqCst), 1);
    assert!(session_polls.load(Ordering::SeqCst) > polls_before_activation);

    bootstrap_release.send(()).expect("bootstrap receiver");
    assert!(matches!(
        outcome.await,
        ConnectedBootstrapOutcome::Completed
    ));
    assert_eq!(bootstrap_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn sync_remote_fetch_preflight_runs_only_when_process_execution_is_enabled() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let work_root = directory.path().join("workspace");
    let remote_root = directory.path().join("remote.git");
    std::fs::create_dir(&work_root).expect("workspace");
    std::fs::create_dir(&remote_root).expect("remote");
    let git = |dir: &std::path::Path, args: &[&str]| {
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .status()
            .expect("run git");
        assert!(status.success(), "git {args:?} failed");
    };
    git(&remote_root, &["init", "--bare"]);
    git(&work_root, &["init"]);
    let missing_url = format!("file://{}/missing.git", directory.path().display());
    git(&work_root, &["remote", "add", "origin", &missing_url]);

    let mut observation = repository_observation(work_root.clone(), Some("main"));
    observation.git_remote = missing_url;

    verify_sync_remote_fetch_access(
        std::slice::from_ref(&observation),
        CapacityLimit::Bounded(0),
    )
    .await
    .expect("sync-only mode (--limit 0) skips remote fetch preflight");

    let error = verify_sync_remote_fetch_access(
        std::slice::from_ref(&observation),
        CapacityLimit::Bounded(1),
    )
    .await
    .expect_err("process-enabled sync must reject an unreachable remote");
    assert!(matches!(
        error,
        CliError::EndpointApplication(ref app) if app.code == "execution_remote_fetch_failed"
    ));

    let reachable_url = format!("file://{}", remote_root.display());
    git(&work_root, &["remote", "set-url", "origin", &reachable_url]);
    observation.git_remote = reachable_url;
    verify_sync_remote_fetch_access(&[observation], CapacityLimit::Unbounded)
        .await
        .expect("reachable remote passes process-enabled preflight");
}

#[test]
fn canonical_workspace_roots_deduplicate_without_reordering() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let first = directory.path().join("first");
    let second = directory.path().join("second");
    std::fs::create_dir(&first).expect("first workspace");
    std::fs::create_dir(&second).expect("second workspace");

    let roots = canonical_workspace_roots(&[second.clone(), first.clone(), second])
        .expect("canonical roots");
    assert_eq!(
        roots,
        vec![
            first
                .parent()
                .expect("parent")
                .join("second")
                .canonicalize()
                .unwrap(),
            first.canonicalize().unwrap(),
        ]
    );
}
