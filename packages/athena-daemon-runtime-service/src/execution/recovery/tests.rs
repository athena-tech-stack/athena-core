use super::*;
use crate::execution::*;
use athena_proto::{runtime::endpoint::v1::ExecutionExecutable, workflow::v1::CodeRef};

async fn fixture(
    server_endpoint: &str,
) -> (
    tempfile::TempDir,
    Arc<RustEndpointApplication>,
    tokio::sync::watch::Receiver<Result<(), EndpointApplicationError>>,
    AttemptAssignment,
) {
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let (terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let application = RustEndpointApplication::new(
        EndpointExecutionConfig {
            compute_endpoint_id: Uuid::new_v4().to_string(),
            connection_generation: 7,
            endpoint_version: "test".into(),
            server_endpoint: server_endpoint.into(),
            state_dir: directory.path().to_owned(),
            max_inflight_attempts: 1,
            backends: BTreeMap::new(),
            docker_host: None,
            kubernetes_namespace: "default".into(),
        },
        None,
        journal.clone(),
        ResourceSupervisor::new(journal, None),
        EndpointRuntimeSnapshot::default(),
        terminal_tx,
    )
    .unwrap();
    let assignment = AttemptAssignment {
        attempt: Some(AttemptFence {
            execution_attempt_id: Uuid::new_v4().to_string(),
            dispatch_id: Uuid::new_v4().to_string(),
            dispatch_token: "original-dispatch-capability".into(),
            compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        }),
        run_id: Uuid::new_v4().to_string(),
        node_id: "train".into(),
        backend: ProtoExecutionBackend::Process.into(),
        executable: Some(ExecutionExecutable {
            kind: "sdk_block".into(),
            file_path: "example.train".into(),
            entrypoint: "train".into(),
            ..Default::default()
        }),
        code_ref: Some(CodeRef {
            repo_url: "https://example.test/repo.git".into(),
            commit_sha: "a".repeat(40),
        }),
        ..Default::default()
    };
    application.active.lock().await.insert(
        assignment.attempt.as_ref().unwrap().dispatch_id.clone(),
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
    (directory, application, terminal_rx, assignment)
}

fn identity(assignment: &AttemptAssignment) -> ActiveAttempt {
    let attempt = assignment.attempt.as_ref().unwrap();
    ActiveAttempt {
        execution_attempt_id: attempt.execution_attempt_id.clone(),
        dispatch_id: attempt.dispatch_id.clone(),
        compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.clone(),
    }
}

#[tokio::test]
async fn repeated_live_continuations_preserve_launch_authority() {
    let (_directory, application, terminal_rx, assignment) =
        fixture("https://hosted.example").await;
    for _ in 0..3 {
        application
            .continue_live(identity(&assignment))
            .await
            .unwrap();
        assert_eq!(
            application.active.lock().await[&identity(&assignment).dispatch_id].assignment,
            assignment
        );
        assert!(!terminal_rx.has_changed().unwrap());
    }
}

#[tokio::test]
async fn live_continue_rejects_changed_identity_without_changing_assignment() {
    let (_directory, application, _terminal_rx, assignment) = fixture("http://127.0.0.1:9").await;
    for change_backend in [false, true] {
        let mut other = identity(&assignment);
        if change_backend {
            other.compute_endpoint_backend_id = Uuid::new_v4().to_string();
        } else {
            other.execution_attempt_id = Uuid::new_v4().to_string();
        }
        let error = application.continue_live(other).await.unwrap_err();
        assert_eq!(error.code, "live_attempt_continue_failed");
        assert_eq!(
            application.active.lock().await[&identity(&assignment).dispatch_id].assignment,
            assignment
        );
    }
    application
        .discard_live(identity(&assignment).dispatch_id)
        .await
        .unwrap();
    assert!(application.active.lock().await.is_empty());
    // A Continue that raced completion/retirement cannot resurrect the execution.
    application
        .continue_live(identity(&assignment))
        .await
        .unwrap();
    assert!(application.active.lock().await.is_empty());
}
